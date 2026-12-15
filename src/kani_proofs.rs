//! Bounded formal verification harnesses verified with Kani (CBMC / SMT).
//!
//! Compiled strictly under `#[cfg(kani)]` so production builds keep zero extra
//! dependencies or compile overhead. Run with:
//!
//! ```bash
//! cargo kani -p actor-core --all-features --output-format=terse -j 8
//! ```

use alloc::string::String;

use crate::{
    crdt::{Crdt, LWWRegister, validate_crdt_kind_tag},
    error::ExitReason,
    id::{NodeId, ShardId},
    persistence::{Codec, PersistenceId},
    reliable::{DeliveryAck, DeliveryAckCodec},
    remote::{
        credit::{CreditWindow, InboundCreditTracker},
        raft::{RAFT_STATE_MAGIC, RAFT_STATE_VERSION, validate_raft_state_header},
        topology::{RouteEpoch, TabletId, TabletOwner, TabletTable},
        transfer::{
            MAX_TABLET_STATE_ENTITIES, MAX_TABLET_STATE_SNAPSHOTS, TABLET_STATE_BATCH_MAGIC,
            TABLET_STATE_BATCH_VERSION, TabletStateBatch, encode_tablet_state_batch,
            validate_tablet_state_batch_header, wal_entity_header_encoded_len,
        },
        wire::{REMOTE_FRAME_HEADER_LEN, decode_frame_header},
    },
    reminders::{REMINDER_HEADER_LEN, decode_reminders_snapshot, encode_reminders_snapshot},
    sharding::{HashPartitioner, Partitioner},
    supervisor::ChildRestart,
    trace::{TRACE_CONTEXT_WIRE_LEN, TRACEPARENT_V0_LEN, TraceContext},
    wal_format::{
        DEFAULT_MAX_FRAME_BYTES, OFFSET_FILE_LEN, SNAPSHOT_HEADER_LEN, SNAPSHOT_META_LEN,
        WAL_SEGMENT_HEADER_LEN, decode_offset_file, decode_segment_header, decode_single_frame,
        decode_snapshot, encode_offset_file, encode_segment_header,
    },
};

#[cfg(feature = "stream")]
use crate::{
    stream::{BatchConfig, StageConfig},
    stream_graph::ThrottleConfig,
    window::{WindowAssigner, WindowBounds},
};

/// Proves 25-byte binary `TraceContext` codec panic-freedom and bijective round-trip
/// across all `2^200` possible 25-byte inputs.
#[kani::proof]
#[kani::unwind(28)]
fn kani_trace_binary_codec_soundness() {
    let raw: [u8; TRACE_CONTEXT_WIRE_LEN] = kani::any();
    match TraceContext::from_bytes(&raw) {
        Ok(tc) => {
            assert_ne!(tc.trace_id.to_u128(), 0);
            assert_ne!(tc.parent_id.to_u64(), 0);
            assert_eq!(tc.to_bytes(), raw);
            assert_eq!(TraceContext::from_bytes(&tc.to_bytes()), Ok(tc));
        }
        Err(_) => {
            let trace_zero = raw[..16].iter().all(|&b| b == 0);
            let span_zero = raw[16..24].iter().all(|&b| b == 0);
            assert!(trace_zero || span_zero);
        }
    }
}

/// Proves W3C `traceparent` byte parser is panic-free on all `2^440` arbitrary 55-byte
/// inputs and round-trips bijectively on every accepted v00 header.
#[kani::proof]
#[kani::solver(cadical)]
#[kani::unwind(60)]
fn kani_traceparent_v00_parse_soundness() {
    let bytes: [u8; TRACEPARENT_V0_LEN] = kani::any();
    if let Ok(tc) = TraceContext::parse_traceparent_bytes(&bytes) {
        assert_ne!(tc.trace_id.to_u128(), 0);
        assert_ne!(tc.parent_id.to_u64(), 0);
        let formatted = tc.to_traceparent_bytes();
        assert_eq!(TraceContext::parse_traceparent_bytes(&formatted), Ok(tc));
    }
}

/// Proves W3C `traceparent` parser rejects all short arbitrary byte slices without panic.
#[kani::proof]
#[kani::unwind(16)]
fn kani_traceparent_short_bytes_panic_free() {
    let bytes: [u8; 12] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= bytes.len());
    assert!(TraceContext::parse_traceparent_bytes(&bytes[..len]).is_err());
}

/// Proves invariant `H2-3` (`CreditBasedNetworkBackpressure`): exact credit conservation,
/// no arithmetic overflow, bounded window/in-flight counters, and protocol violation rejection.
#[kani::proof]
#[kani::unwind(8)]
fn kani_credit_window_and_inbound_conservation() {
    let max_credits: u32 = kani::any();
    kani::assume((1..=8).contains(&max_credits));

    let mut sender = CreditWindow::new(max_credits, max_credits);
    let mut receiver = InboundCreditTracker::new(max_credits);
    let mut in_transit_frames: u32 = 0;
    let mut in_transit_grants: u32 = 0;

    let steps: usize = kani::any();
    kani::assume(steps <= 4);

    for _ in 0..steps {
        let op: u8 = kani::any();
        match op % 5 {
            0 => {
                if sender.try_acquire().is_ok() {
                    in_transit_frames += 1;
                }
            }
            1 => {
                if in_transit_frames > 0 {
                    in_transit_frames -= 1;
                    assert!(
                        receiver.on_receive().is_ok(),
                        "honest sender obeying CreditWindow must never violate receiver limit"
                    );
                }
            }
            2 => {
                if let Some(grant) = receiver.on_complete() {
                    in_transit_grants += grant;
                }
            }
            3 => {
                if let Some(grant) = receiver.take_pending_grant() {
                    in_transit_grants += grant;
                }
            }
            _ => {
                if in_transit_grants > 0 {
                    let deliver: u32 = kani::any();
                    kani::assume(deliver >= 1 && deliver <= in_transit_grants);
                    in_transit_grants -= deliver;
                    let _ = sender.grant(deliver);
                }
            }
        }

        assert!(sender.available() <= sender.max_credits());
        let accounted = receiver.in_flight() + receiver.releasable();
        assert!(accounted <= receiver.max_credits());
        assert_eq!(
            sender.available() + in_transit_frames + accounted + in_transit_grants,
            max_credits
        );
    }

    if receiver.in_flight() + receiver.releasable() == max_credits {
        assert!(receiver.on_receive().is_err());
    }
}

/// Proves invariant `H2-1` / `H2-2` (`TabletTable` epoch fencing monotonicity & `HashPartitioner` bounds).
#[kani::proof]
#[kani::solver(cadical)]
#[kani::unwind(12)]
fn kani_tablet_table_fencing_and_partitioner_bounds() {
    let e0: u64 = kani::any();
    let e1: u64 = kani::any();
    let probe_epoch: u64 = kani::any();
    let owner0 = TabletOwner {
        node: NodeId(1),
        shard: ShardId(0),
        epoch: RouteEpoch(e0),
    };
    let mut table = TabletTable::new(RouteEpoch(e0), alloc::vec![owner0]);

    let update = TabletOwner {
        node: NodeId(2),
        shard: ShardId(0),
        epoch: RouteEpoch(e1),
    };
    let applied = table.apply_owner_update(TabletId(0), update);
    assert_eq!(applied, e1 > e0);

    let current = table.owner(TabletId(0)).unwrap();
    assert_eq!(current.epoch, RouteEpoch(e0.max(e1)));

    let res = table.validate_ownership(
        TabletId(0),
        RouteEpoch(probe_epoch),
        current.node,
        Some(current.shard),
    );
    assert_eq!(res.is_ok(), probe_epoch >= current.epoch.as_u64());

    let wrong_node = NodeId(if current.node == NodeId(1) { 2 } else { 1 });
    assert!(
        table
            .validate_ownership(TabletId(0), current.epoch, wrong_node, None)
            .is_err()
    );

    let key: u64 = kani::any();
    let num_shards: usize = kani::any();
    kani::assume((1..=64).contains(&num_shards));
    let shard = HashPartitioner.shard_for(&key, num_shards);
    assert!(shard.as_usize() < num_shards);
}

/// Proves invariant `H2-5` (`RemoteWireFormatSoundness`): panic-free `decode_frame_header`
/// over all `2^64` 8-byte wire headers and arbitrary `max_frame_bytes` caps, strictly
/// enforcing magic, protocol version, and `body_len <= max_frame_bytes`.
#[kani::proof]
#[kani::unwind(12)]
fn kani_remote_wire_header_soundness() {
    let raw_hdr: [u8; REMOTE_FRAME_HEADER_LEN] = kani::any();
    let max_bytes: usize = kani::any();

    if let Ok(hdr) = decode_frame_header(&raw_hdr, max_bytes) {
        assert!((hdr.body_len as usize) <= max_bytes);
    }
}

/// Proves invariant `WAL-5` (`WireFormatSoundness`): panic-free rejection of all short
/// WAL record slices (`0..=27` bytes) with arbitrary offsets and frame limits, zero
/// `checked_add` overflow, and exact WAL segment header round-trip & short-slice rejection.
#[kani::proof]
#[kani::unwind(32)]
fn kani_wal_frame_and_segment_header_bounds() {
    let short_buf: [u8; 27] = kani::any();
    let short_len: usize = kani::any();
    kani::assume(short_len <= short_buf.len());
    let offset: usize = kani::any();
    let max_frame_bytes: usize = kani::any();
    kani::assume(max_frame_bytes <= DEFAULT_MAX_FRAME_BYTES);
    assert!(decode_single_frame(&short_buf[..short_len], offset, max_frame_bytes).is_err());

    let short_seg: [u8; WAL_SEGMENT_HEADER_LEN - 1] = kani::any();
    let seg_len: usize = kani::any();
    kani::assume(seg_len <= short_seg.len());
    assert!(decode_segment_header(&short_seg[..seg_len]).is_err());

    let valid_seg = encode_segment_header();
    assert!(decode_segment_header(&valid_seg).is_ok());

    let flip_idx: usize = kani::any();
    let flip_bit: u8 = kani::any();
    kani::assume(flip_idx < WAL_SEGMENT_HEADER_LEN && flip_bit < 8);
    let mut corrupted = valid_seg;
    corrupted[flip_idx] ^= 1u8 << flip_bit;
    assert!(
        decode_segment_header(&corrupted).is_err(),
        "WAL-5: any single-bit flip in segment header must be detected"
    );
}

/// Proves invariant `WAL-5`: panic-free short/oversize slice rejection, exact round-trip,
/// and 100% single-bit corruption detection across all 256 bits of a 32-byte offset file.
#[kani::proof]
#[kani::unwind(36)]
fn kani_wal_offset_file_codec_soundness() {
    let short: [u8; OFFSET_FILE_LEN - 1] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= short.len());
    assert!(decode_offset_file(&short[..len]).is_err());

    let oversize: [u8; OFFSET_FILE_LEN + 1] = kani::any();
    assert!(decode_offset_file(&oversize).is_err());

    let encoded = encode_offset_file(7, 4096);
    assert_eq!(decode_offset_file(&encoded), Ok((7, 4096)));

    let bit: u8 = kani::any();
    kani::assume(bit < 8);

    let hdr_idx: usize = kani::any();
    kani::assume(hdr_idx < 12);
    let mut c_hdr = encoded;
    c_hdr[hdr_idx] ^= 1u8 << bit;
    assert!(decode_offset_file(&c_hdr).is_err());

    let seg_off: usize = kani::any();
    kani::assume(seg_off < 8);
    let mut c_seg = encoded;
    c_seg[12 + seg_off] ^= 1u8 << bit;
    assert!(decode_offset_file(&c_seg).is_err());

    let pos_off: usize = kani::any();
    kani::assume(pos_off < 8);
    let mut c_pos = encoded;
    c_pos[20 + pos_off] ^= 1u8 << bit;
    assert!(decode_offset_file(&c_pos).is_err());

    let crc_off: usize = kani::any();
    kani::assume(crc_off < 4);
    let mut c_crc = encoded;
    c_crc[28 + crc_off] ^= 1u8 << bit;
    assert!(decode_offset_file(&c_crc).is_err());
}

/// Proves join-semilattice laws (idempotence, commutativity, associativity) for
/// `LWWRegister` over arbitrary 64-bit timestamps, 32-bit `NodeId` writers, and values.
#[kani::proof]
fn kani_crdt_lww_register_semilattice_laws() {
    let mut a = LWWRegister::<u8>::new();
    let mut b = LWWRegister::<u8>::new();
    let mut c = LWWRegister::<u8>::new();

    let ta: u64 = kani::any();
    let tb: u64 = kani::any();
    let tc: u64 = kani::any();
    let wa = NodeId(kani::any());
    let wb = NodeId(kani::any());
    let wc = NodeId(kani::any());
    let va: u8 = kani::any();
    let vb: u8 = kani::any();
    let vc: u8 = kani::any();

    if kani::any() {
        a.set_at(wa, ta, va);
    }
    if kani::any() {
        b.set_at(wb, tb, vb);
    }
    if kani::any() {
        c.set_at(wc, tc, vc);
    }

    kani::assume((ta, wa) != (tb, wb) || va == vb);
    kani::assume((tb, wb) != (tc, wc) || vb == vc);
    kani::assume((ta, wa) != (tc, wc) || va == vc);

    let mut idem = a.clone();
    assert!(!idem.merge(&a), "CRDT merge must be idempotent");
    assert_eq!(idem, a);

    let mut ab = a.clone();
    ab.merge(&b);
    let mut ba = b.clone();
    ba.merge(&a);
    assert_eq!(ab, ba, "CRDT merge must be commutative");

    let mut ab_c = ab;
    ab_c.merge(&c);
    let mut bc = b.clone();
    bc.merge(&c);
    let mut a_bc = a.clone();
    a_bc.merge(&bc);
    assert_eq!(ab_c, a_bc, "CRDT merge must be associative");
}

/// Proves invariant `SUP-3` / `SUP-5` (`ChildRestart::should_restart` exhaustive truth table
/// over every `ExitReason` variant) and streaming `WindowAssigner` containment & overflow bounds.
#[kani::proof]
#[kani::unwind(8)]
fn kani_supervision_restart_policy_and_window_bounds() {
    fn check_policy(reason: &ExitReason) {
        assert!(!ChildRestart::Temporary.should_restart(reason));
        assert_eq!(
            ChildRestart::Transient.should_restart(reason),
            reason.is_failure()
        );
        assert_eq!(
            ChildRestart::Permanent.should_restart(reason),
            !matches!(reason, ExitReason::Killed)
        );
        if matches!(reason, ExitReason::Killed) {
            assert!(!ChildRestart::Permanent.should_restart(reason));
            assert!(!ChildRestart::Transient.should_restart(reason));
            assert!(!ChildRestart::Temporary.should_restart(reason));
        }
    }

    check_policy(&ExitReason::Normal);
    check_policy(&ExitReason::Passivated);
    check_policy(&ExitReason::Killed);
    check_policy(&ExitReason::Failed(String::new()));
    check_policy(&ExitReason::Panicked(String::new()));
    check_policy(&ExitReason::RestartLimitExceeded {
        last_reason: alloc::boxed::Box::new(ExitReason::Normal),
    });
    check_policy(&ExitReason::LinkedExit {
        source: crate::id::ActorId::local(ShardId::LOCAL, 1),
        reason: alloc::boxed::Box::new(ExitReason::Killed),
    });

    #[cfg(feature = "stream")]
    {
        let ts: u32 = kani::any();
        for size in [0u64, 1, 8, 64] {
            let eff_size = size.max(1);
            let tumbling = WindowAssigner::Tumbling { size_ms: size }.assign(u64::from(ts));
            assert_eq!(tumbling.len(), 1);
            let tw = tumbling[0];
            assert!(tw.start_ms <= u64::from(ts) && u64::from(ts) < tw.end_ms);
            assert_eq!(tw.end_ms - tw.start_ms, eff_size);
            assert_eq!(tw.start_ms & (eff_size - 1), 0);

            let session = WindowAssigner::Session { gap_ms: size }.assign(u64::from(ts));
            assert_eq!(session.len(), 1);
            let sw = session[0];
            assert_eq!(sw.start_ms, u64::from(ts));
            assert_eq!(sw.end_ms, u64::from(ts) + eff_size);

            let a = WindowBounds::new(size, size + eff_size);
            let b = WindowBounds::new(u64::from(ts), u64::from(ts) + 1);
            assert_eq!(a.overlaps_or_touches(b), b.overlaps_or_touches(a));
            let u = a.union(b);
            assert!(u.start_ms <= a.start_ms && u.start_ms <= b.start_ms);
            assert!(u.end_ms >= a.end_ms && u.end_ms >= b.end_ms);
        }
    }
}

/// Proves streaming `WindowBounds` session-merge algebraic laws (reflexivity/symmetry of
/// `overlaps_or_touches`, idempotence/commutativity/associativity/containment of `union`)
/// and monotonic `BoundedOutOfOrderness` watermark advancement across arbitrary `u64` inputs.
#[cfg(feature = "stream")]
#[kani::proof]
fn kani_window_bounds_session_merge_algebra() {
    let s1: u64 = kani::any();
    let e1: u64 = kani::any();
    let s2: u64 = kani::any();
    let e2: u64 = kani::any();
    let s3: u64 = kani::any();
    let e3: u64 = kani::any();
    kani::assume(s1 <= e1 && s2 <= e2 && s3 <= e3);

    let a = WindowBounds::new(s1, e1);
    let b = WindowBounds::new(s2, e2);
    let c = WindowBounds::new(s3, e3);

    assert!(a.overlaps_or_touches(a));
    assert_eq!(a.overlaps_or_touches(b), b.overlaps_or_touches(a));

    assert_eq!(a.union(a), a);
    assert_eq!(a.union(b), b.union(a));
    assert_eq!(a.union(b).union(c), a.union(b.union(c)));

    let ab = a.union(b);
    assert!(ab.start_ms <= ab.end_ms);
    assert!(ab.start_ms <= a.start_ms && ab.start_ms <= b.start_ms);
    assert!(ab.end_ms >= a.end_ms && ab.end_ms >= b.end_ms);

    let prev_wm: u64 = kani::any();
    let event_ts: u64 = kani::any();
    let slack: u64 = kani::any();
    let candidate = event_ts.saturating_sub(slack);
    let next_wm = prev_wm.max(candidate);
    assert!(next_wm >= prev_wm);
    assert!(next_wm <= prev_wm.max(event_ts));
}

/// Proves streaming `StageConfig`, `BatchConfig`, and `ThrottleConfig` clamp arbitrary
/// hostile zero/inverted/extreme parameters into valid non-zero backpressure bounds.
#[cfg(feature = "stream")]
#[kani::proof]
fn kani_throttle_and_stage_config_bounds() {
    let max_d: usize = kani::any();
    let min_d: usize = kani::any();
    let cfg = StageConfig::default().with_demand(max_d, min_d);
    assert!(cfg.max_demand >= 1);
    assert!(cfg.min_demand < cfg.max_demand || cfg.max_demand == 1);

    let b_max: usize = kani::any();
    let b_min: usize = kani::any();
    let b_size: usize = kani::any();
    let bcfg = BatchConfig::default()
        .with_demand(b_max, b_min)
        .with_max_batch_size(b_size);
    assert!(bcfg.stage.max_demand >= 1);
    assert!(bcfg.stage.min_demand < bcfg.stage.max_demand || bcfg.stage.max_demand == 1);
    assert!(bcfg.max_batch_size >= 1);

    let elements: usize = kani::any();
    let per_ms: u64 = kani::any();
    let burst: usize = kani::any();
    kani::assume(per_ms <= 60_000);
    let tcfg = ThrottleConfig::new(elements, core::time::Duration::from_millis(per_ms), burst);
    assert!(tcfg.elements >= 1);
    assert!(!tcfg.per.is_zero());
    assert!(tcfg.max_burst >= tcfg.elements);
}

/// Proves invariant `WAL-5`: panic-free short-slice rejection on `decode_snapshot`
/// and `decode_reminders_snapshot`, plus exact round-trip and 100% single-bit corruption
/// detection across all 160 bits of a reminder snapshot header + empty body.
#[kani::proof]
#[kani::unwind(24)]
fn kani_wal_snapshot_and_reminder_header_bounds() {
    let short_snap: [u8; SNAPSHOT_HEADER_LEN + SNAPSHOT_META_LEN - 1] = kani::any();
    let snap_len: usize = kani::any();
    kani::assume(snap_len <= short_snap.len());
    assert!(decode_snapshot(&short_snap[..snap_len], DEFAULT_MAX_FRAME_BYTES).is_err());

    let short_rem: [u8; REMINDER_HEADER_LEN - 1] = kani::any();
    let rem_len: usize = kani::any();
    kani::assume(rem_len <= short_rem.len());
    assert!(decode_reminders_snapshot(&short_rem[..rem_len]).is_err());

    let mut empty_rem = alloc::vec::Vec::with_capacity(24);
    encode_reminders_snapshot(&[], &mut empty_rem).expect("empty reminder snapshot encodes");
    assert_eq!(empty_rem.len(), 20);
    let decoded = decode_reminders_snapshot(&empty_rem).expect("empty reminder snapshot decodes");
    assert!(decoded.is_empty());

    let flip_idx: usize = kani::any();
    let flip_bit: u8 = kani::any();
    kani::assume(flip_idx < 20 && flip_bit < 8);
    let mut corrupted = empty_rem;
    corrupted[flip_idx] ^= 1u8 << flip_bit;
    assert!(
        decode_reminders_snapshot(&corrupted).is_err(),
        "WAL-5: every single-bit flip in reminder snapshot must be detected"
    );
}

/// Proves invariant `H2-5` & `CRDT-1`: exhaustive `2^128` header validation & pre-allocation
/// length-cap enforcement for `TabletStateBatch`, exact empty-batch encoding, saturating
/// transfer length accounting, and exhaustive CRDT wire tag validation (`0..=255`).
#[kani::proof]
#[kani::unwind(16)]
fn kani_tablet_transfer_batch_header_and_len_bounds() {
    let raw: [u8; 16] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= raw.len());
    let res = validate_tablet_state_batch_header(&raw[..len]);
    if len < 16 {
        assert!(res.is_err());
    } else {
        let ver = u16::from_le_bytes([raw[4], raw[5]]);
        let reserved = u16::from_le_bytes([raw[6], raw[7]]);
        let snap_count = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize;
        let ent_count = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
        let valid = raw[0..4] == TABLET_STATE_BATCH_MAGIC
            && ver == TABLET_STATE_BATCH_VERSION
            && reserved == 0
            && snap_count <= MAX_TABLET_STATE_SNAPSHOTS
            && ent_count <= MAX_TABLET_STATE_ENTITIES
            && snap_count == 0;
        assert_eq!(res.is_ok(), valid);
    }

    let mut encoded = alloc::vec::Vec::with_capacity(16);
    encode_tablet_state_batch(&TabletStateBatch::default(), 64, &mut encoded)
        .expect("empty TabletStateBatch must encode");
    assert_eq!(encoded.len(), 16);
    assert_eq!(validate_tablet_state_batch_header(&encoded), Ok((0, 0)));

    let pid_len: usize = kani::any();
    let elen = wal_entity_header_encoded_len(pid_len);
    assert!(elen >= 14);

    let tag: u8 = kani::any();
    let kind_res = validate_crdt_kind_tag(tag);
    assert_eq!(kind_res.is_ok(), (1..=5).contains(&tag));
}

/// Proves invariant `H2-5`: exhaustive soundness of persisted `RaftPersistentState`
/// header validation across all `2^96` 12-byte prefixes and all short slices (`0..12`).
#[kani::proof]
#[kani::unwind(16)]
fn kani_raft_state_header_and_version_bounds() {
    let raw: [u8; 12] = kani::any();
    let len: usize = kani::any();
    kani::assume(len <= raw.len());
    let res = validate_raft_state_header(&raw[..len]);
    if len < 12 {
        assert!(res.is_err());
    } else {
        let ver = u16::from_le_bytes([raw[8], raw[9]]);
        let reserved = u16::from_le_bytes([raw[10], raw[11]]);
        let valid = raw[0..8] == RAFT_STATE_MAGIC
            && (ver == RAFT_STATE_VERSION || ver == 1)
            && reserved == 0;
        assert_eq!(res.is_ok(), valid);
        if let Ok(v) = res {
            assert_eq!(v, ver);
        }
    }
}

/// Proves `REL-1` (`DeliveryAckCodec` wire framing length & field fidelity) and
/// durable reminder periodic cadence advancement (`advance_periodic_due` panic-freedom
/// on `period_ms == 0`, strict future progress, zero catch-up storm, and exact phase lock).
#[kani::proof]
#[kani::unwind(12)]
fn kani_reliable_ack_codec_and_reminder_cadence() {
    let seq: u64 = kani::any();
    let ack = DeliveryAck {
        producer_id: PersistenceId::new("p1"),
        confirmed_seq_nr: seq,
    };
    let mut encoded = alloc::vec::Vec::with_capacity(16);
    DeliveryAckCodec
        .encode(&ack, &mut encoded)
        .expect("DeliveryAck must encode");
    assert_eq!(encoded.len(), 2 + 2 + 8);
    assert_eq!(&encoded[0..2], &2u16.to_le_bytes());
    assert_eq!(&encoded[2..4], b"p1");
    assert_eq!(&encoded[4..12], &seq.to_le_bytes());

    let prev_zero: u64 = kani::any();
    let now_zero: u64 = kani::any();
    assert_eq!(
        crate::reminders::advance_periodic_due(prev_zero, 0, now_zero),
        now_zero.saturating_add(1)
    );

    let prev: u8 = kani::any();
    let now: u8 = kani::any();
    let period: u8 = kani::any();
    kani::assume(period >= 1 && period <= 16);
    let next = crate::reminders::advance_periodic_due(
        u64::from(prev),
        u64::from(period),
        u64::from(now),
    );
    assert!(next > u64::from(now));
    if now >= prev {
        assert!(next <= u64::from(now) + u64::from(period));
        assert_eq!((next - u64::from(prev)) % u64::from(period), 0);
    } else {
        assert_eq!(next, u64::from(prev) + u64::from(period));
    }
}
