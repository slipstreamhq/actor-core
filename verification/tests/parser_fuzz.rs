//! Hostile-input structured fuzzing and randomized mathematical property verification
//! across all binary parsers, wire/storage codecs, and probabilistic/hashing primitives
//! in `actor-core`.
//!
//! Scale seed count via `CHAOS_SEEDS` (default `64`, e.g. `CHAOS_SEEDS=1000` for soak).

#![forbid(unsafe_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use actor_core::{
    ActorId, Codec, ConsistentHashRing, CorrelationId, CrdtData, DEFAULT_MAX_FRAME_BYTES,
    DEFAULT_REMOTE_MAX_FRAME_BYTES, DeliveryAck, DeliveryAckCodec, DeliveryOutcome, ExitReason,
    GCounter, HelloStatus, Incarnation, Instant, LWWMap, LWWRegister, LocalId, MAX_CRDT_ENTRIES,
    MAX_REMINDERS_PER_STORE, MAX_TABLET_STATE_ENTITIES, MAX_TABLET_STATE_SNAPSHOTS, MemberRecord,
    MemberStatus, NodeEpoch, NodeId, NodeSlotInfo, ORSet, PNCounter, PersistenceId,
    PhiAccrualConfig, PhiAccrualDetector, QuarantineTable, RAFT_STATE_MAGIC, RAFT_STATE_VERSION,
    REMINDER_FILE_MAGIC, REMINDER_FILE_VERSION, RaftLogEntry, RaftPersistentState,
    RaftSnapshotData, RecoveryMode, RegionId, ReminderRecord, RemoteErrorCode, RouteEpoch,
    ShardId, SpanId, TABLET_STATE_BATCH_MAGIC, TABLET_STATE_BATCH_VERSION, TabletId,
    TabletMigration, TabletSnapshotTransfer, TabletTable,
    TabletWalEntityTransfer, TabletWalEventTransfer, TellMode, TopologyCommand, TraceContext,
    TraceFlags, TraceId, WalRecordKind, WireError, WireFrame, decode_crdt_data,
    decode_frame_with_trace, decode_offset_file, decode_raft_state, decode_reminders_snapshot,
    decode_tablet_state_batch, encode_crdt_data, encode_frame_with_trace, encode_offset_file,
    encode_raft_state, encode_reminders_snapshot, pack_tablet_state_batches,
    wal_format::{
        decode_snapshot, encode_delete_marker_frame, encode_event_frame, encode_segment_header,
        encode_snapshot, encode_tagged_event_frame, scan_segment,
    },
};

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    fn fill_bytes(&mut self, buf: &mut [u8]) {
        for b in buf.iter_mut() {
            *b = (self.next_u64() & 0xFF) as u8;
        }
    }
}

fn seed_count() -> u64 {
    std::env::var("CHAOS_SEEDS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(64)
}

fn sample_member(id: u32, ipv6: bool) -> MemberRecord {
    let addr = if ipv6 {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9000 + id as u16)
    } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, id as u8)), 7000 + id as u16)
    };
    MemberRecord {
        node_id: NodeId(id),
        node_epoch: NodeEpoch(u64::from(id) * 10 + 1),
        addr,
        num_shards: 4,
        status: match id % 4 {
            0 => MemberStatus::Alive,
            1 => MemberStatus::Suspect,
            2 => MemberStatus::Unreachable,
            _ => MemberStatus::Quarantined,
        },
        incarnation: u64::from(id) + 3,
    }
}

fn sample_raft_snapshot() -> RaftSnapshotData {
    let nodes = vec![
        NodeSlotInfo {
            node_id: NodeId(1),
            num_shards: 2,
            active: true,
            quarantined_epoch: None,
        },
        NodeSlotInfo {
            node_id: NodeId(2),
            num_shards: 2,
            active: true,
            quarantined_epoch: None,
        },
    ];
    let table = TabletTable::round_robin(4, &[(NodeId(1), 2), (NodeId(2), 2)], RouteEpoch(5));
    RaftSnapshotData {
        last_included_index: 12,
        last_included_term: 3,
        voters: vec![NodeId(1), NodeId(2), NodeId(3)],
        table,
        draining: vec![TabletMigration {
            tablet: TabletId(1),
            from_node: NodeId(1),
            from_shard: ShardId(0),
            to_node: NodeId(2),
            to_shard: ShardId(1),
            drain_epoch: RouteEpoch(6),
            target_epoch: RouteEpoch(7),
        }],
        nodes,
        next_epoch: 8,
    }
}

fn all_35_wire_frames() -> Vec<WireFrame> {
    let aid1 = ActorId::new(NodeId(1), ShardId(0), LocalId(42));
    let aid2 = ActorId::new(NodeId(2), ShardId(1), LocalId(99));
    let m1 = sample_member(1, false);
    let m2 = sample_member(2, true);
    let log_entries = vec![
        RaftLogEntry {
            term: 1,
            index: 1,
            command: TopologyCommand::Noop,
        },
        RaftLogEntry {
            term: 2,
            index: 2,
            command: TopologyCommand::BeginMigration {
                tablet: TabletId(0),
                to_node: NodeId(2),
                to_shard: ShardId(1),
            },
        },
        RaftLogEntry {
            term: 2,
            index: 3,
            command: TopologyCommand::CommitMigration {
                tablet: TabletId(0),
                drain_epoch: RouteEpoch(2),
            },
        },
        RaftLogEntry {
            term: 2,
            index: 4,
            command: TopologyCommand::AbortMigration {
                tablet: TabletId(1),
                drain_epoch: RouteEpoch(3),
            },
        },
        RaftLogEntry {
            term: 3,
            index: 5,
            command: TopologyCommand::QuarantineNode {
                node_id: NodeId(3),
                node_epoch: NodeEpoch(9),
            },
        },
        RaftLogEntry {
            term: 3,
            index: 6,
            command: TopologyCommand::AddVoter { node_id: NodeId(4) },
        },
        RaftLogEntry {
            term: 3,
            index: 7,
            command: TopologyCommand::RemoveVoter { node_id: NodeId(3) },
        },
    ];

    vec![
        WireFrame::Hello {
            cluster_id: 0xDEAD_BEEF_CAFE_0001,
            node_id: NodeId(1),
            node_epoch: NodeEpoch(7),
            source_shard: ShardId(0),
            target_shard: ShardId(1),
            num_shards: 4,
            initial_credits: 64,
            max_frame_bytes: 1_048_576,
        },
        WireFrame::HelloAck {
            status: HelloStatus::Ok,
            node_id: NodeId(2),
            node_epoch: NodeEpoch(9),
            shard: ShardId(1),
            num_shards: 4,
            initial_credits: 64,
            max_frame_bytes: 1_048_576,
        },
        WireFrame::CreditGrant { credits: 32 },
        WireFrame::Ping {
            seq: 11,
            sent_ns: 123_456_789,
        },
        WireFrame::Pong {
            seq: 11,
            echoed_ns: 123_456_789,
        },
        WireFrame::ReplyOk {
            corr_id: CorrelationId(77),
            payload: b"hello-reply".to_vec(),
        },
        WireFrame::ReplyClosed {
            corr_id: CorrelationId(78),
        },
        WireFrame::ReplyError {
            corr_id: CorrelationId(79),
            code: RemoteErrorCode::DecodeFailed,
            detail: String::from("bad payload"),
        },
        WireFrame::CancelReply {
            corr_id: CorrelationId(80),
        },
        WireFrame::DeliveryAck {
            delivery_id: CorrelationId(81),
            outcome: DeliveryOutcome::NotOwner {
                current_epoch: RouteEpoch(12),
                owner_node: Some(NodeId(3)),
                owner_shard: Some(ShardId(2)),
            },
        },
        WireFrame::EntityTell {
            delivery_id: CorrelationId(82),
            mode: TellMode::TryTell,
            region_id: RegionId(5),
            tablet_id: TabletId(3),
            route_epoch: RouteEpoch(9),
            entity_key: b"order-42".to_vec(),
            payload: b"create".to_vec(),
        },
        WireFrame::ActorTell {
            delivery_id: CorrelationId(83),
            mode: TellMode::Tell,
            target: aid2,
            region_id: RegionId(6),
            payload: b"direct-msg".to_vec(),
        },
        WireFrame::EntityPassivate {
            delivery_id: CorrelationId(84),
            region_id: RegionId(5),
            tablet_id: TabletId(3),
            route_epoch: RouteEpoch(9),
            entity_key: b"order-42".to_vec(),
        },
        WireFrame::TabletEntityCount {
            corr_id: CorrelationId(85),
            region_id: RegionId(5),
            tablet_id: TabletId(3),
            route_epoch: RouteEpoch(9),
        },
        WireFrame::TabletShutdown {
            corr_id: CorrelationId(86),
            region_id: RegionId(5),
            tablet_id: TabletId(3),
            route_epoch: RouteEpoch(9),
        },
        WireFrame::GossipPing {
            seq: 1,
            sender: m1,
            digest: vec![m1, m2],
        },
        WireFrame::GossipAck {
            seq: 1,
            sender: m2,
            digest: vec![m1],
        },
        WireFrame::GossipPingReq {
            seq: 2,
            target_node: NodeId(3),
            target_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)), 7003),
            requester_node: NodeId(1),
            requester_addr: SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9001),
        },
        WireFrame::GossipPingReqAck {
            seq: 2,
            target_node: NodeId(3),
            target_epoch: NodeEpoch(5),
            ok: true,
        },
        WireFrame::WatchEntity {
            watch_id: CorrelationId(90),
            region_id: RegionId(5),
            tablet_id: TabletId(2),
            route_epoch: RouteEpoch(4),
            entity_key: b"user-1".to_vec(),
        },
        WireFrame::UnwatchEntity {
            watch_id: CorrelationId(90),
            region_id: RegionId(5),
            tablet_id: TabletId(2),
        },
        WireFrame::RemoteDown {
            watch_id: CorrelationId(90),
            actor_id: aid2,
            incarnation: Incarnation(3),
            reason: ExitReason::LinkedExit {
                source: aid1,
                reason: Box::new(ExitReason::Failed(String::from("boom"))),
            },
        },
        WireFrame::RaftRequestVote {
            term: 4,
            candidate_id: NodeId(1),
            last_log_index: 7,
            last_log_term: 3,
        },
        WireFrame::RaftRequestVoteResp {
            term: 4,
            voter_id: NodeId(2),
            vote_granted: true,
        },
        WireFrame::RaftAppendEntries {
            term: 4,
            leader_id: NodeId(1),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: log_entries,
            leader_commit: 5,
        },
        WireFrame::RaftAppendEntriesResp {
            term: 4,
            follower_id: NodeId(2),
            success: true,
            match_index: 7,
        },
        WireFrame::RaftPropose {
            corr_id: CorrelationId(101),
            command: TopologyCommand::AddVoter { node_id: NodeId(4) },
        },
        WireFrame::RaftProposeResp {
            corr_id: CorrelationId(101),
            accepted: true,
            leader_hint: Some(NodeId(1)),
            committed_index: 8,
        },
        WireFrame::RaftInstallSnapshot {
            term: 4,
            leader_id: NodeId(1),
            snapshot: sample_raft_snapshot(),
        },
        WireFrame::RaftInstallSnapshotResp {
            term: 4,
            follower_id: NodeId(4),
            success: true,
            match_index: 12,
        },
        WireFrame::TabletStateChunk {
            transfer_id: CorrelationId(200),
            region_id: RegionId(5),
            tablet_id: TabletId(1),
            target_shard: ShardId(1),
            drain_epoch: RouteEpoch(6),
            chunk_seq: 0,
            is_last: true,
            payload: b"chunk-bytes".to_vec(),
        },
        WireFrame::TabletStateAck {
            transfer_id: CorrelationId(200),
            chunk_seq: 0,
            ok: true,
        },
        WireFrame::LinkActor {
            link_id: CorrelationId(300),
            initiator: aid1,
            target: aid2,
        },
        WireFrame::UnlinkActor {
            link_id: CorrelationId(300),
            initiator: aid1,
            target: aid2,
        },
        WireFrame::RemoteExit {
            link_id: CorrelationId(300),
            source: aid1,
            target: aid2,
            reason: ExitReason::Panicked(String::from("panic-test")),
        },
        WireFrame::WatchActor {
            watch_id: CorrelationId(301),
            target: aid2,
        },
        WireFrame::UnwatchActor {
            watch_id: CorrelationId(301),
            target: aid2,
        },
        WireFrame::ServiceSync {
            node_id: NodeId(1),
            node_epoch: NodeEpoch(2),
            revision: 9,
            entries: vec![(String::from("workers"), aid1), (String::from("auth"), aid2)],
        },
        WireFrame::TopicPublish {
            topic: String::from("orders.created"),
            payload: b"evt-payload".to_vec(),
        },
        WireFrame::CrdtSync {
            key: String::from("global-counter"),
            payload: b"crdt-delta".to_vec(),
        },
    ]
}

#[test]
fn fuzz_wire_frame_all_variants_roundtrip_bitflip_truncation_and_hostile_bytes() {
    let frames = all_35_wire_frames();
    assert_eq!(frames.len(), 40, "all WireFrame variants covered");

    let trace = TraceContext::new(
        TraceId::from_u128(0x0102_0304_0506_0708_090A_0B0C_0D0E_0F10).unwrap(),
        SpanId::from_u64(0x1122_3344_5566_7788).unwrap(),
        TraceFlags::SAMPLED,
    );

    for (idx, frame) in frames.iter().enumerate() {
        for &crc in &[false, true] {
            for &with_trace in &[false, true] {
                let mut buf = Vec::new();
                let tc = with_trace.then_some(trace);
                encode_frame_with_trace(
                    frame,
                    tc,
                    crc,
                    DEFAULT_REMOTE_MAX_FRAME_BYTES,
                    &mut buf,
                )
                .expect("valid WireFrame must encode");

                let (decoded, decoded_tc, consumed) =
                    decode_frame_with_trace(&buf, DEFAULT_REMOTE_MAX_FRAME_BYTES)
                        .expect("encoded WireFrame must decode");
                assert_eq!(consumed, buf.len());
                assert_eq!(&decoded, frame, "frame mismatch at variant index {idx}");
                assert_eq!(decoded_tc, tc);

                for cut in 0..buf.len() {
                    let err = decode_frame_with_trace(&buf[..cut], DEFAULT_REMOTE_MAX_FRAME_BYTES);
                    assert!(
                        matches!(err, Err(WireError::Incomplete)),
                        "truncated frame at variant {idx} cut {cut}/{} must yield Incomplete, got {err:?}",
                        buf.len()
                    );
                }

                if crc {
                    for byte_i in 0..buf.len() {
                        for bit in 0u8..8u8 {
                            let mut mutated = buf.clone();
                            mutated[byte_i] ^= 1u8 << bit;
                            match decode_frame_with_trace(&mutated, DEFAULT_REMOTE_MAX_FRAME_BYTES)
                            {
                                Err(_) => {}
                                Ok((_, _, c)) if byte_i == 1 && bit == 0 => {
                                    assert_eq!(
                                        c,
                                        buf.len() - 4,
                                        "clearing WIRE_FLAG_CRC32C must leave 4 trailer bytes unconsumed"
                                    );
                                }
                                Ok(other) => panic!(
                                    "CRC-protected WireFrame variant {idx} byte {byte_i} bit {bit} flip went undetected: {other:?}"
                                ),
                            }
                        }
                    }
                }
            }
        }
    }

    let deep_exit = ExitReason::LinkedExit {
        source: ActorId::new(NodeId(1), ShardId(0), LocalId(1)),
        reason: Box::new(ExitReason::LinkedExit {
            source: ActorId::new(NodeId(1), ShardId(0), LocalId(2)),
            reason: Box::new(ExitReason::LinkedExit {
                source: ActorId::new(NodeId(1), ShardId(0), LocalId(3)),
                reason: Box::new(ExitReason::LinkedExit {
                    source: ActorId::new(NodeId(1), ShardId(0), LocalId(4)),
                    reason: Box::new(ExitReason::LinkedExit {
                        source: ActorId::new(NodeId(1), ShardId(0), LocalId(5)),
                        reason: Box::new(ExitReason::Normal),
                    }),
                }),
            }),
        }),
    };
    let mut deep_buf = Vec::new();
    encode_frame_with_trace(
        &WireFrame::RemoteExit {
            link_id: CorrelationId(1),
            source: ActorId::new(NodeId(1), ShardId(0), LocalId(1)),
            target: ActorId::new(NodeId(2), ShardId(0), LocalId(2)),
            reason: deep_exit,
        },
        None,
        true,
        DEFAULT_REMOTE_MAX_FRAME_BYTES,
        &mut deep_buf,
    )
    .expect("deep exit encodes capped");
    let (decoded_deep, _, _) =
        decode_frame_with_trace(&deep_buf, DEFAULT_REMOTE_MAX_FRAME_BYTES)
            .expect("capped deep exit decodes without stack overflow");
    assert!(matches!(decoded_deep, WireFrame::RemoteExit { .. }));

    let mut rng = SplitMix64::new(0xA11C_E501);
    let iterations = seed_count() * 64;
    for _ in 0..iterations {
        let len = rng.gen_range(256);
        let mut raw = vec![0u8; len];
        rng.fill_bytes(&mut raw);
        let _ = decode_frame_with_trace(&raw, 4096);
    }

    for kind in 0u8..=255u8 {
        let bomb = [kind, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0x7F];
        assert!(matches!(
            decode_frame_with_trace(&bomb, 4096),
            Err(WireError::FrameTooLarge { .. }) | Err(WireError::UnknownFrameKind(_))
        ));
    }
}

#[test]
fn fuzz_wal_segment_snapshot_and_offset_recovery() {
    let mut seg = Vec::new();
    seg.extend_from_slice(&encode_segment_header());
    let mut offsets = vec![seg.len()];

    encode_event_frame(
        "order-1",
        1,
        100,
        b"created",
        DEFAULT_MAX_FRAME_BYTES,
        &mut seg,
    )
    .unwrap();
    offsets.push(seg.len());

    encode_tagged_event_frame(
        "order-1",
        2,
        200,
        &["orders", "vip", "orders"],
        b"paid",
        DEFAULT_MAX_FRAME_BYTES,
        &mut seg,
    )
    .unwrap();
    offsets.push(seg.len());

    encode_delete_marker_frame("order-1", 1, 300, DEFAULT_MAX_FRAME_BYTES, &mut seg).unwrap();
    offsets.push(seg.len());

    let strict = scan_segment(&seg, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).unwrap();
    assert_eq!(strict.frames.len(), 3);
    assert_eq!(strict.frames[0].kind, WalRecordKind::Event);
    assert_eq!(strict.frames[1].kind, WalRecordKind::TaggedEvent);
    assert_eq!(strict.frames[2].kind, WalRecordKind::DeleteTo);
    assert_eq!(strict.valid_end_offset, seg.len());
    assert_eq!(strict.truncated_tail_bytes, 0);

    for cut in 16..seg.len() {
        let expected_frames = offsets.iter().filter(|&&o| o <= cut).count() - 1;
        let expected_end = offsets[expected_frames];
        let recovered =
            scan_segment(&seg[..cut], DEFAULT_MAX_FRAME_BYTES, RecoveryMode::TruncateTail).unwrap();
        assert_eq!(recovered.frames.len(), expected_frames);
        assert_eq!(recovered.valid_end_offset, expected_end);
        assert_eq!(recovered.truncated_tail_bytes, cut - expected_end);
        if cut != expected_end {
            assert!(scan_segment(&seg[..cut], DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).is_err());
        }
    }

    for byte_i in 0..seg.len() {
        let mut flipped = seg.clone();
        flipped[byte_i] ^= 1u8 << (byte_i % 8);
        assert!(
            scan_segment(&flipped, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).is_err(),
            "WAL single-bit flip at byte {byte_i} went undetected under Strict"
        );
    }

    let mut snap = Vec::new();
    encode_snapshot(
        "order-1",
        42,
        999_999,
        b"snap-state-payload",
        DEFAULT_MAX_FRAME_BYTES,
        &mut snap,
    )
    .unwrap();
    let decoded_snap = decode_snapshot(&snap, DEFAULT_MAX_FRAME_BYTES).unwrap();
    assert_eq!(decoded_snap.persistence_id, "order-1");
    assert_eq!(decoded_snap.seq_nr, 42);
    assert_eq!(decoded_snap.payload, b"snap-state-payload");
    for byte_i in 0..snap.len() {
        let mut bad = snap.clone();
        bad[byte_i] ^= 1u8 << (byte_i % 8);
        assert!(decode_snapshot(&bad, DEFAULT_MAX_FRAME_BYTES).is_err());
    }

    let off = encode_offset_file(7, 123_456);
    assert_eq!(decode_offset_file(&off), Ok((7, 123_456)));
    for byte_i in 0..off.len() {
        let mut bad = off;
        bad[byte_i] ^= 1u8 << (byte_i % 8);
        assert!(decode_offset_file(&bad).is_err());
    }

    let mut rng = SplitMix64::new(0x5A1_0002);
    let iterations = seed_count() * 64;
    for _ in 0..iterations {
        let len = rng.gen_range(256);
        let mut raw = vec![0u8; len];
        rng.fill_bytes(&mut raw);
        let _ = scan_segment(&raw, 4096, RecoveryMode::TruncateTail);
        let _ = scan_segment(&raw, 4096, RecoveryMode::Strict);
        let _ = decode_snapshot(&raw, 4096);
        let _ = decode_offset_file(&raw);
    }
}

#[test]
fn fuzz_raft_state_transfer_crdt_reminder_and_ack_codecs() {
    let raft_state = RaftPersistentState {
        current_term: 7,
        voted_for: Some(NodeId(2)),
        snapshot: Some(sample_raft_snapshot()),
        log: vec![RaftLogEntry {
            term: 7,
            index: 13,
            command: TopologyCommand::AddVoter { node_id: NodeId(4) },
        }],
    };
    let mut raft_bytes = Vec::new();
    encode_raft_state(&raft_state, &mut raft_bytes).unwrap();
    assert_eq!(decode_raft_state(&raft_bytes).unwrap(), raft_state);
    for cut in 0..raft_bytes.len() {
        assert!(decode_raft_state(&raft_bytes[..cut]).is_err());
    }
    for byte_i in 0..raft_bytes.len() {
        let mut bad = raft_bytes.clone();
        bad[byte_i] ^= 1u8 << (byte_i % 8);
        assert!(
            decode_raft_state(&bad).is_err(),
            "Raft state single-bit flip at byte {byte_i} went undetected"
        );
    }

    let snapshots = vec![
        TabletSnapshotTransfer {
            persistence_id: String::from("e-1"),
            seq_nr: 5,
            timestamp_ns: 1000,
            payload: vec![1, 2, 3, 4],
        },
        TabletSnapshotTransfer {
            persistence_id: String::from("e-2"),
            seq_nr: 9,
            timestamp_ns: 2000,
            payload: vec![9; 32],
        },
    ];
    let wal_entities = vec![TabletWalEntityTransfer {
        persistence_id: String::from("e-1"),
        deleted_to: 5,
        events: vec![
            TabletWalEventTransfer {
                seq_nr: 6,
                timestamp_ns: 1100,
                payload: b"ev6".to_vec(),
            },
            TabletWalEventTransfer {
                seq_nr: 7,
                timestamp_ns: 1200,
                payload: b"ev7".to_vec(),
            },
        ],
    }];
    let packed = pack_tablet_state_batches(snapshots.clone(), wal_entities, 128).unwrap();
    assert!(!packed.is_empty());
    let mut unpacked_snaps = Vec::new();
    let mut unpacked_events = 0usize;
    for enc in &packed {
        assert!(enc.len() <= 128);
        let dec = decode_tablet_state_batch(enc).unwrap();
        for cut in 0..enc.len() {
            assert!(decode_tablet_state_batch(&enc[..cut]).is_err());
        }
        unpacked_snaps.extend(dec.snapshots);
        for e in dec.wal_entities {
            unpacked_events += e.events.len();
        }
    }
    assert_eq!(unpacked_snaps, snapshots);
    assert_eq!(unpacked_events, 2);

    let mut gc = GCounter::new();
    let _ = gc.increment(NodeId(1), 10);
    let _ = gc.increment(NodeId(2), 20);
    let mut pn = PNCounter::new();
    let _ = pn.increment(NodeId(1), 50);
    let _ = pn.decrement(NodeId(2), 13);
    let mut reg = LWWRegister::new();
    let _ = reg.set_at(NodeId(1), 99, b"val".to_vec());
    let mut set = ORSet::new();
    let _ = set.add(NodeId(1), b"a".to_vec());
    let _ = set.add(NodeId(2), b"b".to_vec());
    let _ = set.remove(&b"a".to_vec());
    let mut map = LWWMap::new();
    let _ = map.put_at(NodeId(1), 10, b"k1".to_vec(), b"v1".to_vec());
    let _ = map.remove(NodeId(2), b"k2".to_vec());

    let crdts = vec![
        CrdtData::GCounter(gc),
        CrdtData::PNCounter(pn),
        CrdtData::LWWRegister(reg),
        CrdtData::ORSet(set),
        CrdtData::LWWMap(map),
    ];
    for c in &crdts {
        let mut enc = Vec::new();
        encode_crdt_data(c, &mut enc).unwrap();
        let dec = decode_crdt_data(&enc).unwrap();
        assert_eq!(&dec, c);
        for cut in 0..enc.len() {
            assert!(decode_crdt_data(&enc[..cut]).is_err());
        }
    }

    let reminders = vec![
        ReminderRecord {
            entity_key: b"acc-1".to_vec(),
            name: String::from("daily-billing"),
            due_at_ms: 10_000,
            period_ms: Some(86_400_000),
            payload: b"charge".to_vec(),
        },
        ReminderRecord {
            entity_key: b"acc-2".to_vec(),
            name: String::from("once-alert"),
            due_at_ms: 25_000,
            period_ms: None,
            payload: Vec::new(),
        },
    ];
    let mut rem_bytes = Vec::new();
    encode_reminders_snapshot(&reminders, &mut rem_bytes).unwrap();
    assert_eq!(decode_reminders_snapshot(&rem_bytes).unwrap(), reminders);
    for cut in 0..rem_bytes.len() {
        assert!(decode_reminders_snapshot(&rem_bytes[..cut]).is_err());
    }
    for byte_i in 0..rem_bytes.len() {
        let mut bad = rem_bytes.clone();
        bad[byte_i] ^= 1u8 << (byte_i % 8);
        assert!(decode_reminders_snapshot(&bad).is_err());
    }

    let mut transfer_bomb = Vec::new();
    transfer_bomb.extend_from_slice(&TABLET_STATE_BATCH_MAGIC);
    transfer_bomb.extend_from_slice(&TABLET_STATE_BATCH_VERSION.to_le_bytes());
    transfer_bomb.extend_from_slice(&0u16.to_le_bytes());
    transfer_bomb.extend_from_slice(&((MAX_TABLET_STATE_SNAPSHOTS + 1) as u32).to_le_bytes());
    transfer_bomb.extend_from_slice(&((MAX_TABLET_STATE_ENTITIES + 1) as u32).to_le_bytes());
    assert!(decode_tablet_state_batch(&transfer_bomb).is_err());

    let mut crdt_bomb = vec![1u8];
    crdt_bomb.extend_from_slice(&((MAX_CRDT_ENTRIES + 1) as u32).to_le_bytes());
    assert!(decode_crdt_data(&crdt_bomb).is_err());

    let mut rem_bomb = Vec::new();
    rem_bomb.extend_from_slice(&REMINDER_FILE_MAGIC);
    rem_bomb.extend_from_slice(&REMINDER_FILE_VERSION.to_le_bytes());
    let body = ((MAX_REMINDERS_PER_STORE + 1) as u32).to_le_bytes();
    let crc = actor_core::crc32c(&body);
    rem_bomb.extend_from_slice(&crc.to_le_bytes());
    rem_bomb.extend_from_slice(&body);
    assert!(decode_reminders_snapshot(&rem_bomb).is_err());

    let mut raft_bomb = Vec::new();
    raft_bomb.extend_from_slice(&RAFT_STATE_MAGIC);
    raft_bomb.extend_from_slice(&RAFT_STATE_VERSION.to_le_bytes());
    raft_bomb.extend_from_slice(&0u16.to_le_bytes());
    raft_bomb.extend_from_slice(&1u64.to_le_bytes());
    raft_bomb.push(0);
    raft_bomb.extend_from_slice(&0u32.to_le_bytes());
    raft_bomb.push(0);
    raft_bomb.extend_from_slice(&u32::MAX.to_le_bytes());
    let rcrc = actor_core::crc32c(&raft_bomb);
    raft_bomb.extend_from_slice(&rcrc.to_le_bytes());
    assert!(decode_raft_state(&raft_bomb).is_err());

    let ack = DeliveryAck {
        producer_id: PersistenceId::new("prod-42"),
        confirmed_seq_nr: 987_654_321,
    };
    let mut ack_bytes = Vec::new();
    DeliveryAckCodec.encode(&ack, &mut ack_bytes).unwrap();
    assert_eq!(DeliveryAckCodec.decode(&ack_bytes).unwrap(), ack);
    for cut in 0..ack_bytes.len() {
        assert!(DeliveryAckCodec.decode(&ack_bytes[..cut]).is_err());
    }

    let mut rng = SplitMix64::new(0xC0DE_0003);
    let iterations = seed_count() * 64;
    for _ in 0..iterations {
        let len = rng.gen_range(256);
        let mut raw = vec![0u8; len];
        rng.fill_bytes(&mut raw);
        let _ = decode_raft_state(&raw);
        let _ = decode_tablet_state_batch(&raw);
        let _ = decode_crdt_data(&raw);
        let _ = decode_reminders_snapshot(&raw);
        let _ = DeliveryAckCodec.decode(&raw);
    }
}

#[test]
fn property_phi_accrual_detector_monotonicity_finiteness_and_threshold_detection() {
    for seed in 0..seed_count() {
        let mut rng = SplitMix64::new(seed ^ 0xF1A0_2026);
        let pause_ms = 50 + (rng.next_u64() % 300);
        let cfg = PhiAccrualConfig {
            threshold: 4.0 + (rng.next_u64() % 12) as f64,
            max_sample_size: 8 + rng.gen_range(64),
            min_std_deviation: Duration::from_millis(10 + (rng.next_u64() % 100)),
            acceptable_heartbeat_pause: Duration::from_millis(pause_ms),
            first_heartbeat_estimate: Duration::from_millis(100 + (rng.next_u64() % 400)),
        };
        let mut det = PhiAccrualDetector::new(cfg);
        assert_eq!(det.phi(Instant::from_nanos(0)), 0.0);
        assert_eq!(det.phi(Instant::from_nanos(u64::MAX)), 0.0);

        let mut now_ms = 1_000u64;
        for _ in 0..80 {
            det.heartbeat(Instant::from_nanos(now_ms * 1_000_000));
            let within = det.phi(Instant::from_nanos((now_ms + pause_ms) * 1_000_000));
            assert!(
                within.is_finite() && within == 0.0,
                "seed={seed}: phi within acceptable pause must be 0.0, got {within}"
            );
            assert!(det.is_available(Instant::from_nanos((now_ms + pause_ms) * 1_000_000)));
            now_ms += 100 + (rng.next_u64() % 150);
        }

        let last_ms = now_ms - 100;
        let mut prev_phi = 0.0f64;
        for silence_ms in (0..=60_000u64).step_by(250) {
            let t = Instant::from_nanos((last_ms + silence_ms) * 1_000_000);
            let phi = det.phi(t);
            assert!(
                phi.is_finite() && (0.0..=300.0).contains(&phi),
                "seed={seed}: phi out of finite [0, 300] range: {phi}"
            );
            assert!(
                phi + 1e-9 >= prev_phi,
                "seed={seed}: phi regressed from {prev_phi} to {phi} at silence={silence_ms}ms"
            );
            prev_phi = phi;
        }
        let far = Instant::from_nanos((last_ms + 300_000) * 1_000_000);
        assert!(
            !det.is_available(far),
            "seed={seed}: prolonged silence must eventually mark peer unavailable"
        );
    }
}

#[test]
fn property_quarantine_table_monotonic_fencing_and_bounded_capacity() {
    for seed in 0..seed_count() {
        let mut rng = SplitMix64::new(seed ^ 0x4A2A_712E);
        let cap = 4 + rng.gen_range(24);
        let mut table = QuarantineTable::new(cap);
        let mut exact_max: BTreeMap<NodeId, u64> = BTreeMap::new();

        for step in 0..400 {
            let node = NodeId(1 + (rng.next_u64() % (cap as u64 * 2)) as u32);
            let epoch = NodeEpoch(1 + (rng.next_u64() % 50));
            let prev = table.quarantined_epoch(node);
            let advanced = table.quarantine(node, epoch);

            assert!(
                table.len() <= cap,
                "seed={seed} step={step}: QuarantineTable exceeded cap {cap}"
            );
            assert!(
                table.is_quarantined(node, epoch),
                "seed={seed} step={step}: newly quarantined (node, epoch) must be fenced"
            );
            assert!(
                table.is_quarantined(node, NodeEpoch(epoch.as_u64().saturating_sub(1))),
                "seed={seed} step={step}: all older epochs must also be fenced"
            );
            let after = table.quarantined_epoch(node).unwrap();
            if let Some(p) = prev {
                assert!(
                    after >= p,
                    "seed={seed} step={step}: quarantine epoch regressed {p:?} -> {after:?}"
                );
                assert_eq!(advanced, epoch > p);
            } else {
                assert!(advanced);
            }
            assert!(
                !table.is_quarantined(node, NodeEpoch(after.as_u64().saturating_add(1))),
                "seed={seed} step={step}: fresh higher incarnation must not be pre-quarantined"
            );

            let e = exact_max.entry(node).or_insert(0);
            if epoch.as_u64() > *e {
                *e = epoch.as_u64();
            }
        }
    }
}

#[test]
fn property_consistent_hash_ring_order_independence_and_minimal_remapping() {
    for seed in 0..seed_count() {
        let mut rng = SplitMix64::new(seed ^ 0xC051_57E7);
        let mut actors: Vec<ActorId> = (1u32..=5)
            .map(|i| ActorId::new(NodeId(i), ShardId((i % 2) as u16), LocalId(u64::from(i) * 17)))
            .collect();

        let base_ring = ConsistentHashRing::from_actor_ids(&actors, 32);
        let base_map: Vec<ActorId> = (0u64..200)
            .map(|k| actors[base_ring.pick_index(&k).unwrap()])
            .collect();

        for i in (1..actors.len()).rev() {
            let j = rng.gen_range(i + 1);
            actors.swap(i, j);
        }
        let perm_ring = ConsistentHashRing::from_actor_ids(&actors, 32);
        for (k, &expected_actor) in base_map.iter().enumerate() {
            let picked = actors[perm_ring.pick_index(&(k as u64)).unwrap()];
            assert_eq!(
                picked, expected_actor,
                "seed={seed}: ring placement must be invariant under ActorId insertion permutation"
            );
        }

        let extra = ActorId::new(NodeId(99), ShardId(0), LocalId(999));
        let mut expanded = actors.clone();
        expanded.push(extra);
        let expanded_ring = ConsistentHashRing::from_actor_ids(&expanded, 32);
        let mut moved_to_extra = 0usize;
        for (k, &prev_actor) in base_map.iter().enumerate() {
            let picked = expanded[expanded_ring.pick_index(&(k as u64)).unwrap()];
            if picked != prev_actor {
                assert_eq!(
                    picked, extra,
                    "seed={seed}: adding a node must NEVER remap keys between two existing nodes"
                );
                moved_to_extra += 1;
            }
        }
        assert!(
            moved_to_extra > 0 && moved_to_extra < 100,
            "seed={seed}: adding 6th node should move a bounded fraction of keys, moved {moved_to_extra}/200"
        );

        let removed = actors[0];
        let shrunk: Vec<ActorId> = actors[1..].to_vec();
        let shrunk_ring = ConsistentHashRing::from_actor_ids(&shrunk, 32);
        let live_set: BTreeSet<ActorId> = shrunk.iter().copied().collect();
        for (k, &prev_actor) in base_map.iter().enumerate() {
            let picked = shrunk[shrunk_ring.pick_index(&(k as u64)).unwrap()];
            assert!(live_set.contains(&picked));
            if prev_actor != removed {
                assert_eq!(
                    picked, prev_actor,
                    "seed={seed}: removing a node must ONLY remap keys that belonged to the removed node"
                );
            }
        }
    }
}
