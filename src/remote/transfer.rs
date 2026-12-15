//! `#![no_std]` compact binary batch framing for local-NVMe `PersistentActor`
//! tablet state streaming during cross-node tablet migration (Milestone 2.5).
//!
//! Encodes entity snapshots and retained WAL events (with exact sequence numbers,
//! timestamps, and `deleted_to` retention watermarks) into strictly bounded chunks
//! suitable for `WireFrame::TabletStateChunk` transfer between Phase 1 drain and
//! Phase 2 `CommitMigration`.

use alloc::{string::String, vec::Vec};

use crate::{persistence::MAX_PERSISTENCE_ID_BYTES, remote::wire::WireError};

/// 4-byte magic prefix for an encoded [`TabletStateBatch`].
pub const TABLET_STATE_BATCH_MAGIC: [u8; 4] = *b"GTSB";

/// Current binary format version for [`TabletStateBatch`].
pub const TABLET_STATE_BATCH_VERSION: u16 = 1;

/// Maximum snapshots permitted in a single [`TabletStateBatch`].
pub const MAX_TABLET_STATE_SNAPSHOTS: usize = 65_536;

/// Maximum WAL entity entries permitted in a single [`TabletStateBatch`].
pub const MAX_TABLET_STATE_ENTITIES: usize = 65_536;

/// Maximum WAL events permitted for a single entity in one [`TabletStateBatch`].
pub const MAX_TABLET_STATE_EVENTS_PER_ENTITY: usize = 65_536;

const BATCH_HEADER_LEN: usize = 4 + 2 + 2 + 4 + 4;

/// Raw snapshot record transferred during local-NVMe tablet state streaming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletSnapshotTransfer {
    /// Entity persistence identifier string.
    pub persistence_id: String,
    /// Monotonic snapshot sequence number.
    pub seq_nr: u64,
    /// Original creation timestamp in nanoseconds since Unix epoch.
    pub timestamp_ns: u64,
    /// Raw serialized snapshot bytes.
    pub payload: Vec<u8>,
}

/// Raw WAL event record transferred during local-NVMe tablet state streaming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletWalEventTransfer {
    /// Exact monotonic sequence number for the entity.
    pub seq_nr: u64,
    /// Original event timestamp in nanoseconds since Unix epoch.
    pub timestamp_ns: u64,
    /// Raw serialized event bytes.
    pub payload: Vec<u8>,
}

/// Per-entity WAL state (retention watermark + retained events) transferred during migration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletWalEntityTransfer {
    /// Entity persistence identifier string.
    pub persistence_id: String,
    /// Highest deleted/superseded sequence watermark (`0` if none).
    pub deleted_to: u64,
    /// Retained raw WAL events with `seq_nr > deleted_to`.
    pub events: Vec<TabletWalEventTransfer>,
}

/// Self-describing binary chunk payload containing exported tablet snapshots and WAL entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TabletStateBatch {
    /// Exported entity snapshots in this batch.
    pub snapshots: Vec<TabletSnapshotTransfer>,
    /// Exported entity WAL entries in this batch.
    pub wal_entities: Vec<TabletWalEntityTransfer>,
}

impl TabletStateBatch {
    /// Returns `true` when this batch contains neither snapshots nor WAL entities.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.snapshots.is_empty() && self.wal_entities.is_empty()
    }
}

/// Computes the exact encoded byte length of a [`TabletSnapshotTransfer`].
#[inline]
pub fn snapshot_transfer_encoded_len(snap: &TabletSnapshotTransfer) -> usize {
    2usize
        .saturating_add(snap.persistence_id.len())
        .saturating_add(8)
        .saturating_add(8)
        .saturating_add(4)
        .saturating_add(snap.payload.len())
}

/// Computes the exact encoded byte length of a single [`TabletWalEventTransfer`].
#[inline]
pub fn wal_event_transfer_encoded_len(ev: &TabletWalEventTransfer) -> usize {
    8usize
        .saturating_add(8)
        .saturating_add(4)
        .saturating_add(ev.payload.len())
}

/// Computes the exact encoded byte length of a [`TabletWalEntityTransfer`] header (excluding events).
#[inline]
pub fn wal_entity_header_encoded_len(persistence_id_len: usize) -> usize {
    2usize
        .saturating_add(persistence_id_len)
        .saturating_add(8)
        .saturating_add(4)
}

/// Encodes `batch` into `out`, enforcing `max_bytes`.
///
/// Atomic on error: truncates `out` back to its starting length if encoding fails.
pub fn encode_tablet_state_batch(
    batch: &TabletStateBatch,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    let start = out.len();
    if let Err(err) = encode_batch_inner(batch, max_bytes, start, out) {
        out.truncate(start);
        return Err(err);
    }
    Ok(())
}

fn encode_batch_inner(
    batch: &TabletStateBatch,
    max_bytes: usize,
    start: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    if batch.snapshots.len() > MAX_TABLET_STATE_SNAPSHOTS {
        return Err(WireError::FrameTooLarge {
            len: batch.snapshots.len(),
            max: MAX_TABLET_STATE_SNAPSHOTS,
        });
    }
    if batch.wal_entities.len() > MAX_TABLET_STATE_ENTITIES {
        return Err(WireError::FrameTooLarge {
            len: batch.wal_entities.len(),
            max: MAX_TABLET_STATE_ENTITIES,
        });
    }
    if BATCH_HEADER_LEN > max_bytes {
        return Err(WireError::FrameTooLarge {
            len: BATCH_HEADER_LEN,
            max: max_bytes,
        });
    }

    out.extend_from_slice(&TABLET_STATE_BATCH_MAGIC);
    out.extend_from_slice(&TABLET_STATE_BATCH_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&(batch.snapshots.len() as u32).to_le_bytes());
    out.extend_from_slice(&(batch.wal_entities.len() as u32).to_le_bytes());

    for snap in &batch.snapshots {
        if snap.persistence_id.is_empty() || snap.persistence_id.len() > MAX_PERSISTENCE_ID_BYTES {
            return Err(WireError::FrameTooLarge {
                len: snap.persistence_id.len(),
                max: MAX_PERSISTENCE_ID_BYTES,
            });
        }
        let needed = snapshot_transfer_encoded_len(snap);
        let written = out.len() - start;
        if written.saturating_add(needed) > max_bytes {
            return Err(WireError::FrameTooLarge {
                len: written.saturating_add(needed),
                max: max_bytes,
            });
        }
        let pid_len = u16::try_from(snap.persistence_id.len()).map_err(|_| {
            WireError::FrameTooLarge {
                len: snap.persistence_id.len(),
                max: MAX_PERSISTENCE_ID_BYTES,
            }
        })?;
        let payload_len =
            u32::try_from(snap.payload.len()).map_err(|_| WireError::FrameTooLarge {
                len: snap.payload.len(),
                max: max_bytes,
            })?;
        out.extend_from_slice(&pid_len.to_le_bytes());
        out.extend_from_slice(snap.persistence_id.as_bytes());
        out.extend_from_slice(&snap.seq_nr.to_le_bytes());
        out.extend_from_slice(&snap.timestamp_ns.to_le_bytes());
        out.extend_from_slice(&payload_len.to_le_bytes());
        out.extend_from_slice(&snap.payload);
    }

    for ent in &batch.wal_entities {
        if ent.persistence_id.is_empty() || ent.persistence_id.len() > MAX_PERSISTENCE_ID_BYTES {
            return Err(WireError::FrameTooLarge {
                len: ent.persistence_id.len(),
                max: MAX_PERSISTENCE_ID_BYTES,
            });
        }
        if ent.events.len() > MAX_TABLET_STATE_EVENTS_PER_ENTITY {
            return Err(WireError::FrameTooLarge {
                len: ent.events.len(),
                max: MAX_TABLET_STATE_EVENTS_PER_ENTITY,
            });
        }
        let header_len = wal_entity_header_encoded_len(ent.persistence_id.len());
        let written = out.len() - start;
        if written.saturating_add(header_len) > max_bytes {
            return Err(WireError::FrameTooLarge {
                len: written.saturating_add(header_len),
                max: max_bytes,
            });
        }
        let pid_len = u16::try_from(ent.persistence_id.len()).map_err(|_| {
            WireError::FrameTooLarge {
                len: ent.persistence_id.len(),
                max: MAX_PERSISTENCE_ID_BYTES,
            }
        })?;
        out.extend_from_slice(&pid_len.to_le_bytes());
        out.extend_from_slice(ent.persistence_id.as_bytes());
        out.extend_from_slice(&ent.deleted_to.to_le_bytes());
        out.extend_from_slice(&(ent.events.len() as u32).to_le_bytes());

        for ev in &ent.events {
            let ev_len = wal_event_transfer_encoded_len(ev);
            let cur_written = out.len() - start;
            if cur_written.saturating_add(ev_len) > max_bytes {
                return Err(WireError::FrameTooLarge {
                    len: cur_written.saturating_add(ev_len),
                    max: max_bytes,
                });
            }
            let payload_len =
                u32::try_from(ev.payload.len()).map_err(|_| WireError::FrameTooLarge {
                    len: ev.payload.len(),
                    max: max_bytes,
                })?;
            out.extend_from_slice(&ev.seq_nr.to_le_bytes());
            out.extend_from_slice(&ev.timestamp_ns.to_le_bytes());
            out.extend_from_slice(&payload_len.to_le_bytes());
            out.extend_from_slice(&ev.payload);
        }
    }

    Ok(())
}

/// Validates the 16-byte header of a [`TabletStateBatch`] before allocating any collections.
pub(crate) fn validate_tablet_state_batch_header(bytes: &[u8]) -> Result<(usize, usize), WireError> {
    if bytes.len() < BATCH_HEADER_LEN {
        return Err(WireError::TruncatedBody);
    }
    let mut pos = 0usize;
    let magic = read_exact(bytes, &mut pos, 4)?;
    if magic != TABLET_STATE_BATCH_MAGIC {
        let mut full = [0u8; 8];
        full[..4].copy_from_slice(magic);
        return Err(WireError::BadMagic(full));
    }
    let version = read_u16(bytes, &mut pos)?;
    if version != TABLET_STATE_BATCH_VERSION {
        return Err(WireError::UnsupportedVersion(version));
    }
    let reserved = read_u16(bytes, &mut pos)?;
    if reserved != 0 {
        return Err(WireError::InvalidReservedBytes(reserved));
    }
    let snap_count = read_u32(bytes, &mut pos)? as usize;
    let ent_count = read_u32(bytes, &mut pos)? as usize;

    if snap_count > MAX_TABLET_STATE_SNAPSHOTS {
        return Err(WireError::FrameTooLarge {
            len: snap_count,
            max: MAX_TABLET_STATE_SNAPSHOTS,
        });
    }
    if ent_count > MAX_TABLET_STATE_ENTITIES {
        return Err(WireError::FrameTooLarge {
            len: ent_count,
            max: MAX_TABLET_STATE_ENTITIES,
        });
    }
    if snap_count.saturating_mul(23) > bytes.len().saturating_sub(pos) {
        return Err(WireError::TruncatedBody);
    }
    Ok((snap_count, ent_count))
}

/// Decodes a [`TabletStateBatch`] from `bytes`, validating every length bound before
/// any heap allocation and verifying UTF-8 persistence IDs and zero trailing bytes.
pub fn decode_tablet_state_batch(bytes: &[u8]) -> Result<TabletStateBatch, WireError> {
    let (snap_count, ent_count) = validate_tablet_state_batch_header(bytes)?;
    let mut pos = BATCH_HEADER_LEN;

    let mut snapshots = Vec::with_capacity(snap_count);
    for _ in 0..snap_count {
        let pid_len = read_u16(bytes, &mut pos)? as usize;
        if pid_len == 0 || pid_len > MAX_PERSISTENCE_ID_BYTES {
            return Err(WireError::FrameTooLarge {
                len: pid_len,
                max: MAX_PERSISTENCE_ID_BYTES,
            });
        }
        let pid_bytes = read_exact(bytes, &mut pos, pid_len)?;
        let pid_str = core::str::from_utf8(pid_bytes).map_err(|_| WireError::InvalidUtf8)?;
        let seq_nr = read_u64(bytes, &mut pos)?;
        let timestamp_ns = read_u64(bytes, &mut pos)?;
        let payload_len = read_u32(bytes, &mut pos)? as usize;
        let payload = read_exact(bytes, &mut pos, payload_len)?.to_vec();
        snapshots.push(TabletSnapshotTransfer {
            persistence_id: String::from(pid_str),
            seq_nr,
            timestamp_ns,
            payload,
        });
    }

    if ent_count.saturating_mul(15) > bytes.len().saturating_sub(pos) {
        return Err(WireError::TruncatedBody);
    }

    let mut wal_entities = Vec::with_capacity(ent_count);
    for _ in 0..ent_count {
        let pid_len = read_u16(bytes, &mut pos)? as usize;
        if pid_len == 0 || pid_len > MAX_PERSISTENCE_ID_BYTES {
            return Err(WireError::FrameTooLarge {
                len: pid_len,
                max: MAX_PERSISTENCE_ID_BYTES,
            });
        }
        let pid_bytes = read_exact(bytes, &mut pos, pid_len)?;
        let pid_str = core::str::from_utf8(pid_bytes).map_err(|_| WireError::InvalidUtf8)?;
        let deleted_to = read_u64(bytes, &mut pos)?;
        let event_count = read_u32(bytes, &mut pos)? as usize;
        if event_count > MAX_TABLET_STATE_EVENTS_PER_ENTITY {
            return Err(WireError::FrameTooLarge {
                len: event_count,
                max: MAX_TABLET_STATE_EVENTS_PER_ENTITY,
            });
        }
        if event_count.saturating_mul(20) > bytes.len().saturating_sub(pos) {
            return Err(WireError::TruncatedBody);
        }
        let mut events = Vec::with_capacity(event_count);
        for _ in 0..event_count {
            let seq_nr = read_u64(bytes, &mut pos)?;
            let timestamp_ns = read_u64(bytes, &mut pos)?;
            let payload_len = read_u32(bytes, &mut pos)? as usize;
            let payload = read_exact(bytes, &mut pos, payload_len)?.to_vec();
            events.push(TabletWalEventTransfer {
                seq_nr,
                timestamp_ns,
                payload,
            });
        }
        wal_entities.push(TabletWalEntityTransfer {
            persistence_id: String::from(pid_str),
            deleted_to,
            events,
        });
    }

    if pos != bytes.len() {
        return Err(WireError::TrailingBytes(bytes.len() - pos));
    }

    Ok(TabletStateBatch {
        snapshots,
        wal_entities,
    })
}

/// Packs exported snapshots and WAL entities into one or more bounded binary
/// [`TabletStateBatch`] chunks, each guaranteed to be `<= max_chunk_bytes`.
///
/// Automatically splits large entity event histories across consecutive chunks while
/// preserving exact `deleted_to` watermarks and event ordering. Returns an empty `Vec`
/// when both `snapshots` and `wal_entities` are empty.
pub fn pack_tablet_state_batches(
    snapshots: Vec<TabletSnapshotTransfer>,
    wal_entities: Vec<TabletWalEntityTransfer>,
    max_chunk_bytes: usize,
) -> Result<Vec<Vec<u8>>, WireError> {
    if snapshots.is_empty() && wal_entities.is_empty() {
        return Ok(Vec::new());
    }
    if max_chunk_bytes <= BATCH_HEADER_LEN {
        return Err(WireError::FrameTooLarge {
            len: BATCH_HEADER_LEN,
            max: max_chunk_bytes,
        });
    }

    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut current = TabletStateBatch::default();
    let mut current_size = BATCH_HEADER_LEN;

    let flush_batch = |chunks: &mut Vec<Vec<u8>>,
                       current: &mut TabletStateBatch,
                       current_size: &mut usize|
     -> Result<(), WireError> {
        if !current.is_empty() {
            let mut buf = Vec::with_capacity(*current_size);
            encode_tablet_state_batch(current, max_chunk_bytes, &mut buf)?;
            chunks.push(buf);
            *current = TabletStateBatch::default();
            *current_size = BATCH_HEADER_LEN;
        }
        Ok(())
    };

    for snap in snapshots {
        let item_len = snapshot_transfer_encoded_len(&snap);
        if BATCH_HEADER_LEN.saturating_add(item_len) > max_chunk_bytes {
            return Err(WireError::FrameTooLarge {
                len: BATCH_HEADER_LEN.saturating_add(item_len),
                max: max_chunk_bytes,
            });
        }
        if current_size.saturating_add(item_len) > max_chunk_bytes
            || current.snapshots.len() >= MAX_TABLET_STATE_SNAPSHOTS
        {
            flush_batch(&mut chunks, &mut current, &mut current_size)?;
        }
        current_size = current_size.saturating_add(item_len);
        current.snapshots.push(snap);
    }

    for ent in wal_entities {
        let header_len = wal_entity_header_encoded_len(ent.persistence_id.len());
        if BATCH_HEADER_LEN.saturating_add(header_len) > max_chunk_bytes {
            return Err(WireError::FrameTooLarge {
                len: BATCH_HEADER_LEN.saturating_add(header_len),
                max: max_chunk_bytes,
            });
        }

        if ent.events.is_empty() {
            if current_size.saturating_add(header_len) > max_chunk_bytes
                || current.wal_entities.len() >= MAX_TABLET_STATE_ENTITIES
            {
                flush_batch(&mut chunks, &mut current, &mut current_size)?;
            }
            current_size = current_size.saturating_add(header_len);
            current.wal_entities.push(ent);
            continue;
        }

        let mut remaining_deleted_to = ent.deleted_to;
        let pid = ent.persistence_id;
        let mut iter = ent.events.into_iter().peekable();

        while iter.peek().is_some() {
            let first_ev_len = wal_event_transfer_encoded_len(iter.peek().expect("peeked"));
            if BATCH_HEADER_LEN
                .saturating_add(header_len)
                .saturating_add(first_ev_len)
                > max_chunk_bytes
            {
                return Err(WireError::FrameTooLarge {
                    len: BATCH_HEADER_LEN
                        .saturating_add(header_len)
                        .saturating_add(first_ev_len),
                    max: max_chunk_bytes,
                });
            }
            if current_size
                .saturating_add(header_len)
                .saturating_add(first_ev_len)
                > max_chunk_bytes
                || current.wal_entities.len() >= MAX_TABLET_STATE_ENTITIES
            {
                flush_batch(&mut chunks, &mut current, &mut current_size)?;
            }

            current_size = current_size.saturating_add(header_len);
            let mut slice_events = Vec::new();
            while let Some(ev) = iter.peek() {
                let ev_len = wal_event_transfer_encoded_len(ev);
                if !slice_events.is_empty()
                    && (current_size.saturating_add(ev_len) > max_chunk_bytes
                        || slice_events.len() >= MAX_TABLET_STATE_EVENTS_PER_ENTITY)
                {
                    break;
                }
                current_size = current_size.saturating_add(ev_len);
                slice_events.push(iter.next().expect("peeked"));
            }

            current.wal_entities.push(TabletWalEntityTransfer {
                persistence_id: pid.clone(),
                deleted_to: remaining_deleted_to,
                events: slice_events,
            });
            remaining_deleted_to = 0;

            if iter.peek().is_some() {
                flush_batch(&mut chunks, &mut current, &mut current_size)?;
            }
        }
    }

    flush_batch(&mut chunks, &mut current, &mut current_size)?;
    Ok(chunks)
}

fn read_exact<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], WireError> {
    let end = pos.checked_add(len).ok_or(WireError::TruncatedBody)?;
    if end > bytes.len() {
        return Err(WireError::TruncatedBody);
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u16(bytes: &[u8], pos: &mut usize) -> Result<u16, WireError> {
    let s = read_exact(bytes, pos, 2)?;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

fn read_u32(bytes: &[u8], pos: &mut usize) -> Result<u32, WireError> {
    let s = read_exact(bytes, pos, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(bytes: &[u8], pos: &mut usize) -> Result<u64, WireError> {
    let s = read_exact(bytes, pos, 8)?;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}
