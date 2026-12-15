//! Binary framing and CRC32C integrity checks for the per-shard Write-Ahead Log
//! (WAL), atomic snapshots, projection offset checkpoints, and safe filename stems.
//!
//! Delegates directly to [`journal_core::wal`] (`#![no_std]` + `alloc`, zero
//! dependencies, `#![forbid(unsafe_code)]`).

pub use journal_core::wal::{
    DEFAULT_MAX_FRAME_BYTES, DecodedSnapshot, DecodedWalFrame, MAX_WAL_EVENT_TAGS,
    MAX_WAL_TAG_BYTES, OFFSET_FILE_LEN, OFFSET_MAGIC, OFFSET_VERSION, RecoveryMode,
    SNAPSHOT_HEADER_LEN, SNAPSHOT_MAGIC, SNAPSHOT_META_LEN, SNAPSHOT_VERSION,
    WAL_FRAME_HEADER_LEN, WAL_MAGIC, WAL_RECORD_KIND_DELETE_TO, WAL_RECORD_KIND_EVENT,
    WAL_RECORD_KIND_TAGGED_EVENT, WAL_RECORD_META_LEN, WAL_SEGMENT_HEADER_LEN, WAL_VERSION,
    WalFormatError, WalRecordKind, WalScanResult, WalTagIter, crc32c, crc32c_update,
    decode_offset_file, decode_segment_header, decode_single_frame, decode_snapshot,
    encode_delete_marker_frame, encode_event_frame, encode_id_hex, encode_offset_file,
    encode_segment_header, encode_snapshot, encode_tagged_event_frame, offset_filename_stem,
    scan_segment, snapshot_filename_stem,
};
