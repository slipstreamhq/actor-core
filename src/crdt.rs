//! Pure `#![no_std]` Delta-State Conflict-Free Replicated Data Types (CRDTs)
//! for AP low-latency Distributed Data across cluster nodes.
//!
//! Delegates the runtime-agnostic join-semilattice data structures and bounded
//! binary codec to [`crdt_core`] specialized over `actor-core`'s
//! strongly typed [`NodeId`].

use alloc::vec::Vec;

pub use crdt_core::{
    Crdt, CrdtKind, MAX_CRDT_ENTRIES, MAX_CRDT_KEY_BYTES, MAX_CRDT_VALUE_BYTES,
};

use crate::{id::NodeId, remote::wire::WireError};

/// Unique causal identifier `(NodeId, sequence)` tagging one [`ORSet`] insertion.
pub type CrdtDot = crdt_core::CrdtDot<NodeId>;

/// Grow-only distributed counter (`GCounter`) mapping each replica [`NodeId`] to its
/// monotonically increasing count.
pub type GCounter = crdt_core::GCounter<NodeId>;

/// Positive-negative distributed counter (`PNCounter`) supporting both increments and decrements.
pub type PNCounter = crdt_core::PNCounter<NodeId>;

/// Last-Write-Wins Register (`LWWRegister<V>`) using deterministic `(timestamp, NodeId)`
/// total ordering so concurrent writes converge identically on every replica.
pub type LWWRegister<V> = crdt_core::LWWRegister<V, NodeId>;

/// Add-Wins Observed-Remove Set (`ORSet<T>`) tagged with unique per-replica causal
/// [`CrdtDot`]s (`(NodeId, seq)`).
pub type ORSet<T> = crdt_core::ORSet<T, NodeId>;

/// Last-Write-Wins Map (`LWWMap<K, V>`) storing per-key [`LWWRegister<Option<V>>`] slots
/// so both updates and deletions (`None` tombstones) converge deterministically.
pub type LWWMap<K, V> = crdt_core::LWWMap<K, V, NodeId>;

/// Polymorphic byte-payload CRDT value used for wire replication via `WireFrame::CrdtSync`.
pub type CrdtData = crdt_core::CrdtData<NodeId>;

impl crdt_core::ReplicaIdCodec for NodeId {
    #[inline]
    fn encode_replica_id(&self, out: &mut Vec<u8>) -> Result<(), crdt_core::CrdtCodecError> {
        self.as_u32().encode_replica_id(out)
    }

    #[inline]
    fn encode_unset_replica_id(out: &mut Vec<u8>) -> Result<(), crdt_core::CrdtCodecError> {
        u32::encode_unset_replica_id(out)
    }

    #[inline]
    fn decode_replica_id(bytes: &[u8], pos: &mut usize) -> Result<Self, crdt_core::CrdtCodecError> {
        u32::decode_replica_id(bytes, pos).map(NodeId)
    }
}

#[inline]
const fn map_codec_error(err: crdt_core::CrdtCodecError) -> WireError {
    match err {
        crdt_core::CrdtCodecError::Truncated => WireError::TruncatedBody,
        crdt_core::CrdtCodecError::TrailingBytes(n) => WireError::TrailingBytes(n),
        crdt_core::CrdtCodecError::LimitExceeded { len, max } => {
            WireError::FrameTooLarge { len, max }
        }
        crdt_core::CrdtCodecError::InvalidTag { field, value } => {
            WireError::InvalidEnumTag { field, value }
        }
        crdt_core::CrdtCodecError::InvalidReplicaId => WireError::InvalidEnumTag {
            field: "replica_id",
            value: 0,
        },
    }
}

/// Encodes `data` into a compact, bounds-checked binary payload suitable for `WireFrame::CrdtSync`.
pub fn encode_crdt_data(data: &CrdtData, out: &mut Vec<u8>) -> Result<(), WireError> {
    crdt_core::encode_crdt_data(data, out).map_err(map_codec_error)
}

/// Validates a raw CRDT wire discriminant byte into its [`CrdtKind`].
#[cfg(any(kani, test))]
#[allow(dead_code)]
pub(crate) const fn validate_crdt_kind_tag(tag: u8) -> Result<CrdtKind, WireError> {
    match crdt_core::validate_crdt_kind_tag(tag) {
        Ok(kind) => Ok(kind),
        Err(err) => Err(map_codec_error(err)),
    }
}

/// Decodes and strictly validates a binary [`CrdtData`] payload produced by [`encode_crdt_data`].
pub fn decode_crdt_data(bytes: &[u8]) -> Result<CrdtData, WireError> {
    crdt_core::decode_crdt_data(bytes).map_err(map_codec_error)
}
