//! `#![no_std]` Horizon 2 remote actor protocol primitives.
//!
//! Contains the OS-agnostic `#![no_std]` core for distributed actors (delegating
//! generic Raft consensus and SWIM membership to `raft-core` and `swim-core`):
//! - [`topology`]: Masterless virtual-tablet routing ([`TabletTable`], [`TabletId`],
//!   [`RouteEpoch`] fencing tokens, [`RegionId`], [`CorrelationId`], [`NodeEpoch`]).
//! - [`wire`]: Compact binary framing with strict bounds and optional Castagnoli CRC32C.
//! - [`codec`]: [`RemoteCodec`] and transparent [`ReplyTo`](crate::ReplyTo) wire bridging.
//! - [`credit`]: Credit-based end-to-end network backpressure ([`CreditWindow`] and
//!   [`InboundCreditTracker`]).

pub mod codec;
pub mod credit;
pub mod membership;
pub mod raft;
pub mod topology;
pub mod transfer;
pub mod wire;

pub use self::{
    codec::{
        AskRemoteCodec, EnvelopeRemoteCodec, I64Codec, PendingReply, PlainRemoteCodec,
        RawReplySender, RemoteAsk, RemoteCodec, RemoteDecodeContext, RemoteEncodeContext,
        RemoteMessage, ReplyCorrelationTable, StringCodec, U32Codec, U64Codec, UnitCodec,
        decode_reply, encode_reply,
    },
    credit::{CreditError, CreditProtocolViolation, CreditWindow, InboundCreditTracker},
    membership::{
        ClusterEvent, DEFAULT_MAX_QUARANTINE_ENTRIES, DowningPolicy, MAX_GOSSIP_DIGEST_MEMBERS,
        MemberRecord, MemberStatus, PhiAccrualConfig, PhiAccrualDetector, QuarantineTable,
        SwimAction, SwimConfig, SwimMembership,
    },
    raft::{
        GossipRingTopology, MAX_RAFT_ENTRIES_PER_FRAME, MAX_RAFT_LOG_ENTRIES,
        MAX_RAFT_SNAPSHOT_NODES, MAX_RAFT_SNAPSHOT_TABLETS, MAX_RAFT_SNAPSHOT_VOTERS, NodeSlotInfo,
        RAFT_STATE_MAGIC, RAFT_STATE_VERSION, RaftAction, RaftConfig, RaftLogEntry,
        RaftPersistentState, RaftRole, RaftSnapshotData, RaftTopologyNode, TabletMigration,
        TopologyCommand, TopologyEffect, TopologyStateMachine, decode_raft_state,
        encode_raft_state,
    },
    topology::{
        CorrelationId, NodeEpoch, RegionId, RouteEpoch, RouteRejection, TabletId, TabletOwner,
        TabletTable, TopologyProvider,
    },
    transfer::{
        MAX_TABLET_STATE_ENTITIES, MAX_TABLET_STATE_EVENTS_PER_ENTITY, MAX_TABLET_STATE_SNAPSHOTS,
        TABLET_STATE_BATCH_MAGIC, TABLET_STATE_BATCH_VERSION, TabletSnapshotTransfer,
        TabletStateBatch, TabletWalEntityTransfer, TabletWalEventTransfer,
        decode_tablet_state_batch, encode_tablet_state_batch, pack_tablet_state_batches,
        snapshot_transfer_encoded_len, wal_entity_header_encoded_len,
        wal_event_transfer_encoded_len,
    },
    wire::{
        DEFAULT_REMOTE_MAX_FRAME_BYTES, DeliveryOutcome, HelloStatus, MAX_CRDT_SYNC_KEY_BYTES,
        MAX_SERVICE_KEY_BYTES, MAX_SERVICE_SYNC_ENTRIES, MAX_TOPIC_NAME_BYTES, REMOTE_CRC_LEN,
        REMOTE_FRAME_HEADER_LEN, REMOTE_PROTOCOL_MAGIC, REMOTE_PROTOCOL_VERSION, RemoteErrorCode,
        TellMode, WIRE_FLAG_CONTROL_PRIORITY, WIRE_FLAG_CRC32C, WIRE_FLAG_TRACE_CONTEXT, WireError,
        WireFrame, WireHeader, decode_frame, decode_frame_body, decode_frame_body_with_trace,
        decode_frame_header, decode_frame_with_trace, encode_frame, encode_frame_with_trace,
    },
};
