//! Binary wire framing protocol for Horizon 2 node-to-node actor messaging.
//!
//! Pure `#![no_std]` + `alloc` (`#![forbid(unsafe_code)]`, zero external deps)
//! so encoding, decoding, and hostile-input validation can be fuzzed and
//! formally verified independently of Linux `io_uring`.
//!
//! ## Wire Frame Layout (v1)
//!
//! ```text
//! Frame Header (8 bytes):
//!   [0]      kind       = u8 (frame kind tag)
//!   [1]      flags      = u8 (bit 0 = CRC32C present, bit 1 = control priority)
//!   [2..4]   reserved   = u16 (LE, must be 0 in v1)
//!   [4..8]   body_len   = u32 (LE, strictly validated <= max_frame_bytes)
//! Body (body_len bytes):
//!   Kind-specific compact little-endian payload
//! Optional Trailer (4 bytes, iff flags & FLAG_CRC32C != 0):
//!   [0..4]   crc32c     = Castagnoli CRC32C over (header[0..8] || body) (LE)
//! ```

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{
    fmt,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use crate::{
    error::ExitReason,
    id::{ActorId, Incarnation, LocalId, NodeId, ShardId},
    remote::{
        membership::{MAX_GOSSIP_DIGEST_MEMBERS, MemberRecord, MemberStatus},
        raft::{
            MAX_RAFT_ENTRIES_PER_FRAME, RaftLogEntry, RaftSnapshotData, TopologyCommand,
            read_raft_snapshot, read_topology_command, write_raft_snapshot, write_topology_command,
        },
        topology::{CorrelationId, NodeEpoch, RegionId, RouteEpoch, TabletId},
    },
    trace::{TRACE_CONTEXT_WIRE_LEN, TraceContext, TraceError},
    wal_format::{crc32c, crc32c_update},
};

/// 8-byte protocol magic exchanged in [`WireFrame::Hello`].
pub const REMOTE_PROTOCOL_MAGIC: [u8; 8] = *b"GACTNET1";

/// Current wire protocol version.
pub const REMOTE_PROTOCOL_VERSION: u16 = 1;

/// Fixed byte length of every wire frame header.
pub const REMOTE_FRAME_HEADER_LEN: usize = 8;

/// Byte length of the optional trailing CRC32C checksum.
pub const REMOTE_CRC_LEN: usize = 4;

/// Default hard cap on a single remote frame body (4 MiB).
pub const DEFAULT_REMOTE_MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Maximum `(service_name, ActorId)` entries carried in one [`WireFrame::ServiceSync`].
pub const MAX_SERVICE_SYNC_ENTRIES: usize = 128;

/// Maximum UTF-8 byte length of a cluster `Receptionist` service key name.
pub const MAX_SERVICE_KEY_BYTES: usize = 256;

/// Maximum UTF-8 byte length of a cluster `EventBus` topic name.
pub const MAX_TOPIC_NAME_BYTES: usize = 256;

/// Maximum UTF-8 byte length of a distributed CRDT key carried in [`WireFrame::CrdtSync`].
pub const MAX_CRDT_SYNC_KEY_BYTES: usize = 256;

/// Flag indicating a trailing 4-byte Castagnoli CRC32C covers header + body.
pub const WIRE_FLAG_CRC32C: u8 = 0x01;

/// Flag indicating the frame belongs to the high-priority control lane.
pub const WIRE_FLAG_CONTROL_PRIORITY: u8 = 0x02;

/// Flag indicating a 25-byte W3C [`TraceContext`] header precedes the frame body.
pub const WIRE_FLAG_TRACE_CONTEXT: u8 = 0x04;

const KNOWN_WIRE_FLAGS_MASK: u8 =
    WIRE_FLAG_CRC32C | WIRE_FLAG_CONTROL_PRIORITY | WIRE_FLAG_TRACE_CONTEXT;

const KIND_HELLO: u8 = 1;
const KIND_HELLO_ACK: u8 = 2;
const KIND_CREDIT_GRANT: u8 = 3;
const KIND_PING: u8 = 4;
const KIND_PONG: u8 = 5;
const KIND_REPLY_OK: u8 = 6;
const KIND_REPLY_CLOSED: u8 = 7;
const KIND_REPLY_ERROR: u8 = 8;
const KIND_CANCEL_REPLY: u8 = 9;
const KIND_DELIVERY_ACK: u8 = 10;
const KIND_ENTITY_TELL: u8 = 20;
const KIND_ACTOR_TELL: u8 = 21;
const KIND_ENTITY_PASSIVATE: u8 = 30;
const KIND_TABLET_ENTITY_COUNT: u8 = 31;
const KIND_TABLET_SHUTDOWN: u8 = 32;
const KIND_GOSSIP_PING: u8 = 40;
const KIND_GOSSIP_ACK: u8 = 41;
const KIND_GOSSIP_PING_REQ: u8 = 42;
const KIND_GOSSIP_PING_REQ_ACK: u8 = 43;
const KIND_WATCH_ENTITY: u8 = 44;
const KIND_UNWATCH_ENTITY: u8 = 45;
const KIND_REMOTE_DOWN: u8 = 46;
const KIND_RAFT_REQUEST_VOTE: u8 = 50;
const KIND_RAFT_REQUEST_VOTE_RESP: u8 = 51;
const KIND_RAFT_APPEND_ENTRIES: u8 = 52;
const KIND_RAFT_APPEND_ENTRIES_RESP: u8 = 53;
const KIND_RAFT_PROPOSE: u8 = 54;
const KIND_RAFT_PROPOSE_RESP: u8 = 55;
const KIND_RAFT_INSTALL_SNAPSHOT: u8 = 56;
const KIND_RAFT_INSTALL_SNAPSHOT_RESP: u8 = 57;
const KIND_TABLET_STATE_CHUNK: u8 = 58;
const KIND_TABLET_STATE_ACK: u8 = 59;
const KIND_LINK_ACTOR: u8 = 60;
const KIND_UNLINK_ACTOR: u8 = 61;
const KIND_REMOTE_EXIT: u8 = 62;
const KIND_WATCH_ACTOR: u8 = 63;
const KIND_UNWATCH_ACTOR: u8 = 64;
const KIND_SERVICE_SYNC: u8 = 65;
const KIND_TOPIC_PUBLISH: u8 = 66;
const KIND_CRDT_SYNC: u8 = 67;

const MAX_EXIT_REASON_DEPTH: u8 = 4;

/// Validation and parsing errors for the Horizon 2 wire framing format.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WireError {
    /// Input buffer does not yet contain a complete header or frame.
    Incomplete,
    /// Declared frame body length exceeded the configured hard ceiling.
    FrameTooLarge {
        /// Frame body size declared in header or encoder.
        len: usize,
        /// Configured maximum frame body size.
        max: usize,
    },
    /// Reserved header bytes were non-zero.
    InvalidReservedBytes(u16),
    /// Unknown flag bits were set in the frame header.
    InvalidFlags(u8),
    /// Frame kind tag is unknown in protocol v1.
    UnknownFrameKind(u8),
    /// Handshake magic did not match [`REMOTE_PROTOCOL_MAGIC`].
    BadMagic([u8; 8]),
    /// Handshake protocol version is not supported.
    UnsupportedVersion(u16),
    /// Frame CRC32C trailer failed verification.
    CrcMismatch {
        /// Checksum read from wire trailer.
        expected: u32,
        /// Checksum computed over header + body.
        actual: u32,
    },
    /// Frame body ended before all required fields could be decoded.
    TruncatedBody,
    /// Frame body contained unparsed trailing bytes.
    TrailingBytes(usize),
    /// A UTF-8 string field contained invalid UTF-8 bytes.
    InvalidUtf8,
    /// An encoded enum discriminant was unrecognized.
    InvalidEnumTag {
        /// Name of the field whose tag was invalid.
        field: &'static str,
        /// Raw byte tag read from the wire.
        value: u8,
    },
    /// Attached 25-byte W3C [`TraceContext`] prefix failed validation.
    InvalidTraceContext(TraceError),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete => f.write_str("incomplete wire frame"),
            Self::FrameTooLarge { len, max } => {
                write!(f, "wire frame body length {len} exceeds max {max}")
            }
            Self::InvalidReservedBytes(val) => {
                write!(f, "non-zero reserved wire header field: {val:#06x}")
            }
            Self::InvalidFlags(flags) => write!(f, "unsupported wire frame flags: {flags:#04x}"),
            Self::UnknownFrameKind(kind) => write!(f, "unknown wire frame kind: {kind}"),
            Self::BadMagic(magic) => write!(f, "invalid remote protocol magic: {magic:?}"),
            Self::UnsupportedVersion(ver) => {
                write!(f, "unsupported remote protocol version: {ver}")
            }
            Self::CrcMismatch { expected, actual } => write!(
                f,
                "wire frame CRC32C mismatch: expected {expected:#010x}, actual {actual:#010x}"
            ),
            Self::TruncatedBody => f.write_str("truncated wire frame body"),
            Self::TrailingBytes(n) => write!(f, "wire frame body has {n} trailing byte(s)"),
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 string in wire frame"),
            Self::InvalidEnumTag { field, value } => {
                write!(f, "invalid wire enum tag {value} for field `{field}`")
            }
            Self::InvalidTraceContext(err) => {
                write!(f, "invalid wire W3C trace context: {err}")
            }
        }
    }
}

/// Handshake response status carried in [`WireFrame::HelloAck`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum HelloStatus {
    /// Handshake succeeded and connection is active.
    Ok = 0,
    /// Remote protocol version is incompatible.
    VersionMismatch = 1,
    /// Cluster identifier does not match.
    ClusterMismatch = 2,
    /// Requested target shard does not exist on the receiving node.
    InvalidShard = 3,
    /// Receiving node reached its inbound connection cap.
    ConnectionLimit = 4,
    /// Handshake was rejected for another reason.
    Rejected = 5,
    /// Dialing `(NodeId, NodeEpoch)` incarnation is permanently quarantined (`H2-4`).
    Quarantined = 6,
}

impl HelloStatus {
    fn from_u8(value: u8) -> Result<Self, WireError> {
        match value {
            0 => Ok(Self::Ok),
            1 => Ok(Self::VersionMismatch),
            2 => Ok(Self::ClusterMismatch),
            3 => Ok(Self::InvalidShard),
            4 => Ok(Self::ConnectionLimit),
            5 => Ok(Self::Rejected),
            6 => Ok(Self::Quarantined),
            _ => Err(WireError::InvalidEnumTag {
                field: "hello_status",
                value,
            }),
        }
    }
}

/// Delivery semantics requested for [`WireFrame::EntityTell`] and [`WireFrame::ActorTell`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TellMode {
    /// Asynchronous delivery awaiting mailbox capacity if full.
    Tell = 0,
    /// Non-blocking delivery returning [`DeliveryOutcome::Full`] immediately if full.
    TryTell = 1,
}

impl TellMode {
    fn from_u8(value: u8) -> Result<Self, WireError> {
        match value {
            0 => Ok(Self::Tell),
            1 => Ok(Self::TryTell),
            _ => Err(WireError::InvalidEnumTag {
                field: "tell_mode",
                value,
            }),
        }
    }
}

/// Remote error classification carried in [`WireFrame::ReplyError`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RemoteErrorCode {
    /// Target actor or region closed before answering.
    Closed = 1,
    /// Receiver failed to decode the message payload or entity key.
    DecodeFailed = 2,
    /// Target [`RegionId`] is not registered on the receiving node.
    UnknownRegion = 3,
    /// Receiver was overloaded or rejected the request.
    Overloaded = 4,
    /// Internal remote transport error.
    Internal = 5,
}

impl RemoteErrorCode {
    fn from_u8(value: u8) -> Result<Self, WireError> {
        match value {
            1 => Ok(Self::Closed),
            2 => Ok(Self::DecodeFailed),
            3 => Ok(Self::UnknownRegion),
            4 => Ok(Self::Overloaded),
            5 => Ok(Self::Internal),
            _ => Err(WireError::InvalidEnumTag {
                field: "remote_error_code",
                value,
            }),
        }
    }
}

/// Outcome returned in [`WireFrame::DeliveryAck`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// Operation was accepted into the target entity/actor mailbox.
    Accepted,
    /// Target mailbox or passivation buffer was full (`TryTell`).
    Full,
    /// Target region or actor mailbox was closed.
    Closed,
    /// Receiving node/shard does not own `(tablet, route_epoch)` — stale routing cache.
    NotOwner {
        /// Authoritative fencing epoch known by the receiver.
        current_epoch: RouteEpoch,
        /// Optional node hint for the current owner.
        owner_node: Option<NodeId>,
        /// Optional shard hint for the current owner.
        owner_shard: Option<ShardId>,
    },
    /// Target region identifier is not registered on the receiver.
    UnknownRegion,
    /// Receiver failed to decode the key or message payload.
    DecodeError(String),
}

/// Decoded 8-byte wire frame header validated before body allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireHeader {
    /// Raw frame kind byte.
    pub kind: u8,
    /// Validated wire header flags.
    pub flags: u8,
    /// Validated body byte length (excluding header and optional CRC trailer).
    pub body_len: u32,
}

impl WireHeader {
    /// Returns `true` if a 4-byte CRC32C trailer follows the frame body.
    #[inline]
    pub const fn has_crc32c(self) -> bool {
        (self.flags & WIRE_FLAG_CRC32C) != 0
    }

    /// Returns `true` if the frame is marked for the priority control lane.
    #[inline]
    pub const fn is_control_priority(self) -> bool {
        (self.flags & WIRE_FLAG_CONTROL_PRIORITY) != 0
    }

    /// Returns `true` if a 25-byte W3C [`TraceContext`] precedes the frame body.
    #[inline]
    pub const fn has_trace_context(self) -> bool {
        (self.flags & WIRE_FLAG_TRACE_CONTEXT) != 0
    }

    /// Total bytes following the 8-byte header (`body_len + optional CRC32C`).
    #[inline]
    pub const fn remaining_len(self) -> usize {
        (self.body_len as usize)
            .saturating_add(if self.has_crc32c() { REMOTE_CRC_LEN } else { 0 })
    }

    /// Encodes this header back into its canonical 8-byte wire representation.
    #[inline]
    pub const fn to_bytes(self) -> [u8; REMOTE_FRAME_HEADER_LEN] {
        let len_bytes = self.body_len.to_le_bytes();
        [
            self.kind,
            self.flags,
            0,
            0,
            len_bytes[0],
            len_bytes[1],
            len_bytes[2],
            len_bytes[3],
        ]
    }
}

/// Strongly-typed Horizon 2 network frame exchanged over node-to-node links.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WireFrame {
    /// Connection handshake initiated by the dialing shard.
    Hello {
        /// Shared logical cluster identifier preventing accidental cross-cluster links.
        cluster_id: u64,
        /// Dialing node identifier.
        node_id: NodeId,
        /// Boot incarnation of the dialing node.
        node_epoch: NodeEpoch,
        /// Local shard that opened this outbound connection.
        source_shard: ShardId,
        /// Preferred receiving shard on the peer node (for `into_accepted()` handoff).
        target_shard: ShardId,
        /// Number of Glommio shards on the dialing node.
        num_shards: u16,
        /// Initial data-lane frame credits granted by the dialer to the acceptor.
        initial_credits: u32,
        /// Maximum frame body size accepted by the dialer.
        max_frame_bytes: u32,
    },
    /// Handshake acknowledgment returned by the accepting node.
    HelloAck {
        /// Handshake acceptance or rejection status.
        status: HelloStatus,
        /// Accepting node identifier.
        node_id: NodeId,
        /// Boot incarnation of the accepting node.
        node_epoch: NodeEpoch,
        /// Shard on the accepting node handling this connection.
        shard: ShardId,
        /// Total shards on the accepting node.
        num_shards: u16,
        /// Initial data-lane frame credits granted by the acceptor to the dialer.
        initial_credits: u32,
        /// Maximum frame body size accepted by the acceptor.
        max_frame_bytes: u32,
    },
    /// Grants `credits` additional data-lane frame permits back to the sender.
    CreditGrant {
        /// Number of frames granted.
        credits: u32,
    },
    /// Liveness / RTT probe frame.
    Ping {
        /// Monotonic probe sequence number.
        seq: u64,
        /// Sender timestamp in nanoseconds (opaque to receiver).
        sent_ns: u64,
    },
    /// Response echoing [`WireFrame::Ping`].
    Pong {
        /// Echoed probe sequence number.
        seq: u64,
        /// Echoed sender timestamp in nanoseconds.
        echoed_ns: u64,
    },
    /// Successful serialized reply for an in-flight remote `ask`.
    ReplyOk {
        /// Originating request correlation ID.
        corr_id: CorrelationId,
        /// Encoded reply payload bytes.
        payload: Vec<u8>,
    },
    /// Signals that the remote actor dropped its [`crate::ReplyTo`] without replying.
    ReplyClosed {
        /// Originating request correlation ID.
        corr_id: CorrelationId,
    },
    /// Signals a structured remote reply failure.
    ReplyError {
        /// Originating request correlation ID.
        corr_id: CorrelationId,
        /// Structured error classification.
        code: RemoteErrorCode,
        /// Human-readable UTF-8 diagnostic detail.
        detail: String,
    },
    /// Advisory cancellation sent when a caller drops its `ask` / `ask_timeout` future.
    CancelReply {
        /// Cancelled correlation ID.
        corr_id: CorrelationId,
    },
    /// Acknowledgment of an entity/actor delivery or admin command.
    DeliveryAck {
        /// Delivery correlation ID from the request frame.
        delivery_id: CorrelationId,
        /// Delivery result or stale-route hint.
        outcome: DeliveryOutcome,
    },
    /// Routed entity message targeting `(region_id, tablet_id, entity_key)` with fencing epoch.
    EntityTell {
        /// Optional correlation ID for [`WireFrame::DeliveryAck`] (`CorrelationId::NONE` = fire-and-forget).
        delivery_id: CorrelationId,
        /// Blocking (`Tell`) or non-blocking (`TryTell`) delivery mode.
        mode: TellMode,
        /// Logical region identifier.
        region_id: RegionId,
        /// Target virtual tablet identifier.
        tablet_id: TabletId,
        /// Sender's fencing epoch for `tablet_id`.
        route_epoch: RouteEpoch,
        /// Encoded entity identifier bytes.
        entity_key: Vec<u8>,
        /// Encoded message payload bytes.
        payload: Vec<u8>,
    },
    /// Direct message targeting a specific remote [`ActorId`].
    ActorTell {
        /// Optional correlation ID for [`WireFrame::DeliveryAck`].
        delivery_id: CorrelationId,
        /// Blocking (`Tell`) or non-blocking (`TryTell`) delivery mode.
        mode: TellMode,
        /// Target actor identifier.
        target: ActorId,
        /// Logical region/service type identifier for decoder dispatch.
        region_id: RegionId,
        /// Encoded message payload bytes.
        payload: Vec<u8>,
    },
    /// Requests idle passivation for a remote entity.
    EntityPassivate {
        /// Optional correlation ID for [`WireFrame::DeliveryAck`].
        delivery_id: CorrelationId,
        /// Logical region identifier.
        region_id: RegionId,
        /// Target virtual tablet identifier.
        tablet_id: TabletId,
        /// Sender's fencing epoch for `tablet_id`.
        route_epoch: RouteEpoch,
        /// Encoded entity identifier bytes.
        entity_key: Vec<u8>,
    },
    /// Queries active + passivating entity count for a remote tablet (`ReplyOk` carries LE `u64`).
    TabletEntityCount {
        /// Reply correlation ID.
        corr_id: CorrelationId,
        /// Logical region identifier.
        region_id: RegionId,
        /// Target virtual tablet identifier.
        tablet_id: TabletId,
        /// Sender's fencing epoch for `tablet_id`.
        route_epoch: RouteEpoch,
    },
    /// Requests graceful shutdown of a remote tablet's shard endpoint (`ReplyOk` carries empty bytes).
    TabletShutdown {
        /// Reply correlation ID.
        corr_id: CorrelationId,
        /// Logical region identifier.
        region_id: RegionId,
        /// Target virtual tablet identifier.
        tablet_id: TabletId,
        /// Sender's fencing epoch for `tablet_id`.
        route_epoch: RouteEpoch,
    },
    /// SWIM direct probe carrying piggybacked gossip member digests.
    GossipPing {
        /// Monotonic probe sequence number.
        seq: u64,
        /// Sender's authoritative member record.
        sender: MemberRecord,
        /// Bounded piggybacked digest of cluster members (`<= MAX_GOSSIP_DIGEST_MEMBERS`).
        digest: Vec<MemberRecord>,
    },
    /// SWIM direct probe acknowledgment echoing piggybacked member digests.
    GossipAck {
        /// Echoed probe sequence number.
        seq: u64,
        /// Responder's authoritative member record.
        sender: MemberRecord,
        /// Bounded piggybacked digest of cluster members (`<= MAX_GOSSIP_DIGEST_MEMBERS`).
        digest: Vec<MemberRecord>,
    },
    /// SWIM indirect probe request asking a proxy peer to probe `target_node`.
    GossipPingReq {
        /// Probe sequence number originated by `requester_node`.
        seq: u64,
        /// Suspected target peer identifier.
        target_node: NodeId,
        /// Suspected target peer listening address.
        target_addr: SocketAddr,
        /// Requesting node identifier.
        requester_node: NodeId,
        /// Requesting node listening address.
        requester_addr: SocketAddr,
    },
    /// Response from an indirect SWIM proxy probe.
    GossipPingReqAck {
        /// Echoed probe sequence number.
        seq: u64,
        /// Probed target node identifier.
        target_node: NodeId,
        /// Target node's observed boot epoch (or `NodeEpoch(0)` if unreachable).
        target_epoch: NodeEpoch,
        /// `true` if the proxy successfully probed the target.
        ok: bool,
    },
    /// Registers a remote death-watch subscription on a sharded entity.
    WatchEntity {
        /// Watcher correlation ID unique on the watching node.
        watch_id: CorrelationId,
        /// Logical region identifier.
        region_id: RegionId,
        /// Target virtual tablet identifier.
        tablet_id: TabletId,
        /// Sender's fencing epoch for `tablet_id`.
        route_epoch: RouteEpoch,
        /// Encoded entity identifier bytes.
        entity_key: Vec<u8>,
    },
    /// Cancels a previously registered remote death-watch subscription.
    UnwatchEntity {
        /// Watcher correlation ID to cancel.
        watch_id: CorrelationId,
        /// Logical region identifier.
        region_id: RegionId,
        /// Target virtual tablet identifier.
        tablet_id: TabletId,
    },
    /// Delivers a remote actor termination notification (`DownEvent`) to a watcher.
    RemoteDown {
        /// Watcher correlation ID registered via [`Self::WatchEntity`].
        watch_id: CorrelationId,
        /// Logical identifier of the terminated remote actor.
        actor_id: ActorId,
        /// Final incarnation of the terminated remote actor.
        incarnation: Incarnation,
        /// Termination reason reported by the remote node.
        reason: ExitReason,
    },
    /// Symmetric Raft leader election vote request (`control` lane).
    RaftRequestVote {
        /// Candidate election term.
        term: u64,
        /// Candidate node identifier.
        candidate_id: NodeId,
        /// Index of candidate's last log entry (`0` if empty).
        last_log_index: u64,
        /// Term of candidate's last log entry (`0` if empty).
        last_log_term: u64,
    },
    /// Symmetric Raft leader election vote response (`control` lane).
    RaftRequestVoteResp {
        /// Voter's current term.
        term: u64,
        /// Responding voter node identifier.
        voter_id: NodeId,
        /// `true` if vote was granted.
        vote_granted: bool,
    },
    /// Symmetric Raft heartbeat or log replication RPC (`control` lane).
    RaftAppendEntries {
        /// Leader election term.
        term: u64,
        /// Leader node identifier.
        leader_id: NodeId,
        /// Log index immediately preceding `entries`.
        prev_log_index: u64,
        /// Log term at `prev_log_index`.
        prev_log_term: u64,
        /// Bounded slice of topology entries (`<= MAX_RAFT_ENTRIES_PER_FRAME`).
        entries: Vec<RaftLogEntry>,
        /// Leader's highest committed log index.
        leader_commit: u64,
    },
    /// Symmetric Raft `AppendEntries` response (`control` lane).
    RaftAppendEntriesResp {
        /// Follower's current term.
        term: u64,
        /// Responding follower node identifier.
        follower_id: NodeId,
        /// `true` if log prefix matched.
        success: bool,
        /// Highest matching log index (or backtrack hint on mismatch).
        match_index: u64,
    },
    /// Follower-to-leader forwarded topology command proposal (`control` lane).
    RaftPropose {
        /// Proposal correlation ID on the requesting follower.
        corr_id: CorrelationId,
        /// Topology command to replicate via Raft quorum.
        command: TopologyCommand,
    },
    /// Leader response to a forwarded [`Self::RaftPropose`] (`control` lane).
    RaftProposeResp {
        /// Echoed proposal correlation ID.
        corr_id: CorrelationId,
        /// `true` if the command was committed by Raft quorum.
        accepted: bool,
        /// Current known leader hint if redirected or rejected.
        leader_hint: Option<NodeId>,
        /// Committed 1-based Raft log index if accepted (`0` otherwise).
        committed_index: u64,
    },
    /// Symmetric Raft compacted topology snapshot RPC (`control` lane).
    RaftInstallSnapshot {
        /// Leader election term.
        term: u64,
        /// Leader node identifier.
        leader_id: NodeId,
        /// Compacted topology & voter snapshot.
        snapshot: RaftSnapshotData,
    },
    /// Symmetric Raft `InstallSnapshot` response (`control` lane).
    RaftInstallSnapshotResp {
        /// Follower's current term.
        term: u64,
        /// Responding follower node identifier.
        follower_id: NodeId,
        /// `true` if snapshot was installed or already superseded.
        success: bool,
        /// Highest log index matched on this follower after snapshot installation.
        match_index: u64,
    },
    /// Streams one bounded durable state chunk for a migrating tablet (`H2-2`)
    /// from the outgoing owner to the incoming owner before Phase 2 `CommitMigration`.
    TabletStateChunk {
        /// Transfer correlation ID unique on the outgoing node.
        transfer_id: CorrelationId,
        /// Logical shard region identifier.
        region_id: RegionId,
        /// Migrating virtual tablet identifier.
        tablet_id: TabletId,
        /// Destination shard on the receiving node.
        target_shard: ShardId,
        /// Phase 1 fencing drain epoch.
        drain_epoch: RouteEpoch,
        /// Zero-based chunk sequence number within this transfer.
        chunk_seq: u32,
        /// `true` on the final chunk of this transfer.
        is_last: bool,
        /// Encoded state batch bytes (e.g. from [`crate::encode_tablet_state_batch`]).
        payload: Vec<u8>,
    },
    /// Acknowledges durable persistence of a [`Self::TabletStateChunk`] on the
    /// destination node before the sender advances or commits Phase 2 migration.
    TabletStateAck {
        /// Echoed transfer correlation ID.
        transfer_id: CorrelationId,
        /// Echoed zero-based chunk sequence number.
        chunk_seq: u32,
        /// `true` if the chunk was durably persisted; `false` to abort migration.
        ok: bool,
    },
    /// Establishes a bidirectional OTP link between `initiator` (on the sending node)
    /// and `target` (an exposed direct actor on the receiving node).
    LinkActor {
        /// Link correlation ID unique on the initiating node.
        link_id: CorrelationId,
        /// Local actor on the initiating node participating in the link.
        initiator: ActorId,
        /// Exposed direct actor on the receiving node.
        target: ActorId,
    },
    /// Tears down a previously established remote bidirectional link.
    UnlinkActor {
        /// Initiator-allocated link correlation ID.
        link_id: CorrelationId,
        /// Initiating actor identifier.
        initiator: ActorId,
        /// Remote target actor identifier.
        target: ActorId,
    },
    /// Delivers a bidirectional linked-actor termination (`SystemSignal::Exit`) across nodes.
    RemoteExit {
        /// Link correlation ID identifying the broken link.
        link_id: CorrelationId,
        /// Terminated actor whose exit triggered this signal.
        source: ActorId,
        /// Linked peer actor on the receiving node to notify via `SystemSignal::Exit`.
        target: ActorId,
        /// Termination reason propagated to the linked peer.
        reason: ExitReason,
    },
    /// Registers a remote death-watch subscription on a direct non-sharded exposed actor.
    WatchActor {
        /// Watcher correlation ID unique on the watching node.
        watch_id: CorrelationId,
        /// Exposed direct actor identifier on the receiving node.
        target: ActorId,
    },
    /// Cancels a previously registered direct remote actor death-watch subscription.
    UnwatchActor {
        /// Watcher correlation ID to cancel.
        watch_id: CorrelationId,
        /// Target actor identifier.
        target: ActorId,
    },
    /// Synchronizes a node's full set of locally registered cluster-wide `Receptionist`
    /// service entries (`(service_name, ActorId)` pairs) to peers (`<= MAX_SERVICE_SYNC_ENTRIES`).
    ServiceSync {
        /// Originating node identifier.
        node_id: NodeId,
        /// Originating node boot epoch (`H2-4`).
        node_epoch: NodeEpoch,
        /// Monotonically increasing per-node directory revision.
        revision: u64,
        /// Full snapshot of locally registered `(service_name, ActorId)` pairs.
        entries: Vec<(String, ActorId)>,
    },
    /// Broadcasts a serialized cluster-wide `EventBus` event to remote subscribers of `topic`.
    TopicPublish {
        /// Logical topic name (`<= MAX_TOPIC_NAME_BYTES` UTF-8 bytes).
        topic: String,
        /// Serialized event payload bytes.
        payload: Vec<u8>,
    },
    /// Replicates a delta or full-state CRDT snapshot (`encode_crdt_data`) for `key`
    /// across cluster peers (AP Distributed Data anti-entropy).
    CrdtSync {
        /// Logical CRDT key (`<= MAX_CRDT_SYNC_KEY_BYTES` UTF-8 bytes).
        key: String,
        /// Binary CRDT delta or full state bytes.
        payload: Vec<u8>,
    },
}

impl WireFrame {
    /// Returns `true` if this frame belongs on the high-priority control lane
    /// (preempting queued data frames and bypassing data credit backpressure).
    #[inline]
    pub const fn is_control_priority(&self) -> bool {
        !matches!(self, Self::EntityTell { .. } | Self::ActorTell { .. })
    }

    /// Returns `true` if sending this frame consumes one data-lane credit.
    #[inline]
    pub const fn consumes_credit(&self) -> bool {
        matches!(self, Self::EntityTell { .. } | Self::ActorTell { .. })
    }

    const fn kind_tag(&self) -> u8 {
        match self {
            Self::Hello { .. } => KIND_HELLO,
            Self::HelloAck { .. } => KIND_HELLO_ACK,
            Self::CreditGrant { .. } => KIND_CREDIT_GRANT,
            Self::Ping { .. } => KIND_PING,
            Self::Pong { .. } => KIND_PONG,
            Self::ReplyOk { .. } => KIND_REPLY_OK,
            Self::ReplyClosed { .. } => KIND_REPLY_CLOSED,
            Self::ReplyError { .. } => KIND_REPLY_ERROR,
            Self::CancelReply { .. } => KIND_CANCEL_REPLY,
            Self::DeliveryAck { .. } => KIND_DELIVERY_ACK,
            Self::EntityTell { .. } => KIND_ENTITY_TELL,
            Self::ActorTell { .. } => KIND_ACTOR_TELL,
            Self::EntityPassivate { .. } => KIND_ENTITY_PASSIVATE,
            Self::TabletEntityCount { .. } => KIND_TABLET_ENTITY_COUNT,
            Self::TabletShutdown { .. } => KIND_TABLET_SHUTDOWN,
            Self::GossipPing { .. } => KIND_GOSSIP_PING,
            Self::GossipAck { .. } => KIND_GOSSIP_ACK,
            Self::GossipPingReq { .. } => KIND_GOSSIP_PING_REQ,
            Self::GossipPingReqAck { .. } => KIND_GOSSIP_PING_REQ_ACK,
            Self::WatchEntity { .. } => KIND_WATCH_ENTITY,
            Self::UnwatchEntity { .. } => KIND_UNWATCH_ENTITY,
            Self::RemoteDown { .. } => KIND_REMOTE_DOWN,
            Self::RaftRequestVote { .. } => KIND_RAFT_REQUEST_VOTE,
            Self::RaftRequestVoteResp { .. } => KIND_RAFT_REQUEST_VOTE_RESP,
            Self::RaftAppendEntries { .. } => KIND_RAFT_APPEND_ENTRIES,
            Self::RaftAppendEntriesResp { .. } => KIND_RAFT_APPEND_ENTRIES_RESP,
            Self::RaftPropose { .. } => KIND_RAFT_PROPOSE,
            Self::RaftProposeResp { .. } => KIND_RAFT_PROPOSE_RESP,
            Self::RaftInstallSnapshot { .. } => KIND_RAFT_INSTALL_SNAPSHOT,
            Self::RaftInstallSnapshotResp { .. } => KIND_RAFT_INSTALL_SNAPSHOT_RESP,
            Self::TabletStateChunk { .. } => KIND_TABLET_STATE_CHUNK,
            Self::TabletStateAck { .. } => KIND_TABLET_STATE_ACK,
            Self::LinkActor { .. } => KIND_LINK_ACTOR,
            Self::UnlinkActor { .. } => KIND_UNLINK_ACTOR,
            Self::RemoteExit { .. } => KIND_REMOTE_EXIT,
            Self::WatchActor { .. } => KIND_WATCH_ACTOR,
            Self::UnwatchActor { .. } => KIND_UNWATCH_ACTOR,
            Self::ServiceSync { .. } => KIND_SERVICE_SYNC,
            Self::TopicPublish { .. } => KIND_TOPIC_PUBLISH,
            Self::CrdtSync { .. } => KIND_CRDT_SYNC,
        }
    }
}

/// Validates an 8-byte wire header against `max_frame_bytes` before allocating a body buffer.
pub fn decode_frame_header(
    header: &[u8; REMOTE_FRAME_HEADER_LEN],
    max_frame_bytes: usize,
) -> Result<WireHeader, WireError> {
    let kind = header[0];
    let flags = header[1];
    if (flags & !KNOWN_WIRE_FLAGS_MASK) != 0 {
        return Err(WireError::InvalidFlags(flags));
    }
    let reserved = u16::from_le_bytes([header[2], header[3]]);
    if reserved != 0 {
        return Err(WireError::InvalidReservedBytes(reserved));
    }
    let body_len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
    let effective_max = max_frame_bytes.min(usize::MAX - REMOTE_FRAME_HEADER_LEN - REMOTE_CRC_LEN);
    if (body_len as usize) > effective_max {
        return Err(WireError::FrameTooLarge {
            len: body_len as usize,
            max: max_frame_bytes,
        });
    }
    match kind {
        KIND_HELLO
        | KIND_HELLO_ACK
        | KIND_CREDIT_GRANT
        | KIND_PING
        | KIND_PONG
        | KIND_REPLY_OK
        | KIND_REPLY_CLOSED
        | KIND_REPLY_ERROR
        | KIND_CANCEL_REPLY
        | KIND_DELIVERY_ACK
        | KIND_ENTITY_TELL
        | KIND_ACTOR_TELL
        | KIND_ENTITY_PASSIVATE
        | KIND_TABLET_ENTITY_COUNT
        | KIND_TABLET_SHUTDOWN
        | KIND_GOSSIP_PING
        | KIND_GOSSIP_ACK
        | KIND_GOSSIP_PING_REQ
        | KIND_GOSSIP_PING_REQ_ACK
        | KIND_WATCH_ENTITY
        | KIND_UNWATCH_ENTITY
        | KIND_REMOTE_DOWN
        | KIND_RAFT_REQUEST_VOTE
        | KIND_RAFT_REQUEST_VOTE_RESP
        | KIND_RAFT_APPEND_ENTRIES
        | KIND_RAFT_APPEND_ENTRIES_RESP
        | KIND_RAFT_PROPOSE
        | KIND_RAFT_PROPOSE_RESP
        | KIND_RAFT_INSTALL_SNAPSHOT
        | KIND_RAFT_INSTALL_SNAPSHOT_RESP
        | KIND_TABLET_STATE_CHUNK
        | KIND_TABLET_STATE_ACK
        | KIND_LINK_ACTOR
        | KIND_UNLINK_ACTOR
        | KIND_REMOTE_EXIT
        | KIND_WATCH_ACTOR
        | KIND_UNWATCH_ACTOR
        | KIND_SERVICE_SYNC
        | KIND_TOPIC_PUBLISH
        | KIND_CRDT_SYNC => Ok(WireHeader {
            kind,
            flags,
            body_len,
        }),
        other => Err(WireError::UnknownFrameKind(other)),
    }
}

/// Encodes `frame` into `out`, verifying `body_len <= max_frame_bytes`.
///
/// On error, `out` is restored to its original length so no partial bytes leak.
pub fn encode_frame(
    frame: &WireFrame,
    with_crc32c: bool,
    max_frame_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    encode_frame_with_trace(frame, None, with_crc32c, max_frame_bytes, out)
}

/// Encodes `frame` with an optional 25-byte W3C [`TraceContext`] header prefix into `out`,
/// verifying `body_len <= max_frame_bytes`.
///
/// When `trace` is `None`, the output is bit-for-bit identical to [`encode_frame`].
/// On error, `out` is restored to its original length so no partial bytes leak.
pub fn encode_frame_with_trace(
    frame: &WireFrame,
    trace: Option<TraceContext>,
    with_crc32c: bool,
    max_frame_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    let start = out.len();
    if let Err(err) = encode_frame_inner(frame, trace, with_crc32c, max_frame_bytes, start, out) {
        out.truncate(start);
        return Err(err);
    }
    Ok(())
}

fn encode_frame_inner(
    frame: &WireFrame,
    trace: Option<TraceContext>,
    with_crc32c: bool,
    max_frame_bytes: usize,
    start: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    let effective_max = max_frame_bytes
        .min(u32::MAX as usize)
        .min(usize::MAX - REMOTE_FRAME_HEADER_LEN - REMOTE_CRC_LEN);
    let mut flags = 0u8;
    if with_crc32c {
        flags |= WIRE_FLAG_CRC32C;
    }
    if frame.is_control_priority() {
        flags |= WIRE_FLAG_CONTROL_PRIORITY;
    }
    if trace.is_some() {
        flags |= WIRE_FLAG_TRACE_CONTEXT;
    }

    out.extend_from_slice(&[frame.kind_tag(), flags, 0, 0, 0, 0, 0, 0]);
    let body_start = out.len();
    if let Some(tc) = trace {
        check_body_budget(0, TRACE_CONTEXT_WIRE_LEN, effective_max, max_frame_bytes)?;
        out.extend_from_slice(&tc.to_bytes());
    }

    match frame {
        WireFrame::Hello {
            cluster_id,
            node_id,
            node_epoch,
            source_shard,
            target_shard,
            num_shards,
            initial_credits,
            max_frame_bytes: peer_max,
        } => {
            out.extend_from_slice(&REMOTE_PROTOCOL_MAGIC);
            out.extend_from_slice(&REMOTE_PROTOCOL_VERSION.to_le_bytes());
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&cluster_id.to_le_bytes());
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
            out.extend_from_slice(&node_epoch.as_u64().to_le_bytes());
            out.extend_from_slice(&source_shard.as_u16().to_le_bytes());
            out.extend_from_slice(&target_shard.as_u16().to_le_bytes());
            out.extend_from_slice(&num_shards.to_le_bytes());
            out.extend_from_slice(&initial_credits.to_le_bytes());
            out.extend_from_slice(&peer_max.to_le_bytes());
        }
        WireFrame::HelloAck {
            status,
            node_id,
            node_epoch,
            shard,
            num_shards,
            initial_credits,
            max_frame_bytes: peer_max,
        } => {
            out.extend_from_slice(&REMOTE_PROTOCOL_VERSION.to_le_bytes());
            out.push(*status as u8);
            out.push(0);
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
            out.extend_from_slice(&node_epoch.as_u64().to_le_bytes());
            out.extend_from_slice(&shard.as_u16().to_le_bytes());
            out.extend_from_slice(&num_shards.to_le_bytes());
            out.extend_from_slice(&initial_credits.to_le_bytes());
            out.extend_from_slice(&peer_max.to_le_bytes());
        }
        WireFrame::CreditGrant { credits } => {
            out.extend_from_slice(&credits.to_le_bytes());
        }
        WireFrame::Ping { seq, sent_ns } => {
            out.extend_from_slice(&seq.to_le_bytes());
            out.extend_from_slice(&sent_ns.to_le_bytes());
        }
        WireFrame::Pong { seq, echoed_ns } => {
            out.extend_from_slice(&seq.to_le_bytes());
            out.extend_from_slice(&echoed_ns.to_le_bytes());
        }
        WireFrame::ReplyOk { corr_id, payload } => {
            check_body_budget(8, payload.len(), effective_max, max_frame_bytes)?;
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
            out.extend_from_slice(payload);
        }
        WireFrame::ReplyClosed { corr_id } => {
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
        }
        WireFrame::ReplyError {
            corr_id,
            code,
            detail,
        } => {
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
            out.push(*code as u8);
            write_len_prefixed(
                detail.as_bytes(),
                out.len() - body_start,
                effective_max,
                max_frame_bytes,
                out,
            )?;
        }
        WireFrame::CancelReply { corr_id } => {
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
        }
        WireFrame::DeliveryAck {
            delivery_id,
            outcome,
        } => {
            out.extend_from_slice(&delivery_id.as_u64().to_le_bytes());
            match outcome {
                DeliveryOutcome::Accepted => out.push(0),
                DeliveryOutcome::Full => out.push(1),
                DeliveryOutcome::Closed => out.push(2),
                DeliveryOutcome::NotOwner {
                    current_epoch,
                    owner_node,
                    owner_shard,
                } => {
                    out.push(3);
                    out.extend_from_slice(&current_epoch.as_u64().to_le_bytes());
                    match (owner_node, owner_shard) {
                        (Some(node), Some(shard)) => {
                            out.push(1);
                            out.extend_from_slice(&node.as_u32().to_le_bytes());
                            out.extend_from_slice(&shard.as_u16().to_le_bytes());
                        }
                        _ => out.push(0),
                    }
                }
                DeliveryOutcome::UnknownRegion => out.push(4),
                DeliveryOutcome::DecodeError(msg) => {
                    out.push(5);
                    write_len_prefixed(
                        msg.as_bytes(),
                        out.len() - body_start,
                        effective_max,
                        max_frame_bytes,
                        out,
                    )?;
                }
            }
        }
        WireFrame::EntityTell {
            delivery_id,
            mode,
            region_id,
            tablet_id,
            route_epoch,
            entity_key,
            payload,
        } => {
            out.extend_from_slice(&delivery_id.as_u64().to_le_bytes());
            out.push(*mode as u8);
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(&tablet_id.as_u32().to_le_bytes());
            out.extend_from_slice(&route_epoch.as_u64().to_le_bytes());
            write_len_prefixed(
                entity_key,
                out.len() - body_start,
                effective_max,
                max_frame_bytes,
                out,
            )?;
            check_body_budget(out.len() - body_start, payload.len(), effective_max, max_frame_bytes)?;
            out.extend_from_slice(payload);
        }
        WireFrame::ActorTell {
            delivery_id,
            mode,
            target,
            region_id,
            payload,
        } => {
            check_body_budget(27, payload.len(), effective_max, max_frame_bytes)?;
            out.extend_from_slice(&delivery_id.as_u64().to_le_bytes());
            out.push(*mode as u8);
            out.extend_from_slice(&target.node().as_u32().to_le_bytes());
            out.extend_from_slice(&target.shard().as_u16().to_le_bytes());
            out.extend_from_slice(&target.local_id().as_u64().to_le_bytes());
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(payload);
        }
        WireFrame::EntityPassivate {
            delivery_id,
            region_id,
            tablet_id,
            route_epoch,
            entity_key,
        } => {
            out.extend_from_slice(&delivery_id.as_u64().to_le_bytes());
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(&tablet_id.as_u32().to_le_bytes());
            out.extend_from_slice(&route_epoch.as_u64().to_le_bytes());
            write_len_prefixed(
                entity_key,
                out.len() - body_start,
                effective_max,
                max_frame_bytes,
                out,
            )?;
        }
        WireFrame::TabletEntityCount {
            corr_id,
            region_id,
            tablet_id,
            route_epoch,
        }
        | WireFrame::TabletShutdown {
            corr_id,
            region_id,
            tablet_id,
            route_epoch,
        } => {
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(&tablet_id.as_u32().to_le_bytes());
            out.extend_from_slice(&route_epoch.as_u64().to_le_bytes());
        }
        WireFrame::GossipPing {
            seq,
            sender,
            digest,
        }
        | WireFrame::GossipAck {
            seq,
            sender,
            digest,
        } => {
            if digest.len() > MAX_GOSSIP_DIGEST_MEMBERS {
                return Err(WireError::FrameTooLarge {
                    len: digest.len(),
                    max: MAX_GOSSIP_DIGEST_MEMBERS,
                });
            }
            out.extend_from_slice(&seq.to_le_bytes());
            write_member_record(sender, out);
            out.extend_from_slice(&(digest.len() as u16).to_le_bytes());
            for rec in digest {
                write_member_record(rec, out);
            }
        }
        WireFrame::GossipPingReq {
            seq,
            target_node,
            target_addr,
            requester_node,
            requester_addr,
        } => {
            out.extend_from_slice(&seq.to_le_bytes());
            out.extend_from_slice(&target_node.as_u32().to_le_bytes());
            write_socket_addr(*target_addr, out);
            out.extend_from_slice(&requester_node.as_u32().to_le_bytes());
            write_socket_addr(*requester_addr, out);
        }
        WireFrame::GossipPingReqAck {
            seq,
            target_node,
            target_epoch,
            ok,
        } => {
            out.extend_from_slice(&seq.to_le_bytes());
            out.extend_from_slice(&target_node.as_u32().to_le_bytes());
            out.extend_from_slice(&target_epoch.as_u64().to_le_bytes());
            out.push(u8::from(*ok));
        }
        WireFrame::WatchEntity {
            watch_id,
            region_id,
            tablet_id,
            route_epoch,
            entity_key,
        } => {
            out.extend_from_slice(&watch_id.as_u64().to_le_bytes());
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(&tablet_id.as_u32().to_le_bytes());
            out.extend_from_slice(&route_epoch.as_u64().to_le_bytes());
            write_len_prefixed(
                entity_key,
                out.len() - body_start,
                effective_max,
                max_frame_bytes,
                out,
            )?;
        }
        WireFrame::UnwatchEntity {
            watch_id,
            region_id,
            tablet_id,
        } => {
            out.extend_from_slice(&watch_id.as_u64().to_le_bytes());
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(&tablet_id.as_u32().to_le_bytes());
        }
        WireFrame::RemoteDown {
            watch_id,
            actor_id,
            incarnation,
            reason,
        } => {
            out.extend_from_slice(&watch_id.as_u64().to_le_bytes());
            out.extend_from_slice(&actor_id.node().as_u32().to_le_bytes());
            out.extend_from_slice(&actor_id.shard().as_u16().to_le_bytes());
            out.extend_from_slice(&actor_id.local_id().as_u64().to_le_bytes());
            out.extend_from_slice(&incarnation.as_u32().to_le_bytes());
            write_exit_reason(reason, 0, body_start, effective_max, max_frame_bytes, out)?;
        }
        WireFrame::RaftRequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            out.extend_from_slice(&term.to_le_bytes());
            out.extend_from_slice(&candidate_id.as_u32().to_le_bytes());
            out.extend_from_slice(&last_log_index.to_le_bytes());
            out.extend_from_slice(&last_log_term.to_le_bytes());
        }
        WireFrame::RaftRequestVoteResp {
            term,
            voter_id,
            vote_granted,
        } => {
            out.extend_from_slice(&term.to_le_bytes());
            out.extend_from_slice(&voter_id.as_u32().to_le_bytes());
            out.push(u8::from(*vote_granted));
        }
        WireFrame::RaftAppendEntries {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => {
            if entries.len() > MAX_RAFT_ENTRIES_PER_FRAME {
                return Err(WireError::FrameTooLarge {
                    len: entries.len(),
                    max: MAX_RAFT_ENTRIES_PER_FRAME,
                });
            }
            out.extend_from_slice(&term.to_le_bytes());
            out.extend_from_slice(&leader_id.as_u32().to_le_bytes());
            out.extend_from_slice(&prev_log_index.to_le_bytes());
            out.extend_from_slice(&prev_log_term.to_le_bytes());
            out.extend_from_slice(&leader_commit.to_le_bytes());
            out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
            for entry in entries {
                out.extend_from_slice(&entry.term.to_le_bytes());
                out.extend_from_slice(&entry.index.to_le_bytes());
                write_topology_command(&entry.command, out);
            }
        }
        WireFrame::RaftAppendEntriesResp {
            term,
            follower_id,
            success,
            match_index,
        } => {
            out.extend_from_slice(&term.to_le_bytes());
            out.extend_from_slice(&follower_id.as_u32().to_le_bytes());
            out.push(u8::from(*success));
            out.extend_from_slice(&match_index.to_le_bytes());
        }
        WireFrame::RaftPropose { corr_id, command } => {
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
            write_topology_command(command, out);
        }
        WireFrame::RaftProposeResp {
            corr_id,
            accepted,
            leader_hint,
            committed_index,
        } => {
            out.extend_from_slice(&corr_id.as_u64().to_le_bytes());
            out.push(u8::from(*accepted));
            match leader_hint {
                Some(id) => {
                    out.push(1);
                    out.extend_from_slice(&id.as_u32().to_le_bytes());
                }
                None => {
                    out.push(0);
                    out.extend_from_slice(&0u32.to_le_bytes());
                }
            }
            out.extend_from_slice(&committed_index.to_le_bytes());
        }
        WireFrame::RaftInstallSnapshot {
            term,
            leader_id,
            snapshot,
        } => {
            out.extend_from_slice(&term.to_le_bytes());
            out.extend_from_slice(&leader_id.as_u32().to_le_bytes());
            write_raft_snapshot(snapshot, out)?;
        }
        WireFrame::RaftInstallSnapshotResp {
            term,
            follower_id,
            success,
            match_index,
        } => {
            out.extend_from_slice(&term.to_le_bytes());
            out.extend_from_slice(&follower_id.as_u32().to_le_bytes());
            out.push(u8::from(*success));
            out.extend_from_slice(&match_index.to_le_bytes());
        }
        WireFrame::TabletStateChunk {
            transfer_id,
            region_id,
            tablet_id,
            target_shard,
            drain_epoch,
            chunk_seq,
            is_last,
            payload,
        } => {
            check_body_budget(31, payload.len(), effective_max, max_frame_bytes)?;
            out.extend_from_slice(&transfer_id.as_u64().to_le_bytes());
            out.extend_from_slice(&region_id.as_u32().to_le_bytes());
            out.extend_from_slice(&tablet_id.as_u32().to_le_bytes());
            out.extend_from_slice(&target_shard.as_u16().to_le_bytes());
            out.extend_from_slice(&drain_epoch.as_u64().to_le_bytes());
            out.extend_from_slice(&chunk_seq.to_le_bytes());
            out.push(u8::from(*is_last));
            out.extend_from_slice(payload);
        }
        WireFrame::TabletStateAck {
            transfer_id,
            chunk_seq,
            ok,
        } => {
            out.extend_from_slice(&transfer_id.as_u64().to_le_bytes());
            out.extend_from_slice(&chunk_seq.to_le_bytes());
            out.push(u8::from(*ok));
        }
        WireFrame::LinkActor {
            link_id,
            initiator,
            target,
        }
        | WireFrame::UnlinkActor {
            link_id,
            initiator,
            target,
        } => {
            out.extend_from_slice(&link_id.as_u64().to_le_bytes());
            write_actor_id(*initiator, out);
            write_actor_id(*target, out);
        }
        WireFrame::RemoteExit {
            link_id,
            source,
            target,
            reason,
        } => {
            out.extend_from_slice(&link_id.as_u64().to_le_bytes());
            write_actor_id(*source, out);
            write_actor_id(*target, out);
            write_exit_reason(reason, 0, body_start, effective_max, max_frame_bytes, out)?;
        }
        WireFrame::WatchActor { watch_id, target }
        | WireFrame::UnwatchActor { watch_id, target } => {
            out.extend_from_slice(&watch_id.as_u64().to_le_bytes());
            write_actor_id(*target, out);
        }
        WireFrame::ServiceSync {
            node_id,
            node_epoch,
            revision,
            entries,
        } => {
            if entries.len() > MAX_SERVICE_SYNC_ENTRIES {
                return Err(WireError::FrameTooLarge {
                    len: entries.len(),
                    max: MAX_SERVICE_SYNC_ENTRIES,
                });
            }
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
            out.extend_from_slice(&node_epoch.as_u64().to_le_bytes());
            out.extend_from_slice(&revision.to_le_bytes());
            out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
            for (name, actor_id) in entries {
                if name.is_empty() || name.len() > MAX_SERVICE_KEY_BYTES {
                    return Err(WireError::FrameTooLarge {
                        len: name.len(),
                        max: MAX_SERVICE_KEY_BYTES,
                    });
                }
                let name_len = u16::try_from(name.len()).map_err(|_| WireError::FrameTooLarge {
                    len: name.len(),
                    max: MAX_SERVICE_KEY_BYTES,
                })?;
                check_body_budget(
                    out.len() - body_start,
                    2 + name.len() + 14,
                    effective_max,
                    max_frame_bytes,
                )?;
                out.extend_from_slice(&name_len.to_le_bytes());
                out.extend_from_slice(name.as_bytes());
                write_actor_id(*actor_id, out);
            }
        }
        WireFrame::TopicPublish { topic, payload } => {
            if topic.is_empty() || topic.len() > MAX_TOPIC_NAME_BYTES {
                return Err(WireError::FrameTooLarge {
                    len: topic.len(),
                    max: MAX_TOPIC_NAME_BYTES,
                });
            }
            let topic_len = u16::try_from(topic.len()).map_err(|_| WireError::FrameTooLarge {
                len: topic.len(),
                max: MAX_TOPIC_NAME_BYTES,
            })?;
            check_body_budget(
                2 + topic.len(),
                payload.len(),
                effective_max,
                max_frame_bytes,
            )?;
            out.extend_from_slice(&topic_len.to_le_bytes());
            out.extend_from_slice(topic.as_bytes());
            out.extend_from_slice(payload);
        }
        WireFrame::CrdtSync { key, payload } => {
            if key.is_empty() || key.len() > MAX_CRDT_SYNC_KEY_BYTES {
                return Err(WireError::FrameTooLarge {
                    len: key.len(),
                    max: MAX_CRDT_SYNC_KEY_BYTES,
                });
            }
            let key_len = u16::try_from(key.len()).map_err(|_| WireError::FrameTooLarge {
                len: key.len(),
                max: MAX_CRDT_SYNC_KEY_BYTES,
            })?;
            check_body_budget(
                2 + key.len(),
                payload.len(),
                effective_max,
                max_frame_bytes,
            )?;
            out.extend_from_slice(&key_len.to_le_bytes());
            out.extend_from_slice(key.as_bytes());
            out.extend_from_slice(payload);
        }
    }

    let body_len = out.len() - body_start;
    if body_len > effective_max {
        return Err(WireError::FrameTooLarge {
            len: body_len,
            max: max_frame_bytes,
        });
    }
    let body_len_u32 = u32::try_from(body_len).map_err(|_| WireError::FrameTooLarge {
        len: body_len,
        max: max_frame_bytes,
    })?;
    out[start + 4..start + 8].copy_from_slice(&body_len_u32.to_le_bytes());

    if with_crc32c {
        let checksum = crc32c(&out[start..]);
        out.extend_from_slice(&checksum.to_le_bytes());
    }
    Ok(())
}

/// Decodes a complete frame body (plus optional 4-byte CRC32C trailer) given a
/// validated [`WireHeader`].
pub fn decode_frame_body(
    header: WireHeader,
    body_and_crc: &[u8],
) -> Result<WireFrame, WireError> {
    let (frame, _trace) = decode_frame_body_with_trace(header, body_and_crc)?;
    Ok(frame)
}

/// Decodes a complete frame body alongside any attached W3C [`TraceContext`] given a
/// validated [`WireHeader`].
pub fn decode_frame_body_with_trace(
    header: WireHeader,
    body_and_crc: &[u8],
) -> Result<(WireFrame, Option<TraceContext>), WireError> {
    let expected_len = header.remaining_len();
    if body_and_crc.len() < expected_len {
        return Err(WireError::Incomplete);
    }
    if body_and_crc.len() > expected_len {
        return Err(WireError::TrailingBytes(body_and_crc.len() - expected_len));
    }

    let body = &body_and_crc[..header.body_len as usize];
    if header.has_crc32c() {
        let crc_bytes = &body_and_crc[header.body_len as usize..];
        let expected = u32::from_le_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
        let header_bytes = header.to_bytes();
        let actual = crc32c_two_slices(&header_bytes, body);
        if actual != expected {
            return Err(WireError::CrcMismatch { expected, actual });
        }
    }

    let mut cur = Cursor::new(body);
    let trace = if header.has_trace_context() {
        let raw = cur.read_array::<TRACE_CONTEXT_WIRE_LEN>()?;
        let tc = TraceContext::from_bytes(&raw).map_err(WireError::InvalidTraceContext)?;
        Some(tc)
    } else {
        None
    };
    let frame = match header.kind {
        KIND_HELLO => {
            let magic = cur.read_array::<8>()?;
            if magic != REMOTE_PROTOCOL_MAGIC {
                return Err(WireError::BadMagic(magic));
            }
            let version = cur.read_u16()?;
            if version != REMOTE_PROTOCOL_VERSION {
                return Err(WireError::UnsupportedVersion(version));
            }
            let hello_reserved = cur.read_u16()?;
            if hello_reserved != 0 {
                return Err(WireError::InvalidReservedBytes(hello_reserved));
            }
            let cluster_id = cur.read_u64()?;
            let node_id = NodeId(cur.read_u32()?);
            let node_epoch = NodeEpoch(cur.read_u64()?);
            let source_shard = ShardId(cur.read_u16()?);
            let target_shard = ShardId(cur.read_u16()?);
            let num_shards = cur.read_u16()?;
            let initial_credits = cur.read_u32()?;
            let max_frame_bytes = cur.read_u32()?;
            WireFrame::Hello {
                cluster_id,
                node_id,
                node_epoch,
                source_shard,
                target_shard,
                num_shards,
                initial_credits,
                max_frame_bytes,
            }
        }
        KIND_HELLO_ACK => {
            let version = cur.read_u16()?;
            if version != REMOTE_PROTOCOL_VERSION {
                return Err(WireError::UnsupportedVersion(version));
            }
            let status = HelloStatus::from_u8(cur.read_u8()?)?;
            let pad = cur.read_u8()?;
            if pad != 0 {
                return Err(WireError::InvalidReservedBytes(u16::from(pad)));
            }
            let node_id = NodeId(cur.read_u32()?);
            let node_epoch = NodeEpoch(cur.read_u64()?);
            let shard = ShardId(cur.read_u16()?);
            let num_shards = cur.read_u16()?;
            let initial_credits = cur.read_u32()?;
            let max_frame_bytes = cur.read_u32()?;
            WireFrame::HelloAck {
                status,
                node_id,
                node_epoch,
                shard,
                num_shards,
                initial_credits,
                max_frame_bytes,
            }
        }
        KIND_CREDIT_GRANT => WireFrame::CreditGrant {
            credits: cur.read_u32()?,
        },
        KIND_PING => WireFrame::Ping {
            seq: cur.read_u64()?,
            sent_ns: cur.read_u64()?,
        },
        KIND_PONG => WireFrame::Pong {
            seq: cur.read_u64()?,
            echoed_ns: cur.read_u64()?,
        },
        KIND_REPLY_OK => {
            let corr_id = CorrelationId(cur.read_u64()?);
            let payload = cur.read_rest().to_vec();
            WireFrame::ReplyOk { corr_id, payload }
        }
        KIND_REPLY_CLOSED => WireFrame::ReplyClosed {
            corr_id: CorrelationId(cur.read_u64()?),
        },
        KIND_REPLY_ERROR => {
            let corr_id = CorrelationId(cur.read_u64()?);
            let code = RemoteErrorCode::from_u8(cur.read_u8()?)?;
            let detail = cur.read_len_prefixed_utf8()?;
            WireFrame::ReplyError {
                corr_id,
                code,
                detail,
            }
        }
        KIND_CANCEL_REPLY => WireFrame::CancelReply {
            corr_id: CorrelationId(cur.read_u64()?),
        },
        KIND_DELIVERY_ACK => {
            let delivery_id = CorrelationId(cur.read_u64()?);
            let outcome_tag = cur.read_u8()?;
            let outcome = match outcome_tag {
                0 => DeliveryOutcome::Accepted,
                1 => DeliveryOutcome::Full,
                2 => DeliveryOutcome::Closed,
                3 => {
                    let current_epoch = RouteEpoch(cur.read_u64()?);
                    let has_hint = cur.read_u8()?;
                    let (owner_node, owner_shard) = match has_hint {
                        0 => (None, None),
                        1 => (Some(NodeId(cur.read_u32()?)), Some(ShardId(cur.read_u16()?))),
                        other => {
                            return Err(WireError::InvalidEnumTag {
                                field: "not_owner_hint",
                                value: other,
                            });
                        }
                    };
                    DeliveryOutcome::NotOwner {
                        current_epoch,
                        owner_node,
                        owner_shard,
                    }
                }
                4 => DeliveryOutcome::UnknownRegion,
                5 => DeliveryOutcome::DecodeError(cur.read_len_prefixed_utf8()?),
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "delivery_outcome",
                        value: other,
                    });
                }
            };
            WireFrame::DeliveryAck {
                delivery_id,
                outcome,
            }
        }
        KIND_ENTITY_TELL => {
            let delivery_id = CorrelationId(cur.read_u64()?);
            let mode = TellMode::from_u8(cur.read_u8()?)?;
            let region_id = RegionId(cur.read_u32()?);
            let tablet_id = TabletId(cur.read_u32()?);
            let route_epoch = RouteEpoch(cur.read_u64()?);
            let entity_key = cur.read_len_prefixed_bytes()?.to_vec();
            let payload = cur.read_rest().to_vec();
            WireFrame::EntityTell {
                delivery_id,
                mode,
                region_id,
                tablet_id,
                route_epoch,
                entity_key,
                payload,
            }
        }
        KIND_ACTOR_TELL => {
            let delivery_id = CorrelationId(cur.read_u64()?);
            let mode = TellMode::from_u8(cur.read_u8()?)?;
            let node = NodeId(cur.read_u32()?);
            let shard = ShardId(cur.read_u16()?);
            let local = LocalId(cur.read_u64()?);
            let region_id = RegionId(cur.read_u32()?);
            let payload = cur.read_rest().to_vec();
            WireFrame::ActorTell {
                delivery_id,
                mode,
                target: ActorId::new(node, shard, local),
                region_id,
                payload,
            }
        }
        KIND_ENTITY_PASSIVATE => {
            let delivery_id = CorrelationId(cur.read_u64()?);
            let region_id = RegionId(cur.read_u32()?);
            let tablet_id = TabletId(cur.read_u32()?);
            let route_epoch = RouteEpoch(cur.read_u64()?);
            let entity_key = cur.read_len_prefixed_bytes()?.to_vec();
            WireFrame::EntityPassivate {
                delivery_id,
                region_id,
                tablet_id,
                route_epoch,
                entity_key,
            }
        }
        KIND_TABLET_ENTITY_COUNT => WireFrame::TabletEntityCount {
            corr_id: CorrelationId(cur.read_u64()?),
            region_id: RegionId(cur.read_u32()?),
            tablet_id: TabletId(cur.read_u32()?),
            route_epoch: RouteEpoch(cur.read_u64()?),
        },
        KIND_TABLET_SHUTDOWN => WireFrame::TabletShutdown {
            corr_id: CorrelationId(cur.read_u64()?),
            region_id: RegionId(cur.read_u32()?),
            tablet_id: TabletId(cur.read_u32()?),
            route_epoch: RouteEpoch(cur.read_u64()?),
        },
        KIND_GOSSIP_PING | KIND_GOSSIP_ACK => {
            let seq = cur.read_u64()?;
            let sender = read_member_record(&mut cur)?;
            let count = cur.read_u16()? as usize;
            if count > MAX_GOSSIP_DIGEST_MEMBERS {
                return Err(WireError::FrameTooLarge {
                    len: count,
                    max: MAX_GOSSIP_DIGEST_MEMBERS,
                });
            }
            let mut digest = Vec::with_capacity(count);
            for _ in 0..count {
                digest.push(read_member_record(&mut cur)?);
            }
            if header.kind == KIND_GOSSIP_PING {
                WireFrame::GossipPing {
                    seq,
                    sender,
                    digest,
                }
            } else {
                WireFrame::GossipAck {
                    seq,
                    sender,
                    digest,
                }
            }
        }
        KIND_GOSSIP_PING_REQ => {
            let seq = cur.read_u64()?;
            let target_node = NodeId(cur.read_u32()?);
            let target_addr = read_socket_addr(&mut cur)?;
            let requester_node = NodeId(cur.read_u32()?);
            let requester_addr = read_socket_addr(&mut cur)?;
            WireFrame::GossipPingReq {
                seq,
                target_node,
                target_addr,
                requester_node,
                requester_addr,
            }
        }
        KIND_GOSSIP_PING_REQ_ACK => {
            let seq = cur.read_u64()?;
            let target_node = NodeId(cur.read_u32()?);
            let target_epoch = NodeEpoch(cur.read_u64()?);
            let ok = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "ping_req_ok",
                        value: other,
                    });
                }
            };
            WireFrame::GossipPingReqAck {
                seq,
                target_node,
                target_epoch,
                ok,
            }
        }
        KIND_WATCH_ENTITY => {
            let watch_id = CorrelationId(cur.read_u64()?);
            let region_id = RegionId(cur.read_u32()?);
            let tablet_id = TabletId(cur.read_u32()?);
            let route_epoch = RouteEpoch(cur.read_u64()?);
            let entity_key = cur.read_len_prefixed_bytes()?.to_vec();
            WireFrame::WatchEntity {
                watch_id,
                region_id,
                tablet_id,
                route_epoch,
                entity_key,
            }
        }
        KIND_UNWATCH_ENTITY => WireFrame::UnwatchEntity {
            watch_id: CorrelationId(cur.read_u64()?),
            region_id: RegionId(cur.read_u32()?),
            tablet_id: TabletId(cur.read_u32()?),
        },
        KIND_REMOTE_DOWN => {
            let watch_id = CorrelationId(cur.read_u64()?);
            let node = NodeId(cur.read_u32()?);
            let shard = ShardId(cur.read_u16()?);
            let local = LocalId(cur.read_u64()?);
            let incarnation = Incarnation(cur.read_u32()?);
            let reason = read_exit_reason(&mut cur, 0)?;
            WireFrame::RemoteDown {
                watch_id,
                actor_id: ActorId::new(node, shard, local),
                incarnation,
                reason,
            }
        }
        KIND_RAFT_REQUEST_VOTE => WireFrame::RaftRequestVote {
            term: cur.read_u64()?,
            candidate_id: NodeId(cur.read_u32()?),
            last_log_index: cur.read_u64()?,
            last_log_term: cur.read_u64()?,
        },
        KIND_RAFT_REQUEST_VOTE_RESP => {
            let term = cur.read_u64()?;
            let voter_id = NodeId(cur.read_u32()?);
            let vote_granted = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "raft_vote_granted",
                        value: other,
                    });
                }
            };
            WireFrame::RaftRequestVoteResp {
                term,
                voter_id,
                vote_granted,
            }
        }
        KIND_RAFT_APPEND_ENTRIES => {
            let term = cur.read_u64()?;
            let leader_id = NodeId(cur.read_u32()?);
            let prev_log_index = cur.read_u64()?;
            let prev_log_term = cur.read_u64()?;
            let leader_commit = cur.read_u64()?;
            let count = cur.read_u16()? as usize;
            if count > MAX_RAFT_ENTRIES_PER_FRAME {
                return Err(WireError::FrameTooLarge {
                    len: count,
                    max: MAX_RAFT_ENTRIES_PER_FRAME,
                });
            }
            if count.saturating_mul(17) > cur.remaining() {
                return Err(WireError::TruncatedBody);
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let entry_term = cur.read_u64()?;
                let entry_index = cur.read_u64()?;
                let command = read_topology_command(cur.bytes, &mut cur.pos)?;
                entries.push(RaftLogEntry {
                    term: entry_term,
                    index: entry_index,
                    command,
                });
            }
            WireFrame::RaftAppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            }
        }
        KIND_RAFT_APPEND_ENTRIES_RESP => {
            let term = cur.read_u64()?;
            let follower_id = NodeId(cur.read_u32()?);
            let success = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "raft_append_success",
                        value: other,
                    });
                }
            };
            let match_index = cur.read_u64()?;
            WireFrame::RaftAppendEntriesResp {
                term,
                follower_id,
                success,
                match_index,
            }
        }
        KIND_RAFT_PROPOSE => {
            let corr_id = CorrelationId(cur.read_u64()?);
            let command = read_topology_command(cur.bytes, &mut cur.pos)?;
            WireFrame::RaftPropose { corr_id, command }
        }
        KIND_RAFT_PROPOSE_RESP => {
            let corr_id = CorrelationId(cur.read_u64()?);
            let accepted = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "raft_propose_accepted",
                        value: other,
                    });
                }
            };
            let has_hint = cur.read_u8()?;
            let raw_hint = cur.read_u32()?;
            let leader_hint = match has_hint {
                0 => None,
                1 => Some(NodeId(raw_hint)),
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "raft_leader_hint",
                        value: other,
                    });
                }
            };
            let committed_index = cur.read_u64()?;
            WireFrame::RaftProposeResp {
                corr_id,
                accepted,
                leader_hint,
                committed_index,
            }
        }
        KIND_RAFT_INSTALL_SNAPSHOT => {
            let term = cur.read_u64()?;
            let leader_id = NodeId(cur.read_u32()?);
            let snapshot = read_raft_snapshot(cur.bytes, &mut cur.pos)?;
            WireFrame::RaftInstallSnapshot {
                term,
                leader_id,
                snapshot,
            }
        }
        KIND_RAFT_INSTALL_SNAPSHOT_RESP => {
            let term = cur.read_u64()?;
            let follower_id = NodeId(cur.read_u32()?);
            let success = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "raft_install_snapshot_success",
                        value: other,
                    });
                }
            };
            let match_index = cur.read_u64()?;
            WireFrame::RaftInstallSnapshotResp {
                term,
                follower_id,
                success,
                match_index,
            }
        }
        KIND_TABLET_STATE_CHUNK => {
            let transfer_id = CorrelationId(cur.read_u64()?);
            let region_id = RegionId(cur.read_u32()?);
            let tablet_id = TabletId(cur.read_u32()?);
            let target_shard = ShardId(cur.read_u16()?);
            let drain_epoch = RouteEpoch(cur.read_u64()?);
            let chunk_seq = cur.read_u32()?;
            let is_last = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "tablet_state_is_last",
                        value: other,
                    });
                }
            };
            let payload = cur.read_rest().to_vec();
            WireFrame::TabletStateChunk {
                transfer_id,
                region_id,
                tablet_id,
                target_shard,
                drain_epoch,
                chunk_seq,
                is_last,
                payload,
            }
        }
        KIND_TABLET_STATE_ACK => {
            let transfer_id = CorrelationId(cur.read_u64()?);
            let chunk_seq = cur.read_u32()?;
            let ok = match cur.read_u8()? {
                0 => false,
                1 => true,
                other => {
                    return Err(WireError::InvalidEnumTag {
                        field: "tablet_state_ack_ok",
                        value: other,
                    });
                }
            };
            WireFrame::TabletStateAck {
                transfer_id,
                chunk_seq,
                ok,
            }
        }
        KIND_LINK_ACTOR => {
            let link_id = CorrelationId(cur.read_u64()?);
            let initiator = read_actor_id(&mut cur)?;
            let target = read_actor_id(&mut cur)?;
            WireFrame::LinkActor {
                link_id,
                initiator,
                target,
            }
        }
        KIND_UNLINK_ACTOR => {
            let link_id = CorrelationId(cur.read_u64()?);
            let initiator = read_actor_id(&mut cur)?;
            let target = read_actor_id(&mut cur)?;
            WireFrame::UnlinkActor {
                link_id,
                initiator,
                target,
            }
        }
        KIND_REMOTE_EXIT => {
            let link_id = CorrelationId(cur.read_u64()?);
            let source = read_actor_id(&mut cur)?;
            let target = read_actor_id(&mut cur)?;
            let reason = read_exit_reason(&mut cur, 0)?;
            WireFrame::RemoteExit {
                link_id,
                source,
                target,
                reason,
            }
        }
        KIND_WATCH_ACTOR => {
            let watch_id = CorrelationId(cur.read_u64()?);
            let target = read_actor_id(&mut cur)?;
            WireFrame::WatchActor { watch_id, target }
        }
        KIND_UNWATCH_ACTOR => {
            let watch_id = CorrelationId(cur.read_u64()?);
            let target = read_actor_id(&mut cur)?;
            WireFrame::UnwatchActor { watch_id, target }
        }
        KIND_SERVICE_SYNC => {
            let node_id = NodeId(cur.read_u32()?);
            let node_epoch = NodeEpoch(cur.read_u64()?);
            let revision = cur.read_u64()?;
            let count = cur.read_u16()? as usize;
            if count > MAX_SERVICE_SYNC_ENTRIES {
                return Err(WireError::FrameTooLarge {
                    len: count,
                    max: MAX_SERVICE_SYNC_ENTRIES,
                });
            }
            if count.saturating_mul(17) > cur.remaining() {
                return Err(WireError::TruncatedBody);
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let name_len = cur.read_u16()? as usize;
                if name_len == 0 || name_len > MAX_SERVICE_KEY_BYTES {
                    return Err(WireError::FrameTooLarge {
                        len: name_len,
                        max: MAX_SERVICE_KEY_BYTES,
                    });
                }
                let name_bytes = cur.read_exact(name_len)?;
                let name = core::str::from_utf8(name_bytes).map_err(|_| WireError::InvalidUtf8)?;
                let actor_id = read_actor_id(&mut cur)?;
                entries.push((String::from(name), actor_id));
            }
            WireFrame::ServiceSync {
                node_id,
                node_epoch,
                revision,
                entries,
            }
        }
        KIND_TOPIC_PUBLISH => {
            let topic_len = cur.read_u16()? as usize;
            if topic_len == 0 || topic_len > MAX_TOPIC_NAME_BYTES {
                return Err(WireError::FrameTooLarge {
                    len: topic_len,
                    max: MAX_TOPIC_NAME_BYTES,
                });
            }
            let topic_bytes = cur.read_exact(topic_len)?;
            let topic = core::str::from_utf8(topic_bytes).map_err(|_| WireError::InvalidUtf8)?;
            let payload = cur.read_rest().to_vec();
            WireFrame::TopicPublish {
                topic: String::from(topic),
                payload,
            }
        }
        KIND_CRDT_SYNC => {
            let key_len = cur.read_u16()? as usize;
            if key_len == 0 || key_len > MAX_CRDT_SYNC_KEY_BYTES {
                return Err(WireError::FrameTooLarge {
                    len: key_len,
                    max: MAX_CRDT_SYNC_KEY_BYTES,
                });
            }
            let key_bytes = cur.read_exact(key_len)?;
            let key = core::str::from_utf8(key_bytes).map_err(|_| WireError::InvalidUtf8)?;
            let payload = cur.read_rest().to_vec();
            WireFrame::CrdtSync {
                key: String::from(key),
                payload,
            }
        }
        other => return Err(WireError::UnknownFrameKind(other)),
    };

    if cur.remaining() != 0 {
        return Err(WireError::TrailingBytes(cur.remaining()));
    }
    Ok((frame, trace))
}

/// Decodes one frame from the front of `bytes`, returning `(frame, bytes_consumed)`.
pub fn decode_frame(bytes: &[u8], max_frame_bytes: usize) -> Result<(WireFrame, usize), WireError> {
    let (frame, _trace, consumed) = decode_frame_with_trace(bytes, max_frame_bytes)?;
    Ok((frame, consumed))
}

/// Decodes one frame plus any attached W3C [`TraceContext`] from the front of `bytes`,
/// returning `(frame, trace, bytes_consumed)`.
pub fn decode_frame_with_trace(
    bytes: &[u8],
    max_frame_bytes: usize,
) -> Result<(WireFrame, Option<TraceContext>, usize), WireError> {
    if bytes.len() < REMOTE_FRAME_HEADER_LEN {
        return Err(WireError::Incomplete);
    }
    let header_arr: [u8; REMOTE_FRAME_HEADER_LEN] = bytes[..REMOTE_FRAME_HEADER_LEN]
        .try_into()
        .expect("slice length checked");
    let header = decode_frame_header(&header_arr, max_frame_bytes)?;
    let total_len = REMOTE_FRAME_HEADER_LEN
        .checked_add(header.remaining_len())
        .ok_or(WireError::FrameTooLarge {
            len: header.body_len as usize,
            max: max_frame_bytes,
        })?;
    if bytes.len() < total_len {
        return Err(WireError::Incomplete);
    }
    let (frame, trace) =
        decode_frame_body_with_trace(header, &bytes[REMOTE_FRAME_HEADER_LEN..total_len])?;
    Ok((frame, trace, total_len))
}

fn check_body_budget(
    current_body_len: usize,
    extra: usize,
    effective_max: usize,
    reported_max: usize,
) -> Result<(), WireError> {
    match current_body_len.checked_add(extra) {
        Some(total) if total <= effective_max => Ok(()),
        Some(total) => Err(WireError::FrameTooLarge {
            len: total,
            max: reported_max,
        }),
        None => Err(WireError::FrameTooLarge {
            len: usize::MAX,
            max: reported_max,
        }),
    }
}

fn write_len_prefixed(
    bytes: &[u8],
    current_body_len: usize,
    effective_max: usize,
    reported_max: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    let field_len = bytes.len().checked_add(4).ok_or(WireError::FrameTooLarge {
        len: usize::MAX,
        max: reported_max,
    })?;
    check_body_budget(current_body_len, field_len, effective_max, reported_max)?;
    let len = u32::try_from(bytes.len()).map_err(|_| WireError::FrameTooLarge {
        len: bytes.len(),
        max: reported_max,
    })?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn crc32c_two_slices(a: &[u8], b: &[u8]) -> u32 {
    crc32c_update(crc32c(a), b)
}

fn write_socket_addr(addr: SocketAddr, out: &mut Vec<u8>) {
    match addr.ip() {
        IpAddr::V4(v4) => {
            out.push(4);
            out.extend_from_slice(&v4.octets());
        }
        IpAddr::V6(v6) => {
            out.push(6);
            out.extend_from_slice(&v6.octets());
        }
    }
    out.extend_from_slice(&addr.port().to_le_bytes());
}

fn read_socket_addr(cur: &mut Cursor<'_>) -> Result<SocketAddr, WireError> {
    let ip = match cur.read_u8()? {
        4 => IpAddr::V4(Ipv4Addr::from(cur.read_array::<4>()?)),
        6 => IpAddr::V6(Ipv6Addr::from(cur.read_array::<16>()?)),
        other => {
            return Err(WireError::InvalidEnumTag {
                field: "socket_addr_family",
                value: other,
            });
        }
    };
    let port = cur.read_u16()?;
    Ok(SocketAddr::new(ip, port))
}

fn write_member_record(rec: &MemberRecord, out: &mut Vec<u8>) {
    out.extend_from_slice(&rec.node_id.as_u32().to_le_bytes());
    out.extend_from_slice(&rec.node_epoch.as_u64().to_le_bytes());
    write_socket_addr(rec.addr, out);
    out.extend_from_slice(&rec.num_shards.to_le_bytes());
    out.push(rec.status as u8);
    out.extend_from_slice(&rec.incarnation.to_le_bytes());
}

fn read_member_record(cur: &mut Cursor<'_>) -> Result<MemberRecord, WireError> {
    let node_id = NodeId(cur.read_u32()?);
    let node_epoch = NodeEpoch(cur.read_u64()?);
    let addr = read_socket_addr(cur)?;
    let num_shards = cur.read_u16()?;
    let status_byte = cur.read_u8()?;
    let status = MemberStatus::from_u8(status_byte).ok_or(WireError::InvalidEnumTag {
        field: "member_status",
        value: status_byte,
    })?;
    let incarnation = cur.read_u64()?;
    Ok(MemberRecord {
        node_id,
        node_epoch,
        addr,
        num_shards,
        status,
        incarnation,
    })
}

fn write_actor_id(id: ActorId, out: &mut Vec<u8>) {
    out.extend_from_slice(&id.node().as_u32().to_le_bytes());
    out.extend_from_slice(&id.shard().as_u16().to_le_bytes());
    out.extend_from_slice(&id.local_id().as_u64().to_le_bytes());
}

fn read_actor_id(cur: &mut Cursor<'_>) -> Result<ActorId, WireError> {
    let node = NodeId(cur.read_u32()?);
    let shard = ShardId(cur.read_u16()?);
    let local = LocalId(cur.read_u64()?);
    Ok(ActorId::new(node, shard, local))
}

fn write_exit_reason(
    reason: &ExitReason,
    depth: u8,
    body_start: usize,
    effective_max: usize,
    reported_max: usize,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    if depth > MAX_EXIT_REASON_DEPTH {
        out.push(0);
        return Ok(());
    }
    match reason {
        ExitReason::Normal => out.push(0),
        ExitReason::Killed => out.push(1),
        ExitReason::Passivated => out.push(2),
        ExitReason::Failed(msg) => {
            out.push(3);
            write_len_prefixed(
                msg.as_bytes(),
                out.len() - body_start,
                effective_max,
                reported_max,
                out,
            )?;
        }
        ExitReason::Panicked(msg) => {
            out.push(4);
            write_len_prefixed(
                msg.as_bytes(),
                out.len() - body_start,
                effective_max,
                reported_max,
                out,
            )?;
        }
        ExitReason::RestartLimitExceeded { last_reason } => {
            if depth >= MAX_EXIT_REASON_DEPTH {
                out.push(0);
            } else {
                out.push(5);
                write_exit_reason(
                    last_reason,
                    depth + 1,
                    body_start,
                    effective_max,
                    reported_max,
                    out,
                )?;
            }
        }
        ExitReason::LinkedExit { source, reason } => {
            if depth >= MAX_EXIT_REASON_DEPTH {
                out.push(0);
            } else {
                out.push(6);
                out.extend_from_slice(&source.node().as_u32().to_le_bytes());
                out.extend_from_slice(&source.shard().as_u16().to_le_bytes());
                out.extend_from_slice(&source.local_id().as_u64().to_le_bytes());
                write_exit_reason(
                    reason,
                    depth + 1,
                    body_start,
                    effective_max,
                    reported_max,
                    out,
                )?;
            }
        }
        ExitReason::NodeDown { node, node_epoch } => {
            out.push(7);
            out.extend_from_slice(&node.as_u32().to_le_bytes());
            out.extend_from_slice(&node_epoch.to_le_bytes());
        }
    }
    Ok(())
}

fn read_exit_reason(cur: &mut Cursor<'_>, depth: u8) -> Result<ExitReason, WireError> {
    if depth > MAX_EXIT_REASON_DEPTH {
        return Err(WireError::InvalidEnumTag {
            field: "exit_reason_depth",
            value: depth,
        });
    }
    match cur.read_u8()? {
        0 => Ok(ExitReason::Normal),
        1 => Ok(ExitReason::Killed),
        2 => Ok(ExitReason::Passivated),
        3 => Ok(ExitReason::Failed(cur.read_len_prefixed_utf8()?)),
        4 => Ok(ExitReason::Panicked(cur.read_len_prefixed_utf8()?)),
        5 => Ok(ExitReason::RestartLimitExceeded {
            last_reason: Box::new(read_exit_reason(cur, depth + 1)?),
        }),
        6 => {
            let node = NodeId(cur.read_u32()?);
            let shard = ShardId(cur.read_u16()?);
            let local = LocalId(cur.read_u64()?);
            let inner = read_exit_reason(cur, depth + 1)?;
            Ok(ExitReason::LinkedExit {
                source: ActorId::new(node, shard, local),
                reason: Box::new(inner),
            })
        }
        7 => {
            let node = NodeId(cur.read_u32()?);
            let node_epoch = cur.read_u64()?;
            Ok(ExitReason::NodeDown { node, node_epoch })
        }
        other => Err(WireError::InvalidEnumTag {
            field: "exit_reason",
            value: other,
        }),
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    #[inline]
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    #[inline]
    const fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn read_exact(&mut self, len: usize) -> Result<&'a [u8], WireError> {
        let end = self.pos.checked_add(len).ok_or(WireError::TruncatedBody)?;
        if end > self.bytes.len() {
            return Err(WireError::TruncatedBody);
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], WireError> {
        let slice = self.read_exact(N)?;
        let mut arr = [0u8; N];
        arr.copy_from_slice(slice);
        Ok(arr)
    }

    fn read_u8(&mut self) -> Result<u8, WireError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, WireError> {
        Ok(u16::from_le_bytes(self.read_array::<2>()?))
    }

    fn read_u32(&mut self) -> Result<u32, WireError> {
        Ok(u32::from_le_bytes(self.read_array::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64, WireError> {
        Ok(u64::from_le_bytes(self.read_array::<8>()?))
    }

    fn read_len_prefixed_bytes(&mut self) -> Result<&'a [u8], WireError> {
        let len = self.read_u32()? as usize;
        self.read_exact(len)
    }

    fn read_len_prefixed_utf8(&mut self) -> Result<String, WireError> {
        let slice = self.read_len_prefixed_bytes()?;
        let text = core::str::from_utf8(slice).map_err(|_| WireError::InvalidUtf8)?;
        Ok(String::from(text))
    }

    fn read_rest(&mut self) -> &'a [u8] {
        let slice = &self.bytes[self.pos..];
        self.pos = self.bytes.len();
        slice
    }
}
