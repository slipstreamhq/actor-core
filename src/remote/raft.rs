//! `#![no_std]` symmetric Raft tablet-topology consensus engine, two-phase
//! lease-fenced tablet rebalancing (`H2-1`, `H2-2`), CRC32C Raft state codec,
//! and optional AP gossip-ring topology state machine (Horizon 2.3).
//!
//! Architecture split (modern ScyllaDB style):
//! - **Hot path (data plane):** Zero Raft traffic per actor message. Callers read
//!   their local `TabletTable` directly and fence requests with `RouteEpoch`.
//! - **Control plane (topology & quarantine):** Voting nodes run [`RaftTopologyNode`]
//!   on Shard 0 to replicate deterministic [`TopologyCommand`] entries (`RegisterNode`,
//!   `QuarantineNode`, `BeginMigration`, `CommitMigration`, `AbortMigration`).
//! - **Two-phase lease handoff (`H2-1`, `H2-2`):**
//!   1. `BeginMigration` puts a tablet into `draining` at a fresh `drain_epoch`,
//!      fencing out new writes while the outgoing owner drains and flushes local
//!      entities (including `PersistentActor` WAL/snapshots).
//!   2. `CommitMigration` atomically transfers ownership to `(to_node, to_shard)` at
//!      `target_epoch = drain_epoch + 1`, after which the incoming owner activates
//!      the tablet and stale callers transparently redirect via `NotOwner`.
//! - **Optional AP mode ([`GossipRingTopology`]):** For stateless or idempotent
//!   entities that prefer availability over single-writer CP guarantees, reacts
//!   directly to SWIM [`ClusterEvent`]s without consensus.

use alloc::{collections::BTreeMap, vec::Vec};
use core::fmt;

pub use raft_core::{MAX_RAFT_ENTRIES_PER_FRAME, RaftConfig, RaftRole};

use crate::{
    id::{NodeId, ShardId},
    remote::{
        membership::{ClusterEvent, MemberStatus},
        topology::{NodeEpoch, RouteEpoch, RouteRejection, TabletId, TabletOwner, TabletTable},
        wire::WireError,
    },
    runtime::Instant,
    wal_format::crc32c,
};

/// Hard cap on persisted Raft log entries decoded from disk or wire.
pub const MAX_RAFT_LOG_ENTRIES: usize = 65_536;

/// Hard cap on voters carried inside a single [`RaftSnapshotData`].
pub const MAX_RAFT_SNAPSHOT_VOTERS: usize = 256;

/// Hard cap on tablets carried inside a single [`RaftSnapshotData`].
pub const MAX_RAFT_SNAPSHOT_TABLETS: usize = 65_536;

/// Hard cap on node records carried inside a single [`RaftSnapshotData`].
pub const MAX_RAFT_SNAPSHOT_NODES: usize = 4096;

/// 8-byte magic header prefixing persisted Raft state files.
pub const RAFT_STATE_MAGIC: [u8; 8] = *b"GARFT001";

/// Binary format version for persisted Raft state files (v2 adds optional snapshot payload).
pub const RAFT_STATE_VERSION: u16 = 2;

const RAFT_STATE_VERSION_V1: u16 = 1;

/// Replicated topology & membership commands committed through symmetric Raft.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopologyCommand {
    /// Leader barrier entry appended on election to advance commit index (Raft Figure 8).
    Noop,
    /// Registers or reactivates a cluster node and its Glommio shard count in topology.
    RegisterNode {
        /// Cluster node identifier.
        node_id: NodeId,
        /// Number of local Glommio shards hosted by `node_id` (`>= 1`).
        num_shards: u16,
    },
    /// Authoritatively quarantines `(node_id, node_epoch)` across the cluster (`H2-4`).
    QuarantineNode {
        /// Node being quarantined.
        node_id: NodeId,
        /// Monotonic boot epoch watermark being permanently fenced.
        node_epoch: NodeEpoch,
    },
    /// Phase 1 of lease-fenced tablet handoff (`H2-1`): pauses writes and drains outgoing owner.
    BeginMigration {
        /// Virtual tablet being migrated.
        tablet: TabletId,
        /// Destination cluster node.
        to_node: NodeId,
        /// Destination local Glommio shard on `to_node`.
        to_shard: ShardId,
    },
    /// Phase 2 of lease-fenced tablet handoff (`H2-1`): installs new owner after drain completes
    /// or outgoing owner is authoritatively quarantined.
    CommitMigration {
        /// Virtual tablet completing migration.
        tablet: TabletId,
        /// Exact Phase 1 `drain_epoch` being finalized.
        drain_epoch: RouteEpoch,
    },
    /// Cancels an in-flight Phase 1 migration (for example, if destination died mid-drain)
    /// and restores ownership to the original owner at a strictly higher epoch.
    AbortMigration {
        /// Virtual tablet whose migration is aborted.
        tablet: TabletId,
        /// Exact Phase 1 `drain_epoch` being aborted.
        drain_epoch: RouteEpoch,
    },
    /// Ongaro §4.1 single-server Raft membership change adding `node_id` as a quorum voter.
    AddVoter {
        /// Cluster node added to the Raft voting quorum.
        node_id: NodeId,
    },
    /// Ongaro §4.1 single-server Raft membership change removing `node_id` from the quorum.
    RemoveVoter {
        /// Cluster node removed from the Raft voting quorum.
        node_id: NodeId,
    },
}

/// Single replicated entry in the symmetric Raft topology log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftLogEntry {
    /// Leader election term in which this entry was created.
    pub term: u64,
    /// 1-based monotonic log index.
    pub index: u64,
    /// Deterministic topology command applied on quorum commit.
    pub command: TopologyCommand,
}

/// Metadata tracking an active Phase 1 tablet drain before Phase 2 activation (`H2-1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletMigration {
    /// Virtual tablet undergoing handoff.
    pub tablet: TabletId,
    /// Outgoing owner node currently draining entities.
    pub from_node: NodeId,
    /// Outgoing owner shard on `from_node`.
    pub from_shard: ShardId,
    /// Incoming destination node awaiting `CommitMigration`.
    pub to_node: NodeId,
    /// Incoming destination shard on `to_node`.
    pub to_shard: ShardId,
    /// Fencing epoch active during Phase 1 drain (rejects all writes).
    pub drain_epoch: RouteEpoch,
    /// Fencing epoch installed when Phase 2 `CommitMigration` commits (`drain_epoch + 1`).
    pub target_epoch: RouteEpoch,
}

/// Replicated node capacity and quarantine state inside [`TopologyStateMachine`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeSlotInfo {
    /// Cluster node identifier.
    pub node_id: NodeId,
    /// Number of Glommio shards available for tablet placement.
    pub num_shards: u16,
    /// `true` if eligible to host tablets.
    pub active: bool,
    /// Highest authoritatively quarantined [`NodeEpoch`] for this node, if any.
    pub quarantined_epoch: Option<NodeEpoch>,
}

/// Side-effect emitted when a committed [`TopologyCommand`] is applied to [`TopologyStateMachine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TopologyEffect {
    /// Phase 1 drain started: `migration.from_node` must drain/flush local entities in
    /// `migration.tablet` and report completion to the Raft leader.
    BeginDrain {
        /// Active migration record.
        migration: TabletMigration,
    },
    /// Phase 2 migration committed: `new_owner.node` must activate `tablet` on `new_owner.shard`.
    CommitMigration {
        /// Migrated virtual tablet.
        tablet: TabletId,
        /// Previous tablet owner.
        previous_owner: TabletOwner,
        /// Newly installed tablet owner.
        new_owner: TabletOwner,
    },
    /// Phase 1 migration aborted: original `owner` resumes ownership at bumped epoch.
    AbortMigration {
        /// Tablet whose migration was aborted.
        tablet: TabletId,
        /// Restored owner with bumped fencing epoch.
        owner: TabletOwner,
    },
    /// Authoritative cluster quarantine committed (`H2-4`): every node must enforce
    /// monotonic quarantine in its transport and membership layers.
    QuarantineNode {
        /// Quarantined node identifier.
        node_id: NodeId,
        /// Quarantined monotonic boot epoch.
        node_epoch: NodeEpoch,
    },
    /// Node registered or reactivated in cluster topology.
    NodeRegistered {
        /// Registered node identifier.
        node_id: NodeId,
        /// Local Glommio shard count.
        num_shards: u16,
    },
    /// Raft quorum voter membership changed via single-server reconfiguration (`AddVoter`/`RemoveVoter`).
    VotersUpdated {
        /// Sorted list of active Raft voters after this committed configuration change.
        voters: Vec<NodeId>,
    },
}

/// Complete compacted Raft topology snapshot transferred via `RaftInstallSnapshot` and
/// persisted atomically inside [`RaftPersistentState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftSnapshotData {
    /// Highest 1-based Raft log index included in this snapshot.
    pub last_included_index: u64,
    /// Raft term of `last_included_index`.
    pub last_included_term: u64,
    /// Committed sorted Raft voter set as of `last_included_index`.
    pub voters: Vec<NodeId>,
    /// Virtual-tablet ownership table as of `last_included_index`.
    pub table: TabletTable,
    /// Active Phase 1 draining migrations as of `last_included_index`.
    pub draining: Vec<TabletMigration>,
    /// Replicated node capacity and quarantine entries as of `last_included_index`.
    pub nodes: Vec<NodeSlotInfo>,
    /// Next monotonic fencing [`RouteEpoch`] counter as of `last_included_index`.
    pub next_epoch: u64,
}

#[inline]
const fn to_core_migration(m: TabletMigration) -> tablet_topology::TabletMigration<NodeId> {
    tablet_topology::TabletMigration {
        tablet: m.tablet.into_core(),
        from_node: m.from_node,
        from_shard: m.from_shard.as_u16(),
        to_node: m.to_node,
        to_shard: m.to_shard.as_u16(),
        drain_epoch: m.drain_epoch,
        target_epoch: m.target_epoch,
    }
}

#[inline]
const fn from_core_migration(m: tablet_topology::TabletMigration<NodeId>) -> TabletMigration {
    TabletMigration {
        tablet: TabletId::from_core(m.tablet),
        from_node: m.from_node,
        from_shard: ShardId(m.from_shard),
        to_node: m.to_node,
        to_shard: ShardId(m.to_shard),
        drain_epoch: m.drain_epoch,
        target_epoch: m.target_epoch,
    }
}

#[inline]
const fn to_core_node_slot(n: NodeSlotInfo) -> tablet_topology::NodeSlotInfo<NodeId> {
    tablet_topology::NodeSlotInfo {
        node_id: n.node_id,
        num_shards: n.num_shards,
        active: n.active,
        quarantined_epoch: match n.quarantined_epoch {
            Some(e) => Some(e.as_u64()),
            None => None,
        },
    }
}

#[inline]
const fn from_core_node_slot(n: tablet_topology::NodeSlotInfo<NodeId>) -> NodeSlotInfo {
    NodeSlotInfo {
        node_id: n.node_id,
        num_shards: n.num_shards,
        active: n.active,
        quarantined_epoch: match n.quarantined_epoch {
            Some(e) => Some(NodeEpoch(e)),
            None => None,
        },
    }
}

#[inline]
const fn to_core_topology_cmd(
    cmd: TopologyCommand,
) -> Option<tablet_topology::TopologyCommand<NodeId>> {
    match cmd {
        TopologyCommand::Noop => Some(tablet_topology::TopologyCommand::Noop),
        TopologyCommand::RegisterNode {
            node_id,
            num_shards,
        } => Some(tablet_topology::TopologyCommand::RegisterNode {
            node_id,
            num_shards,
        }),
        TopologyCommand::QuarantineNode {
            node_id,
            node_epoch,
        } => Some(tablet_topology::TopologyCommand::QuarantineNode {
            node_id,
            node_epoch: node_epoch.as_u64(),
        }),
        TopologyCommand::BeginMigration {
            tablet,
            to_node,
            to_shard,
        } => Some(tablet_topology::TopologyCommand::BeginMigration {
            tablet: tablet.into_core(),
            to_node,
            to_shard: to_shard.as_u16(),
        }),
        TopologyCommand::CommitMigration {
            tablet,
            drain_epoch,
        } => Some(tablet_topology::TopologyCommand::CommitMigration {
            tablet: tablet.into_core(),
            drain_epoch,
        }),
        TopologyCommand::AbortMigration {
            tablet,
            drain_epoch,
        } => Some(tablet_topology::TopologyCommand::AbortMigration {
            tablet: tablet.into_core(),
            drain_epoch,
        }),
        TopologyCommand::AddVoter { .. } | TopologyCommand::RemoveVoter { .. } => None,
    }
}

#[inline]
const fn from_core_topology_effect(eff: tablet_topology::TopologyEffect<NodeId>) -> TopologyEffect {
    match eff {
        tablet_topology::TopologyEffect::BeginDrain { migration } => TopologyEffect::BeginDrain {
            migration: from_core_migration(migration),
        },
        tablet_topology::TopologyEffect::CommitMigration {
            tablet,
            previous_owner,
            new_owner,
        } => TopologyEffect::CommitMigration {
            tablet: TabletId::from_core(tablet),
            previous_owner: TabletOwner::from_core(previous_owner),
            new_owner: TabletOwner::from_core(new_owner),
        },
        tablet_topology::TopologyEffect::AbortMigration { tablet, owner } => {
            TopologyEffect::AbortMigration {
                tablet: TabletId::from_core(tablet),
                owner: TabletOwner::from_core(owner),
            }
        }
        tablet_topology::TopologyEffect::QuarantineNode {
            node_id,
            node_epoch,
        } => TopologyEffect::QuarantineNode {
            node_id,
            node_epoch: NodeEpoch(node_epoch),
        },
        tablet_topology::TopologyEffect::NodeRegistered {
            node_id,
            num_shards,
        } => TopologyEffect::NodeRegistered {
            node_id,
            num_shards,
        },
    }
}

/// Deterministic replicated state machine backing symmetric Raft tablet ownership.
///
/// Delegates all two-phase lease-fenced migration, quarantine, and minimal-move
/// rebalancing logic to [`tablet_topology::TopologyStateMachine`].
#[derive(Clone, Debug)]
pub struct TopologyStateMachine {
    inner: tablet_topology::TopologyStateMachine<NodeId>,
    table: TabletTable,
    draining: BTreeMap<TabletId, TabletMigration>,
    nodes: BTreeMap<NodeId, NodeSlotInfo>,
}

impl TopologyStateMachine {
    fn from_inner(inner: tablet_topology::TopologyStateMachine<NodeId>) -> Self {
        let mut sm = Self {
            table: TabletTable::from_core(inner.table().clone()),
            draining: BTreeMap::new(),
            nodes: BTreeMap::new(),
            inner,
        };
        sm.sync_views();
        sm
    }

    fn sync_views(&mut self) {
        self.table = TabletTable::from_core(self.inner.table().clone());
        self.draining = self
            .inner
            .draining()
            .iter()
            .map(|(&tid, &m)| (TabletId::from_core(tid), from_core_migration(m)))
            .collect();
        self.nodes = self
            .inner
            .nodes()
            .iter()
            .map(|(&nid, &info)| (nid, from_core_node_slot(info)))
            .collect();
    }

    /// Creates a new [`TopologyStateMachine`] initialized from `initial_table` and `initial_nodes`.
    pub fn new(initial_table: TabletTable, initial_nodes: &[(NodeId, u16)]) -> Self {
        let inner =
            tablet_topology::TopologyStateMachine::new(initial_table.into_core(), initial_nodes);
        Self::from_inner(inner)
    }

    /// Reconstructs a [`TopologyStateMachine`] directly from a committed [`RaftSnapshotData`].
    pub fn from_snapshot(snap: &RaftSnapshotData) -> Self {
        let core_snap = tablet_topology::TopologySnapshot {
            table: snap.table.clone().into_core(),
            draining: snap.draining.iter().copied().map(to_core_migration).collect(),
            nodes: snap.nodes.iter().copied().map(to_core_node_slot).collect(),
            next_epoch: snap.next_epoch,
        };
        Self::from_inner(tablet_topology::TopologyStateMachine::from_snapshot(
            &core_snap,
        ))
    }

    /// Captures the exact state of this state machine into a [`RaftSnapshotData`].
    pub fn to_snapshot(
        &self,
        last_included_index: u64,
        last_included_term: u64,
        voters: Vec<NodeId>,
    ) -> RaftSnapshotData {
        let core_snap = self.inner.to_snapshot();
        RaftSnapshotData {
            last_included_index,
            last_included_term,
            voters,
            table: TabletTable::from_core(core_snap.table),
            draining: core_snap
                .draining
                .into_iter()
                .map(from_core_migration)
                .collect(),
            nodes: core_snap.nodes.into_iter().map(from_core_node_slot).collect(),
            next_epoch: core_snap.next_epoch,
        }
    }

    /// Returns the current [`TabletTable`] snapshot.
    #[inline]
    pub fn table(&self) -> &TabletTable {
        &self.table
    }

    /// Returns all currently draining Phase 1 tablet migrations.
    #[inline]
    pub fn draining(&self) -> &BTreeMap<TabletId, TabletMigration> {
        &self.draining
    }

    /// Returns the active Phase 1 migration for `tablet`, if currently draining.
    #[inline]
    pub fn migration(&self, tablet: TabletId) -> Option<TabletMigration> {
        self.inner
            .migration(tablet.into_core())
            .map(from_core_migration)
    }

    /// Returns the registered cluster nodes and their active/quarantined state.
    #[inline]
    pub fn nodes(&self) -> &BTreeMap<NodeId, NodeSlotInfo> {
        &self.nodes
    }

    /// Returns the next fencing [`RouteEpoch`] that will be allocated on mutation.
    #[inline]
    pub const fn next_epoch(&self) -> RouteEpoch {
        self.inner.next_epoch()
    }

    /// Returns the current [`TabletOwner`] for `tablet`, if in range.
    #[inline]
    pub fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.table.owner(tablet)
    }

    /// Validates lease-fenced write ownership for `tablet` (`H2-1`).
    ///
    /// Rejects all requests while `tablet` is in Phase 1 `draining` (`owner_hint: None`)
    /// so neither the outgoing nor incoming node can process concurrent writes mid-handoff.
    pub fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.inner
            .validate_ownership(
                tablet.into_core(),
                expected_epoch,
                local_node,
                local_shard.map(ShardId::as_u16),
            )
            .map(TabletOwner::from_core)
            .map_err(RouteRejection::from_core)
    }

    /// Applies an advisory `NotOwner` hint monotonically when not superseded by an active drain.
    pub fn apply_owner_hint(&mut self, tablet: TabletId, owner: TabletOwner) -> bool {
        let updated = self
            .inner
            .apply_owner_hint(tablet.into_core(), owner.into_core());
        if updated {
            let _ = self.table.apply_owner_update(tablet, owner);
        }
        updated
    }

    /// Deterministically applies a committed [`TopologyCommand`] and returns resulting side-effects.
    pub fn apply(&mut self, command: &TopologyCommand) -> Vec<TopologyEffect> {
        let Some(core_cmd) = to_core_topology_cmd(*command) else {
            return Vec::new();
        };
        let effects = self
            .inner
            .apply(&core_cmd)
            .into_iter()
            .map(from_core_topology_effect)
            .collect();
        self.sync_views();
        effects
    }

    /// Computes a deterministic minimal-move rebalance plan across all currently `active`
    /// `(NodeId, ShardId)` slots, prioritizing tablets owned by inactive/quarantined nodes.
    pub fn plan_rebalance(&self) -> Vec<(TabletId, NodeId, ShardId)> {
        self.inner
            .plan_rebalance()
            .into_iter()
            .map(|(tid, node, shard)| (TabletId::from_core(tid), node, ShardId(shard)))
            .collect()
    }
}

/// Durable Raft state that MUST be persisted (`fdatasync`) before emitting outbound RPCs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftPersistentState {
    /// Latest election term this node has observed (monotonic).
    pub current_term: u64,
    /// Candidate that received this node's vote in `current_term`, if any.
    pub voted_for: Option<NodeId>,
    /// Latest compacted Raft snapshot, if log compaction or `InstallSnapshot` occurred.
    pub snapshot: Option<RaftSnapshotData>,
    /// Replicated topology command log starting at `base_index + 1`.
    pub log: Vec<RaftLogEntry>,
}

/// Side-effect returned by [`RaftTopologyNode`] for the Glommio Shard 0 driver to execute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RaftAction {
    /// Persist [`RaftTopologyNode::persistent_state`] durably BEFORE transmitting subsequent RPCs.
    PersistState,
    /// Send `RaftRequestVote` to voter `to`.
    SendRequestVote {
        /// Target voter node.
        to: NodeId,
        /// Candidate's current term.
        term: u64,
        /// Candidate's node ID.
        candidate_id: NodeId,
        /// Index of candidate's last log entry (`0` if empty).
        last_log_index: u64,
        /// Term of candidate's last log entry (`0` if empty).
        last_log_term: u64,
    },
    /// Send `RaftRequestVoteResp` to candidate `to`.
    SendRequestVoteResp {
        /// Target candidate node.
        to: NodeId,
        /// Responder's current term.
        term: u64,
        /// `true` if vote was granted.
        vote_granted: bool,
    },
    /// Send `RaftAppendEntries` heartbeat or log replication batch to follower `to`.
    SendAppendEntries {
        /// Target follower node.
        to: NodeId,
        /// Leader's current term.
        term: u64,
        /// Leader's node ID.
        leader_id: NodeId,
        /// Log index immediately preceding `entries`.
        prev_log_index: u64,
        /// Log term at `prev_log_index` (`0` if `prev_log_index == 0`).
        prev_log_term: u64,
        /// Bounded slice of entries to replicate.
        entries: Vec<RaftLogEntry>,
        /// Leader's current `commit_index`.
        leader_commit: u64,
    },
    /// Send `RaftAppendEntriesResp` back to leader `to`.
    SendAppendEntriesResp {
        /// Target leader node.
        to: NodeId,
        /// Responder's current term.
        term: u64,
        /// `true` if follower's log matched `(prev_log_index, prev_log_term)`.
        success: bool,
        /// Highest log index known to match on this follower (or backtrack hint on mismatch).
        match_index: u64,
    },
    /// Send a full compacted [`RaftSnapshotData`] to a lagging or newly joined follower `to`.
    SendInstallSnapshot {
        /// Target follower node.
        to: NodeId,
        /// Leader's current term.
        term: u64,
        /// Leader's node ID.
        leader_id: NodeId,
        /// Complete committed state snapshot.
        snapshot: RaftSnapshotData,
    },
    /// Send `RaftInstallSnapshotResp` back to leader `to`.
    SendInstallSnapshotResp {
        /// Target leader node.
        to: NodeId,
        /// Responder's current term.
        term: u64,
        /// `true` if snapshot was installed or already superseded locally.
        success: bool,
        /// Highest log index now matched on this follower.
        match_index: u64,
    },
    /// Signals that a remote snapshot replaced the local state machine so the runtime
    /// can reconcile local tablet activation/drain and quarantine state.
    SnapshotInstalled,
    /// Committed topology state-machine effect applied at `log_index`.
    ApplyEffect {
        /// Committed 1-based Raft log index.
        log_index: u64,
        /// Deterministic effect emitted by [`TopologyStateMachine`].
        effect: TopologyEffect,
    },
    /// Notifies local runtime that leadership changed (useful for waking proposal waiters).
    LeadershipChanged {
        /// New role of the local node.
        role: RaftRole,
        /// Current known leader ID, if any.
        leader_id: Option<NodeId>,
        /// Current election term.
        term: u64,
    },
}

#[derive(Clone, Debug)]
struct TopologySnapshotPayload {
    table: TabletTable,
    draining: Vec<TabletMigration>,
    nodes: Vec<NodeSlotInfo>,
    next_epoch: u64,
}

#[derive(Clone, Debug)]
struct RaftTopologySm(TopologyStateMachine);

impl raft_core::StateMachine<NodeId> for RaftTopologySm {
    type Command = TopologyCommand;
    type Effect = TopologyEffect;
    type Snapshot = TopologySnapshotPayload;

    fn apply(&mut self, command: &TopologyCommand) -> Vec<TopologyEffect> {
        self.0.apply(command)
    }

    fn snapshot(&self) -> TopologySnapshotPayload {
        let snap = self.0.inner.to_snapshot();
        TopologySnapshotPayload {
            table: TabletTable::from_core(snap.table),
            draining: snap.draining.into_iter().map(from_core_migration).collect(),
            nodes: snap.nodes.into_iter().map(from_core_node_slot).collect(),
            next_epoch: snap.next_epoch,
        }
    }

    fn restore(&mut self, snap: &TopologySnapshotPayload) {
        let core_snap = tablet_topology::TopologySnapshot {
            table: snap.table.clone().into_core(),
            draining: snap.draining.iter().copied().map(to_core_migration).collect(),
            nodes: snap.nodes.iter().copied().map(to_core_node_slot).collect(),
            next_epoch: snap.next_epoch,
        };
        self.0.inner = tablet_topology::TopologyStateMachine::from_snapshot(&core_snap);
        self.0.sync_views();
    }

    fn replication_peers(&self) -> Vec<NodeId> {
        self.0.inner.active_node_ids()
    }
}

#[inline]
const fn to_core_instant(ts: Instant) -> raft_core::Instant {
    raft_core::Instant::from_nanos(ts.as_nanos())
}

#[inline]
const fn to_core_payload(cmd: TopologyCommand) -> raft_core::EntryPayload<TopologyCommand, NodeId> {
    match cmd {
        TopologyCommand::Noop => raft_core::EntryPayload::Noop,
        TopologyCommand::AddVoter { node_id } => raft_core::EntryPayload::AddVoter(node_id),
        TopologyCommand::RemoveVoter { node_id } => raft_core::EntryPayload::RemoveVoter(node_id),
        other => raft_core::EntryPayload::Command(other),
    }
}

#[inline]
const fn from_core_payload(
    payload: &raft_core::EntryPayload<TopologyCommand, NodeId>,
) -> TopologyCommand {
    match *payload {
        raft_core::EntryPayload::Noop => TopologyCommand::Noop,
        raft_core::EntryPayload::AddVoter(node_id) => TopologyCommand::AddVoter { node_id },
        raft_core::EntryPayload::RemoveVoter(node_id) => TopologyCommand::RemoveVoter { node_id },
        raft_core::EntryPayload::Command(cmd) => cmd,
    }
}

#[inline]
const fn to_core_entry(entry: RaftLogEntry) -> raft_core::LogEntry<TopologyCommand, NodeId> {
    raft_core::LogEntry {
        term: entry.term,
        index: entry.index,
        payload: to_core_payload(entry.command),
    }
}

#[inline]
const fn from_core_entry(entry: &raft_core::LogEntry<TopologyCommand, NodeId>) -> RaftLogEntry {
    RaftLogEntry {
        term: entry.term,
        index: entry.index,
        command: from_core_payload(&entry.payload),
    }
}

fn to_core_snapshot(snap: RaftSnapshotData) -> raft_core::RaftSnapshot<TopologySnapshotPayload, NodeId> {
    raft_core::RaftSnapshot {
        last_included_index: snap.last_included_index,
        last_included_term: snap.last_included_term,
        voters: snap.voters,
        data: TopologySnapshotPayload {
            table: snap.table,
            draining: snap.draining,
            nodes: snap.nodes,
            next_epoch: snap.next_epoch,
        },
    }
}

fn from_core_snapshot(
    snap: &raft_core::RaftSnapshot<TopologySnapshotPayload, NodeId>,
) -> RaftSnapshotData {
    RaftSnapshotData {
        last_included_index: snap.last_included_index,
        last_included_term: snap.last_included_term,
        voters: snap.voters.clone(),
        table: snap.data.table.clone(),
        draining: snap.data.draining.clone(),
        nodes: snap.data.nodes.clone(),
        next_epoch: snap.data.next_epoch,
    }
}

fn to_core_persistent(
    persisted: RaftPersistentState,
) -> raft_core::PersistentState<TopologyCommand, TopologySnapshotPayload, NodeId> {
    raft_core::PersistentState {
        current_term: persisted.current_term,
        voted_for: persisted.voted_for,
        snapshot: persisted.snapshot.map(to_core_snapshot),
        log: persisted.log.into_iter().map(to_core_entry).collect(),
    }
}

fn from_core_action(
    action: raft_core::RaftAction<TopologyCommand, TopologyEffect, TopologySnapshotPayload, NodeId>,
) -> RaftAction {
    match action {
        raft_core::RaftAction::PersistState => RaftAction::PersistState,
        raft_core::RaftAction::SendRequestVote {
            to,
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => RaftAction::SendRequestVote {
            to,
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        },
        raft_core::RaftAction::SendRequestVoteResp {
            to,
            term,
            vote_granted,
        } => RaftAction::SendRequestVoteResp {
            to,
            term,
            vote_granted,
        },
        raft_core::RaftAction::SendAppendEntries {
            to,
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => RaftAction::SendAppendEntries {
            to,
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries: entries.iter().map(from_core_entry).collect(),
            leader_commit,
        },
        raft_core::RaftAction::SendAppendEntriesResp {
            to,
            term,
            success,
            match_index,
        } => RaftAction::SendAppendEntriesResp {
            to,
            term,
            success,
            match_index,
        },
        raft_core::RaftAction::SendInstallSnapshot {
            to,
            term,
            leader_id,
            snapshot,
        } => RaftAction::SendInstallSnapshot {
            to,
            term,
            leader_id,
            snapshot: from_core_snapshot(&snapshot),
        },
        raft_core::RaftAction::SendInstallSnapshotResp {
            to,
            term,
            success,
            match_index,
        } => RaftAction::SendInstallSnapshotResp {
            to,
            term,
            success,
            match_index,
        },
        raft_core::RaftAction::SnapshotInstalled => RaftAction::SnapshotInstalled,
        raft_core::RaftAction::ApplyEffect { log_index, effect } => {
            RaftAction::ApplyEffect { log_index, effect }
        }
        raft_core::RaftAction::VotersUpdated { log_index, voters } => RaftAction::ApplyEffect {
            log_index,
            effect: TopologyEffect::VotersUpdated { voters },
        },
        raft_core::RaftAction::LeadershipChanged {
            role,
            leader_id,
            term,
        } => RaftAction::LeadershipChanged {
            role,
            leader_id,
            term,
        },
    }
}

#[inline]
fn topology_rng_seed(local_node: NodeId, current_term: u64) -> u64 {
    let raw = u64::from(local_node.as_u32()).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ current_term.wrapping_mul(0xbf58_476d_1ce4_e5b9)
        ^ 0x94d0_49bb_1331_11eb;
    raw.max(1)
}

/// Pure `#![no_std]` symmetric Raft consensus state machine governing virtual-tablet topology,
/// delegating core consensus mechanics to [`raft_core::RaftNode`].
#[derive(Clone)]
pub struct RaftTopologyNode {
    inner: raft_core::RaftNode<RaftTopologySm, NodeId>,
    cached_snapshot: Option<RaftSnapshotData>,
}

impl fmt::Debug for RaftTopologyNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftTopologyNode")
            .field("local_node", &self.local_node())
            .field("role", &self.role())
            .field("term", &self.current_term())
            .field("leader_id", &self.leader_id())
            .field("base_index", &self.snapshot_index())
            .field("commit_index", &self.commit_index())
            .field("log_len", &self.log_len())
            .field("voters", &self.voters())
            .finish()
    }
}

impl RaftTopologyNode {
    /// Constructs a fresh [`RaftTopologyNode`] with an empty log.
    pub fn new(
        local_node: NodeId,
        voters: Vec<NodeId>,
        config: RaftConfig,
        initial_table: TabletTable,
        initial_nodes: &[(NodeId, u16)],
        now: Instant,
    ) -> Self {
        Self::from_persistent(
            local_node,
            voters,
            config,
            initial_table,
            initial_nodes,
            RaftPersistentState {
                current_term: 0,
                voted_for: None,
                snapshot: None,
                log: Vec::new(),
            },
            now,
        )
    }

    /// Constructs a fresh non-voting learner [`RaftTopologyNode`] joining an existing
    /// Raft cluster without knowing the initial bootstrap tablet layout.
    ///
    /// A learner never initiates elections or casts votes until promoted via
    /// [`TopologyCommand::AddVoter`], and requires an authoritative `InstallSnapshot`
    /// from the cluster leader before applying subsequent log entries.
    pub fn new_learner(local_node: NodeId, config: RaftConfig, now: Instant) -> Self {
        Self::from_persistent_learner(
            local_node,
            config,
            RaftPersistentState {
                current_term: 0,
                voted_for: None,
                snapshot: None,
                log: Vec::new(),
            },
            now,
        )
    }

    /// Reconstructs a learner/joining [`RaftTopologyNode`] from durably persisted state.
    ///
    /// If `persisted.snapshot` is already present (node previously completed snapshot catch-up
    /// before crashing), it resumes seamlessly with its recovered voter set and tablet table;
    /// otherwise it remains in `awaiting_snapshot` mode until the leader installs a snapshot.
    pub fn from_persistent_learner(
        local_node: NodeId,
        config: RaftConfig,
        persisted: RaftPersistentState,
        now: Instant,
    ) -> Self {
        let placeholder_table = TabletTable::new(
            RouteEpoch(0),
            alloc::vec![TabletOwner {
                node: local_node,
                shard: ShardId::LOCAL,
                epoch: RouteEpoch(0),
            }],
        );
        let seed = topology_rng_seed(local_node, persisted.current_term);
        let inner = raft_core::RaftNode::from_persistent_learner_with_seed(
            local_node,
            config,
            RaftTopologySm(TopologyStateMachine::new(placeholder_table, &[])),
            to_core_persistent(persisted),
            to_core_instant(now),
            seed,
        );
        let cached_snapshot = inner.snapshot().map(from_core_snapshot);
        Self {
            inner,
            cached_snapshot,
        }
    }

    /// Reconstructs a [`RaftTopologyNode`] from durably persisted [`RaftPersistentState`].
    pub fn from_persistent(
        local_node: NodeId,
        voters: Vec<NodeId>,
        config: RaftConfig,
        initial_table: TabletTable,
        initial_nodes: &[(NodeId, u16)],
        persisted: RaftPersistentState,
        now: Instant,
    ) -> Self {
        let seed = topology_rng_seed(local_node, persisted.current_term);
        let inner = raft_core::RaftNode::from_persistent_with_seed(
            local_node,
            voters,
            config,
            RaftTopologySm(TopologyStateMachine::new(initial_table, initial_nodes)),
            to_core_persistent(persisted),
            to_core_instant(now),
            seed,
        );
        let cached_snapshot = inner.snapshot().map(from_core_snapshot);
        Self {
            inner,
            cached_snapshot,
        }
    }

    fn sync_snapshot_cache(&mut self) {
        let cur_idx = self.inner.snapshot_index();
        let cached_idx = self
            .cached_snapshot
            .as_ref()
            .map_or(0, |s| s.last_included_index);
        if cur_idx != cached_idx || (cur_idx > 0 && self.cached_snapshot.is_none()) {
            self.cached_snapshot = self.inner.snapshot().map(from_core_snapshot);
        }
    }

    /// Returns `true` if this node is currently in the active Raft voting quorum.
    #[inline]
    pub fn is_voter(&self) -> bool {
        self.inner.is_voter()
    }

    /// Returns `true` if this node joined as a fresh learner and has not yet received
    /// its initial authoritative `InstallSnapshot` from the cluster leader.
    #[inline]
    pub const fn is_awaiting_snapshot(&self) -> bool {
        self.inner.is_awaiting_snapshot()
    }

    /// Returns this voter's [`NodeId`].
    #[inline]
    pub const fn local_node(&self) -> NodeId {
        self.inner.local_node()
    }

    /// Returns the sorted voter list.
    #[inline]
    pub fn voters(&self) -> &[NodeId] {
        self.inner.voters()
    }

    /// Returns the Raft configuration.
    #[inline]
    pub const fn config(&self) -> RaftConfig {
        self.inner.config()
    }

    /// Returns the current Raft role.
    #[inline]
    pub const fn role(&self) -> RaftRole {
        self.inner.role()
    }

    /// Returns `true` if this node is currently the elected quorum leader.
    #[inline]
    pub const fn is_leader(&self) -> bool {
        self.inner.is_leader()
    }

    /// Returns the current known leader [`NodeId`], if any.
    #[inline]
    pub const fn leader_id(&self) -> Option<NodeId> {
        self.inner.leader_id()
    }

    /// Returns the current election term.
    #[inline]
    pub const fn current_term(&self) -> u64 {
        self.inner.current_term()
    }

    /// Returns the highest committed 1-based log index.
    #[inline]
    pub const fn commit_index(&self) -> u64 {
        self.inner.commit_index()
    }

    /// Returns the highest applied 1-based log index.
    #[inline]
    pub const fn last_applied(&self) -> u64 {
        self.inner.last_applied()
    }

    /// Returns the index of the last log entry (`base_index` if log is empty).
    #[inline]
    pub fn last_log_index(&self) -> u64 {
        self.inner.last_log_index()
    }

    /// Returns the term of the last log entry (`base_term` if log is empty).
    #[inline]
    pub fn last_log_term(&self) -> u64 {
        self.inner.last_log_term()
    }

    /// Returns the log index covered by the latest compacted snapshot (`0` if none).
    #[inline]
    pub const fn snapshot_index(&self) -> u64 {
        self.inner.snapshot_index()
    }

    /// Returns the number of uncompacted log entries retained in memory.
    #[inline]
    pub fn log_len(&self) -> usize {
        self.inner.log_len()
    }

    /// Returns the highest known replicated log index for `peer` on the current leader (`0` if unknown).
    #[inline]
    pub fn peer_match_index(&self, peer: NodeId) -> u64 {
        self.inner.peer_match_index(peer)
    }

    /// Returns a reference to the leader's per-peer replicated `match_index` map.
    #[inline]
    pub fn match_indices(&self) -> &BTreeMap<NodeId, u64> {
        self.inner.match_indices()
    }

    /// Returns a reference to the latest compacted [`RaftSnapshotData`], if any.
    #[inline]
    pub const fn snapshot(&self) -> Option<&RaftSnapshotData> {
        self.cached_snapshot.as_ref()
    }

    /// Returns a reference to the replicated [`TopologyStateMachine`].
    #[inline]
    pub const fn state_machine(&self) -> &TopologyStateMachine {
        &self.inner.state_machine().0
    }

    /// Returns a mutable reference to the replicated [`TopologyStateMachine`] (for advisory hints).
    #[inline]
    pub fn state_machine_mut(&mut self) -> &mut TopologyStateMachine {
        &mut self.inner.state_machine_mut().0
    }

    /// Clones the durable [`RaftPersistentState`] for atomic disk persistence.
    pub fn persistent_state(&self) -> RaftPersistentState {
        let p = self.inner.persistent_state();
        RaftPersistentState {
            current_term: p.current_term,
            voted_for: p.voted_for,
            snapshot: p.snapshot.as_ref().map(from_core_snapshot),
            log: p.log.iter().map(from_core_entry).collect(),
        }
    }

    /// Compacts all applied log entries up through [`Self::last_applied`] into a
    /// [`RaftSnapshotData`] and drops the compacted prefix from memory.
    ///
    /// Returns `true` if a new snapshot was taken (caller should persist state).
    pub fn compact_log(&mut self) -> bool {
        let compacted = self.inner.compact_log();
        if compacted {
            self.sync_snapshot_cache();
        }
        compacted
    }

    /// Advances election timers and leader heartbeats at monotonic timestamp `now`.
    pub fn tick(&mut self, now: Instant) -> Vec<RaftAction> {
        let actions = self
            .inner
            .tick(to_core_instant(now))
            .into_iter()
            .map(from_core_action)
            .collect();
        self.sync_snapshot_cache();
        actions
    }

    /// Proposes a [`TopologyCommand`] on the Raft leader.
    ///
    /// Enforces Ongaro §4.1 single-server reconfiguration safety: at most one
    /// uncommitted `AddVoter`/`RemoveVoter` entry may exist in the log at a time.
    /// Returns `Ok((log_index, actions))` on the leader, or `Err(leader_hint)` if this
    /// node is not currently the leader (or a prior voter change is still uncommitted).
    pub fn propose(
        &mut self,
        command: TopologyCommand,
        now: Instant,
    ) -> Result<(u64, Vec<RaftAction>), Option<NodeId>> {
        let (idx, actions) = self
            .inner
            .propose_payload(to_core_payload(command), to_core_instant(now))?;
        self.sync_snapshot_cache();
        Ok((idx, actions.into_iter().map(from_core_action).collect()))
    }

    /// Handles an incoming `RaftRequestVote` RPC from `candidate_id`.
    pub fn on_request_vote(
        &mut self,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
        now: Instant,
    ) -> Vec<RaftAction> {
        self.inner
            .on_request_vote(
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect()
    }

    /// Handles an incoming `RaftRequestVoteResp` RPC from `voter_id`.
    pub fn on_request_vote_resp(
        &mut self,
        voter_id: NodeId,
        term: u64,
        vote_granted: bool,
        now: Instant,
    ) -> Vec<RaftAction> {
        let actions = self
            .inner
            .on_request_vote_resp(voter_id, term, vote_granted, to_core_instant(now))
            .into_iter()
            .map(from_core_action)
            .collect();
        self.sync_snapshot_cache();
        actions
    }

    /// Handles an incoming `RaftAppendEntries` heartbeat or log replication RPC from `leader_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn on_append_entries(
        &mut self,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: &[RaftLogEntry],
        leader_commit: u64,
        now: Instant,
    ) -> Vec<RaftAction> {
        let core_entries: Vec<raft_core::LogEntry<TopologyCommand, NodeId>> =
            entries.iter().copied().map(to_core_entry).collect();
        let actions = self
            .inner
            .on_append_entries(
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                &core_entries,
                leader_commit,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect();
        self.sync_snapshot_cache();
        actions
    }

    /// Handles an incoming `RaftInstallSnapshot` RPC from `leader_id`.
    pub fn on_install_snapshot(
        &mut self,
        term: u64,
        leader_id: NodeId,
        snapshot: RaftSnapshotData,
        now: Instant,
    ) -> Vec<RaftAction> {
        let actions = self
            .inner
            .on_install_snapshot(
                term,
                leader_id,
                to_core_snapshot(snapshot),
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect();
        self.cached_snapshot = self.inner.snapshot().map(from_core_snapshot);
        actions
    }

    /// Handles an incoming `RaftInstallSnapshotResp` RPC from `follower_id`.
    pub fn on_install_snapshot_resp(
        &mut self,
        follower_id: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
        now: Instant,
    ) -> Vec<RaftAction> {
        let actions = self
            .inner
            .on_install_snapshot_resp(
                follower_id,
                term,
                success,
                match_index,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect();
        self.sync_snapshot_cache();
        actions
    }

    /// Handles an incoming `RaftAppendEntriesResp` RPC from `follower_id`.
    pub fn on_append_entries_resp(
        &mut self,
        follower_id: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
        now: Instant,
    ) -> Vec<RaftAction> {
        let actions = self
            .inner
            .on_append_entries_resp(
                follower_id,
                term,
                success,
                match_index,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect();
        self.sync_snapshot_cache();
        actions
    }
}

/// Encodes a [`TopologyCommand`] into compact little-endian wire bytes.
pub(crate) fn write_topology_command(cmd: &TopologyCommand, out: &mut Vec<u8>) {
    match *cmd {
        TopologyCommand::Noop => out.push(0),
        TopologyCommand::RegisterNode {
            node_id,
            num_shards,
        } => {
            out.push(1);
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
            out.extend_from_slice(&num_shards.to_le_bytes());
        }
        TopologyCommand::QuarantineNode {
            node_id,
            node_epoch,
        } => {
            out.push(2);
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
            out.extend_from_slice(&node_epoch.as_u64().to_le_bytes());
        }
        TopologyCommand::BeginMigration {
            tablet,
            to_node,
            to_shard,
        } => {
            out.push(3);
            out.extend_from_slice(&tablet.as_u32().to_le_bytes());
            out.extend_from_slice(&to_node.as_u32().to_le_bytes());
            out.extend_from_slice(&to_shard.as_u16().to_le_bytes());
        }
        TopologyCommand::CommitMigration {
            tablet,
            drain_epoch,
        } => {
            out.push(4);
            out.extend_from_slice(&tablet.as_u32().to_le_bytes());
            out.extend_from_slice(&drain_epoch.as_u64().to_le_bytes());
        }
        TopologyCommand::AbortMigration {
            tablet,
            drain_epoch,
        } => {
            out.push(5);
            out.extend_from_slice(&tablet.as_u32().to_le_bytes());
            out.extend_from_slice(&drain_epoch.as_u64().to_le_bytes());
        }
        TopologyCommand::AddVoter { node_id } => {
            out.push(6);
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
        }
        TopologyCommand::RemoveVoter { node_id } => {
            out.push(7);
            out.extend_from_slice(&node_id.as_u32().to_le_bytes());
        }
    }
}

/// Decodes a [`TopologyCommand`] from `bytes` starting at `*pos`, advancing `*pos`.
pub(crate) fn read_topology_command(
    bytes: &[u8],
    pos: &mut usize,
) -> Result<TopologyCommand, WireError> {
    let tag = read_u8_at(bytes, pos)?;
    match tag {
        0 => Ok(TopologyCommand::Noop),
        1 => {
            let node_id = NodeId(read_u32_at(bytes, pos)?);
            let num_shards = read_u16_at(bytes, pos)?;
            Ok(TopologyCommand::RegisterNode {
                node_id,
                num_shards,
            })
        }
        2 => {
            let node_id = NodeId(read_u32_at(bytes, pos)?);
            let node_epoch = NodeEpoch(read_u64_at(bytes, pos)?);
            Ok(TopologyCommand::QuarantineNode {
                node_id,
                node_epoch,
            })
        }
        3 => {
            let tablet = TabletId(read_u32_at(bytes, pos)?);
            let to_node = NodeId(read_u32_at(bytes, pos)?);
            let to_shard = ShardId(read_u16_at(bytes, pos)?);
            Ok(TopologyCommand::BeginMigration {
                tablet,
                to_node,
                to_shard,
            })
        }
        4 => {
            let tablet = TabletId(read_u32_at(bytes, pos)?);
            let drain_epoch = RouteEpoch(read_u64_at(bytes, pos)?);
            Ok(TopologyCommand::CommitMigration {
                tablet,
                drain_epoch,
            })
        }
        5 => {
            let tablet = TabletId(read_u32_at(bytes, pos)?);
            let drain_epoch = RouteEpoch(read_u64_at(bytes, pos)?);
            Ok(TopologyCommand::AbortMigration {
                tablet,
                drain_epoch,
            })
        }
        6 => Ok(TopologyCommand::AddVoter {
            node_id: NodeId(read_u32_at(bytes, pos)?),
        }),
        7 => Ok(TopologyCommand::RemoveVoter {
            node_id: NodeId(read_u32_at(bytes, pos)?),
        }),
        other => Err(WireError::InvalidEnumTag {
            field: "topology_command",
            value: other,
        }),
    }
}

/// Encodes [`RaftSnapshotData`] into compact little-endian bytes with strict bounds checks.
pub(crate) fn write_raft_snapshot(
    snap: &RaftSnapshotData,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    if snap.last_included_index == 0 {
        return Err(WireError::InvalidEnumTag {
            field: "raft_snapshot_index",
            value: 0,
        });
    }
    if snap.voters.is_empty() {
        return Err(WireError::InvalidEnumTag {
            field: "raft_snapshot_voters",
            value: 0,
        });
    }
    if snap.voters.len() > MAX_RAFT_SNAPSHOT_VOTERS {
        return Err(WireError::FrameTooLarge {
            len: snap.voters.len(),
            max: MAX_RAFT_SNAPSHOT_VOTERS,
        });
    }
    if snap.table.num_tablets() > MAX_RAFT_SNAPSHOT_TABLETS {
        return Err(WireError::FrameTooLarge {
            len: snap.table.num_tablets(),
            max: MAX_RAFT_SNAPSHOT_TABLETS,
        });
    }
    if snap.draining.len() > MAX_RAFT_SNAPSHOT_TABLETS {
        return Err(WireError::FrameTooLarge {
            len: snap.draining.len(),
            max: MAX_RAFT_SNAPSHOT_TABLETS,
        });
    }
    if snap.nodes.len() > MAX_RAFT_SNAPSHOT_NODES {
        return Err(WireError::FrameTooLarge {
            len: snap.nodes.len(),
            max: MAX_RAFT_SNAPSHOT_NODES,
        });
    }

    out.extend_from_slice(&snap.last_included_index.to_le_bytes());
    out.extend_from_slice(&snap.last_included_term.to_le_bytes());
    out.extend_from_slice(&snap.next_epoch.to_le_bytes());
    out.extend_from_slice(&snap.table.topology_epoch().as_u64().to_le_bytes());

    out.extend_from_slice(&(snap.voters.len() as u16).to_le_bytes());
    for &v in &snap.voters {
        out.extend_from_slice(&v.as_u32().to_le_bytes());
    }

    let owners = snap.table.owners();
    out.extend_from_slice(&(owners.len() as u32).to_le_bytes());
    for owner in owners {
        out.extend_from_slice(&owner.node.as_u32().to_le_bytes());
        out.extend_from_slice(&owner.shard.as_u16().to_le_bytes());
        out.extend_from_slice(&owner.epoch.as_u64().to_le_bytes());
    }

    out.extend_from_slice(&(snap.draining.len() as u32).to_le_bytes());
    for m in &snap.draining {
        out.extend_from_slice(&m.tablet.as_u32().to_le_bytes());
        out.extend_from_slice(&m.from_node.as_u32().to_le_bytes());
        out.extend_from_slice(&m.from_shard.as_u16().to_le_bytes());
        out.extend_from_slice(&m.to_node.as_u32().to_le_bytes());
        out.extend_from_slice(&m.to_shard.as_u16().to_le_bytes());
        out.extend_from_slice(&m.drain_epoch.as_u64().to_le_bytes());
        out.extend_from_slice(&m.target_epoch.as_u64().to_le_bytes());
    }

    out.extend_from_slice(&(snap.nodes.len() as u32).to_le_bytes());
    for n in &snap.nodes {
        out.extend_from_slice(&n.node_id.as_u32().to_le_bytes());
        out.extend_from_slice(&n.num_shards.to_le_bytes());
        out.push(u8::from(n.active));
        match n.quarantined_epoch {
            Some(ep) => {
                out.push(1);
                out.extend_from_slice(&ep.as_u64().to_le_bytes());
            }
            None => {
                out.push(0);
                out.extend_from_slice(&0u64.to_le_bytes());
            }
        }
    }
    Ok(())
}

/// Decodes [`RaftSnapshotData`] from `bytes` starting at `*pos`, enforcing strict bounds
/// before any heap allocation.
pub(crate) fn read_raft_snapshot(
    bytes: &[u8],
    pos: &mut usize,
) -> Result<RaftSnapshotData, WireError> {
    let last_included_index = read_u64_at(bytes, pos)?;
    if last_included_index == 0 {
        return Err(WireError::InvalidEnumTag {
            field: "raft_snapshot_index",
            value: 0,
        });
    }
    let last_included_term = read_u64_at(bytes, pos)?;
    let next_epoch = read_u64_at(bytes, pos)?;
    let topology_epoch = RouteEpoch(read_u64_at(bytes, pos)?);

    let voter_count = read_u16_at(bytes, pos)? as usize;
    if voter_count == 0 {
        return Err(WireError::InvalidEnumTag {
            field: "raft_snapshot_voters",
            value: 0,
        });
    }
    if voter_count > MAX_RAFT_SNAPSHOT_VOTERS {
        return Err(WireError::FrameTooLarge {
            len: voter_count,
            max: MAX_RAFT_SNAPSHOT_VOTERS,
        });
    }
    if voter_count.saturating_mul(4) > bytes.len().saturating_sub(*pos) {
        return Err(WireError::TruncatedBody);
    }
    let mut voters = Vec::with_capacity(voter_count);
    for _ in 0..voter_count {
        voters.push(NodeId(read_u32_at(bytes, pos)?));
    }

    let tablet_count = read_u32_at(bytes, pos)? as usize;
    if tablet_count == 0 {
        return Err(WireError::InvalidEnumTag {
            field: "raft_snapshot_tablets",
            value: 0,
        });
    }
    if tablet_count > MAX_RAFT_SNAPSHOT_TABLETS {
        return Err(WireError::FrameTooLarge {
            len: tablet_count,
            max: MAX_RAFT_SNAPSHOT_TABLETS,
        });
    }
    if tablet_count.saturating_mul(14) > bytes.len().saturating_sub(*pos) {
        return Err(WireError::TruncatedBody);
    }
    let mut owners = Vec::with_capacity(tablet_count);
    for _ in 0..tablet_count {
        let node = NodeId(read_u32_at(bytes, pos)?);
        let shard = ShardId(read_u16_at(bytes, pos)?);
        let epoch = RouteEpoch(read_u64_at(bytes, pos)?);
        owners.push(TabletOwner { node, shard, epoch });
    }
    let table = TabletTable::new(topology_epoch, owners);

    let drain_count = read_u32_at(bytes, pos)? as usize;
    if drain_count > MAX_RAFT_SNAPSHOT_TABLETS {
        return Err(WireError::FrameTooLarge {
            len: drain_count,
            max: MAX_RAFT_SNAPSHOT_TABLETS,
        });
    }
    if drain_count.saturating_mul(32) > bytes.len().saturating_sub(*pos) {
        return Err(WireError::TruncatedBody);
    }
    let mut draining = Vec::with_capacity(drain_count);
    for _ in 0..drain_count {
        let tablet = TabletId(read_u32_at(bytes, pos)?);
        let from_node = NodeId(read_u32_at(bytes, pos)?);
        let from_shard = ShardId(read_u16_at(bytes, pos)?);
        let to_node = NodeId(read_u32_at(bytes, pos)?);
        let to_shard = ShardId(read_u16_at(bytes, pos)?);
        let drain_epoch = RouteEpoch(read_u64_at(bytes, pos)?);
        let target_epoch = RouteEpoch(read_u64_at(bytes, pos)?);
        draining.push(TabletMigration {
            tablet,
            from_node,
            from_shard,
            to_node,
            to_shard,
            drain_epoch,
            target_epoch,
        });
    }

    let node_count = read_u32_at(bytes, pos)? as usize;
    if node_count > MAX_RAFT_SNAPSHOT_NODES {
        return Err(WireError::FrameTooLarge {
            len: node_count,
            max: MAX_RAFT_SNAPSHOT_NODES,
        });
    }
    if node_count.saturating_mul(16) > bytes.len().saturating_sub(*pos) {
        return Err(WireError::TruncatedBody);
    }
    let mut nodes = Vec::with_capacity(node_count);
    for _ in 0..node_count {
        let node_id = NodeId(read_u32_at(bytes, pos)?);
        let num_shards = read_u16_at(bytes, pos)?;
        let active = match read_u8_at(bytes, pos)? {
            0 => false,
            1 => true,
            other => {
                return Err(WireError::InvalidEnumTag {
                    field: "raft_snapshot_node_active",
                    value: other,
                });
            }
        };
        let has_q = read_u8_at(bytes, pos)?;
        let raw_q = read_u64_at(bytes, pos)?;
        let quarantined_epoch = match has_q {
            0 => None,
            1 => Some(NodeEpoch(raw_q)),
            other => {
                return Err(WireError::InvalidEnumTag {
                    field: "raft_snapshot_node_quarantined",
                    value: other,
                });
            }
        };
        nodes.push(NodeSlotInfo {
            node_id,
            num_shards,
            active,
            quarantined_epoch,
        });
    }

    Ok(RaftSnapshotData {
        last_included_index,
        last_included_term,
        voters,
        table,
        draining,
        nodes,
        next_epoch,
    })
}

/// Encodes [`RaftPersistentState`] with magic header, version, optional compacted snapshot,
/// log tail, and trailing Castagnoli CRC32C.
///
/// Atomic on error: truncates `out` back to its starting length if encoding fails.
pub fn encode_raft_state(
    state: &RaftPersistentState,
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    if state.log.len() > MAX_RAFT_LOG_ENTRIES {
        return Err(WireError::FrameTooLarge {
            len: state.log.len(),
            max: MAX_RAFT_LOG_ENTRIES,
        });
    }
    let start = out.len();
    out.extend_from_slice(&RAFT_STATE_MAGIC);
    out.extend_from_slice(&RAFT_STATE_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&state.current_term.to_le_bytes());
    match state.voted_for {
        Some(node) => {
            out.push(1);
            out.extend_from_slice(&node.as_u32().to_le_bytes());
        }
        None => {
            out.push(0);
            out.extend_from_slice(&0u32.to_le_bytes());
        }
    }
    match &state.snapshot {
        Some(snap) => {
            out.push(1);
            if let Err(err) = write_raft_snapshot(snap, out) {
                out.truncate(start);
                return Err(err);
            }
        }
        None => {
            out.push(0);
        }
    }
    out.extend_from_slice(&(state.log.len() as u32).to_le_bytes());
    for entry in &state.log {
        out.extend_from_slice(&entry.term.to_le_bytes());
        out.extend_from_slice(&entry.index.to_le_bytes());
        write_topology_command(&entry.command, out);
    }
    let crc = crc32c(&out[start..]);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// Validates the 12-byte magic/version/reserved header prefix of a persisted Raft state body.
pub(crate) fn validate_raft_state_header(body: &[u8]) -> Result<u16, WireError> {
    let mut pos = 0usize;
    let magic = read_exact_at(body, &mut pos, 8)?;
    let mut magic_arr = [0u8; 8];
    magic_arr.copy_from_slice(magic);
    if magic_arr != RAFT_STATE_MAGIC {
        return Err(WireError::BadMagic(magic_arr));
    }
    let version = read_u16_at(body, &mut pos)?;
    if version != RAFT_STATE_VERSION && version != RAFT_STATE_VERSION_V1 {
        return Err(WireError::UnsupportedVersion(version));
    }
    let reserved = read_u16_at(body, &mut pos)?;
    if reserved != 0 {
        return Err(WireError::InvalidReservedBytes(reserved));
    }
    Ok(version)
}

/// Decodes and CRC32C-verifies a persisted [`RaftPersistentState`] payload (v1 or v2).
pub fn decode_raft_state(bytes: &[u8]) -> Result<RaftPersistentState, WireError> {
    if bytes.len() < 8 + 2 + 2 + 8 + 5 + 4 + 4 {
        return Err(WireError::TruncatedBody);
    }
    let body_end = bytes.len() - 4;
    let expected_crc = u32::from_le_bytes([
        bytes[body_end],
        bytes[body_end + 1],
        bytes[body_end + 2],
        bytes[body_end + 3],
    ]);
    let actual_crc = crc32c(&bytes[..body_end]);
    if expected_crc != actual_crc {
        return Err(WireError::CrcMismatch {
            expected: expected_crc,
            actual: actual_crc,
        });
    }

    let body = &bytes[..body_end];
    let version = validate_raft_state_header(body)?;
    let mut pos = 12usize;
    let current_term = read_u64_at(body, &mut pos)?;
    let has_vote = read_u8_at(body, &mut pos)?;
    let raw_vote = read_u32_at(body, &mut pos)?;
    let voted_for = match has_vote {
        0 => None,
        1 => Some(NodeId(raw_vote)),
        other => {
            return Err(WireError::InvalidEnumTag {
                field: "raft_voted_for",
                value: other,
            });
        }
    };
    let snapshot = if version == RAFT_STATE_VERSION {
        match read_u8_at(body, &mut pos)? {
            0 => None,
            1 => Some(read_raft_snapshot(body, &mut pos)?),
            other => {
                return Err(WireError::InvalidEnumTag {
                    field: "raft_has_snapshot",
                    value: other,
                });
            }
        }
    } else {
        None
    };
    let base_index = snapshot.as_ref().map_or(0, |s| s.last_included_index);
    let count = read_u32_at(body, &mut pos)? as usize;
    if count > MAX_RAFT_LOG_ENTRIES {
        return Err(WireError::FrameTooLarge {
            len: count,
            max: MAX_RAFT_LOG_ENTRIES,
        });
    }
    if count.saturating_mul(17) > body.len().saturating_sub(pos) {
        return Err(WireError::TruncatedBody);
    }
    let mut log = Vec::with_capacity(count);
    for offset in 1..=(count as u64) {
        let expected_idx = base_index.saturating_add(offset);
        let term = read_u64_at(body, &mut pos)?;
        let index = read_u64_at(body, &mut pos)?;
        if index != expected_idx {
            return Err(WireError::InvalidEnumTag {
                field: "raft_log_index",
                value: (index & 0xFF) as u8,
            });
        }
        let command = read_topology_command(body, &mut pos)?;
        log.push(RaftLogEntry {
            term,
            index,
            command,
        });
    }
    if pos != body.len() {
        return Err(WireError::TrailingBytes(body.len() - pos));
    }
    Ok(RaftPersistentState {
        current_term,
        voted_for,
        snapshot,
        log,
    })
}

/// Optional AP gossip-ring topology state machine for **stateless or idempotent**
/// entity workloads that prioritize availability over single-writer CP consistency.
///
/// Delegates deterministic ring computation to [`tablet_topology::GossipRingTopology`].
/// Do **not** use for CP single-writer `PersistentActor` regions; use [`RaftTopologyNode`]
/// for those instead.
#[derive(Clone, Debug)]
pub struct GossipRingTopology {
    inner: tablet_topology::GossipRingTopology<NodeId>,
    table: TabletTable,
}

impl GossipRingTopology {
    /// Creates an AP [`GossipRingTopology`] initialized with `local_node` (`local_shards`)
    /// and any initial known peers.
    pub fn new(
        local_node: NodeId,
        local_shards: u16,
        num_tablets: usize,
        initial_peers: &[(NodeId, u16)],
    ) -> Self {
        let inner = tablet_topology::GossipRingTopology::new(
            local_node,
            local_shards,
            num_tablets,
            initial_peers,
        );
        let table = TabletTable::from_core(inner.table().clone());
        Self { inner, table }
    }

    /// Returns the current [`TabletTable`] snapshot.
    #[inline]
    pub fn table(&self) -> &TabletTable {
        &self.table
    }

    /// Returns the set of currently active `(NodeId, num_shards)` ring members.
    #[inline]
    pub fn active_nodes(&self) -> &BTreeMap<NodeId, u16> {
        self.inner.active_nodes()
    }

    /// Applies an advisory `NotOwner` hint monotonically.
    pub fn on_not_owner_hint(&mut self, tablet: TabletId, owner: TabletOwner) -> bool {
        let updated = self
            .inner
            .on_not_owner_hint(tablet.into_core(), owner.into_core());
        if updated {
            let _ = self.table.apply_owner_update(tablet, owner);
        }
        updated
    }

    /// Reacts to a SWIM [`ClusterEvent`], recomputing the deterministic ring when
    /// the reachable member set changes. Returns `true` if the [`TabletTable`] changed.
    pub fn on_cluster_event(&mut self, event: &ClusterEvent) -> bool {
        let changed = match *event {
            ClusterEvent::MemberJoined(rec) | ClusterEvent::MemberUpdated(rec) => {
                let active =
                    rec.status == MemberStatus::Alive || rec.status == MemberStatus::Suspect;
                self.inner
                    .on_member_updated(rec.node_id, rec.num_shards, active)
            }
            ClusterEvent::MemberReachable { node_id, .. } => {
                self.inner.on_member_reachable(node_id)
            }
            ClusterEvent::MemberUnreachable { node_id, .. }
            | ClusterEvent::MemberQuarantined { node_id, .. } => {
                self.inner.on_member_unreachable(node_id)
            }
        };
        if changed {
            self.table = TabletTable::from_core(self.inner.table().clone());
        }
        changed
    }
}

fn read_exact_at<'a>(bytes: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], WireError> {
    let end = pos.checked_add(len).ok_or(WireError::TruncatedBody)?;
    if end > bytes.len() {
        return Err(WireError::TruncatedBody);
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

fn read_u8_at(bytes: &[u8], pos: &mut usize) -> Result<u8, WireError> {
    Ok(read_exact_at(bytes, pos, 1)?[0])
}

fn read_u16_at(bytes: &[u8], pos: &mut usize) -> Result<u16, WireError> {
    let s = read_exact_at(bytes, pos, 2)?;
    Ok(u16::from_le_bytes([s[0], s[1]]))
}

fn read_u32_at(bytes: &[u8], pos: &mut usize) -> Result<u32, WireError> {
    let s = read_exact_at(bytes, pos, 4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64_at(bytes: &[u8], pos: &mut usize) -> Result<u64, WireError> {
    let s = read_exact_at(bytes, pos, 8)?;
    Ok(u64::from_le_bytes([
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
}
