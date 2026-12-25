//! `#![no_std]` Shard 0 symmetric Raft topology driver, pluggable atomic Raft state
//! persistence ([`RaftStateStorage`]), log compaction (`InstallSnapshot`), dynamic
//! voter reconfiguration, autonomous quorum Split-Brain Resolver ([`SbrPolicy`]),
//! live two-phase tablet drain/activation, and optional AP [`GossipRingTopologyProvider`].

use alloc::{
    collections::{BTreeMap, BTreeSet},
    format,
    rc::Rc,
    string::String,
    vec,
    vec::Vec,
};
use core::{
    cell::{Cell, RefCell},
    fmt,
    future::Future,
    task::Poll,
    time::Duration,
};
#[cfg(feature = "std")]
use std::path::PathBuf;

use crate::{
    cluster::{
        config::{ClusterError, ClusterIoError},
        driver::{ClusterDriver, RaftStateStorage},
        framing::race_shutdown,
        gossip::execute_swim_actions,
        transport::{ActiveSession, NodeTransportContext, push_control_frame},
    },
    id::{ActorId, LocalId, NodeId, ShardId},
    mailbox::{
        MailboxConfig, MailboxItem, MailboxReceiver, SharedMailboxRx, SharedMailboxTx,
        shared_mailbox,
    },
    observer::RaftObserverSnapshot,
    remote::{
        ClusterEvent, CorrelationId, GossipRingTopology, MemberRecord, MemberStatus, NodeEpoch,
        RaftAction, RaftConfig, RaftLogEntry, RaftRole, RaftSnapshotData, RaftTopologyNode,
        RouteEpoch, RouteRejection, TabletId, TabletMigration, TabletOwner, TabletTable,
        TopologyCommand, TopologyEffect, TopologyProvider, TopologyStateMachine, WireFrame,
    },
    reply::{ReplyFuture, ReplyTo},
    runtime::{GatedActorRuntime, Instant},
    sync_loom::{Arc, AtomicU64, Mutex, Ordering, RwLock},
};

pub use cluster_core::SbrPolicy;

const MAX_PENDING_PROPOSALS: usize = 4096;

/// Configuration for starting a symmetric Raft topology control plane on a cluster node.
#[derive(Clone, Debug)]
pub struct RaftClusterConfig {
    /// Voting cluster members participating in Raft quorum elections and log replication.
    pub voters: Vec<NodeId>,
    /// Initial deterministic [`TabletTable`] snapshot agreed upon at cluster bootstrap.
    pub initial_table: TabletTable,
    /// Initial `(NodeId, num_shards)` capacity slots registered in [`TopologyStateMachine`].
    pub initial_nodes: Vec<(NodeId, u16)>,
    /// Raft election, heartbeat, replication, and snapshot compaction tuning parameters.
    pub raft: RaftConfig,
    /// Optional pluggable durable [`RaftStateStorage`] backend (`#![no_std]` compatible).
    pub storage: Option<Arc<dyn RaftStateStorage>>,
    /// Optional filesystem directory for atomic Raft state persistence (`raft_state.bin`)
    /// resolved automatically by `std` host adapters when [`Self::storage`] is `None`.
    #[cfg(feature = "std")]
    pub state_dir: Option<PathBuf>,
    /// Autonomous quorum Split-Brain Resolver and auto-rebalancing policy.
    pub sbr_policy: SbrPolicy,
    /// When `true`, starts this node as a non-voting Raft learner that joins an existing
    /// cluster via `InstallSnapshot` rather than bootstrapping a new cluster.
    pub join_existing: bool,
}

impl RaftClusterConfig {
    /// Creates a [`RaftClusterConfig`] with balanced round-robin initial tablets across `nodes`.
    pub fn new(num_tablets: usize, nodes: &[(NodeId, u16)]) -> Self {
        let voters: Vec<NodeId> = nodes.iter().map(|&(n, _)| n).collect();
        let initial_table = TabletTable::round_robin(num_tablets, nodes, RouteEpoch(1));
        Self {
            voters,
            initial_table,
            initial_nodes: nodes.to_vec(),
            raft: RaftConfig::default(),
            storage: None,
            #[cfg(feature = "std")]
            state_dir: None,
            sbr_policy: SbrPolicy::Disabled,
            join_existing: false,
        }
    }

    /// Creates a [`RaftClusterConfig`] for a node joining an existing Raft cluster as a
    /// non-voting learner.
    pub fn join_existing() -> Self {
        let placeholder = TabletTable::new(
            RouteEpoch(0),
            vec![TabletOwner {
                node: NodeId(0),
                shard: ShardId::LOCAL,
                epoch: RouteEpoch(0),
            }],
        );
        Self {
            voters: Vec::new(),
            initial_table: placeholder,
            initial_nodes: Vec::new(),
            raft: RaftConfig::default(),
            storage: None,
            #[cfg(feature = "std")]
            state_dir: None,
            sbr_policy: SbrPolicy::Disabled,
            join_existing: true,
        }
    }

    /// Overrides the [`RaftConfig`] timing, batching, and compaction parameters.
    #[must_use]
    pub const fn with_raft_config(mut self, raft: RaftConfig) -> Self {
        self.raft = raft;
        self
    }

    /// Attaches a pluggable durable [`RaftStateStorage`] backend.
    #[must_use]
    pub fn with_storage(mut self, storage: Arc<dyn RaftStateStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Enables crash-safe atomic persistence of Raft state inside `dir` on `std` adapters.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    /// Configures the autonomous Split-Brain Resolver and auto-rebalancing policy.
    #[must_use]
    pub const fn with_sbr_policy(mut self, policy: SbrPolicy) -> Self {
        self.sbr_policy = policy;
        self
    }
}

/// Configuration for cloud-native dynamic first-boot cluster formation via
/// [`crate::cluster::ClusterNodeCore::bootstrap_raft_topology`].
#[derive(Clone, Debug)]
pub struct BootstrapConfig {
    /// Minimum number of stably discovered `Alive` nodes (including self) required before
    /// forming a brand-new Raft cluster.
    pub min_contact_nodes: usize,
    /// Number of virtual tablets to allocate when forming a brand-new cluster.
    pub num_tablets: usize,
    /// Continuous duration the `Alive` membership set must remain unchanged before the
    /// deterministic lowest-[`NodeId`] coordinator initiates first-boot formation.
    pub stable_margin: Duration,
    /// Maximum time `bootstrap_raft_topology` waits to join or form a cluster.
    pub bootstrap_timeout: Duration,
    /// Interval between peer leader-discovery probes while bootstrapping.
    pub probe_interval: Duration,
    /// When `true` (default), a node joining an already-running cluster automatically proposes
    /// `TopologyCommand::RegisterNode` to the leader and awaits `InstallSnapshot` catch-up.
    pub auto_register_on_join: bool,
    /// Raft election, heartbeat, replication, and snapshot compaction tuning parameters.
    pub raft: RaftConfig,
    /// Optional pluggable durable [`RaftStateStorage`] backend.
    pub storage: Option<Arc<dyn RaftStateStorage>>,
    /// Optional filesystem directory for atomic Raft state persistence (`raft_state.bin`).
    #[cfg(feature = "std")]
    pub state_dir: Option<PathBuf>,
    /// Autonomous quorum Split-Brain Resolver and auto-rebalancing policy.
    pub sbr_policy: SbrPolicy,
}

impl BootstrapConfig {
    /// Creates a [`BootstrapConfig`] requiring `min_contact_nodes` stably discovered nodes
    /// and `num_tablets` virtual tablets on initial cluster formation.
    pub fn new(min_contact_nodes: usize, num_tablets: usize) -> Self {
        Self {
            min_contact_nodes: min_contact_nodes.max(1),
            num_tablets: num_tablets.max(1),
            stable_margin: Duration::from_millis(500),
            bootstrap_timeout: Duration::from_secs(30),
            probe_interval: Duration::from_millis(100),
            auto_register_on_join: true,
            raft: RaftConfig::default(),
            storage: None,
            #[cfg(feature = "std")]
            state_dir: None,
            sbr_policy: SbrPolicy::Disabled,
        }
    }

    /// Sets the continuous membership stability margin before first-boot formation.
    #[must_use]
    pub const fn with_stable_margin(mut self, margin: Duration) -> Self {
        self.stable_margin = margin;
        self
    }

    /// Sets the overall timeout for cluster bootstrap or existing-cluster join.
    #[must_use]
    pub const fn with_bootstrap_timeout(mut self, timeout: Duration) -> Self {
        self.bootstrap_timeout = timeout;
        self
    }

    /// Sets the interval between leader-discovery probe cycles during bootstrap.
    #[must_use]
    pub const fn with_probe_interval(mut self, interval: Duration) -> Self {
        self.probe_interval = interval;
        self
    }

    /// Configures whether late-joining nodes automatically propose `RegisterNode`.
    #[must_use]
    pub const fn with_auto_register_on_join(mut self, enabled: bool) -> Self {
        self.auto_register_on_join = enabled;
        self
    }

    /// Overrides the [`RaftConfig`] timing, batching, and compaction parameters.
    #[must_use]
    pub const fn with_raft_config(mut self, raft: RaftConfig) -> Self {
        self.raft = raft;
        self
    }

    /// Attaches a pluggable durable [`RaftStateStorage`] backend.
    #[must_use]
    pub fn with_storage(mut self, storage: Arc<dyn RaftStateStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Enables crash-safe atomic persistence of Raft state inside `dir` on `std` adapters.
    #[cfg(feature = "std")]
    #[must_use]
    pub fn with_state_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(dir.into());
        self
    }

    /// Configures the autonomous Split-Brain Resolver and auto-rebalancing policy.
    #[must_use]
    pub const fn with_sbr_policy(mut self, policy: SbrPolicy) -> Self {
        self.sbr_policy = policy;
        self
    }
}

/// Result returned when proposing a [`TopologyCommand`] through the Shard 0 Raft driver.
#[derive(Debug)]
pub(crate) enum ProposeOutcome {
    Committed(u64),
    NotLeader(Option<NodeId>),
    Closed,
}

/// Commands dispatched to the single-owner Shard 0 symmetric Raft driver.
pub(crate) enum RaftDriverCmd {
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        voter_id: NodeId,
        term: u64,
        vote_granted: bool,
    },
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftLogEntry>,
        leader_commit: u64,
    },
    AppendEntriesResp {
        follower_id: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        snapshot: RaftSnapshotData,
    },
    InstallSnapshotResp {
        follower_id: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
    Propose {
        command: TopologyCommand,
        reply: ReplyTo<ProposeOutcome>,
    },
    CompactSnapshot {
        reply: ReplyTo<bool>,
    },
}

/// Correlation registry for follower-to-leader forwarded [`WireFrame::RaftPropose`] calls.
pub(crate) struct RaftProposalRegistry {
    next_id: AtomicU64,
    pending: Mutex<BTreeMap<CorrelationId, ReplyTo<ProposeOutcome>>>,
}

impl fmt::Debug for RaftProposalRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftProposalRegistry").finish()
    }
}

impl RaftProposalRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            pending: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn register(
        &self,
    ) -> Result<(CorrelationId, ReplyFuture<ProposeOutcome>), ClusterError> {
        let mut guard = self.pending.lock();
        if guard.len() >= MAX_PENDING_PROPOSALS {
            return Err(ClusterError::InvalidConfig(String::from(
                "max pending Raft proposals exceeded",
            )));
        }
        let id = CorrelationId(self.next_id.fetch_add(1, Ordering::Relaxed).max(1));
        let (tx, rx) = ReplyTo::channel();
        guard.insert(id, tx);
        Ok((id, rx))
    }

    pub(crate) fn complete(
        &self,
        corr_id: CorrelationId,
        accepted: bool,
        leader_hint: Option<NodeId>,
        committed_index: u64,
    ) {
        let waiter = {
            let mut guard = self.pending.lock();
            guard.remove(&corr_id)
        };
        if let Some(tx) = waiter {
            let outcome = if accepted {
                ProposeOutcome::Committed(committed_index)
            } else {
                ProposeOutcome::NotLeader(leader_hint)
            };
            let _ = tx.send(outcome);
        }
    }

    pub(crate) fn remove(&self, corr_id: CorrelationId) {
        let dropped = {
            let mut guard = self.pending.lock();
            guard.remove(&corr_id)
        };
        drop(dropped);
    }

    pub(crate) fn fail_all(&self) {
        let drained = {
            let mut guard = self.pending.lock();
            core::mem::take(&mut *guard)
        };
        for tx in drained.into_values() {
            let _ = tx.send(ProposeOutcome::Closed);
        }
    }
}

struct RaftSnapshot {
    state_machine: TopologyStateMachine,
    role: RaftRole,
    leader_id: Option<NodeId>,
    current_term: u64,
    commit_index: u64,
    last_applied: u64,
    last_log_index: u64,
    snapshot_index: u64,
    voters: Vec<NodeId>,
    awaiting_snapshot: bool,
    match_indices: BTreeMap<NodeId, u64>,
}

type SharedRaftSnapshot = Arc<RwLock<RaftSnapshot>>;

/// Symmetric Raft-backed CP [`TopologyProvider`] governing virtual-tablet ownership,
/// two-phase lease-fenced rebalancing, and authoritative cluster quarantine with zero
/// consensus overhead on the actor data plane.
pub struct RaftTopologyProvider<R: GatedActorRuntime, D: ClusterDriver<R>> {
    snapshot: SharedRaftSnapshot,
    driver_tx: SharedMailboxTx<RaftDriverCmd>,
    ctx: Arc<NodeTransportContext<R, D>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for RaftTopologyProvider<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let snap = self.snapshot.read();
        f.debug_struct("RaftTopologyProvider")
            .field("role", &snap.role)
            .field("leader_id", &snap.leader_id)
            .field("term", &snap.current_term)
            .field("commit_index", &snap.commit_index)
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> RaftTopologyProvider<R, D> {
    /// Starts the Shard 0 symmetric Raft driver and returns the [`RaftTopologyProvider`].
    pub(crate) async fn start(
        config: RaftClusterConfig,
        ctx: Arc<NodeTransportContext<R, D>>,
    ) -> Result<Arc<Self>, ClusterError> {
        let has_durable_storage = config.storage.is_some();
        ctx.config.validate_raft_persistence(has_durable_storage)?;

        let (init_reply, init_rx) = ReplyTo::<
            Result<(SharedRaftSnapshot, SharedMailboxTx<RaftDriverCmd>), ClusterError>,
        >::channel();
        let ctx_s0 = Arc::clone(&ctx);

        ctx.invoker
            .exec_on_shard(ShardId::LOCAL, move |sys| {
                let rt = sys.runtime().clone();
                let rt_driver = rt.clone();
                rt.spawn_local(async move {
                    let persisted = match &config.storage {
                        Some(store) => match store.load().await {
                            Ok(st) => st,
                            Err(err) => {
                                let _ = init_reply.send(Err(err));
                                return;
                            }
                        },
                        None => None,
                    };

                    let now = ctx_s0.now_instant();
                    let node = if config.join_existing {
                        match persisted {
                            Some(st) => RaftTopologyNode::from_persistent_learner(
                                ctx_s0.config.node_id,
                                config.raft,
                                st,
                                now,
                            ),
                            None => RaftTopologyNode::new_learner(
                                ctx_s0.config.node_id,
                                config.raft,
                                now,
                            ),
                        }
                    } else {
                        match persisted {
                            Some(st) => RaftTopologyNode::from_persistent(
                                ctx_s0.config.node_id,
                                config.voters.clone(),
                                config.raft,
                                config.initial_table.clone(),
                                &config.initial_nodes,
                                st,
                                now,
                            ),
                            None => RaftTopologyNode::new(
                                ctx_s0.config.node_id,
                                config.voters.clone(),
                                config.raft,
                                config.initial_table.clone(),
                                &config.initial_nodes,
                                now,
                            ),
                        }
                    };

                    let snapshot = Arc::new(RwLock::new(RaftSnapshot {
                        state_machine: node.state_machine().clone(),
                        role: node.role(),
                        leader_id: node.leader_id(),
                        current_term: node.current_term(),
                        commit_index: node.commit_index(),
                        last_applied: node.last_applied(),
                        last_log_index: node.last_log_index(),
                        snapshot_index: node.snapshot_index(),
                        voters: node.voters().to_vec(),
                        awaiting_snapshot: node.is_awaiting_snapshot(),
                        match_indices: node.match_indices().clone(),
                    }));

                    let (tx, rx) = shared_mailbox::<RaftDriverCmd>(
                        ActorId::new(ctx_s0.config.node_id, ShardId::LOCAL, LocalId(u64::MAX - 1)),
                        MailboxConfig::bounded(4096),
                    );
                    ctx_s0.set_raft_driver(tx.clone());

                    let _ = init_reply.send(Ok((Arc::clone(&snapshot), tx.clone())));
                    run_raft_driver(
                        node,
                        config.storage,
                        config.sbr_policy,
                        snapshot,
                        tx,
                        rx,
                        ctx_s0,
                        rt_driver,
                    )
                    .await;
                });
            })
            .await
            .map_err(|_| ClusterError::Closed)?;

        let (snapshot, driver_tx) = match init_rx.await {
            Ok(Ok(pair)) => pair,
            Ok(Err(err)) => return Err(err),
            Err(_) => return Err(ClusterError::Closed),
        };

        Ok(Arc::new(Self {
            snapshot,
            driver_tx,
            ctx,
        }))
    }

    /// Returns `true` if this node is currently the elected Raft topology leader.
    #[inline]
    pub fn is_leader(&self) -> bool {
        self.snapshot.read().role == RaftRole::Leader
    }

    /// Returns the local node's current [`RaftRole`].
    #[inline]
    pub fn role(&self) -> RaftRole {
        self.snapshot.read().role
    }

    /// Returns the current known Raft leader [`NodeId`], if elected.
    #[inline]
    pub fn leader_id(&self) -> Option<NodeId> {
        self.snapshot.read().leader_id
    }

    /// Returns the current Raft election term.
    #[inline]
    pub fn current_term(&self) -> u64 {
        self.snapshot.read().current_term
    }

    /// Returns the highest committed 1-based Raft log index.
    #[inline]
    pub fn commit_index(&self) -> u64 {
        self.snapshot.read().commit_index
    }

    /// Returns the highest applied 1-based Raft log index reflected in this node's topology table.
    #[inline]
    pub fn last_applied(&self) -> u64 {
        self.snapshot.read().last_applied
    }

    /// Returns the log index covered by the latest compacted Raft snapshot (`0` if none).
    #[inline]
    pub fn snapshot_index(&self) -> u64 {
        self.snapshot.read().snapshot_index
    }

    /// Returns the currently active sorted Raft voting membership list.
    pub fn voters(&self) -> Vec<NodeId> {
        self.snapshot.read().voters.clone()
    }

    /// Returns `true` if this node is currently in the active Raft voting quorum.
    #[inline]
    pub fn is_voter(&self) -> bool {
        self.snapshot.read().voters.contains(&self.ctx.config.node_id)
    }

    /// Returns `true` once this node holds an authoritative topology table.
    #[inline]
    pub fn is_synced(&self) -> bool {
        !self.snapshot.read().awaiting_snapshot
    }

    /// Returns all currently active `(NodeId, num_shards)` capacity slots replicated in
    /// this node's Raft topology state machine.
    pub fn active_nodes(&self) -> Vec<(NodeId, u16)> {
        self.snapshot
            .read()
            .state_machine
            .nodes()
            .values()
            .filter(|info| info.active)
            .map(|info| (info.node_id, info.num_shards))
            .collect()
    }

    /// Returns the highest known replicated log index for `peer` on the current leader (`0` if unknown).
    #[inline]
    pub fn peer_match_index(&self, peer: NodeId) -> u64 {
        self.snapshot
            .read()
            .match_indices
            .get(&peer)
            .copied()
            .unwrap_or(0)
    }

    /// Requests immediate compaction of applied Raft log entries into a durable snapshot.
    pub async fn compact_snapshot(&self) -> Result<bool, ClusterError> {
        let (reply, rx) = ReplyTo::<bool>::channel();
        self.driver_tx
            .try_send(RaftDriverCmd::CompactSnapshot { reply })
            .map_err(|_| ClusterError::Closed)?;
        match race_shutdown(rx, &self.ctx.shutdown, None).await {
            Some(Ok(compacted)) => Ok(compacted),
            _ => Err(ClusterError::Closed),
        }
    }

    /// Waits until this node holds an authoritative topology table ([`Self::is_synced`])
    /// and has applied Raft entries through at least `min_index`, or until `timeout` elapses.
    pub async fn wait_until_applied(&self, min_index: u64, timeout: Duration) -> bool {
        let start = self.ctx.now_instant();
        loop {
            if self.is_synced() && self.last_applied() >= min_index {
                return true;
            }
            if self.ctx.shutdown.is_triggered()
                || self.ctx.now_instant().saturating_duration_since(start) >= timeout
            {
                return false;
            }
            if !self.ctx.sleep_send(Duration::from_millis(10)).await {
                return false;
            }
        }
    }

    /// Waits until this node holds an authoritative topology table ([`Self::is_synced`])
    /// or until `timeout` elapses.
    pub async fn wait_until_synced(&self, timeout: Duration) -> bool {
        let start = self.ctx.now_instant();
        loop {
            if self.is_synced() {
                return true;
            }
            if self.ctx.shutdown.is_triggered()
                || self.ctx.now_instant().saturating_duration_since(start) >= timeout
            {
                return false;
            }
            if !self.ctx.sleep_send(Duration::from_millis(10)).await {
                return false;
            }
        }
    }

    /// Waits until this node becomes an active voting Raft member ([`Self::is_voter`])
    /// or until `timeout` elapses.
    pub async fn wait_until_voter(&self, timeout: Duration) -> bool {
        let start = self.ctx.now_instant();
        loop {
            if self.is_synced() && self.is_voter() {
                return true;
            }
            if self.ctx.shutdown.is_triggered()
                || self.ctx.now_instant().saturating_duration_since(start) >= timeout
            {
                return false;
            }
            if !self.ctx.sleep_send(Duration::from_millis(10)).await {
                return false;
            }
        }
    }

    /// Waits on the Raft leader until `peer` has acknowledged replication of at least
    /// `min_index`, or until `timeout` elapses.
    pub async fn wait_for_peer_catchup(
        &self,
        peer: NodeId,
        min_index: u64,
        timeout: Duration,
    ) -> bool {
        let start = self.ctx.now_instant();
        loop {
            if self.peer_match_index(peer) >= min_index {
                return true;
            }
            if self.ctx.shutdown.is_triggered()
                || self.ctx.now_instant().saturating_duration_since(start) >= timeout
            {
                return false;
            }
            if !self.ctx.sleep_send(Duration::from_millis(10)).await {
                return false;
            }
        }
    }

    /// Dynamically adds `node_id` as a voting Raft member.
    pub async fn add_voter(&self, node_id: NodeId) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::AddVoter { node_id }).await
    }

    /// Dynamically removes `node_id` from the voting Raft member set.
    pub async fn remove_voter(&self, node_id: NodeId) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::RemoveVoter { node_id }).await
    }

    /// Returns a snapshot of all tablets currently undergoing Phase 1 drain.
    pub fn draining_tablets(&self) -> Vec<TabletMigration> {
        self.snapshot
            .read()
            .state_machine
            .draining()
            .values()
            .copied()
            .collect()
    }

    /// Captures a non-blocking [`RaftObserverSnapshot`] of this node's Raft control-plane state.
    pub fn observer_snapshot(&self) -> RaftObserverSnapshot {
        let snap = self.snapshot.read();
        RaftObserverSnapshot {
            role: snap.role,
            term: snap.current_term,
            leader_id: snap.leader_id,
            commit_index: snap.commit_index,
            last_applied: snap.last_applied,
            last_log_index: snap.last_log_index,
            voters: snap.voters.clone(),
            migrations: snap.state_machine.draining().values().copied().collect(),
        }
    }

    /// Waits until this cluster elects a Raft leader (or until `timeout` elapses).
    pub async fn wait_for_leader(&self, timeout: Duration) -> Option<NodeId> {
        let start = self.ctx.now_instant();
        loop {
            if let Some(leader) = self.leader_id() {
                return Some(leader);
            }
            if self.ctx.shutdown.is_triggered()
                || self.ctx.now_instant().saturating_duration_since(start) >= timeout
            {
                return None;
            }
            if !self.ctx.sleep_send(Duration::from_millis(10)).await {
                return None;
            }
        }
    }

    /// Proposes a [`TopologyCommand`] through Raft quorum, transparently forwarding
    /// to the current leader when invoked on a follower.
    pub async fn propose(&self, command: TopologyCommand) -> Result<u64, ClusterError> {
        propose_via_raft(&self.driver_tx, &self.ctx, command, Duration::from_secs(5)).await
    }

    /// Registers or reactivates a node `(node_id, num_shards)` in Raft topology.
    pub async fn register_node(
        &self,
        node_id: NodeId,
        num_shards: u16,
    ) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::RegisterNode {
            node_id,
            num_shards,
        })
        .await
    }

    /// Authoritatively commits monotonic quarantine for `(node_id, node_epoch)` via Raft quorum.
    pub async fn quarantine_node(
        &self,
        node_id: NodeId,
        node_epoch: NodeEpoch,
    ) -> Result<u64, ClusterError> {
        self.propose(TopologyCommand::QuarantineNode {
            node_id,
            node_epoch,
        })
        .await
    }

    /// Initiates a two-phase lease-fenced migration of `tablet` to `(to_node, to_shard)`
    /// and awaits full Phase 2 `CommitMigration` completion.
    pub async fn migrate_tablet(
        &self,
        tablet: TabletId,
        to_node: NodeId,
        to_shard: ShardId,
    ) -> Result<TabletOwner, ClusterError> {
        let _ = self
            .propose(TopologyCommand::BeginMigration {
                tablet,
                to_node,
                to_shard,
            })
            .await?;

        let start = self.ctx.now_instant();
        let deadline = Duration::from_secs(10);
        loop {
            {
                let snap = self.snapshot.read();
                let is_draining = snap.state_machine.migration(tablet).is_some();
                if !is_draining
                    && let Some(owner) = snap.state_machine.owner(tablet)
                    && owner.node == to_node
                    && owner.shard == to_shard
                {
                    return Ok(owner);
                }
            }
            if self.ctx.shutdown.is_triggered() {
                return Err(ClusterError::Closed);
            }
            if self.ctx.now_instant().saturating_duration_since(start) >= deadline {
                return Err(ClusterError::InvalidConfig(format!(
                    "timed out waiting for tablet {tablet} migration to {to_node}/{to_shard}"
                )));
            }
            if !self.ctx.sleep_send(Duration::from_millis(10)).await {
                return Err(ClusterError::Closed);
            }
        }
    }

    /// Plans and executes minimal balanced tablet migrations across all currently active
    /// nodes in the Raft topology, awaiting Phase 2 completion for every moved tablet.
    pub async fn rebalance(&self) -> Result<usize, ClusterError> {
        let plan = {
            let snap = self.snapshot.read();
            snap.state_machine.plan_rebalance()
        };
        let mut moved = 0usize;
        for (tablet, to_node, to_shard) in plan {
            self.migrate_tablet(tablet, to_node, to_shard).await?;
            moved += 1;
        }
        Ok(moved)
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> TopologyProvider for RaftTopologyProvider<R, D> {
    fn current_table(&self) -> TabletTable {
        self.snapshot.read().state_machine.table().clone()
    }

    fn num_tablets(&self) -> usize {
        self.snapshot.read().state_machine.table().num_tablets()
    }

    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.snapshot.read().state_machine.owner(tablet)
    }

    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.snapshot
            .read()
            .state_machine
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.snapshot
            .write()
            .state_machine
            .apply_owner_hint(tablet, owner)
    }
}

/// Optional AP [`TopologyProvider`] backed by [`GossipRingTopology`] for stateless
/// or idempotent entity regions that prioritize availability over single-writer CP safety.
pub struct GossipRingTopologyProvider<R: GatedActorRuntime, D: ClusterDriver<R>> {
    local_node: NodeId,
    ring: RwLock<GossipRingTopology>,
    ctx: Arc<NodeTransportContext<R, D>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for GossipRingTopologyProvider<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GossipRingTopologyProvider")
            .field("local_node", &self.local_node)
            .field("num_tablets", &self.num_tablets())
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> GossipRingTopologyProvider<R, D> {
    /// Creates an AP [`GossipRingTopologyProvider`] seeded with currently reachable SWIM peers.
    pub(crate) fn new(num_tablets: usize, ctx: Arc<NodeTransportContext<R, D>>) -> Arc<Self> {
        let initial_peers: Vec<(NodeId, u16)> = {
            let guard = ctx.membership.lock();
            guard
                .reachable_peers()
                .into_iter()
                .map(|m| (m.node_id, m.num_shards))
                .collect()
        };
        let ring = GossipRingTopology::new(
            ctx.config.node_id,
            ctx.num_shards as u16,
            num_tablets,
            &initial_peers,
        );
        Arc::new(Self {
            local_node: ctx.config.node_id,
            ring: RwLock::new(ring),
            ctx,
        })
    }

    /// Returns the currently active `(NodeId, num_shards)` ring membership snapshot.
    pub fn active_nodes(&self) -> Vec<(NodeId, u16)> {
        self.ring
            .read()
            .active_nodes()
            .iter()
            .map(|(&n, &s)| (n, s))
            .collect()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> TopologyProvider
    for GossipRingTopologyProvider<R, D>
{
    fn current_table(&self) -> TabletTable {
        self.ring.read().table().clone()
    }

    fn num_tablets(&self) -> usize {
        self.ring.read().table().num_tablets()
    }

    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.ring.read().table().owner(tablet)
    }

    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.ring
            .read()
            .table()
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.ring.write().on_not_owner_hint(tablet, owner)
    }

    fn on_cluster_event(&self, event: &ClusterEvent) {
        let (gained, lost) = {
            let mut ring = self.ring.write();
            let before: BTreeMap<TabletId, ShardId> = ring
                .table()
                .local_tablets(self.local_node)
                .into_iter()
                .collect();
            if !ring.on_cluster_event(event) {
                return;
            }
            let after: BTreeMap<TabletId, ShardId> = ring
                .table()
                .local_tablets(self.local_node)
                .into_iter()
                .collect();
            let gained: Vec<(TabletId, ShardId)> = after
                .iter()
                .filter(|&(t, s)| before.get(t) != Some(s))
                .map(|(&t, &s)| (t, s))
                .collect();
            let lost: Vec<TabletId> = before
                .keys()
                .filter(|t| !after.contains_key(t))
                .copied()
                .collect();
            (gained, lost)
        };

        if gained.is_empty() && lost.is_empty() {
            return;
        }
        let invoker = self.ctx.invoker.clone();
        let ctx = Arc::clone(&self.ctx);
        let _ = invoker.try_exec_on_shard(ShardId::LOCAL, move |sys| {
            sys.runtime().spawn_local(async move {
                for tablet in lost {
                    ctx.regions.drain_tablet_all_regions(tablet).await;
                }
                for (tablet, shard) in gained {
                    ctx.regions.activate_tablet_all_regions(tablet, shard).await;
                }
            });
        });
    }
}

/// [`TopologyProvider`] adapter backed directly by [`cluster_core::SharedTopologyHandle`].
///
/// Enables [`crate::cluster::ClusteredShardRegion`] and [`crate::cluster::ClusterSingleton`]
/// to consume live topology updates produced by [`cluster_core::ClusterControlPlane`] and
/// [`cluster_core::ControlPlaneDriver`] over any Ops-selected [`cluster_core::ControlTransport`]
/// (UDP, 1-port TCP Mux, 1-port mTLS Mux, QUIC, or bare-metal UEFI).
pub struct ControlPlaneTopologyProvider {
    handle: cluster_core::SharedTopologyHandle,
    cached: RwLock<(u64, TabletTable)>,
}

impl fmt::Debug for ControlPlaneTopologyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (gen_id, num_tablets) = {
            let g = self.cached.read();
            (g.0, g.1.num_tablets())
        };
        f.debug_struct("ControlPlaneTopologyProvider")
            .field("generation", &gen_id)
            .field("num_tablets", &num_tablets)
            .finish()
    }
}

impl ControlPlaneTopologyProvider {
    /// Creates a [`ControlPlaneTopologyProvider`] mirroring `handle`.
    #[must_use]
    pub fn new(handle: cluster_core::SharedTopologyHandle) -> Self {
        let generation = handle.generation();
        let table = TabletTable::from_core_table(handle.current_table());
        Self {
            handle,
            cached: RwLock::new((generation, table)),
        }
    }

    /// Returns the latest observed control-plane topology generation.
    #[inline]
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.sync_if_newer();
        self.cached.read().0
    }

    /// Borrows the underlying [`cluster_core::SharedTopologyHandle`].
    #[inline]
    #[must_use]
    pub const fn handle(&self) -> &cluster_core::SharedTopologyHandle {
        &self.handle
    }

    /// Synchronizes cached routing state with [`Self::handle`] and returns the current generation.
    #[inline]
    pub fn sync_now(&self) -> u64 {
        self.sync_if_newer();
        self.cached.read().0
    }

    /// Synchronizes against [`Self::handle`] and, if the generation advanced past `last_gen`,
    /// returns `Some((new_gen, next_local_tablets))` for `local_node`.
    pub(crate) fn poll_local_tablets_if_changed(
        &self,
        local_node: NodeId,
        last_gen: u64,
    ) -> Option<(u64, BTreeMap<TabletId, ShardId>)> {
        let latest = self.handle.generation();
        if latest <= last_gen {
            return None;
        }
        self.sync_if_newer();
        let guard = self.cached.read();
        let local: BTreeMap<TabletId, ShardId> = guard
            .1
            .local_tablets(local_node)
            .into_iter()
            .collect();
        Some((guard.0, local))
    }

    fn sync_if_newer(&self) {
        let latest_gen = self.handle.generation();
        if self.cached.read().0 >= latest_gen {
            return;
        }
        let mut guard = self.cached.write();
        let latest_gen = self.handle.generation();
        if latest_gen > guard.0 {
            let mut next = TabletTable::from_core_table(self.handle.current_table());
            // Preserve any strictly newer monotonic NotOwner hints learned locally.
            for (idx, &prev_owner) in guard.1.owners().iter().enumerate() {
                let _ = next.apply_owner_update(TabletId(idx as u32), prev_owner);
            }
            *guard = (latest_gen, next);
        }
    }
}

impl TopologyProvider for ControlPlaneTopologyProvider {
    fn current_table(&self) -> TabletTable {
        self.sync_if_newer();
        self.cached.read().1.clone()
    }

    fn num_tablets(&self) -> usize {
        self.sync_if_newer();
        self.cached.read().1.num_tablets()
    }

    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.sync_if_newer();
        self.cached.read().1.owner(tablet)
    }

    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.sync_if_newer();
        self.cached
            .read()
            .1
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.sync_if_newer();
        self.cached.write().1.apply_owner_update(tablet, owner)
    }
}

pub(crate) async fn propose_via_raft<R: GatedActorRuntime, D: ClusterDriver<R>>(
    driver_tx: &SharedMailboxTx<RaftDriverCmd>,
    ctx: &Arc<NodeTransportContext<R, D>>,
    command: TopologyCommand,
    timeout: Duration,
) -> Result<u64, ClusterError> {
    let start = ctx.now_instant();
    loop {
        if ctx.shutdown.is_triggered() {
            return Err(ClusterError::Closed);
        }
        let (reply, rx) = ReplyTo::<ProposeOutcome>::channel();
        if driver_tx
            .try_send(RaftDriverCmd::Propose { command, reply })
            .is_err()
        {
            return Err(ClusterError::Closed);
        }
        let outcome = match race_shutdown(rx, &ctx.shutdown, None).await {
            Some(Ok(o)) => o,
            _ => return Err(ClusterError::Closed),
        };
        match outcome {
            ProposeOutcome::Committed(idx) => return Ok(idx),
            ProposeOutcome::Closed => return Err(ClusterError::Closed),
            ProposeOutcome::NotLeader(Some(leader)) if leader != ctx.config.node_id => {
                if let Ok(idx) = forward_propose_to_leader(leader, command, ctx).await {
                    return Ok(idx);
                }
            }
            ProposeOutcome::NotLeader(_) => {}
        }

        if ctx.now_instant().saturating_duration_since(start) >= timeout {
            return Err(ClusterError::InvalidConfig(String::from(
                "Raft proposal timed out waiting for quorum leader",
            )));
        }
        if !ctx.sleep_send(Duration::from_millis(20)).await {
            return Err(ClusterError::Closed);
        }
    }
}

async fn send_propose_rpc<R: GatedActorRuntime, D: ClusterDriver<R>>(
    target: NodeId,
    command: TopologyCommand,
    timeout: Duration,
    ctx: &Arc<NodeTransportContext<R, D>>,
) -> Result<ProposeOutcome, ClusterError> {
    let link = ctx.peer_links.get_or_spawn(target, 0, ctx);
    let session = match link.active_session() {
        Some(s) => s,
        None => {
            let connected = ctx
                .race_shutdown_timeout(link.wait_connected(), timeout.min(Duration::from_millis(300)))
                .await;
            if !matches!(connected, Some(Ok(()))) {
                return Err(ClusterError::Closed);
            }
            link.active_session().ok_or(ClusterError::Closed)?
        }
    };

    let (corr_id, rx) = ctx.raft_proposals.register()?;
    struct ProposalGuard<'a> {
        reg: &'a RaftProposalRegistry,
        id: Option<CorrelationId>,
    }
    impl Drop for ProposalGuard<'_> {
        fn drop(&mut self) {
            if let Some(id) = self.id.take() {
                self.reg.remove(id);
            }
        }
    }
    let mut guard = ProposalGuard {
        reg: &ctx.raft_proposals,
        id: Some(corr_id),
    };

    let frame = WireFrame::RaftPropose { corr_id, command };
    if !push_control_frame(
        &session.lane,
        &frame,
        ctx.config.enable_crc32c,
        session.max_frame_bytes,
        &ctx.stats.frames_sent,
    ) {
        return Err(ClusterError::Closed);
    }

    let outcome = ctx.race_shutdown_timeout(rx, timeout).await;
    guard.id = None;

    match outcome {
        Some(Ok(res)) => Ok(res),
        _ => Err(ClusterError::Closed),
    }
}

async fn forward_propose_to_leader<R: GatedActorRuntime, D: ClusterDriver<R>>(
    leader: NodeId,
    command: TopologyCommand,
    ctx: &Arc<NodeTransportContext<R, D>>,
) -> Result<u64, ClusterError> {
    match send_propose_rpc(leader, command, Duration::from_millis(500), ctx).await {
        Ok(ProposeOutcome::Committed(idx)) => Ok(idx),
        _ => Err(ClusterError::Closed),
    }
}

/// Probes `peer` using an existing `RaftPropose(Noop)` RPC to detect whether `peer`
/// already belongs to an active Raft cluster, returning the active leader [`NodeId`] if found.
pub(crate) async fn probe_peer_for_raft_leader<R: GatedActorRuntime, D: ClusterDriver<R>>(
    ctx: &Arc<NodeTransportContext<R, D>>,
    peer: NodeId,
    timeout: Duration,
) -> Option<NodeId> {
    if peer == ctx.config.node_id || timeout.is_zero() {
        return None;
    }
    match send_propose_rpc(peer, TopologyCommand::Noop, timeout, ctx).await {
        Ok(ProposeOutcome::Committed(_)) => Some(peer),
        Ok(ProposeOutcome::NotLeader(Some(leader))) => Some(leader),
        _ => None,
    }
}

/// Proposes `command` directly to `initial_leader`, following leader-hint redirects and
/// retrying across transient address-discovery/election gaps until `timeout` elapses.
pub(crate) async fn propose_direct_to_leader<R: GatedActorRuntime, D: ClusterDriver<R>>(
    ctx: &Arc<NodeTransportContext<R, D>>,
    initial_leader: NodeId,
    command: TopologyCommand,
    timeout: Duration,
) -> Result<u64, ClusterError> {
    let start = ctx.now_instant();
    let mut target = initial_leader;
    loop {
        if ctx.shutdown.is_triggered() {
            return Err(ClusterError::Closed);
        }
        let elapsed = ctx.now_instant().saturating_duration_since(start);
        let remaining = timeout.saturating_sub(elapsed);
        if remaining.is_zero() {
            return Err(ClusterError::Io(ClusterIoError::timed_out(
                "timed out proposing topology command to Raft leader",
            )));
        }
        if target != ctx.config.node_id {
            match send_propose_rpc(
                target,
                command,
                remaining.min(Duration::from_millis(500)),
                ctx,
            )
            .await
            {
                Ok(ProposeOutcome::Committed(idx)) => return Ok(idx),
                Ok(ProposeOutcome::NotLeader(Some(new_leader)))
                    if new_leader != ctx.config.node_id =>
                {
                    target = new_leader;
                    continue;
                }
                _ => {}
            }
        }
        if let Some(observed) = ctx.observed_raft_leader()
            && observed != ctx.config.node_id
        {
            target = observed;
        }
        let elapsed_now = ctx.now_instant().saturating_duration_since(start);
        let sleep_dur = Duration::from_millis(25).min(timeout.saturating_sub(elapsed_now));
        if !sleep_dur.is_zero() && !ctx.sleep_send(sleep_dur).await {
            return Err(ClusterError::Closed);
        }
    }
}

/// Checks on Shard 0 whether `storage` contains a committed Raft snapshot.
pub(crate) async fn check_persisted_raft_snapshot<R: GatedActorRuntime, D: ClusterDriver<R>>(
    ctx: &Arc<NodeTransportContext<R, D>>,
    storage: Arc<dyn RaftStateStorage>,
) -> Result<bool, ClusterError> {
    let (reply, rx) = ReplyTo::<Result<bool, ClusterError>>::channel();
    ctx.invoker
        .exec_on_shard(ShardId::LOCAL, move |sys| {
            sys.runtime().spawn_local(async move {
                let res = storage
                    .load()
                    .await
                    .map(|opt| opt.is_some_and(|st| st.snapshot.is_some()));
                let _ = reply.send(res);
            });
        })
        .await
        .map_err(|_| ClusterError::Closed)?;
    match race_shutdown(rx, &ctx.shutdown, None).await {
        Some(Ok(res)) => res,
        _ => Err(ClusterError::Closed),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_raft_driver<R: GatedActorRuntime, D: ClusterDriver<R>>(
    mut node: RaftTopologyNode,
    storage: Option<Arc<dyn RaftStateStorage>>,
    sbr_policy: SbrPolicy,
    snapshot: SharedRaftSnapshot,
    driver_tx: SharedMailboxTx<RaftDriverCmd>,
    rx: SharedMailboxRx<RaftDriverCmd>,
    ctx: Arc<NodeTransportContext<R, D>>,
    runtime: R,
) {
    let tick_period = (node.config().heartbeat_interval / 3)
        .min(Duration::from_millis(15))
        .max(Duration::from_millis(5));
    let mut commit_waiters: BTreeMap<u64, Vec<ReplyTo<ProposeOutcome>>> = BTreeMap::new();
    let mut draining_spawned: BTreeSet<(TabletId, RouteEpoch)> = BTreeSet::new();
    let mut activated_epochs: BTreeMap<TabletId, RouteEpoch> = BTreeMap::new();
    let mut last_raft_contact: BTreeMap<NodeId, Instant> = BTreeMap::new();
    let mut sbr_unreachable_since: BTreeMap<NodeId, Instant> = BTreeMap::new();
    let sbr_quarantine_inflight: Rc<RefCell<BTreeSet<(NodeId, NodeEpoch)>>> =
        Rc::new(RefCell::new(BTreeSet::new()));
    let sbr_register_inflight: Rc<RefCell<BTreeSet<(NodeId, u16)>>> =
        Rc::new(RefCell::new(BTreeSet::new()));
    let sbr_rebalance_inflight: Rc<Cell<bool>> = Rc::new(Cell::new(false));

    for info in node.state_machine().nodes().values() {
        if let Some(q_epoch) = info.quarantined_epoch {
            let swim_acts = ctx.membership.lock().quarantine_node(info.node_id, q_epoch);
            execute_swim_actions(swim_acts, &ctx);
        }
    }

    for (tablet, _) in node
        .state_machine()
        .table()
        .local_tablets(ctx.config.node_id)
    {
        if node.state_machine().migration(tablet).is_none()
            && let Some(owner) = node.state_machine().owner(tablet)
        {
            activated_epochs.insert(tablet, owner.epoch);
        }
    }

    loop {
        if ctx.shutdown.is_triggered() {
            break;
        }

        enum WakeEvent {
            Cmd(RaftDriverCmd),
            Tick,
            Shutdown,
        }

        let wake = {
            let mut recv_fut = core::pin::pin!(rx.recv());
            let mut timer = core::pin::pin!(runtime.sleep(tick_period));
            let mut shut_fut = core::pin::pin!(ctx.shutdown.wait());
            core::future::poll_fn(|cx| {
                if ctx.shutdown.is_triggered() {
                    return Poll::Ready(WakeEvent::Shutdown);
                }
                if let Poll::Ready(item) = recv_fut.as_mut().poll(cx) {
                    return match item {
                        Some(MailboxItem::User(cmd)) => Poll::Ready(WakeEvent::Cmd(cmd)),
                        Some(MailboxItem::System(_)) => Poll::Ready(WakeEvent::Tick),
                        None => Poll::Ready(WakeEvent::Shutdown),
                    };
                }
                if timer.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(WakeEvent::Tick);
                }
                if shut_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(WakeEvent::Shutdown);
                }
                Poll::Pending
            })
            .await
        };

        let mut pending_cmds = Vec::new();
        match wake {
            WakeEvent::Shutdown => break,
            WakeEvent::Cmd(cmd) => {
                pending_cmds.push(cmd);
                for _ in 0..32 {
                    match rx.try_recv() {
                        Some(MailboxItem::User(more)) => pending_cmds.push(more),
                        Some(MailboxItem::System(_)) => {}
                        None => break,
                    }
                }
            }
            WakeEvent::Tick => {}
        }

        let mut all_actions = Vec::new();
        let mut compact_replies: Vec<(ReplyTo<bool>, bool)> = Vec::new();
        let now = ctx.now_instant();

        for cmd in pending_cmds {
            match cmd {
                RaftDriverCmd::RequestVote {
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                } => {
                    last_raft_contact.insert(candidate_id, now);
                    all_actions.extend(node.on_request_vote(
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        now,
                    ));
                }
                RaftDriverCmd::RequestVoteResp {
                    voter_id,
                    term,
                    vote_granted,
                } => {
                    last_raft_contact.insert(voter_id, now);
                    all_actions.extend(node.on_request_vote_resp(
                        voter_id,
                        term,
                        vote_granted,
                        now,
                    ));
                }
                RaftDriverCmd::AppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                } => {
                    last_raft_contact.insert(leader_id, now);
                    all_actions.extend(node.on_append_entries(
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        &entries,
                        leader_commit,
                        now,
                    ));
                }
                RaftDriverCmd::AppendEntriesResp {
                    follower_id,
                    term,
                    success,
                    match_index,
                } => {
                    last_raft_contact.insert(follower_id, now);
                    all_actions.extend(node.on_append_entries_resp(
                        follower_id,
                        term,
                        success,
                        match_index,
                        now,
                    ));
                }
                RaftDriverCmd::InstallSnapshot {
                    term,
                    leader_id,
                    snapshot: snap_data,
                } => {
                    last_raft_contact.insert(leader_id, now);
                    all_actions.extend(node.on_install_snapshot(term, leader_id, snap_data, now));
                }
                RaftDriverCmd::InstallSnapshotResp {
                    follower_id,
                    term,
                    success,
                    match_index,
                } => {
                    last_raft_contact.insert(follower_id, now);
                    all_actions.extend(node.on_install_snapshot_resp(
                        follower_id,
                        term,
                        success,
                        match_index,
                        now,
                    ));
                }
                RaftDriverCmd::Propose { command, reply } => match node.propose(command, now) {
                    Ok((idx, acts)) => {
                        if node.commit_index() >= idx {
                            let _ = reply.send(ProposeOutcome::Committed(idx));
                        } else {
                            commit_waiters.entry(idx).or_default().push(reply);
                        }
                        all_actions.extend(acts);
                    }
                    Err(hint) => {
                        let _ = reply.send(ProposeOutcome::NotLeader(hint));
                    }
                },
                RaftDriverCmd::CompactSnapshot { reply } => {
                    let compacted = node.compact_log();
                    if compacted {
                        all_actions.push(RaftAction::PersistState);
                    }
                    compact_replies.push((reply, compacted));
                }
            }
        }

        all_actions.extend(node.tick(now));

        let needs_persist = all_actions
            .iter()
            .any(|a| matches!(a, RaftAction::PersistState));
        if needs_persist
            && let Some(ref store) = storage
            && store.persist(node.persistent_state()).await.is_err()
        {
            continue;
        }

        {
            let mut snap = snapshot.write();
            snap.state_machine = node.state_machine().clone();
            snap.role = node.role();
            snap.leader_id = node.leader_id();
            snap.current_term = node.current_term();
            snap.commit_index = node.commit_index();
            snap.last_applied = node.last_applied();
            snap.last_log_index = node.last_log_index();
            snap.snapshot_index = node.snapshot_index();
            snap.voters = node.voters().to_vec();
            snap.awaiting_snapshot = node.is_awaiting_snapshot();
            snap.match_indices = node.match_indices().clone();
        }

        for (reply, compacted) in compact_replies {
            let _ = reply.send(compacted);
        }

        let committed = node.commit_index();
        let ready_keys: Vec<u64> = commit_waiters
            .range(..=committed)
            .map(|(&k, _)| k)
            .collect();
        for idx in ready_keys {
            if let Some(waiters) = commit_waiters.remove(&idx) {
                for tx in waiters {
                    let _ = tx.send(ProposeOutcome::Committed(idx));
                }
            }
        }
        if !node.is_leader() && !commit_waiters.is_empty() {
            let hint = node.leader_id();
            let stale = core::mem::take(&mut commit_waiters);
            for waiters in stale.into_values() {
                for tx in waiters {
                    let _ = tx.send(ProposeOutcome::NotLeader(hint));
                }
            }
        }

        for action in all_actions {
            match action {
                RaftAction::PersistState => {}
                RaftAction::LeadershipChanged {
                    role: RaftRole::Leader,
                    ..
                } => {
                    sbr_unreachable_since.clear();
                    for &nid in node.state_machine().nodes().keys() {
                        last_raft_contact.insert(nid, now);
                    }
                    let orphaned: Vec<(TabletId, RouteEpoch)> = node
                        .state_machine()
                        .draining()
                        .values()
                        .filter(|m| {
                            node.state_machine()
                                .nodes()
                                .get(&m.from_node)
                                .is_none_or(|info| !info.active)
                        })
                        .map(|m| (m.tablet, m.drain_epoch))
                        .collect();
                    for (tablet, drain_epoch) in orphaned {
                        let tx_c = driver_tx.clone();
                        let ctx_c = Arc::clone(&ctx);
                        runtime.spawn_local(async move {
                            let _ = propose_via_raft(
                                &tx_c,
                                &ctx_c,
                                TopologyCommand::CommitMigration {
                                    tablet,
                                    drain_epoch,
                                },
                                Duration::from_secs(3),
                            )
                            .await;
                        });
                    }
                }
                RaftAction::LeadershipChanged { .. } => {}
                RaftAction::SendRequestVote {
                    to,
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftRequestVote {
                            term,
                            candidate_id,
                            last_log_index,
                            last_log_term,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendRequestVoteResp {
                    to,
                    term,
                    vote_granted,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftRequestVoteResp {
                            term,
                            voter_id: ctx.config.node_id,
                            vote_granted,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendAppendEntries {
                    to,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftAppendEntries {
                            term,
                            leader_id,
                            prev_log_index,
                            prev_log_term,
                            entries,
                            leader_commit,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendAppendEntriesResp {
                    to,
                    term,
                    success,
                    match_index,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftAppendEntriesResp {
                            term,
                            follower_id: ctx.config.node_id,
                            success,
                            match_index,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendInstallSnapshot {
                    to,
                    term,
                    leader_id,
                    snapshot: snap_data,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftInstallSnapshot {
                            term,
                            leader_id,
                            snapshot: snap_data,
                        },
                        &ctx,
                    );
                }
                RaftAction::SendInstallSnapshotResp {
                    to,
                    term,
                    success,
                    match_index,
                } => {
                    send_raft_frame(
                        to,
                        &WireFrame::RaftInstallSnapshotResp {
                            term,
                            follower_id: ctx.config.node_id,
                            success,
                            match_index,
                        },
                        &ctx,
                    );
                }
                RaftAction::SnapshotInstalled => {
                    for info in node.state_machine().nodes().values() {
                        if let Some(q_epoch) = info.quarantined_epoch {
                            let swim_acts =
                                ctx.membership.lock().quarantine_node(info.node_id, q_epoch);
                            execute_swim_actions(swim_acts, &ctx);
                        }
                    }

                    let mut desired_local: BTreeMap<TabletId, (ShardId, RouteEpoch)> =
                        BTreeMap::new();
                    for (tablet, shard) in node
                        .state_machine()
                        .table()
                        .local_tablets(ctx.config.node_id)
                    {
                        if node.state_machine().migration(tablet).is_none()
                            && let Some(owner) = node.state_machine().owner(tablet)
                        {
                            desired_local.insert(tablet, (shard, owner.epoch));
                        }
                    }

                    let to_drain: Vec<TabletId> = activated_epochs
                        .keys()
                        .filter(|t| !desired_local.contains_key(t))
                        .copied()
                        .collect();
                    for tablet in &to_drain {
                        activated_epochs.remove(tablet);
                    }

                    let mut to_activate: Vec<(TabletId, ShardId)> = Vec::new();
                    for (tablet, (shard, epoch)) in desired_local {
                        if activated_epochs.get(&tablet).copied() != Some(epoch) {
                            activated_epochs.insert(tablet, epoch);
                            to_activate.push((tablet, shard));
                        }
                    }

                    if !to_drain.is_empty() || !to_activate.is_empty() {
                        let ctx_s = Arc::clone(&ctx);
                        runtime.spawn_local(async move {
                            for tablet in to_drain {
                                ctx_s.regions.drain_tablet_all_regions(tablet).await;
                            }
                            for (tablet, shard) in to_activate {
                                ctx_s
                                    .regions
                                    .activate_tablet_all_regions(tablet, shard)
                                    .await;
                            }
                        });
                    }

                    for &migration in node.state_machine().draining().values() {
                        if migration.from_node == ctx.config.node_id
                            && draining_spawned.insert((migration.tablet, migration.drain_epoch))
                        {
                            let ctx_d = Arc::clone(&ctx);
                            let tx_d = driver_tx.clone();
                            runtime.spawn_local(async move {
                                drain_stream_and_finish_migration(migration, ctx_d, tx_d).await;
                            });
                        }
                    }
                }
                RaftAction::ApplyEffect { effect, .. } => match effect {
                    TopologyEffect::QuarantineNode {
                        node_id,
                        node_epoch,
                    } => {
                        let swim_acts = ctx.membership.lock().quarantine_node(node_id, node_epoch);
                        execute_swim_actions(swim_acts, &ctx);

                        if node.is_leader() {
                            let orphan_migs: Vec<(TabletId, RouteEpoch)> = node
                                .state_machine()
                                .draining()
                                .values()
                                .filter(|m| m.from_node == node_id)
                                .map(|m| (m.tablet, m.drain_epoch))
                                .collect();
                            for (tablet, drain_epoch) in orphan_migs {
                                let tx_c = driver_tx.clone();
                                let ctx_c = Arc::clone(&ctx);
                                runtime.spawn_local(async move {
                                    let _ = propose_via_raft(
                                        &tx_c,
                                        &ctx_c,
                                        TopologyCommand::CommitMigration {
                                            tablet,
                                            drain_epoch,
                                        },
                                        Duration::from_secs(3),
                                    )
                                    .await;
                                });
                            }
                        }
                    }
                    TopologyEffect::BeginDrain { migration } => {
                        if node.state_machine().migration(migration.tablet) != Some(migration) {
                            continue;
                        }
                        if !draining_spawned.insert((migration.tablet, migration.drain_epoch)) {
                            continue;
                        }
                        if migration.from_node == ctx.config.node_id {
                            let ctx_d = Arc::clone(&ctx);
                            let tx_d = driver_tx.clone();
                            runtime.spawn_local(async move {
                                drain_stream_and_finish_migration(migration, ctx_d, tx_d).await;
                            });
                        } else if node.is_leader() {
                            let from_inactive = node
                                .state_machine()
                                .nodes()
                                .get(&migration.from_node)
                                .is_none_or(|info| !info.active);
                            if from_inactive {
                                let ctx_c = Arc::clone(&ctx);
                                let tx_c = driver_tx.clone();
                                runtime.spawn_local(async move {
                                    let _ = propose_via_raft(
                                        &tx_c,
                                        &ctx_c,
                                        TopologyCommand::CommitMigration {
                                            tablet: migration.tablet,
                                            drain_epoch: migration.drain_epoch,
                                        },
                                        Duration::from_secs(5),
                                    )
                                    .await;
                                });
                            }
                        }
                    }
                    TopologyEffect::CommitMigration {
                        tablet, new_owner, ..
                    } => {
                        if new_owner.node == ctx.config.node_id
                            && node.state_machine().owner(tablet) == Some(new_owner)
                            && node.state_machine().migration(tablet).is_none()
                            && activated_epochs.get(&tablet).copied() != Some(new_owner.epoch)
                        {
                            activated_epochs.insert(tablet, new_owner.epoch);
                            let ctx_a = Arc::clone(&ctx);
                            runtime.spawn_local(async move {
                                ctx_a
                                    .regions
                                    .activate_tablet_all_regions(tablet, new_owner.shard)
                                    .await;
                            });
                        }
                    }
                    TopologyEffect::AbortMigration { tablet, owner } => {
                        if owner.node == ctx.config.node_id
                            && node.state_machine().owner(tablet) == Some(owner)
                            && node.state_machine().migration(tablet).is_none()
                            && activated_epochs.get(&tablet).copied() != Some(owner.epoch)
                        {
                            activated_epochs.insert(tablet, owner.epoch);
                            let ctx_a = Arc::clone(&ctx);
                            runtime.spawn_local(async move {
                                ctx_a
                                    .regions
                                    .activate_tablet_all_regions(tablet, owner.shard)
                                    .await;
                            });
                        }
                    }
                    TopologyEffect::NodeRegistered { .. }
                    | TopologyEffect::VotersUpdated { .. } => {}
                },
            }
        }

        if node.is_leader() {
            match sbr_policy {
                SbrPolicy::Disabled => {}
                SbrPolicy::QuorumKeepMajority {
                    stable_after,
                    auto_rebalance,
                    auto_register_members,
                } => {
                    evaluate_leader_sbr(
                        &node,
                        stable_after,
                        auto_rebalance,
                        auto_register_members,
                        None,
                        now,
                        &last_raft_contact,
                        &mut sbr_unreachable_since,
                        &sbr_quarantine_inflight,
                        &sbr_register_inflight,
                        &sbr_rebalance_inflight,
                        &driver_tx,
                        &ctx,
                        &runtime,
                    );
                }
                SbrPolicy::StaticQuorum {
                    min_quorum,
                    stable_after,
                    auto_rebalance,
                } => {
                    evaluate_leader_sbr(
                        &node,
                        stable_after,
                        auto_rebalance,
                        true,
                        Some(min_quorum),
                        now,
                        &last_raft_contact,
                        &mut sbr_unreachable_since,
                        &sbr_quarantine_inflight,
                        &sbr_register_inflight,
                        &sbr_rebalance_inflight,
                        &driver_tx,
                        &ctx,
                        &runtime,
                    );
                }
            }
        }
    }

    for waiters in commit_waiters.into_values() {
        for tx in waiters {
            let _ = tx.send(ProposeOutcome::Closed);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn evaluate_leader_sbr<R: GatedActorRuntime, D: ClusterDriver<R>>(
    node: &RaftTopologyNode,
    stable_after: Duration,
    auto_rebalance: bool,
    auto_register_members: bool,
    min_static_quorum: Option<usize>,
    now: Instant,
    last_raft_contact: &BTreeMap<NodeId, Instant>,
    sbr_unreachable_since: &mut BTreeMap<NodeId, Instant>,
    sbr_quarantine_inflight: &Rc<RefCell<BTreeSet<(NodeId, NodeEpoch)>>>,
    sbr_register_inflight: &Rc<RefCell<BTreeSet<(NodeId, u16)>>>,
    sbr_rebalance_inflight: &Rc<Cell<bool>>,
    driver_tx: &SharedMailboxTx<RaftDriverCmd>,
    ctx: &Arc<NodeTransportContext<R, D>>,
    runtime: &R,
) {
    let members: Vec<MemberRecord> = ctx.membership.lock().members();
    let member_map: BTreeMap<NodeId, MemberRecord> =
        members.iter().copied().map(|m| (m.node_id, m)).collect();

    if auto_register_members {
        for m in &members {
            if m.node_id == ctx.config.node_id || m.status != MemberStatus::Alive {
                continue;
            }
            let needs_register = match node.state_machine().nodes().get(&m.node_id) {
                None => true,
                Some(info) => {
                    !info.active && info.quarantined_epoch.is_none_or(|q| m.node_epoch > q)
                }
            };
            if needs_register {
                let key = (m.node_id, m.num_shards.max(1));
                if sbr_register_inflight.borrow_mut().insert(key) {
                    let inflight = Rc::clone(sbr_register_inflight);
                    let tx_r = driver_tx.clone();
                    let ctx_r = Arc::clone(ctx);
                    runtime.spawn_local(async move {
                        let _ = propose_via_raft(
                            &tx_r,
                            &ctx_r,
                            TopologyCommand::RegisterNode {
                                node_id: key.0,
                                num_shards: key.1,
                            },
                            Duration::from_secs(3),
                        )
                        .await;
                        inflight.borrow_mut().remove(&key);
                    });
                }
            }
        }
    }

    let static_quorum_ok = match min_static_quorum {
        None => true,
        Some(min_q) => {
            let alive_peers = members
                .iter()
                .filter(|m| m.node_id != ctx.config.node_id && m.status == MemberStatus::Alive)
                .count();
            alive_peers.saturating_add(1) >= min_q
        }
    };

    let raft_stale_window = node
        .config()
        .heartbeat_interval
        .saturating_mul(4)
        .max(Duration::from_millis(100));

    let active_peers: Vec<(NodeId, Option<NodeEpoch>)> = node
        .state_machine()
        .nodes()
        .iter()
        .filter(|&(&nid, info)| nid != ctx.config.node_id && info.active)
        .map(|(&nid, info)| (nid, info.quarantined_epoch))
        .collect();

    for (peer_id, prev_q_epoch) in active_peers {
        let swim_rec = member_map.get(&peer_id).copied();
        let swim_down = swim_rec.is_some_and(|r| {
            matches!(
                r.status,
                MemberStatus::Unreachable | MemberStatus::Quarantined
            )
        });
        let is_voter = node.voters().contains(&peer_id);
        let raft_silent = last_raft_contact
            .get(&peer_id)
            .is_none_or(|&last| now.saturating_duration_since(last) >= raft_stale_window);

        let down_candidate = if is_voter {
            swim_down && raft_silent
        } else {
            swim_down
        };

        if down_candidate {
            let since = *sbr_unreachable_since.entry(peer_id).or_insert(now);
            if static_quorum_ok && now.saturating_duration_since(since) >= stable_after {
                let target_epoch = swim_rec.map(|r| r.node_epoch).unwrap_or_else(|| {
                    NodeEpoch(prev_q_epoch.map_or(1, |e| e.as_u64().saturating_add(1)))
                });
                let key = (peer_id, target_epoch);
                if sbr_quarantine_inflight.borrow_mut().insert(key) {
                    let inflight = Rc::clone(sbr_quarantine_inflight);
                    let tx_q = driver_tx.clone();
                    let ctx_q = Arc::clone(ctx);
                    runtime.spawn_local(async move {
                        let _ = propose_via_raft(
                            &tx_q,
                            &ctx_q,
                            TopologyCommand::QuarantineNode {
                                node_id: key.0,
                                node_epoch: key.1,
                            },
                            Duration::from_secs(3),
                        )
                        .await;
                        inflight.borrow_mut().remove(&key);
                    });
                }
            }
        } else {
            sbr_unreachable_since.remove(&peer_id);
        }
    }

    if auto_rebalance
        && node.state_machine().draining().is_empty()
        && !sbr_rebalance_inflight.get()
        && let Some(&(tablet, to_node, to_shard)) = node.state_machine().plan_rebalance().first()
    {
        sbr_rebalance_inflight.set(true);
        let flag = Rc::clone(sbr_rebalance_inflight);
        let tx_m = driver_tx.clone();
        let ctx_m = Arc::clone(ctx);
        runtime.spawn_local(async move {
            let _ = propose_via_raft(
                &tx_m,
                &ctx_m,
                TopologyCommand::BeginMigration {
                    tablet,
                    to_node,
                    to_shard,
                },
                Duration::from_secs(5),
            )
            .await;
            flag.set(false);
        });
    }
}

async fn drain_stream_and_finish_migration<R: GatedActorRuntime, D: ClusterDriver<R>>(
    migration: TabletMigration,
    ctx: Arc<NodeTransportContext<R, D>>,
    driver_tx: SharedMailboxTx<RaftDriverCmd>,
) {
    ctx.regions.drain_tablet_all_regions(migration.tablet).await;
    let command = match stream_tablet_state_for_migration(migration, &ctx).await {
        Ok(()) => TopologyCommand::CommitMigration {
            tablet: migration.tablet,
            drain_epoch: migration.drain_epoch,
        },
        Err(_) => TopologyCommand::AbortMigration {
            tablet: migration.tablet,
            drain_epoch: migration.drain_epoch,
        },
    };
    let _ = propose_via_raft(&driver_tx, &ctx, command, Duration::from_secs(5)).await;
}

async fn stream_tablet_state_for_migration<R: GatedActorRuntime, D: ClusterDriver<R>>(
    migration: TabletMigration,
    ctx: &Arc<NodeTransportContext<R, D>>,
) -> Result<(), ClusterError> {
    let dispatchers = ctx.regions.all();
    if dispatchers.is_empty() {
        return Ok(());
    }

    let local_transfer = migration.to_node == ctx.config.node_id;
    let initial_cap = ctx
        .config
        .max_frame_bytes
        .saturating_sub(64)
        .clamp(1024, 256 * 1024);

    let mut remote_session: Option<ActiveSession> = None;

    for dispatcher in dispatchers {
        let mut exported_cap = remote_session.as_ref().map_or(initial_cap, |s| {
            s.max_frame_bytes
                .min(ctx.config.max_frame_bytes)
                .saturating_sub(64)
                .clamp(1024, 256 * 1024)
        });
        let mut chunks = dispatcher
            .export_tablet_state(migration.tablet, migration.from_shard, exported_cap)
            .await?;
        if chunks.is_empty() {
            continue;
        }
        if local_transfer {
            for chunk in chunks {
                dispatcher
                    .import_tablet_state_chunk(migration.tablet, migration.to_shard, chunk)
                    .await?;
            }
            continue;
        }

        if remote_session.is_none() {
            let link = ctx.peer_links.get_or_spawn(migration.to_node, 0, ctx);
            let sess = match link.active_session() {
                Some(s) => s,
                None => {
                    let connected = ctx
                        .race_shutdown_timeout(link.wait_connected(), Duration::from_secs(3))
                        .await;
                    if !matches!(connected, Some(Ok(()))) {
                        return Err(ClusterError::Closed);
                    }
                    link.active_session().ok_or(ClusterError::Closed)?
                }
            };
            let peer_cap = sess
                .max_frame_bytes
                .min(ctx.config.max_frame_bytes)
                .saturating_sub(64)
                .clamp(1024, 256 * 1024);
            if peer_cap < exported_cap {
                exported_cap = peer_cap;
                chunks = dispatcher
                    .export_tablet_state(migration.tablet, migration.from_shard, exported_cap)
                    .await?;
            }
            remote_session = Some(sess);
        }

        let sess = remote_session.as_ref().ok_or(ClusterError::Closed)?;
        let transfer_id = ctx.tablet_transfer_acks.next_transfer_id();
        let total = chunks.len();
        for (idx, chunk) in chunks.into_iter().enumerate() {
            let chunk_seq = idx as u32;
            let ack_rx = ctx.tablet_transfer_acks.register(transfer_id, chunk_seq);

            struct TransferAckGuard<'a, R: GatedActorRuntime, D: ClusterDriver<R>> {
                ctx: &'a NodeTransportContext<R, D>,
                transfer_id: CorrelationId,
                chunk_seq: u32,
            }
            impl<R: GatedActorRuntime, D: ClusterDriver<R>> Drop for TransferAckGuard<'_, R, D> {
                fn drop(&mut self) {
                    self.ctx
                        .tablet_transfer_acks
                        .remove(self.transfer_id, self.chunk_seq);
                }
            }
            let _guard = TransferAckGuard {
                ctx: ctx.as_ref(),
                transfer_id,
                chunk_seq,
            };

            let frame = WireFrame::TabletStateChunk {
                transfer_id,
                region_id: dispatcher.region_id(),
                tablet_id: migration.tablet,
                target_shard: migration.to_shard,
                drain_epoch: migration.drain_epoch,
                chunk_seq,
                is_last: idx + 1 == total,
                payload: chunk,
            };
            if !push_control_frame(
                &sess.lane,
                &frame,
                ctx.config.enable_crc32c,
                sess.max_frame_bytes,
                &ctx.stats.frames_sent,
            ) {
                return Err(ClusterError::Closed);
            }

            let ack = ctx
                .race_shutdown_timeout(ack_rx, Duration::from_secs(5))
                .await;
            match ack {
                Some(Ok(true)) => {}
                _ => return Err(ClusterError::Closed),
            }
        }
    }

    Ok(())
}

fn send_raft_frame<R: GatedActorRuntime, D: ClusterDriver<R>>(
    target: NodeId,
    frame: &WireFrame,
    ctx: &Arc<NodeTransportContext<R, D>>,
) {
    if target == ctx.config.node_id {
        return;
    }
    let link = ctx.peer_links.get_or_spawn(target, 0, ctx);
    if let Some(session) = link.active_session() {
        let _ = push_control_frame(
            &session.lane,
            frame,
            ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &ctx.stats.frames_sent,
        );
    }
}
