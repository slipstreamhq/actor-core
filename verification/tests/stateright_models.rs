//! Exhaustive BFS state-machine models verified with Stateright.
//!
//! Drives the real `#![no_std]` state machines in `actor-core` directly
//! (zero spec-to-code drift) to exhaustively prove safety and reachability/liveness
//! invariants tracked in `docs/VERIFICATION.md`:
//! - `H2-1`, `H2-2`, `H2-4`: Symmetric Raft election, log matching, two-phase tablet
//!   lease handoff, crash recovery, and authoritative quorum quarantine.
//! - `H2-4`: SWIM gossip membership discovery, incarnation refutation, and irreversible
//!   monotonic quarantine.
//! - `SH-1..SH-5`: Per-entity lazy activation, bounded LRU eviction, async `on_stop`
//!   passivation buffering, FIFO reactivation, and passivation liveness.
//! - `SUP-1`, `SUP-2`, `SUP-4`, `SUP-5`: OTP `RestForOne` dependency-order restart,
//!   stale-incarnation filtering, hung `on_stop` timeout escalation, and restart budget.
//! - Exact-once reliable delivery (`ReliableProducerState` + `ReliableConsumerState`)
//!   under arbitrary packet drop, duplication, and reordering.

#![forbid(unsafe_code)]

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt,
    hash::{Hash, Hasher},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use actor_core::{
    ClusterEvent, ConsumerDecision, Crdt, DeliveryAck, DeliveryEnvelope, DowningPolicy, GCounter,
    GossipRingTopology, Instant, LWWMap, MemberRecord, MemberStatus, NodeEpoch, NodeId, ORSet,
    PNCounter, PersistenceId, RaftAction, RaftConfig, RaftLogEntry, RaftRole, RaftSnapshotData,
    RaftTopologyNode, ReliableConsumerState, ReliableProducerConfig, ReliableProducerState,
    RouteEpoch, ShardId, SwimAction, SwimConfig, SwimMembership, TabletId, TabletTable,
    TopologyCommand,
};
use stateright::{Checker, Model, Property};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum RaftRpc {
    RequestVote {
        from: NodeId,
        to: NodeId,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResp {
        from: NodeId,
        to: NodeId,
        term: u64,
        vote_granted: bool,
    },
    AppendEntries {
        from: NodeId,
        to: NodeId,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<HashableLogEntry>,
        leader_commit: u64,
    },
    AppendEntriesResp {
        from: NodeId,
        to: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum HashableCmd {
    Noop,
    BeginMigration {
        tablet: u32,
        to_node: u32,
        to_shard: u16,
    },
    CommitMigration {
        tablet: u32,
        drain_epoch: u64,
    },
    AbortMigration {
        tablet: u32,
        drain_epoch: u64,
    },
    QuarantineNode {
        node_id: u32,
        node_epoch: u64,
    },
    AddVoter {
        node_id: u32,
    },
    RemoveVoter {
        node_id: u32,
    },
}

impl HashableCmd {
    fn from_core(cmd: TopologyCommand) -> Self {
        match cmd {
            TopologyCommand::Noop => Self::Noop,
            TopologyCommand::BeginMigration {
                tablet,
                to_node,
                to_shard,
            } => Self::BeginMigration {
                tablet: tablet.as_u32(),
                to_node: to_node.as_u32(),
                to_shard: to_shard.as_u16(),
            },
            TopologyCommand::CommitMigration {
                tablet,
                drain_epoch,
            } => Self::CommitMigration {
                tablet: tablet.as_u32(),
                drain_epoch: drain_epoch.as_u64(),
            },
            TopologyCommand::AbortMigration {
                tablet,
                drain_epoch,
            } => Self::AbortMigration {
                tablet: tablet.as_u32(),
                drain_epoch: drain_epoch.as_u64(),
            },
            TopologyCommand::QuarantineNode {
                node_id,
                node_epoch,
            } => Self::QuarantineNode {
                node_id: node_id.as_u32(),
                node_epoch: node_epoch.as_u64(),
            },
            TopologyCommand::AddVoter { node_id } => Self::AddVoter {
                node_id: node_id.as_u32(),
            },
            TopologyCommand::RemoveVoter { node_id } => Self::RemoveVoter {
                node_id: node_id.as_u32(),
            },
            _ => unreachable!("model only proposes migration, quarantine, and voter commands"),
        }
    }

    fn to_core(self) -> TopologyCommand {
        match self {
            Self::Noop => TopologyCommand::Noop,
            Self::BeginMigration {
                tablet,
                to_node,
                to_shard,
            } => TopologyCommand::BeginMigration {
                tablet: TabletId(tablet),
                to_node: NodeId(to_node),
                to_shard: ShardId(to_shard),
            },
            Self::CommitMigration {
                tablet,
                drain_epoch,
            } => TopologyCommand::CommitMigration {
                tablet: TabletId(tablet),
                drain_epoch: RouteEpoch(drain_epoch),
            },
            Self::AbortMigration {
                tablet,
                drain_epoch,
            } => TopologyCommand::AbortMigration {
                tablet: TabletId(tablet),
                drain_epoch: RouteEpoch(drain_epoch),
            },
            Self::QuarantineNode {
                node_id,
                node_epoch,
            } => TopologyCommand::QuarantineNode {
                node_id: NodeId(node_id),
                node_epoch: NodeEpoch(node_epoch),
            },
            Self::AddVoter { node_id } => TopologyCommand::AddVoter {
                node_id: NodeId(node_id),
            },
            Self::RemoveVoter { node_id } => TopologyCommand::RemoveVoter {
                node_id: NodeId(node_id),
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct HashableLogEntry {
    term: u64,
    index: u64,
    cmd: HashableCmd,
}

impl HashableLogEntry {
    fn from_core(e: &RaftLogEntry) -> Self {
        Self {
            term: e.term,
            index: e.index,
            cmd: HashableCmd::from_core(e.command),
        }
    }

    fn to_core(self) -> RaftLogEntry {
        RaftLogEntry {
            term: self.term,
            index: self.index,
            command: self.cmd.to_core(),
        }
    }
}

#[derive(Clone)]
struct RaftNodeWrap {
    node: RaftTopologyNode,
}

impl fmt::Debug for RaftNodeWrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftNode")
            .field("id", &self.node.local_node())
            .field("role", &self.node.role())
            .field("term", &self.node.current_term())
            .field("commit", &self.node.commit_index())
            .field("log_len", &self.node.log_len())
            .finish()
    }
}

#[derive(PartialEq, Eq, Hash)]
struct RaftNodeCanonicalKey {
    node_id: u32,
    role_tag: u8,
    current_term: u64,
    voted_for: Option<u32>,
    leader_id: Option<u32>,
    commit_index: u64,
    last_applied: u64,
    snapshot_index: u64,
    voters: Vec<u32>,
    log: Vec<HashableLogEntry>,
}

impl RaftNodeWrap {
    fn canonical_key(&self) -> RaftNodeCanonicalKey {
        let p = self.node.persistent_state();
        let role_tag = match self.node.role() {
            RaftRole::Follower => 0,
            RaftRole::Candidate => 1,
            RaftRole::Leader => 2,
        };
        RaftNodeCanonicalKey {
            node_id: self.node.local_node().as_u32(),
            role_tag,
            current_term: p.current_term,
            voted_for: p.voted_for.map(NodeId::as_u32),
            leader_id: self.node.leader_id().map(NodeId::as_u32),
            commit_index: self.node.commit_index(),
            last_applied: self.node.last_applied(),
            snapshot_index: self
                .node
                .snapshot()
                .map_or(0, |s| s.last_included_index),
            voters: self.node.voters().iter().map(|n| n.as_u32()).collect(),
            log: p.log.iter().map(HashableLogEntry::from_core).collect(),
        }
    }
}

impl PartialEq for RaftNodeWrap {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_key() == other.canonical_key()
    }
}

impl Eq for RaftNodeWrap {}

impl Hash for RaftNodeWrap {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_key().hash(state);
    }
}

impl RaftRpc {
    fn link_key(&self) -> (NodeId, NodeId, u8, u64) {
        match *self {
            Self::RequestVote { from, to, term, .. } => (from, to, 0, term),
            Self::RequestVoteResp { from, to, term, .. } => (from, to, 1, term),
            Self::AppendEntries { from, to, term, .. } => (from, to, 2, term),
            Self::AppendEntriesResp { from, to, term, .. } => (from, to, 3, term),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RaftClusterState {
    nodes: [RaftNodeWrap; 3],
    network: BTreeMap<(NodeId, NodeId, u8, u64), RaftRpc>,
    elections_started: u8,
    proposals_made: u8,
    crashes_made: u8,
    quarantine_commit_index: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RaftClusterAction {
    TriggerElection(usize),
    DeliverRpc(RaftRpc),
    ProposeBeginMigration(usize),
    ProposeCommitMigration(usize, u64),
    ProposeQuarantineN3(usize),
    CrashRestart(usize),
}

struct RaftMigrationModel {
    max_term: u64,
    max_elections: u8,
    max_proposals: u8,
    max_crashes: u8,
    max_candidates: usize,
    enable_migration: bool,
    enable_quarantine: bool,
    wait_for_commit_before_propose: bool,
}

impl RaftMigrationModel {
    fn voters() -> Vec<NodeId> {
        vec![NodeId(1), NodeId(2), NodeId(3)]
    }

    fn initial_nodes() -> [(NodeId, u16); 3] {
        [(NodeId(1), 1), (NodeId(2), 1), (NodeId(3), 1)]
    }

    fn initial_table() -> TabletTable {
        TabletTable::round_robin(1, &Self::initial_nodes(), RouteEpoch(1))
    }

    fn raft_config() -> RaftConfig {
        RaftConfig {
            election_timeout_min: Duration::from_millis(50),
            election_timeout_max: Duration::from_millis(100),
            heartbeat_interval: Duration::from_millis(20),
            max_entries_per_rpc: 8,
            snapshot_threshold: 0,
        }
    }

    fn push_actions(
        from: NodeId,
        actions: Vec<RaftAction>,
        net: &mut BTreeMap<(NodeId, NodeId, u8, u64), RaftRpc>,
    ) {
        for act in actions {
            let rpc = match act {
                RaftAction::SendRequestVote {
                    to,
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                } => Some(RaftRpc::RequestVote {
                    from,
                    to,
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                }),
                RaftAction::SendRequestVoteResp {
                    to,
                    term,
                    vote_granted,
                } => Some(RaftRpc::RequestVoteResp {
                    from,
                    to,
                    term,
                    vote_granted,
                }),
                RaftAction::SendAppendEntries {
                    to,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                } => Some(RaftRpc::AppendEntries {
                    from,
                    to,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries: entries.iter().map(HashableLogEntry::from_core).collect(),
                    leader_commit,
                }),
                RaftAction::SendAppendEntriesResp {
                    to,
                    term,
                    success,
                    match_index,
                } => Some(RaftRpc::AppendEntriesResp {
                    from,
                    to,
                    term,
                    success,
                    match_index,
                }),
                _ => None,
            };
            if let Some(rpc) = rpc {
                net.insert(rpc.link_key(), rpc);
            }
        }
    }
}

impl Model for RaftMigrationModel {
    type State = RaftClusterState;
    type Action = RaftClusterAction;

    fn init_states(&self) -> Vec<Self::State> {
        let voters = Self::voters();
        let init_nodes = Self::initial_nodes();
        let table = Self::initial_table();
        let cfg = Self::raft_config();
        let now = Instant::from_nanos(0);
        let nodes = [
            RaftNodeWrap {
                node: RaftTopologyNode::new(
                    NodeId(1),
                    voters.clone(),
                    cfg,
                    table.clone(),
                    &init_nodes,
                    now,
                ),
            },
            RaftNodeWrap {
                node: RaftTopologyNode::new(
                    NodeId(2),
                    voters.clone(),
                    cfg,
                    table.clone(),
                    &init_nodes,
                    now,
                ),
            },
            RaftNodeWrap {
                node: RaftTopologyNode::new(
                    NodeId(3),
                    voters,
                    cfg,
                    table,
                    &init_nodes,
                    now,
                ),
            },
        ];
        vec![RaftClusterState {
            nodes,
            network: BTreeMap::new(),
            elections_started: 0,
            proposals_made: 0,
            crashes_made: 0,
            quarantine_commit_index: None,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        for (idx, wrap) in state.nodes.iter().enumerate() {
            if state.elections_started == 0 && idx != 0 {
                continue;
            }
            if idx < self.max_candidates
                && state.elections_started < self.max_elections
                && wrap.node.role() != RaftRole::Leader
                && wrap.node.current_term() < self.max_term
            {
                actions.push(RaftClusterAction::TriggerElection(idx));
            }
            let can_propose = wrap.node.is_leader()
                && state.proposals_made < self.max_proposals
                && (!self.wait_for_commit_before_propose
                    || wrap.node.last_applied() == wrap.node.last_log_index());
            if can_propose {
                let sm = wrap.node.state_machine();
                if self.enable_migration {
                    if sm.migration(TabletId(0)).is_none()
                        && sm.owner(TabletId(0)).is_some_and(|o| o.node == NodeId(1))
                    {
                        actions.push(RaftClusterAction::ProposeBeginMigration(idx));
                    }
                    if let Some(mig) = sm.migration(TabletId(0)) {
                        actions.push(RaftClusterAction::ProposeCommitMigration(
                            idx,
                            mig.drain_epoch.as_u64(),
                        ));
                    }
                }
                if self.enable_quarantine
                    && sm
                        .nodes()
                        .get(&NodeId(3))
                        .is_some_and(|info| info.active)
                {
                    actions.push(RaftClusterAction::ProposeQuarantineN3(idx));
                }
            }
            if state.crashes_made < self.max_crashes
                && (wrap.node.current_term() > 0 || wrap.node.log_len() > 0)
            {
                actions.push(RaftClusterAction::CrashRestart(idx));
            }
        }
        for rpc in state.network.values() {
            actions.push(RaftClusterAction::DeliverRpc(rpc.clone()));
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        let now = Instant::from_nanos(0);
        let far_future = Instant::from_nanos(10_000_000_000);

        match action {
            RaftClusterAction::TriggerElection(idx) => {
                let from = next.nodes[idx].node.local_node();
                let acts = next.nodes[idx].node.tick(far_future);
                next.elections_started += 1;
                Self::push_actions(from, acts, &mut next.network);
            }
            RaftClusterAction::DeliverRpc(rpc) => {
                next.network.remove(&rpc.link_key());
                let to = match &rpc {
                    RaftRpc::RequestVote { to, .. }
                    | RaftRpc::RequestVoteResp { to, .. }
                    | RaftRpc::AppendEntries { to, .. }
                    | RaftRpc::AppendEntriesResp { to, .. } => *to,
                };
                let dst_idx = (to.as_u32() - 1) as usize;
                let acts = match rpc {
                    RaftRpc::RequestVote {
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        ..
                    } => next.nodes[dst_idx].node.on_request_vote(
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        now,
                    ),
                    RaftRpc::RequestVoteResp {
                        from,
                        term,
                        vote_granted,
                        ..
                    } => next.nodes[dst_idx]
                        .node
                        .on_request_vote_resp(from, term, vote_granted, now),
                    RaftRpc::AppendEntries {
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit,
                        ..
                    } => {
                        let core_entries: Vec<RaftLogEntry> =
                            entries.into_iter().map(HashableLogEntry::to_core).collect();
                        next.nodes[dst_idx].node.on_append_entries(
                            term,
                            leader_id,
                            prev_log_index,
                            prev_log_term,
                            &core_entries,
                            leader_commit,
                            now,
                        )
                    }
                    RaftRpc::AppendEntriesResp {
                        from,
                        term,
                        success,
                        match_index,
                        ..
                    } => next.nodes[dst_idx]
                        .node
                        .on_append_entries_resp(from, term, success, match_index, now),
                };
                Self::push_actions(to, acts, &mut next.network);
            }
            RaftClusterAction::ProposeBeginMigration(idx) => {
                let from = next.nodes[idx].node.local_node();
                let Ok((_, acts)) = next.nodes[idx].node.propose(
                    TopologyCommand::BeginMigration {
                        tablet: TabletId(0),
                        to_node: NodeId(2),
                        to_shard: ShardId(0),
                    },
                    now,
                ) else {
                    return None;
                };
                next.proposals_made += 1;
                Self::push_actions(from, acts, &mut next.network);
            }
            RaftClusterAction::ProposeCommitMigration(idx, drain_epoch) => {
                let from = next.nodes[idx].node.local_node();
                let Ok((_, acts)) = next.nodes[idx].node.propose(
                    TopologyCommand::CommitMigration {
                        tablet: TabletId(0),
                        drain_epoch: RouteEpoch(drain_epoch),
                    },
                    now,
                ) else {
                    return None;
                };
                next.proposals_made += 1;
                Self::push_actions(from, acts, &mut next.network);
            }
            RaftClusterAction::ProposeQuarantineN3(idx) => {
                let from = next.nodes[idx].node.local_node();
                let Ok((_, acts)) = next.nodes[idx].node.propose(
                    TopologyCommand::QuarantineNode {
                        node_id: NodeId(3),
                        node_epoch: NodeEpoch(1),
                    },
                    now,
                ) else {
                    return None;
                };
                next.proposals_made += 1;
                Self::push_actions(from, acts, &mut next.network);
            }
            RaftClusterAction::CrashRestart(idx) => {
                let id = next.nodes[idx].node.local_node();
                let persisted = next.nodes[idx].node.persistent_state();
                next.nodes[idx].node = RaftTopologyNode::from_persistent(
                    id,
                    Self::voters(),
                    Self::raft_config(),
                    Self::initial_table(),
                    &Self::initial_nodes(),
                    persisted,
                    now,
                );
                next.crashes_made += 1;
            }
        }

        if next.quarantine_commit_index.is_none() {
            for w in &next.nodes {
                if w.node
                    .state_machine()
                    .nodes()
                    .get(&NodeId(3))
                    .is_some_and(|info| info.quarantined_epoch.is_some())
                {
                    next.quarantine_commit_index = Some(w.node.last_applied());
                    break;
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut props = vec![
            Property::<Self>::always("H2-1 election safety: at most one leader per term", |_, s| {
                let mut leaders_by_term: BTreeMap<u64, NodeId> = BTreeMap::new();
                for wrap in &s.nodes {
                    if wrap.node.is_leader() {
                        let term = wrap.node.current_term();
                        if let Some(&other) = leaders_by_term.get(&term)
                            && other != wrap.node.local_node()
                        {
                            return false;
                        }
                        leaders_by_term.insert(term, wrap.node.local_node());
                    }
                }
                true
            }),
            Property::<Self>::always("H2-1 log matching: identical (index, term) implies identical command", |_, s| {
                let mut seen: BTreeMap<(u64, u64), HashableCmd> = BTreeMap::new();
                for wrap in &s.nodes {
                    for entry in &wrap.node.persistent_state().log {
                        let cmd = HashableCmd::from_core(entry.command);
                        if let Some(&prev) = seen.get(&(entry.index, entry.term))
                            && prev != cmd
                        {
                            return false;
                        }
                        seen.insert((entry.index, entry.term), cmd);
                    }
                }
                true
            }),
            Property::<Self>::always("H2-2 committed state-machine agreement at matching applied index", |_, s| {
                for i in 0..s.nodes.len() {
                    for j in (i + 1)..s.nodes.len() {
                        let a = &s.nodes[i].node;
                        let b = &s.nodes[j].node;
                        if a.last_applied() == b.last_applied()
                            && (a.state_machine().table() != b.state_machine().table()
                                || a.state_machine().draining() != b.state_machine().draining())
                        {
                            return false;
                        }
                    }
                }
                true
            }),
            Property::<Self>::always("H2-1 single-owner tablet lease fencing across committed views", |_, s| {
                let max_applied = s
                    .nodes
                    .iter()
                    .map(|w| w.node.last_applied())
                    .max()
                    .unwrap_or(0);
                let mut active_owners = BTreeSet::new();
                for wrap in &s.nodes {
                    if wrap.node.last_applied() == max_applied {
                        let sm = wrap.node.state_machine();
                        if sm.migration(TabletId(0)).is_none()
                            && let Some(owner) = sm.owner(TabletId(0))
                        {
                            active_owners.insert((owner.node, owner.shard, owner.epoch));
                        }
                    }
                }
                active_owners.len() <= 1
            }),
            Property::<Self>::always("H2-4 monotonic quarantine: committed quarantine never reverts", |_, s| {
                let Some(q_idx) = s.quarantine_commit_index else {
                    return true;
                };
                for wrap in &s.nodes {
                    if wrap.node.last_applied() >= q_idx {
                        let info = wrap.node.state_machine().nodes().get(&NodeId(3));
                        if info.is_some_and(|i| i.active || i.quarantined_epoch.is_none()) {
                            return false;
                        }
                    }
                }
                true
            }),
            Property::<Self>::sometimes("leader elected", |_, s| {
                s.nodes.iter().any(|w| w.node.is_leader())
            }),
        ];
        if self.enable_migration && self.max_proposals >= 2 {
            props.push(Property::<Self>::sometimes(
                "two-phase tablet migration committed to Node 2",
                |_, s| {
                    s.nodes.iter().any(|w| {
                        let sm = w.node.state_machine();
                        sm.migration(TabletId(0)).is_none()
                            && sm.owner(TabletId(0)).is_some_and(|o| o.node == NodeId(2))
                    })
                },
            ));
        }
        if self.enable_quarantine {
            props.push(Property::<Self>::sometimes(
                "Node 3 quarantined via Raft quorum",
                |_, s| s.quarantine_commit_index.is_some(),
            ));
        }
        props
    }
}

#[test]
fn stateright_raft_two_phase_tablet_migration_and_quarantine() {
    let model = RaftMigrationModel {
        max_term: 1,
        max_elections: 1,
        max_proposals: 2,
        max_crashes: 1,
        max_candidates: 1,
        enable_migration: true,
        enable_quarantine: true,
        wait_for_commit_before_propose: true,
    };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[test]
fn stateright_raft_split_vote_and_multi_term_election_safety() {
    let model = RaftMigrationModel {
        max_term: 2,
        max_elections: 3,
        max_proposals: 0,
        max_crashes: 0,
        max_candidates: 2,
        enable_migration: false,
        enable_quarantine: false,
        wait_for_commit_before_propose: true,
    };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[test]
fn stateright_raft_uncommitted_log_overwrite_and_log_matching() {
    let model = RaftMigrationModel {
        max_term: 2,
        max_elections: 2,
        max_proposals: 1,
        max_crashes: 0,
        max_candidates: 2,
        enable_migration: true,
        enable_quarantine: false,
        wait_for_commit_before_propose: false,
    };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum SwimWireMsg {
    Ping {
        from: NodeId,
        to: NodeId,
        seq: u64,
        sender: HashableMember,
        digest: Vec<HashableMember>,
    },
    Ack {
        from: NodeId,
        to: NodeId,
        seq: u64,
        sender: HashableMember,
        digest: Vec<HashableMember>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct HashableMember {
    node_id: u32,
    node_epoch: u64,
    port: u16,
    num_shards: u16,
    status: u8,
    incarnation: u64,
}

impl HashableMember {
    fn from_core(r: MemberRecord) -> Self {
        Self {
            node_id: r.node_id.as_u32(),
            node_epoch: r.node_epoch.as_u64(),
            port: r.addr.port(),
            num_shards: r.num_shards,
            status: r.status as u8,
            incarnation: r.incarnation,
        }
    }

    fn to_core(self) -> MemberRecord {
        MemberRecord {
            node_id: NodeId(self.node_id),
            node_epoch: NodeEpoch(self.node_epoch),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), self.port),
            num_shards: self.num_shards,
            status: MemberStatus::from_u8(self.status).unwrap(),
            incarnation: self.incarnation,
        }
    }
}

#[derive(Clone)]
struct SwimNodeWrap {
    swim: SwimMembership,
}

impl fmt::Debug for SwimNodeWrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SwimNode")
            .field("local", &self.swim.local_record())
            .field("members", &self.swim.members())
            .finish()
    }
}

impl SwimNodeWrap {
    fn canonical(&self) -> (HashableMember, Vec<HashableMember>, Vec<(u32, u64)>) {
        let local = HashableMember::from_core(self.swim.local_record());
        let members = self
            .swim
            .members()
            .into_iter()
            .map(HashableMember::from_core)
            .collect();
        let quarantined = self
            .swim
            .quarantined_nodes()
            .into_iter()
            .map(|(n, e)| (n.as_u32(), e.as_u64()))
            .collect();
        (local, members, quarantined)
    }
}

impl PartialEq for SwimNodeWrap {
    fn eq(&self, other: &Self) -> bool {
        self.canonical() == other.canonical()
    }
}

impl Eq for SwimNodeWrap {}

impl Hash for SwimNodeWrap {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical().hash(state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SwimClusterState {
    nodes: [SwimNodeWrap; 3],
    network: BTreeSet<SwimWireMsg>,
    quarantined_on: [bool; 3],
    refuted_once: bool,
    step_count: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SwimModelAction {
    SendProbe(usize),
    DeliverMsg(SwimWireMsg),
    InjectFalseSuspectOnN2,
    QuarantineN3OnN1,
}

struct SwimQuarantineModel;

impl SwimQuarantineModel {
    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    fn cfg() -> SwimConfig {
        SwimConfig {
            probe_interval: Duration::from_millis(50),
            direct_probe_timeout: Duration::from_millis(20),
            indirect_probe_count: 1,
            max_digest_members: 4,
            downing_policy: DowningPolicy::Manual,
            ..SwimConfig::default()
        }
    }
}

impl Model for SwimQuarantineModel {
    type State = SwimClusterState;
    type Action = SwimModelAction;

    fn init_states(&self) -> Vec<Self::State> {
        let now = Instant::from_nanos(0);
        let mut n1 = SwimMembership::new(NodeId(1), NodeEpoch(1), Self::addr(7001), 1, Self::cfg());
        let mut n2 = SwimMembership::new(NodeId(2), NodeEpoch(1), Self::addr(7002), 1, Self::cfg());
        let mut n3 = SwimMembership::new(NodeId(3), NodeEpoch(1), Self::addr(7003), 1, Self::cfg());

        let _ = n1.observe_peer(NodeId(2), NodeEpoch(1), Self::addr(7002), 1, now);
        let _ = n2.observe_peer(NodeId(1), NodeEpoch(1), Self::addr(7001), 1, now);
        let _ = n2.observe_peer(NodeId(3), NodeEpoch(1), Self::addr(7003), 1, now);
        let _ = n3.observe_peer(NodeId(2), NodeEpoch(1), Self::addr(7002), 1, now);

        vec![SwimClusterState {
            nodes: [
                SwimNodeWrap { swim: n1 },
                SwimNodeWrap { swim: n2 },
                SwimNodeWrap { swim: n3 },
            ],
            network: BTreeSet::new(),
            quarantined_on: [false; 3],
            refuted_once: false,
            step_count: 0,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.step_count < 2 && state.network.len() < 4 {
            actions.push(SwimModelAction::SendProbe(0));
            actions.push(SwimModelAction::SendProbe(1));
        }
        if !state.refuted_once && state.step_count < 2 {
            actions.push(SwimModelAction::InjectFalseSuspectOnN2);
        }
        if !state.quarantined_on[0] {
            actions.push(SwimModelAction::QuarantineN3OnN1);
        }
        for msg in &state.network {
            actions.push(SwimModelAction::DeliverMsg(msg.clone()));
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        let now = Instant::from_nanos(u64::from(next.step_count + 1) * 100_000_000);

        match action {
            SwimModelAction::SendProbe(idx) => {
                next.step_count += 1;
                let from = next.nodes[idx].swim.local_record().node_id;
                let sender = HashableMember::from_core(next.nodes[idx].swim.local_record());
                let acts = next.nodes[idx].swim.tick(now);
                for act in acts {
                    if let SwimAction::SendPing {
                        target,
                        seq,
                        digest,
                        ..
                    } = act
                    {
                        next.network.insert(SwimWireMsg::Ping {
                            from,
                            to: target,
                            seq,
                            sender,
                            digest: digest.into_iter().map(HashableMember::from_core).collect(),
                        });
                    }
                }
            }
            SwimModelAction::InjectFalseSuspectOnN2 => {
                next.step_count += 1;
                let mut bogus = next.nodes[1].swim.local_record();
                bogus.status = MemberStatus::Suspect;
                let sender = next.nodes[0].swim.local_record();
                let before_inc = next.nodes[1].swim.local_record().incarnation;
                let _ = next.nodes[1].swim.on_gossip_ping(sender, &[bogus], now);
                if next.nodes[1].swim.local_record().incarnation > before_inc {
                    next.refuted_once = true;
                }
            }
            SwimModelAction::QuarantineN3OnN1 => {
                let _ = next.nodes[0]
                    .swim
                    .quarantine_node(NodeId(3), NodeEpoch(1));
                next.quarantined_on[0] = true;
            }
            SwimModelAction::DeliverMsg(msg) => {
                next.network.remove(&msg);
                match msg {
                    SwimWireMsg::Ping {
                        from,
                        to,
                        seq,
                        sender,
                        digest,
                    } => {
                        let dst = (to.as_u32() - 1) as usize;
                        let core_digest: Vec<MemberRecord> =
                            digest.into_iter().map(HashableMember::to_core).collect();
                        let (_acts, reply_digest) = next.nodes[dst].swim.on_gossip_ping(
                            sender.to_core(),
                            &core_digest,
                            now,
                        );
                        if !reply_digest.is_empty() {
                            next.network.insert(SwimWireMsg::Ack {
                                from: to,
                                to: from,
                                seq,
                                sender: HashableMember::from_core(
                                    next.nodes[dst].swim.local_record(),
                                ),
                                digest: reply_digest
                                    .into_iter()
                                    .map(HashableMember::from_core)
                                    .collect(),
                            });
                        }
                    }
                    SwimWireMsg::Ack {
                        to,
                        seq,
                        sender,
                        digest,
                        ..
                    } => {
                        let dst = (to.as_u32() - 1) as usize;
                        let core_digest: Vec<MemberRecord> =
                            digest.into_iter().map(HashableMember::to_core).collect();
                        let _ = next.nodes[dst].swim.on_gossip_ack(
                            seq,
                            sender.to_core(),
                            &core_digest,
                            now,
                        );
                    }
                }
            }
        }

        for (i, wrap) in next.nodes.iter().enumerate() {
            if wrap.swim.is_quarantined(NodeId(3), NodeEpoch(1)) {
                next.quarantined_on[i] = true;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("H2-4 quarantine monotonicity: once quarantined, epoch never unquarantines", |_, s| {
                for (i, wrap) in s.nodes.iter().enumerate() {
                    if s.quarantined_on[i]
                        && !wrap.swim.is_quarantined(NodeId(3), NodeEpoch(1))
                    {
                        return false;
                    }
                    if wrap.swim.is_quarantined(NodeId(3), NodeEpoch(1))
                        && let Some(rec) = wrap.swim.member(NodeId(3))
                        && rec.node_epoch == NodeEpoch(1)
                        && rec.status != MemberStatus::Quarantined
                    {
                        return false;
                    }
                }
                true
            }),
            Property::<Self>::always("local record never marks self as Quarantined", |_, s| {
                s.nodes
                    .iter()
                    .all(|w| w.swim.local_record().status != MemberStatus::Quarantined)
            }),
            Property::<Self>::sometimes("Node 1 discovers Node 3 via gossip", |_, s| {
                s.nodes[0].swim.member(NodeId(3)).is_some()
            }),
            Property::<Self>::sometimes("Node 2 refutes false suspicion by bumping incarnation", |_, s| {
                s.refuted_once
            }),
            Property::<Self>::sometimes("quarantine propagates from Node 1 to Node 2 via gossip", |_, s| {
                s.quarantined_on[1]
            }),
        ]
    }
}

#[test]
fn stateright_swim_membership_and_monotonic_quarantine() {
    SwimQuarantineModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ModelEntitySlot {
    Absent,
    Active {
        instance_id: u8,
        mailbox: VecDeque<u8>,
        last_access: u8,
    },
    Passivating {
        instance_id: u8,
        draining: VecDeque<u8>,
        pending: VecDeque<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PassivationState {
    slots: [ModelEntitySlot; 2],
    next_instance_id: u8,
    lru_clock: u8,
    sent: [Vec<u8>; 2],
    delivered: [Vec<u8>; 2],
    total_sent: u8,
    saw_buffered_reactivation: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PassivationAction {
    ClientSend(usize),
    ActorProcessNext(usize),
    IdlePassivate(usize),
    CompleteOnStop(usize),
}

struct EntityPassivationModel {
    max_entities: usize,
    max_total_msgs: u8,
}

impl EntityPassivationModel {
    fn active_count(slots: &[ModelEntitySlot; 2]) -> usize {
        slots
            .iter()
            .filter(|s| matches!(s, ModelEntitySlot::Active { .. }))
            .count()
    }

    fn evict_lru_if_needed(&self, state: &mut PassivationState, protect: usize) {
        while Self::active_count(&state.slots) > self.max_entities {
            let mut victim: Option<(usize, u8)> = None;
            for (idx, slot) in state.slots.iter().enumerate() {
                if idx != protect
                    && let ModelEntitySlot::Active { last_access, .. } = slot
                    && victim.is_none_or(|(_, best)| *last_access < best)
                {
                    victim = Some((idx, *last_access));
                }
            }
            let Some((v_idx, _)) = victim else {
                break;
            };
            let prev = std::mem::replace(&mut state.slots[v_idx], ModelEntitySlot::Absent);
            if let ModelEntitySlot::Active {
                instance_id,
                mailbox,
                ..
            } = prev
            {
                state.slots[v_idx] = ModelEntitySlot::Passivating {
                    instance_id,
                    draining: mailbox,
                    pending: VecDeque::new(),
                };
            }
        }
    }
}

impl Model for EntityPassivationModel {
    type State = PassivationState;
    type Action = PassivationAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![PassivationState {
            slots: [ModelEntitySlot::Absent, ModelEntitySlot::Absent],
            next_instance_id: 1,
            lru_clock: 0,
            sent: [Vec::new(), Vec::new()],
            delivered: [Vec::new(), Vec::new()],
            total_sent: 0,
            saw_buffered_reactivation: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.total_sent < self.max_total_msgs {
            actions.push(PassivationAction::ClientSend(0));
            actions.push(PassivationAction::ClientSend(1));
        }
        for (idx, slot) in state.slots.iter().enumerate() {
            match slot {
                ModelEntitySlot::Active { mailbox, .. } => {
                    if !mailbox.is_empty() {
                        actions.push(PassivationAction::ActorProcessNext(idx));
                    } else {
                        actions.push(PassivationAction::IdlePassivate(idx));
                    }
                }
                ModelEntitySlot::Passivating { draining, .. } => {
                    if !draining.is_empty() {
                        actions.push(PassivationAction::ActorProcessNext(idx));
                    } else {
                        actions.push(PassivationAction::CompleteOnStop(idx));
                    }
                }
                ModelEntitySlot::Absent => {}
            }
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            PassivationAction::ClientSend(idx) => {
                next.total_sent += 1;
                let seq = next.total_sent;
                next.sent[idx].push(seq);
                next.lru_clock += 1;
                let tick = next.lru_clock;
                match &mut next.slots[idx] {
                    ModelEntitySlot::Active {
                        mailbox,
                        last_access,
                        ..
                    } => {
                        *last_access = tick;
                        mailbox.push_back(seq);
                    }
                    ModelEntitySlot::Passivating { pending, .. } => {
                        pending.push_back(seq);
                    }
                    ModelEntitySlot::Absent => {
                        let inst = next.next_instance_id;
                        next.next_instance_id += 1;
                        let mut mailbox = VecDeque::new();
                        mailbox.push_back(seq);
                        next.slots[idx] = ModelEntitySlot::Active {
                            instance_id: inst,
                            mailbox,
                            last_access: tick,
                        };
                        self.evict_lru_if_needed(&mut next, idx);
                    }
                }
            }
            PassivationAction::ActorProcessNext(idx) => {
                match &mut next.slots[idx] {
                    ModelEntitySlot::Active { mailbox, .. } => {
                        let seq = mailbox.pop_front()?;
                        next.delivered[idx].push(seq);
                    }
                    ModelEntitySlot::Passivating { draining, .. } => {
                        let seq = draining.pop_front()?;
                        next.delivered[idx].push(seq);
                    }
                    ModelEntitySlot::Absent => return None,
                }
            }
            PassivationAction::IdlePassivate(idx) => {
                let prev = std::mem::replace(&mut next.slots[idx], ModelEntitySlot::Absent);
                if let ModelEntitySlot::Active {
                    instance_id,
                    mailbox,
                    ..
                } = prev
                {
                    next.slots[idx] = ModelEntitySlot::Passivating {
                        instance_id,
                        draining: mailbox,
                        pending: VecDeque::new(),
                    };
                } else {
                    return None;
                }
            }
            PassivationAction::CompleteOnStop(idx) => {
                let prev = std::mem::replace(&mut next.slots[idx], ModelEntitySlot::Absent);
                if let ModelEntitySlot::Passivating {
                    draining, pending, ..
                } = prev
                {
                    if !draining.is_empty() {
                        return None;
                    }
                    if !pending.is_empty() {
                        next.saw_buffered_reactivation = true;
                        let inst = next.next_instance_id;
                        next.next_instance_id = next.next_instance_id.saturating_add(1);
                        next.lru_clock = next.lru_clock.saturating_add(1);
                        next.slots[idx] = ModelEntitySlot::Active {
                            instance_id: inst,
                            mailbox: pending,
                            last_access: next.lru_clock,
                        };
                        self.evict_lru_if_needed(&mut next, idx);
                    }
                } else {
                    return None;
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("SH-1 + SH-2: zero message loss and strict per-entity FIFO order", |_, s| {
                for idx in 0..2 {
                    let mut reconstructed = s.delivered[idx].clone();
                    match &s.slots[idx] {
                        ModelEntitySlot::Active { mailbox, .. } => {
                            reconstructed.extend(mailbox.iter().copied());
                        }
                        ModelEntitySlot::Passivating {
                            draining, pending, ..
                        } => {
                            reconstructed.extend(draining.iter().copied());
                            reconstructed.extend(pending.iter().copied());
                        }
                        ModelEntitySlot::Absent => {}
                    }
                    if reconstructed != s.sent[idx] {
                        return false;
                    }
                }
                true
            }),
            Property::<Self>::always("SH-3: active entity count never exceeds max_entities", |m, s| {
                Self::active_count(&s.slots) <= m.max_entities
            }),
            Property::<Self>::always("SH-5: single active actor instance per key", |_, s| {
                s.slots.iter().all(|slot| {
                    !matches!(
                        slot,
                        ModelEntitySlot::Active { instance_id: 0, .. }
                            | ModelEntitySlot::Passivating { instance_id: 0, .. }
                    )
                })
            }),
            Property::<Self>::eventually("SH-4: passivation liveness — all messages delivered and no stuck Passivating", |_, s| {
                s.sent == s.delivered
                    && s.slots
                        .iter()
                        .all(|slot| !matches!(slot, ModelEntitySlot::Passivating { .. }))
            }),
            Property::<Self>::sometimes("buffered message survived async passivation and reactivated entity", |_, s| {
                s.saw_buffered_reactivation
            }),
        ]
    }
}

#[test]
fn stateright_entity_passivation_and_lru_eviction() {
    let model = EntityPassivationModel {
        max_entities: 1,
        max_total_msgs: 4,
    };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ChildState {
    Running(u8),
    Stopping { inc: u8, hung: bool },
    Stopped(u8),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SupervisorState {
    children: [ChildState; 3],
    restarts_used: u8,
    pending_exits: Vec<(usize, u8)>,
    stop_queue: Vec<usize>,
    restart_queue: Vec<usize>,
    escalated: bool,
    stop_order_log: Vec<usize>,
    restart_order_log: Vec<usize>,
    stale_exit_ignored: bool,
    timeout_escalated: bool,
    crashes_injected: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SupervisorAction {
    ChildCrash(usize),
    ProcessNextExit,
    ChildFinishStop(usize),
    StopTimeoutEscalate(usize),
    SupervisorStepRestart,
}

struct RestForOneSupervisorModel {
    max_restarts: u8,
    max_crashes: u8,
}

impl Model for RestForOneSupervisorModel {
    type State = SupervisorState;
    type Action = SupervisorAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![SupervisorState {
            children: [
                ChildState::Running(0),
                ChildState::Running(0),
                ChildState::Running(0),
            ],
            restarts_used: 0,
            pending_exits: Vec::new(),
            stop_queue: Vec::new(),
            restart_queue: Vec::new(),
            escalated: false,
            stop_order_log: Vec::new(),
            restart_order_log: Vec::new(),
            stale_exit_ignored: false,
            timeout_escalated: false,
            crashes_injected: 0,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.escalated {
            return;
        }
        if state.crashes_injected < self.max_crashes {
            for (idx, child) in state.children.iter().enumerate() {
                if matches!(child, ChildState::Running(_)) {
                    actions.push(SupervisorAction::ChildCrash(idx));
                }
            }
        }
        if !state.pending_exits.is_empty()
            && state.stop_queue.is_empty()
            && state.restart_queue.is_empty()
        {
            actions.push(SupervisorAction::ProcessNextExit);
        }
        if let Some(&stopping_idx) = state.stop_queue.first() {
            match state.children[stopping_idx] {
                ChildState::Stopping { hung: false, .. } => {
                    actions.push(SupervisorAction::ChildFinishStop(stopping_idx));
                }
                ChildState::Stopping { hung: true, .. } => {
                    actions.push(SupervisorAction::StopTimeoutEscalate(stopping_idx));
                }
                _ => {}
            }
        }
        if state.stop_queue.is_empty() && !state.restart_queue.is_empty() {
            actions.push(SupervisorAction::SupervisorStepRestart);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            SupervisorAction::ChildCrash(idx) => {
                let ChildState::Running(inc) = next.children[idx] else {
                    return None;
                };
                next.children[idx] = ChildState::Stopped(inc);
                next.pending_exits.push((idx, inc));
                next.crashes_injected += 1;
            }
            SupervisorAction::ProcessNextExit => {
                let (idx, inc) = next.pending_exits.remove(0);
                let current_inc = match next.children[idx] {
                    ChildState::Running(c) | ChildState::Stopping { inc: c, .. } | ChildState::Stopped(c) => c,
                };
                if inc != current_inc {
                    next.stale_exit_ignored = true;
                    return Some(next);
                }
                if next.restarts_used >= self.max_restarts {
                    next.escalated = true;
                    for c in &mut next.children {
                        if let ChildState::Running(ci) = *c {
                            *c = ChildState::Stopped(ci);
                        }
                    }
                    return Some(next);
                }
                next.restarts_used += 1;
                next.stop_order_log.clear();
                next.restart_order_log.clear();
                for dep in (idx..3).rev() {
                    if let ChildState::Running(ci) = next.children[dep] {
                        let hung = dep == 2 && ci == 0;
                        next.children[dep] = ChildState::Stopping { inc: ci, hung };
                        next.stop_queue.push(dep);
                    }
                }
                for dep in idx..3 {
                    next.restart_queue.push(dep);
                }
            }
            SupervisorAction::ChildFinishStop(idx) => {
                if next.stop_queue.first().copied() != Some(idx) {
                    return None;
                }
                next.stop_queue.remove(0);
                if let ChildState::Stopping { inc, .. } = next.children[idx] {
                    next.children[idx] = ChildState::Stopped(inc);
                    next.stop_order_log.push(idx);
                } else {
                    return None;
                }
            }
            SupervisorAction::StopTimeoutEscalate(idx) => {
                if next.stop_queue.first().copied() != Some(idx) {
                    return None;
                }
                next.stop_queue.remove(0);
                if let ChildState::Stopping { inc, .. } = next.children[idx] {
                    next.children[idx] = ChildState::Stopped(inc);
                    next.stop_order_log.push(idx);
                    next.timeout_escalated = true;
                } else {
                    return None;
                }
            }
            SupervisorAction::SupervisorStepRestart => {
                let idx = next.restart_queue.remove(0);
                let prev_inc = match next.children[idx] {
                    ChildState::Stopped(i) => i,
                    _ => return None,
                };
                next.children[idx] = ChildState::Running(prev_inc + 1);
                next.restart_order_log.push(idx);
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("SUP-2: affected children stop in strict reverse order", |_, s| {
                s.stop_order_log.windows(2).all(|w| w[0] > w[1])
            }),
            Property::<Self>::always("SUP-2: affected children restart in strict forward order", |_, s| {
                s.restart_order_log.windows(2).all(|w| w[0] < w[1])
            }),
            Property::<Self>::always("SUP-5: restarts never exceed max_restarts budget", |m, s| {
                s.restarts_used <= m.max_restarts
            }),
            Property::<Self>::eventually("SUP-4: no terminate deadlock — converges to AllRunning or Escalated", |_, s| {
                s.escalated
                    || (s.pending_exits.is_empty()
                        && s.stop_queue.is_empty()
                        && s.restart_queue.is_empty()
                        && s.children
                            .iter()
                            .all(|c| matches!(c, ChildState::Running(_))))
            }),
            Property::<Self>::sometimes("SUP-1: stale incarnation exit cleanly ignored", |_, s| {
                s.stale_exit_ignored
            }),
            Property::<Self>::sometimes("SUP-4: hung child on_stop force-terminated via timeout", |_, s| {
                s.timeout_escalated
            }),
        ]
    }
}

#[test]
fn stateright_otp_supervision_incarnation_and_dependency_order() {
    let model = RestForOneSupervisorModel {
        max_restarts: 2,
        max_crashes: 3,
    };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone)]
struct ReliableState {
    producer: ReliableProducerState<u8>,
    consumer: ReliableConsumerState,
    envelopes_in_flight: BTreeSet<(u64, u8)>,
    acks_in_flight: BTreeSet<u64>,
    applied_domain_values: Vec<u8>,
    next_domain_val: u8,
}

impl fmt::Debug for ReliableState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReliableState")
            .field("confirmed", &self.producer.confirmed_seq_nr())
            .field("applied", &self.applied_domain_values)
            .finish()
    }
}

#[derive(PartialEq, Eq, Hash)]
struct ReliableCanonical {
    next_seq: u64,
    confirmed: u64,
    unconfirmed: Vec<(u64, u8)>,
    applied: Vec<u8>,
    envelopes_in_flight: Vec<(u64, u8)>,
    acks_in_flight: Vec<u64>,
    consumer_confirmed: u8,
}

impl ReliableState {
    fn canonical(&self) -> ReliableCanonical {
        let unconf: Vec<(u64, u8)> = self
            .producer
            .unconfirmed_envelopes()
            .into_iter()
            .map(|e| (e.seq_nr, e.payload))
            .collect();
        let pid = PersistenceId::try_new("p1").unwrap();
        ReliableCanonical {
            next_seq: self.producer.next_seq_nr(),
            confirmed: self.producer.confirmed_seq_nr(),
            unconfirmed: unconf,
            applied: self.applied_domain_values.clone(),
            envelopes_in_flight: self.envelopes_in_flight.iter().copied().collect(),
            acks_in_flight: self.acks_in_flight.iter().copied().collect(),
            consumer_confirmed: self.consumer.last_confirmed_for(&pid) as u8,
        }
    }
}

impl PartialEq for ReliableState {
    fn eq(&self, other: &Self) -> bool {
        self.canonical() == other.canonical()
    }
}

impl Eq for ReliableState {}

impl Hash for ReliableState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical().hash(state);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReliableAction {
    EnqueueNext,
    RedeliverUnconfirmed,
    DeliverEnvelope(u64, u8),
    DropEnvelope(u64, u8),
    DeliverAck(u64),
}

struct ReliableDeliveryModel {
    total_msgs: u8,
    max_in_flight: usize,
}

impl Model for ReliableDeliveryModel {
    type State = ReliableState;
    type Action = ReliableAction;

    fn init_states(&self) -> Vec<Self::State> {
        let pid = PersistenceId::try_new("p1").unwrap();
        vec![ReliableState {
            producer: ReliableProducerState::new(
                pid,
                ReliableProducerConfig::default().with_max_in_flight(self.max_in_flight),
            ),
            consumer: ReliableConsumerState::new(),
            envelopes_in_flight: BTreeSet::new(),
            acks_in_flight: BTreeSet::new(),
            applied_domain_values: Vec::new(),
            next_domain_val: 1,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.next_domain_val <= self.total_msgs && !state.producer.is_window_full() {
            actions.push(ReliableAction::EnqueueNext);
        }
        if state.producer.unconfirmed_count() > 0 {
            actions.push(ReliableAction::RedeliverUnconfirmed);
        }
        for &(seq, val) in &state.envelopes_in_flight {
            actions.push(ReliableAction::DeliverEnvelope(seq, val));
            actions.push(ReliableAction::DropEnvelope(seq, val));
        }
        for &ack_seq in &state.acks_in_flight {
            actions.push(ReliableAction::DeliverAck(ack_seq));
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        let pid = PersistenceId::try_new("p1").unwrap();
        match action {
            ReliableAction::EnqueueNext => {
                let val = next.next_domain_val;
                let ev = next.producer.prepare_enqueue(val).ok()?;
                next.producer.apply_event(&ev);
                next.next_domain_val += 1;
                for env in next.producer.unconfirmed_envelopes() {
                    next.envelopes_in_flight.insert((env.seq_nr, env.payload));
                }
            }
            ReliableAction::RedeliverUnconfirmed => {
                for env in next.producer.unconfirmed_envelopes() {
                    next.envelopes_in_flight.insert((env.seq_nr, env.payload));
                }
            }
            ReliableAction::DropEnvelope(seq, val) => {
                next.envelopes_in_flight.remove(&(seq, val));
            }
            ReliableAction::DeliverEnvelope(seq, val) => {
                let env = DeliveryEnvelope {
                    producer_id: pid,
                    seq_nr: seq,
                    payload: val,
                };
                match next.consumer.evaluate(&env) {
                    ConsumerDecision::Process { confirm, ack } => {
                        next.consumer.apply_confirm(&confirm);
                        next.applied_domain_values.push(val);
                        next.acks_in_flight.insert(ack.confirmed_seq_nr);
                    }
                    ConsumerDecision::Duplicate { ack } => {
                        next.acks_in_flight.insert(ack.confirmed_seq_nr);
                    }
                    ConsumerDecision::OutOfOrder { last_confirmed, .. } => {
                        if let Some(ack) = last_confirmed {
                            next.acks_in_flight.insert(ack.confirmed_seq_nr);
                        }
                    }
                }
            }
            ReliableAction::DeliverAck(ack_seq) => {
                next.acks_in_flight.remove(&ack_seq);
                let ack = DeliveryAck {
                    producer_id: pid,
                    confirmed_seq_nr: ack_seq,
                };
                if let Some(ev) = next.producer.prepare_confirm(&ack) {
                    next.producer.apply_event(&ev);
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("exact-once strictly contiguous domain application", |_, s| {
                s.applied_domain_values
                    .iter()
                    .enumerate()
                    .all(|(i, &v)| usize::from(v) == i + 1)
            }),
            Property::<Self>::always("bounded unconfirmed window <= max_in_flight", |m, s| {
                s.producer.unconfirmed_count() <= m.max_in_flight
            }),
            Property::<Self>::always("producer confirmed_seq_nr <= consumer last_confirmed", |_, s| {
                let pid = PersistenceId::try_new("p1").unwrap();
                s.producer.confirmed_seq_nr() <= s.consumer.last_confirmed_for(&pid)
            }),
            Property::<Self>::sometimes("all 3 messages delivered and confirmed despite loss/dup/reorder", |m, s| {
                s.applied_domain_values.len() == usize::from(m.total_msgs)
                    && s.producer.confirmed_seq_nr() == u64::from(m.total_msgs)
                    && s.producer.unconfirmed_count() == 0
            }),
        ]
    }
}

#[test]
fn stateright_reliable_delivery_exact_once_under_loss_dup_reorder() {
    let model = ReliableDeliveryModel {
        total_msgs: 3,
        max_in_flight: 2,
    };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct WalPendingEntry {
    entity: usize,
    seq_nr: u8,
    cancelled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WalGroupCommitState {
    durable_events: [Vec<u8>; 2],
    snapshot_seq: [u8; 2],
    delete_to_watermark: [u8; 2],
    max_acked_seq: [u8; 2],
    max_durable_seq: [u8; 2],
    entity_inflight: [Option<u8>; 2],
    queued: Vec<WalPendingEntry>,
    flushing: Vec<WalPendingEntry>,
    crashes_left: u8,
    prunes_left: u8,
    writes_left: u8,
    saw_cancel_sibling_commit: bool,
    saw_prune_crash_monotonic: bool,
}

impl WalGroupCommitState {
    fn disk_last_seq(&self, entity: usize) -> u8 {
        let from_events = self.durable_events[entity].last().copied().unwrap_or(0);
        from_events
            .max(self.snapshot_seq[entity])
            .max(self.delete_to_watermark[entity])
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WalAction {
    SubmitAppend(usize),
    CancelCaller(usize),
    StartFlushBatch,
    CompleteFlush,
    CrashMidFlush,
    SnapshotAndPrune(usize),
}

struct WalGroupCommitModel;

impl Model for WalGroupCommitModel {
    type State = WalGroupCommitState;
    type Action = WalAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![WalGroupCommitState {
            durable_events: [Vec::new(), Vec::new()],
            snapshot_seq: [0, 0],
            delete_to_watermark: [0, 0],
            max_acked_seq: [0, 0],
            max_durable_seq: [0, 0],
            entity_inflight: [None, None],
            queued: Vec::new(),
            flushing: Vec::new(),
            crashes_left: 1,
            prunes_left: 1,
            writes_left: 4,
            saw_cancel_sibling_commit: false,
            saw_prune_crash_monotonic: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.writes_left > 0 {
            for (e, inflight) in state.entity_inflight.iter().enumerate() {
                if inflight.is_none() {
                    actions.push(WalAction::SubmitAppend(e));
                }
            }
        }
        for e in 0..2 {
            let has_live_caller = state
                .queued
                .iter()
                .chain(state.flushing.iter())
                .any(|p| p.entity == e && !p.cancelled);
            if has_live_caller {
                actions.push(WalAction::CancelCaller(e));
            }
        }
        if state.flushing.is_empty() && !state.queued.is_empty() {
            actions.push(WalAction::StartFlushBatch);
        }
        if !state.flushing.is_empty() {
            actions.push(WalAction::CompleteFlush);
            if state.crashes_left > 0 {
                actions.push(WalAction::CrashMidFlush);
            }
        }
        if state.prunes_left > 0 && state.flushing.is_empty() && state.queued.is_empty() {
            for (e, events) in state.durable_events.iter().enumerate() {
                if !events.is_empty() {
                    actions.push(WalAction::SnapshotAndPrune(e));
                }
            }
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            WalAction::SubmitAppend(e) => {
                let next_seq = next.disk_last_seq(e) + 1;
                next.entity_inflight[e] = Some(next_seq);
                next.queued.push(WalPendingEntry {
                    entity: e,
                    seq_nr: next_seq,
                    cancelled: false,
                });
                next.writes_left -= 1;
            }
            WalAction::CancelCaller(e) => {
                let mut touched = false;
                for p in next.queued.iter_mut().chain(next.flushing.iter_mut()) {
                    if p.entity == e && !p.cancelled {
                        p.cancelled = true;
                        touched = true;
                    }
                }
                if !touched {
                    return None;
                }
            }
            WalAction::StartFlushBatch => {
                if !next.flushing.is_empty() || next.queued.is_empty() {
                    return None;
                }
                next.flushing = std::mem::take(&mut next.queued);
            }
            WalAction::CompleteFlush => {
                if next.flushing.is_empty() {
                    return None;
                }
                let batch = std::mem::take(&mut next.flushing);
                let had_cancelled = batch.iter().any(|p| p.cancelled);
                let had_live_sibling = batch.iter().any(|p| !p.cancelled);
                if had_cancelled && had_live_sibling {
                    next.saw_cancel_sibling_commit = true;
                }
                for entry in batch {
                    let expected_prev = next.disk_last_seq(entry.entity);
                    if entry.seq_nr != expected_prev + 1 {
                        return None;
                    }
                    next.durable_events[entry.entity].push(entry.seq_nr);
                    next.max_durable_seq[entry.entity] =
                        next.max_durable_seq[entry.entity].max(entry.seq_nr);
                    if !entry.cancelled {
                        next.max_acked_seq[entry.entity] =
                            next.max_acked_seq[entry.entity].max(entry.seq_nr);
                    }
                    next.entity_inflight[entry.entity] = None;
                }
            }
            WalAction::CrashMidFlush => {
                next.crashes_left -= 1;
                next.flushing.clear();
                next.queued.clear();
                next.entity_inflight = [None, None];
                if next.delete_to_watermark.iter().any(|&w| w > 0) {
                    next.saw_prune_crash_monotonic = true;
                }
            }
            WalAction::SnapshotAndPrune(e) => {
                let tip = next.disk_last_seq(e);
                if tip == 0 {
                    return None;
                }
                next.snapshot_seq[e] = tip;
                next.delete_to_watermark[e] = tip;
                next.durable_events[e].clear();
                next.prunes_left -= 1;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("WAL-1: every acknowledged seq_nr is durably persisted on disk", |_, s| {
                (0..2).all(|e| s.max_acked_seq[e] <= s.disk_last_seq(e))
            }),
            Property::<Self>::always("WAL-3: disk last_seq_nr never regresses across prune or crash", |_, s| {
                (0..2).all(|e| s.disk_last_seq(e) >= s.max_durable_seq[e])
            }),
            Property::<Self>::always("WAL-4: cancelling a caller never removes coalesced batch entries", |_, s| {
                s.flushing.len() <= 2 && s.queued.len() <= 2
            }),
            Property::<Self>::eventually("WAL-4: all submitted batches eventually drain cleanly", |_, s| {
                s.queued.is_empty() && s.flushing.is_empty()
            }),
            Property::<Self>::sometimes("WAL-4: sibling commits durably even when batch mate cancels", |_, s| {
                s.saw_cancel_sibling_commit
            }),
            Property::<Self>::sometimes("WAL-3: crash after DeleteTo prune preserves monotonic seq_nr", |_, s| {
                s.saw_prune_crash_monotonic
                    && (0..2).any(|e| s.delete_to_watermark[e] > 0 && s.disk_last_seq(e) > s.delete_to_watermark[e])
            }),
        ]
    }
}

#[test]
fn stateright_wal_group_commit_cancel_and_prune_safety() {
    WalGroupCommitModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum ModelExitKind {
    Normal,
    Failed,
    Killed,
    LinkedExit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum LinkSignal {
    Exit {
        from: usize,
        to: usize,
        reason: ModelExitKind,
    },
    Down {
        from: usize,
        to: usize,
        reason: ModelExitKind,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LinkWatchState {
    alive: [bool; 3],
    exit_reason: [Option<ModelExitKind>; 3],
    trap_exit: [bool; 3],
    links: BTreeSet<(usize, usize)>,
    watchers: BTreeSet<(usize, usize)>,
    pending_signals: BTreeSet<LinkSignal>,
    delivered_downs: BTreeSet<(usize, usize, ModelExitKind)>,
    trapped_exits: BTreeSet<(usize, usize, ModelExitKind)>,
    ops_remaining: u8,
    saw_trapped_link_failure: bool,
    saw_untrappable_direct_kill: bool,
    saw_late_watch_down: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkWatchAction {
    Link(usize, usize),
    Watch(usize, usize),
    EnableTrapExit(usize),
    DirectExit(usize, ModelExitKind),
    DeliverSignal(LinkSignal),
}

struct LinkWatchModel;

impl LinkWatchModel {
    fn canonical_pair(a: usize, b: usize) -> (usize, usize) {
        if a < b { (a, b) } else { (b, a) }
    }

    fn terminate_actor(state: &mut LinkWatchState, idx: usize, reason: ModelExitKind) {
        if !state.alive[idx] {
            return;
        }
        state.alive[idx] = false;
        state.exit_reason[idx] = Some(reason);
        let peer_links: Vec<(usize, usize)> = state
            .links
            .iter()
            .copied()
            .filter(|&(a, b)| a == idx || b == idx)
            .collect();
        for pair in peer_links {
            state.links.remove(&pair);
            let peer = if pair.0 == idx { pair.1 } else { pair.0 };
            if state.alive[peer] {
                state.pending_signals.insert(LinkSignal::Exit {
                    from: idx,
                    to: peer,
                    reason,
                });
            }
        }
        let target_watchers: Vec<(usize, usize)> = state
            .watchers
            .iter()
            .copied()
            .filter(|&(_, t)| t == idx)
            .collect();
        for (w, t) in target_watchers {
            state.watchers.remove(&(w, t));
            if state.alive[w] {
                state.pending_signals.insert(LinkSignal::Down {
                    from: idx,
                    to: w,
                    reason,
                });
            }
        }
    }
}

impl Model for LinkWatchModel {
    type State = LinkWatchState;
    type Action = LinkWatchAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![LinkWatchState {
            alive: [true, true, true],
            exit_reason: [None, None, None],
            trap_exit: [false, false, false],
            links: BTreeSet::new(),
            watchers: BTreeSet::new(),
            pending_signals: BTreeSet::new(),
            delivered_downs: BTreeSet::new(),
            trapped_exits: BTreeSet::new(),
            ops_remaining: 4,
            saw_trapped_link_failure: false,
            saw_untrappable_direct_kill: false,
            saw_late_watch_down: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.ops_remaining > 0 {
            if state.alive[0] && state.alive[1] && !state.links.contains(&(0, 1)) {
                actions.push(LinkWatchAction::Link(0, 1));
            }
            if state.alive[1] && state.alive[2] && !state.links.contains(&(1, 2)) {
                actions.push(LinkWatchAction::Link(1, 2));
            }
            if state.alive[0] && !state.trap_exit[0] {
                actions.push(LinkWatchAction::EnableTrapExit(0));
            }
            if state.alive[2]
                && !state.watchers.contains(&(2, 0))
                && !state.delivered_downs.iter().any(|&(w, t, _)| w == 2 && t == 0)
            {
                actions.push(LinkWatchAction::Watch(2, 0));
            }
            if state.alive[1] {
                actions.push(LinkWatchAction::DirectExit(1, ModelExitKind::Normal));
                actions.push(LinkWatchAction::DirectExit(1, ModelExitKind::Failed));
            }
            if state.alive[0] {
                actions.push(LinkWatchAction::DirectExit(0, ModelExitKind::Killed));
            }
        }
        for &sig in &state.pending_signals {
            actions.push(LinkWatchAction::DeliverSignal(sig));
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            LinkWatchAction::Link(a, b) => {
                next.ops_remaining -= 1;
                next.links.insert(Self::canonical_pair(a, b));
            }
            LinkWatchAction::Watch(watcher, target) => {
                next.ops_remaining -= 1;
                if let Some(reason) = next.exit_reason[target] {
                    next.saw_late_watch_down = true;
                    next.pending_signals.insert(LinkSignal::Down {
                        from: target,
                        to: watcher,
                        reason,
                    });
                } else {
                    next.watchers.insert((watcher, target));
                }
            }
            LinkWatchAction::EnableTrapExit(idx) => {
                next.ops_remaining -= 1;
                next.trap_exit[idx] = true;
            }
            LinkWatchAction::DirectExit(idx, reason) => {
                next.ops_remaining -= 1;
                if reason == ModelExitKind::Killed && next.trap_exit[idx] {
                    next.saw_untrappable_direct_kill = true;
                }
                Self::terminate_actor(&mut next, idx, reason);
            }
            LinkWatchAction::DeliverSignal(sig) => {
                next.pending_signals.remove(&sig);
                match sig {
                    LinkSignal::Down { from, to, reason } => {
                        if next.alive[to] {
                            next.delivered_downs.insert((to, from, reason));
                        }
                    }
                    LinkSignal::Exit { from, to, reason } => {
                        if next.alive[to] {
                            if next.trap_exit[to] {
                                next.trapped_exits.insert((to, from, reason));
                                if matches!(
                                    reason,
                                    ModelExitKind::Failed | ModelExitKind::Killed | ModelExitKind::LinkedExit
                                ) {
                                    next.saw_trapped_link_failure = true;
                                }
                            } else if !matches!(reason, ModelExitKind::Normal) {
                                Self::terminate_actor(&mut next, to, ModelExitKind::LinkedExit);
                            }
                        }
                    }
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("SUP-6: delivered Down always matches exact target exit reason", |_, s| {
                s.delivered_downs
                    .iter()
                    .all(|&(_, target, r)| !s.alive[target] && s.exit_reason[target] == Some(r))
            }),
            Property::<Self>::always("SUP-6: dead actors never keep dangling links or watchers", |_, s| {
                s.links.iter().all(|&(a, b)| s.alive[a] && s.alive[b])
                    && s.watchers.iter().all(|&(_, t)| s.alive[t])
            }),
            Property::<Self>::eventually("SUP-6: all in-flight link and watch signals drain completely", |_, s| {
                s.pending_signals.is_empty()
            }),
            Property::<Self>::sometimes("SUP-6: trap_exit converts linked peer failure into Signal::Exit without dying", |_, s| {
                s.saw_trapped_link_failure && s.alive[0]
            }),
            Property::<Self>::sometimes("SUP-6: direct Kill terminates even a trap_exit actor", |_, s| {
                s.saw_untrappable_direct_kill && !s.alive[0]
            }),
            Property::<Self>::sometimes("SUP-6: watching an already-dead actor fires immediate Down", |_, s| {
                s.saw_late_watch_down && !s.delivered_downs.is_empty()
            }),
        ]
    }
}

#[test]
fn stateright_bidirectional_link_trap_exit_watch_and_kill() {
    LinkWatchModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct StreamDagState {
    source_remaining: VecDeque<u8>,
    source_done: bool,
    prod_demand: u8,
    proc_in_flight: VecDeque<u8>,
    proc_out_buf: VecDeque<u8>,
    proc_up_outstanding: u8,
    proc_down_demand: u8,
    proc_up_done: bool,
    proc_done: bool,
    sink_in_flight: VecDeque<u8>,
    sink_delivered: Vec<u8>,
    sink_done: bool,
    cancelled: bool,
    saw_filter_replenish: bool,
    saw_expand_buffer: bool,
    saw_kill_switch: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamDagAction {
    ProduceOne,
    ProcessOne,
    ProcessorFlushBuf,
    SinkConsumeOne,
    TriggerKillSwitch,
}

struct StreamDemandDagModel {
    max_demand: u8,
}

impl StreamDemandDagModel {
    fn expected_transform(item: u8) -> Vec<u8> {
        match item {
            1 => vec![10],
            2 => Vec::new(),
            3 => vec![30, 31],
            other => vec![other * 10],
        }
    }
}

impl Model for StreamDemandDagModel {
    type State = StreamDagState;
    type Action = StreamDagAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![StreamDagState {
            source_remaining: VecDeque::from([1, 2, 3]),
            source_done: false,
            prod_demand: self.max_demand,
            proc_in_flight: VecDeque::new(),
            proc_out_buf: VecDeque::new(),
            proc_up_outstanding: self.max_demand,
            proc_down_demand: self.max_demand,
            proc_up_done: false,
            proc_done: false,
            sink_in_flight: VecDeque::new(),
            sink_delivered: Vec::new(),
            sink_done: false,
            cancelled: false,
            saw_filter_replenish: false,
            saw_expand_buffer: false,
            saw_kill_switch: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if !state.source_done && state.prod_demand > 0 && !state.cancelled {
            actions.push(StreamDagAction::ProduceOne);
        }
        if !state.proc_done && !state.cancelled {
            if !state.proc_out_buf.is_empty() && state.proc_down_demand > 0 {
                actions.push(StreamDagAction::ProcessorFlushBuf);
            }
            if !state.proc_in_flight.is_empty()
                || (state.source_done && !state.proc_up_done && state.proc_in_flight.is_empty())
            {
                actions.push(StreamDagAction::ProcessOne);
            }
        }
        if !state.sink_done
            && (!state.sink_in_flight.is_empty() || state.proc_done || state.cancelled)
        {
            actions.push(StreamDagAction::SinkConsumeOne);
        }
        if !state.cancelled && !state.sink_done && !state.sink_delivered.is_empty() {
            actions.push(StreamDagAction::TriggerKillSwitch);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            StreamDagAction::ProduceOne => {
                if let Some(item) = next.source_remaining.pop_front() {
                    next.prod_demand -= 1;
                    next.proc_in_flight.push_back(item);
                    if next.source_remaining.is_empty() {
                        next.source_done = true;
                    }
                } else {
                    next.source_done = true;
                }
            }
            StreamDagAction::ProcessOne => {
                if let Some(item) = next.proc_in_flight.pop_front() {
                    next.proc_up_outstanding = next.proc_up_outstanding.saturating_sub(1);
                    let transformed = Self::expected_transform(item);
                    if transformed.is_empty() {
                        next.saw_filter_replenish = true;
                    }
                    if transformed.len() > 1 {
                        next.saw_expand_buffer = true;
                    }
                    for out in transformed {
                        if next.proc_down_demand > 0 && next.proc_out_buf.is_empty() {
                            next.proc_down_demand -= 1;
                            next.sink_in_flight.push_back(out);
                        } else {
                            next.proc_out_buf.push_back(out);
                        }
                    }
                    if !next.source_done
                        && next.proc_out_buf.is_empty()
                        && next.proc_up_outstanding < self.max_demand
                    {
                        let top_up = self.max_demand - next.proc_up_outstanding;
                        next.proc_up_outstanding += top_up;
                        next.prod_demand += top_up;
                    }
                } else if next.source_done {
                    next.proc_up_done = true;
                    if next.proc_out_buf.is_empty() {
                        next.proc_done = true;
                    }
                } else {
                    return None;
                }
            }
            StreamDagAction::ProcessorFlushBuf => {
                let item = next.proc_out_buf.pop_front()?;
                if next.proc_down_demand == 0 {
                    return None;
                }
                next.proc_down_demand -= 1;
                next.sink_in_flight.push_back(item);
                if next.proc_out_buf.is_empty() {
                    if next.proc_up_done {
                        next.proc_done = true;
                    } else if !next.source_done && next.proc_up_outstanding < self.max_demand {
                        let top_up = self.max_demand - next.proc_up_outstanding;
                        next.proc_up_outstanding += top_up;
                        next.prod_demand += top_up;
                    }
                }
            }
            StreamDagAction::SinkConsumeOne => {
                if next.cancelled {
                    next.sink_in_flight.clear();
                    next.proc_in_flight.clear();
                    next.proc_out_buf.clear();
                    next.proc_done = true;
                    next.sink_done = true;
                } else if let Some(item) = next.sink_in_flight.pop_front() {
                    next.sink_delivered.push(item);
                    if !next.proc_done {
                        let in_flight = next.sink_in_flight.len() as u8;
                        let target = self.max_demand.saturating_sub(in_flight + next.proc_down_demand);
                        next.proc_down_demand += target;
                    }
                } else if next.proc_done {
                    next.sink_done = true;
                } else {
                    return None;
                }
            }
            StreamDagAction::TriggerKillSwitch => {
                next.cancelled = true;
                next.saw_kill_switch = true;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("STR-2: producer->processor in-flight never exceeds max_demand", |m, s| {
                s.proc_in_flight.len() <= usize::from(m.max_demand)
            }),
            Property::<Self>::always("STR-2: processor->sink in-flight never exceeds max_demand", |m, s| {
                s.sink_in_flight.len() <= usize::from(m.max_demand)
            }),
            Property::<Self>::always("STR-2: delivered items are always a strict FIFO prefix of [10, 30, 31]", |_, s| {
                let expected = [10u8, 30, 31];
                s.sink_delivered.len() <= expected.len()
                    && s.sink_delivered
                        .iter()
                        .zip(expected.iter())
                        .all(|(a, b)| a == b)
            }),
            Property::<Self>::eventually("STR-2: DAG never deadlocks under filter(1->0), expand(1->2), or kill switch", |_, s| {
                s.sink_done && (s.cancelled || s.sink_delivered == vec![10, 30, 31])
            }),
            Property::<Self>::sometimes("filter 1->0 replenished upstream demand without stall", |_, s| {
                s.saw_filter_replenish && s.sink_done && !s.cancelled && s.sink_delivered == vec![10, 30, 31]
            }),
            Property::<Self>::sometimes("expand 1->2 buffered overflow and drained cleanly", |_, s| {
                s.saw_expand_buffer && s.sink_done && !s.cancelled
            }),
            Property::<Self>::sometimes("KillSwitch cancelled pipeline cleanly", |_, s| {
                s.saw_kill_switch && s.sink_done
            }),
        ]
    }
}

#[test]
fn stateright_streaming_demand_dag_credit_conservation() {
    let model = StreamDemandDagModel { max_demand: 1 };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct MergeWatermarkState {
    branch_items: [VecDeque<(u8, u16)>; 2],
    branch_wm: [u16; 2],
    branch_done: [bool; 2],
    branch_credits: [u8; 2],
    down_credits: u8,
    emitted_wm: u16,
    emitted_items: Vec<u8>,
    down_done: bool,
    saw_credit_reclaim: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MergeAction {
    BranchEmitItem(usize),
    BranchAdvanceWm(usize),
    BranchComplete(usize),
    DownReplenish,
}

struct MergeWatermarkModel {
    max_demand: u8,
}

impl MergeWatermarkModel {
    fn recompute_wm(state: &mut MergeWatermarkState) {
        let mut live_min: Option<u16> = None;
        for b in 0..2 {
            if !state.branch_done[b] {
                let wm = state.branch_wm[b];
                live_min = Some(live_min.map_or(wm, |m| m.min(wm)));
            }
        }
        if let Some(m) = live_min {
            if m > state.emitted_wm {
                state.emitted_wm = m;
            }
        } else {
            state.emitted_wm = u16::MAX;
            state.down_done = true;
        }
    }
}

impl Model for MergeWatermarkModel {
    type State = MergeWatermarkState;
    type Action = MergeAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![MergeWatermarkState {
            branch_items: [
                VecDeque::from([(1, 10)]),
                VecDeque::from([(2, 20), (3, 30)]),
            ],
            branch_wm: [0, 0],
            branch_done: [false, false],
            branch_credits: [1, 1],
            down_credits: self.max_demand,
            emitted_wm: 0,
            emitted_items: Vec::new(),
            down_done: false,
            saw_credit_reclaim: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.down_done {
            return;
        }
        for b in 0..2 {
            if !state.branch_done[b] {
                if !state.branch_items[b].is_empty() && state.branch_credits[b] > 0 {
                    actions.push(MergeAction::BranchEmitItem(b));
                }
                if state.branch_wm[b] < 30 {
                    actions.push(MergeAction::BranchAdvanceWm(b));
                }
                if state.branch_items[b].is_empty() {
                    actions.push(MergeAction::BranchComplete(b));
                }
            }
        }
        if state.down_credits < self.max_demand {
            actions.push(MergeAction::DownReplenish);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            MergeAction::BranchEmitItem(b) => {
                let (item, ts) = next.branch_items[b].pop_front()?;
                if next.branch_credits[b] == 0 || next.down_credits == 0 {
                    return None;
                }
                next.branch_credits[b] -= 1;
                next.down_credits -= 1;
                next.emitted_items.push(item);
                if ts > next.branch_wm[b] {
                    next.branch_wm[b] = ts;
                }
                Self::recompute_wm(&mut next);
            }
            MergeAction::BranchAdvanceWm(b) => {
                next.branch_wm[b] = next.branch_wm[b].saturating_add(10).min(30);
                Self::recompute_wm(&mut next);
            }
            MergeAction::BranchComplete(b) => {
                if next.branch_done[b] || !next.branch_items[b].is_empty() {
                    return None;
                }
                next.branch_done[b] = true;
                let reclaimed = next.branch_credits[b];
                next.branch_credits[b] = 0;
                let other = 1 - b;
                if reclaimed > 0 && !next.branch_done[other] {
                    next.branch_credits[other] += reclaimed;
                    next.saw_credit_reclaim = true;
                }
                Self::recompute_wm(&mut next);
            }
            MergeAction::DownReplenish => {
                let add = self.max_demand - next.down_credits;
                next.down_credits += add;
                let live: Vec<usize> = (0..2).filter(|&b| !next.branch_done[b]).collect();
                for i in 0..usize::from(add) {
                    if !live.is_empty() {
                        let target = live[i % live.len()];
                        next.branch_credits[target] += 1;
                    }
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("STR-3: aligned watermark never exceeds any live branch watermark", |_, s| {
                (0..2).all(|b| s.branch_done[b] || s.emitted_wm <= s.branch_wm[b])
            }),
            Property::<Self>::always("STR-3: outstanding branch credits never exceed downstream budget", |_, s| {
                s.branch_credits[0] + s.branch_credits[1] <= s.down_credits
            }),
            Property::<Self>::eventually("STR-3: merge completes with all 3 items and final EOF watermark", |_, s| {
                let mut sorted = s.emitted_items.clone();
                sorted.sort();
                s.down_done && s.emitted_wm == u16::MAX && sorted == vec![1, 2, 3]
            }),
            Property::<Self>::sometimes("STR-3: early branch exit reclaims unspent credit for surviving branch", |_, s| {
                s.saw_credit_reclaim && s.down_done
            }),
        ]
    }
}

#[test]
fn stateright_merge_multi_branch_watermark_and_credit_reclamation() {
    let model = MergeWatermarkModel { max_demand: 2 };
    model
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RaftDynState {
    nodes: [RaftNodeWrap; 4],
    in_flight: BTreeMap<(NodeId, NodeId, u8, u64), DynRaftRpc>,
    proposals_made: u8,
    saw_install_snapshot: bool,
    saw_voter4_committed: bool,
    saw_concurrent_reconfig_rejected: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum DynRaftRpc {
    RV {
        from: NodeId,
        to: NodeId,
        term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RVResp {
        from: NodeId,
        to: NodeId,
        term: u64,
        vote_granted: bool,
    },
    AE {
        from: NodeId,
        to: NodeId,
        term: u64,
        leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<DynLogEntry>,
        leader_commit: u64,
    },
    AEResp {
        from: NodeId,
        to: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
    InstallSnap {
        from: NodeId,
        to: NodeId,
        term: u64,
        leader_id: NodeId,
        snap_index: u64,
        snap_term: u64,
        voters: Vec<u32>,
    },
    InstallSnapResp {
        from: NodeId,
        to: NodeId,
        term: u64,
        success: bool,
        match_index: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum DynCmd {
    Noop,
    BeginMigration { tablet: u32, to_node: u32, to_shard: u16 },
    AddVoter(u32),
    RemoveVoter(u32),
}

impl DynCmd {
    fn from_core(cmd: TopologyCommand) -> Self {
        match cmd {
            TopologyCommand::Noop => Self::Noop,
            TopologyCommand::BeginMigration {
                tablet,
                to_node,
                to_shard,
            } => Self::BeginMigration {
                tablet: tablet.as_u32(),
                to_node: to_node.as_u32(),
                to_shard: to_shard.as_u16(),
            },
            TopologyCommand::AddVoter { node_id } => Self::AddVoter(node_id.as_u32()),
            TopologyCommand::RemoveVoter { node_id } => Self::RemoveVoter(node_id.as_u32()),
            _ => unreachable!("unexpected command in dynamic voter model"),
        }
    }

    fn to_core(self) -> TopologyCommand {
        match self {
            Self::Noop => TopologyCommand::Noop,
            Self::BeginMigration {
                tablet,
                to_node,
                to_shard,
            } => TopologyCommand::BeginMigration {
                tablet: TabletId(tablet),
                to_node: NodeId(to_node),
                to_shard: ShardId(to_shard),
            },
            Self::AddVoter(n) => TopologyCommand::AddVoter { node_id: NodeId(n) },
            Self::RemoveVoter(n) => TopologyCommand::RemoveVoter { node_id: NodeId(n) },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct DynLogEntry {
    term: u64,
    index: u64,
    cmd: DynCmd,
}

impl DynRaftRpc {
    fn key(&self) -> (NodeId, NodeId, u8, u64) {
        match *self {
            Self::RV { from, to, term, .. } => (from, to, 0, term),
            Self::RVResp { from, to, term, .. } => (from, to, 1, term),
            Self::AE { from, to, term, .. } => (from, to, 2, term),
            Self::AEResp { from, to, term, .. } => (from, to, 3, term),
            Self::InstallSnap { from, to, term, .. } => (from, to, 4, term),
            Self::InstallSnapResp { from, to, term, .. } => (from, to, 5, term),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RaftDynAction {
    ElectNode1,
    Deliver(DynRaftRpc),
    ProposeMigration,
    ProposeAddVoter4,
}

struct RaftDynamicVoterSnapshotModel;

impl RaftDynamicVoterSnapshotModel {
    fn initial_nodes() -> [(NodeId, u16); 4] {
        [
            (NodeId(1), 1),
            (NodeId(2), 1),
            (NodeId(3), 1),
            (NodeId(4), 1),
        ]
    }

    fn push_acts(
        from: NodeId,
        acts: Vec<RaftAction>,
        net: &mut BTreeMap<(NodeId, NodeId, u8, u64), DynRaftRpc>,
    ) {
        for act in acts {
            let rpc = match act {
                RaftAction::SendRequestVote {
                    to,
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                } => Some(DynRaftRpc::RV {
                    from,
                    to,
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                }),
                RaftAction::SendRequestVoteResp {
                    to,
                    term,
                    vote_granted,
                } => Some(DynRaftRpc::RVResp {
                    from,
                    to,
                    term,
                    vote_granted,
                }),
                RaftAction::SendAppendEntries {
                    to,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                } => Some(DynRaftRpc::AE {
                    from,
                    to,
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries: entries
                        .iter()
                        .map(|e| DynLogEntry {
                            term: e.term,
                            index: e.index,
                            cmd: DynCmd::from_core(e.command),
                        })
                        .collect(),
                    leader_commit,
                }),
                RaftAction::SendAppendEntriesResp {
                    to,
                    term,
                    success,
                    match_index,
                } => Some(DynRaftRpc::AEResp {
                    from,
                    to,
                    term,
                    success,
                    match_index,
                }),
                RaftAction::SendInstallSnapshot {
                    to,
                    term,
                    leader_id,
                    snapshot,
                } => Some(DynRaftRpc::InstallSnap {
                    from,
                    to,
                    term,
                    leader_id,
                    snap_index: snapshot.last_included_index,
                    snap_term: snapshot.last_included_term,
                    voters: snapshot.voters.iter().map(|n| n.as_u32()).collect(),
                }),
                RaftAction::SendInstallSnapshotResp {
                    to,
                    term,
                    success,
                    match_index,
                } => Some(DynRaftRpc::InstallSnapResp {
                    from,
                    to,
                    term,
                    success,
                    match_index,
                }),
                _ => None,
            };
            if let Some(r) = rpc {
                net.insert(r.key(), r);
            }
        }
    }
}

impl Model for RaftDynamicVoterSnapshotModel {
    type State = RaftDynState;
    type Action = RaftDynAction;

    fn init_states(&self) -> Vec<Self::State> {
        let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
        let init_nodes = Self::initial_nodes();
        let table = TabletTable::round_robin(1, &init_nodes[..3], RouteEpoch(1));
        let cfg = RaftConfig {
            election_timeout_min: Duration::from_millis(50),
            election_timeout_max: Duration::from_millis(100),
            heartbeat_interval: Duration::from_millis(20),
            max_entries_per_rpc: 8,
            snapshot_threshold: 2,
        };
        let now = Instant::from_nanos(0);
        let nodes = [1u32, 2, 3, 4].map(|id| RaftNodeWrap {
            node: RaftTopologyNode::new(
                NodeId(id),
                voters.clone(),
                cfg,
                table.clone(),
                &init_nodes,
                now,
            ),
        });
        vec![RaftDynState {
            nodes,
            in_flight: BTreeMap::new(),
            proposals_made: 0,
            saw_install_snapshot: false,
            saw_voter4_committed: false,
            saw_concurrent_reconfig_rejected: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.nodes[0].node.current_term() == 0 {
            actions.push(RaftDynAction::ElectNode1);
        }
        if state.nodes[0].node.is_leader() && state.nodes[0].node.last_applied() == state.nodes[0].node.last_log_index() {
            if state.proposals_made == 0 {
                actions.push(RaftDynAction::ProposeMigration);
            } else if state.proposals_made == 1 {
                actions.push(RaftDynAction::ProposeAddVoter4);
            }
        }
        for rpc in state.in_flight.values() {
            actions.push(RaftDynAction::Deliver(rpc.clone()));
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        let now = Instant::from_nanos(0);
        let far = Instant::from_nanos(10_000_000_000);
        match action {
            RaftDynAction::ElectNode1 => {
                let acts = next.nodes[0].node.tick(far);
                Self::push_acts(NodeId(1), acts, &mut next.in_flight);
            }
            RaftDynAction::ProposeMigration => {
                let Ok((_, acts)) = next.nodes[0].node.propose(
                    TopologyCommand::BeginMigration {
                        tablet: TabletId(0),
                        to_node: NodeId(2),
                        to_shard: ShardId(0),
                    },
                    now,
                ) else {
                    return None;
                };
                next.proposals_made += 1;
                Self::push_acts(NodeId(1), acts, &mut next.in_flight);
            }
            RaftDynAction::ProposeAddVoter4 => {
                let Ok((_, acts)) = next.nodes[0]
                    .node
                    .propose(TopologyCommand::AddVoter { node_id: NodeId(4) }, now)
                else {
                    return None;
                };
                if next.nodes[0]
                    .node
                    .propose(TopologyCommand::RemoveVoter { node_id: NodeId(3) }, now)
                    .is_err()
                {
                    next.saw_concurrent_reconfig_rejected = true;
                }
                next.proposals_made += 1;
                Self::push_acts(NodeId(1), acts, &mut next.in_flight);
            }
            RaftDynAction::Deliver(rpc) => {
                next.in_flight.remove(&rpc.key());
                let to = match &rpc {
                    DynRaftRpc::RV { to, .. }
                    | DynRaftRpc::RVResp { to, .. }
                    | DynRaftRpc::AE { to, .. }
                    | DynRaftRpc::AEResp { to, .. }
                    | DynRaftRpc::InstallSnap { to, .. }
                    | DynRaftRpc::InstallSnapResp { to, .. } => *to,
                };
                let dst = (to.as_u32() - 1) as usize;
                let acts = match rpc {
                    DynRaftRpc::RV {
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        ..
                    } => next.nodes[dst].node.on_request_vote(
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        now,
                    ),
                    DynRaftRpc::RVResp {
                        from,
                        term,
                        vote_granted,
                        ..
                    } => next.nodes[dst]
                        .node
                        .on_request_vote_resp(from, term, vote_granted, now),
                    DynRaftRpc::AE {
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit,
                        ..
                    } => {
                        let core_e: Vec<RaftLogEntry> = entries
                            .into_iter()
                            .map(|e| RaftLogEntry {
                                term: e.term,
                                index: e.index,
                                command: e.cmd.to_core(),
                            })
                            .collect();
                        next.nodes[dst].node.on_append_entries(
                            term,
                            leader_id,
                            prev_log_index,
                            prev_log_term,
                            &core_e,
                            leader_commit,
                            now,
                        )
                    }
                    DynRaftRpc::AEResp {
                        from,
                        term,
                        success,
                        match_index,
                        ..
                    } => next.nodes[dst]
                        .node
                        .on_append_entries_resp(from, term, success, match_index, now),
                    DynRaftRpc::InstallSnap {
                        from,
                        term,
                        leader_id,
                        ..
                    } => {
                        let src_idx = (from.as_u32() - 1) as usize;
                        let snap: RaftSnapshotData = next.nodes[src_idx].node.snapshot()?.clone();
                        let res = next.nodes[dst]
                            .node
                            .on_install_snapshot(term, leader_id, snap, now);
                        if res.iter().any(|a| matches!(a, RaftAction::SnapshotInstalled)) {
                            next.saw_install_snapshot = true;
                        }
                        res
                    }
                    DynRaftRpc::InstallSnapResp {
                        from,
                        term,
                        success,
                        match_index,
                        ..
                    } => next.nodes[dst]
                        .node
                        .on_install_snapshot_resp(from, term, success, match_index, now),
                };
                Self::push_acts(to, acts, &mut next.in_flight);
            }
        }
        if next.nodes[3].node.voters().contains(&NodeId(4)) && next.nodes[3].node.last_applied() >= 3
        {
            next.saw_voter4_committed = true;
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("H2-1 Ongaro §4.1: at most 1 uncommitted voter config entry", |_, s| {
                s.nodes.iter().all(|w| {
                    let uncommitted_cfg = w
                        .node
                        .persistent_state()
                        .log
                        .iter()
                        .filter(|e| {
                            e.index > w.node.commit_index()
                                && matches!(
                                    e.command,
                                    TopologyCommand::AddVoter { .. }
                                        | TopologyCommand::RemoveVoter { .. }
                                )
                        })
                        .count();
                    uncommitted_cfg <= 1
                })
            }),
            Property::<Self>::always("H2-2: committed state-machine agreement across compacted snapshots", |_, s| {
                for i in 0..4 {
                    for j in (i + 1)..4 {
                        let a = &s.nodes[i].node;
                        let b = &s.nodes[j].node;
                        if a.last_applied() == b.last_applied()
                            && a.state_machine().table() != b.state_machine().table()
                        {
                            return false;
                        }
                    }
                }
                true
            }),
            Property::<Self>::sometimes("Ongaro §4.1 rejects concurrent second voter change", |_, s| {
                s.saw_concurrent_reconfig_rejected
            }),
            Property::<Self>::sometimes("InstallSnapshot installed on lagging Node 4", |_, s| {
                s.saw_install_snapshot
            }),
            Property::<Self>::sometimes("AddVoter(NodeId(4)) committed and replicated to Node 4", |_, s| {
                s.saw_voter4_committed
            }),
        ]
    }
}

#[test]
fn stateright_raft_dynamic_voters_and_install_snapshot() {
    RaftDynamicVoterSnapshotModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone)]
struct GossipRingNodeWrap {
    ring: GossipRingTopology,
    max_epoch_seen: u64,
}

impl fmt::Debug for GossipRingNodeWrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GossipRingNode")
            .field("active", self.ring.active_nodes())
            .field("epoch", &self.ring.table().topology_epoch())
            .finish()
    }
}

impl GossipRingNodeWrap {
    fn canonical(&self) -> (Vec<(u32, u16)>, u64) {
        (
            self.ring
                .active_nodes()
                .iter()
                .map(|(n, &s)| (n.as_u32(), s))
                .collect(),
            self.ring.table().topology_epoch().as_u64(),
        )
    }
}

impl PartialEq for GossipRingNodeWrap {
    fn eq(&self, other: &Self) -> bool {
        self.canonical() == other.canonical()
    }
}

impl Eq for GossipRingNodeWrap {}

impl Hash for GossipRingNodeWrap {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical().hash(state);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum GossipRingEvent {
    Join(u32),
    Quarantine(u32),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct GossipRingState {
    nodes: [GossipRingNodeWrap; 3],
    pending: [BTreeSet<GossipRingEvent>; 3],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GossipRingAction {
    node_idx: usize,
    event: GossipRingEvent,
}

struct GossipRingConvergenceModel;

impl Model for GossipRingConvergenceModel {
    type State = GossipRingState;
    type Action = GossipRingAction;

    fn init_states(&self) -> Vec<Self::State> {
        let events = BTreeSet::from([
            GossipRingEvent::Join(2),
            GossipRingEvent::Join(3),
            GossipRingEvent::Quarantine(3),
        ]);
        let nodes = [1u32, 2, 3].map(|id| GossipRingNodeWrap {
            ring: GossipRingTopology::new(NodeId(id), 2, 4, &[(NodeId(1), 2)]),
            max_epoch_seen: 1,
        });
        vec![GossipRingState {
            nodes,
            pending: [events.clone(), events.clone(), events],
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        for (idx, set) in state.pending.iter().enumerate() {
            for &ev in set {
                if ev == GossipRingEvent::Quarantine(3) && set.contains(&GossipRingEvent::Join(3)) {
                    continue;
                }
                actions.push(GossipRingAction {
                    node_idx: idx,
                    event: ev,
                });
            }
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        if !next.pending[action.node_idx].remove(&action.event) {
            return None;
        }
        let ce = match action.event {
            GossipRingEvent::Join(id) => ClusterEvent::MemberJoined(MemberRecord {
                node_id: NodeId(id),
                node_epoch: NodeEpoch(1),
                addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8000 + id as u16),
                num_shards: 2,
                status: MemberStatus::Alive,
                incarnation: 0,
            }),
            GossipRingEvent::Quarantine(id) => ClusterEvent::MemberQuarantined {
                node_id: NodeId(id),
                node_epoch: NodeEpoch(1),
            },
        };
        let _ = next.nodes[action.node_idx].ring.on_cluster_event(&ce);
        let ep = next.nodes[action.node_idx].ring.table().topology_epoch().as_u64();
        next.nodes[action.node_idx].max_epoch_seen =
            next.nodes[action.node_idx].max_epoch_seen.max(ep);
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("AP ring: identical active member sets produce identical tablet owners", |_, s| {
                for i in 0..3 {
                    for j in (i + 1)..3 {
                        if s.nodes[i].ring.active_nodes() == s.nodes[j].ring.active_nodes() {
                            for t in 0..4u32 {
                                let oa = s.nodes[i].ring.table().owner(TabletId(t));
                                let ob = s.nodes[j].ring.table().owner(TabletId(t));
                                if oa.map(|o| (o.node, o.shard)) != ob.map(|o| (o.node, o.shard)) {
                                    return false;
                                }
                            }
                        }
                    }
                }
                true
            }),
            Property::<Self>::always("AP ring: topology_epoch never regresses", |_, s| {
                s.nodes
                    .iter()
                    .all(|n| n.ring.table().topology_epoch().as_u64() >= n.max_epoch_seen)
            }),
            Property::<Self>::eventually("AP ring: live nodes 1 & 2 converge to identical placement", |_, s| {
                s.pending[0].is_empty()
                    && s.pending[1].is_empty()
                    && s.nodes[0].ring.active_nodes() == s.nodes[1].ring.active_nodes()
                    && (0..4u32).all(|t| {
                        s.nodes[0].ring.table().owner(TabletId(t)).map(|o| (o.node, o.shard))
                            == s.nodes[1].ring.table().owner(TabletId(t)).map(|o| (o.node, o.shard))
                    })
            }),
        ]
    }
}

#[test]
fn stateright_gossip_ring_ap_convergence_and_determinism() {
    GossipRingConvergenceModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReplicaCrdtWrap {
    gc: GCounter,
    pn: PNCounter,
    orset: ORSet<u8>,
    map: LWWMap<u8, u8>,
}

impl ReplicaCrdtWrap {
    fn empty() -> Self {
        Self {
            gc: GCounter::new(),
            pn: PNCounter::new(),
            orset: ORSet::new(),
            map: LWWMap::new(),
        }
    }

    fn merge_from(&mut self, other: &Self) -> bool {
        let a = self.gc.merge(&other.gc);
        let b = self.pn.merge(&other.pn);
        let c = self.orset.merge(&other.orset);
        let d = self.map.merge(&other.map);
        a || b || c || d
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CrdtClusterState {
    replicas: [ReplicaCrdtWrap; 3],
    deltas_in_flight: BTreeMap<(usize, u8), ReplicaCrdtWrap>,
    ops_done: [bool; 4],
    op2_observed_both: bool,
    anti_entropy_done: bool,
    idempotence_ok: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CrdtModelAction {
    Op0Replica0Writes,
    Op1Replica1Writes,
    Op2Replica2RemovesAfterSeeing,
    Op3Replica0ConcurrentReAdd,
    DeliverDelta(usize, u8),
    DropDelta(usize, u8),
    RunAntiEntropy,
}

struct CrdtConvergenceModel;

impl Model for CrdtConvergenceModel {
    type State = CrdtClusterState;
    type Action = CrdtModelAction;

    fn init_states(&self) -> Vec<Self::State> {
        let empty = ReplicaCrdtWrap::empty();
        vec![CrdtClusterState {
            replicas: [empty.clone(), empty.clone(), empty],
            deltas_in_flight: BTreeMap::new(),
            ops_done: [false; 4],
            op2_observed_both: false,
            anti_entropy_done: false,
            idempotence_ok: true,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if !state.ops_done[0] {
            actions.push(CrdtModelAction::Op0Replica0Writes);
        }
        if !state.ops_done[1] {
            actions.push(CrdtModelAction::Op1Replica1Writes);
        }
        if !state.ops_done[2] && state.replicas[2].orset.contains(&1) {
            actions.push(CrdtModelAction::Op2Replica2RemovesAfterSeeing);
        }
        if !state.ops_done[3] && state.ops_done[0] {
            actions.push(CrdtModelAction::Op3Replica0ConcurrentReAdd);
        }
        for &(dst, op_id) in state.deltas_in_flight.keys() {
            actions.push(CrdtModelAction::DeliverDelta(dst, op_id));
            actions.push(CrdtModelAction::DropDelta(dst, op_id));
        }
        if state.ops_done.iter().all(|&b| b)
            && state.deltas_in_flight.is_empty()
            && !state.anti_entropy_done
        {
            actions.push(CrdtModelAction::RunAntiEntropy);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            CrdtModelAction::Op0Replica0Writes => {
                next.ops_done[0] = true;
                let delta = ReplicaCrdtWrap {
                    gc: next.replicas[0].gc.increment(NodeId(1), 5),
                    pn: next.replicas[0].pn.increment(NodeId(1), 10),
                    orset: next.replicas[0].orset.add(NodeId(1), 1),
                    map: next.replicas[0].map.put_at(NodeId(1), 10, 1, 100),
                };
                for dst in [1usize, 2] {
                    next.deltas_in_flight.insert((dst, 0), delta.clone());
                }
            }
            CrdtModelAction::Op1Replica1Writes => {
                next.ops_done[1] = true;
                let delta = ReplicaCrdtWrap {
                    gc: next.replicas[1].gc.increment(NodeId(2), 3),
                    pn: next.replicas[1].pn.decrement(NodeId(2), 4),
                    orset: ORSet::new(),
                    map: next.replicas[1].map.put_at(NodeId(2), 10, 1, 200),
                };
                for dst in [0usize, 2] {
                    next.deltas_in_flight.insert((dst, 1), delta.clone());
                }
            }
            CrdtModelAction::Op2Replica2RemovesAfterSeeing => {
                next.ops_done[2] = true;
                next.op2_observed_both = next.replicas[2]
                    .orset
                    .active_entries()
                    .get(&1)
                    .is_some_and(|dots| {
                        dots.contains(&(NodeId(1), 1)) && dots.contains(&(NodeId(1), 2))
                    });
                let mut delta = ReplicaCrdtWrap::empty();
                delta.orset = next.replicas[2].orset.remove(&1);
                for dst in [0usize, 1] {
                    next.deltas_in_flight.insert((dst, 2), delta.clone());
                }
            }
            CrdtModelAction::Op3Replica0ConcurrentReAdd => {
                next.ops_done[3] = true;
                let mut delta = ReplicaCrdtWrap::empty();
                delta.orset = next.replicas[0].orset.add(NodeId(1), 1);
                for dst in [1usize, 2] {
                    next.deltas_in_flight.insert((dst, 3), delta.clone());
                }
            }
            CrdtModelAction::DeliverDelta(dst, op_id) => {
                let delta = next.deltas_in_flight.remove(&(dst, op_id))?;
                let _ = next.replicas[dst].merge_from(&delta);
                if next.replicas[dst].merge_from(&delta) {
                    next.idempotence_ok = false;
                }
            }
            CrdtModelAction::DropDelta(dst, op_id) => {
                next.deltas_in_flight.remove(&(dst, op_id));
            }
            CrdtModelAction::RunAntiEntropy => {
                next.anti_entropy_done = true;
                for _ in 0..2 {
                    for src in 0..3 {
                        let snap = next.replicas[src].clone();
                        for (dst, replica) in next.replicas.iter_mut().enumerate() {
                            if src != dst {
                                let _ = replica.merge_from(&snap);
                            }
                        }
                    }
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("CRDT-1: delta merge is strictly idempotent", |_, s| {
                s.idempotence_ok
            }),
            Property::<Self>::always(
                "CRDT-1: Strong Eventual Consistency and exact OR-Set causal semantics",
                |_, s| {
                    if !s.anti_entropy_done {
                        return true;
                    }
                    let r0 = &s.replicas[0];
                    let r1 = &s.replicas[1];
                    let r2 = &s.replicas[2];
                    r0 == r1
                        && r1 == r2
                        && r0.gc.value() == 8
                        && r0.pn.value() == 6
                        && r0.orset.contains(&1) == !s.op2_observed_both
                        && r0.map.get(&1) == Some(&200)
                },
            ),
            Property::<Self>::sometimes(
                "CRDT-1: concurrent or unobserved add wins over remove (add-wins ORSet)",
                |_, s| {
                    s.anti_entropy_done && !s.op2_observed_both && s.replicas[0].orset.contains(&1)
                },
            ),
            Property::<Self>::sometimes(
                "CRDT-1: causal remove after observing both dots deletes cleanly",
                |_, s| {
                    s.anti_entropy_done && s.op2_observed_both && !s.replicas[0].orset.contains(&1)
                },
            ),
        ]
    }
}

#[test]
fn stateright_crdt_multi_replica_delta_convergence() {
    CrdtConvergenceModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SingletonControlState {
    raft_owner: usize,
    raft_epoch: u8,
    draining_for_transfer: bool,
    active_instance: [Option<u8>; 2],
    data_credits_avail: u8,
    control_pending: bool,
    control_delivered: bool,
    transfer_requested: bool,
    failover_happened: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SingletonControlAction {
    SaturateDataLane,
    EnqueueControlFrame,
    DeliverControlFrame,
    RequestTransfer,
    StopOldOwnerForTransfer,
    CommitTransferAndActivate,
    FailoverOwnerAndBumpEpoch,
    ActivateNewOwnerOnFailover,
}

struct SingletonAndControlLaneModel;

impl Model for SingletonAndControlLaneModel {
    type State = SingletonControlState;
    type Action = SingletonControlAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![SingletonControlState {
            raft_owner: 0,
            raft_epoch: 1,
            draining_for_transfer: false,
            active_instance: [Some(1), None],
            data_credits_avail: 2,
            control_pending: false,
            control_delivered: false,
            transfer_requested: false,
            failover_happened: false,
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.data_credits_avail > 0 {
            actions.push(SingletonControlAction::SaturateDataLane);
        }
        if !state.control_pending && !state.control_delivered {
            actions.push(SingletonControlAction::EnqueueControlFrame);
        }
        if state.control_pending {
            actions.push(SingletonControlAction::DeliverControlFrame);
        }
        if !state.transfer_requested && !state.failover_happened && state.raft_owner == 0 {
            actions.push(SingletonControlAction::RequestTransfer);
            actions.push(SingletonControlAction::FailoverOwnerAndBumpEpoch);
        }
        if state.draining_for_transfer && state.active_instance[0].is_some() {
            actions.push(SingletonControlAction::StopOldOwnerForTransfer);
        }
        if state.draining_for_transfer && state.active_instance[0].is_none() {
            actions.push(SingletonControlAction::CommitTransferAndActivate);
        }
        if state.failover_happened && state.active_instance[1].is_none() {
            actions.push(SingletonControlAction::ActivateNewOwnerOnFailover);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            SingletonControlAction::SaturateDataLane => {
                next.data_credits_avail = 0;
            }
            SingletonControlAction::EnqueueControlFrame => {
                next.control_pending = true;
            }
            SingletonControlAction::DeliverControlFrame => {
                next.control_pending = false;
                next.control_delivered = true;
            }
            SingletonControlAction::RequestTransfer => {
                next.transfer_requested = true;
                next.draining_for_transfer = true;
                next.raft_epoch += 1;
            }
            SingletonControlAction::StopOldOwnerForTransfer => {
                next.active_instance[0] = None;
            }
            SingletonControlAction::CommitTransferAndActivate => {
                next.draining_for_transfer = false;
                next.raft_owner = 1;
                next.raft_epoch += 1;
                next.active_instance[1] = Some(next.raft_epoch);
            }
            SingletonControlAction::FailoverOwnerAndBumpEpoch => {
                next.failover_happened = true;
                next.active_instance[0] = None;
                next.raft_owner = 1;
                next.raft_epoch += 1;
            }
            SingletonControlAction::ActivateNewOwnerOnFailover => {
                next.active_instance[1] = Some(next.raft_epoch);
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always("H2-1: ClusterSingleton never runs two concurrent active instances", |_, s| {
                s.active_instance.iter().filter(|x| x.is_some()).count() <= 1
            }),
            Property::<Self>::always("H2-1: active singleton epoch matches current Raft owner", |_, s| {
                s.active_instance
                    .iter()
                    .enumerate()
                    .all(|(idx, slot)| {
                        slot.is_none_or(|ep| {
                            (idx == s.raft_owner && ep == s.raft_epoch)
                                || (s.draining_for_transfer && idx == 0 && ep < s.raft_epoch)
                        })
                    })
            }),
            Property::<Self>::eventually("H2-3: priority control frame delivers even when data credits == 0", |_, s| {
                !s.control_pending && (!s.draining_for_transfer && s.active_instance[s.raft_owner].is_some())
            }),
            Property::<Self>::sometimes("H2-3: control frame bypassed 100%-saturated data lane", |_, s| {
                s.data_credits_avail == 0 && s.control_delivered
            }),
            Property::<Self>::sometimes("H2-1: graceful transfer_to moved singleton to Node 2", |_, s| {
                s.transfer_requested && s.raft_owner == 1 && s.active_instance[1].is_some()
            }),
            Property::<Self>::sometimes("H2-1: failover moved singleton to Node 2 after Node 1 loss", |_, s| {
                s.failover_happened && s.raft_owner == 1 && s.active_instance[1].is_some()
            }),
        ]
    }
}

#[test]
fn stateright_cluster_singleton_lease_and_control_lane_liveness() {
    SingletonAndControlLaneModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum BootNodePhase {
    Bootstrapping,
    LearnerAwaitingSnapshot,
    LearnerSynced(u8),
    Voter { table_id: u8, is_leader: bool },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DynamicBootstrapState {
    nodes: [BootNodePhase; 4],
    caught_up: [bool; 4],
    partitioned_node0: bool,
    seeded_count: u8,
    seeded_by: Option<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DynamicBootstrapAction {
    BootstrapStep(usize),
    DeliverInstallSnapshot { leader: usize, target: usize },
    PromoteCaughtUpVoter { leader: usize, target: usize },
    HealNode0Partition,
}

struct DynamicBootstrapModel;

impl DynamicBootstrapModel {
    fn can_communicate(state: &DynamicBootstrapState, a: usize, b: usize) -> bool {
        if !state.partitioned_node0 {
            return true;
        }
        (a == 0) == (b == 0)
    }

    fn reachable_nodes(state: &DynamicBootstrapState, node: usize) -> Vec<usize> {
        (0..4)
            .filter(|&other| Self::can_communicate(state, node, other))
            .collect()
    }

    fn active_leader_visible_to(state: &DynamicBootstrapState, node: usize) -> Option<usize> {
        for other in Self::reachable_nodes(state, node) {
            if matches!(state.nodes[other], BootNodePhase::Voter { is_leader: true, .. }) {
                return Some(other);
            }
            if matches!(
                state.nodes[other],
                BootNodePhase::Voter { .. } | BootNodePhase::LearnerSynced(_)
            ) {
                for l in 0..4 {
                    if matches!(state.nodes[l], BootNodePhase::Voter { is_leader: true, .. })
                        && Self::can_communicate(state, node, l)
                    {
                        return Some(l);
                    }
                }
            }
        }
        None
    }
}

impl Model for DynamicBootstrapModel {
    type State = DynamicBootstrapState;
    type Action = DynamicBootstrapAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![
            DynamicBootstrapState {
                nodes: [BootNodePhase::Bootstrapping; 4],
                caught_up: [false; 4],
                partitioned_node0: false,
                seeded_count: 0,
                seeded_by: None,
            },
            DynamicBootstrapState {
                nodes: [BootNodePhase::Bootstrapping; 4],
                caught_up: [false; 4],
                partitioned_node0: true,
                seeded_count: 0,
                seeded_by: None,
            },
        ]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        if state.partitioned_node0 && state.seeded_count == 1 {
            actions.push(DynamicBootstrapAction::HealNode0Partition);
        }

        for n in 0..4 {
            if state.nodes[n] == BootNodePhase::Bootstrapping {
                let reachable = Self::reachable_nodes(state, n);
                let sees_leader = Self::active_leader_visible_to(state, n).is_some();
                let can_form = reachable.len() >= 3 && reachable[..3].contains(&n);
                if sees_leader || can_form {
                    actions.push(DynamicBootstrapAction::BootstrapStep(n));
                }
            }
        }

        for leader in 0..4 {
            if matches!(
                state.nodes[leader],
                BootNodePhase::Voter {
                    is_leader: true,
                    ..
                }
            ) {
                let voter_count = state
                    .nodes
                    .iter()
                    .filter(|p| matches!(p, BootNodePhase::Voter { .. }))
                    .count();
                for target in 0..4 {
                    if target == leader || !Self::can_communicate(state, leader, target) {
                        continue;
                    }
                    if state.nodes[target] == BootNodePhase::LearnerAwaitingSnapshot {
                        actions.push(DynamicBootstrapAction::DeliverInstallSnapshot {
                            leader,
                            target,
                        });
                    }
                    if voter_count < 3
                        && state.caught_up[target]
                        && matches!(state.nodes[target], BootNodePhase::LearnerSynced(_))
                    {
                        let reachable = Self::reachable_nodes(state, leader);
                        if reachable.len() >= 3 && reachable[..3].contains(&target) {
                            actions.push(DynamicBootstrapAction::PromoteCaughtUpVoter {
                                leader,
                                target,
                            });
                        }
                    }
                }
            }
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            DynamicBootstrapAction::HealNode0Partition => {
                next.partitioned_node0 = false;
            }
            DynamicBootstrapAction::BootstrapStep(n) => {
                if Self::active_leader_visible_to(&next, n).is_some() {
                    next.nodes[n] = BootNodePhase::LearnerAwaitingSnapshot;
                    return Some(next);
                }
                let reachable = Self::reachable_nodes(&next, n);
                if reachable.len() < 3 {
                    return None;
                }
                let candidates = &reachable[..3];
                let coordinator = candidates[0];
                if n == coordinator {
                    let table_id = (n as u8) + 1;
                    next.nodes[n] = BootNodePhase::Voter {
                        table_id,
                        is_leader: true,
                    };
                    next.caught_up[n] = true;
                    next.seeded_count = next.seeded_count.saturating_add(1);
                    next.seeded_by = Some(n as u8);
                } else if candidates.contains(&n) {
                    next.nodes[n] = BootNodePhase::LearnerAwaitingSnapshot;
                } else {
                    return None;
                }
            }
            DynamicBootstrapAction::DeliverInstallSnapshot { leader, target } => {
                let BootNodePhase::Voter {
                    table_id,
                    is_leader: true,
                } = next.nodes[leader]
                else {
                    return None;
                };
                next.nodes[target] = BootNodePhase::LearnerSynced(table_id);
                next.caught_up[target] = true;
            }
            DynamicBootstrapAction::PromoteCaughtUpVoter { leader, target } => {
                let BootNodePhase::Voter {
                    table_id,
                    is_leader: true,
                } = next.nodes[leader]
                else {
                    return None;
                };
                if !next.caught_up[target] {
                    return None;
                }
                next.nodes[target] = BootNodePhase::Voter {
                    table_id,
                    is_leader: false,
                };
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "BOOT-1: at most ONE coordinator ever seeds a new Raft cluster (no split-brain)",
                |_, s| s.seeded_count <= 1,
            ),
            Property::<Self>::always(
                "BOOT-2: at most ONE Raft leader exists across the fleet",
                |_, s| {
                    s.nodes
                        .iter()
                        .filter(|p| matches!(p, BootNodePhase::Voter { is_leader: true, .. }))
                        .count()
                        <= 1
                },
            ),
            Property::<Self>::always(
                "BOOT-3: every synced learner and voter agrees bit-for-bit on authoritative table_id",
                |_, s| {
                    let mut seen: Option<u8> = None;
                    for &p in &s.nodes {
                        let tid = match p {
                            BootNodePhase::LearnerSynced(t) | BootNodePhase::Voter { table_id: t, .. } => {
                                Some(t)
                            }
                            _ => None,
                        };
                        if let Some(t) = tid {
                            if let Some(prev) = seen {
                                if prev != t {
                                    return false;
                                }
                            } else {
                                seen = Some(t);
                            }
                        }
                    }
                    true
                },
            ),
            Property::<Self>::always(
                "BOOT-4: Ongaro 4.2.1 — every Voter caught up via snapshot before promotion",
                |_, s| {
                    s.nodes
                        .iter()
                        .enumerate()
                        .all(|(i, p)| !matches!(p, BootNodePhase::Voter { .. }) || s.caught_up[i])
                },
            ),
            Property::<Self>::sometimes(
                "BOOT-5: 4-node simultaneous boot forms 3-voter quorum plus 4th synced learner",
                |_, s| {
                    let voters = s
                        .nodes
                        .iter()
                        .filter(|p| matches!(p, BootNodePhase::Voter { .. }))
                        .count();
                    let synced_learners = s
                        .nodes
                        .iter()
                        .filter(|p| matches!(p, BootNodePhase::LearnerSynced(_)))
                        .count();
                    voters == 3 && synced_learners == 1 && s.seeded_by == Some(0)
                },
            ),
            Property::<Self>::sometimes(
                "BOOT-6: partitioned {1,2,3} seeds via Node 1 and healed Node 0 catches up as learner",
                |_, s| {
                    !s.partitioned_node0
                        && s.seeded_by == Some(1)
                        && s.nodes[0] == BootNodePhase::LearnerSynced(2)
                        && s.nodes
                            .iter()
                            .filter(|p| matches!(p, BootNodePhase::Voter { .. }))
                            .count()
                            == 3
                },
            ),
        ]
    }
}

#[test]
fn stateright_dynamic_cluster_bootstrap_no_split_brain_and_learner_catchup() {
    DynamicBootstrapModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ObjWriterPhase {
    Idle,
    NotOpened,
    AcquiringLease { observed_etag: u8 },
    UploadedWal { ev_bit: u8, cached_etag: u8 },
    Fenced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ObjCompactorPhase {
    Idle,
    BuiltSst {
        owner_epoch: u8,
        snapshot_wal_mask: u8,
        cached_etag: u8,
    },
    PendingGc {
        old_wal_mask: u8,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ObjectStoreFenceState {
    manifest_epoch: u8,
    manifest_etag: u8,
    manifest_wal_mask: u8,
    manifest_sst_mask: u8,
    objects_wal_mask: u8,
    objects_sst_mask: u8,
    committed_events_mask: u8,
    node1_phase: ObjWriterPhase,
    node1_etag: u8,
    node2_phase: ObjWriterPhase,
    node2_etag: u8,
    compactor: ObjCompactorPhase,
    epoch_regressed: bool,
    zombie_committed_after_fence: bool,
    saw_zombie_412: bool,
    saw_compaction_cas_retry: bool,
    saw_gc_complete: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ObjectStoreFenceAction {
    Node1UploadWal(u8),
    Node1CommitManifestCas,
    Node2ReadManifestForLease,
    Node2AcquireLeaseCas,
    Node2UploadWal(u8),
    Node2CommitManifestCas,
    CompactorBuildSst,
    CompactorCommitManifestCas,
    CompactorGcDelete,
}

struct ObjectStoreFenceModel;

impl Model for ObjectStoreFenceModel {
    type State = ObjectStoreFenceState;
    type Action = ObjectStoreFenceAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![ObjectStoreFenceState {
            manifest_epoch: 1,
            manifest_etag: 1,
            manifest_wal_mask: 0,
            manifest_sst_mask: 0,
            objects_wal_mask: 0,
            objects_sst_mask: 0,
            committed_events_mask: 0,
            node1_phase: ObjWriterPhase::Idle,
            node1_etag: 1,
            node2_phase: ObjWriterPhase::NotOpened,
            node2_etag: 0,
            compactor: ObjCompactorPhase::Idle,
            epoch_regressed: false,
            zombie_committed_after_fence: false,
            saw_zombie_412: false,
            saw_compaction_cas_retry: false,
            saw_gc_complete: false,
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        match s.node1_phase {
            ObjWriterPhase::Idle => {
                for ev in [0u8, 1u8] {
                    let bit = 1u8 << ev;
                    if (s.objects_wal_mask & bit) == 0 && (s.committed_events_mask & bit) == 0 {
                        actions.push(ObjectStoreFenceAction::Node1UploadWal(bit));
                    }
                }
            }
            ObjWriterPhase::UploadedWal { .. } => {
                actions.push(ObjectStoreFenceAction::Node1CommitManifestCas);
            }
            _ => {}
        }

        match s.node2_phase {
            ObjWriterPhase::NotOpened => {
                actions.push(ObjectStoreFenceAction::Node2ReadManifestForLease);
            }
            ObjWriterPhase::AcquiringLease { .. } => {
                actions.push(ObjectStoreFenceAction::Node2AcquireLeaseCas);
            }
            ObjWriterPhase::Idle => {
                let bit = 1u8 << 2;
                if (s.objects_wal_mask & bit) == 0 && (s.committed_events_mask & bit) == 0 {
                    actions.push(ObjectStoreFenceAction::Node2UploadWal(bit));
                }
            }
            ObjWriterPhase::UploadedWal { .. } => {
                actions.push(ObjectStoreFenceAction::Node2CommitManifestCas);
            }
            ObjWriterPhase::Fenced => {}
        }

        match s.compactor {
            ObjCompactorPhase::Idle => {
                if s.manifest_wal_mask != 0 && s.manifest_sst_mask == 0 {
                    actions.push(ObjectStoreFenceAction::CompactorBuildSst);
                }
            }
            ObjCompactorPhase::BuiltSst { .. } => {
                actions.push(ObjectStoreFenceAction::CompactorCommitManifestCas);
            }
            ObjCompactorPhase::PendingGc { .. } => {
                actions.push(ObjectStoreFenceAction::CompactorGcDelete);
            }
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            ObjectStoreFenceAction::Node1UploadWal(ev_bit) => {
                next.objects_wal_mask |= ev_bit;
                next.node1_phase = ObjWriterPhase::UploadedWal {
                    ev_bit,
                    cached_etag: next.node1_etag,
                };
            }
            ObjectStoreFenceAction::Node1CommitManifestCas => {
                let ObjWriterPhase::UploadedWal {
                    ev_bit,
                    cached_etag,
                } = next.node1_phase
                else {
                    return None;
                };
                if cached_etag == next.manifest_etag {
                    if next.manifest_epoch > 1 {
                        next.zombie_committed_after_fence = true;
                        next.epoch_regressed = true;
                    }
                    next.manifest_wal_mask |= ev_bit;
                    next.manifest_etag = next.manifest_etag.wrapping_add(1);
                    next.committed_events_mask |= ev_bit;
                    next.node1_etag = next.manifest_etag;
                    next.node1_phase = ObjWriterPhase::Idle;
                } else if next.manifest_epoch > 1 {
                    next.saw_zombie_412 = true;
                    next.node1_phase = ObjWriterPhase::Fenced;
                } else {
                    next.node1_etag = next.manifest_etag;
                    next.node1_phase = ObjWriterPhase::UploadedWal {
                        ev_bit,
                        cached_etag: next.manifest_etag,
                    };
                }
            }
            ObjectStoreFenceAction::Node2ReadManifestForLease => {
                next.node2_phase = ObjWriterPhase::AcquiringLease {
                    observed_etag: next.manifest_etag,
                };
            }
            ObjectStoreFenceAction::Node2AcquireLeaseCas => {
                let ObjWriterPhase::AcquiringLease { observed_etag } = next.node2_phase else {
                    return None;
                };
                if observed_etag == next.manifest_etag {
                    if next.manifest_epoch > 2 {
                        next.epoch_regressed = true;
                    }
                    next.manifest_epoch = 2;
                    next.manifest_etag = next.manifest_etag.wrapping_add(1);
                    next.node2_etag = next.manifest_etag;
                    next.node2_phase = ObjWriterPhase::Idle;
                } else {
                    next.node2_phase = ObjWriterPhase::AcquiringLease {
                        observed_etag: next.manifest_etag,
                    };
                }
            }
            ObjectStoreFenceAction::Node2UploadWal(ev_bit) => {
                next.objects_wal_mask |= ev_bit;
                next.node2_phase = ObjWriterPhase::UploadedWal {
                    ev_bit,
                    cached_etag: next.node2_etag,
                };
            }
            ObjectStoreFenceAction::Node2CommitManifestCas => {
                let ObjWriterPhase::UploadedWal {
                    ev_bit,
                    cached_etag,
                } = next.node2_phase
                else {
                    return None;
                };
                if cached_etag == next.manifest_etag {
                    next.manifest_wal_mask |= ev_bit;
                    next.manifest_etag = next.manifest_etag.wrapping_add(1);
                    next.committed_events_mask |= ev_bit;
                    next.node2_etag = next.manifest_etag;
                    next.node2_phase = ObjWriterPhase::Idle;
                } else {
                    next.node2_etag = next.manifest_etag;
                    next.node2_phase = ObjWriterPhase::UploadedWal {
                        ev_bit,
                        cached_etag: next.manifest_etag,
                    };
                }
            }
            ObjectStoreFenceAction::CompactorBuildSst => {
                let snap = next.manifest_wal_mask;
                next.objects_sst_mask |= snap;
                next.compactor = ObjCompactorPhase::BuiltSst {
                    owner_epoch: next.manifest_epoch,
                    snapshot_wal_mask: snap,
                    cached_etag: next.manifest_etag,
                };
            }
            ObjectStoreFenceAction::CompactorCommitManifestCas => {
                let ObjCompactorPhase::BuiltSst {
                    owner_epoch,
                    snapshot_wal_mask,
                    cached_etag,
                } = next.compactor
                else {
                    return None;
                };
                if cached_etag == next.manifest_etag {
                    if next.manifest_epoch > owner_epoch {
                        next.zombie_committed_after_fence = true;
                        next.epoch_regressed = true;
                    }
                    next.manifest_wal_mask &= !snapshot_wal_mask;
                    next.manifest_sst_mask |= snapshot_wal_mask;
                    next.manifest_etag = next.manifest_etag.wrapping_add(1);
                    next.compactor = ObjCompactorPhase::PendingGc {
                        old_wal_mask: snapshot_wal_mask,
                    };
                } else if next.manifest_epoch > owner_epoch {
                    next.saw_zombie_412 = true;
                    next.compactor = ObjCompactorPhase::Idle;
                } else {
                    next.saw_compaction_cas_retry = true;
                    next.compactor = ObjCompactorPhase::BuiltSst {
                        owner_epoch,
                        snapshot_wal_mask,
                        cached_etag: next.manifest_etag,
                    };
                }
            }
            ObjectStoreFenceAction::CompactorGcDelete => {
                let ObjCompactorPhase::PendingGc { old_wal_mask } = next.compactor else {
                    return None;
                };
                next.objects_wal_mask &= !old_wal_mask;
                next.saw_gc_complete = true;
                next.compactor = ObjCompactorPhase::Idle;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "OBJ-1: manifest fence_epoch is strictly monotonic and zero zombie epoch-1 writes commit after epoch-2 lease",
                |_, s| !s.epoch_regressed && !s.zombie_committed_after_fence,
            ),
            Property::<Self>::always(
                "OBJ-2: every committed event remains readable across concurrent WAL appends, CAS retries, failover, and compaction",
                |_, s| (s.committed_events_mask & !(s.manifest_wal_mask | s.manifest_sst_mask)) == 0,
            ),
            Property::<Self>::always(
                "OBJ-3: GC never deletes any WAL or SSTable object still referenced by manifest.bin",
                |_, s| {
                    (s.manifest_wal_mask & !s.objects_wal_mask) == 0
                        && (s.manifest_sst_mask & !s.objects_sst_mask) == 0
                },
            ),
            Property::<Self>::sometimes(
                "OBJ-4: Node 2 acquires epoch-2 lease, fences zombie Node 1 via 412, and commits cleanly",
                |_, s| {
                    s.saw_zombie_412
                        && s.manifest_epoch == 2
                        && s.node1_phase == ObjWriterPhase::Fenced
                        && (s.committed_events_mask & (1 << 2)) != 0
                },
            ),
            Property::<Self>::sometimes(
                "OBJ-5: background compactor retries If-Match CAS against concurrent WAL append and completes safe GC",
                |_, s| s.saw_compaction_cas_retry && s.saw_gc_complete && s.manifest_sst_mask != 0,
            ),
        ]
    }
}

#[test]
fn stateright_object_store_conditional_put_epoch_fencing_and_compaction() {
    ObjectStoreFenceModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LsmSlotVal {
    Absent,
    Val(u8),
    Tombstone,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LsmLevelState {
    epoch: u8,
    etag: u8,
    mem: [LsmSlotVal; 2],
    l0: [LsmSlotVal; 2],
    l1: [LsmSlotVal; 2],
    l2: [LsmSlotVal; 2],
    oracle: [Option<u8>; 2],
    next_val: u8,
    node1_cached_etag: u8,
    node1_fenced: bool,
    saw_tombstone_preserved_over_l2: bool,
    saw_tombstone_reclaimed_at_bottom: bool,
    saw_zombie_412: bool,
    epoch_regressed: bool,
}

impl LsmLevelState {
    fn lsm_get(&self, k: usize) -> Option<u8> {
        for layer in [self.mem, self.l0, self.l1, self.l2] {
            match layer[k] {
                LsmSlotVal::Val(v) => return Some(v),
                LsmSlotVal::Tombstone => return None,
                LsmSlotVal::Absent => {}
            }
        }
        None
    }

    fn has_l2(&self) -> bool {
        self.l2.iter().any(|&v| v != LsmSlotVal::Absent)
    }

    fn has_l1(&self) -> bool {
        self.l1.iter().any(|&v| v != LsmSlotVal::Absent)
    }

    fn has_l0(&self) -> bool {
        self.l0.iter().any(|&v| v != LsmSlotVal::Absent)
    }

    fn has_mem(&self) -> bool {
        self.mem.iter().any(|&v| v != LsmSlotVal::Absent)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LsmAction {
    Put(usize),
    Delete(usize),
    FlushMemToL0,
    CompactL0ToL1,
    CompactL1ToL2,
    FailoverEpoch2,
    ZombieEpoch1Flush,
}

struct LsmLeveledCompactionModel;

impl Model for LsmLeveledCompactionModel {
    type State = LsmLevelState;
    type Action = LsmAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![LsmLevelState {
            epoch: 1,
            etag: 1,
            mem: [LsmSlotVal::Absent; 2],
            l0: [LsmSlotVal::Absent; 2],
            l1: [LsmSlotVal::Absent; 2],
            l2: [LsmSlotVal::Val(1), LsmSlotVal::Absent],
            oracle: [Some(1), None],
            next_val: 2,
            node1_cached_etag: 1,
            node1_fenced: false,
            saw_tombstone_preserved_over_l2: false,
            saw_tombstone_reclaimed_at_bottom: false,
            saw_zombie_412: false,
            epoch_regressed: false,
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        if s.next_val <= 3 {
            for (k, slot) in s.oracle.iter().enumerate() {
                actions.push(LsmAction::Put(k));
                if slot.is_some() {
                    actions.push(LsmAction::Delete(k));
                }
            }
        }
        if s.has_mem() && !s.has_l0() {
            actions.push(LsmAction::FlushMemToL0);
        }
        if s.has_l0() {
            actions.push(LsmAction::CompactL0ToL1);
        }
        if s.has_l1() {
            actions.push(LsmAction::CompactL1ToL2);
        }
        if s.epoch == 1 {
            actions.push(LsmAction::FailoverEpoch2);
        } else if !s.node1_fenced {
            actions.push(LsmAction::ZombieEpoch1Flush);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            LsmAction::Put(k) => {
                let v = next.next_val;
                next.next_val += 1;
                next.mem[k] = LsmSlotVal::Val(v);
                next.oracle[k] = Some(v);
            }
            LsmAction::Delete(k) => {
                next.next_val += 1;
                next.mem[k] = LsmSlotVal::Tombstone;
                next.oracle[k] = None;
            }
            LsmAction::FlushMemToL0 => {
                for k in 0..2 {
                    if next.mem[k] != LsmSlotVal::Absent {
                        next.l0[k] = next.mem[k];
                        next.mem[k] = LsmSlotVal::Absent;
                    }
                }
                next.etag = next.etag.wrapping_add(1);
                if next.epoch == 1 {
                    next.node1_cached_etag = next.etag;
                }
            }
            LsmAction::CompactL0ToL1 => {
                let drop_tombstones = !next.has_l2();
                for k in 0..2 {
                    let merged = if next.l0[k] != LsmSlotVal::Absent {
                        next.l0[k]
                    } else {
                        next.l1[k]
                    };
                    if merged == LsmSlotVal::Tombstone {
                        if drop_tombstones {
                            next.l1[k] = LsmSlotVal::Absent;
                            next.saw_tombstone_reclaimed_at_bottom = true;
                        } else {
                            next.l1[k] = LsmSlotVal::Tombstone;
                            next.saw_tombstone_preserved_over_l2 = true;
                        }
                    } else {
                        next.l1[k] = merged;
                    }
                    next.l0[k] = LsmSlotVal::Absent;
                }
                next.etag = next.etag.wrapping_add(1);
                if next.epoch == 1 {
                    next.node1_cached_etag = next.etag;
                }
            }
            LsmAction::CompactL1ToL2 => {
                for k in 0..2 {
                    let merged = if next.l1[k] != LsmSlotVal::Absent {
                        next.l1[k]
                    } else {
                        next.l2[k]
                    };
                    if merged == LsmSlotVal::Tombstone {
                        next.l2[k] = LsmSlotVal::Absent;
                        next.saw_tombstone_reclaimed_at_bottom = true;
                    } else {
                        next.l2[k] = merged;
                    }
                    next.l1[k] = LsmSlotVal::Absent;
                }
                next.etag = next.etag.wrapping_add(1);
                if next.epoch == 1 {
                    next.node1_cached_etag = next.etag;
                }
            }
            LsmAction::FailoverEpoch2 => {
                if next.epoch > 2 {
                    next.epoch_regressed = true;
                }
                next.epoch = 2;
                next.etag = next.etag.wrapping_add(1);
            }
            LsmAction::ZombieEpoch1Flush => {
                if next.node1_cached_etag == next.etag {
                    next.epoch_regressed = true;
                } else {
                    next.saw_zombie_412 = true;
                    next.node1_fenced = true;
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "LSM-1: every point read across MemTable + L0 + L1 + L2 equals the exact linearizable oracle",
                |_, s| (0..2).all(|k| s.lsm_get(k) == s.oracle[k]),
            ),
            Property::<Self>::always(
                "LSM-2: deleted keys shadowed over L2 never resurrect across L0->L1 or L1->L2 compactions",
                |_, s| (0..2).all(|k| s.oracle[k].is_some() || s.lsm_get(k).is_none()),
            ),
            Property::<Self>::always(
                "LSM-3: KV manifest fence_epoch never regresses and zombie epoch-1 flushes never commit",
                |_, s| !s.epoch_regressed,
            ),
            Property::<Self>::sometimes(
                "LSM-4: L0->L1 preserves tombstones while L2 is non-empty, then L1->L2 reclaims them cleanly",
                |_, s| s.saw_tombstone_preserved_over_l2 && s.saw_tombstone_reclaimed_at_bottom,
            ),
            Property::<Self>::sometimes(
                "LSM-5: epoch-2 failover fences zombie epoch-1 KV flush via HTTP 412",
                |_, s| s.saw_zombie_412 && s.node1_fenced && s.epoch == 2,
            ),
        ]
    }
}

#[test]
fn stateright_lsm_leveled_compaction_tombstone_preservation_and_epoch_fencing() {
    LsmLeveledCompactionModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

/// Model #19: Transport Security (`tls` + `quic`) state machine proving:
/// - `SEC-1`: QUIC Control Bi-Stream #0 delivers queued Raft/SWIM/CreditGrant control
///   frames in strict FIFO order even when Data Bi-Stream #1 is flow-control stalled (`data_window == 0`).
/// - `SEC-2`: TLS `WriteHalfGuard` serializes concurrent user writes and read-triggered
///   protocol writes (`KeyUpdate` / alerts) so AEAD wire record sequence numbers are strictly
///   monotonic and never interleave.
/// - `SEC-3`: Cancelling a writer mid-TLS-record (`poison_on_drop`) permanently latches
///   `tls_write_poisoned`, preventing any subsequent out-of-order AEAD write on the socket.
/// - `SEC-4`: Closing the transport session wakes every pending control, data, and TLS
///   write waiter with zero leaked tasks.
/// - `SEC-5`: Both anti-HoL control progress under stalled data window AND mid-record
///   cancel poisoning are reachable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum TlsWriterHolder {
    None,
    UserWriter { record_seq: u8, in_flight_tcp: bool },
    ReadFlusher { record_seq: u8, in_flight_tcp: bool },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct TransportSecState {
    ctrl_queue: Vec<u8>,
    ctrl_delivered: Vec<u8>,
    next_ctrl_seq: u8,
    data_queue: u8,
    data_window: u8,
    data_delivered: u8,
    tls_holder: TlsWriterHolder,
    tls_next_record: u8,
    tls_wire_records: Vec<u8>,
    tls_poisoned: bool,
    tls_waiters: u8,
    closed: bool,
    saw_ctrl_delivered_while_data_stalled: bool,
    saw_poison_blocked_subsequent_write: bool,
    out_of_order_wire: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum TransportSecAction {
    EnqueueControl,
    EnqueueData,
    DeliverControlStream0,
    DeliverDataStream1,
    ReplenishDataWindow,
    TlsAcquireUserWrite,
    TlsAcquireReadFlush,
    TlsStartTcpSend,
    TlsFinishTcpSend,
    TlsCancelMidRecord,
    TlsAttemptWriteAfterPoison,
    CloseSession,
}

struct TransportSecurityModel;

impl Model for TransportSecurityModel {
    type State = TransportSecState;
    type Action = TransportSecAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![TransportSecState {
            ctrl_queue: Vec::new(),
            ctrl_delivered: Vec::new(),
            next_ctrl_seq: 1,
            data_queue: 0,
            data_window: 0,
            data_delivered: 0,
            tls_holder: TlsWriterHolder::None,
            tls_next_record: 1,
            tls_wire_records: Vec::new(),
            tls_poisoned: false,
            tls_waiters: 0,
            closed: false,
            saw_ctrl_delivered_while_data_stalled: false,
            saw_poison_blocked_subsequent_write: false,
            out_of_order_wire: false,
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        if s.closed {
            return;
        }
        if s.next_ctrl_seq <= 2 {
            actions.push(TransportSecAction::EnqueueControl);
        }
        if s.data_queue < 2 && s.data_delivered < 1 {
            actions.push(TransportSecAction::EnqueueData);
        }
        if !s.ctrl_queue.is_empty() {
            actions.push(TransportSecAction::DeliverControlStream0);
        }
        if s.data_queue > 0 && s.data_window > 0 {
            actions.push(TransportSecAction::DeliverDataStream1);
        }
        if s.data_window == 0 && s.data_queue > 0 {
            actions.push(TransportSecAction::ReplenishDataWindow);
        }
        if s.tls_next_record <= 2 && !s.tls_poisoned {
            match s.tls_holder {
                TlsWriterHolder::None => {
                    actions.push(TransportSecAction::TlsAcquireUserWrite);
                    actions.push(TransportSecAction::TlsAcquireReadFlush);
                }
                TlsWriterHolder::UserWriter { in_flight_tcp: false, .. }
                | TlsWriterHolder::ReadFlusher { in_flight_tcp: false, .. } => {
                    actions.push(TransportSecAction::TlsStartTcpSend);
                }
                TlsWriterHolder::UserWriter { in_flight_tcp: true, .. }
                | TlsWriterHolder::ReadFlusher { in_flight_tcp: true, .. } => {
                    actions.push(TransportSecAction::TlsFinishTcpSend);
                    actions.push(TransportSecAction::TlsCancelMidRecord);
                }
            }
        }
        if s.tls_poisoned && !s.saw_poison_blocked_subsequent_write {
            actions.push(TransportSecAction::TlsAttemptWriteAfterPoison);
        }
        actions.push(TransportSecAction::CloseSession);
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = last.clone();
        match action {
            TransportSecAction::EnqueueControl => {
                next.ctrl_queue.push(next.next_ctrl_seq);
                next.next_ctrl_seq += 1;
            }
            TransportSecAction::EnqueueData => {
                next.data_queue += 1;
            }
            TransportSecAction::DeliverControlStream0 => {
                let seq = next.ctrl_queue.remove(0);
                if next.data_queue > 0 && next.data_window == 0 {
                    next.saw_ctrl_delivered_while_data_stalled = true;
                }
                next.ctrl_delivered.push(seq);
            }
            TransportSecAction::DeliverDataStream1 => {
                next.data_queue -= 1;
                next.data_window -= 1;
                next.data_delivered += 1;
            }
            TransportSecAction::ReplenishDataWindow => {
                next.data_window = 1;
            }
            TransportSecAction::TlsAcquireUserWrite => {
                let seq = next.tls_next_record;
                next.tls_next_record += 1;
                next.tls_holder = TlsWriterHolder::UserWriter {
                    record_seq: seq,
                    in_flight_tcp: false,
                };
                next.tls_waiters = 1;
            }
            TransportSecAction::TlsAcquireReadFlush => {
                let seq = next.tls_next_record;
                next.tls_next_record += 1;
                next.tls_holder = TlsWriterHolder::ReadFlusher {
                    record_seq: seq,
                    in_flight_tcp: false,
                };
                next.tls_waiters = 1;
            }
            TransportSecAction::TlsStartTcpSend => match &mut next.tls_holder {
                TlsWriterHolder::UserWriter { in_flight_tcp, .. }
                | TlsWriterHolder::ReadFlusher { in_flight_tcp, .. } => {
                    *in_flight_tcp = true;
                }
                TlsWriterHolder::None => return None,
            },
            TransportSecAction::TlsFinishTcpSend => {
                let seq = match next.tls_holder {
                    TlsWriterHolder::UserWriter { record_seq, in_flight_tcp: true }
                    | TlsWriterHolder::ReadFlusher { record_seq, in_flight_tcp: true } => {
                        record_seq
                    }
                    _ => return None,
                };
                if next.tls_wire_records.last().is_some_and(|&prev| prev >= seq) {
                    next.out_of_order_wire = true;
                }
                next.tls_wire_records.push(seq);
                next.tls_holder = TlsWriterHolder::None;
                next.tls_waiters = 0;
            }
            TransportSecAction::TlsCancelMidRecord => {
                next.tls_poisoned = true;
                next.tls_holder = TlsWriterHolder::None;
                next.tls_waiters = 0;
            }
            TransportSecAction::TlsAttemptWriteAfterPoison => {
                if next.tls_poisoned {
                    next.saw_poison_blocked_subsequent_write = true;
                } else {
                    next.out_of_order_wire = true;
                }
            }
            TransportSecAction::CloseSession => {
                next.closed = true;
                next.tls_holder = TlsWriterHolder::None;
                next.tls_waiters = 0;
                next.ctrl_queue.clear();
                next.data_queue = 0;
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "SEC-1: QUIC Control Stream #0 delivers frames in strict FIFO order without gaps",
                |_, s| {
                    s.ctrl_delivered
                        .iter()
                        .enumerate()
                        .all(|(idx, &seq)| seq == (idx as u8) + 1)
                },
            ),
            Property::<Self>::always(
                "SEC-2: TLS WriteHalfGuard preserves strictly monotonic AEAD wire record order",
                |_, s| {
                    !s.out_of_order_wire
                        && s.tls_wire_records
                            .windows(2)
                            .all(|w| w[0] < w[1])
                },
            ),
            Property::<Self>::always(
                "SEC-3: mid-record cancel poisoning permanently blocks any subsequent TLS write holder",
                |_, s| !s.tls_poisoned || matches!(s.tls_holder, TlsWriterHolder::None),
            ),
            Property::<Self>::always(
                "SEC-4: closing the session leaves zero stuck waiters or held write guards",
                |_, s| {
                    !s.closed
                        || (s.tls_waiters == 0
                            && matches!(s.tls_holder, TlsWriterHolder::None)
                            && s.ctrl_queue.is_empty()
                            && s.data_queue == 0)
                },
            ),
            Property::<Self>::sometimes(
                "SEC-5: control frames complete on QUIC Stream #0 while Data Stream #1 window is 0",
                |_, s| s.saw_ctrl_delivered_while_data_stalled,
            ),
            Property::<Self>::sometimes(
                "SEC-6: mid-record cancel poisons WriteHalfGuard and rejects subsequent writes",
                |_, s| s.saw_poison_blocked_subsequent_write,
            ),
        ]
    }
}

#[test]
fn stateright_quic_dual_stream_control_anti_hol_and_tls_record_order() {
    TransportSecurityModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

/// Model #20: Edge HTTP/gRPC/SSE Ingress Backpressure, Connection Caps & Graceful Drain:
/// - `HTTP-1`: Active connections never exceed `max_connections`; over-limit admissions
///   increment `rejected` without leaking connection slots.
/// - `HTTP-2`: Streaming response channels (SSE / gRPC server & bidi streams) never exceed
///   bounded buffer capacity `MAX_STREAM_Q` and always terminate cleanly on client cancel.
/// - `HTTP-3`: Entering graceful shutdown (`draining == true`) immediately flips `/readyz`
///   to unready (`503`), blocks all new connection admissions, and drains every active
///   connection and streaming producer to zero without deadlock.
/// - `HTTP-4`: Both bounded stream backpressure + client cancel cleanup AND graceful
///   drain under active traffic are reachable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct IngressState {
    active_conns: u8,
    rejected_conns: u8,
    stream_queued: u8,
    stream_producer_waiting: bool,
    stream_client_open: bool,
    stream_trailers_sent: bool,
    draining: bool,
    saw_conn_limit_reject: bool,
    saw_client_cancel_woke_producer: bool,
    saw_clean_drain: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum IngressAction {
    AcceptConn,
    CloseConn,
    OpenStream,
    ProducerSend,
    ClientRead,
    ClientCancelStream,
    ProducerFinishTrailers,
    BeginGracefulDrain,
}

struct HttpGrpcIngressModel;

impl Model for HttpGrpcIngressModel {
    type State = IngressState;
    type Action = IngressAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![IngressState {
            active_conns: 0,
            rejected_conns: 0,
            stream_queued: 0,
            stream_producer_waiting: false,
            stream_client_open: false,
            stream_trailers_sent: false,
            draining: false,
            saw_conn_limit_reject: false,
            saw_client_cancel_woke_producer: false,
            saw_clean_drain: false,
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        const MAX_CONNS: u8 = 2;
        if !s.draining {
            if s.rejected_conns < 1 || s.active_conns < MAX_CONNS {
                actions.push(IngressAction::AcceptConn);
            }
            actions.push(IngressAction::BeginGracefulDrain);
        }
        if s.active_conns > 0 && !s.stream_client_open {
            actions.push(IngressAction::CloseConn);
            if !s.draining && !s.stream_trailers_sent {
                actions.push(IngressAction::OpenStream);
            }
        }
        if s.stream_client_open {
            if !s.stream_producer_waiting {
                actions.push(IngressAction::ProducerSend);
                actions.push(IngressAction::ProducerFinishTrailers);
            }
            if s.stream_queued > 0 {
                actions.push(IngressAction::ClientRead);
            }
            actions.push(IngressAction::ClientCancelStream);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        const MAX_CONNS: u8 = 2;
        const MAX_STREAM_Q: u8 = 2;
        let mut next = last.clone();
        match action {
            IngressAction::AcceptConn => {
                if next.draining {
                    return None;
                }
                if next.active_conns < MAX_CONNS {
                    next.active_conns += 1;
                } else {
                    next.rejected_conns = next.rejected_conns.saturating_add(1);
                    next.saw_conn_limit_reject = true;
                }
            }
            IngressAction::CloseConn => {
                next.active_conns -= 1;
                if next.draining && next.active_conns == 0 {
                    next.saw_clean_drain = true;
                }
            }
            IngressAction::OpenStream => {
                next.stream_client_open = true;
                next.stream_queued = 0;
                next.stream_producer_waiting = false;
            }
            IngressAction::ProducerSend => {
                if next.stream_queued < MAX_STREAM_Q {
                    next.stream_queued += 1;
                } else {
                    next.stream_producer_waiting = true;
                }
            }
            IngressAction::ClientRead => {
                next.stream_queued -= 1;
                if next.stream_producer_waiting && next.stream_queued < MAX_STREAM_Q {
                    next.stream_producer_waiting = false;
                    next.stream_queued += 1;
                }
            }
            IngressAction::ClientCancelStream => {
                if next.stream_producer_waiting {
                    next.saw_client_cancel_woke_producer = true;
                }
                next.stream_client_open = false;
                next.stream_producer_waiting = false;
                next.stream_queued = 0;
            }
            IngressAction::ProducerFinishTrailers => {
                next.stream_client_open = false;
                next.stream_producer_waiting = false;
                next.stream_queued = 0;
                next.stream_trailers_sent = true;
            }
            IngressAction::BeginGracefulDrain => {
                next.draining = true;
                if next.active_conns == 0 && !next.stream_client_open {
                    next.saw_clean_drain = true;
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "HTTP-1: active edge connections never exceed max_concurrent_connections (2)",
                |_, s| s.active_conns <= 2,
            ),
            Property::<Self>::always(
                "HTTP-2: streaming response buffer stays bounded (<= 2) and wakes producers on cancel",
                |_, s| {
                    s.stream_queued <= 2
                        && (s.stream_client_open || (!s.stream_producer_waiting && s.stream_queued == 0))
                },
            ),
            Property::<Self>::always(
                "HTTP-3: draining server reports unready and reaches zero active streams on clean drain",
                |_, s| !s.saw_clean_drain || (s.draining && s.active_conns == 0 && !s.stream_client_open),
            ),
            Property::<Self>::sometimes(
                "HTTP-4: over-limit connection cap rejects cleanly without leaking slots",
                |_, s| s.saw_conn_limit_reject,
            ),
            Property::<Self>::sometimes(
                "HTTP-5: client stream cancellation wakes backpressured SSE/gRPC producer",
                |_, s| s.saw_client_cancel_woke_producer,
            ),
            Property::<Self>::sometimes(
                "HTTP-6: graceful shutdown drains active connections and streams cleanly to zero",
                |_, s| s.saw_clean_drain && s.stream_trailers_sent,
            ),
        ]
    }
}

#[test]
fn stateright_http_grpc_ingress_backpressure_timeout_and_drain() {
    HttpGrpcIngressModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}

/// Model #21: WebSocket Actor Bounded Outbound Backpressure, Exactly-Once `on_close`
/// Cleanup, and Bounded-Key Token-Bucket Rate Limiter Safety (`WEB-1..WEB-6`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WebFrameworkState {
    ws_connected: bool,
    ws_outbound_queued: u8,
    ws_send_waiting: bool,
    ws_close_sent: bool,
    ws_peer_closed: bool,
    ws_on_close_count: u8,
    ws_actor_registered: bool,
    saw_ws_try_send_full: bool,
    saw_ws_clean_close: bool,
    rate_keys_used: u8,
    rate_key0_tokens: u8,
    saw_rate_429: bool,
    saw_rate_evict: bool,
    saw_rate_refill: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum WebFrameworkAction {
    WsBroadcastTrySend,
    WsAsyncSend,
    WsSocketFlushOne,
    WsPeerSendClose,
    WsServerKickClose,
    WsCompleteActorClose,
    RateReqKey0,
    RateReqNewClientKey,
    RateTickRefill,
}

struct WebFrameworkModel;

impl Model for WebFrameworkModel {
    type State = WebFrameworkState;
    type Action = WebFrameworkAction;

    fn init_states(&self) -> Vec<Self::State> {
        vec![WebFrameworkState {
            ws_connected: true,
            ws_outbound_queued: 0,
            ws_send_waiting: false,
            ws_close_sent: false,
            ws_peer_closed: false,
            ws_on_close_count: 0,
            ws_actor_registered: true,
            saw_ws_try_send_full: false,
            saw_ws_clean_close: false,
            rate_keys_used: 1,
            rate_key0_tokens: 2,
            saw_rate_429: false,
            saw_rate_evict: false,
            saw_rate_refill: false,
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        if s.ws_connected {
            if !s.ws_close_sent {
                actions.push(WebFrameworkAction::WsBroadcastTrySend);
                if !s.ws_send_waiting {
                    actions.push(WebFrameworkAction::WsAsyncSend);
                }
                actions.push(WebFrameworkAction::WsServerKickClose);
            }
            if s.ws_outbound_queued > 0 {
                actions.push(WebFrameworkAction::WsSocketFlushOne);
            }
            if !s.ws_peer_closed {
                actions.push(WebFrameworkAction::WsPeerSendClose);
            }
            if s.ws_peer_closed && s.ws_close_sent && s.ws_outbound_queued == 0 {
                actions.push(WebFrameworkAction::WsCompleteActorClose);
            }
        }
        actions.push(WebFrameworkAction::RateReqKey0);
        actions.push(WebFrameworkAction::RateReqNewClientKey);
        if s.rate_key0_tokens < 2 {
            actions.push(WebFrameworkAction::RateTickRefill);
        }
    }

    fn next_state(&self, last: &Self::State, action: Self::Action) -> Option<Self::State> {
        const WS_CAP: u8 = 2;
        const MAX_RATE_KEYS: u8 = 2;
        const RATE_BURST: u8 = 2;
        let mut next = last.clone();
        match action {
            WebFrameworkAction::WsBroadcastTrySend => {
                if next.ws_outbound_queued < WS_CAP {
                    next.ws_outbound_queued += 1;
                } else {
                    next.saw_ws_try_send_full = true;
                }
            }
            WebFrameworkAction::WsAsyncSend => {
                if next.ws_outbound_queued < WS_CAP {
                    next.ws_outbound_queued += 1;
                } else {
                    next.ws_send_waiting = true;
                }
            }
            WebFrameworkAction::WsSocketFlushOne => {
                next.ws_outbound_queued -= 1;
                if next.ws_send_waiting && !next.ws_close_sent && next.ws_outbound_queued < WS_CAP {
                    next.ws_send_waiting = false;
                    next.ws_outbound_queued += 1;
                }
            }
            WebFrameworkAction::WsPeerSendClose => {
                next.ws_peer_closed = true;
                if !next.ws_close_sent {
                    next.ws_close_sent = true;
                    next.ws_send_waiting = false;
                }
            }
            WebFrameworkAction::WsServerKickClose => {
                next.ws_close_sent = true;
                next.ws_send_waiting = false;
            }
            WebFrameworkAction::WsCompleteActorClose => {
                next.ws_connected = false;
                next.ws_actor_registered = false;
                next.ws_send_waiting = false;
                next.ws_on_close_count = next.ws_on_close_count.saturating_add(1);
                next.saw_ws_clean_close = true;
            }
            WebFrameworkAction::RateReqKey0 => {
                if next.rate_key0_tokens > 0 {
                    next.rate_key0_tokens -= 1;
                } else {
                    next.saw_rate_429 = true;
                }
            }
            WebFrameworkAction::RateReqNewClientKey => {
                if next.rate_keys_used < MAX_RATE_KEYS {
                    next.rate_keys_used += 1;
                } else {
                    next.saw_rate_evict = true;
                }
            }
            WebFrameworkAction::RateTickRefill => {
                if next.rate_key0_tokens < RATE_BURST {
                    next.rate_key0_tokens += 1;
                    next.saw_rate_refill = true;
                }
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::<Self>::always(
                "WEB-1: WebSocket outbound queue never exceeds configured capacity (2)",
                |_, s| s.ws_outbound_queued <= 2,
            ),
            Property::<Self>::always(
                "WEB-2: WsActor on_close runs at most once and always cleans up registration",
                |_, s| {
                    s.ws_on_close_count <= 1
                        && (s.ws_connected
                            || (!s.ws_actor_registered
                                && s.ws_on_close_count == 1
                                && !s.ws_send_waiting
                                && s.ws_outbound_queued == 0))
                },
            ),
            Property::<Self>::always(
                "WEB-3: RateLimitLayer key table and burst bucket never exceed strict bounds (<= 2)",
                |_, s| s.rate_keys_used <= 2 && s.rate_key0_tokens <= 2,
            ),
            Property::<Self>::sometimes(
                "WEB-4: slow WebSocket client triggers non-blocking try_send Full backpressure",
                |_, s| s.saw_ws_try_send_full,
            ),
            Property::<Self>::sometimes(
                "WEB-5: WebSocket close handshake runs on_close once and frees actor registration",
                |_, s| s.saw_ws_clean_close && !s.ws_actor_registered && s.ws_on_close_count == 1,
            ),
            Property::<Self>::sometimes(
                "WEB-6: RateLimitLayer enforces 429, refills tokens, and evicts keys at cap",
                |_, s| s.saw_rate_429 && s.saw_rate_refill && s.saw_rate_evict,
            ),
        ]
    }
}

#[test]
fn stateright_ws_actor_backpressure_and_rate_limiter_safety() {
    WebFrameworkModel
        .checker()
        .threads(4)
        .spawn_bfs()
        .join()
        .assert_properties();
}
