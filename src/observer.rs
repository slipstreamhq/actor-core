//! Erlang `sys:get_status` and `:observer` live runtime introspection snapshots.
//!
//! Pure `#![no_std]` + `alloc` (`#![forbid(unsafe_code)]`, zero external deps) data types
//! shared between `actor-core` (`SimRuntime`, `LocalShardRegion`, `LocalRef`)
//! and `glommio-actors` (`LocalActorSystem`, `ShardedSystem`, `ClusterNode`).

use alloc::{string::String, vec::Vec};
use core::fmt;

use crate::{
    id::{ActorId, Incarnation, NodeId, ShardId},
    mailbox::MailboxMetrics,
    remote::{
        membership::MemberRecord,
        raft::{RaftRole, TabletMigration},
        topology::{NodeEpoch, RouteEpoch, TabletId, TabletOwner},
    },
    trace::TraceContext,
};

/// Maximum concurrent out-of-band `sys:get_status` queries buffered per actor mailbox.
pub const MAX_PENDING_SYS_QUERIES: usize = 64;

/// Maximum top-N mailbox or entity rows returned by an `:observer` snapshot query.
pub const MAX_OBSERVER_TOP_ENTRIES: usize = 1_024;

/// Live out-of-band status snapshot returned by Erlang `sys:get_status`-style actor inspection
/// (`LocalRef::sys_status`, `ActorRef::sys_status`, `LocalActorSystem::inspect_actor`,
/// `ShardedSystem::inspect_actor`).
///
/// Delivered over the actor's priority system lane so even a 100%-full user mailbox responds
/// promptly without waiting behind queued user traffic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorSysStatus {
    /// Logical identifier of the inspected actor.
    pub actor_id: ActorId,
    /// Current restart incarnation of the actor.
    pub incarnation: Incarnation,
    /// Rust concrete type name of the actor (`core::any::type_name::<A>()`).
    pub type_name: &'static str,
    /// Point-in-time mailbox depth and lifetime counters.
    pub mailbox: MailboxMetrics,
    /// Number of messages currently held in the actor's [`crate::StashBuffer`].
    pub stash_len: usize,
    /// Number of unstashed messages queued for FIFO replay.
    pub replay_len: usize,
    /// Number of active timers (scheduled + keyed) owned by this actor.
    pub active_timers: usize,
    /// Direct child actor identifiers supervised by this actor.
    pub child_ids: Vec<ActorId>,
    /// Number of active bidirectional OTP links attached to this actor.
    pub link_count: usize,
    /// Whether `trap_exit` is currently enabled on this actor.
    pub traps_exit: bool,
    /// Active W3C [`TraceContext`] if an ambient trace was attached.
    pub current_trace: Option<TraceContext>,
    /// Optional actor-specific status summary returned by [`crate::Actor::sys_status`].
    pub custom_state: Option<String>,
}

impl fmt::Display for ActorSysStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "actor={} inc={} type={} mailbox={}/{} (hwm={} enq={} drop={}) stash={}+{} timers={} children={} links={} trap_exit={}",
            self.actor_id,
            self.incarnation.as_u32(),
            self.type_name,
            self.mailbox.user_len,
            self.mailbox.capacity,
            self.mailbox.high_water_mark,
            self.mailbox.enqueued_total,
            self.mailbox.dropped_total,
            self.stash_len,
            self.replay_len,
            self.active_timers,
            self.child_ids.len(),
            self.link_count,
            self.traps_exit,
        )?;
        if let Some(tc) = self.current_trace {
            write!(f, " trace={tc}")?;
        }
        if let Some(state) = &self.custom_state {
            write!(f, " state={state}")?;
        }
        Ok(())
    }
}

/// Non-blocking summary of a single actor's mailbox metrics collected for `:observer` rankings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActorMailboxEntry {
    /// Actor identifier.
    pub actor_id: ActorId,
    /// Rust concrete type name of the actor.
    pub type_name: &'static str,
    /// Snapshot of mailbox depth and lifetime counters.
    pub mailbox: MailboxMetrics,
}

impl ActorMailboxEntry {
    /// Deterministic descending sort key prioritizing current backlog, peak HWM, and total volume.
    #[inline]
    pub fn hotness_key(&self) -> (usize, usize, u64, ActorId) {
        (
            self.mailbox.user_len,
            self.mailbox.high_water_mark,
            self.mailbox.enqueued_total,
            self.actor_id,
        )
    }
}

/// Lifecycle state of an entity inside a sharded region.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntityLifecycleState {
    /// Entity actor is running and receiving messages.
    Active,
    /// Entity actor is executing async `on_stop` passivation while buffering incoming messages.
    Passivating,
}

/// Non-blocking `:observer` entry describing a single active or passivating sharded entity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityObserverEntry {
    /// Owning shard identifier.
    pub shard: ShardId,
    /// Region type or label owning this entity.
    pub region_name: String,
    /// Formatted entity key (`Debug` representation).
    pub entity_key: String,
    /// Underlying entity actor identifier (present while `Active`).
    pub actor_id: Option<ActorId>,
    /// Current lifecycle state (`Active` or `Passivating`).
    pub state: EntityLifecycleState,
    /// Mailbox metrics (zeroed while `Passivating`).
    pub mailbox: MailboxMetrics,
    /// Number of buffered messages awaiting reactivation while `Passivating`.
    pub passivating_buffered: usize,
}

impl EntityObserverEntry {
    /// Deterministic descending sort key prioritizing live queue depth, passivating buffer, HWM, and volume.
    #[inline]
    pub fn hotness_key(&self) -> (usize, usize, usize, u64) {
        (
            self.mailbox.user_len,
            self.passivating_buffered,
            self.mailbox.high_water_mark,
            self.mailbox.enqueued_total,
        )
    }
}

/// Per-shard `:observer` snapshot of one [`crate::LocalShardRegion`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegionObserverSnapshot {
    /// Owning shard identifier.
    pub shard: ShardId,
    /// Entity actor type name or logical region name.
    pub region_name: String,
    /// Number of currently active entity actors on this shard.
    pub active_entities: usize,
    /// Number of entities currently executing async `on_stop` passivation.
    pub passivating_entities: usize,
    /// Configured `max_entities` LRU cap on this shard, if any.
    pub max_entities: Option<usize>,
    /// Hottest entities on this shard (sorted descending by queue depth / volume).
    pub top_entities: Vec<EntityObserverEntry>,
}

/// Per-shard `:observer` snapshot capturing live actors, top mailboxes, and shard regions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardObserverSnapshot {
    /// Node hosting this shard.
    pub node: NodeId,
    /// Shard identifier.
    pub shard: ShardId,
    /// Total root actors spawned over this shard's lifetime.
    pub spawned_actors: u64,
    /// Number of currently live tracked root actors on this shard.
    pub active_actors: usize,
    /// Cumulative dead letters observed on this shard.
    pub dead_letters: u64,
    /// Sum of queued user messages across tracked actors on this shard.
    pub total_queued_messages: usize,
    /// Cumulative messages enqueued across tracked actors on this shard.
    pub total_enqueued: u64,
    /// Cumulative messages dropped under `DropOldest` across tracked actors.
    pub total_dropped: u64,
    /// Top-N hottest actor mailboxes on this shard.
    pub top_mailboxes: Vec<ActorMailboxEntry>,
    /// Per-region snapshots registered on this shard.
    pub regions: Vec<RegionObserverSnapshot>,
}

/// Multi-shard node-level `:observer` snapshot aggregating all Glommio shards.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemObserverSnapshot {
    /// Local node identifier.
    pub node: NodeId,
    /// Per-shard snapshots ordered by [`ShardId`].
    pub shards: Vec<ShardObserverSnapshot>,
    /// Aggregate live root actors across all shards.
    pub total_active_actors: usize,
    /// Aggregate live active entities across all registered regions and shards.
    pub total_active_entities: usize,
    /// Aggregate passivating entities across all registered regions and shards.
    pub total_passivating_entities: usize,
    /// Aggregate queued user messages across tracked actors on all shards.
    pub total_queued_messages: usize,
    /// Aggregate dead letters across all shards.
    pub total_dead_letters: u64,
    /// Global top-N hottest actor mailboxes across all shards.
    pub top_mailboxes: Vec<ActorMailboxEntry>,
    /// Global top-N hottest sharded entities across all shards.
    pub top_entities: Vec<EntityObserverEntry>,
}

impl fmt::Display for SystemObserverSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== actor-core observer (node={} shards={} actors={} entities={}+{}p queued={} dead_letters={}) ===",
            self.node.as_u32(),
            self.shards.len(),
            self.total_active_actors,
            self.total_active_entities,
            self.total_passivating_entities,
            self.total_queued_messages,
            self.total_dead_letters,
        )?;
        for s in &self.shards {
            writeln!(
                f,
                "  shard {:>2}: actors={} queued={} enq={} drop={} dead_letters={} regions={}",
                s.shard.as_u16(),
                s.active_actors,
                s.total_queued_messages,
                s.total_enqueued,
                s.total_dropped,
                s.dead_letters,
                s.regions.len(),
            )?;
        }
        if !self.top_mailboxes.is_empty() {
            writeln!(f, "  top mailboxes:")?;
            for m in &self.top_mailboxes {
                writeln!(
                    f,
                    "    {} [{}] len={}/{} hwm={} enq={} drop={}",
                    m.actor_id,
                    m.type_name,
                    m.mailbox.user_len,
                    m.mailbox.capacity,
                    m.mailbox.high_water_mark,
                    m.mailbox.enqueued_total,
                    m.mailbox.dropped_total,
                )?;
            }
        }
        if !self.top_entities.is_empty() {
            writeln!(f, "  top entities:")?;
            for e in &self.top_entities {
                writeln!(
                    f,
                    "    shard={} region={} key={} state={:?} len={}/{} enq={} passivating_buf={}",
                    e.shard.as_u16(),
                    e.region_name,
                    e.entity_key,
                    e.state,
                    e.mailbox.user_len,
                    e.mailbox.capacity,
                    e.mailbox.enqueued_total,
                    e.passivating_buffered,
                )?;
            }
        }
        Ok(())
    }
}

/// Live Raft control-plane introspection snapshot for cluster `:observer` dumps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftObserverSnapshot {
    /// Current Raft role (`Follower`, `Candidate`, `Leader`).
    pub role: RaftRole,
    /// Current Raft election term.
    pub term: u64,
    /// Currently known Raft leader node, if any.
    pub leader_id: Option<NodeId>,
    /// Highest committed Raft log index.
    pub commit_index: u64,
    /// Highest applied Raft log index.
    pub last_applied: u64,
    /// Last Raft log index (including compacted snapshot prefix).
    pub last_log_index: u64,
    /// Active Raft voter node identifiers.
    pub voters: Vec<NodeId>,
    /// Active in-flight two-phase tablet migrations.
    pub migrations: Vec<TabletMigration>,
}

/// Cluster-wide `:observer` topology, membership, Raft, CRDT, and local shard snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterObserverSnapshot {
    /// Logical cluster identifier.
    pub cluster_id: u64,
    /// Local node identifier.
    pub node_id: NodeId,
    /// Local boot incarnation epoch.
    pub node_epoch: NodeEpoch,
    /// Local multi-shard system observer snapshot.
    pub local_system: SystemObserverSnapshot,
    /// Live SWIM gossip membership table.
    pub members: Vec<MemberRecord>,
    /// Monotonically quarantined `(NodeId, NodeEpoch)` entries.
    pub quarantined_nodes: Vec<(NodeId, NodeEpoch)>,
    /// Active topology fencing epoch.
    pub topology_epoch: RouteEpoch,
    /// Authoritative virtual-tablet owner assignments.
    pub tablet_owners: Vec<(TabletId, TabletOwner)>,
    /// Live Raft control-plane state when backed by a Raft topology provider.
    pub raft: Option<RaftObserverSnapshot>,
    /// Number of locally stored distributed-data CRDT keys.
    pub crdt_keys: usize,
    /// Cumulative remote frames sent across all peer links.
    pub frames_sent: u64,
    /// Cumulative remote frames received across all peer links.
    pub frames_received: u64,
    /// Currently connected remote peer links.
    pub active_peer_links: usize,
    /// Currently active remote `watch` subscriptions.
    pub active_remote_watches: usize,
}

impl fmt::Display for ClusterObserverSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "=== cluster observer (cluster={} node={} epoch={} topo_epoch={} members={} quarantined={} tablets={} crdts={} links={}) ===",
            self.cluster_id,
            self.node_id.as_u32(),
            self.node_epoch.as_u64(),
            self.topology_epoch.as_u64(),
            self.members.len(),
            self.quarantined_nodes.len(),
            self.tablet_owners.len(),
            self.crdt_keys,
            self.active_peer_links,
        )?;
        if let Some(raft) = &self.raft {
            writeln!(
                f,
                "  raft: role={:?} term={} leader={:?} commit={} applied={} last_log={} voters={} migrations={}",
                raft.role,
                raft.term,
                raft.leader_id.map(NodeId::as_u32),
                raft.commit_index,
                raft.last_applied,
                raft.last_log_index,
                raft.voters.len(),
                raft.migrations.len(),
            )?;
        }
        write!(f, "{}", self.local_system)
    }
}
