//! `#![no_std]` SWIM gossip membership, Hayashibara Phi-accrual failure detection,
//! and monotonic `NodeEpoch` quarantine state machines (Horizon 2.2).
//!
//! Delegates the runtime-agnostic protocol logic to [`swim_core`] while preserving
//! `actor-core`'s strongly typed [`NodeId`], [`NodeEpoch`], [`Instant`],
//! and shard-count metadata surface.
//!
//! Strictly separates **advisory liveness** (`Reachable <-> Unreachable`, reversible
//! via SWIM + Phi-accrual) from **authoritative quarantine / `Down`** (`Quarantined`,
//! irreversible and monotonic per `(NodeId, NodeEpoch)` — invariant `H2-4`):
//! - In CP mode ([`DowningPolicy::Manual`]), SWIM + Phi-accrual never unilaterally
//!   quarantines nodes or reassigns stateful tablets; an external quorum authority
//!   (Milestone 2.3 symmetric Raft topology) or operator commits quarantine via
//!   [`SwimMembership::quarantine_node`].
//! - In dev / AP mode ([`DowningPolicy::UnreachableTimeout`]), peers that stay
//!   continuously unreachable past the configured grace duration transition into
//!   the monotonic [`QuarantineTable`] automatically.

use alloc::vec::Vec;
use core::{fmt, net::SocketAddr};

pub use swim_core::{
    DEFAULT_MAX_QUARANTINE_ENTRIES, DowningPolicy, MAX_GOSSIP_DIGEST_MEMBERS, MemberStatus,
    PhiAccrualConfig, SwimConfig,
};

use crate::{id::NodeId, remote::topology::NodeEpoch, runtime::Instant};

#[inline]
const fn to_core_instant(ts: Instant) -> swim_core::Instant {
    swim_core::Instant::from_nanos(ts.as_nanos())
}

#[inline]
const fn from_core_instant(ts: swim_core::Instant) -> Instant {
    Instant::from_nanos(ts.as_nanos())
}

/// Pure `#![no_std]` Hayashibara Phi-accrual failure detector using a bounded
/// sliding window of inter-arrival heartbeat intervals.
#[derive(Clone, Debug)]
pub struct PhiAccrualDetector {
    inner: swim_core::PhiAccrualDetector,
}

impl PhiAccrualDetector {
    /// Creates a new detector seeded with `config`.
    pub fn new(config: PhiAccrualConfig) -> Self {
        Self {
            inner: swim_core::PhiAccrualDetector::new(config),
        }
    }

    /// Returns the detector configuration.
    #[inline]
    pub const fn config(&self) -> PhiAccrualConfig {
        self.inner.config()
    }

    /// Returns the timestamp of the last recorded heartbeat, if any.
    #[inline]
    pub const fn last_heartbeat(&self) -> Option<Instant> {
        match self.inner.last_heartbeat() {
            Some(ts) => Some(from_core_instant(ts)),
            None => None,
        }
    }

    /// Records a heartbeat arrival at `now`, updating the sliding arrival window.
    #[inline]
    pub fn heartbeat(&mut self, now: Instant) {
        self.inner.heartbeat(to_core_instant(now));
    }

    /// Computes the current suspicion value `phi` at timestamp `now`.
    ///
    /// Returns `0.0` if no heartbeat has been observed yet or if `now` is within
    /// `acceptable_heartbeat_pause` of the last heartbeat.
    #[inline]
    pub fn phi(&self, now: Instant) -> f64 {
        self.inner.phi(to_core_instant(now))
    }

    /// Returns `true` if `phi(now) < config.threshold` (peer considered available).
    #[inline]
    pub fn is_available(&self, now: Instant) -> bool {
        self.inner.is_available(to_core_instant(now))
    }
}

/// Gossiped cluster member state record exchanged in SWIM `GossipPing`/`GossipAck` frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemberRecord {
    /// Cluster node identifier.
    pub node_id: NodeId,
    /// Monotonic boot incarnation of this node.
    pub node_epoch: NodeEpoch,
    /// Routable listening socket address of this node.
    pub addr: SocketAddr,
    /// Number of Glommio shards hosted by this node.
    pub num_shards: u16,
    /// Current SWIM status.
    pub status: MemberStatus,
    /// Monotonic SWIM incarnation number for refuting false suspicions.
    pub incarnation: u64,
}

#[inline]
const fn to_core_record(rec: MemberRecord) -> swim_core::MemberRecord<NodeId, u16> {
    swim_core::MemberRecord {
        node_id: rec.node_id,
        node_epoch: rec.node_epoch.as_u64(),
        addr: rec.addr,
        meta: rec.num_shards,
        status: rec.status,
        incarnation: rec.incarnation,
    }
}

#[inline]
const fn from_core_record(rec: swim_core::MemberRecord<NodeId, u16>) -> MemberRecord {
    MemberRecord {
        node_id: rec.node_id,
        node_epoch: NodeEpoch(rec.node_epoch),
        addr: rec.addr,
        num_shards: rec.meta,
        status: rec.status,
        incarnation: rec.incarnation,
    }
}

/// Bounded monotonic quarantine table enforcing invariant `H2-4`
/// (`FailureDetectorToDownConsistency`).
///
/// Tracks per-`NodeId` quarantined epochs as a monotonic watermark (`quarantined_up_to`)
/// so no quarantined `(NodeId, NodeEpoch)` can ever be resurrected, while still
/// allowing a freshly restarted node with a strictly newer `NodeEpoch` to rejoin cleanly.
#[derive(Clone, Debug, Default)]
pub struct QuarantineTable {
    inner: swim_core::QuarantineTable<NodeId>,
}

impl QuarantineTable {
    /// Creates a bounded quarantine table retaining at most `max_entries` distinct node records.
    pub fn new(max_entries: usize) -> Self {
        Self {
            inner: swim_core::QuarantineTable::new(max_entries),
        }
    }

    /// Permanently fences `(node, epoch)` and all older epochs (`<= epoch`) for `node`.
    ///
    /// Returns `true` if the quarantine watermark advanced.
    #[inline]
    pub fn quarantine(&mut self, node: NodeId, epoch: NodeEpoch) -> bool {
        self.inner.quarantine(node, epoch.as_u64())
    }

    /// Returns `true` if `(node, epoch)` has been quarantined (i.e. `epoch <= watermark`).
    #[inline]
    pub fn is_quarantined(&self, node: NodeId, epoch: NodeEpoch) -> bool {
        self.inner.is_quarantined(node, epoch.as_u64())
    }

    /// Returns the highest quarantined [`NodeEpoch`] recorded for `node`, if any.
    #[inline]
    pub fn quarantined_epoch(&self, node: NodeId) -> Option<NodeEpoch> {
        self.inner.quarantined_epoch(node).map(NodeEpoch)
    }

    /// Returns the number of tracked quarantined nodes.
    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns `true` if no nodes are quarantined.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Returns all currently quarantined `(NodeId, NodeEpoch)` watermark entries ordered by [`NodeId`].
    pub fn entries(&self) -> Vec<(NodeId, NodeEpoch)> {
        self.inner
            .entries()
            .into_iter()
            .map(|(node, epoch)| (node, NodeEpoch(epoch)))
            .collect()
    }
}

/// High-level cluster membership events emitted by [`SwimMembership`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterEvent {
    /// A previously unknown cluster peer was discovered via seed or gossip.
    MemberJoined(MemberRecord),
    /// An existing peer's address, shard count, or epoch changed.
    MemberUpdated(MemberRecord),
    /// A peer became reachable (or recovered from advisory `Unreachable`/`Suspect`).
    MemberReachable {
        /// Peer node identifier.
        node_id: NodeId,
        /// Peer boot epoch.
        node_epoch: NodeEpoch,
    },
    /// A peer crossed the Phi-accrual suspicion threshold or SWIM timeout (reversible).
    MemberUnreachable {
        /// Peer node identifier.
        node_id: NodeId,
        /// Peer boot epoch.
        node_epoch: NodeEpoch,
    },
    /// A peer incarnation was permanently quarantined / declared down (monotonic `H2-4`).
    MemberQuarantined {
        /// Quarantined peer node identifier.
        node_id: NodeId,
        /// Quarantined peer boot epoch.
        node_epoch: NodeEpoch,
    },
}

/// Side-effect actions produced by [`SwimMembership`] for the transport driver to execute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SwimAction {
    /// Send a direct `GossipPing` to `target` carrying `digest`.
    SendPing {
        /// Target peer node identifier.
        target: NodeId,
        /// Target peer socket address.
        addr: SocketAddr,
        /// Probe sequence number.
        seq: u64,
        /// Bounded piggybacked gossip digest.
        digest: Vec<MemberRecord>,
    },
    /// Ask `proxy` to indirectly probe `target` on our behalf.
    SendPingReq {
        /// Proxy peer node identifier.
        proxy: NodeId,
        /// Proxy peer socket address.
        proxy_addr: SocketAddr,
        /// Probe sequence number.
        seq: u64,
        /// Suspected target node identifier.
        target: NodeId,
        /// Suspected target socket address.
        target_addr: SocketAddr,
    },
    /// Upsert peer address in the transport's peer directory.
    UpsertPeer {
        /// Peer node identifier.
        node_id: NodeId,
        /// Peer socket address.
        addr: SocketAddr,
    },
    /// Tear down outbound links and fire remote `Down` watches for a quarantined incarnation.
    QuarantinePeer {
        /// Quarantined peer node identifier.
        node_id: NodeId,
        /// Quarantined peer boot epoch.
        node_epoch: NodeEpoch,
    },
    /// Broadcast a [`ClusterEvent`] to local subscribers and topology providers.
    EmitEvent(ClusterEvent),
}

fn from_core_event(event: swim_core::ClusterEvent<NodeId, u16>) -> ClusterEvent {
    match event {
        swim_core::ClusterEvent::MemberJoined(rec) => {
            ClusterEvent::MemberJoined(from_core_record(rec))
        }
        swim_core::ClusterEvent::MemberUpdated(rec) => {
            ClusterEvent::MemberUpdated(from_core_record(rec))
        }
        swim_core::ClusterEvent::MemberReachable {
            node_id,
            node_epoch,
        } => ClusterEvent::MemberReachable {
            node_id,
            node_epoch: NodeEpoch(node_epoch),
        },
        swim_core::ClusterEvent::MemberUnreachable {
            node_id,
            node_epoch,
        } => ClusterEvent::MemberUnreachable {
            node_id,
            node_epoch: NodeEpoch(node_epoch),
        },
        swim_core::ClusterEvent::MemberQuarantined {
            node_id,
            node_epoch,
        } => ClusterEvent::MemberQuarantined {
            node_id,
            node_epoch: NodeEpoch(node_epoch),
        },
    }
}

fn from_core_action(action: swim_core::SwimAction<NodeId, u16>) -> SwimAction {
    match action {
        swim_core::SwimAction::SendPing {
            target,
            addr,
            seq,
            digest,
        } => SwimAction::SendPing {
            target,
            addr,
            seq,
            digest: digest.into_iter().map(from_core_record).collect(),
        },
        swim_core::SwimAction::SendPingReq {
            proxy,
            proxy_addr,
            seq,
            target,
            target_addr,
        } => SwimAction::SendPingReq {
            proxy,
            proxy_addr,
            seq,
            target,
            target_addr,
        },
        swim_core::SwimAction::UpsertPeer { node_id, addr } => {
            SwimAction::UpsertPeer { node_id, addr }
        }
        swim_core::SwimAction::QuarantinePeer {
            node_id,
            node_epoch,
        } => SwimAction::QuarantinePeer {
            node_id,
            node_epoch: NodeEpoch(node_epoch),
        },
        swim_core::SwimAction::EmitEvent(ev) => SwimAction::EmitEvent(from_core_event(ev)),
    }
}

/// Pure `#![no_std]` deterministic SWIM gossip + Phi-accrual membership state machine.
#[derive(Clone)]
pub struct SwimMembership {
    inner: swim_core::SwimMembership<NodeId, u16>,
}

impl fmt::Debug for SwimMembership {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SwimMembership")
            .field("local", &self.local_record())
            .field("peer_count", &self.inner.members().len())
            .field("quarantined_count", &self.inner.quarantined_nodes().len())
            .finish()
    }
}

impl SwimMembership {
    /// Creates a new [`SwimMembership`] state machine for the local node.
    pub fn new(
        node_id: NodeId,
        node_epoch: NodeEpoch,
        listen_addr: SocketAddr,
        num_shards: u16,
        config: SwimConfig,
    ) -> Self {
        let seed = ((u64::from(node_id.as_u32()) << 32)
            ^ node_epoch.as_u64()
            ^ 0x9e37_79b9_7f4a_7c15)
            .max(1);
        Self {
            inner: swim_core::SwimMembership::with_seed(
                node_id,
                node_epoch.as_u64(),
                listen_addr,
                num_shards,
                config,
                seed,
            ),
        }
    }

    /// Updates the local node's advertised listening [`SocketAddr`] (for example,
    /// after binding an ephemeral `:0` port on Shard 0).
    #[inline]
    pub fn set_local_addr(&mut self, addr: SocketAddr) {
        self.inner.set_local_addr(addr);
    }

    /// Returns this node's current [`MemberRecord`].
    #[inline]
    pub const fn local_record(&self) -> MemberRecord {
        from_core_record(*self.inner.local_record())
    }

    /// Returns the SWIM configuration.
    #[inline]
    pub const fn config(&self) -> SwimConfig {
        self.inner.config()
    }

    /// Returns a snapshot of all known remote [`MemberRecord`]s.
    pub fn members(&self) -> Vec<MemberRecord> {
        self.inner
            .members()
            .into_iter()
            .map(from_core_record)
            .collect()
    }

    /// Returns a specific remote peer's [`MemberRecord`], if known.
    pub fn member(&self, node_id: NodeId) -> Option<MemberRecord> {
        self.inner.member(node_id).map(from_core_record)
    }

    /// Returns all currently reachable (`Alive` or `Suspect`) remote peers.
    pub fn reachable_peers(&self) -> Vec<MemberRecord> {
        self.inner
            .reachable_peers()
            .into_iter()
            .map(from_core_record)
            .collect()
    }

    /// Returns `true` if `(node_id, node_epoch)` has been permanently quarantined.
    #[inline]
    pub fn is_quarantined(&self, node_id: NodeId, node_epoch: NodeEpoch) -> bool {
        self.inner.is_quarantined(node_id, node_epoch.as_u64())
    }

    /// Returns the highest quarantined epoch recorded for `node_id`, if any.
    #[inline]
    pub fn quarantined_epoch(&self, node_id: NodeId) -> Option<NodeEpoch> {
        self.inner.quarantined_epoch(node_id).map(NodeEpoch)
    }

    /// Returns all currently quarantined `(NodeId, NodeEpoch)` entries ordered by [`NodeId`].
    pub fn quarantined_nodes(&self) -> Vec<(NodeId, NodeEpoch)> {
        self.inner
            .quarantined_nodes()
            .into_iter()
            .map(|(node_id, epoch)| (node_id, NodeEpoch(epoch)))
            .collect()
    }

    /// Returns the current Phi-accrual suspicion score for `node_id` at `now`.
    pub fn phi(&self, node_id: NodeId, now: Instant) -> Option<f64> {
        self.inner.phi(node_id, to_core_instant(now))
    }

    /// Registers or refreshes a peer directly learned from a seed handshake or config.
    pub fn observe_peer(
        &mut self,
        node_id: NodeId,
        node_epoch: NodeEpoch,
        addr: SocketAddr,
        num_shards: u16,
        now: Instant,
    ) -> Vec<SwimAction> {
        self.inner
            .observe_peer(
                node_id,
                node_epoch.as_u64(),
                addr,
                num_shards,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect()
    }

    /// Authoritatively quarantines `(node_id, node_epoch)` (invoked by operator,
    /// Milestone 2.3 Raft topology, or [`DowningPolicy::UnreachableTimeout`]).
    pub fn quarantine_node(
        &mut self,
        node_id: NodeId,
        node_epoch: NodeEpoch,
    ) -> Vec<SwimAction> {
        self.inner
            .quarantine_node(node_id, node_epoch.as_u64())
            .into_iter()
            .map(from_core_action)
            .collect()
    }

    /// Processes an inbound `GossipPing`, merging sender and digest state and returning
    /// `(actions, reply_digest)` to echo in `GossipAck`.
    pub fn on_gossip_ping(
        &mut self,
        sender: MemberRecord,
        digest: &[MemberRecord],
        now: Instant,
    ) -> (Vec<SwimAction>, Vec<MemberRecord>) {
        let core_digest: Vec<swim_core::MemberRecord<NodeId, u16>> =
            digest.iter().copied().map(to_core_record).collect();
        let (actions, reply) =
            self.inner
                .on_gossip_ping(to_core_record(sender), &core_digest, to_core_instant(now));
        (
            actions.into_iter().map(from_core_action).collect(),
            reply.into_iter().map(from_core_record).collect(),
        )
    }

    /// Processes an inbound `GossipAck` in response to a direct probe.
    pub fn on_gossip_ack(
        &mut self,
        seq: u64,
        sender: MemberRecord,
        digest: &[MemberRecord],
        now: Instant,
    ) -> Vec<SwimAction> {
        let core_digest: Vec<swim_core::MemberRecord<NodeId, u16>> =
            digest.iter().copied().map(to_core_record).collect();
        self.inner
            .on_gossip_ack(
                seq,
                to_core_record(sender),
                &core_digest,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect()
    }

    /// Processes an inbound `GossipPingReqAck` returned by an indirect proxy peer.
    pub fn on_indirect_ack(
        &mut self,
        seq: u64,
        target_node: NodeId,
        target_epoch: NodeEpoch,
        ok: bool,
        now: Instant,
    ) -> Vec<SwimAction> {
        self.inner
            .on_indirect_ack(
                seq,
                target_node,
                target_epoch.as_u64(),
                ok,
                to_core_instant(now),
            )
            .into_iter()
            .map(from_core_action)
            .collect()
    }

    /// Advances periodic SWIM probing, indirect probe escalation, Phi-accrual evaluation,
    /// and optional [`DowningPolicy::UnreachableTimeout`] quarantine checks at `now`.
    pub fn tick(&mut self, now: Instant) -> Vec<SwimAction> {
        self.inner
            .tick(to_core_instant(now))
            .into_iter()
            .map(from_core_action)
            .collect()
    }

    /// Builds a bounded digest of local + remote member records for piggybacking.
    pub fn build_digest(&mut self) -> Vec<MemberRecord> {
        self.inner
            .build_digest()
            .into_iter()
            .map(from_core_record)
            .collect()
    }
}
