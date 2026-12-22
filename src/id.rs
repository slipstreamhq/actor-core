//! Compact actor, shard, node, and incarnation identifiers.
//!
//! [`NodeId`] and [`ShardId`] are re-exported directly from [`tablet_topology`]
//! so `actor-core`, `cluster-core`, and actor-free partitioned services share
//! identical strongly-typed node and shard identifiers with zero translation.

use core::fmt;

pub use tablet_topology::{NodeId, ShardId};

/// Shard-local monotonic actor identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LocalId(pub u64);

impl LocalId {
    /// Returns the raw numeric local identifier.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for LocalId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Generation counter incremented each time a supervised actor restarts while
/// preserving its [`ActorId`] and mailbox.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Incarnation(pub u32);

impl Incarnation {
    /// Initial incarnation (`0`).
    pub const INITIAL: Self = Self(0);

    /// Returns the next incarnation counter, saturating at `u32::MAX`.
    #[inline]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Returns the raw numeric incarnation counter.
    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl fmt::Display for Incarnation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

/// Persistent logical identifier for an actor across its `(node, shard, local)` location.
///
/// Supervised restarts preserve `ActorId` (and the actor's mailbox / handles)
/// while incrementing [`Incarnation`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ActorId {
    node: NodeId,
    shard: ShardId,
    local: LocalId,
}

impl ActorId {
    /// Constructs a new [`ActorId`] from its location components.
    #[inline]
    pub const fn new(node: NodeId, shard: ShardId, local: LocalId) -> Self {
        Self { node, shard, local }
    }

    /// Constructs a local-node [`ActorId`] on the given shard.
    #[inline]
    pub const fn local(shard: ShardId, local: u64) -> Self {
        Self {
            node: NodeId::LOCAL,
            shard,
            local: LocalId(local),
        }
    }

    /// Returns the owning node identifier.
    #[inline]
    pub const fn node(self) -> NodeId {
        self.node
    }

    /// Returns the owning shard identifier.
    #[inline]
    pub const fn shard(self) -> ShardId {
        self.shard
    }

    /// Returns the shard-local identifier.
    #[inline]
    pub const fn local_id(self) -> LocalId {
        self.local
    }
}

impl fmt::Display for ActorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.node.0, self.shard.0, self.local.0)
    }
}

/// Monotonic identifier for a watcher subscription on an actor mailbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WatcherId(pub u64);

/// Shard-local generator for unique [`ActorId`] values.
#[derive(Debug)]
pub struct ActorIdGenerator {
    node: NodeId,
    shard: ShardId,
    next_local: core::cell::Cell<u64>,
}

impl ActorIdGenerator {
    /// Creates a new generator for `(node, shard)` starting at local ID `1`.
    pub const fn new(node: NodeId, shard: ShardId) -> Self {
        Self {
            node,
            shard,
            next_local: core::cell::Cell::new(1),
        }
    }

    /// Returns the shard identifier for this generator.
    #[inline]
    pub const fn shard(&self) -> ShardId {
        self.shard
    }

    /// Allocates the next unique [`ActorId`] on this shard.
    pub fn next_id(&self) -> ActorId {
        let id = self.next_local.get();
        self.next_local.set(id.wrapping_add(1).max(1));
        ActorId::new(self.node, self.shard, LocalId(id))
    }
}
