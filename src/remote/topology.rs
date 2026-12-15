//! Masterless virtual-tablet routing tables and fencing epoch primitives.
//!
//! Delegates virtual-tablet placement, FNV-1a hashing, and monotonic fencing
//! validation to [`tablet_topology`] while preserving `actor-core`'s
//! strongly typed [`NodeId`], [`ShardId`], [`TabletId`], [`RegionId`],
//! [`CorrelationId`], and [`NodeEpoch`] newtypes.

use alloc::vec::Vec;
use core::{fmt, hash::Hash};

pub use tablet_topology::RouteEpoch;

use crate::id::{NodeId, ShardId};

/// Compact virtual-tablet identifier (`0..num_tablets`) for cluster sharding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TabletId(pub u32);

impl TabletId {
    /// Converts a [`ShardId`] (logical shard index) into a [`TabletId`].
    #[inline]
    pub const fn from_shard(shard: ShardId) -> Self {
        Self(shard.as_u16() as u32)
    }

    /// Returns the raw numeric tablet identifier.
    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }

    /// Returns the tablet index as a `usize` for table indexing.
    #[inline]
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    #[inline]
    pub(crate) const fn into_core(self) -> tablet_topology::TabletId {
        tablet_topology::TabletId(self.0)
    }

    #[inline]
    pub(crate) const fn from_core(id: tablet_topology::TabletId) -> Self {
        Self(id.0)
    }
}

impl fmt::Display for TabletId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tablet-{}", self.0)
    }
}

/// Stable identifier for a logical sharded entity region across cluster nodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RegionId(pub u32);

impl RegionId {
    /// Derives a deterministic 32-bit FNV-1a [`RegionId`] from a region name.
    pub const fn from_name(name: &str) -> Self {
        let bytes = name.as_bytes();
        let mut hash: u32 = 0x811c_9dc5;
        let mut i = 0;
        while i < bytes.len() {
            hash ^= bytes[i] as u32;
            hash = hash.wrapping_mul(0x0100_0193);
            i += 1;
        }
        Self(hash)
    }

    /// Returns the raw numeric region identifier.
    #[inline]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

impl fmt::Display for RegionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "region-{:#010x}", self.0)
    }
}

/// Monotonic RPC correlation identifier linking remote `ask` requests and replies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CorrelationId(pub u64);

impl CorrelationId {
    /// Sentinel value indicating no reply or delivery acknowledgment is requested.
    pub const NONE: Self = Self(0);

    /// Returns `true` if this correlation ID is [`Self::NONE`].
    #[inline]
    pub const fn is_none(self) -> bool {
        self.0 == 0
    }

    /// Returns the raw numeric correlation ID.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for CorrelationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "corr-{}", self.0)
    }
}

/// Boot incarnation of a cluster node, preventing a restarted node from
/// silently reusing stale TCP sessions or in-flight correlation tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeEpoch(pub u64);

impl NodeEpoch {
    /// Default non-zero initial boot epoch (`1`).
    pub const INITIAL: Self = Self(1);

    /// Returns the raw numeric boot epoch.
    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl Default for NodeEpoch {
    #[inline]
    fn default() -> Self {
        Self::INITIAL
    }
}

impl fmt::Display for NodeEpoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "node-epoch-{}", self.0)
    }
}

/// Current owning location and fencing epoch for a single virtual tablet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabletOwner {
    /// Cluster node currently owning the tablet.
    pub node: NodeId,
    /// Glommio shard index on `node` hosting the tablet's entities.
    pub shard: ShardId,
    /// Monotonic ownership fencing epoch for this tablet.
    pub epoch: RouteEpoch,
}

impl TabletOwner {
    #[inline]
    pub(crate) const fn into_core(self) -> tablet_topology::TabletOwner<NodeId> {
        tablet_topology::TabletOwner {
            node: self.node,
            shard: self.shard.as_u16(),
            epoch: self.epoch,
        }
    }

    #[inline]
    pub(crate) const fn from_core(owner: tablet_topology::TabletOwner<NodeId>) -> Self {
        Self {
            node: owner.node,
            shard: ShardId(owner.shard),
            epoch: owner.epoch,
        }
    }
}

/// Reason an inbound routed tablet operation was rejected on a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteRejection {
    /// Tablet index was outside `0..num_tablets`.
    InvalidTablet {
        /// Requested tablet identifier.
        tablet: TabletId,
        /// Configured tablet count.
        num_tablets: usize,
    },
    /// This node or shard is not the current owner for `(tablet, expected_epoch)`.
    NotOwner {
        /// Current authoritative epoch known by this node.
        current_epoch: RouteEpoch,
        /// Best known owner hint so the sender can refresh its routing table.
        owner_hint: Option<TabletOwner>,
    },
}

impl RouteRejection {
    #[inline]
    pub(crate) const fn from_core(rej: tablet_topology::RouteRejection<NodeId>) -> Self {
        match rej {
            tablet_topology::RouteRejection::InvalidTablet {
                tablet,
                num_tablets,
            } => Self::InvalidTablet {
                tablet: TabletId::from_core(tablet),
                num_tablets,
            },
            tablet_topology::RouteRejection::NotOwner {
                current_epoch,
                owner_hint,
            } => Self::NotOwner {
                current_epoch,
                owner_hint: match owner_hint {
                    Some(o) => Some(TabletOwner::from_core(o)),
                    None => None,
                },
            },
        }
    }
}

/// Masterless local virtual-tablet routing table cached on every cluster node.
///
/// Maps each virtual tablet `0..num_tablets` to its owning [`TabletOwner`] in O(1),
/// enabling direct peer-to-peer shard routing with zero coordinator hops on the
/// hot path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TabletTable {
    inner: tablet_topology::TabletTable<NodeId>,
    owners: Vec<TabletOwner>,
}

impl TabletTable {
    #[inline]
    pub(crate) fn from_core(inner: tablet_topology::TabletTable<NodeId>) -> Self {
        let owners = inner
            .owners()
            .iter()
            .copied()
            .map(TabletOwner::from_core)
            .collect();
        Self { inner, owners }
    }

    #[inline]
    pub(crate) fn into_core(self) -> tablet_topology::TabletTable<NodeId> {
        self.inner
    }

    /// Builds a [`TabletTable`] from an explicit per-tablet owner table.
    ///
    /// # Panics
    ///
    /// Panics if `owners` is empty.
    pub fn new(topology_epoch: RouteEpoch, owners: Vec<TabletOwner>) -> Self {
        let core_owners = owners.iter().copied().map(TabletOwner::into_core).collect();
        let inner = tablet_topology::TabletTable::new(topology_epoch, core_owners);
        Self { inner, owners }
    }

    /// Builds a balanced deterministic [`TabletTable`] by round-robin assigning
    /// `num_tablets` virtual tablets across every `(node, shard)` pair in `nodes`.
    ///
    /// # Panics
    ///
    /// Panics if `num_tablets == 0` or if `nodes` contains zero total shards.
    pub fn round_robin(
        num_tablets: usize,
        nodes: &[(NodeId, u16)],
        epoch: RouteEpoch,
    ) -> Self {
        Self::from_core(tablet_topology::TabletTable::round_robin(
            num_tablets,
            nodes,
            epoch,
        ))
    }

    /// Returns the total number of virtual tablets in this table.
    #[inline]
    pub fn num_tablets(&self) -> usize {
        self.inner.num_tablets()
    }

    /// Returns the cluster-wide topology epoch for this table snapshot.
    #[inline]
    pub const fn topology_epoch(&self) -> RouteEpoch {
        self.inner.topology_epoch()
    }

    /// Returns the per-tablet owner slice (`0..num_tablets`).
    #[inline]
    pub fn owners(&self) -> &[TabletOwner] {
        &self.owners
    }

    /// Deterministically maps an entity key to its [`TabletId`] using 64-bit FNV-1a
    /// (matching [`crate::HashPartitioner`]).
    #[inline]
    pub fn tablet_for_key<K: Hash>(&self, key: &K) -> TabletId {
        TabletId::from_core(self.inner.tablet_for_key(key))
    }

    /// Returns the current [`TabletOwner`] for `tablet`, if in range.
    #[inline]
    pub fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.owners.get(tablet.as_usize()).copied()
    }

    /// Returns the current [`TabletOwner`] for logical shard `shard`, if in range.
    #[inline]
    pub fn owner_of_shard(&self, shard: ShardId) -> Option<TabletOwner> {
        self.owner(TabletId::from_shard(shard))
    }

    /// Lists all `(TabletId, ShardId)` assignments owned by `node`.
    pub fn local_tablets(&self, node: NodeId) -> Vec<(TabletId, ShardId)> {
        self.inner
            .local_tablets(node)
            .into_iter()
            .map(|(tid, shard)| (TabletId::from_core(tid), ShardId(shard)))
            .collect()
    }

    /// Applies an ownership hint or update for `tablet` if and only if
    /// `new_owner.epoch > current.epoch` (monotonic fencing; stale hints are ignored).
    ///
    /// Returns `true` if the entry was updated.
    pub fn apply_owner_update(&mut self, tablet: TabletId, new_owner: TabletOwner) -> bool {
        if self
            .inner
            .apply_owner_update(tablet.into_core(), new_owner.into_core())
        {
            if let Some(slot) = self.owners.get_mut(tablet.as_usize()) {
                *slot = new_owner;
            }
            true
        } else {
            false
        }
    }

    /// Validates that `(local_node, local_shard)` owns `tablet` at a fencing epoch
    /// compatible with `expected_epoch`.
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
}

/// Pluggable virtual-tablet topology authority seam for Horizon 2.
pub trait TopologyProvider: Send + Sync + 'static {
    /// Returns the latest known [`TabletTable`] snapshot.
    fn current_table(&self) -> TabletTable;

    /// Returns the total number of virtual tablets managed by this provider.
    fn num_tablets(&self) -> usize {
        self.current_table().num_tablets()
    }

    /// Zero-allocation hot-path lookup of the current [`TabletOwner`] for `tablet`.
    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.current_table().owner(tablet)
    }

    /// Zero-allocation hot-path ownership fencing validation for `tablet`.
    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.current_table()
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    /// Applies an ownership hint learned from a remote `NotOwner` response.
    ///
    /// Returns `true` if the local cached table advanced.
    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool;

    /// Observes a cluster membership lifecycle event emitted by SWIM / quarantine.
    fn on_cluster_event(&self, _event: &crate::remote::membership::ClusterEvent) {}
}
