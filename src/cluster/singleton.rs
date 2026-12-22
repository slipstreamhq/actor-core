//! `#![no_std]` Raft lease-fenced Cluster Singleton ([`ClusterSingleton<M, MsgC, R, D>`]).

use alloc::{format, string::String};
use core::{fmt, future::Future, time::Duration};

use crate::{
    actor::Actor,
    actor_ref::ActorRef,
    cluster::{
        config::ClusterError,
        driver::ClusterDriver,
        node::{ClusterNodeCore, ClusteredShardRegion, NoopTabletStateTransfer, TabletStateTransfer},
        raft::RaftTopologyProvider,
    },
    error::{AskError, ShardError},
    id::{NodeId, ShardId},
    remote::{RegionId, RemoteCodec, TabletId, TabletOwner, TopologyProvider, UnitCodec},
    reply::ReplyTo,
    runtime::{AmbientTimer, GatedActorRuntime},
    sharding::{EntityConfig, Partitioner},
    sync_loom::Arc,
    system::ActorSystem,
};

/// Partitioner that maps every entity key onto one fixed virtual [`TabletId`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FixedTabletPartitioner(pub TabletId);

impl<Id> Partitioner<Id> for FixedTabletPartitioner {
    #[inline]
    fn shard_for(&self, _id: &Id, num_shards: usize) -> ShardId {
        assert!(num_shards > 0, "num_shards must be at least 1");
        ShardId((self.0.as_usize() % num_shards) as u16)
    }
}

/// Computes the canonical [`RegionId`] and deterministic default [`TabletId`] for
/// a named [`ClusterSingleton`] within a topology having `num_tablets` tablets.
pub fn singleton_tablet_id(
    name: &str,
    num_tablets: usize,
) -> Result<(RegionId, TabletId), ClusterError> {
    if name.is_empty() {
        return Err(ClusterError::InvalidConfig(String::from(
            "cluster singleton name must not be empty",
        )));
    }
    if num_tablets == 0 {
        return Err(ClusterError::InvalidConfig(String::from(
            "cluster topology must have at least 1 tablet",
        )));
    }
    let region_id = RegionId::from_name(&format!("__singleton__:{name}"));
    let tablet_id = TabletId(region_id.as_u32() % (num_tablets as u32));
    Ok((region_id, tablet_id))
}

/// Configuration for a Raft-fenced [`ClusterSingleton`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClusterSingletonConfig {
    /// Entity mailbox, supervision, and optional passivation settings.
    pub entity: EntityConfig,
    /// When `true` (default), eagerly spawns the singleton on the owning node at
    /// startup and automatically reactivates it on the new owner after handoff or failover.
    pub eager_start: bool,
    /// Optional explicit virtual [`TabletId`] override (defaults to deterministic hash of `name`).
    pub tablet_id: Option<TabletId>,
}

impl Default for ClusterSingletonConfig {
    fn default() -> Self {
        Self {
            entity: EntityConfig::default(),
            eager_start: true,
            tablet_id: None,
        }
    }
}

impl ClusterSingletonConfig {
    /// Sets the underlying [`EntityConfig`] (mailbox, supervision, optional passivation).
    #[must_use]
    pub const fn with_entity_config(mut self, entity: EntityConfig) -> Self {
        self.entity = entity;
        self
    }

    /// Controls eager activation on start and upon Raft ownership handoff/failover.
    #[must_use]
    pub const fn with_eager_start(mut self, eager_start: bool) -> Self {
        self.eager_start = eager_start;
        self
    }

    /// Pins this singleton to an explicit [`TabletId`] within the Raft topology.
    #[must_use]
    pub const fn with_tablet_id(mut self, tablet_id: TabletId) -> Self {
        self.tablet_id = Some(tablet_id);
        self
    }
}

/// Location-transparent handle to a Raft-fenced Cluster Singleton actor.
pub struct ClusterSingleton<M, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> {
    name: Arc<str>,
    local_node: NodeId,
    region_id: RegionId,
    tablet_id: TabletId,
    raft: Arc<RaftTopologyProvider<R, D>>,
    region: ClusteredShardRegion<(), M, UnitCodec, MsgC, R, D, FixedTabletPartitioner>,
}

impl<M, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> Clone
    for ClusterSingleton<M, MsgC, R, D>
{
    #[inline]
    fn clone(&self) -> Self {
        Self {
            name: Arc::clone(&self.name),
            local_node: self.local_node,
            region_id: self.region_id,
            tablet_id: self.tablet_id,
            raft: Arc::clone(&self.raft),
            region: self.region.clone(),
        }
    }
}

impl<M, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug
    for ClusterSingleton<M, MsgC, R, D>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterSingleton")
            .field("name", &self.name)
            .field("region_id", &self.region_id)
            .field("tablet_id", &self.tablet_id)
            .field("owner", &self.owner())
            .finish()
    }
}

impl<M, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> ClusterSingleton<M, MsgC, R, D> {
    /// Returns this singleton's logical cluster name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the internal [`RegionId`] backing this singleton.
    #[inline]
    pub const fn region_id(&self) -> RegionId {
        self.region_id
    }

    /// Returns the virtual [`TabletId`] whose Raft lease governs singleton exclusivity.
    #[inline]
    pub const fn tablet_id(&self) -> TabletId {
        self.tablet_id
    }

    /// Returns the current Raft-committed [`TabletOwner`] hosting this singleton.
    #[inline]
    pub fn owner(&self) -> Option<TabletOwner> {
        self.raft.owner(self.tablet_id)
    }

    /// Returns `true` if this local cluster node currently owns the singleton's lease.
    #[inline]
    pub fn is_local_owner(&self) -> bool {
        self.owner().is_some_and(|o| o.node == self.local_node)
    }
}

impl<M, MsgC, R, D> ClusterSingleton<M, MsgC, R, D>
where
    M: Send + 'static,
    MsgC: RemoteCodec<M>,
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
{
    /// Returns a migration-transparent [`ActorRef<M, R::Timer>`] proxy targeting this singleton.
    pub fn actor_ref(&self) -> ActorRef<M, R::Timer> {
        self.region.transport().entity_proxy_ref(self.tablet_id, ())
    }

    /// Sends `msg` to the cluster singleton with end-to-end credit backpressure and
    /// automatic fencing-epoch retry across migrations.
    pub async fn tell(&self, msg: M) -> Result<(), ShardError<M>> {
        self.region.tell((), msg).await
    }

    /// Attempts to send `msg` to the cluster singleton without awaiting backpressure.
    pub async fn try_tell(&self, msg: M) -> Result<(), ShardError<M>> {
        self.region.try_tell((), msg).await
    }

    /// Sends a request to the cluster singleton and awaits its typed reply (`ReplyTo<R>`).
    pub async fn ask<Res, F>(&self, make_msg: F) -> Result<Res, AskError>
    where
        Res: Send + 'static,
        F: FnOnce(ReplyTo<Res>) -> M,
    {
        self.region.ask((), make_msg).await
    }

    /// Sends a request to the cluster singleton and awaits its typed reply within `duration`.
    pub async fn ask_timeout<Res, F>(
        &self,
        duration: Duration,
        make_msg: F,
    ) -> Result<Res, AskError>
    where
        Res: Send + 'static,
        F: FnOnce(ReplyTo<Res>) -> M,
        R::Timer: AmbientTimer,
    {
        self.region.ask_timeout((), duration, make_msg).await
    }

    /// Ensures the singleton is activated on its current owner and returns a reference to it.
    pub async fn ensure_started(&self) -> Result<ActorRef<M, R::Timer>, ShardError<()>> {
        self.region.entity_ref(()).await
    }

    /// Performs a graceful, two-phase lease-fenced handoff of this singleton to
    /// `(to_node, to_shard)`, streaming any configured [`TabletStateTransfer`] state
    /// before activating the new owner.
    pub async fn transfer_to(
        &self,
        to_node: NodeId,
        to_shard: ShardId,
    ) -> Result<TabletOwner, ClusterError> {
        let draining = self
            .raft
            .draining_tablets()
            .iter()
            .any(|m| m.tablet == self.tablet_id);
        if !draining
            && let Some(cur) = self.owner()
            && cur.node == to_node
            && cur.shard == to_shard
        {
            return Ok(cur);
        }
        self.raft
            .migrate_tablet(self.tablet_id, to_node, to_shard)
            .await
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> ClusterNodeCore<R, D> {
    /// Starts a Raft-fenced [`ClusterSingleton`] hosted by whichever node owns its
    /// virtual tablet in `raft`.
    pub async fn start_cluster_singleton<A, MsgC, F>(
        &self,
        name: &str,
        raft: Arc<RaftTopologyProvider<R, D>>,
        config: ClusterSingletonConfig,
        msg_codec: MsgC,
        factory: F,
    ) -> Result<ClusterSingleton<A::Msg, MsgC, R, D>, ClusterError>
    where
        A: Actor,
        A::Msg: Send,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn() -> A + Send + Sync + 'static,
    {
        let factory = Arc::new(factory);
        self.start_cluster_singleton_with_state_transfer(
            name,
            raft,
            config,
            msg_codec,
            |_sys| async { Ok::<(), ClusterError>(()) },
            move |_state| factory(),
            NoopTabletStateTransfer,
        )
        .await
    }

    /// Starts a Raft-fenced [`ClusterSingleton`] with async per-shard `!Send` state
    /// initialization and optional [`TabletStateTransfer`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_cluster_singleton_with_state_transfer<A, S, Init, InitFut, MsgC, F, T, E>(
        &self,
        name: &str,
        raft: Arc<RaftTopologyProvider<R, D>>,
        config: ClusterSingletonConfig,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
        state_transfer: T,
    ) -> Result<ClusterSingleton<A::Msg, MsgC, R, D>, ClusterError>
    where
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&S) -> A + Send + Sync + 'static,
        T: TabletStateTransfer<S>,
    {
        let num_tablets = raft.num_tablets();
        let (region_id, default_tablet) = singleton_tablet_id(name, num_tablets)?;
        let tablet_id = match config.tablet_id {
            Some(explicit) => {
                if explicit.as_usize() >= num_tablets {
                    return Err(ClusterError::InvalidConfig(format!(
                        "singleton tablet {explicit} out of range for {num_tablets} tablets"
                    )));
                }
                explicit
            }
            None => default_tablet,
        };

        let topology: Arc<dyn TopologyProvider> = raft.clone();
        let eager_entity = config.eager_start.then_some((tablet_id, ()));
        let region = self
            .start_clustered_region_internal(
                region_id,
                topology,
                config.entity,
                FixedTabletPartitioner(tablet_id),
                UnitCodec,
                msg_codec,
                init_shard,
                move |_: &(), shard_state: &S| factory(shard_state),
                state_transfer,
                eager_entity,
            )
            .await?;

        Ok(ClusterSingleton {
            name: Arc::from(name),
            local_node: self.node_id(),
            region_id,
            tablet_id,
            raft,
            region,
        })
    }
}
