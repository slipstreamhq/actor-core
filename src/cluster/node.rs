//! `#![no_std]` high-level [`ClusterNodeCore`], masterless [`RemoteShardTransport`],
//! [`ClusteredShardRegion`], [`ClusterObserverHandle`], [`ClusterPublisher`],
//! [`StaticTopologyProvider`], and [`TabletStateTransfer`].

use alloc::{
    boxed::Box,
    collections::{BTreeMap, btree_map::Entry},
    format,
    rc::Rc,
    string::String,
    vec,
    vec::Vec,
};
use core::{
    convert::Infallible,
    fmt,
    future::Future,
    hash::{Hash, Hasher},
    marker::PhantomData,
    net::SocketAddr,
    pin::Pin,
    time::Duration,
};

#[cfg(feature = "std")]
use crate::persistence::{PersistenceConfig, PersistenceId, PersistentActor, PersistentActorAdapter};
use crate::{
    actor::{Actor, ActorContext},
    actor_ref::{ActorRef, RemoteActorTarget},
    cluster::{
        config::{ClusterCoreConfig, ClusterError, ClusterIoError, ClusterMetrics},
        crdt::DistributedDataStore,
        direct::{
            ClusterGroupRouter, ClusterServiceDirectory, ClusterTopicBus, DirectActorRegistry,
            DirectRemoteActorTarget, RemoteLinkHandle, RemoteLinkRegistry,
        },
        discovery::{SeedDirectory, resolve_advertise_addr},
        driver::ClusterDriver,
        framing::ShutdownSignal,
        gossip::{
            ClusterEventBus, OutboundWatchKind, RemoteWatchRegistry, ensure_gossip_driver_started,
            execute_swim_actions, start_gossip_driver,
        },
        raft::{
            BootstrapConfig, ControlPlaneTopologyProvider, GossipRingTopologyProvider,
            RaftClusterConfig, RaftProposalRegistry, RaftTopologyProvider,
            check_persisted_raft_snapshot, probe_peer_for_raft_leader, propose_direct_to_leader,
        },
        transport::{
            ActiveSession, ExportChunksFuture, InboundSessionRegistry, LocalLoopbackReplySender,
            NodeCorrelationRegistry, NodeTransportContext, PeerDirectory, PeerLink, PeerLinkPool,
            RegionDispatcher, RegionRegistry, TabletTransferAckRegistry, TrackedEncodeContext,
            TransportStats, WatchCancelFn, WatchEntityFuture, push_control_frame,
        },
    },
    error::{AskError, ExitReason, PanicPolicy, SendError, ShardError, TrySendError},
    id::{ActorId, Incarnation, LocalId, NodeId, ShardId, WatcherId},
    mailbox::{DownEvent, MailboxConfig, SharedWatchCallback},
    observer::ClusterObserverSnapshot,
    persistence::Codec,
    pubsub::{PubSubError, Topic},
    receptionist::{Listing, RoutingStrategy, ServiceKey, SubscriptionId},
    remote::{
        ClusterEvent, CorrelationId, CreditError, DeliveryOutcome, EnvelopeRemoteCodec,
        MemberRecord, MemberStatus, NodeEpoch, PendingReply, RawReplySender, RegionId, RemoteCodec,
        RemoteDecodeContext, RemoteMessage, RouteEpoch, RouteRejection, SwimMembership, TabletId,
        TabletOwner, TabletTable, TellMode, TopologyCommand, TopologyProvider, WireFrame,
        encode_frame_with_trace,
    },
    reply::ReplyTo,
    runtime::{GatedActorRuntime, Instant},
    sharded::{ShardedCore, ShardedObserverHandle},
    shared_sharding::{
        DirectShardTransport, ShardEndpoint, ShardRegion, ShardTransport, spawn_shard_endpoint,
    },
    sharding::{EntityConfig, HashPartitioner, Partitioner},
    state_store::{DurableStateActor, DurableStateAdapter, DurableStateConfig, StateStore},
    supervision::ActorConfig,
    sync_loom::{Arc, AtomicBool, AtomicU64, Mutex, Ordering, RwLock, Weak},
    system::ActorSystem,
    trace::{TraceContext, current_trace_context, in_ambient_trace, with_ambient_trace},
};

/// In-memory [`TopologyProvider`] backed by a monotonically-updated [`TabletTable`].
pub struct StaticTopologyProvider {
    table: RwLock<TabletTable>,
}

impl fmt::Debug for StaticTopologyProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticTopologyProvider")
            .field("num_tablets", &self.num_tablets())
            .finish()
    }
}

impl StaticTopologyProvider {
    /// Creates a new [`StaticTopologyProvider`] initialized with `table`.
    pub fn new(table: TabletTable) -> Self {
        Self {
            table: RwLock::new(table),
        }
    }
}

impl TopologyProvider for StaticTopologyProvider {
    fn current_table(&self) -> TabletTable {
        self.table.read().clone()
    }

    fn num_tablets(&self) -> usize {
        self.table.read().num_tablets()
    }

    fn owner(&self, tablet: TabletId) -> Option<TabletOwner> {
        self.table.read().owner(tablet)
    }

    fn validate_ownership(
        &self,
        tablet: TabletId,
        expected_epoch: RouteEpoch,
        local_node: NodeId,
        local_shard: Option<ShardId>,
    ) -> Result<TabletOwner, RouteRejection> {
        self.table
            .read()
            .validate_ownership(tablet, expected_epoch, local_node, local_shard)
    }

    fn on_not_owner_hint(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.table.write().apply_owner_update(tablet, owner)
    }
}

struct DeliveryAckGuard<'a> {
    correlations: &'a NodeCorrelationRegistry,
    delivery_id: Option<CorrelationId>,
}

impl Drop for DeliveryAckGuard<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.delivery_id.take() {
            self.correlations.remove_delivery_ack(id);
        }
    }
}

struct ReplyCorrGuard<'a> {
    correlations: &'a NodeCorrelationRegistry,
    ids: Vec<CorrelationId>,
    sent_session: Option<ActiveSession>,
    enable_crc32c: bool,
    frames_sent: &'a AtomicU64,
}

impl<'a> ReplyCorrGuard<'a> {
    fn new(
        correlations: &'a NodeCorrelationRegistry,
        ids: Vec<CorrelationId>,
        enable_crc32c: bool,
        frames_sent: &'a AtomicU64,
    ) -> Self {
        Self {
            correlations,
            ids,
            sent_session: None,
            enable_crc32c,
            frames_sent,
        }
    }

    fn disarm(&mut self) {
        self.ids.clear();
        self.sent_session = None;
    }
}

impl Drop for ReplyCorrGuard<'_> {
    fn drop(&mut self) {
        if !self.ids.is_empty() {
            self.correlations.remove_replies(&self.ids);
            if let Some(ref session) = self.sent_session {
                for &corr_id in &self.ids {
                    push_control_frame(
                        &session.lane,
                        &WireFrame::CancelReply { corr_id },
                        self.enable_crc32c,
                        session.max_frame_bytes,
                        self.frames_sent,
                    );
                }
            }
        }
    }
}

/// Boxed local future returned by [`TabletStateTransfer::export_tablet`].
pub type TabletExportFuture<'a> = Pin<Box<dyn Future<Output = Result<Vec<Vec<u8>>, String>> + 'a>>;

/// Boxed local future returned by [`TabletStateTransfer::import_tablet_chunk`].
pub type TabletImportFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + 'a>>;

/// Pluggable per-shard tablet state exporter/importer executed during Phase 1 of
/// cross-node (or cross-shard) tablet migration.
pub trait TabletStateTransfer<S>: Send + Sync + 'static {
    /// Exports durable state belonging to `tablet` (out of `num_tablets`) from the
    /// shard-local `state` into bounded binary chunks (`chunk.len() <= max_chunk_bytes`).
    fn export_tablet<'a>(
        &'a self,
        state: &'a S,
        tablet: TabletId,
        num_tablets: usize,
        max_chunk_bytes: usize,
    ) -> TabletExportFuture<'a>;

    /// Durably imports one streamed chunk for `tablet` into destination shard-local `state`.
    fn import_tablet_chunk<'a>(
        &'a self,
        state: &'a S,
        tablet: TabletId,
        chunk: Vec<u8>,
    ) -> TabletImportFuture<'a>;
}

/// Default no-op [`TabletStateTransfer`] for stateless actors or regions backed by
/// externally shared durable storage.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopTabletStateTransfer;

impl<S: 'static> TabletStateTransfer<S> for NoopTabletStateTransfer {
    fn export_tablet<'a>(
        &'a self,
        _state: &'a S,
        _tablet: TabletId,
        _num_tablets: usize,
        _max_chunk_bytes: usize,
    ) -> TabletExportFuture<'a> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn import_tablet_chunk<'a>(
        &'a self,
        _state: &'a S,
        _tablet: TabletId,
        _chunk: Vec<u8>,
    ) -> TabletImportFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

/// Peer-to-peer tablet state transfer adapter for per-shard [`crate::local_wal::LocalWal`] +
/// [`crate::local_wal::LocalSnapshotStore`] persistent actor regions.
#[cfg(feature = "std")]
pub struct LocalWalTabletTransfer<B, S, Ext, Match> {
    extract: Ext,
    matches_tablet: Match,
    _marker: PhantomData<fn(&S) -> B>,
}

#[cfg(feature = "std")]
impl<B, S, Ext, Match> fmt::Debug for LocalWalTabletTransfer<B, S, Ext, Match> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalWalTabletTransfer").finish()
    }
}

#[cfg(feature = "std")]
impl<B, S, Ext, Match> LocalWalTabletTransfer<B, S, Ext, Match>
where
    B: crate::local_wal::LocalWalBackend,
    S: 'static,
    Ext: for<'a> Fn(
            &'a S,
        ) -> (
            &'a crate::local_wal::LocalWal<B>,
            &'a crate::local_wal::LocalSnapshotStore<B>,
        ) + Send
        + Sync
        + 'static,
    Match: Fn(&PersistenceId, TabletId, usize) -> bool + Send + Sync + 'static,
{
    /// Creates a [`LocalWalTabletTransfer`] extracting `(&LocalWal<B>, &LocalSnapshotStore<B>)`
    /// from shard state `S` and matching entities to tablets via `matches_tablet`.
    pub fn new(extract: Ext, matches_tablet: Match) -> Self {
        Self {
            extract,
            matches_tablet,
            _marker: PhantomData,
        }
    }
}

#[cfg(feature = "std")]
impl<B, S, Ext, Match> TabletStateTransfer<S> for LocalWalTabletTransfer<B, S, Ext, Match>
where
    B: crate::local_wal::LocalWalBackend,
    S: 'static,
    Ext: for<'a> Fn(
            &'a S,
        ) -> (
            &'a crate::local_wal::LocalWal<B>,
            &'a crate::local_wal::LocalSnapshotStore<B>,
        ) + Send
        + Sync
        + 'static,
    Match: Fn(&PersistenceId, TabletId, usize) -> bool + Send + Sync + 'static,
{
    fn export_tablet<'a>(
        &'a self,
        state: &'a S,
        tablet: TabletId,
        num_tablets: usize,
        max_chunk_bytes: usize,
    ) -> TabletExportFuture<'a> {
        Box::pin(async move {
            let (wal, snapshots) = (self.extract)(state);
            let exported_snaps = snapshots
                .export_matching_snapshots(|pid| (self.matches_tablet)(pid, tablet, num_tablets))
                .await
                .map_err(|err| format!("snapshot export failed: {err}"))?;

            let mut snap_seq_by_pid: BTreeMap<String, u64> = BTreeMap::new();
            for snap in &exported_snaps {
                snap_seq_by_pid.insert(snap.persistence_id.clone(), snap.seq_nr);
            }

            let raw_wal_entities = wal
                .export_matching_entities(|pid| (self.matches_tablet)(pid, tablet, num_tablets))
                .await
                .map_err(|err| format!("WAL export failed: {err}"))?;

            let mut seen_pids = alloc::collections::BTreeSet::new();
            let mut wal_entities = Vec::with_capacity(raw_wal_entities.len());
            for mut ent in raw_wal_entities {
                seen_pids.insert(ent.persistence_id.clone());
                let snap_seq = snap_seq_by_pid
                    .get(&ent.persistence_id)
                    .copied()
                    .unwrap_or(0);
                let effective_deleted_to = ent.deleted_to.max(snap_seq);
                ent.deleted_to = effective_deleted_to;
                ent.events.retain(|ev| ev.seq_nr > effective_deleted_to);
                wal_entities.push(ent);
            }

            for (pid, snap_seq) in snap_seq_by_pid {
                if !seen_pids.contains(&pid) && snap_seq > 0 {
                    wal_entities.push(crate::remote::TabletWalEntityTransfer {
                        persistence_id: pid,
                        deleted_to: snap_seq,
                        events: Vec::new(),
                    });
                }
            }

            crate::remote::pack_tablet_state_batches(exported_snaps, wal_entities, max_chunk_bytes)
                .map_err(|err| format!("tablet state batch pack failed: {err}"))
        })
    }

    fn import_tablet_chunk<'a>(
        &'a self,
        state: &'a S,
        _tablet: TabletId,
        chunk: Vec<u8>,
    ) -> TabletImportFuture<'a> {
        Box::pin(async move {
            let batch = crate::remote::decode_tablet_state_batch(&chunk)
                .map_err(|err| format!("tablet state batch decode failed: {err}"))?;
            let (wal, snapshots) = (self.extract)(state);
            for snap in batch.snapshots {
                let pid = PersistenceId::try_new(snap.persistence_id)
                    .map_err(|err| format!("invalid snapshot persistence id: {err}"))?;
                snapshots
                    .import_raw(&pid, snap.seq_nr, snap.timestamp_ns, &snap.payload)
                    .await
                    .map_err(|err| format!("snapshot import failed: {err}"))?;
            }
            for ent in batch.wal_entities {
                let pid = PersistenceId::try_new(ent.persistence_id)
                    .map_err(|err| format!("invalid WAL persistence id: {err}"))?;
                wal.import_entity_state(&pid, ent.deleted_to, ent.events)
                    .await
                    .map_err(|err| format!("WAL import failed: {err}"))?;
            }
            Ok(())
        })
    }
}

enum TabletFactoryCmd<Id, M, Tm> {
    SpawnEndpoint {
        reply: ReplyTo<ShardEndpoint<Id, M, Tm>>,
    },
    ExportTablet {
        tablet: TabletId,
        num_tablets: usize,
        max_chunk_bytes: usize,
        reply: ReplyTo<Result<Vec<Vec<u8>>, String>>,
    },
    ImportTabletChunk {
        tablet: TabletId,
        chunk: Vec<u8>,
        reply: ReplyTo<Result<(), String>>,
    },
}

struct TabletFactoryActor<Id, A, S, F, T, R: GatedActorRuntime> {
    system: ActorSystem<R>,
    config: EntityConfig,
    panic_policy: PanicPolicy,
    shard_state: Rc<S>,
    factory: Arc<F>,
    transfer: Arc<T>,
    _marker: PhantomData<fn(&Id) -> A>,
}

impl<Id, A, S, F, T, R> Actor for TabletFactoryActor<Id, A, S, F, T, R>
where
    Id: Ord + Clone + Send + 'static,
    A: Actor,
    A::Msg: Send,
    S: 'static,
    F: Fn(&Id, &S) -> A + Send + Sync + 'static,
    T: TabletStateTransfer<S>,
    R: GatedActorRuntime,
{
    type Msg = TabletFactoryCmd<Id, A::Msg, R::Timer>;
    type Error = Infallible;

    async fn handle(
        &mut self,
        cmd: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Infallible> {
        match cmd {
            TabletFactoryCmd::SpawnEndpoint { reply } => {
                let f_tab = Arc::clone(&self.factory);
                let st_tab = Rc::clone(&self.shard_state);
                let ep = spawn_shard_endpoint(
                    &self.system,
                    self.config,
                    self.panic_policy,
                    move |id| f_tab(id, &st_tab),
                );
                let _ = reply.send(ep);
            }
            TabletFactoryCmd::ExportTablet {
                tablet,
                num_tablets,
                max_chunk_bytes,
                reply,
            } => {
                let res = self
                    .transfer
                    .export_tablet(&self.shard_state, tablet, num_tablets, max_chunk_bytes)
                    .await;
                let _ = reply.send(res);
            }
            TabletFactoryCmd::ImportTabletChunk {
                tablet,
                chunk,
                reply,
            } => {
                let res = self
                    .transfer
                    .import_tablet_chunk(&self.shard_state, tablet, chunk)
                    .await;
                let _ = reply.send(res);
            }
        }
        Ok(())
    }
}

type LocalTabletMap<Id, M, Tm> = Arc<RwLock<BTreeMap<TabletId, DirectShardTransport<Id, M, Tm>>>>;
type ShardFactoryList<Id, M, Tm> = Arc<[ActorRef<TabletFactoryCmd<Id, M, Tm>, Tm>]>;

struct LocalRegionState<Id, M, IdC, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> {
    region_id: RegionId,
    local_node: NodeId,
    topology: Arc<dyn TopologyProvider>,
    local_tablets: LocalTabletMap<Id, M, R::Timer>,
    shard_factories: ShardFactoryList<Id, M, R::Timer>,
    eager_entity: Option<(TabletId, Id)>,
    id_codec: IdC,
    msg_codec: MsgC,
    ctx: Arc<NodeTransportContext<R, D>>,
}

impl<Id, M, IdC, MsgC, R, D> LocalRegionState<Id, M, IdC, MsgC, R, D>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    IdC: Codec<Id> + Send + Sync + 'static,
    MsgC: RemoteCodec<M>,
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
{
    fn local_tablet(&self, tablet: TabletId) -> Option<DirectShardTransport<Id, M, R::Timer>> {
        self.local_tablets.read().get(&tablet).cloned()
    }

    fn validate_and_get_local(
        &self,
        tablet: TabletId,
        route_epoch: RouteEpoch,
    ) -> Result<DirectShardTransport<Id, M, R::Timer>, RouteRejection> {
        self.topology
            .validate_ownership(tablet, route_epoch, self.local_node, None)?;
        match self.local_tablet(tablet) {
            Some(ep) => Ok(ep),
            None => {
                let table = self.topology.current_table();
                let current = table.owner(tablet);
                Err(RouteRejection::NotOwner {
                    current_epoch: current.map_or(table.topology_epoch(), |o| o.epoch),
                    owner_hint: current,
                })
            }
        }
    }

    fn rejection_to_outcome(rej: RouteRejection) -> DeliveryOutcome {
        match rej {
            RouteRejection::InvalidTablet { .. } => DeliveryOutcome::Closed,
            RouteRejection::NotOwner {
                current_epoch,
                owner_hint,
            } => DeliveryOutcome::NotOwner {
                current_epoch,
                owner_node: owner_hint.map(|o| o.node),
                owner_shard: owner_hint.map(|o| o.shard),
            },
        }
    }

    async fn deliver_encoded_remote(
        self: &Arc<Self>,
        tablet_id: TabletId,
        mode: TellMode,
        entity_key: Vec<u8>,
        payload: Vec<u8>,
        reply_corr_ids: Vec<CorrelationId>,
        mut current_session: Option<(PeerLink, ActiveSession, TabletOwner)>,
    ) -> Result<(), ShardError<()>> {
        let max_retries = self.ctx.config.max_route_retries;
        let mut reply_guard = ReplyCorrGuard::new(
            &self.ctx.correlations,
            reply_corr_ids,
            self.ctx.config.enable_crc32c,
            &self.ctx.stats.frames_sent,
        );

        for attempt in 0..=max_retries {
            let (owner, link, session) = if let Some((cached_link, sess, cached_owner)) =
                current_session.take()
            {
                (cached_owner, cached_link, sess)
            } else {
                let Some(owner) = self.topology.owner(tablet_id) else {
                    return Err(ShardError::Closed(()));
                };

                if owner.node == self.local_node {
                    self.ctx
                        .correlations
                        .retag_replies(&reply_guard.ids, self.local_node, 0);
                    reply_guard.sent_session = None;
                    let loopback: Arc<dyn RemoteDecodeContext + Send + Sync> =
                        Arc::new(LocalDecodeContext {
                            sender: Arc::new(LocalLoopbackReplySender::new(
                                self.local_node,
                                Arc::clone(&self.ctx.correlations),
                            )),
                        });
                    let outcome = self
                        .deliver_local_bytes(
                            tablet_id,
                            owner.epoch,
                            mode,
                            entity_key.clone(),
                            payload.clone(),
                            loopback,
                        )
                        .await;
                    match outcome {
                        DeliveryOutcome::Accepted => {
                            reply_guard.disarm();
                            return Ok(());
                        }
                        DeliveryOutcome::Full => return Err(ShardError::Full(())),
                        DeliveryOutcome::Closed => return Err(ShardError::Closed(())),
                        DeliveryOutcome::NotOwner { .. } => {
                            if attempt == max_retries || matches!(mode, TellMode::TryTell) {
                                return Err(ShardError::Unavailable);
                            }
                            let delay = Duration::from_millis(((attempt as u64 + 1) * 5).min(50));
                            if !self.ctx.sleep_send(delay).await {
                                return Err(ShardError::Closed(()));
                            }
                            continue;
                        }
                        DeliveryOutcome::UnknownRegion | DeliveryOutcome::DecodeError(_) => {
                            return Err(ShardError::Unavailable);
                        }
                    }
                }

                let link =
                    self.ctx
                        .peer_links
                        .get_or_spawn(owner.node, tablet_id.as_usize(), &self.ctx);
                let sess = match mode {
                    TellMode::Tell => link.acquire_credit().await,
                    TellMode::TryTell => link.try_acquire_credit(),
                };
                match sess {
                    Ok(s) => (owner, link, s),
                    Err(CreditError::Exhausted) => return Err(ShardError::Full(())),
                    Err(CreditError::Closed) => return Err(ShardError::Closed(())),
                }
            };

            self.ctx
                .correlations
                .retag_replies(&reply_guard.ids, owner.node, session.conn_gen);

            let (delivery_id, delivery_rx) = self
                .ctx
                .correlations
                .register_delivery_ack(owner.node, session.conn_gen);
            let mut ack_guard = DeliveryAckGuard {
                correlations: &self.ctx.correlations,
                delivery_id: Some(delivery_id),
            };

            let frame = WireFrame::EntityTell {
                delivery_id,
                mode,
                region_id: self.region_id,
                tablet_id,
                route_epoch: owner.epoch,
                entity_key: entity_key.clone(),
                payload: payload.clone(),
            };
            let mut encoded = Vec::with_capacity(76 + entity_key.len() + payload.len());
            if encode_frame_with_trace(
                &frame,
                current_trace_context(),
                self.ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &mut encoded,
            )
            .is_err()
            {
                link.refund_credit(session.conn_gen);
                return Err(ShardError::Unavailable);
            }

            if session.lane.push_data(encoded).is_err() {
                link.refund_credit(session.conn_gen);
                return Err(ShardError::Unavailable);
            }
            reply_guard.sent_session = Some(session);
            self.ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

            let ack_res = delivery_rx.await;
            ack_guard.delivery_id = None;

            match ack_res {
                Ok(DeliveryOutcome::Accepted) => {
                    reply_guard.disarm();
                    return Ok(());
                }
                Ok(DeliveryOutcome::Full) => return Err(ShardError::Full(())),
                Ok(DeliveryOutcome::Closed) => return Err(ShardError::Closed(())),
                Ok(DeliveryOutcome::NotOwner {
                    current_epoch,
                    owner_node,
                    owner_shard,
                }) => {
                    self.ctx
                        .correlations
                        .retag_replies(&reply_guard.ids, self.local_node, 0);
                    reply_guard.sent_session = None;
                    let mut should_backoff = true;
                    if let (Some(n), Some(s)) = (owner_node, owner_shard) {
                        let advanced = self.topology.on_not_owner_hint(
                            tablet_id,
                            TabletOwner {
                                node: n,
                                shard: s,
                                epoch: current_epoch,
                            },
                        );
                        if advanced && n != owner.node {
                            should_backoff = false;
                        }
                    }
                    self.ctx
                        .stats
                        .route_redirects
                        .fetch_add(1, Ordering::Relaxed);
                    if attempt == max_retries {
                        return Err(ShardError::Unavailable);
                    }
                    if should_backoff {
                        let delay = Duration::from_millis(((attempt as u64 + 1) * 5).min(50));
                        if !self.ctx.sleep_send(delay).await {
                            return Err(ShardError::Closed(()));
                        }
                    }
                    continue;
                }
                Ok(DeliveryOutcome::UnknownRegion | DeliveryOutcome::DecodeError(_)) | Err(_) => {
                    return Err(ShardError::Unavailable);
                }
            }
        }

        Err(ShardError::Unavailable)
    }

    async fn deliver_local_bytes(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        mode: TellMode,
        entity_key: Vec<u8>,
        payload: Vec<u8>,
        decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync>,
    ) -> DeliveryOutcome {
        let endpoint = match self.validate_and_get_local(tablet_id, route_epoch) {
            Ok(ep) => ep,
            Err(rej) => return Self::rejection_to_outcome(rej),
        };
        let entity_id = match self.id_codec.decode(&entity_key) {
            Ok(id) => id,
            Err(err) => return DeliveryOutcome::DecodeError(err.0),
        };
        let msg = match self.msg_codec.decode(&payload, decode_ctx.as_ref()) {
            Ok(m) => m,
            Err(err) => return DeliveryOutcome::DecodeError(err.0),
        };
        let send_res = match mode {
            TellMode::Tell => endpoint.send_to_shard(ShardId::LOCAL, entity_id, msg).await,
            TellMode::TryTell => {
                endpoint
                    .try_send_to_shard(ShardId::LOCAL, entity_id, msg)
                    .await
            }
        };
        match send_res {
            Ok(()) => DeliveryOutcome::Accepted,
            Err(ShardError::Full(_)) => DeliveryOutcome::Full,
            Err(
                ShardError::Closed(_) | ShardError::InvalidShard { .. } | ShardError::Unavailable,
            ) => DeliveryOutcome::Closed,
        }
    }
}

struct LocalDecodeContext {
    sender: Arc<dyn RawReplySender>,
}

impl RemoteDecodeContext for LocalDecodeContext {
    fn reply_sender(&self) -> Arc<dyn RawReplySender> {
        Arc::clone(&self.sender)
    }
}

impl<Id, M, IdC, MsgC, R, D> RegionDispatcher for LocalRegionState<Id, M, IdC, MsgC, R, D>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    IdC: Codec<Id> + Send + Sync + 'static,
    MsgC: RemoteCodec<M>,
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
{
    fn region_id(&self) -> RegionId {
        self.region_id
    }

    fn deliver_entity(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        mode: TellMode,
        entity_key: Vec<u8>,
        payload: Vec<u8>,
        decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync>,
    ) -> Pin<Box<dyn Future<Output = DeliveryOutcome> + Send>> {
        let endpoint = match self.validate_and_get_local(tablet_id, route_epoch) {
            Ok(ep) => ep,
            Err(rej) => {
                let outcome = Self::rejection_to_outcome(rej);
                return Box::pin(async move { outcome });
            }
        };
        let entity_id = match self.id_codec.decode(&entity_key) {
            Ok(id) => id,
            Err(err) => {
                let outcome = DeliveryOutcome::DecodeError(err.0);
                return Box::pin(async move { outcome });
            }
        };
        let msg = match self.msg_codec.decode(&payload, decode_ctx.as_ref()) {
            Ok(m) => m,
            Err(err) => {
                let outcome = DeliveryOutcome::DecodeError(err.0);
                return Box::pin(async move { outcome });
            }
        };
        Box::pin(async move {
            let res = match mode {
                TellMode::Tell => endpoint.send_to_shard(ShardId::LOCAL, entity_id, msg).await,
                TellMode::TryTell => {
                    endpoint
                        .try_send_to_shard(ShardId::LOCAL, entity_id, msg)
                        .await
                }
            };
            match res {
                Ok(()) => DeliveryOutcome::Accepted,
                Err(ShardError::Full(_)) => DeliveryOutcome::Full,
                Err(
                    ShardError::Closed(_)
                    | ShardError::Unavailable
                    | ShardError::InvalidShard { .. },
                ) => DeliveryOutcome::Closed,
            }
        })
    }

    fn passivate_entity(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        entity_key: Vec<u8>,
    ) -> DeliveryOutcome {
        let endpoint = match self.validate_and_get_local(tablet_id, route_epoch) {
            Ok(ep) => ep,
            Err(rej) => return Self::rejection_to_outcome(rej),
        };
        let entity_id = match self.id_codec.decode(&entity_key) {
            Ok(id) => id,
            Err(err) => return DeliveryOutcome::DecodeError(err.0),
        };
        match endpoint.passivate_entity(ShardId::LOCAL, entity_id) {
            Ok(()) => DeliveryOutcome::Accepted,
            Err(ShardError::Full(_)) => DeliveryOutcome::Full,
            Err(
                ShardError::Closed(_) | ShardError::Unavailable | ShardError::InvalidShard { .. },
            ) => DeliveryOutcome::Closed,
        }
    }

    fn tablet_entity_count(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
    ) -> Pin<Box<dyn Future<Output = Result<usize, RouteRejection>> + Send>> {
        let endpoint = match self.validate_and_get_local(tablet_id, route_epoch) {
            Ok(ep) => ep,
            Err(rej) => return Box::pin(async move { Err(rej) }),
        };
        Box::pin(async move {
            endpoint
                .shard_entity_count(ShardId::LOCAL)
                .await
                .map_err(|_| RouteRejection::InvalidTablet {
                    tablet: tablet_id,
                    num_tablets: 0,
                })
        })
    }

    fn shutdown_tablet(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouteRejection>> + Send>> {
        let endpoint = match self.validate_and_get_local(tablet_id, route_epoch) {
            Ok(ep) => ep,
            Err(rej) => return Box::pin(async move { Err(rej) }),
        };
        Box::pin(async move {
            endpoint.shutdown_shard(ShardId::LOCAL).await;
            Ok(())
        })
    }

    fn watch_entity(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        entity_key: Vec<u8>,
        callback: SharedWatchCallback,
    ) -> Result<WatchEntityFuture, ExitReason> {
        let endpoint = match self.validate_and_get_local(tablet_id, route_epoch) {
            Ok(ep) => ep,
            Err(RouteRejection::NotOwner { .. }) => return Err(ExitReason::Passivated),
            Err(RouteRejection::InvalidTablet { .. }) => return Err(ExitReason::Normal),
        };
        let entity_id = self
            .id_codec
            .decode(&entity_key)
            .map_err(|_| ExitReason::Normal)?;
        let rx = endpoint.try_watch_entity(ShardId::LOCAL, entity_id, callback)?;
        Ok(Box::pin(async move {
            match rx.await {
                Ok(Ok((addr, wid))) => {
                    let cancel: WatchCancelFn = Box::new(move || {
                        let _ = addr.unwatch(wid);
                    });
                    Ok(cancel)
                }
                Ok(Err(reason)) => Err(reason),
                Err(_) => Err(ExitReason::Normal),
            }
        }))
    }

    fn drain_tablet(&self, tablet_id: TabletId) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let removed = self.local_tablets.write().remove(&tablet_id);
        Box::pin(async move {
            if let Some(ep) = removed {
                ep.shutdown_shard(ShardId::LOCAL).await;
            }
        })
    }

    fn activate_tablet(
        &self,
        tablet_id: TabletId,
        shard: ShardId,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + Send>> {
        if self.local_tablet(tablet_id).is_some() {
            return Box::pin(async { Ok(()) });
        }
        let Some(factory_ref) = self.shard_factories.get(shard.as_usize()).cloned() else {
            return Box::pin(async move {
                Err(ClusterError::InvalidConfig(format!(
                    "cannot activate tablet {tablet_id} on out-of-range {shard}"
                )))
            });
        };
        let tablets_map = Arc::clone(&self.local_tablets);
        let eager_id = self
            .eager_entity
            .as_ref()
            .and_then(|(t, id)| (*t == tablet_id).then(|| id.clone()));
        Box::pin(async move {
            let ep = factory_ref
                .ask(|reply| TabletFactoryCmd::SpawnEndpoint { reply })
                .await
                .map_err(|_| ClusterError::Closed)?;
            let transport = DirectShardTransport::single_endpoint(ep);
            let eager_transport = eager_id.as_ref().map(|_| transport.clone());
            let redundant = {
                let mut guard = tablets_map.write();
                if let Entry::Vacant(e) = guard.entry(tablet_id) {
                    e.insert(transport);
                    None
                } else {
                    Some(transport)
                }
            };
            if let Some(extra) = redundant {
                extra.shutdown_shard(ShardId::LOCAL).await;
            } else if let (Some(et), Some(id)) = (eager_transport, eager_id) {
                let _ = et.resolve_entity(ShardId::LOCAL, id).await;
            }
            Ok(())
        })
    }

    fn export_tablet_state(
        &self,
        tablet_id: TabletId,
        from_shard: ShardId,
        max_chunk_bytes: usize,
    ) -> ExportChunksFuture {
        let Some(factory_ref) = self.shard_factories.get(from_shard.as_usize()).cloned() else {
            return Box::pin(async move {
                Err(ClusterError::InvalidConfig(format!(
                    "cannot export tablet {tablet_id} from out-of-range {from_shard}"
                )))
            });
        };
        let num_tablets = self.topology.num_tablets();
        Box::pin(async move {
            let res = factory_ref
                .ask(|reply| TabletFactoryCmd::ExportTablet {
                    tablet: tablet_id,
                    num_tablets,
                    max_chunk_bytes,
                    reply,
                })
                .await
                .map_err(|_| ClusterError::Closed)?;
            res.map_err(ClusterError::InvalidConfig)
        })
    }

    fn import_tablet_state_chunk(
        &self,
        tablet_id: TabletId,
        target_shard: ShardId,
        chunk: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + Send>> {
        let Some(factory_ref) = self.shard_factories.get(target_shard.as_usize()).cloned() else {
            return Box::pin(async move {
                Err(ClusterError::InvalidConfig(format!(
                    "cannot import tablet {tablet_id} into out-of-range {target_shard}"
                )))
            });
        };
        Box::pin(async move {
            let res = factory_ref
                .ask(|reply| TabletFactoryCmd::ImportTabletChunk {
                    tablet: tablet_id,
                    chunk,
                    reply,
                })
                .await
                .map_err(|_| ClusterError::Closed)?;
            res.map_err(ClusterError::InvalidConfig)
        })
    }
}

struct RemoteEntityActorTarget<Id, M, IdC, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> {
    actor_id: ActorId,
    tablet_id: TabletId,
    entity_id: Id,
    transport: RemoteShardTransport<Id, M, IdC, MsgC, R, D>,
}

impl<Id, M, IdC, MsgC, R, D> RemoteActorTarget<M>
    for RemoteEntityActorTarget<Id, M, IdC, MsgC, R, D>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    IdC: Codec<Id> + Send + Sync + 'static,
    MsgC: RemoteCodec<M>,
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
{
    fn is_closed(&self) -> bool {
        self.transport.state.ctx.shutdown.is_triggered()
    }

    fn tell(&self, msg: M) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + '_>> {
        let tablet_shard = ShardId(self.tablet_id.as_u32() as u16);
        let entity_id = self.entity_id.clone();
        let transport = self.transport.clone();
        Box::pin(async move {
            match transport.send_to_shard(tablet_shard, entity_id, msg).await {
                Ok(()) => Ok(()),
                Err(
                    ShardError::Full(m)
                    | ShardError::Closed(m)
                    | ShardError::InvalidShard { msg: m, .. },
                ) => Err(SendError::Closed(m)),
                Err(ShardError::Unavailable) => Err(SendError::Unavailable),
            }
        })
    }

    fn tell_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + '_>> {
        Box::pin(async move { with_ambient_trace(trace, self.tell(msg)).await })
    }

    fn try_tell(&self, msg: M) -> Result<(), TrySendError<M>> {
        let Some(owner) = self.transport.state.topology.owner(self.tablet_id) else {
            return Err(TrySendError::Closed(msg));
        };
        if owner.node == self.transport.state.local_node {
            return Err(TrySendError::Unavailable);
        }
        let link = self.transport.state.ctx.peer_links.get_or_spawn(
            owner.node,
            self.tablet_id.as_usize(),
            &self.transport.state.ctx,
        );
        let session = match link.try_acquire_credit() {
            Ok(s) => s,
            Err(CreditError::Exhausted) => return Err(TrySendError::Full(msg)),
            Err(CreditError::Closed) => return Err(TrySendError::Closed(msg)),
        };

        let mut entity_key = Vec::new();
        if self
            .transport
            .state
            .id_codec
            .encode(&self.entity_id, &mut entity_key)
            .is_err()
        {
            link.refund_credit(session.conn_gen);
            return Err(TrySendError::Closed(msg));
        }
        let mut payload = Vec::new();
        let mut enc_ctx = TrackedEncodeContext {
            registry: &self.transport.state.ctx.correlations,
            peer: owner.node,
            conn_gen: session.conn_gen,
            registered: Vec::new(),
            swept_cancelled: Vec::new(),
        };
        if self
            .transport
            .state
            .msg_codec
            .encode(msg, &mut enc_ctx, &mut payload)
            .is_err()
        {
            self.transport
                .state
                .ctx
                .correlations
                .remove_replies(&enc_ctx.registered);
            link.refund_credit(session.conn_gen);
            return Err(TrySendError::Unavailable);
        }
        for cancelled_id in enc_ctx.swept_cancelled {
            push_control_frame(
                &session.lane,
                &WireFrame::CancelReply {
                    corr_id: cancelled_id,
                },
                self.transport.state.ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &self.transport.state.ctx.stats.frames_sent,
            );
        }

        let delivery_id = if enc_ctx.registered.is_empty() {
            CorrelationId::NONE
        } else {
            self.transport
                .state
                .ctx
                .correlations
                .register_fire_and_forget_ack(
                    owner.node,
                    session.conn_gen,
                    enc_ctx.registered.clone(),
                )
        };

        let frame = WireFrame::EntityTell {
            delivery_id,
            mode: TellMode::TryTell,
            region_id: self.transport.state.region_id,
            tablet_id: self.tablet_id,
            route_epoch: owner.epoch,
            entity_key,
            payload,
        };
        let mut encoded = Vec::with_capacity(96);
        if encode_frame_with_trace(
            &frame,
            current_trace_context(),
            self.transport.state.ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &mut encoded,
        )
        .is_err()
            || session.lane.push_data(encoded).is_err()
        {
            if !delivery_id.is_none() {
                self.transport
                    .state
                    .ctx
                    .correlations
                    .remove_delivery_ack(delivery_id);
            }
            self.transport
                .state
                .ctx
                .correlations
                .remove_replies(&enc_ctx.registered);
            link.refund_credit(session.conn_gen);
            return Err(TrySendError::Unavailable);
        }
        self.transport
            .state
            .ctx
            .stats
            .frames_sent
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn try_tell_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Result<(), TrySendError<M>> {
        in_ambient_trace(trace, || self.try_tell(msg))
    }

    fn passivate(&self) -> Result<(), SendError<()>> {
        self.transport
            .passivate_entity(
                ShardId(self.tablet_id.as_u32() as u16),
                self.entity_id.clone(),
            )
            .map_err(|_| SendError::Unavailable)
    }

    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId {
        let ctx = &self.transport.state.ctx;
        if ctx.shutdown.is_triggered() {
            let wid = ctx.watches.alloc_watcher_id();
            callback(DownEvent {
                actor_id: self.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::Normal,
            });
            return wid;
        }

        let Some(owner) = self.transport.state.topology.owner(self.tablet_id) else {
            let wid = ctx.watches.alloc_watcher_id();
            callback(DownEvent {
                actor_id: self.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::Normal,
            });
            return wid;
        };

        if owner.node == self.transport.state.local_node {
            let (wid, watch_id) = match ctx.watches.register(
                owner.node,
                self.transport.state.region_id,
                self.tablet_id,
                owner.epoch,
                Vec::new(),
                self.actor_id,
                callback,
            ) {
                Ok(ids) => ids,
                Err((wid, cb)) => {
                    cb(DownEvent {
                        actor_id: self.actor_id,
                        incarnation: Incarnation(0),
                        reason: ExitReason::Normal,
                    });
                    return wid;
                }
            };
            if let Some(local) = self.transport.state.local_tablet(self.tablet_id) {
                let ctx_cb = Arc::clone(ctx);
                let forward: SharedWatchCallback = Box::new(move |down| {
                    ctx_cb.watches.fire_one(watch_id, down);
                });
                if let Err(reason) =
                    local.try_watch_entity(ShardId::LOCAL, self.entity_id.clone(), forward)
                {
                    ctx.watches.fire_one(
                        watch_id,
                        DownEvent {
                            actor_id: self.actor_id,
                            incarnation: Incarnation(0),
                            reason,
                        },
                    );
                }
            } else {
                ctx.watches.fire_one(
                    watch_id,
                    DownEvent {
                        actor_id: self.actor_id,
                        incarnation: Incarnation(0),
                        reason: ExitReason::Normal,
                    },
                );
            }
            return wid;
        }

        let already_quarantined = {
            let guard = ctx.membership.lock();
            match guard.member(owner.node) {
                Some(rec) if rec.status == MemberStatus::Quarantined => Some(rec.node_epoch),
                Some(_) => None,
                None => guard.quarantined_epoch(owner.node),
            }
        };
        if let Some(q_epoch) = already_quarantined {
            let wid = ctx.watches.alloc_watcher_id();
            callback(DownEvent {
                actor_id: self.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::NodeDown {
                    node: owner.node,
                    node_epoch: q_epoch.as_u64(),
                },
            });
            return wid;
        }

        let mut entity_key = Vec::new();
        if self
            .transport
            .state
            .id_codec
            .encode(&self.entity_id, &mut entity_key)
            .is_err()
        {
            let wid = ctx.watches.alloc_watcher_id();
            callback(DownEvent {
                actor_id: self.actor_id,
                incarnation: Incarnation(0),
                reason: ExitReason::Normal,
            });
            return wid;
        }

        let (wid, watch_id) = match ctx.watches.register(
            owner.node,
            self.transport.state.region_id,
            self.tablet_id,
            owner.epoch,
            entity_key.clone(),
            self.actor_id,
            callback,
        ) {
            Ok(ids) => ids,
            Err((wid, cb)) => {
                cb(DownEvent {
                    actor_id: self.actor_id,
                    incarnation: Incarnation(0),
                    reason: ExitReason::Normal,
                });
                return wid;
            }
        };

        let post_quarantined = {
            let guard = ctx.membership.lock();
            match guard.member(owner.node) {
                Some(rec) if rec.status == MemberStatus::Quarantined => Some(rec.node_epoch),
                Some(_) => None,
                None => guard.quarantined_epoch(owner.node),
            }
        };
        if let Some(q_epoch) = post_quarantined {
            ctx.watches.fail_node(owner.node, q_epoch);
            return wid;
        }

        let link = ctx
            .peer_links
            .get_or_spawn(owner.node, self.tablet_id.as_usize(), ctx);
        if let Some(session) = link.active_session() {
            let frame = WireFrame::WatchEntity {
                watch_id,
                region_id: self.transport.state.region_id,
                tablet_id: self.tablet_id,
                route_epoch: owner.epoch,
                entity_key,
            };
            let _ = push_control_frame(
                &session.lane,
                &frame,
                ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &ctx.stats.frames_sent,
            );
        }
        wid
    }

    fn unwatch(&self, id: WatcherId) -> bool {
        let ctx = &self.transport.state.ctx;
        let Some((target_node, kind)) = ctx.watches.remove(id) else {
            return false;
        };
        let OutboundWatchKind::Entity {
            region_id,
            tablet_id,
            ..
        } = kind
        else {
            return true;
        };
        let slot = tablet_id.as_usize() % ctx.num_shards.max(1);
        if let Some(link) = ctx
            .peer_links
            .existing_for_peer(target_node)
            .into_iter()
            .nth(slot)
            && let Some(session) = link.active_session()
        {
            let frame = WireFrame::UnwatchEntity {
                watch_id: CorrelationId(id.0),
                region_id,
                tablet_id,
            };
            let _ = push_control_frame(
                &session.lane,
                &frame,
                ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &ctx.stats.frames_sent,
            );
        }
        true
    }
}

/// Masterless virtual-tablet [`ShardTransport`] routing local tablets directly
/// across cores (zero serialization) and remote tablets peer-to-peer over
/// credit-backpressured links with fencing-epoch validation.
pub struct RemoteShardTransport<Id, M, IdC, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> {
    state: Arc<LocalRegionState<Id, M, IdC, MsgC, R, D>>,
}

impl<Id, M, IdC, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> Clone
    for RemoteShardTransport<Id, M, IdC, MsgC, R, D>
{
    #[inline]
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

impl<Id, M, IdC, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug
    for RemoteShardTransport<Id, M, IdC, MsgC, R, D>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteShardTransport")
            .field("region_id", &self.state.region_id)
            .field("local_node", &self.state.local_node)
            .field("num_tablets", &self.num_tablets())
            .finish()
    }
}

impl<Id, M, IdC, MsgC, R: GatedActorRuntime, D: ClusterDriver<R>>
    RemoteShardTransport<Id, M, IdC, MsgC, R, D>
{
    /// Returns the logical [`RegionId`] served by this transport.
    #[inline]
    pub fn region_id(&self) -> RegionId {
        self.state.region_id
    }

    /// Returns the number of virtual tablets configured in this region.
    #[inline]
    pub fn num_tablets(&self) -> usize {
        self.state.topology.num_tablets()
    }

    /// Returns a snapshot clone of this node's cached [`TabletTable`].
    pub fn tablet_table(&self) -> TabletTable {
        self.state.topology.current_table()
    }

    /// Applies a monotonic [`TabletOwner`] update to this region's topology provider.
    pub fn update_tablet_owner(&self, tablet: TabletId, owner: TabletOwner) -> bool {
        self.state.topology.on_not_owner_hint(tablet, owner)
    }

    pub(crate) fn entity_proxy_ref(
        &self,
        tablet_id: TabletId,
        entity_id: Id,
    ) -> ActorRef<M, R::Timer>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        M: Send + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<M>,
    {
        let mut h = Fnv1a64Local(0xcbf2_9ce4_8422_2325);
        h.write(&self.state.region_id.as_u32().to_le_bytes());
        h.write(&tablet_id.as_u32().to_le_bytes());
        let owner = self.state.topology.owner(tablet_id);
        let node = owner.map_or(self.state.local_node, |o| o.node);
        let shard = owner.map_or(ShardId::LOCAL, |o| o.shard);
        let actor_id = ActorId::new(node, shard, LocalId(h.finish().max(1)));
        let target = Arc::new(RemoteEntityActorTarget {
            actor_id,
            tablet_id,
            entity_id,
            transport: self.clone(),
        });
        ActorRef::from_remote(actor_id, target)
    }

    fn send_cancelled_advisories(&self, session: &ActiveSession, cancelled: &[CorrelationId]) {
        for &corr_id in cancelled {
            push_control_frame(
                &session.lane,
                &WireFrame::CancelReply { corr_id },
                self.state.ctx.config.enable_crc32c,
                session.max_frame_bytes,
                &self.state.ctx.stats.frames_sent,
            );
        }
    }
}

impl<Id, M, IdC, MsgC, R, D> ShardTransport<Id, M>
    for RemoteShardTransport<Id, M, IdC, MsgC, R, D>
where
    Id: Ord + Clone + Send + Sync + 'static,
    M: Send + 'static,
    IdC: Codec<Id> + Send + Sync + 'static,
    MsgC: RemoteCodec<M>,
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
{
    type Timer = R::Timer;

    #[inline]
    fn num_shards(&self) -> usize {
        self.num_tablets()
    }

    async fn send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        mut msg: M,
    ) -> Result<(), ShardError<M>> {
        let tablet_id = TabletId::from_shard(shard);
        let max_retries = self.state.ctx.config.max_route_retries;

        let owner = {
            let mut resolved = None;
            for attempt in 0..=max_retries {
                let Some(owner) = self.state.topology.owner(tablet_id) else {
                    return Err(ShardError::InvalidShard {
                        shard,
                        num_shards: self.state.topology.num_tablets(),
                        msg,
                    });
                };

                if owner.node != self.state.local_node {
                    resolved = Some(owner);
                    break;
                }

                let local_valid = self
                    .state
                    .topology
                    .validate_ownership(tablet_id, owner.epoch, self.state.local_node, None)
                    .is_ok();
                if local_valid && let Some(local) = self.state.local_tablet(tablet_id) {
                    match local
                        .send_to_shard(ShardId::LOCAL, entity_id.clone(), msg)
                        .await
                    {
                        Ok(()) => return Ok(()),
                        Err(ShardError::Closed(returned))
                            if attempt < max_retries && !self.state.ctx.shutdown.is_triggered() =>
                        {
                            msg = returned;
                        }
                        Err(err) => return Err(err),
                    }
                } else if attempt == max_retries || self.state.ctx.shutdown.is_triggered() {
                    return Err(ShardError::Closed(msg));
                }

                let delay = Duration::from_millis(((attempt as u64 + 1) * 5).min(50));
                if !self.state.ctx.sleep_send(delay).await {
                    return Err(ShardError::Closed(msg));
                }
            }
            match resolved {
                Some(o) => o,
                None => return Err(ShardError::Unavailable),
            }
        };

        let link = self.state.ctx.peer_links.get_or_spawn(
            owner.node,
            tablet_id.as_usize(),
            &self.state.ctx,
        );
        let session = match link.acquire_credit().await {
            Ok(s) => s,
            Err(CreditError::Exhausted) => return Err(ShardError::Full(msg)),
            Err(CreditError::Closed) => return Err(ShardError::Closed(msg)),
        };

        let mut entity_key = Vec::new();
        if self
            .state
            .id_codec
            .encode(&entity_id, &mut entity_key)
            .is_err()
        {
            link.refund_credit(session.conn_gen);
            return Err(ShardError::Closed(msg));
        }

        let mut payload = Vec::new();
        let mut enc_ctx = TrackedEncodeContext {
            registry: &self.state.ctx.correlations,
            peer: owner.node,
            conn_gen: session.conn_gen,
            registered: Vec::new(),
            swept_cancelled: Vec::new(),
        };
        if self
            .state
            .msg_codec
            .encode(msg, &mut enc_ctx, &mut payload)
            .is_err()
        {
            self.state
                .ctx
                .correlations
                .remove_replies(&enc_ctx.registered);
            link.refund_credit(session.conn_gen);
            return Err(ShardError::Unavailable);
        }
        self.send_cancelled_advisories(&session, &enc_ctx.swept_cancelled);

        match self
            .state
            .deliver_encoded_remote(
                tablet_id,
                TellMode::Tell,
                entity_key,
                payload,
                enc_ctx.registered,
                Some((link, session, owner)),
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(_) => Err(ShardError::Unavailable),
        }
    }

    async fn try_send_to_shard(
        &self,
        shard: ShardId,
        entity_id: Id,
        msg: M,
    ) -> Result<(), ShardError<M>> {
        let tablet_id = TabletId::from_shard(shard);
        let Some(owner) = self.state.topology.owner(tablet_id) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.state.topology.num_tablets(),
                msg,
            });
        };

        if owner.node == self.state.local_node {
            if let Some(local) = self.state.local_tablet(tablet_id) {
                return local
                    .try_send_to_shard(ShardId::LOCAL, entity_id, msg)
                    .await;
            }
            return Err(ShardError::Closed(msg));
        }

        let link = self.state.ctx.peer_links.get_or_spawn(
            owner.node,
            tablet_id.as_usize(),
            &self.state.ctx,
        );
        let session = match link.try_acquire_credit() {
            Ok(s) => s,
            Err(CreditError::Exhausted) => return Err(ShardError::Full(msg)),
            Err(CreditError::Closed) => return Err(ShardError::Closed(msg)),
        };

        let mut entity_key = Vec::new();
        if self
            .state
            .id_codec
            .encode(&entity_id, &mut entity_key)
            .is_err()
        {
            link.refund_credit(session.conn_gen);
            return Err(ShardError::Closed(msg));
        }

        let mut payload = Vec::new();
        let mut enc_ctx = TrackedEncodeContext {
            registry: &self.state.ctx.correlations,
            peer: owner.node,
            conn_gen: session.conn_gen,
            registered: Vec::new(),
            swept_cancelled: Vec::new(),
        };
        if self
            .state
            .msg_codec
            .encode(msg, &mut enc_ctx, &mut payload)
            .is_err()
        {
            self.state
                .ctx
                .correlations
                .remove_replies(&enc_ctx.registered);
            link.refund_credit(session.conn_gen);
            return Err(ShardError::Unavailable);
        }
        self.send_cancelled_advisories(&session, &enc_ctx.swept_cancelled);

        match self
            .state
            .deliver_encoded_remote(
                tablet_id,
                TellMode::TryTell,
                entity_key,
                payload,
                enc_ctx.registered,
                Some((link, session, owner)),
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(_) => Err(ShardError::Unavailable),
        }
    }

    async fn resolve_entity(
        &self,
        shard: ShardId,
        entity_id: Id,
    ) -> Result<ActorRef<M, R::Timer>, ShardError<()>> {
        let tablet_id = TabletId::from_shard(shard);
        let Some(owner) = self.state.topology.owner(tablet_id) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.state.topology.num_tablets(),
                msg: (),
            });
        };

        if owner.node == self.state.local_node {
            if let Some(local) = self.state.local_tablet(tablet_id) {
                return local.resolve_entity(ShardId::LOCAL, entity_id).await;
            }
            return Err(ShardError::Closed(()));
        }

        let mut entity_key = Vec::new();
        self.state
            .id_codec
            .encode(&entity_id, &mut entity_key)
            .map_err(|_| ShardError::Closed(()))?;
        let mut h = Fnv1a64Local(0xcbf2_9ce4_8422_2325);
        h.write(&entity_key);
        let actor_id = ActorId::new(owner.node, owner.shard, LocalId(h.finish().max(1)));

        let target = Arc::new(RemoteEntityActorTarget {
            actor_id,
            tablet_id,
            entity_id,
            transport: self.clone(),
        });
        Ok(ActorRef::from_remote(actor_id, target))
    }

    fn passivate_entity(&self, shard: ShardId, entity_id: Id) -> Result<(), ShardError<()>> {
        let tablet_id = TabletId::from_shard(shard);
        let Some(owner) = self.state.topology.owner(tablet_id) else {
            return Err(ShardError::InvalidShard {
                shard,
                num_shards: self.state.topology.num_tablets(),
                msg: (),
            });
        };

        if owner.node == self.state.local_node {
            if let Some(local) = self.state.local_tablet(tablet_id) {
                return local.passivate_entity(ShardId::LOCAL, entity_id);
            }
            return Err(ShardError::Closed(()));
        }

        let mut entity_key = Vec::new();
        self.state
            .id_codec
            .encode(&entity_id, &mut entity_key)
            .map_err(|_| ShardError::Closed(()))?;

        let link = self.state.ctx.peer_links.get_or_spawn(
            owner.node,
            tablet_id.as_usize(),
            &self.state.ctx,
        );
        let Some(session) = link.active_session() else {
            return Err(ShardError::Unavailable);
        };
        let frame = WireFrame::EntityPassivate {
            delivery_id: CorrelationId::NONE,
            region_id: self.state.region_id,
            tablet_id,
            route_epoch: owner.epoch,
            entity_key,
        };
        if push_control_frame(
            &session.lane,
            &frame,
            self.state.ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &self.state.ctx.stats.frames_sent,
        ) {
            Ok(())
        } else {
            Err(ShardError::Unavailable)
        }
    }

    async fn shard_entity_count(&self, shard: ShardId) -> Result<usize, AskError> {
        let tablet_id = TabletId::from_shard(shard);
        let Some(owner) = self.state.topology.owner(tablet_id) else {
            return Err(AskError::Closed);
        };

        if owner.node == self.state.local_node {
            let Some(local) = self.state.local_tablet(tablet_id) else {
                return Err(AskError::Closed);
            };
            return local.shard_entity_count(ShardId::LOCAL).await;
        }

        let link = self.state.ctx.peer_links.get_or_spawn(
            owner.node,
            tablet_id.as_usize(),
            &self.state.ctx,
        );
        let session = match link.active_session() {
            Some(s) => s,
            None => {
                link.wait_connected().await.map_err(|_| AskError::Closed)?;
                link.active_session().ok_or(AskError::Closed)?
            }
        };

        let (reply_tx, reply_rx) = ReplyTo::<u64>::channel();
        let (corr_id, swept) = self
            .state
            .ctx
            .correlations
            .register_reply(
                owner.node,
                session.conn_gen,
                Box::new(CountPendingReply(reply_tx)),
            )
            .map_err(|_| AskError::Closed)?;
        self.send_cancelled_advisories(&session, &swept);

        let mut corr_guard = ReplyCorrGuard::new(
            &self.state.ctx.correlations,
            vec![corr_id],
            self.state.ctx.config.enable_crc32c,
            &self.state.ctx.stats.frames_sent,
        );

        let frame = WireFrame::TabletEntityCount {
            corr_id,
            region_id: self.state.region_id,
            tablet_id,
            route_epoch: owner.epoch,
        };
        if !push_control_frame(
            &session.lane,
            &frame,
            self.state.ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &self.state.ctx.stats.frames_sent,
        ) {
            return Err(AskError::Closed);
        }
        corr_guard.sent_session = Some(session);

        let res = reply_rx.await.map(|c| c as usize);
        corr_guard.disarm();
        res
    }

    async fn shutdown_shard(&self, shard: ShardId) {
        let tablet_id = TabletId::from_shard(shard);
        let Some(owner) = self.state.topology.owner(tablet_id) else {
            return;
        };

        if owner.node == self.state.local_node {
            if let Some(local) = self.state.local_tablet(tablet_id) {
                local.shutdown_shard(ShardId::LOCAL).await;
            }
            return;
        }

        let link = self.state.ctx.peer_links.get_or_spawn(
            owner.node,
            tablet_id.as_usize(),
            &self.state.ctx,
        );
        let Some(session) = link.active_session() else {
            return;
        };
        let (reply_tx, reply_rx) = ReplyTo::<()>::channel();
        let Ok((corr_id, swept)) = self.state.ctx.correlations.register_reply(
            owner.node,
            session.conn_gen,
            Box::new(UnitPendingReply(reply_tx)),
        ) else {
            return;
        };
        self.send_cancelled_advisories(&session, &swept);

        let mut corr_guard = ReplyCorrGuard::new(
            &self.state.ctx.correlations,
            vec![corr_id],
            self.state.ctx.config.enable_crc32c,
            &self.state.ctx.stats.frames_sent,
        );

        let frame = WireFrame::TabletShutdown {
            corr_id,
            region_id: self.state.region_id,
            tablet_id,
            route_epoch: owner.epoch,
        };
        if push_control_frame(
            &session.lane,
            &frame,
            self.state.ctx.config.enable_crc32c,
            session.max_frame_bytes,
            &self.state.ctx.stats.frames_sent,
        ) {
            corr_guard.sent_session = Some(session);
            let _ = reply_rx.await;
            corr_guard.disarm();
        }
    }
}

struct CountPendingReply(ReplyTo<u64>);

impl PendingReply for CountPendingReply {
    fn complete(self: Box<Self>, result: Result<Vec<u8>, AskError>) {
        if let Ok(bytes) = result
            && let Ok(arr) = <[u8; 8]>::try_from(bytes.as_slice())
        {
            let _ = self.0.send(u64::from_le_bytes(arr));
        }
    }

    fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}

struct UnitPendingReply(ReplyTo<()>);

impl PendingReply for UnitPendingReply {
    fn complete(self: Box<Self>, result: Result<Vec<u8>, AskError>) {
        if result.is_ok() {
            let _ = self.0.send(());
        }
    }

    fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}

struct Fnv1a64Local(u64);

impl Hasher for Fnv1a64Local {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

/// Type alias for a cluster-routed [`ShardRegion`] backed by [`RemoteShardTransport`].
pub type ClusteredShardRegion<Id, M, IdC, MsgC, R, D, P = HashPartitioner> =
    ShardRegion<Id, M, RemoteShardTransport<Id, M, IdC, MsgC, R, D>, P>;

/// Cheap, cloneable (`Send + Sync`) observability handle for a [`ClusterNodeCore`] exposing
/// live metrics, SWIM membership, quarantine state, and `:observer` snapshots.
pub struct ClusterObserverHandle<R: GatedActorRuntime, D: ClusterDriver<R>> {
    system_observer: ShardedObserverHandle<R>,
    ctx: Arc<NodeTransportContext<R, D>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> Clone for ClusterObserverHandle<R, D> {
    fn clone(&self) -> Self {
        Self {
            system_observer: self.system_observer.clone(),
            ctx: Arc::clone(&self.ctx),
        }
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for ClusterObserverHandle<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterObserverHandle")
            .field("node_id", &self.ctx.config.node_id)
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> ClusterObserverHandle<R, D> {
    /// Returns this node's [`NodeId`].
    #[inline]
    pub fn node_id(&self) -> NodeId {
        self.ctx.config.node_id
    }

    /// Returns a point-in-time [`ClusterMetrics`] snapshot.
    #[inline]
    pub fn metrics(&self) -> ClusterMetrics {
        self.ctx.metrics_snapshot()
    }

    /// Returns all known remote SWIM cluster members.
    pub fn members(&self) -> Vec<MemberRecord> {
        self.ctx.membership.lock().members()
    }

    /// Returns all currently reachable (`Alive` or `Suspect`) remote cluster members.
    pub fn reachable_peers(&self) -> Vec<MemberRecord> {
        self.ctx.membership.lock().reachable_peers()
    }

    /// Returns all quarantined `(NodeId, NodeEpoch)` watermarks.
    pub fn quarantined_nodes(&self) -> Vec<(NodeId, NodeEpoch)> {
        self.ctx.membership.lock().quarantined_nodes()
    }

    /// Captures a full Erlang `:observer`-style cluster snapshot.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<ClusterObserverSnapshot, AskError> {
        let local_system = self.system_observer.observer_snapshot(top_entries).await?;
        let members = self.members();
        let quarantined_nodes = self.quarantined_nodes();
        let (topology_epoch, tablet_owners) = {
            let topo = self.ctx.primary_topology.read().clone();
            match topo {
                Some(provider) => {
                    let table = provider.current_table();
                    let owners = table
                        .owners()
                        .iter()
                        .enumerate()
                        .map(|(i, &owner)| (TabletId(i as u32), owner))
                        .collect();
                    (table.topology_epoch(), owners)
                }
                None => (RouteEpoch(0), Vec::new()),
            }
        };
        let raft = self.ctx.raft_observer.read().as_ref().map(|f| f());
        let crdt_keys = self.ctx.crdts.key_count();
        let metrics = self.metrics();
        Ok(ClusterObserverSnapshot {
            node_id: self.ctx.config.node_id,
            node_epoch: self.ctx.config.node_epoch,
            cluster_id: self.ctx.config.cluster_id,
            local_system,
            members,
            quarantined_nodes,
            topology_epoch,
            tablet_owners,
            raft,
            crdt_keys,
            frames_sent: metrics.frames_sent,
            frames_received: metrics.frames_received,
            active_peer_links: metrics
                .outbound_links
                .saturating_add(metrics.active_inbound_connections),
            active_remote_watches: metrics.active_remote_watches,
        })
    }
}

/// Lightweight, cloneable (`Send + Sync`) handle for publishing cluster-wide Pub/Sub topic
/// events and mutating/reading AP delta-state CRDTs without holding an owning node handle.
pub struct ClusterPublisher<R: GatedActorRuntime, D: ClusterDriver<R>> {
    pub(crate) ctx: Weak<NodeTransportContext<R, D>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> Clone for ClusterPublisher<R, D> {
    fn clone(&self) -> Self {
        Self {
            ctx: Weak::clone(&self.ctx),
        }
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for ClusterPublisher<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterPublisher")
            .field("node_id", &self.node_id())
            .field("alive", &self.is_alive())
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> ClusterPublisher<R, D> {
    pub(crate) fn upgrade_ctx(&self) -> Result<Arc<NodeTransportContext<R, D>>, ClusterError> {
        self.ctx.upgrade().ok_or(ClusterError::Closed)
    }

    /// Returns this publisher's local [`NodeId`], or `None` once the node has shut down.
    #[inline]
    #[must_use]
    pub fn node_id(&self) -> Option<NodeId> {
        self.ctx.upgrade().map(|c| c.config.node_id)
    }

    /// Returns `true` while the owning node is still active.
    #[inline]
    #[must_use]
    pub fn is_alive(&self) -> bool {
        self.ctx
            .upgrade()
            .is_some_and(|c| !c.shutdown.is_triggered())
    }

    /// Publishes `event` to all local subscribers (zero-serialization fast path) and fans out
    /// one encoded [`WireFrame::TopicPublish`] to all connected cluster peers.
    pub fn publish_topic<E, C>(
        &self,
        topic: &Topic<E>,
        event: E,
        codec: &C,
    ) -> Result<usize, ClusterError>
    where
        E: Clone + Send + 'static,
        C: Codec<E>,
    {
        let ctx = self.upgrade_ctx()?;
        ctx.topics.publish(topic, event, codec, &ctx)
    }
}

/// `#![no_std]` runtime-agnostic cluster node control plane hosting SWIM gossip, symmetric
/// Raft topology, virtual-tablet sharding, AP CRDTs, direct remote actors/links, cluster
/// service discovery, and cluster Pub/Sub over any [`GatedActorRuntime`] and [`ClusterDriver`].
pub struct ClusterNodeCore<R: GatedActorRuntime, D: ClusterDriver<R>> {
    sharded: ShardedCore<R>,
    listen_addr: SocketAddr,
    advertise_addr: SocketAddr,
    pub(crate) ctx: Arc<NodeTransportContext<R, D>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for ClusterNodeCore<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterNodeCore")
            .field("node_id", &self.ctx.config.node_id)
            .field("listen_addr", &self.listen_addr)
            .field("advertise_addr", &self.advertise_addr)
            .field("num_shards", &self.ctx.num_shards)
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> ClusterNodeCore<R, D> {
    /// Starts a [`ClusterNodeCore`] over an already-booted [`ShardedCore<R>`] and [`ClusterDriver`].
    pub async fn start(
        sharded: ShardedCore<R>,
        mut config: ClusterCoreConfig,
        driver: D,
    ) -> Result<Self, ClusterError> {
        if let Some(adv) = config.advertise_addr
            && adv.ip().is_unspecified()
        {
            return Err(ClusterError::InvalidConfig(format!(
                "advertise_addr `{adv}` must not be an unspecified IP address"
            )));
        }
        config.max_frame_bytes = config.max_frame_bytes.max(64);
        config.initial_credits = config.initial_credits.max(1);
        config.max_inbound_connections = config.max_inbound_connections.max(1);
        config.outbound_queue_capacity = config.outbound_queue_capacity.max(1);
        config.max_pending_replies = config.max_pending_replies.max(1);
        config.max_remote_watches = config.max_remote_watches.max(1);
        config.seed_discovery_interval = config
            .seed_discovery_interval
            .max(Duration::from_millis(50));

        let num_shards = sharded.num_shards();
        let Ok(num_shards_u16) = u16::try_from(num_shards) else {
            return Err(ClusterError::InvalidConfig(format!(
                "num_shards {num_shards} exceeds u16::MAX"
            )));
        };
        let invoker = sharded.invoker();
        let peers = Arc::new(PeerDirectory::new(config.peers.clone()));
        let seeds = Arc::new(SeedDirectory::new(&config.seeds));
        let bound_listen_addr = RwLock::new(config.listen_addr);
        let initial_advertise = resolve_advertise_addr(config.advertise_addr, config.listen_addr);
        let peer_links = PeerLinkPool::new(num_shards);
        let inbound_sessions = InboundSessionRegistry::new();
        let regions = Arc::new(RegionRegistry::new());
        let correlations = Arc::new(NodeCorrelationRegistry::new(config.max_pending_replies));
        let membership = Mutex::new(SwimMembership::new(
            config.node_id,
            config.node_epoch,
            initial_advertise,
            num_shards_u16,
            config.swim,
        ));
        let events = ClusterEventBus::new();
        let watches = RemoteWatchRegistry::new(config.max_remote_watches);
        let shutdown = ShutdownSignal::new();
        let stats = Arc::new(TransportStats::default());
        let started_at = driver.now();

        let ctx = Arc::new(NodeTransportContext {
            config,
            driver,
            num_shards,
            started_at,
            invoker,
            peers,
            seeds,
            bound_listen_addr,
            gossip_started: AtomicBool::new(false),
            peer_links,
            inbound_sessions,
            regions,
            correlations,
            membership,
            events,
            watches,
            raft_driver: RwLock::new(None),
            observed_raft_leader: Mutex::new(None),
            raft_observer: RwLock::new(None),
            primary_topology: RwLock::new(None),
            raft_proposals: RaftProposalRegistry::new(),
            tablet_transfer_acks: TabletTransferAckRegistry::new(),
            direct_actors: Arc::new(DirectActorRegistry::new()),
            remote_links: RemoteLinkRegistry::new(),
            services: ClusterServiceDirectory::new(),
            topics: Arc::new(ClusterTopicBus::new()),
            crdts: Arc::new(DistributedDataStore::new()),
            shutdown,
            stats,
            next_conn_gen: AtomicU64::new(0),
        });

        let listen_addr = match ctx.driver.start_inbound_listener(Arc::clone(&ctx)).await {
            Ok(addr) => addr,
            Err(err) => {
                ctx.shutdown.trigger();
                return Err(err);
            }
        };
        let advertise_addr = resolve_advertise_addr(ctx.config.advertise_addr, listen_addr);

        let publisher = ClusterPublisher {
            ctx: Arc::downgrade(&ctx),
        };
        let _ = sharded
            .provide_shard_service(move |_shard| publisher.clone())
            .await;

        start_gossip_driver(Arc::clone(&ctx));
        Ok(Self {
            sharded,
            listen_addr,
            advertise_addr,
            ctx,
        })
    }

    /// Borrows the underlying [`ShardedCore<R>`].
    #[inline]
    pub fn sharded(&self) -> &ShardedCore<R> {
        &self.sharded
    }

    /// Borrows the shared [`NodeTransportContext<R, D>`].
    #[inline]
    pub fn transport_ctx(&self) -> &Arc<NodeTransportContext<R, D>> {
        &self.ctx
    }

    /// Returns a lightweight, cloneable [`ClusterPublisher`] handle.
    #[inline]
    #[must_use]
    pub fn publisher(&self) -> ClusterPublisher<R, D> {
        ClusterPublisher {
            ctx: Arc::downgrade(&self.ctx),
        }
    }

    /// Runs `init` once on every shard and registers the returned `!Send` service in
    /// each shard's [`crate::ShardServices`].
    pub async fn provide_shard_service<T, Init, InitFut, E>(
        &self,
        init: Init,
    ) -> Result<(), Result<E, AskError>>
    where
        T: 'static,
        E: Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<T, E>> + 'static,
    {
        self.sharded.provide_shard_service_fallible(init).await
    }

    /// Returns this node's [`NodeId`].
    #[inline]
    pub fn node_id(&self) -> NodeId {
        self.ctx.config.node_id
    }

    /// Returns this node's boot [`NodeEpoch`].
    #[inline]
    pub fn node_epoch(&self) -> NodeEpoch {
        self.ctx.config.node_epoch
    }

    /// Returns the actual bound listening [`SocketAddr`].
    #[inline]
    pub const fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    /// Returns the effective routable [`SocketAddr`] advertised to peers in SWIM gossip.
    #[inline]
    pub const fn advertise_addr(&self) -> SocketAddr {
        self.advertise_addr
    }

    /// Dynamically adds a SWIM/gossip seed [`SocketAddr`] at runtime.
    pub fn add_seed(&self, addr: SocketAddr) -> bool {
        let added = self.ctx.seeds.add_static(addr);
        ensure_gossip_driver_started(Arc::clone(&self.ctx));
        added
    }

    /// Removes a previously configured or discovered seed [`SocketAddr`] at runtime.
    pub fn remove_seed(&self, addr: SocketAddr) -> bool {
        self.ctx.seeds.remove_static(addr)
    }

    /// Returns a point-in-time snapshot of all currently known static and discovered seeds.
    pub fn seeds(&self) -> Vec<SocketAddr> {
        self.ctx.seeds.snapshot()
    }

    /// Returns the number of local shards hosted by this node.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.ctx.num_shards
    }

    /// Returns a point-in-time [`ClusterMetrics`] snapshot for this node.
    #[inline]
    pub fn metrics(&self) -> ClusterMetrics {
        self.ctx.metrics_snapshot()
    }

    /// Returns a snapshot of all remote cluster members known via SWIM/gossip.
    pub fn members(&self) -> Vec<MemberRecord> {
        self.ctx.membership.lock().members()
    }

    /// Returns all currently reachable (`Alive` or `Suspect`) remote cluster members.
    pub fn reachable_peers(&self) -> Vec<MemberRecord> {
        self.ctx.membership.lock().reachable_peers()
    }

    /// Returns `true` if `(peer, epoch)` has been permanently quarantined.
    #[inline]
    pub fn is_quarantined(&self, peer: NodeId, epoch: NodeEpoch) -> bool {
        self.ctx.is_quarantined(peer, epoch)
    }

    /// Returns all currently quarantined `(NodeId, NodeEpoch)` watermarks ordered by [`NodeId`].
    pub fn quarantined_nodes(&self) -> Vec<(NodeId, NodeEpoch)> {
        self.ctx.membership.lock().quarantined_nodes()
    }

    /// Returns a cheap, cloneable (`Send + Sync`) [`ClusterObserverHandle`].
    pub fn observer_handle(&self) -> ClusterObserverHandle<R, D> {
        ClusterObserverHandle {
            system_observer: self.sharded.observer_handle(),
            ctx: Arc::clone(&self.ctx),
        }
    }

    /// Captures a non-blocking Erlang `:observer`-style cluster snapshot.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<ClusterObserverSnapshot, AskError> {
        self.observer_handle().observer_snapshot(top_entries).await
    }

    /// Authoritatively quarantines `(peer, epoch)`.
    pub fn quarantine_peer(&self, peer: NodeId, epoch: NodeEpoch) {
        let actions = self.ctx.membership.lock().quarantine_node(peer, epoch);
        execute_swim_actions(actions, &self.ctx);
    }

    /// Subscribes a callback to cluster membership and quarantine [`ClusterEvent`]s.
    pub fn subscribe_cluster_events<F>(&self, callback: F) -> SubscriptionId
    where
        F: Fn(ClusterEvent) + Send + Sync + 'static,
    {
        self.ctx.events.subscribe(Arc::new(callback))
    }

    /// Unsubscribes a previously registered [`ClusterEvent`] callback.
    pub fn unsubscribe_cluster_events(&self, id: SubscriptionId) -> bool {
        self.ctx.events.unsubscribe(id)
    }

    /// Exposes a local non-sharded actor for direct remote messaging, watch, and link.
    pub fn expose_actor<M, C>(
        &self,
        actor: &ActorRef<M, R::Timer>,
        codec: C,
    ) -> Result<ActorId, ClusterError>
    where
        M: Send + 'static,
        C: RemoteCodec<M>,
    {
        self.ctx.direct_actors.expose(actor, codec)
    }

    /// Explicitly removes a previously exposed direct actor from remote dispatch.
    pub fn unexpose_actor(&self, actor_id: ActorId) -> bool {
        self.ctx.direct_actors.unexpose(actor_id)
    }

    /// Constructs a location-transparent [`ActorRef<M, R::Timer>`] targeting an exposed actor.
    pub fn remote_actor_ref<M, C>(&self, actor_id: ActorId, codec: C) -> ActorRef<M, R::Timer>
    where
        M: Send + 'static,
        C: RemoteCodec<M>,
    {
        let target = Arc::new(DirectRemoteActorTarget {
            actor_id,
            codec,
            ctx: Arc::clone(&self.ctx),
            _marker: PhantomData,
        });
        ActorRef::from_remote(actor_id, target)
    }

    /// Establishes a bidirectional Erlang/OTP remote link.
    pub fn link_remote<M: Send + 'static>(
        &self,
        local: &ActorRef<M, R::Timer>,
        remote_actor: ActorId,
    ) -> Result<RemoteLinkHandle, ClusterError> {
        self.ctx
            .remote_links
            .initiate_link(local, remote_actor, &self.ctx)
    }

    /// Tears down a previously established bidirectional remote link.
    pub fn unlink_remote(&self, handle: RemoteLinkHandle) -> bool {
        self.ctx.remote_links.unlink(handle, &self.ctx)
    }

    /// Registers a local actor under `key` in the cluster-wide `Receptionist` directory.
    pub fn register_cluster_service<M, C>(
        &self,
        key: &ServiceKey<M>,
        actor: &ActorRef<M, R::Timer>,
        codec: C,
    ) -> Result<(), ClusterError>
    where
        M: Send + 'static,
        C: RemoteCodec<M>,
    {
        self.ctx
            .services
            .register_local(key, actor, codec, &self.ctx)
    }

    /// Deregisters a previously registered local actor from the cluster-wide `Receptionist`.
    pub fn deregister_cluster_service<M>(&self, key: &ServiceKey<M>, actor_id: ActorId) -> bool {
        self.ctx.services.deregister_local(key, actor_id, &self.ctx)
    }

    /// Returns a live [`Listing<ActorRef<M, R::Timer>>`] across the cluster.
    pub fn find_cluster_service<M, C>(
        &self,
        key: &ServiceKey<M>,
        codec: C,
    ) -> Listing<ActorRef<M, R::Timer>>
    where
        M: Send + 'static,
        C: RemoteCodec<M> + Clone,
    {
        self.ctx.services.find(key, codec, &self.ctx)
    }

    /// Creates a dynamic [`ClusterGroupRouter`] over all local and remote instances of `key`.
    pub fn cluster_group_router<M, C>(
        &self,
        key: &ServiceKey<M>,
        strategy: RoutingStrategy,
        codec: C,
    ) -> ClusterGroupRouter<M, C, R, D>
    where
        M: Send + 'static,
        C: RemoteCodec<M> + Clone,
    {
        ClusterGroupRouter::new(key.clone(), strategy, codec, Arc::clone(&self.ctx))
    }

    /// Subscribes a local actor to a cluster-wide [`Topic<E>`].
    pub fn subscribe_cluster_topic<E, C>(
        &self,
        topic: &Topic<E>,
        actor: &ActorRef<E, R::Timer>,
        codec: C,
    ) -> Result<SubscriptionId, PubSubError>
    where
        E: Clone + Send + 'static,
        C: Codec<E> + Send + Sync + 'static,
    {
        self.ctx.topics.subscribe(topic, actor, codec)
    }

    /// Unsubscribes a previously registered cluster-wide topic subscription.
    pub fn unsubscribe_cluster_topic(&self, id: SubscriptionId) -> bool {
        self.ctx.topics.unsubscribe(id)
    }

    /// Publishes `event` to local subscribers and fans out to all connected cluster peers.
    pub fn publish_cluster_topic<E, C>(
        &self,
        topic: &Topic<E>,
        event: E,
        codec: &C,
    ) -> Result<usize, ClusterError>
    where
        E: Clone + Send + 'static,
        C: Codec<E>,
    {
        self.ctx.topics.publish(topic, event, codec, &self.ctx)
    }

    /// Registers or updates a remote peer's address in this node's directory.
    pub fn add_peer(&self, peer: NodeId, addr: SocketAddr) {
        self.ctx.peers.insert(peer, addr);
        for link in self.ctx.peer_links.all_for_peer(peer, &self.ctx) {
            link.notify_addr_changed(addr);
        }
    }

    /// Removes a remote peer from the directory and closes all outbound links to it.
    pub fn remove_peer(&self, peer: NodeId) {
        self.ctx.peers.remove(peer);
        self.ctx.peer_links.remove_peer(peer);
    }

    /// Eagerly establishes and verifies all shard-local outbound links to `peer`.
    pub async fn connect_peer(&self, peer: NodeId) -> Result<(), ClusterError> {
        let links = self.ctx.peer_links.all_for_peer(peer, &self.ctx);
        for link in links {
            link.wait_connected().await?;
        }
        Ok(())
    }

    /// Starts the symmetric Raft topology control plane on Shard 0.
    pub async fn start_raft_topology(
        &self,
        config: RaftClusterConfig,
    ) -> Result<Arc<RaftTopologyProvider<R, D>>, ClusterError> {
        let provider = RaftTopologyProvider::start(config, Arc::clone(&self.ctx)).await?;
        let obs_provider = Arc::clone(&provider);
        *self.ctx.raft_observer.write() = Some(Arc::new(move || obs_provider.observer_snapshot()));
        let topo: Arc<dyn TopologyProvider> = provider.clone();
        *self.ctx.primary_topology.write() = Some(topo);
        Ok(provider)
    }

    async fn join_existing_raft_cluster(
        &self,
        leader_id: NodeId,
        discovered_passively: bool,
        config: &BootstrapConfig,
        deadline: Instant,
    ) -> Result<Arc<RaftTopologyProvider<R, D>>, ClusterError> {
        let mut raft_cfg = RaftClusterConfig::join_existing()
            .with_raft_config(config.raft)
            .with_sbr_policy(config.sbr_policy);
        if let Some(ref storage) = config.storage {
            raft_cfg = raft_cfg.with_storage(Arc::clone(storage));
        }
        #[cfg(feature = "std")]
        if let Some(ref dir) = config.state_dir {
            raft_cfg = raft_cfg.with_state_dir(dir.clone());
        }
        let provider = self.start_raft_topology(raft_cfg).await?;

        if discovered_passively {
            let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
            if !provider.wait_until_synced(remaining).await {
                if self.ctx.shutdown.is_triggered() {
                    return Err(ClusterError::Closed);
                }
                return Err(ClusterError::Io(ClusterIoError::timed_out(
                    "timed out awaiting InstallSnapshot from observed Raft leader",
                )));
            }
            if config.auto_register_on_join
                && !provider
                    .active_nodes()
                    .iter()
                    .any(|&(n, _)| n == self.node_id())
            {
                let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
                let reg_idx = propose_direct_to_leader(
                    &self.ctx,
                    leader_id,
                    TopologyCommand::RegisterNode {
                        node_id: self.node_id(),
                        num_shards: self.num_shards() as u16,
                    },
                    remaining,
                )
                .await?;
                let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
                if !provider.wait_until_applied(reg_idx, remaining).await {
                    if self.ctx.shutdown.is_triggered() {
                        return Err(ClusterError::Closed);
                    }
                    return Err(ClusterError::Io(ClusterIoError::timed_out(
                        "timed out awaiting log catch-up after RegisterNode",
                    )));
                }
            }
            return Ok(provider);
        }

        if config.auto_register_on_join {
            let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
            let reg_idx = propose_direct_to_leader(
                &self.ctx,
                leader_id,
                TopologyCommand::RegisterNode {
                    node_id: self.node_id(),
                    num_shards: self.num_shards() as u16,
                },
                remaining,
            )
            .await?;

            let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
            if !provider.wait_until_applied(reg_idx, remaining).await {
                if self.ctx.shutdown.is_triggered() {
                    return Err(ClusterError::Closed);
                }
                return Err(ClusterError::Io(ClusterIoError::timed_out(
                    "timed out awaiting InstallSnapshot and log catch-up after RegisterNode",
                )));
            }
        }

        Ok(provider)
    }

    fn alive_bootstrap_members(&self) -> Vec<(NodeId, u16)> {
        let mut nodes: BTreeMap<NodeId, u16> = BTreeMap::new();
        nodes.insert(self.node_id(), self.num_shards() as u16);
        for rec in self.members() {
            if rec.status == MemberStatus::Alive && rec.num_shards > 0 {
                nodes.insert(rec.node_id, rec.num_shards);
            }
        }
        nodes.into_iter().collect()
    }

    /// Dynamically bootstraps or joins a symmetric Raft topology cluster using identical
    /// configuration across all nodes.
    pub async fn bootstrap_raft_topology(
        &self,
        config: BootstrapConfig,
    ) -> Result<Arc<RaftTopologyProvider<R, D>>, ClusterError> {
        if config.min_contact_nodes == 0 || config.num_tablets == 0 {
            return Err(ClusterError::InvalidConfig(String::from(
                "BootstrapConfig requires min_contact_nodes >= 1 and num_tablets >= 1",
            )));
        }

        ensure_gossip_driver_started(Arc::clone(&self.ctx));

        if let Some(ref storage) = config.storage
            && check_persisted_raft_snapshot(&self.ctx, Arc::clone(storage)).await?
        {
            #[cfg_attr(not(feature = "std"), allow(unused_mut))]
            let mut raft_cfg = RaftClusterConfig::join_existing()
                .with_raft_config(config.raft)
                .with_storage(Arc::clone(storage))
                .with_sbr_policy(config.sbr_policy);
            #[cfg(feature = "std")]
            if let Some(ref dir) = config.state_dir {
                raft_cfg = raft_cfg.with_state_dir(dir.clone());
            }
            return self.start_raft_topology(raft_cfg).await;
        }

        let deadline = self.ctx.now_instant().saturating_add(config.bootstrap_timeout);
        let probe_interval = config.probe_interval.max(Duration::from_millis(10));

        if config.min_contact_nodes == 1 {
            if let Some(leader) = self.ctx.observed_raft_leader() {
                return self
                    .join_existing_raft_cluster(leader, true, &config, deadline)
                    .await;
            }
            for peer in self.reachable_peers() {
                let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
                if remaining.is_zero() {
                    break;
                }
                if let Some(leader) = probe_peer_for_raft_leader(
                    &self.ctx,
                    peer.node_id,
                    remaining.min(Duration::from_millis(200)),
                )
                .await
                {
                    return self
                        .join_existing_raft_cluster(leader, false, &config, deadline)
                        .await;
                }
            }

            let mut raft_cfg = RaftClusterConfig::new(
                config.num_tablets,
                &[(self.node_id(), self.num_shards() as u16)],
            )
            .with_raft_config(config.raft)
            .with_sbr_policy(config.sbr_policy);
            if let Some(ref storage) = config.storage {
                raft_cfg = raft_cfg.with_storage(Arc::clone(storage));
            }
            #[cfg(feature = "std")]
            if let Some(ref dir) = config.state_dir {
                raft_cfg = raft_cfg.with_state_dir(dir.clone());
            }
            let provider = self.start_raft_topology(raft_cfg).await?;
            let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
            if provider.wait_for_leader(remaining).await.is_none() {
                if self.ctx.shutdown.is_triggered() {
                    return Err(ClusterError::Closed);
                }
                return Err(ClusterError::Io(ClusterIoError::timed_out(
                    "timed out waiting for single-node Raft leader election",
                )));
            }
            let _ = provider.compact_snapshot().await?;
            return Ok(provider);
        }

        let mut last_alive_ids: Vec<NodeId> = Vec::new();
        let mut stable_since = self.ctx.now_instant();

        loop {
            if self.ctx.shutdown.is_triggered() {
                return Err(ClusterError::Closed);
            }
            let remaining = deadline.saturating_duration_since(self.ctx.now_instant());
            if remaining.is_zero() {
                return Err(ClusterError::Io(ClusterIoError::timed_out(
                    "timed out waiting to bootstrap or join Raft cluster",
                )));
            }

            if let Some(leader) = self.ctx.observed_raft_leader() {
                return self
                    .join_existing_raft_cluster(leader, true, &config, deadline)
                    .await;
            }

            let alive = self.alive_bootstrap_members();
            for &(peer_id, _) in &alive {
                if peer_id == self.node_id() {
                    continue;
                }
                let probe_rem = deadline.saturating_duration_since(self.ctx.now_instant());
                if probe_rem.is_zero() {
                    break;
                }
                if let Some(leader) = probe_peer_for_raft_leader(
                    &self.ctx,
                    peer_id,
                    probe_rem.min(Duration::from_millis(200)),
                )
                .await
                {
                    return self
                        .join_existing_raft_cluster(leader, false, &config, deadline)
                        .await;
                }
            }

            if let Some(leader) = self.ctx.observed_raft_leader() {
                return self
                    .join_existing_raft_cluster(leader, true, &config, deadline)
                    .await;
            }

            let alive_ids: Vec<NodeId> = alive.iter().map(|&(n, _)| n).collect();
            if alive_ids != last_alive_ids {
                last_alive_ids = alive_ids;
                stable_since = self.ctx.now_instant();
            }

            if alive.len() >= config.min_contact_nodes
                && self
                    .ctx
                    .now_instant()
                    .saturating_duration_since(stable_since)
                    >= config.stable_margin
            {
                let candidates = &alive[..config.min_contact_nodes];
                let coordinator = candidates[0].0;

                if self.node_id() == coordinator {
                    let initial_table =
                        TabletTable::round_robin(config.num_tablets, candidates, RouteEpoch(1));
                    let raft_cfg = RaftClusterConfig {
                        voters: vec![coordinator],
                        initial_table,
                        initial_nodes: candidates.to_vec(),
                        raft: config.raft,
                        storage: config.storage.clone(),
                        #[cfg(feature = "std")]
                        state_dir: config.state_dir.clone(),
                        sbr_policy: config.sbr_policy,
                        join_existing: false,
                    };
                    let provider = self.start_raft_topology(raft_cfg).await?;

                    let wait_rem = deadline.saturating_duration_since(self.ctx.now_instant());
                    if provider.wait_for_leader(wait_rem).await.is_none() {
                        if self.ctx.shutdown.is_triggered() {
                            return Err(ClusterError::Closed);
                        }
                        return Err(ClusterError::Io(ClusterIoError::timed_out(
                            "bootstrap coordinator timed out electing Term 1 leader",
                        )));
                    }

                    let _ = provider.compact_snapshot().await?;
                    let min_catchup = provider.snapshot_index().max(1);

                    for &(peer_id, _) in &candidates[1..] {
                        let catchup_rem =
                            deadline.saturating_duration_since(self.ctx.now_instant());
                        if !provider
                            .wait_for_peer_catchup(peer_id, min_catchup, catchup_rem)
                            .await
                        {
                            if self.ctx.shutdown.is_triggered() {
                                return Err(ClusterError::Closed);
                            }
                            return Err(ClusterError::Io(ClusterIoError::timed_out(format!(
                                "bootstrap coordinator timed out catching up learner {peer_id}"
                            ))));
                        }
                        provider.add_voter(peer_id).await?;
                    }
                    let _ = provider.compact_snapshot().await;
                    return Ok(provider);
                }

                if candidates.iter().any(|&(n, _)| n == self.node_id()) {
                    #[cfg_attr(not(feature = "std"), allow(unused_mut))]
            let mut raft_cfg = RaftClusterConfig::join_existing()
                        .with_raft_config(config.raft)
                        .with_sbr_policy(config.sbr_policy);
                    if let Some(ref storage) = config.storage {
                        raft_cfg = raft_cfg.with_storage(Arc::clone(storage));
                    }
                    #[cfg(feature = "std")]
                    if let Some(ref dir) = config.state_dir {
                        raft_cfg = raft_cfg.with_state_dir(dir.clone());
                    }
                    let provider = self.start_raft_topology(raft_cfg).await?;
                    let wait_rem = deadline.saturating_duration_since(self.ctx.now_instant());
                    if !provider.wait_until_voter(wait_rem).await {
                        if self.ctx.shutdown.is_triggered() {
                            return Err(ClusterError::Closed);
                        }
                        return Err(ClusterError::Io(ClusterIoError::timed_out(
                            "timed out waiting for bootstrap coordinator snapshot and voter promotion",
                        )));
                    }
                    return Ok(provider);
                }
            }

            let sleep_dur =
                probe_interval.min(deadline.saturating_duration_since(self.ctx.now_instant()));
            if !sleep_dur.is_zero() && !self.ctx.sleep_send(sleep_dur).await {
                return Err(ClusterError::Closed);
            }
        }
    }

    /// Creates an optional AP [`GossipRingTopologyProvider`].
    pub fn start_gossip_ring_topology(
        &self,
        num_tablets: usize,
    ) -> Arc<GossipRingTopologyProvider<R, D>> {
        let provider = GossipRingTopologyProvider::new(num_tablets, Arc::clone(&self.ctx));
        let sub_provider = Arc::clone(&provider);
        let _ = self.ctx.events.subscribe(Arc::new(move |ev| {
            sub_provider.on_cluster_event(&ev);
        }));
        let topo: Arc<dyn TopologyProvider> = provider.clone();
        *self.ctx.primary_topology.write() = Some(topo);
        provider
    }

    /// Attaches a live [`ControlPlaneTopologyProvider`] backed by a
    /// [`cluster_core::SharedTopologyHandle`] (from [`cluster_core::ControlPlaneDriver`])
    /// and drives automatic local tablet drain/activation across all clustered regions
    /// whenever the control-plane topology generation advances.
    pub fn start_control_plane_topology(
        &self,
        handle: cluster_core::SharedTopologyHandle,
        sync_interval: Duration,
    ) -> Arc<ControlPlaneTopologyProvider> {
        let provider = Arc::new(ControlPlaneTopologyProvider::new(handle));
        let topo: Arc<dyn TopologyProvider> = provider.clone();
        *self.ctx.primary_topology.write() = Some(topo);

        let local_node = self.node_id();
        let interval = sync_interval.max(Duration::from_millis(5));
        let watch_provider = Arc::clone(&provider);
        let ctx = Arc::clone(&self.ctx);
        let invoker = self.ctx.invoker.clone();

        let _ = invoker.try_exec_on_shard(ShardId::LOCAL, move |sys| {
            let rt = sys.runtime().clone();
            let sleep_rt = rt.clone();
            rt.spawn_local(async move {
                let mut last_gen = watch_provider.sync_now();
                let mut prev_local: BTreeMap<TabletId, ShardId> = watch_provider
                    .current_table()
                    .local_tablets(local_node)
                    .into_iter()
                    .collect();

                while !ctx.shutdown.is_triggered() {
                    if crate::cluster::framing::race_shutdown(
                        sleep_rt.sleep(interval),
                        &ctx.shutdown,
                        None,
                    )
                    .await
                    .is_none()
                    {
                        break;
                    }
                    if ctx.shutdown.is_triggered() {
                        break;
                    }
                    if let Some((next_gen, next_local)) =
                        watch_provider.poll_local_tablets_if_changed(local_node, last_gen)
                    {
                        // Drain tablets we lost OR tablets that moved to a different local shard.
                        let mut to_drain = Vec::new();
                        for (&tablet, &old_shard) in &prev_local {
                            if next_local.get(&tablet) != Some(&old_shard) {
                                to_drain.push(tablet);
                            }
                        }
                        let mut to_activate = Vec::new();
                        for (&tablet, &new_shard) in &next_local {
                            if prev_local.get(&tablet) != Some(&new_shard) {
                                to_activate.push((tablet, new_shard));
                            }
                        }

                        for tablet in to_drain {
                            ctx.regions.drain_tablet_all_regions(tablet).await;
                        }
                        for (tablet, shard) in to_activate {
                            ctx.regions.activate_tablet_all_regions(tablet, shard).await;
                        }

                        last_gen = next_gen;
                        prev_local = next_local;
                    }
                }
            });
        });

        provider
    }

    /// Starts a masterless clustered event-sourced [`PersistentActor`] region backed
    /// transparently by per-shard [`crate::local_wal::LocalWalBundle<B>`] and
    /// [`LocalWalTabletTransfer`].
    #[cfg(feature = "std")]
    #[allow(clippy::too_many_arguments)]
    pub async fn start_persistent_region<B, Id, Tell, Req, Resp, P, C, InitErr, BF, BFut, F>(
        &self,
        region_name: &str,
        topology: Arc<dyn TopologyProvider>,
        entity_config: EntityConfig,
        persistence_config: PersistenceConfig,
        codec: C,
        bundle_init: BF,
        factory: F,
    ) -> Result<
        ClusteredShardRegion<Id, RemoteMessage<Tell, Req, Resp>, C, EnvelopeRemoteCodec<C>, R, D>,
        ClusterError,
    >
    where
        B: crate::local_wal::LocalWalBackend,
        Id: Ord + Hash + fmt::Display + core::str::FromStr + Clone + Send + Sync + 'static,
        Tell: Send + 'static,
        Req: Send + 'static,
        Resp: Send + 'static,
        P: PersistentActor<Command = RemoteMessage<Tell, Req, Resp>>,
        C: Codec<Id>
            + Codec<Tell>
            + Codec<Req>
            + Codec<Resp>
            + Codec<P::Event>
            + Codec<P::State>
            + Clone
            + Send
            + Sync
            + 'static,
        InitErr: fmt::Display + Send + 'static,
        BFut: Future<Output = Result<crate::local_wal::LocalWalBundle<B>, InitErr>> + 'static,
        BF: Fn(ActorSystem<R>) -> BFut + Send + Sync + 'static,
        F: Fn(&Id) -> P + Send + Sync + 'static,
    {
        let prefix = format!("{region_name}:");
        let transfer = LocalWalTabletTransfer::new(
            |bundle: &crate::local_wal::LocalWalBundle<B>| (bundle.wal(), bundle.snapshots()),
            move |pid: &PersistenceId, tablet: TabletId, num_tablets: usize| {
                pid.as_str()
                    .strip_prefix(&prefix)
                    .and_then(|raw| raw.parse::<Id>().ok())
                    .is_some_and(|id| {
                        HashPartitioner.shard_for(&id, num_tablets).as_usize()
                            == tablet.as_usize()
                    })
            },
        );
        let codec_for_factory = codec.clone();
        self.start_clustered_region_with_state_transfer(
            RegionId::from_name(region_name),
            topology,
            entity_config,
            HashPartitioner,
            codec.clone(),
            EnvelopeRemoteCodec::new(codec),
            bundle_init,
            move |id: &Id, bundle: &crate::local_wal::LocalWalBundle<B>| {
                let journal = bundle.typed_journal::<P::Event, C>(codec_for_factory.clone());
                let snaps = bundle.typed_snapshots::<P::State, C>(codec_for_factory.clone());
                PersistentActorAdapter::new(factory(id), journal, snaps, persistence_config)
            },
            transfer,
        )
        .await
    }

    /// Starts a masterless clustered [`ShardRegion`] using [`HashPartitioner`].
    pub async fn start_clustered_region<Id, A, IdC, MsgC, F>(
        &self,
        region_id: RegionId,
        table: TabletTable,
        config: EntityConfig,
        id_codec: IdC,
        msg_codec: MsgC,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, HashPartitioner>, ClusterError>
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id) -> A + Send + Sync + 'static,
    {
        self.start_clustered_region_with_partitioner(
            region_id,
            table,
            config,
            HashPartitioner,
            id_codec,
            msg_codec,
            factory,
        )
        .await
    }

    /// Starts a masterless clustered [`ShardRegion`] with a custom [`Partitioner`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_partitioner<Id, A, IdC, MsgC, F, P>(
        &self,
        region_id: RegionId,
        table: TabletTable,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
    {
        let factory = Arc::new(factory);
        self.start_clustered_region_with_shard_state_and_partitioner(
            region_id,
            table,
            config,
            partitioner,
            id_codec,
            msg_codec,
            |_sys| async { Ok::<(), ClusterError>(()) },
            move |id, _state| factory(id),
        )
        .await
    }

    /// Starts a masterless clustered [`ShardRegion`] with async per-shard `!Send` state init.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_shard_state<Id, A, S, Init, InitFut, IdC, MsgC, F, E>(
        &self,
        region_id: RegionId,
        table: TabletTable,
        config: EntityConfig,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, HashPartitioner>, ClusterError>
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
    {
        self.start_clustered_region_with_shard_state_and_partitioner(
            region_id,
            table,
            config,
            HashPartitioner,
            id_codec,
            msg_codec,
            init_shard,
            factory,
        )
        .await
    }

    /// Starts a masterless clustered [`ShardRegion`] with custom [`Partitioner`] and shard state.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_shard_state_and_partitioner<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        P,
        E,
    >(
        &self,
        region_id: RegionId,
        table: TabletTable,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
    {
        let topology: Arc<dyn TopologyProvider> = Arc::new(StaticTopologyProvider::new(table));
        self.start_clustered_region_with_topology(
            region_id,
            topology,
            config,
            partitioner,
            id_codec,
            msg_codec,
            init_shard,
            factory,
        )
        .await
    }

    /// Starts a masterless clustered [`ShardRegion`] backed by a pluggable [`TopologyProvider`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_topology<Id, A, S, Init, InitFut, IdC, MsgC, F, P, E>(
        &self,
        region_id: RegionId,
        topology: Arc<dyn TopologyProvider>,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
    {
        self.start_clustered_region_with_state_transfer(
            region_id,
            topology,
            config,
            partitioner,
            id_codec,
            msg_codec,
            init_shard,
            factory,
            NoopTabletStateTransfer,
        )
        .await
    }

    /// Starts a masterless clustered [`ShardRegion`] backed by a pluggable [`TopologyProvider`]
    /// and a per-shard [`TabletStateTransfer`] hook.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_clustered_region_with_state_transfer<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        P,
        T,
        E,
    >(
        &self,
        region_id: RegionId,
        topology: Arc<dyn TopologyProvider>,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
        state_transfer: T,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
        T: TabletStateTransfer<S>,
    {
        self.start_clustered_region_internal(
            region_id,
            topology,
            config,
            partitioner,
            id_codec,
            msg_codec,
            init_shard,
            factory,
            state_transfer,
            None,
        )
        .await
    }

    /// Starts a masterless clustered [`DurableStateActor`] region backed by any shared
    /// [`StateStore<Id, Act::State>`].
    #[allow(clippy::too_many_arguments)]
    pub async fn start_state_region<Id, Tell, Req, Resp, Act, S, C, InitErr, SF, SFut, F>(
        &self,
        region_name: &str,
        topology: Arc<dyn TopologyProvider>,
        entity_config: EntityConfig,
        state_config: DurableStateConfig,
        codec: C,
        store_init: SF,
        factory: F,
    ) -> Result<
        ClusteredShardRegion<Id, RemoteMessage<Tell, Req, Resp>, C, EnvelopeRemoteCodec<C>, R, D>,
        ClusterError,
    >
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        Tell: Send + 'static,
        Req: Send + 'static,
        Resp: Send + 'static,
        Act: DurableStateActor<Id = Id, Msg = RemoteMessage<Tell, Req, Resp>>,
        S: StateStore<Id, Act::State> + Clone + 'static,
        C: Codec<Id> + Codec<Tell> + Codec<Req> + Codec<Resp> + Clone + Send + Sync + 'static,
        InitErr: fmt::Display + Send + 'static,
        SFut: Future<Output = Result<S, InitErr>> + 'static,
        SF: Fn(ActorSystem<R>) -> SFut + Send + Sync + 'static,
        F: Fn(&Id) -> Act + Send + Sync + 'static,
    {
        self.start_clustered_region_with_state_transfer(
            RegionId::from_name(region_name),
            topology,
            entity_config,
            HashPartitioner,
            codec.clone(),
            EnvelopeRemoteCodec::new(codec),
            store_init,
            move |id: &Id, store: &S| {
                DurableStateAdapter::new(factory(id), store.clone(), state_config)
            },
            NoopTabletStateTransfer,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_clustered_region_internal<
        Id,
        A,
        S,
        Init,
        InitFut,
        IdC,
        MsgC,
        F,
        P,
        T,
        E,
    >(
        &self,
        region_id: RegionId,
        topology: Arc<dyn TopologyProvider>,
        config: EntityConfig,
        partitioner: P,
        id_codec: IdC,
        msg_codec: MsgC,
        init_shard: Init,
        factory: F,
        state_transfer: T,
        eager_entity: Option<(TabletId, Id)>,
    ) -> Result<ClusteredShardRegion<Id, A::Msg, IdC, MsgC, R, D, P>, ClusterError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send,
        S: 'static,
        E: fmt::Display + Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<S, E>> + 'static,
        IdC: Codec<Id> + Send + Sync + 'static,
        MsgC: RemoteCodec<A::Msg>,
        F: Fn(&Id, &S) -> A + Send + Sync + 'static,
        P: Partitioner<Id> + Send + Sync,
        T: TabletStateTransfer<S>,
    {
        let table = topology.current_table();
        if table.num_tablets() > u16::MAX as usize {
            return Err(ClusterError::InvalidConfig(format!(
                "num_tablets {} exceeds u16::MAX",
                table.num_tablets()
            )));
        }
        let local_node = self.node_id();
        let mut by_shard: BTreeMap<ShardId, Vec<TabletId>> = BTreeMap::new();
        for (tablet, shard) in table.local_tablets(local_node) {
            if shard.as_usize() >= self.ctx.num_shards {
                return Err(ClusterError::InvalidConfig(format!(
                    "tablet {tablet} assigned to {shard}, but node only has {} shard(s)",
                    self.ctx.num_shards
                )));
            }
            by_shard.entry(shard).or_default().push(tablet);
        }

        let init_shard = Arc::new(init_shard);
        let factory = Arc::new(factory);
        let state_transfer = Arc::new(state_transfer);
        let panic_policy = self.sharded.panic_policy();
        let mut local_tablets = BTreeMap::new();
        let mut shard_factories = Vec::with_capacity(self.ctx.num_shards);

        for shard_idx in 0..self.ctx.num_shards {
            let shard = ShardId(shard_idx as u16);
            let tablets = by_shard.remove(&shard).unwrap_or_default();
            type ShardInitResp<Id, M, Tm> = Result<
                (
                    ActorRef<TabletFactoryCmd<Id, M, Tm>, Tm>,
                    Vec<(TabletId, ShardEndpoint<Id, M, Tm>)>,
                ),
                String,
            >;
            let (reply, rx) = ReplyTo::<ShardInitResp<Id, A::Msg, R::Timer>>::channel();
            let init_f = Arc::clone(&init_shard);
            let fact_f = Arc::clone(&factory);
            let xfer_f = Arc::clone(&state_transfer);
            self.sharded
                .exec_on_shard(shard, move |system| {
                    let sys = system.clone();
                    let rt = system.runtime().clone();
                    rt.spawn_local(async move {
                        match init_f(sys.clone()).await {
                            Ok(shard_state) => {
                                let state_rc = Rc::new(shard_state);
                                let mut spawned = Vec::with_capacity(tablets.len());
                                for tablet in tablets {
                                    let f_tab = Arc::clone(&fact_f);
                                    let st_tab = Rc::clone(&state_rc);
                                    let ep = spawn_shard_endpoint(
                                        &sys,
                                        config,
                                        panic_policy,
                                        move |id| f_tab(id, &st_tab),
                                    );
                                    spawned.push((tablet, ep));
                                }
                                let sys_fac = sys.clone();
                                let fac_cfg = ActorConfig::default()
                                    .with_mailbox(MailboxConfig::bounded(64))
                                    .with_panic_policy(panic_policy);
                                let fac_ref =
                                    sys.spawn_with(fac_cfg, move || TabletFactoryActor {
                                        system: sys_fac.clone(),
                                        config,
                                        panic_policy,
                                        shard_state: Rc::clone(&state_rc),
                                        factory: Arc::clone(&fact_f),
                                        transfer: Arc::clone(&xfer_f),
                                        _marker: PhantomData,
                                    });
                                let _ = reply.send(Ok((fac_ref, spawned)));
                            }
                            Err(err) => {
                                let _ = reply.send(Err(format!("{err}")));
                            }
                        }
                    });
                })
                .await
                .map_err(|_| ClusterError::Closed)?;

            match rx.await {
                Ok(Ok((fac_ref, spawned))) => {
                    shard_factories.push(fac_ref);
                    for (tablet, ep) in spawned {
                        local_tablets.insert(tablet, DirectShardTransport::single_endpoint(ep));
                    }
                }
                Ok(Err(msg)) => {
                    for (_, ep) in local_tablets {
                        ep.shutdown_shard(ShardId::LOCAL).await;
                    }
                    return Err(ClusterError::InvalidConfig(msg));
                }
                Err(_) => {
                    for (_, ep) in local_tablets {
                        ep.shutdown_shard(ShardId::LOCAL).await;
                    }
                    return Err(ClusterError::Closed);
                }
            }
        }

        {
            let mut primary = self.ctx.primary_topology.write();
            if primary.is_none() {
                *primary = Some(Arc::clone(&topology));
            }
        }

        let topo_events = Arc::clone(&topology);
        let _ = self.ctx.events.subscribe(Arc::new(move |ev| {
            topo_events.on_cluster_event(&ev);
        }));

        let eager_on_start = eager_entity.clone();
        let state = Arc::new(LocalRegionState {
            region_id,
            local_node,
            topology,
            local_tablets: Arc::new(RwLock::new(local_tablets)),
            shard_factories: Arc::from(shard_factories),
            eager_entity,
            id_codec,
            msg_codec,
            ctx: Arc::clone(&self.ctx),
        });
        let dispatcher: Arc<dyn RegionDispatcher> = state.clone();
        self.ctx.regions.insert(region_id, dispatcher);

        if let Some((tablet_id, entity_id)) = eager_on_start
            && let Some(local) = state.local_tablet(tablet_id)
        {
            let _ = local.resolve_entity(ShardId::LOCAL, entity_id).await;
        }

        let transport = RemoteShardTransport { state };
        Ok(ShardRegion::new(transport, partitioner))
    }

    /// Immediately stops all cluster transport loops, peer links, Raft drivers,
    /// watches, and pending correlations (safe to call before shutting down shard threads).
    pub fn shutdown_transport(&self) {
        self.ctx.shutdown.trigger();
        *self.ctx.raft_driver.write() = None;
        *self.ctx.raft_observer.write() = None;
        *self.ctx.primary_topology.write() = None;
        self.ctx.raft_proposals.fail_all();
        self.ctx.tablet_transfer_acks.fail_all();
        self.ctx.services.clear();
        self.ctx.topics.clear();
        self.ctx.crdts.clear();
        self.ctx.remote_links.clear();
        self.ctx.direct_actors.clear();
        self.ctx.peer_links.close_all();
        self.ctx.inbound_sessions.close_all();
        self.ctx.correlations.fail_all();
        self.ctx.watches.clear();
        self.ctx.events.clear();
    }

    /// Gracefully shuts down the cluster transport and all underlying shard systems.
    pub async fn shutdown(self) {
        self.shutdown_timeout(Duration::from_secs(5)).await;
    }

    /// Gracefully shuts down the cluster transport and shard systems with `grace_period`.
    pub async fn shutdown_timeout(self, grace_period: Duration) {
        self.shutdown_transport();
        let _ = self.sharded.shutdown_shards(Some(grace_period)).await;
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> Drop for ClusterNodeCore<R, D> {
    fn drop(&mut self) {
        self.shutdown_transport();
    }
}
