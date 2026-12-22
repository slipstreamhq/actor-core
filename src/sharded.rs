//! Runtime-agnostic `#![no_std]` multi-shard control plane ([`ShardedCore<R>`],
//! [`ShardInvoker<R>`], [`ShardedObserverHandle<R>`], and [`run_shard_control_loop`]).
//!
//! Unifies cross-shard spawning, entity region orchestration, shard services,
//! mirrored [`PersistentTerm`]s, and `:observer` snapshots across Linux `io_uring`
//! Glommio (`LocalExecutorPoolBuilder`), Tokio (`LocalSet` thread pool), and
//! bare-metal UEFI SMP cores.

use alloc::{boxed::Box, rc::Rc, vec::Vec};
use core::{fmt, future::Future, hash::Hash, pin::Pin, time::Duration};

use crate::{
    actor::Actor,
    actor_ref::ActorRef,
    error::{AskError, PanicPolicy, TrySendError},
    id::{ActorId, NodeId, ShardId},
    lambda::{AsyncFnActor, FnActor, FnContext},
    mailbox::{MailboxItem, MailboxReceiver, SharedMailboxRx, SharedMailboxTx},
    observer::{
        ActorSysStatus, MAX_OBSERVER_TOP_ENTRIES, ShardObserverSnapshot, SystemObserverSnapshot,
    },
    persistent_term::PersistentTerm,
    reply::ReplyTo,
    runtime::GatedActorRuntime,
    shared_pubsub::EventBus,
    shared_receptionist::Receptionist,
    shared_sharding::{DirectShardTransport, ShardEndpoint, ShardRegion, spawn_shard_endpoint},
    sharding::{EntityConfig, HashPartitioner, Partitioner},
    state_store::{DurableStateActor, DurableStateAdapter, DurableStateConfig, StateStore},
    supervision::ActorConfig,
    sync_loom::Arc,
    system::ActorSystem,
};

type ShardExecFn<R> = Box<dyn FnOnce(&ActorSystem<R>) + Send>;
type ShardAsyncFn<R> = Box<dyn FnOnce(ActorSystem<R>) -> Pin<Box<dyn Future<Output = ()>>> + Send>;

/// Control command sent over a shard's control [`SharedMailboxTx`] to execute work
/// or coordinate shutdown on that shard's [`ActorSystem<R>`].
pub enum ShardControlCmd<R: GatedActorRuntime> {
    /// Executes a synchronous closure against the shard's [`ActorSystem<R>`].
    Exec(ShardExecFn<R>),
    /// Executes an async closure on the shard's executor.
    ExecAsync(ShardAsyncFn<R>),
    /// Gracefully shuts down the shard (optionally escalating after `grace`) and
    /// replies asynchronously when complete.
    Shutdown {
        /// Optional graceful drain timeout before escalating to `Kill`.
        grace: Option<Duration>,
        /// Reply channel signaled once the shard's actors and cleanups have exited.
        reply: ReplyTo<()>,
    },
    /// Synchronously shuts down the shard and signals a blocking `mpsc::Sender`.
    #[cfg(feature = "std")]
    ShutdownSync {
        /// Optional graceful drain timeout before escalating to `Kill`.
        grace: Option<Duration>,
        /// Blocking completion channel signaled once the shard exits.
        done: std::sync::mpsc::Sender<()>,
    },
}

impl<R: GatedActorRuntime> fmt::Debug for ShardControlCmd<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exec(_) => f.write_str("ShardControlCmd::Exec(..)"),
            Self::ExecAsync(_) => f.write_str("ShardControlCmd::ExecAsync(..)"),
            Self::Shutdown { grace, .. } => f
                .debug_struct("ShardControlCmd::Shutdown")
                .field("grace", grace)
                .finish(),
            #[cfg(feature = "std")]
            Self::ShutdownSync { grace, .. } => f
                .debug_struct("ShardControlCmd::ShutdownSync")
                .field("grace", grace)
                .finish(),
        }
    }
}

/// Runs the per-shard control loop for `system` until a shutdown command arrives or
/// `ctrl_rx` closes, then drains and shuts down `system` before acknowledging.
pub async fn run_shard_control_loop<R: GatedActorRuntime>(
    system: ActorSystem<R>,
    ctrl_rx: SharedMailboxRx<ShardControlCmd<R>>,
) {
    let mut shutdown_grace: Option<Duration> = None;
    let mut async_ack: Option<ReplyTo<()>> = None;
    #[cfg(feature = "std")]
    let mut sync_ack: Option<std::sync::mpsc::Sender<()>> = None;

    while let Some(item) = ctrl_rx.recv().await {
        if let MailboxItem::User(cmd) = item {
            match cmd {
                ShardControlCmd::Exec(f) => f(&system),
                ShardControlCmd::ExecAsync(f) => f(system.clone()).await,
                ShardControlCmd::Shutdown { grace, reply } => {
                    shutdown_grace = grace;
                    async_ack = Some(reply);
                    break;
                }
                #[cfg(feature = "std")]
                ShardControlCmd::ShutdownSync { grace, done } => {
                    shutdown_grace = grace;
                    sync_ack = Some(done);
                    break;
                }
            }
        }
    }

    match shutdown_grace {
        Some(dur) => system.shutdown_timeout(dur).await,
        None => system.shutdown().await,
    }

    if let Some(reply) = async_ack {
        let _ = reply.send(());
    }
    #[cfg(feature = "std")]
    if let Some(done) = sync_ack {
        let _ = done.send(());
    }
}

/// Handle allowing subsystems (such as [`PersistentTerm`]) to dispatch synchronous
/// work onto any shard in a [`ShardedCore<R>`].
pub struct ShardInvoker<R: GatedActorRuntime> {
    shards: Arc<[SharedMailboxTx<ShardControlCmd<R>>]>,
}

impl<R: GatedActorRuntime> Clone for ShardInvoker<R> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            shards: Arc::clone(&self.shards),
        }
    }
}

impl<R: GatedActorRuntime> fmt::Debug for ShardInvoker<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardInvoker")
            .field("num_shards", &self.shards.len())
            .finish()
    }
}

impl<R: GatedActorRuntime> ShardInvoker<R> {
    /// Asynchronously enqueues `f` onto `shard`'s control loop.
    pub async fn exec_on_shard(
        &self,
        shard: ShardId,
        f: impl FnOnce(&ActorSystem<R>) + Send + 'static,
    ) -> Result<(), AskError> {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        ctrl.send(ShardControlCmd::Exec(Box::new(f)))
            .await
            .map_err(|_| AskError::Closed)
    }

    /// Non-blockingly attempts to enqueue `f` onto `shard`'s control loop.
    pub fn try_exec_on_shard(
        &self,
        shard: ShardId,
        f: impl FnOnce(&ActorSystem<R>) + Send + 'static,
    ) -> Result<(), AskError> {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        ctrl.try_send(ShardControlCmd::Exec(Box::new(f)))
            .map_err(|err| match err {
                TrySendError::Full(_) => AskError::Full,
                TrySendError::Closed(_) | TrySendError::Unavailable => AskError::Closed,
            })
    }
}

/// Cheap, cloneable (`Send + Sync`) observability handle for a [`ShardedCore<R>`].
pub struct ShardedObserverHandle<R: GatedActorRuntime> {
    node: NodeId,
    shards: Vec<SharedMailboxTx<ShardControlCmd<R>>>,
}

impl<R: GatedActorRuntime> Clone for ShardedObserverHandle<R> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            node: self.node,
            shards: self.shards.clone(),
        }
    }
}

impl<R: GatedActorRuntime> fmt::Debug for ShardedObserverHandle<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedObserverHandle")
            .field("node", &self.node)
            .field("num_shards", &self.shards.len())
            .finish()
    }
}

impl<R: GatedActorRuntime> ShardedObserverHandle<R> {
    /// Returns the number of shards tracked by this observer handle.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    /// Sends an out-of-band Erlang `sys:get_status` probe to `actor_id`.
    pub async fn inspect_actor(&self, actor_id: ActorId) -> Result<ActorSysStatus, AskError> {
        if actor_id.node() != self.node {
            return Err(AskError::Closed);
        }
        let idx = actor_id.shard().as_usize();
        let Some(ctrl) = self.shards.get(idx) else {
            return Err(AskError::Closed);
        };
        let (reply, rx) = ReplyTo::channel();
        ctrl.send(ShardControlCmd::Exec(Box::new(move |sys| {
            let _ = sys.request_inspect_actor(actor_id, reply);
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Captures a non-blocking Erlang `:observer` snapshot across all shards.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<SystemObserverSnapshot, AskError> {
        collect_system_observer_snapshot(self.node, &self.shards, top_entries).await
    }
}

async fn collect_system_observer_snapshot<R: GatedActorRuntime>(
    node: NodeId,
    shard_ctrls: &[SharedMailboxTx<ShardControlCmd<R>>],
    top_entries: usize,
) -> Result<SystemObserverSnapshot, AskError> {
    let limit = top_entries.min(MAX_OBSERVER_TOP_ENTRIES);
    let mut rxs = Vec::with_capacity(shard_ctrls.len());
    for ctrl in shard_ctrls {
        let (reply, rx) = ReplyTo::<ShardObserverSnapshot>::channel();
        ctrl.send(ShardControlCmd::Exec(Box::new(move |system| {
            let _ = reply.send(system.observer_snapshot(limit));
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rxs.push(rx);
    }

    let mut shards = Vec::with_capacity(rxs.len());
    for rx in rxs {
        shards.push(rx.await?);
    }
    shards.sort_by_key(|s| s.shard);

    let mut total_active_actors = 0usize;
    let mut total_active_entities = 0usize;
    let mut total_passivating_entities = 0usize;
    let mut total_queued_messages = 0usize;
    let mut total_dead_letters = 0u64;
    let mut top_mailboxes = Vec::new();
    let mut top_entities = Vec::new();

    for s in &shards {
        total_active_actors = total_active_actors.saturating_add(s.active_actors);
        total_queued_messages = total_queued_messages.saturating_add(s.total_queued_messages);
        total_dead_letters = total_dead_letters.saturating_add(s.dead_letters);
        top_mailboxes.extend(s.top_mailboxes.iter().cloned());
        for r in &s.regions {
            total_active_entities = total_active_entities.saturating_add(r.active_entities);
            total_passivating_entities =
                total_passivating_entities.saturating_add(r.passivating_entities);
            top_entities.extend(r.top_entities.iter().cloned());
        }
    }

    top_mailboxes.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
    top_mailboxes.truncate(limit);
    top_entities.sort_by_key(|a| core::cmp::Reverse(a.hotness_key()));
    top_entities.truncate(limit);

    Ok(SystemObserverSnapshot {
        node,
        shards,
        total_active_actors,
        total_active_entities,
        total_passivating_entities,
        total_queued_messages,
        total_dead_letters,
        top_mailboxes,
        top_entities,
    })
}

/// Runtime-agnostic multi-shard orchestrator backing `glommio-actors::ShardedSystem`,
/// `actors-tokio::ShardedSystem`, and bare-metal SMP shard pools.
pub struct ShardedCore<R: GatedActorRuntime> {
    node: NodeId,
    panic_policy: PanicPolicy,
    shards: Vec<SharedMailboxTx<ShardControlCmd<R>>>,
    receptionist: Receptionist<R::Timer>,
    event_bus: EventBus<R::Timer>,
}

impl<R: GatedActorRuntime> Clone for ShardedCore<R> {
    fn clone(&self) -> Self {
        Self {
            node: self.node,
            panic_policy: self.panic_policy,
            shards: self.shards.clone(),
            receptionist: self.receptionist.clone(),
            event_bus: self.event_bus.clone(),
        }
    }
}

impl<R: GatedActorRuntime> fmt::Debug for ShardedCore<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedCore")
            .field("node", &self.node)
            .field("num_shards", &self.shards.len())
            .finish()
    }
}

impl<R: GatedActorRuntime> ShardedCore<R> {
    /// Assembles a [`ShardedCore<R>`] from sorted per-shard control mailbox senders
    /// (`0..N`) started via [`run_shard_control_loop`].
    pub fn from_shards(
        node: NodeId,
        panic_policy: PanicPolicy,
        shards: Vec<SharedMailboxTx<ShardControlCmd<R>>>,
    ) -> Self {
        assert!(!shards.is_empty(), "ShardedCore requires at least 1 shard");
        Self {
            node,
            panic_policy,
            shards,
            receptionist: Receptionist::new(),
            event_bus: EventBus::new(),
        }
    }

    /// Returns the default [`PanicPolicy`] configured for entity regions on this pool.
    #[inline]
    pub const fn panic_policy(&self) -> PanicPolicy {
        self.panic_policy
    }

    /// Returns the number of shards in this system.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }

    /// Returns the logical [`NodeId`] of this system.
    #[inline]
    pub const fn node(&self) -> NodeId {
        self.node
    }

    /// Returns the raw slice of per-shard control mailbox senders (`0..num_shards`).
    #[inline]
    pub fn shard_controls(&self) -> &[SharedMailboxTx<ShardControlCmd<R>>] {
        &self.shards
    }

    /// Returns the cross-shard [`Receptionist`] shared across all shards in this system.
    #[inline]
    pub fn receptionist(&self) -> &Receptionist<R::Timer> {
        &self.receptionist
    }

    /// Returns the cross-shard [`EventBus`] shared across all shards in this system.
    #[inline]
    pub fn event_bus(&self) -> &EventBus<R::Timer> {
        &self.event_bus
    }

    /// Returns a cloneable [`ShardedObserverHandle<R>`] for out-of-band inspection.
    #[inline]
    pub fn observer_handle(&self) -> ShardedObserverHandle<R> {
        ShardedObserverHandle {
            node: self.node,
            shards: self.shards.clone(),
        }
    }

    /// Returns a cloneable [`ShardInvoker<R>`] for dispatching shard work.
    pub fn invoker(&self) -> ShardInvoker<R> {
        ShardInvoker {
            shards: Arc::from(self.shards.clone()),
        }
    }

    /// Enqueues a fire-and-forget closure onto `shard`'s [`ActorSystem<R>`].
    pub async fn exec_on_shard_fire_and_forget(
        &self,
        shard: ShardId,
        f: impl FnOnce(&ActorSystem<R>) + Send + 'static,
    ) -> Result<(), AskError> {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        ctrl.send(ShardControlCmd::Exec(Box::new(f)))
            .await
            .map_err(|_| AskError::Closed)
    }

    /// Runs `f` synchronously on `shard`'s [`ActorSystem<R>`] and returns its result.
    pub async fn exec_on_shard<Out, F>(&self, shard: ShardId, f: F) -> Result<Out, AskError>
    where
        Out: Send + 'static,
        F: FnOnce(&ActorSystem<R>) -> Out + Send + 'static,
    {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        let (reply, rx) = ReplyTo::channel();
        ctrl.send(ShardControlCmd::Exec(Box::new(move |sys| {
            let _ = reply.send(f(sys));
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Runs an async closure on `shard`'s [`ActorSystem<R>`] and returns its result.
    pub async fn exec_async_on_shard<Out, F, Fut>(
        &self,
        shard: ShardId,
        f: F,
    ) -> Result<Out, AskError>
    where
        Out: Send + 'static,
        Fut: Future<Output = Out> + 'static,
        F: FnOnce(ActorSystem<R>) -> Fut + Send + 'static,
    {
        let Some(ctrl) = self.shards.get(shard.as_usize()) else {
            return Err(AskError::Closed);
        };
        let (reply, rx) = ReplyTo::channel();
        ctrl.send(ShardControlCmd::ExecAsync(Box::new(move |sys| {
            Box::pin(async move {
                let _ = reply.send(f(sys).await);
            })
        })))
        .await
        .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Runs `init` once on every shard and registers the returned `!Send` service `T`
    /// in each shard's [`crate::ShardServices`] registry (`ctx.service::<T>()`).
    pub async fn provide_shard_service<T, F>(&self, init: F) -> Result<(), AskError>
    where
        T: 'static,
        F: Fn(ShardId) -> T + Send + Sync + 'static,
    {
        let init = Arc::new(init);
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init);
            self.exec_on_shard(shard_id, move |sys| {
                let svc = init(shard_id);
                sys.provide_service(svc);
            })
            .await?;
        }
        Ok(())
    }

    /// Runs async `init` once on every shard and registers the returned `!Send` service `T`.
    pub async fn provide_shard_service_async<T, F, Fut>(&self, init: F) -> Result<(), AskError>
    where
        T: 'static,
        Fut: Future<Output = T> + 'static,
        F: Fn(ShardId) -> Fut + Send + Sync + 'static,
    {
        let init = Arc::new(init);
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init);
            self.exec_async_on_shard(shard_id, move |sys| async move {
                let svc = init(shard_id).await;
                sys.provide_service(svc);
            })
            .await?;
        }
        Ok(())
    }

    /// Runs fallible async `init` once on every shard with a handle to that shard's
    /// [`ActorSystem<R>`] and registers the returned `!Send` service `T`.
    pub async fn provide_shard_service_fallible<T, Init, InitFut, E>(
        &self,
        init: Init,
    ) -> Result<(), Result<E, AskError>>
    where
        T: 'static,
        E: Send + 'static,
        Init: Fn(ActorSystem<R>) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = Result<T, E>> + 'static,
    {
        let init = Arc::new(init);
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init);
            match self
                .exec_async_on_shard(shard_id, move |sys| async move {
                    let svc = init(sys.clone()).await?;
                    sys.provide_service(svc);
                    Ok(())
                })
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(Ok(err)),
                Err(ask_err) => return Err(Err(ask_err)),
            }
        }
        Ok(())
    }

    /// Spawns a cross-shard actor onto `shard` using default [`ActorConfig`].
    pub async fn spawn_on_shard<A, F>(
        &self,
        shard: ShardId,
        factory: F,
    ) -> Result<ActorRef<A::Msg, R::Timer>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + Send + 'static,
    {
        self.spawn_on_shard_with(shard, ActorConfig::default(), factory)
            .await
    }

    /// Spawns a cross-shard actor onto `shard` with explicit [`ActorConfig`].
    pub async fn spawn_on_shard_with<A, F>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        factory: F,
    ) -> Result<ActorRef<A::Msg, R::Timer>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + Send + 'static,
    {
        self.exec_on_shard(shard, move |sys| sys.spawn_with(config, factory))
            .await
    }

    /// Spawns a cross-shard actor onto `shard` whose factory receives that shard's [`ActorSystem<R>`].
    pub async fn spawn_on_shard_with_system<A, F, Fact>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        make_factory: F,
    ) -> Result<ActorRef<A::Msg, R::Timer>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        Fact: FnMut() -> A + 'static,
        F: FnOnce(&ActorSystem<R>) -> Fact + Send + 'static,
    {
        self.exec_on_shard(shard, move |sys| {
            let factory = make_factory(sys);
            sys.spawn_with(config, factory)
        })
        .await
    }

    /// Spawns one actor per shard (`0..num_shards`) returning their [`ActorRef`]s in shard order.
    pub async fn spawn_on_all_shards<A, F>(
        &self,
        config: ActorConfig,
        factory: F,
    ) -> Result<Vec<ActorRef<A::Msg, R::Timer>>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        F: Fn(ShardId) -> A + Send + Sync + 'static,
    {
        let factory = Arc::new(factory);
        let mut refs = Vec::with_capacity(self.shards.len());
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let f = Arc::clone(&factory);
            let addr = self
                .spawn_on_shard_with(shard_id, config, move || f(shard_id))
                .await?;
            refs.push(addr);
        }
        Ok(refs)
    }

    /// Spawns one actor per shard whose factory receives that shard's [`ActorSystem<R>`].
    pub async fn spawn_on_all_shards_with_system<A, F, Fact>(
        &self,
        config: ActorConfig,
        make_factory: F,
    ) -> Result<Vec<ActorRef<A::Msg, R::Timer>>, AskError>
    where
        A: Actor,
        A::Msg: Send,
        Fact: FnMut() -> A + 'static,
        F: Fn(&ActorSystem<R>) -> Fact + Send + Sync + 'static,
    {
        let make_factory = Arc::new(make_factory);
        let mut refs = Vec::with_capacity(self.shards.len());
        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let mf = Arc::clone(&make_factory);
            let addr = self
                .spawn_on_shard_with_system(shard_id, config, move |sys| mf(sys))
                .await?;
            refs.push(addr);
        }
        Ok(refs)
    }

    /// Spawns a cross-shard closure actor (`FnActor`) onto `shard`.
    pub async fn spawn_fn_on_shard<M, E, F>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        handler: F,
    ) -> Result<ActorRef<M, R::Timer>, AskError>
    where
        M: Send + 'static,
        E: fmt::Display + 'static,
        F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + Send + 'static,
    {
        let mut opt = Some(FnActor::new(handler));
        self.spawn_on_shard_with(shard, config, move || {
            opt.take().expect("FnActor spawns once")
        })
        .await
    }

    /// Spawns a cross-shard async closure actor (`AsyncFnActor`) onto `shard`.
    pub async fn spawn_async_fn_on_shard<M, E, F, Fut>(
        &self,
        shard: ShardId,
        config: ActorConfig,
        handler: F,
    ) -> Result<ActorRef<M, R::Timer>, AskError>
    where
        M: Send + 'static,
        E: fmt::Display + 'static,
        Fut: Future<Output = Result<(), E>> + 'static,
        F: FnMut(M) -> Fut + Send + 'static,
    {
        let mut opt = Some(AsyncFnActor::new(handler));
        self.spawn_on_shard_with(shard, config, move || {
            opt.take().expect("AsyncFnActor spawns once")
        })
        .await
    }

    /// Creates a mirrored zero-atomic [`PersistentTerm<T, R>`] across every shard in this system.
    pub async fn create_persistent_term<T: Send + Sync + 'static>(
        &self,
        initial: T,
    ) -> Result<PersistentTerm<T, R>, AskError> {
        PersistentTerm::create(self.invoker(), self.shards.len(), initial).await
    }

    /// Starts a sharded entity [`ShardRegion`] across every shard using [`HashPartitioner`].
    pub async fn start_region<Id, A, F>(
        &self,
        config: EntityConfig,
        factory: F,
    ) -> Result<
        ShardRegion<Id, A::Msg, DirectShardTransport<Id, A::Msg, R::Timer>, HashPartitioner>,
        AskError,
    >
    where
        Id: Ord + Hash + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        F: Fn(&Id) -> A + Send + Sync + 'static,
    {
        self.start_region_with_partitioner(config, HashPartitioner, factory)
            .await
    }

    /// Starts a sharded entity [`ShardRegion`] across every shard with a custom [`Partitioner`].
    pub async fn start_region_with_partitioner<Id, A, P, F>(
        &self,
        config: EntityConfig,
        partitioner: P,
        factory: F,
    ) -> Result<ShardRegion<Id, A::Msg, DirectShardTransport<Id, A::Msg, R::Timer>, P>, AskError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        P: Partitioner<Id>,
        F: Fn(&Id) -> A + Send + Sync + 'static,
    {
        let factory = Arc::new(factory);
        self.start_region_with_shard_state(
            config,
            partitioner,
            |_shard_id| async {},
            move |_state, id| factory(id),
        )
        .await
    }

    /// Starts a sharded entity [`ShardRegion`] with async per-shard `!Send` state initialization.
    pub async fn start_region_with_shard_state<Id, A, P, S, Init, InitFut, F>(
        &self,
        config: EntityConfig,
        partitioner: P,
        init_shard: Init,
        factory: F,
    ) -> Result<ShardRegion<Id, A::Msg, DirectShardTransport<Id, A::Msg, R::Timer>, P>, AskError>
    where
        Id: Ord + Clone + Send + Sync + 'static,
        A: Actor,
        A::Msg: Send + 'static,
        P: Partitioner<Id>,
        S: 'static,
        Init: Fn(ShardId) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = S> + 'static,
        F: Fn(&S, &Id) -> A + Send + Sync + 'static,
    {
        let init_shard = Arc::new(init_shard);
        let factory = Arc::new(factory);
        let panic_policy = self.panic_policy;
        let mut endpoints: Vec<ShardEndpoint<Id, A::Msg, R::Timer>> =
            Vec::with_capacity(self.shards.len());

        for shard_idx in 0..self.shards.len() {
            let shard_id = ShardId(shard_idx as u16);
            let init = Arc::clone(&init_shard);
            let factory = Arc::clone(&factory);
            let endpoint = self
                .exec_async_on_shard(shard_id, move |sys| async move {
                    let state = Rc::new(init(shard_id).await);
                    spawn_shard_endpoint(&sys, config, panic_policy, move |id: &Id| {
                        factory(&state, id)
                    })
                })
                .await?;
            endpoints.push(endpoint);
        }

        let transport = DirectShardTransport::from_endpoints(endpoints);
        Ok(ShardRegion::new(transport, partitioner))
    }

    /// Starts a sharded [`DurableStateActor`] [`ShardRegion`] backed by a per-shard `!Send` [`StateStore`].
    pub async fn start_state_region<D, S, Init, InitFut, F>(
        &self,
        entity_config: EntityConfig,
        state_config: DurableStateConfig,
        init_store: Init,
        factory: F,
    ) -> Result<
        ShardRegion<D::Id, D::Msg, DirectShardTransport<D::Id, D::Msg, R::Timer>, HashPartitioner>,
        AskError,
    >
    where
        D: DurableStateActor,
        D::Id: Ord + Hash + Clone + Send + Sync + 'static,
        D::Msg: Send + 'static,
        S: StateStore<D::Id, D::State> + Clone + 'static,
        Init: Fn(ShardId) -> InitFut + Send + Sync + 'static,
        InitFut: Future<Output = S> + 'static,
        F: Fn(&D::Id) -> D + Send + Sync + 'static,
    {
        self.start_region_with_shard_state(
            entity_config,
            HashPartitioner,
            init_store,
            move |store, id| DurableStateAdapter::new(factory(id), store.clone(), state_config),
        )
        .await
    }

    /// Sends an out-of-band Erlang `sys:get_status` probe to `actor_id` on its owning shard.
    pub async fn inspect_actor(&self, actor_id: ActorId) -> Result<ActorSysStatus, AskError> {
        self.observer_handle().inspect_actor(actor_id).await
    }

    /// Captures a non-blocking Erlang `:observer` snapshot across all shards.
    pub async fn observer_snapshot(
        &self,
        top_entries: usize,
    ) -> Result<SystemObserverSnapshot, AskError> {
        collect_system_observer_snapshot(self.node, &self.shards, top_entries).await
    }

    /// Sends async shutdown commands to every shard and awaits completion of all shards.
    pub async fn shutdown_shards(&self, grace: Option<Duration>) {
        let mut acks = Vec::with_capacity(self.shards.len());
        for ctrl in &self.shards {
            let (reply, rx) = ReplyTo::channel();
            if ctrl
                .send(ShardControlCmd::Shutdown { grace, reply })
                .await
                .is_ok()
            {
                acks.push(rx);
            }
        }
        for rx in acks {
            let _ = rx.await;
        }
    }

    /// Sends blocking shutdown commands to every shard and waits up to `grace + 1s`.
    #[cfg(feature = "std")]
    pub fn shutdown_shards_blocking(&self, grace: Option<Duration>) {
        let mut rxs = Vec::with_capacity(self.shards.len());
        for ctrl in &self.shards {
            let (done, rx) = std::sync::mpsc::channel();
            if ctrl
                .try_send(ShardControlCmd::ShutdownSync { grace, done })
                .is_ok()
            {
                rxs.push(rx);
            }
        }
        let wait = grace.unwrap_or(Duration::from_secs(5)) + Duration::from_secs(1);
        for rx in rxs {
            let _ = rx.recv_timeout(wait);
        }
    }
}
