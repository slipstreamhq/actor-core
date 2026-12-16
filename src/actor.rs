//! Core [`Actor`] trait, [`ActorContext`], actor-local timers, child actors,
//! and out-of-band [`Signal`] delivery.

use alloc::{boxed::Box, collections::BTreeMap, rc::Rc, string::String, sync::Arc, vec::Vec};
use core::{
    any::{Any, TypeId},
    cell::{OnceCell, RefCell},
    fmt,
    future::{Future, poll_fn},
    pin::pin,
    task::{Poll, Waker},
    time::Duration,
};

use crate::{
    error::ExitReason,
    id::{ActorId, Incarnation, NodeId, ShardId, WatcherId},
    mailbox::{
        DownEvent, MailboxReceiver, SelfMsgSender, SendSignalSender, StashBuffer, SystemSignal,
        local_mailbox,
    },
    refs::LocalRef,
    runner::{PollBoundary, RunnerHooks, run_actor},
    runtime::{ActorRuntime, Instant, RuntimeHandle},
    supervision::ActorConfig,
    timer::{TimerHandle, TimerRegistry, cancel_all_timers},
    trace::TraceContext,
};

/// Out-of-band lifecycle signal delivered to [`Actor::on_signal`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Signal {
    /// A watched actor terminated.
    Down(DownEvent),
    /// A bidirectionally linked peer terminated while [`ActorContext::traps_exit`] is `true`.
    Exit(DownEvent),
    /// An internal signal-lane timer fired with its monotonic epoch token.
    Timer(u64),
}

/// Opaque handle returned by [`ActorContext::link_local`] (or cross-shard `ctx.link`)
/// allowing explicit unlinking via [`ActorContext::unlink`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LinkHandle(pub u64);

pub(crate) struct PeerLinkEntry {
    notify_peer: Box<dyn FnOnce(DownEvent)>,
    unwatch_peer: Box<dyn FnOnce()>,
}

#[derive(Default)]
pub(crate) struct LinkRegistry {
    next_id: u64,
    links: BTreeMap<LinkHandle, PeerLinkEntry>,
}

impl LinkRegistry {
    fn insert(
        &mut self,
        notify_peer: Box<dyn FnOnce(DownEvent)>,
        unwatch_peer: Box<dyn FnOnce()>,
    ) -> LinkHandle {
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let handle = LinkHandle(self.next_id);
        self.links.insert(
            handle,
            PeerLinkEntry {
                notify_peer,
                unwatch_peer,
            },
        );
        handle
    }

    fn remove(&mut self, handle: LinkHandle) -> Option<PeerLinkEntry> {
        self.links.remove(&handle)
    }

    pub(crate) fn take_all(&mut self) -> Vec<PeerLinkEntry> {
        core::mem::take(&mut self.links).into_values().collect()
    }

    fn len(&self) -> usize {
        self.links.len()
    }
}

pub(crate) fn fire_links_and_clear(links: &Rc<RefCell<LinkRegistry>>, event: DownEvent) {
    let entries = links.borrow_mut().take_all();
    for entry in entries {
        (entry.unwatch_peer)();
        (entry.notify_peer)(event.clone());
    }
}

/// Requested self-termination action recorded on [`ActorContext`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StopRequest {
    None,
    Stop,
    Passivate,
}

/// Core strongly-typed actor trait.
///
/// Actors own their state directly (`&mut self`) with no locking and declare a
/// single concrete protocol type [`Self::Msg`] for zero-boxing dispatch.
pub trait Actor: Sized + 'static {
    /// Concrete message type stored by value in the actor's mailbox.
    type Msg: 'static;
    /// Typed failure returned from lifecycle or message handlers.
    type Error: fmt::Display + 'static;

    /// Invoked once before the actor processes its first message.
    fn on_start(
        &mut self,
        _ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        async { Ok(()) }
    }

    /// Invoked after a supervised restart with the reason the prior incarnation failed.
    ///
    /// Defaults to delegating to [`Self::on_start`].
    fn on_restart(
        &mut self,
        _reason: &ExitReason,
        ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        self.on_start(ctx)
    }

    /// Processes a single user protocol message.
    fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Processes an out-of-band lifecycle signal (such as [`Signal::Down`]).
    fn on_signal(
        &mut self,
        _signal: Signal,
        _ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        async { Ok(()) }
    }

    /// Invoked once during graceful shutdown or non-panic failure before the
    /// mailbox closes.
    ///
    /// Not called if the actor panicked under [`PanicPolicy::Isolate`](crate::error::PanicPolicy::Isolate),
    /// because panicked actor state is dropped immediately.
    fn on_stop(
        &mut self,
        _reason: &ExitReason,
        _ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = ()> {
        async {}
    }

    /// Optional Erlang `sys:get_status` introspection hook returning a concise human-readable
    /// summary of this actor's internal state.
    fn sys_status(&self, _ctx: &ActorContext<Self>) -> Option<String> {
        None
    }
}

/// Callback type routing a [`SystemSignal`] back into the owning actor's control lane.
pub type SignalSender = Rc<dyn Fn(SystemSignal)>;

struct ChildControl {
    drain_stop: Box<dyn Fn()>,
    kill: Box<dyn Fn()>,
}

#[derive(Default)]
pub(crate) struct ChildRegistry {
    children: BTreeMap<ActorId, ChildControl>,
    empty_waiters: Vec<Waker>,
}

impl ChildRegistry {
    fn insert(&mut self, id: ActorId, control: ChildControl) {
        self.children.insert(id, control);
    }

    fn remove(&mut self, id: &ActorId) -> Vec<Waker> {
        self.children.remove(id);
        if self.children.is_empty() {
            core::mem::take(&mut self.empty_waiters)
        } else {
            Vec::new()
        }
    }

    fn len(&self) -> usize {
        self.children.len()
    }

    fn ids(&self) -> Vec<ActorId> {
        self.children.keys().copied().collect()
    }

    fn drain_stop_all(&self) {
        for child in self.children.values() {
            (child.drain_stop)();
        }
    }

    pub(crate) fn kill_all(&self) {
        for child in self.children.values() {
            (child.kill)();
        }
    }
}

/// Zero-atomic, shard-local (`!Send`) typed service registry shared across actors running
/// on the same shard.
///
/// Backed by `Rc<RefCell<BTreeMap<TypeId, Rc<dyn Any>>>>`, allowing shard-local resources
/// (such as `GlommioWal`, `GlommioSnapshotStore`, `DisaggregatedTabletStore`, `TabletKvStore`,
/// HTTP clients, or database pools) to be registered once per shard and looked up explicitly
/// from any [`ActorContext::service`], [`crate::PersistContext::service`], or
/// [`crate::FsmContext::service`] without locks or atomics.
#[derive(Clone, Default)]
pub struct ShardServices {
    entries: Rc<RefCell<BTreeMap<TypeId, Rc<dyn Any>>>>,
}

impl fmt::Debug for ShardServices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardServices")
            .field("count", &self.entries.borrow().len())
            .finish()
    }
}

impl ShardServices {
    /// Creates an empty shard-local service registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `service` under its concrete type `T`, replacing any prior value of type `T`,
    /// and returns a shared `Rc<T>` handle.
    pub fn provide<T: 'static>(&self, service: T) -> Rc<T> {
        let rc = Rc::new(service);
        self.provide_rc(Rc::clone(&rc));
        rc
    }

    /// Registers a pre-wrapped `Rc<T>` under its concrete type `T`.
    pub fn provide_rc<T: 'static>(&self, service: Rc<T>) {
        self.entries
            .borrow_mut()
            .insert(TypeId::of::<T>(), service);
    }

    /// Looks up a previously registered shard-local service of type `T`.
    #[must_use]
    pub fn get<T: 'static>(&self) -> Option<Rc<T>> {
        let guard = self.entries.borrow();
        let entry = guard.get(&TypeId::of::<T>())?;
        Rc::clone(entry).downcast::<T>().ok()
    }

    /// Returns `true` if a service of type `T` is currently registered.
    #[must_use]
    pub fn contains<T: 'static>(&self) -> bool {
        self.entries.borrow().contains_key(&TypeId::of::<T>())
    }

    /// Removes and returns the registered service of type `T`, if present.
    pub fn remove<T: 'static>(&self) -> Option<Rc<T>> {
        let entry = self.entries.borrow_mut().remove(&TypeId::of::<T>())?;
        entry.downcast::<T>().ok()
    }

    /// Returns the number of registered service types on this shard.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.borrow().len()
    }

    /// Returns `true` when no services are registered on this shard.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.borrow().is_empty()
    }
}

/// Per-actor execution context passed to lifecycle and message handlers.
pub struct ActorContext<A: Actor> {
    id: ActorId,
    incarnation: Incarnation,
    stop_request: StopRequest,
    stash: StashBuffer<A::Msg>,
    signal_tx: SignalSender,
    send_signal_tx: Option<SendSignalSender>,
    self_local: Option<LocalRef<A::Msg>>,
    self_any_ref: Option<Arc<dyn Any + Send + Sync>>,
    self_msg_tx: Rc<dyn SelfMsgSender<A::Msg>>,
    runtime: RuntimeHandle,
    boundary: Rc<dyn PollBoundary>,
    passivate_hook: Option<Rc<dyn Fn()>>,
    services: ShardServices,
    timers: OnceCell<Rc<RefCell<TimerRegistry>>>,
    children: OnceCell<Rc<RefCell<ChildRegistry>>>,
    links: OnceCell<Rc<RefCell<LinkRegistry>>>,
    trap_exit: bool,
    cleanup_on_drop: bool,
    trace_context: Option<TraceContext>,
    span_seq: u64,
}

impl<A: Actor> Drop for ActorContext<A> {
    fn drop(&mut self) {
        if !self.cleanup_on_drop {
            return;
        }
        if let Some(timers) = self.timers.take() {
            cancel_all_timers(&timers);
        }
        if let Some(children) = self.children.take() {
            children.borrow().kill_all();
        }
        if let Some(links) = self.links.take() {
            fire_links_and_clear(
                &links,
                DownEvent {
                    actor_id: self.id,
                    incarnation: self.incarnation,
                    reason: ExitReason::Killed,
                },
            );
        }
    }
}

impl<A: Actor> fmt::Debug for ActorContext<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorContext")
            .field("id", &self.id)
            .field("incarnation", &self.incarnation)
            .field("stash_len", &self.stash.len())
            .field("children", &self.child_count())
            .field("links", &self.link_count())
            .field("trap_exit", &self.trap_exit)
            .field("active_timers", &self.active_timer_count())
            .finish()
    }
}

impl<A: Actor> ActorContext<A> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        id: ActorId,
        incarnation: Incarnation,
        stash_capacity: usize,
        signal_tx: SignalSender,
        send_signal_tx: Option<SendSignalSender>,
        self_local: Option<LocalRef<A::Msg>>,
        self_any_ref: Option<Arc<dyn Any + Send + Sync>>,
        self_msg_tx: Rc<dyn SelfMsgSender<A::Msg>>,
        runtime: RuntimeHandle,
        boundary: Rc<dyn PollBoundary>,
        passivate_hook: Option<Rc<dyn Fn()>>,
        services: ShardServices,
    ) -> Self {
        Self {
            id,
            incarnation,
            stop_request: StopRequest::None,
            stash: StashBuffer::new(stash_capacity),
            signal_tx,
            send_signal_tx,
            self_local,
            self_any_ref,
            self_msg_tx,
            runtime,
            boundary,
            passivate_hook,
            services,
            timers: OnceCell::new(),
            children: OnceCell::new(),
            links: OnceCell::new(),
            trap_exit: false,
            cleanup_on_drop: true,
            trace_context: None,
            span_seq: 0,
        }
    }

    #[inline]
    pub(crate) fn disarm_drop_cleanup(&mut self) {
        self.cleanup_on_drop = false;
    }

    #[inline]
    fn timers_cell(&self) -> &Rc<RefCell<TimerRegistry>> {
        self.timers
            .get_or_init(|| Rc::new(RefCell::new(TimerRegistry::default())))
    }

    #[inline]
    fn children_cell(&self) -> &Rc<RefCell<ChildRegistry>> {
        self.children
            .get_or_init(|| Rc::new(RefCell::new(ChildRegistry::default())))
    }

    #[inline]
    fn links_cell(&self) -> &Rc<RefCell<LinkRegistry>> {
        self.links
            .get_or_init(|| Rc::new(RefCell::new(LinkRegistry::default())))
    }

    /// Returns the W3C [`TraceContext`] attached to the message currently being handled, if any.
    #[inline]
    pub const fn trace_context(&self) -> Option<TraceContext> {
        self.trace_context
    }

    /// Overrides the active [`TraceContext`] for the current handler invocation.
    #[inline]
    pub fn set_trace_context(&mut self, trace: Option<TraceContext>) {
        self.trace_context = trace;
    }

    /// Derives a child W3C [`TraceContext`] preserving `trace_id` and `trace_flags` with a fresh
    /// non-zero [`crate::SpanId`] seeded by this actor's ID and monotonic span counter.
    pub fn child_trace_context(&mut self) -> Option<TraceContext> {
        let cur = self.trace_context?;
        self.span_seq = self.span_seq.wrapping_add(1);
        let seed = self
            .id
            .local_id()
            .as_u64()
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ ((self.id.shard().as_u16() as u64) << 48)
            ^ self.span_seq;
        Some(cur.child(seed))
    }

    /// Returns this actor's persistent logical [`ActorId`].
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.id
    }

    /// Returns the cluster [`NodeId`] hosting this actor.
    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.id.node()
    }

    /// Returns the [`ShardId`] hosting this actor.
    #[inline]
    pub const fn shard_id(&self) -> ShardId {
        self.id.shard()
    }

    /// Looks up a shard-local service of type `T` registered on this shard's [`ShardServices`].
    #[inline]
    #[must_use]
    pub fn service<T: 'static>(&self) -> Option<Rc<T>> {
        self.services.get::<T>()
    }

    /// Returns a handle to this shard's [`ShardServices`] registry.
    #[inline]
    pub const fn services(&self) -> &ShardServices {
        &self.services
    }

    /// Returns this actor's current [`Incarnation`] (increments on supervised restart).
    #[inline]
    pub const fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Returns the current monotonic runtime [`Instant`] (virtual under `SimRuntime`).
    #[inline]
    pub fn now(&self) -> Instant {
        self.runtime.now()
    }

    #[inline]
    pub(crate) fn set_incarnation(&mut self, incarnation: Incarnation) {
        self.incarnation = incarnation;
        self.stop_request = StopRequest::None;
        self.trap_exit = false;
    }

    /// Configures Erlang/OTP-style `trap_exit` mode for this incarnation.
    ///
    /// - When `false` (default), an abnormal exit from a linked peer immediately fails
    ///   this actor with [`ExitReason::LinkedExit`], while normal peer exits are ignored.
    /// - When `true`, all exits from linked peers are delivered to [`Actor::on_signal`]
    ///   as [`Signal::Exit`] instead of crashing this actor.
    #[inline]
    pub fn set_trap_exit(&mut self, trap: bool) {
        self.trap_exit = trap;
    }

    /// Returns whether `trap_exit` is currently enabled.
    #[inline]
    pub const fn traps_exit(&self) -> bool {
        self.trap_exit
    }

    /// Requests a graceful stop right after the current handler returns `Ok(())`.
    #[inline]
    pub fn stop(&mut self) {
        self.stop_request = StopRequest::Stop;
    }

    /// Requests entity passivation.
    ///
    /// Inside a shard region, this notifies the region to transition the entity
    /// into `Passivating` (buffering any newly arriving messages) and drain queued
    /// messages before stopping. Outside a region, it stops gracefully.
    pub fn passivate(&mut self) {
        if let Some(hook) = &self.passivate_hook {
            hook();
        } else {
            self.stop_request = StopRequest::Passivate;
        }
    }

    #[inline]
    pub(crate) const fn stop_request(&self) -> StopRequest {
        self.stop_request
    }

    pub(crate) fn clear_stop_request(&mut self) {
        self.stop_request = StopRequest::None;
    }

    /// Stashes `msg` for later FIFO replay once [`Self::unstash_all`] is called,
    /// preserving the active W3C [`TraceContext`].
    #[inline]
    pub fn stash(&mut self, msg: A::Msg) -> Result<(), A::Msg> {
        self.stash.stash_with_trace(msg, self.trace_context)
    }

    /// Moves all stashed messages ahead of newer mailbox messages for FIFO replay.
    #[inline]
    pub fn unstash_all(&mut self) {
        self.stash.unstash_all();
    }

    /// Returns the number of currently stashed messages.
    #[inline]
    pub fn stash_len(&self) -> usize {
        self.stash.len()
    }

    #[inline]
    pub(crate) fn stash_mut(&mut self) -> &mut StashBuffer<A::Msg> {
        &mut self.stash
    }

    /// Returns this actor's [`LocalRef`] if it is backed by a local mailbox.
    #[inline]
    pub fn self_local_ref(&self) -> Option<&LocalRef<A::Msg>> {
        self.self_local.as_ref()
    }

    /// Returns the opaque type-erased cross-core self handle if backed by a cross-shard mailbox.
    ///
    /// Runtime layers (such as `glommio-actors`) wrap `self_shared_tx` (available with
    /// `feature = "std"`) into their cross-shard `ActorRef<A::Msg>`.
    #[inline]
    pub fn self_any_ref(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
        self.self_any_ref.as_ref()
    }

    /// Returns this actor's cross-shard [`SharedMailboxTx`](crate::mailbox::SharedMailboxTx)
    /// if it is backed by a `SharedMailbox`.
    #[cfg(feature = "std")]
    #[inline]
    pub fn self_shared_tx(&self) -> Option<crate::mailbox::SharedMailboxTx<A::Msg>>
    where
        A::Msg: Send,
    {
        self.self_any_ref()?
            .downcast_ref::<crate::mailbox::SharedMailboxTx<A::Msg>>()
            .cloned()
    }

    #[inline]
    pub(crate) fn self_msg_sender(&self) -> &Rc<dyn SelfMsgSender<A::Msg>> {
        &self.self_msg_tx
    }

    #[inline]
    pub(crate) fn runtime_handle(&self) -> &RuntimeHandle {
        &self.runtime
    }

    /// Returns the intra-core control-lane [`SignalSender`] for this actor.
    #[inline]
    pub fn signal_sender(&self) -> &SignalSender {
        &self.signal_tx
    }

    /// Returns a `Send + Sync` control-lane sender if this actor uses a cross-core mailbox.
    #[inline]
    pub fn send_signal_sender(&self) -> Option<&SendSignalSender> {
        self.send_signal_tx.as_ref()
    }

    /// Spawns a lightweight background task on this actor's shard runtime that is
    /// automatically cancelled when this actor stops or restarts (or when the
    /// returned [`TimerHandle`] is cancelled).
    pub fn spawn_linked<F>(&mut self, future: F) -> TimerHandle
    where
        F: Future<Output = ()> + 'static,
    {
        spawn_linked_on(&self.runtime, self.timers_cell(), future)
    }

    /// Runs `future` concurrently on this actor's shard and pipes its mapped result
    /// back into this actor's mailbox as a message without blocking [`Actor::handle`].
    ///
    /// Automatically cancelled if this actor stops or restarts (or when the returned
    /// [`TimerHandle`] is cancelled).
    pub fn pipe_to_self<F, T, Map>(&mut self, future: F, map: Map) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> A::Msg + 'static,
    {
        pipe_to_self_opt_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            None,
            self.trace_context,
            future,
            move |v| Some(map(v)),
        )
    }

    /// Runs `future` concurrently on this actor's shard and optionally pipes its mapped
    /// result back into this actor's mailbox when `map` returns `Some(msg)`.
    pub fn pipe_to_self_opt<F, T, Map>(&mut self, future: F, map: Map) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<A::Msg> + 'static,
    {
        pipe_to_self_opt_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            None,
            self.trace_context,
            future,
            map,
        )
    }

    /// Keyed variant of [`Self::pipe_to_self`]: starting a new piped future under `key`
    /// automatically cancels any previously in-flight task registered under the same `key`
    /// (latest-wins semantics for debounced or superseded async lookups).
    pub fn pipe_to_self_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: F,
        map: Map,
    ) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> A::Msg + 'static,
    {
        pipe_to_self_opt_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            Some(key.into()),
            self.trace_context,
            future,
            move |v| Some(map(v)),
        )
    }

    /// Keyed variant of [`Self::pipe_to_self_opt`]: starting a new piped future under `key`
    /// automatically cancels any previously in-flight task under `key`, and drops the result
    /// silently if `map` returns `None`.
    pub fn pipe_to_self_keyed_opt<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: F,
        map: Map,
    ) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<A::Msg> + 'static,
    {
        pipe_to_self_opt_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            Some(key.into()),
            self.trace_context,
            future,
            map,
        )
    }

    /// Schedules a single delayed self-message delivered after `delay`.
    ///
    /// Automatically cancelled if this actor stops or restarts before `delay` elapses,
    /// waking the timer task immediately so shutdown gates never stall.
    pub fn schedule_once(&mut self, delay: Duration, msg: A::Msg) -> TimerHandle {
        schedule_once_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            None,
            delay,
            msg,
        )
    }

    /// Schedules a single delayed self-message under `key`, automatically cancelling
    /// any previously scheduled timer under the same `key` (Akka keyed single timer).
    pub fn schedule_once_keyed(
        &mut self,
        key: impl Into<String>,
        delay: Duration,
        msg: A::Msg,
    ) -> TimerHandle {
        schedule_once_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            Some(key.into()),
            delay,
            msg,
        )
    }

    /// Schedules a repeating self-message with fixed delay `interval` between completions.
    ///
    /// Uses fixed-delay semantics (waiting for the previous tick to enqueue before
    /// arming the next sleep) to prevent timer pileup under mailbox backpressure.
    /// Automatically cancelled when this actor stops or restarts.
    pub fn schedule_interval<F>(&mut self, interval: Duration, make_msg: F) -> TimerHandle
    where
        F: FnMut() -> A::Msg + 'static,
    {
        schedule_interval_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            None,
            interval,
            make_msg,
        )
    }

    /// Schedules a repeating self-message under `key`, automatically cancelling any
    /// previous timer under the same `key`.
    pub fn schedule_interval_keyed<F>(
        &mut self,
        key: impl Into<String>,
        interval: Duration,
        make_msg: F,
    ) -> TimerHandle
    where
        F: FnMut() -> A::Msg + 'static,
    {
        schedule_interval_on(
            &self.runtime,
            &self.self_msg_tx,
            self.timers_cell(),
            Some(key.into()),
            interval,
            make_msg,
        )
    }

    /// Schedules a keyed priority-lane signal timer delivering [`Signal::Timer`] with `token`
    /// after `delay`, automatically cancelling any previous timer under `key` or on actor stop/restart.
    pub fn schedule_signal_timer_keyed(
        &mut self,
        key: impl Into<String>,
        delay: Duration,
        token: u64,
    ) -> TimerHandle {
        schedule_signal_timer_on(
            &self.runtime,
            &self.signal_tx,
            self.timers_cell(),
            Some(key.into()),
            delay,
            token,
        )
    }

    /// Cancels the keyed timer or keyed piped task registered under `key`, returning
    /// `true` if an active entry was found and cancelled.
    pub fn cancel_timer_key(&mut self, key: &str) -> bool {
        match self.timers.get() {
            Some(timers) => cancel_timer_key_on(timers, key),
            None => false,
        }
    }

    /// Returns `true` if a keyed timer or keyed piped task under `key` is currently active.
    #[inline]
    pub fn is_timer_key_active(&self, key: &str) -> bool {
        self.timers
            .get()
            .is_some_and(|t| t.borrow().is_key_active(key))
    }

    /// Returns the number of currently active (non-cancelled, non-finished) timers.
    #[inline]
    pub fn active_timer_count(&self) -> usize {
        self.timers
            .get()
            .map_or(0, |t| t.borrow().active_count())
    }

    /// Spawns a child actor owned by this actor with default [`ActorConfig`].
    ///
    /// When this parent stops or restarts, all live children are automatically stopped
    /// (or killed on parent kill/panic) and awaited before the parent finishes teardown.
    pub fn spawn_child<C, F>(&mut self, factory: F) -> LocalRef<C::Msg>
    where
        C: Actor,
        F: FnMut() -> C + 'static,
    {
        self.spawn_child_with(ActorConfig::default(), factory)
    }

    /// Spawns a child actor owned by this actor with explicit [`ActorConfig`].
    pub fn spawn_child_with<C, F>(&mut self, config: ActorConfig, factory: F) -> LocalRef<C::Msg>
    where
        C: Actor,
        F: FnMut() -> C + 'static,
    {
        let child_id = self.runtime.next_actor_id();
        let (tx, rx) = local_mailbox::<C::Msg>(child_id, config.mailbox);
        let child_ref = LocalRef::new(tx.clone());

        let stop_ref = child_ref.clone();
        let kill_ref = child_ref.clone();
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });

        self.spawn_child_with_mailbox(
            child_id,
            config,
            rx,
            signal_tx,
            Some(child_ref.clone()),
            Box::new(move || {
                let _ = stop_ref.drain_and_stop();
            }),
            Box::new(move || {
                let _ = kill_ref.kill();
            }),
            factory,
        );

        child_ref
    }

    /// Allocates a fresh shard-unique [`ActorId`] from this actor's runtime generator.
    #[inline]
    pub fn next_child_id(&self) -> ActorId {
        self.runtime.next_actor_id()
    }

    /// Low-level hook spawning an owned child actor backed by a custom [`MailboxReceiver`]
    /// (used by `glommio-actors` for `ctx.spawn_child_shared`).
    ///
    /// The child inherits this parent's runtime placement and panic isolation boundary,
    /// and is automatically stopped/killed and awaited when this parent stops or restarts.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_child_with_mailbox<C, F, Rx>(
        &mut self,
        child_id: ActorId,
        config: ActorConfig,
        rx: Rx,
        signal_tx: SignalSender,
        self_local: Option<LocalRef<C::Msg>>,
        drain_stop: Box<dyn Fn()>,
        kill: Box<dyn Fn()>,
        factory: F,
    ) where
        C: Actor,
        F: FnMut() -> C + 'static,
        Rx: MailboxReceiver<C::Msg> + 'static,
    {
        let children = self.children_cell();
        children
            .borrow_mut()
            .insert(child_id, ChildControl { drain_stop, kill });

        let parent_children = Rc::clone(children);
        let on_exit = Box::new(move |_reason: ExitReason| {
            let wakers = parent_children.borrow_mut().remove(&child_id);
            for waker in wakers {
                waker.wake();
            }
        });

        let runtime = self.runtime.clone();
        let boundary = Rc::clone(&self.boundary);
        let hooks = RunnerHooks {
            on_passivate: None,
            on_exit: Some(on_exit),
            id_gen: None,
            services: Some(self.services.clone()),
        };

        let spawn_rt = runtime.clone();
        spawn_rt.spawn_local(async move {
            let _ = run_actor(
                child_id,
                factory,
                rx,
                signal_tx,
                self_local,
                config,
                runtime,
                boundary,
                hooks,
            )
            .await;
        });
    }

    /// Returns the number of currently live child actors spawned by this actor.
    #[inline]
    pub fn child_count(&self) -> usize {
        self.children.get().map_or(0, |c| c.borrow().len())
    }

    /// Returns the [`ActorId`]s of all currently live child actors spawned by this actor.
    #[inline]
    pub fn child_ids(&self) -> Vec<ActorId> {
        self.children
            .get()
            .map_or_else(Vec::new, |c| c.borrow().ids())
    }

    /// Monitors `target`, delivering [`Signal::Down`] to this actor's [`Actor::on_signal`]
    /// when `target` terminates (or immediately if `target` is already closed).
    pub fn watch_local<M>(&self, target: &LocalRef<M>) -> WatcherId {
        let tx = Rc::clone(&self.signal_tx);
        target.watch_with(Box::new(move |event| {
            tx(SystemSignal::Down(event));
        }))
    }

    /// Stops monitoring `target` using the [`WatcherId`] returned by [`Self::watch_local`].
    pub fn unwatch_local<M>(&self, target: &LocalRef<M>, watcher_id: WatcherId) -> bool {
        target.unwatch(watcher_id)
    }

    /// Establishes a bidirectional Erlang/OTP-style link with `target` on this shard.
    ///
    /// If either actor terminates abnormally while its peer has `trap_exit == false`,
    /// the peer fails with [`ExitReason::LinkedExit`]. If the peer enables
    /// [`Self::set_trap_exit`], it receives [`Signal::Exit`] in [`Actor::on_signal`].
    pub fn link_local<M: 'static>(&mut self, target: &LocalRef<M>) -> LinkHandle {
        let tx = Rc::clone(&self.signal_tx);
        let watcher_id = target.watch_with(Box::new(move |event| {
            tx(SystemSignal::Exit(event));
        }));
        let target_notify = target.clone();
        let target_unwatch = target.clone();
        self.register_peer_link(
            Box::new(move |event| {
                let _ = target_notify.send_system(SystemSignal::Exit(event));
            }),
            Box::new(move || {
                let _ = target_unwatch.unwatch(watcher_id);
            }),
        )
    }

    /// Low-level hook for registering a custom (e.g., cross-shard) bidirectional link.
    pub fn register_peer_link(
        &mut self,
        notify_peer: Box<dyn FnOnce(DownEvent)>,
        unwatch_peer: Box<dyn FnOnce()>,
    ) -> LinkHandle {
        self.links_cell()
            .borrow_mut()
            .insert(notify_peer, unwatch_peer)
    }

    /// Removes a previously established bidirectional link cleanly.
    pub fn unlink(&mut self, handle: LinkHandle) -> bool {
        let removed = self.links.get().and_then(|l| l.borrow_mut().remove(handle));
        if let Some(entry) = removed {
            (entry.unwatch_peer)();
            true
        } else {
            false
        }
    }

    /// Returns the number of active bidirectional links held by this actor.
    #[inline]
    pub fn link_count(&self) -> usize {
        self.links.get().map_or(0, |l| l.borrow().len())
    }

    pub(crate) fn timers_handle(&self) -> Rc<RefCell<TimerRegistry>> {
        Rc::clone(self.timers_cell())
    }

    pub(crate) fn notify_links_and_clear(&self, reason: ExitReason) {
        if let Some(links) = self.links.get() {
            fire_links_and_clear(
                links,
                DownEvent {
                    actor_id: self.id,
                    incarnation: self.incarnation,
                    reason,
                },
            );
        }
    }

    pub(crate) fn cancel_all_timers(&self) {
        if let Some(timers) = self.timers.get() {
            cancel_all_timers(timers);
        }
    }

    pub(crate) fn drain_stop_all_children(&self) {
        if let Some(children) = self.children.get() {
            children.borrow().drain_stop_all();
        }
    }

    pub(crate) fn kill_all_children(&self) {
        if let Some(children) = self.children.get() {
            children.borrow().kill_all();
        }
    }

    pub(crate) async fn wait_all_children_stopped(&self) {
        let Some(children) = self.children.get() else {
            return;
        };
        poll_fn(|cx| {
            let mut reg = children.borrow_mut();
            if reg.len() == 0 {
                Poll::Ready(())
            } else {
                if !reg.empty_waiters.iter().any(|w| w.will_wake(cx.waker())) {
                    reg.empty_waiters.push(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await;
    }
}

pub(crate) fn register_timer_handle(
    timers: &Rc<RefCell<TimerRegistry>>,
    key: Option<String>,
    handle: TimerHandle,
) {
    let replaced = match key {
        Some(k) => timers.borrow_mut().register_keyed(k, handle),
        None => {
            timers.borrow_mut().register(handle);
            None
        }
    };
    if let Some(prev) = replaced {
        prev.cancel();
    }
}

pub(crate) fn cancel_timer_key_on(timers: &Rc<RefCell<TimerRegistry>>, key: &str) -> bool {
    let removed = timers.borrow_mut().remove_key(key);
    match removed {
        Some(handle) => {
            let was_active = handle.is_active();
            handle.cancel();
            was_active
        }
        None => false,
    }
}

struct TimerFinishGuard {
    handle: TimerHandle,
}

impl Drop for TimerFinishGuard {
    fn drop(&mut self) {
        self.handle.mark_finished();
    }
}

pub(crate) fn spawn_linked_on<F>(
    runtime: &RuntimeHandle,
    timers: &Rc<RefCell<TimerRegistry>>,
    future: F,
) -> TimerHandle
where
    F: Future<Output = ()> + 'static,
{
    let handle = TimerHandle::new();
    let cancel_handle = handle.clone();
    runtime.spawn_local(async move {
        let _finish = TimerFinishGuard {
            handle: cancel_handle.clone(),
        };
        let mut fut = pin!(future);
        let mut cancel = pin!(cancel_handle.wait_cancelled());
        poll_fn(|cx| {
            if cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            if fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await;
    });
    register_timer_handle(timers, None, handle.clone());
    handle
}

pub(crate) fn pipe_to_self_opt_on<M, F, T, Map>(
    runtime: &RuntimeHandle,
    self_msg_tx: &Rc<dyn SelfMsgSender<M>>,
    timers: &Rc<RefCell<TimerRegistry>>,
    key: Option<String>,
    trace: Option<TraceContext>,
    future: F,
    map: Map,
) -> TimerHandle
where
    M: 'static,
    F: Future<Output = T> + 'static,
    Map: FnOnce(T) -> Option<M> + 'static,
{
    let handle = TimerHandle::new();
    let cancel_handle = handle.clone();
    let tx = Rc::clone(self_msg_tx);

    register_timer_handle(timers, key, handle.clone());

    runtime.spawn_local(async move {
        let _finish = TimerFinishGuard {
            handle: cancel_handle.clone(),
        };
        let output = {
            let mut fut = pin!(future);
            let mut cancel = pin!(cancel_handle.wait_cancelled());
            poll_fn(|cx| {
                if cancel.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                #[cfg(feature = "std")]
                let _guard = crate::trace::enter_trace_context(trace);
                if let Poll::Ready(val) = fut.as_mut().poll(cx) {
                    return Poll::Ready(Some(val));
                }
                Poll::Pending
            })
            .await
        };

        let Some(val) = output else {
            return;
        };
        if cancel_handle.is_cancelled() {
            return;
        }
        let Some(msg) = map(val) else {
            return;
        };

        let mut send_fut = tx.send_self_traced(msg, trace);
        let mut cancel = pin!(cancel_handle.wait_cancelled());
        poll_fn(|cx| {
            if cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            if send_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await;
    });

    handle
}

pub(crate) fn schedule_signal_timer_on(
    runtime: &RuntimeHandle,
    signal_tx: &SignalSender,
    timers: &Rc<RefCell<TimerRegistry>>,
    key: Option<String>,
    delay: Duration,
    token: u64,
) -> TimerHandle {
    let handle = TimerHandle::new();
    let timer = handle.clone();
    let rt = runtime.clone();
    let sig_tx = Rc::clone(signal_tx);

    register_timer_handle(timers, key, handle.clone());

    runtime.spawn_local(async move {
        let _finish = TimerFinishGuard {
            handle: timer.clone(),
        };
        let cancelled = {
            let mut sleep = pin!(rt.sleep(delay));
            let mut cancel = pin!(timer.wait_cancelled());
            poll_fn(|cx| {
                if cancel.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                Poll::Pending
            })
            .await
        };
        if !cancelled && !timer.is_cancelled() {
            sig_tx(SystemSignal::Timer(token));
        }
    });

    handle
}

pub(crate) fn schedule_once_on<M: 'static>(
    runtime: &RuntimeHandle,
    self_msg_tx: &Rc<dyn SelfMsgSender<M>>,
    timers: &Rc<RefCell<TimerRegistry>>,
    key: Option<String>,
    delay: Duration,
    msg: M,
) -> TimerHandle {
    let handle = TimerHandle::new();
    let timer = handle.clone();
    let rt = runtime.clone();
    let tx = Rc::clone(self_msg_tx);

    register_timer_handle(timers, key, handle.clone());

    runtime.spawn_local(async move {
        let _finish = TimerFinishGuard {
            handle: timer.clone(),
        };
        let cancelled = {
            let mut sleep = pin!(rt.sleep(delay));
            let mut cancel = pin!(timer.wait_cancelled());
            poll_fn(|cx| {
                if cancel.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                Poll::Pending
            })
            .await
        };
        if cancelled || timer.is_cancelled() {
            return;
        }
        let mut send_fut = tx.send_self(msg);
        let mut cancel = pin!(timer.wait_cancelled());
        poll_fn(|cx| {
            if cancel.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            if send_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await;
    });

    handle
}

pub(crate) fn schedule_interval_on<M: 'static, F>(
    runtime: &RuntimeHandle,
    self_msg_tx: &Rc<dyn SelfMsgSender<M>>,
    timers: &Rc<RefCell<TimerRegistry>>,
    key: Option<String>,
    interval: Duration,
    mut make_msg: F,
) -> TimerHandle
where
    F: FnMut() -> M + 'static,
{
    let handle = TimerHandle::new();
    let timer = handle.clone();
    let rt = runtime.clone();
    let tx = Rc::clone(self_msg_tx);

    register_timer_handle(timers, key, handle.clone());

    runtime.spawn_local(async move {
        let _finish = TimerFinishGuard {
            handle: timer.clone(),
        };
        loop {
            let cancelled = if interval.is_zero() {
                if timer.is_cancelled() {
                    true
                } else {
                    rt.yield_if_needed().await;
                    timer.is_cancelled()
                }
            } else {
                let mut sleep = pin!(rt.sleep(interval));
                let mut cancel = pin!(timer.wait_cancelled());
                poll_fn(|cx| {
                    if cancel.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(true);
                    }
                    if sleep.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(false);
                    }
                    Poll::Pending
                })
                .await
            };
            if cancelled || timer.is_cancelled() {
                break;
            }

            let msg = make_msg();
            let mut send_fut = tx.send_self(msg);
            let mut cancel = pin!(timer.wait_cancelled());
            let keep_going = poll_fn(|cx| {
                if cancel.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(false);
                }
                match send_fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(())) => Poll::Ready(true),
                    Poll::Ready(Err(_)) => Poll::Ready(false),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await;
            if !keep_going {
                break;
            }
        }
    });

    handle
}
