//! Zero-boilerplate closure actors (`#![no_std]`) for external gateways, lightweight
//! adapters, and shard-local `!Send` async clients.
//!
//! - [`FnActor`] & [`FnContext`]: synchronous message handler with full context access
//!   (timers, `ctx.service::<T>()`, `ctx.pipe_to_self`, `ctx.pipe_blocking`, `ctx.stop`).
//! - [`AsyncFnActor`]: `!Send` async closure handler with zero boxing (ideal for shard-local
//!   `glommio-http-client`, `glommio-kafka`, `glommio-object-store`, or `glommio-postgres` pools).

use alloc::{rc::Rc, string::String, sync::Arc};
use core::{
    any::Any,
    cell::{Cell, RefCell},
    fmt,
    future::Future,
    marker::PhantomData,
    time::Duration,
};

use crate::{
    actor::{
        Actor, ActorContext, ShardServices, cancel_timer_key_on, pipe_to_self_opt_on,
        schedule_interval_on, schedule_once_on, spawn_linked_on,
    },
    id::{ActorId, Incarnation, NodeId, ShardId},
    mailbox::SelfMsgSender,
    refs::LocalRef,
    runtime::{ActorRuntime, Instant, RuntimeHandle},
    timer::{TimerHandle, TimerRegistry},
    trace::TraceContext,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FnLifecycle {
    Continue,
    Stop,
    Passivate,
}

/// Execution context passed to [`FnActor`] closures without introducing a recursive closure
/// type parameter.
pub struct FnContext<'a, M: 'static> {
    actor_id: ActorId,
    incarnation: Incarnation,
    runtime: &'a RuntimeHandle,
    self_msg_tx: &'a Rc<dyn SelfMsgSender<M>>,
    self_local: Option<&'a LocalRef<M>>,
    self_any: Option<&'a Arc<dyn Any + Send + Sync>>,
    timers: Rc<RefCell<TimerRegistry>>,
    trace_context: Option<TraceContext>,
    node_id: NodeId,
    shard_id: ShardId,
    services: &'a ShardServices,
    lifecycle: Cell<FnLifecycle>,
}

impl<M: 'static> fmt::Debug for FnContext<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FnContext")
            .field("actor_id", &self.actor_id)
            .field("incarnation", &self.incarnation)
            .field("node_id", &self.node_id)
            .field("shard_id", &self.shard_id)
            .finish()
    }
}

impl<'a, M: 'static> FnContext<'a, M> {
    fn from_actor_ctx<E, F>(ctx: &'a ActorContext<FnActor<M, E, F>>) -> Self
    where
        E: fmt::Display + 'static,
        F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + 'static,
    {
        Self {
            actor_id: ctx.id(),
            incarnation: ctx.incarnation(),
            runtime: ctx.runtime_handle(),
            self_msg_tx: ctx.self_msg_sender(),
            self_local: ctx.self_local_ref(),
            self_any: ctx.self_any_ref(),
            timers: ctx.timers_handle(),
            trace_context: ctx.trace_context(),
            node_id: ctx.node_id(),
            shard_id: ctx.shard_id(),
            services: ctx.services(),
            lifecycle: Cell::new(FnLifecycle::Continue),
        }
    }

    /// Unique [`ActorId`] of this actor.
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.actor_id
    }

    /// Restart incarnation counter (`0` on first start).
    #[inline]
    pub const fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Cluster [`NodeId`] hosting this shard (`NodeId(0)` for standalone systems).
    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Local [`ShardId`] executing this actor (`ShardId(0)` for single-shard systems).
    #[inline]
    pub const fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    /// Current runtime clock instant.
    #[inline]
    pub fn now(&self) -> Instant {
        self.runtime.now()
    }

    /// Active W3C [`TraceContext`] associated with the current message, if any.
    #[inline]
    pub const fn trace_context(&self) -> Option<TraceContext> {
        self.trace_context
    }

    /// Looks up a shard-local `!Send` service registered on this shard's [`ShardServices`].
    #[inline]
    pub fn service<T: 'static>(&self) -> Option<Rc<T>> {
        self.services.get::<T>()
    }

    /// Returns this actor's shard-local [`LocalRef<M>`] when backed by a `LocalMailbox`.
    #[inline]
    pub fn self_local_ref(&self) -> Option<&LocalRef<M>> {
        self.self_local
    }

    /// Type-erased self-handle hook used by runtime extensions (`self_ref()`).
    #[inline]
    pub fn self_any_ref(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
        self.self_any
    }

    /// Returns this actor's cross-shard [`SharedMailboxTx`](crate::mailbox::SharedMailboxTx)
    /// if it is backed by a `SharedMailbox`.
    #[cfg(feature = "std")]
    #[inline]
    pub fn self_shared_tx(&self) -> Option<crate::mailbox::SharedMailboxTx<M>>
    where
        M: Send,
    {
        self.self_any_ref()?
            .downcast_ref::<crate::mailbox::SharedMailboxTx<M>>()
            .cloned()
    }

    /// Requests graceful actor termination after the current message returns.
    #[inline]
    pub fn stop(&self) {
        self.lifecycle.set(FnLifecycle::Stop);
    }

    /// Requests entity passivation after the current message returns.
    #[inline]
    pub fn passivate(&self) {
        self.lifecycle.set(FnLifecycle::Passivate);
    }

    /// Spawns a shard-local background task linked to this actor's lifecycle.
    pub fn spawn_linked<Fut>(&mut self, future: Fut) -> TimerHandle
    where
        Fut: Future<Output = ()> + 'static,
    {
        spawn_linked_on(self.runtime, &self.timers, future)
    }

    /// Runs `future` concurrently on this shard and pipes its mapped result back to this actor.
    pub fn pipe_to_self<Fut, T, Map>(&mut self, future: Fut, map: Map) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> M + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            self.trace_context,
            future,
            move |v| Some(map(v)),
        )
    }

    /// Runs `future` concurrently on this shard and optionally pipes its mapped result back.
    pub fn pipe_to_self_opt<Fut, T, Map>(&mut self, future: Fut, map: Map) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<M> + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            self.trace_context,
            future,
            map,
        )
    }

    /// Keyed latest-wins variant of [`Self::pipe_to_self`].
    pub fn pipe_to_self_keyed<Fut, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: Fut,
        map: Map,
    ) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> M + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            self.trace_context,
            future,
            move |v| Some(map(v)),
        )
    }

    /// Keyed latest-wins variant of [`Self::pipe_to_self_opt`].
    pub fn pipe_to_self_keyed_opt<Fut, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: Fut,
        map: Map,
    ) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<M> + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            self.trace_context,
            future,
            map,
        )
    }

    /// Schedules a one-shot delayed self-message after `delay`.
    pub fn schedule_once(&mut self, delay: Duration, msg: M) -> TimerHandle {
        schedule_once_on(self.runtime, self.self_msg_tx, &self.timers, None, delay, msg)
    }

    /// Schedules a keyed one-shot delayed self-message, cancelling any previous timer under `key`.
    pub fn schedule_once_keyed(
        &mut self,
        key: impl Into<String>,
        delay: Duration,
        msg: M,
    ) -> TimerHandle {
        schedule_once_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            delay,
            msg,
        )
    }

    /// Schedules a repeating fixed-delay self-message.
    pub fn schedule_interval<Make>(&mut self, interval: Duration, make_msg: Make) -> TimerHandle
    where
        Make: FnMut() -> M + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            interval,
            make_msg,
        )
    }

    /// Schedules a keyed repeating fixed-delay self-message.
    pub fn schedule_interval_keyed<Make>(
        &mut self,
        key: impl Into<String>,
        interval: Duration,
        make_msg: Make,
    ) -> TimerHandle
    where
        Make: FnMut() -> M + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            interval,
            make_msg,
        )
    }

    /// Cancels any keyed timer or keyed piped task registered under `key`.
    pub fn cancel_timer_key(&mut self, key: &str) -> bool {
        cancel_timer_key_on(&self.timers, key)
    }
}

/// Zero-boilerplate actor wrapping a synchronous closure with [`FnContext`] access.
///
/// Ideal for lightweight routers, timers, `ctx.service::<T>()` lookups, and spawning
/// `ctx.pipe_to_self(...)` / `ctx.pipe_blocking(...)` background work without defining a
/// dedicated struct.
pub struct FnActor<M, E, F> {
    handler: F,
    _marker: PhantomData<fn(M) -> Result<(), E>>,
}

impl<M, E, F> fmt::Debug for FnActor<M, E, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FnActor").finish_non_exhaustive()
    }
}

impl<M, E, F> FnActor<M, E, F>
where
    M: 'static,
    E: fmt::Display + 'static,
    F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + 'static,
{
    /// Constructs a [`FnActor`] from `handler`.
    #[inline]
    pub const fn new(handler: F) -> Self {
        Self {
            handler,
            _marker: PhantomData,
        }
    }
}

impl<M, E, F> Actor for FnActor<M, E, F>
where
    M: 'static,
    E: fmt::Display + 'static,
    F: FnMut(M, &mut FnContext<'_, M>) -> Result<(), E> + 'static,
{
    type Msg = M;
    type Error = E;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        let (res, lifecycle) = {
            let mut fctx = FnContext::from_actor_ctx(ctx);
            let res = (self.handler)(msg, &mut fctx);
            (res, fctx.lifecycle.get())
        };
        res?;
        match lifecycle {
            FnLifecycle::Continue => {}
            FnLifecycle::Stop => ctx.stop(),
            FnLifecycle::Passivate => ctx.passivate(),
        }
        Ok(())
    }
}

/// Zero-boxing `!Send` async closure actor for shard-local external I/O gateways.
///
/// Captures shard-local `!Send` handles (such as `Rc<PgPool>`, `glommio-http-client::Client`,
/// `glommio-kafka::Producer`, or `S3ObjectStore`) directly by move with zero heap boxing
/// per message and full mailbox backpressure + OTP supervision.
pub struct AsyncFnActor<M, E, F, Fut> {
    handler: F,
    _marker: PhantomData<fn(M) -> Fut>,
    _err: PhantomData<fn() -> E>,
}

impl<M, E, F, Fut> fmt::Debug for AsyncFnActor<M, E, F, Fut> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFnActor").finish_non_exhaustive()
    }
}

impl<M, E, F, Fut> AsyncFnActor<M, E, F, Fut>
where
    M: 'static,
    E: fmt::Display + 'static,
    Fut: Future<Output = Result<(), E>> + 'static,
    F: FnMut(M) -> Fut + 'static,
{
    /// Constructs an [`AsyncFnActor`] from an async closure `handler`.
    #[inline]
    pub const fn new(handler: F) -> Self {
        Self {
            handler,
            _marker: PhantomData,
            _err: PhantomData,
        }
    }
}

impl<M, E, F, Fut> Actor for AsyncFnActor<M, E, F, Fut>
where
    M: 'static,
    E: fmt::Display + 'static,
    Fut: Future<Output = Result<(), E>> + 'static,
    F: FnMut(M) -> Fut + 'static,
{
    type Msg = M;
    type Error = E;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        (self.handler)(msg).await
    }
}
