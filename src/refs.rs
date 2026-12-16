//! Strongly-typed intra-core actor references (`LocalRef<M>` and `LocalRecipient<M>`).

use alloc::{boxed::Box, rc::Rc};
use core::{fmt, future::Future, pin::Pin, time::Duration};

use crate::{
    error::{AskError, SendError, ShardError, TrySendError},
    id::{ActorId, WatcherId},
    mailbox::{
        LocalMailboxTx, LocalSendFuture, MailboxMetrics, SelfMsgSender, SystemSignal,
        TrackedMailbox, local::LocalWatchCallback,
    },
    observer::ActorSysStatus,
    reply::{ReplyChannel, ReplyTo},
    runtime::{ActorRuntime, timeout},
    trace::TraceContext,
};

/// Zero-atomic, intra-core actor reference (`!Send + Clone`).
///
/// Allows sending `!Send` messages (`Rc`, local buffers, thread-local handles)
/// directly into an actor's dual-lane mailbox on the current shard.
pub struct LocalRef<M> {
    tx: LocalMailboxTx<M>,
}

impl<M> Clone for LocalRef<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<M> fmt::Debug for LocalRef<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRef")
            .field("id", &self.tx.actor_id())
            .finish()
    }
}

impl<M: 'static> LocalRef<M> {
    /// Adapts this reference into a [`LocalRecipient<SubMsg>`] that maps incoming
    /// `SubMsg` values into `M` using `adapter`.
    pub fn recipient<SubMsg, F>(&self, adapter: F) -> LocalRecipient<SubMsg>
    where
        SubMsg: 'static,
        F: Fn(SubMsg) -> M + 'static,
    {
        LocalRecipient {
            inner: Rc::new(AdaptedLocalTarget {
                tx: self.tx.clone(),
                adapter,
            }),
        }
    }
}

impl<M> LocalRef<M> {
    /// Wraps a [`LocalMailboxTx<M>`] as a typed [`LocalRef<M>`].
    #[inline]
    pub const fn new(tx: LocalMailboxTx<M>) -> Self {
        Self { tx }
    }

    /// Returns the persistent logical [`ActorId`] of the target actor.
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.tx.actor_id()
    }

    /// Returns `true` if the target actor is closed or draining.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    /// Returns a snapshot of the target mailbox's depth and counters.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        self.tx.metrics()
    }

    /// Asynchronously sends `msg` to the actor, waiting if the bounded mailbox is full.
    #[inline]
    pub fn tell(&self, msg: M) -> LocalSendFuture<'_, M> {
        self.tx.send(msg)
    }

    /// Asynchronously sends `msg` carrying an explicit W3C [`TraceContext`].
    #[inline]
    pub fn tell_traced(&self, msg: M, trace: Option<TraceContext>) -> LocalSendFuture<'_, M> {
        self.tx.send_traced(msg, trace)
    }

    /// Non-blockingly attempts to enqueue `msg`, applying the mailbox's configured overflow policy.
    #[inline]
    pub fn try_tell(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.tx.try_send(msg)
    }

    /// Non-blockingly attempts to enqueue `msg` carrying an explicit W3C [`TraceContext`].
    #[inline]
    pub fn try_tell_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Result<(), TrySendError<M>> {
        self.tx.try_send_traced(msg, trace)
    }

    /// Sends a request with an explicit W3C [`TraceContext`] and awaits the typed reply.
    pub async fn ask_traced<C: ReplyChannel>(
        &self,
        trace: Option<TraceContext>,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell_traced(make_msg(reply), trace)
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Sends an out-of-band Erlang `sys:get_status` inspection probe on the actor's priority lane.
    ///
    /// Works in pure `#![no_std]` using an explicit [`ReplyTo<ActorSysStatus>`].
    #[inline]
    pub fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        self.tx.request_sys_status(reply)
    }

    /// Queries this actor's live [`ActorSysStatus`] (`sys:get_status` analogue) over its priority
    /// control lane, succeeding even when the user mailbox is full.
    #[cfg(feature = "std")]
    pub async fn sys_status(&self) -> Result<ActorSysStatus, AskError> {
        let (reply, rx) = ReplyTo::channel();
        if !self.tx.request_sys_status(reply) {
            return Err(AskError::Closed);
        }
        rx.await
    }

    /// Sends a request and awaits the typed reply.
    ///
    /// Works seamlessly with both [`LocalReplyTo<R>`](crate::reply::LocalReplyTo)
    /// and [`ReplyTo<R>`](crate::reply::ReplyTo) via [`ReplyChannel`].
    pub async fn ask<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(make_msg(reply))
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Sends a request with a whole-operation deadline covering both mailbox
    /// backpressure wait and waiting for the actor's reply.
    pub async fn ask_timeout<R: ActorRuntime, C: ReplyChannel>(
        &self,
        runtime: &R,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        match timeout(runtime, duration, self.ask(make_msg)).await {
            Ok(res) => res,
            Err(dur) => Err(AskError::TimedOut(dur)),
        }
    }

    /// Non-blockingly enqueues a request and awaits its reply if space was available.
    pub async fn try_ask<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        match self.try_tell(make_msg(reply)) {
            Ok(()) => rx.await,
            Err(TrySendError::Full(_)) => Err(AskError::Full),
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => Err(AskError::Closed),
        }
    }

    /// Sends a high-priority [`SystemSignal::Stop`] (graceful stop after current message).
    #[inline]
    pub fn stop(&self) -> Result<(), SendError<()>> {
        self.tx
            .send_system(SystemSignal::Stop)
            .map_err(|_| SendError::Closed(()))
    }

    /// Marks the mailbox draining and requests a graceful stop after queued user messages finish.
    #[inline]
    pub fn drain_and_stop(&self) -> Result<(), SendError<()>> {
        self.tx
            .send_system(SystemSignal::DrainAndStop)
            .map_err(|_| SendError::Closed(()))
    }

    /// Requests entity passivation: drains already-queued user messages and stops with `Passivated`.
    #[inline]
    pub fn passivate(&self) -> Result<(), SendError<()>> {
        self.tx
            .send_system(SystemSignal::Passivate)
            .map_err(|_| SendError::Closed(()))
    }

    /// Sends a high-priority [`SystemSignal::Kill`] (immediate termination, bypasses supervision).
    #[inline]
    pub fn kill(&self) -> Result<(), SendError<()>> {
        self.tx
            .send_system(SystemSignal::Kill)
            .map_err(|_| SendError::Closed(()))
    }

    /// Enqueues a raw [`SystemSignal`] onto the actor's priority control lane.
    #[inline]
    pub fn send_system(&self, signal: SystemSignal) -> Result<(), SystemSignal> {
        self.tx.send_system(signal)
    }

    /// Registers a watcher callback invoked when this actor terminates (or immediately if dead).
    #[inline]
    pub fn watch_with(&self, callback: LocalWatchCallback) -> WatcherId {
        self.tx.watch(callback)
    }

    /// Returns a type-erased [`TrackedMailbox`] handle backed by this actor's mailbox
    /// with zero additional heap allocation.
    #[inline]
    pub fn tracked_handle(&self) -> Rc<dyn TrackedMailbox>
    where
        M: 'static,
    {
        self.tx.tracked_handle()
    }

    /// Cancels a previously registered watcher subscription.
    #[inline]
    pub fn unwatch(&self, id: WatcherId) -> bool {
        self.tx.unwatch(id)
    }
}

impl<M: 'static> SelfMsgSender<M> for LocalRef<M> {
    fn send_self(&self, msg: M) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>>>> {
        self.tx.send_self(msg)
    }

    fn send_self_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>>>> {
        self.tx.send_self_traced(msg, trace)
    }
}

trait LocalRecipientTarget<SubMsg> {
    fn id(&self) -> ActorId;
    fn is_closed(&self) -> bool;
    fn metrics(&self) -> MailboxMetrics;
    fn try_tell(&self, msg: SubMsg) -> Result<(), TrySendError<()>>;
    fn tell(&self, msg: SubMsg) -> Pin<Box<dyn Future<Output = Result<(), SendError<()>>>>>;
    fn watch_with(&self, callback: LocalWatchCallback) -> WatcherId;
    fn unwatch(&self, id: WatcherId) -> bool;
}

struct AdaptedLocalTarget<M, F> {
    tx: LocalMailboxTx<M>,
    adapter: F,
}

impl<SubMsg, M, F> LocalRecipientTarget<SubMsg> for AdaptedLocalTarget<M, F>
where
    M: 'static,
    F: Fn(SubMsg) -> M + 'static,
{
    fn id(&self) -> ActorId {
        self.tx.actor_id()
    }

    fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    fn metrics(&self) -> MailboxMetrics {
        self.tx.metrics()
    }

    fn try_tell(&self, msg: SubMsg) -> Result<(), TrySendError<()>> {
        let mapped = (self.adapter)(msg);
        self.tx.try_send(mapped).map_err(|err| match err {
            TrySendError::Full(_) => TrySendError::Full(()),
            TrySendError::Closed(_) => TrySendError::Closed(()),
            TrySendError::Unavailable => TrySendError::Unavailable,
        })
    }

    fn tell(&self, msg: SubMsg) -> Pin<Box<dyn Future<Output = Result<(), SendError<()>>>>> {
        let tx = self.tx.clone();
        let mapped = (self.adapter)(msg);
        Box::pin(async move {
            tx.send(mapped).await.map_err(|err| match err {
                SendError::Closed(_) => SendError::Closed(()),
                SendError::Unavailable => SendError::Unavailable,
            })
        })
    }

    fn watch_with(&self, callback: LocalWatchCallback) -> WatcherId {
        self.tx.watch(callback)
    }

    fn unwatch(&self, id: WatcherId) -> bool {
        self.tx.unwatch(id)
    }
}

/// Protocol-narrowing, intra-core message sink (`!Send + Clone`).
///
/// Allows decoupling senders from the target actor's full protocol enum without
/// adding boxing to the target actor's mailbox (Akka/Pekko message adapter pattern).
pub struct LocalRecipient<M> {
    inner: Rc<dyn LocalRecipientTarget<M>>,
}

impl<M> Clone for LocalRecipient<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<M> fmt::Debug for LocalRecipient<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRecipient")
            .field("id", &self.inner.id())
            .finish()
    }
}

impl<M: 'static> From<LocalRef<M>> for LocalRecipient<M> {
    fn from(local_ref: LocalRef<M>) -> Self {
        local_ref.recipient(|m| m)
    }
}

impl<M> LocalRecipient<M> {
    /// Returns the persistent logical [`ActorId`] of the underlying target actor.
    #[inline]
    pub fn id(&self) -> ActorId {
        self.inner.id()
    }

    /// Returns `true` if the underlying target mailbox is closed or draining.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Returns a point-in-time [`MailboxMetrics`] snapshot for the underlying actor.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        self.inner.metrics()
    }

    /// Non-blockingly delivers `msg` through the adapter.
    #[inline]
    pub fn try_tell(&self, msg: M) -> Result<(), TrySendError<()>> {
        self.inner.try_tell(msg)
    }

    /// Asynchronously delivers `msg` through the adapter with bounded backpressure.
    pub async fn tell(&self, msg: M) -> Result<(), SendError<()>> {
        self.inner.tell(msg).await
    }

    /// Sends a request through the adapter and awaits the typed reply.
    pub async fn ask<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(make_msg(reply))
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Non-blockingly enqueues a request through the adapter and awaits its reply if space
    /// was available.
    pub async fn try_ask<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        match self.try_tell(make_msg(reply)) {
            Ok(()) => rx.await,
            Err(TrySendError::Full(())) => Err(AskError::Full),
            Err(TrySendError::Closed(()) | TrySendError::Unavailable) => Err(AskError::Closed),
        }
    }

    /// Sends a request through the adapter with a whole-operation deadline.
    pub async fn ask_timeout<R: ActorRuntime, C: ReplyChannel>(
        &self,
        runtime: &R,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        match timeout(runtime, duration, self.ask(make_msg)).await {
            Ok(res) => res,
            Err(dur) => Err(AskError::TimedOut(dur)),
        }
    }

    /// Registers a watcher callback invoked when the underlying actor terminates
    /// (or immediately if already terminated).
    #[inline]
    pub fn watch_with(&self, callback: LocalWatchCallback) -> WatcherId {
        self.inner.watch_with(callback)
    }

    /// Cancels a previously registered watcher subscription on the underlying actor.
    #[inline]
    pub fn unwatch(&self, id: WatcherId) -> bool {
        self.inner.unwatch(id)
    }
}

/// Transport-agnostic send/ask interface implemented by actor references and
/// protocol-adapting recipients (`LocalRef<M>`, `LocalRecipient<M>`, and runtime
/// `ActorRef<M>` / `Recipient<M>`).
///
/// Generated typed protocol client traits from `#[actor_protocol]` blanket-implement
/// over every `T: ActorTarget<Msg>`, allowing identical ergonomic calls across
/// single-shard, multi-shard, and runtime-specific handles.
pub trait ActorTarget<M> {
    /// Payload returned inside [`SendError`] / [`TrySendError`] on tell failure
    /// (`M` for direct refs, `()` for protocol-adapting recipients).
    type TellErrorPayload;

    /// Asynchronously sends `msg` with bounded mailbox backpressure.
    fn tell_msg(
        &self,
        msg: M,
    ) -> impl Future<Output = Result<(), SendError<Self::TellErrorPayload>>>;

    /// Non-blockingly attempts to enqueue `msg`.
    fn try_tell_msg(&self, msg: M) -> Result<(), TrySendError<Self::TellErrorPayload>>;

    /// Sends a request constructed with a [`ReplyChannel`] and awaits its reply.
    fn ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>>;

    /// Non-blockingly enqueues a request constructed with a [`ReplyChannel`] and awaits its reply.
    fn try_ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>>;
}

/// Timeout-capable extension of [`ActorTarget<M>`] implemented by runtime actor handles
/// (`ActorRef<M>`, `Recipient<M>`) that carry an ambient runtime timer.
pub trait TimedActorTarget<M>: ActorTarget<M> {
    /// Sends a request with a whole-operation deadline covering mailbox backpressure
    /// and waiting for the actor's reply.
    fn ask_msg_timeout<C: ReplyChannel>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>>;
}

/// Transport-agnostic entity-sharded send/ask interface implemented by
/// [`LocalShardRegion`](crate::sharding::LocalShardRegion) and runtime
/// `ShardRegion` / `ClusteredShardRegion` handles.
pub trait RegionTarget<Id, M> {
    /// Asynchronously delivers `msg` to entity `id` with bounded backpressure.
    fn tell_entity(&self, id: Id, msg: M) -> impl Future<Output = Result<(), ShardError<M>>>;

    /// Non-blockingly attempts to deliver `msg` to entity `id`.
    fn try_tell_entity(&self, id: Id, msg: M) -> impl Future<Output = Result<(), ShardError<M>>>;

    /// Sends a typed request to entity `id` and awaits its reply.
    fn ask_entity<C: ReplyChannel>(
        &self,
        id: Id,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>>;
}

/// Timeout-capable extension of [`RegionTarget<Id, M>`] implemented by shard regions
/// that carry a runtime timer.
pub trait TimedRegionTarget<Id, M>: RegionTarget<Id, M> {
    /// Sends a typed request to entity `id` with a whole-operation deadline.
    fn ask_entity_timeout<C: ReplyChannel>(
        &self,
        id: Id,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>>;
}

impl<M> ActorTarget<M> for LocalRef<M> {
    type TellErrorPayload = M;

    #[inline]
    fn tell_msg(&self, msg: M) -> impl Future<Output = Result<(), SendError<M>>> {
        self.tell(msg)
    }

    #[inline]
    fn try_tell_msg(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.try_tell(msg)
    }

    #[inline]
    fn ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>> {
        self.ask(make_msg)
    }

    #[inline]
    fn try_ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>> {
        self.try_ask(make_msg)
    }
}

impl<M> ActorTarget<M> for LocalRecipient<M> {
    type TellErrorPayload = ();

    #[inline]
    fn tell_msg(&self, msg: M) -> impl Future<Output = Result<(), SendError<()>>> {
        self.tell(msg)
    }

    #[inline]
    fn try_tell_msg(&self, msg: M) -> Result<(), TrySendError<()>> {
        self.try_tell(msg)
    }

    #[inline]
    fn ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>> {
        self.ask(make_msg)
    }

    #[inline]
    fn try_ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> impl Future<Output = Result<C::Output, AskError>> {
        self.try_ask(make_msg)
    }
}

