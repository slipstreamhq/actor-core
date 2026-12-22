//! Strongly-typed, `Send + Sync + Clone` cross-shard (and cluster-ready) actor
//! references ([`ActorRef<M, T>`] and protocol-adapting [`Recipient<M, T>`]).
//!
//! Parameterized by a zero-sized ambient timer marker `T` (defaulting to
//! [`NoAmbientTimer`]) so runtime adapters (`glommio-actors`, `actors-tokio`,
//! `glommio-metal-runtime`) expose `pub type ActorRef<M> = actor_core::ActorRef<M, RuntimeAmbient>`
//! with zero runtime overhead and full `ask_timeout` / [`TimedActorTarget`] support.

use alloc::boxed::Box;
use core::{
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use crate::{
    error::{AskError, SendError, TrySendError},
    id::{ActorId, WatcherId},
    mailbox::{MailboxMetrics, SharedMailboxTx, SharedSendFuture, SharedWatchCallback, SystemSignal},
    observer::ActorSysStatus,
    refs::{ActorTarget, TimedActorTarget},
    reply::{ReplyChannel, ReplyTo},
    runtime::{AmbientTimer, NoAmbientTimer, ambient_timeout},
    sync_loom::Arc,
    trace::TraceContext,
};

/// Object-safe remote delivery backend for cluster-transparent [`ActorRef`]s.
///
/// Implemented by cluster node adapters (`glommio-actors`, `actors-tokio`, or
/// bare-metal cluster transports) to back remote [`ActorRef::from_remote`] handles.
#[cfg(feature = "cluster")]
pub trait RemoteActorTarget<M>: Send + Sync {
    /// Returns `true` if the remote target or its hosting node is closed/quarantined.
    fn is_closed(&self) -> bool;

    /// Asynchronously delivers `msg` to the remote actor with backpressure.
    fn tell(&self, msg: M) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + '_>>;

    /// Asynchronously delivers `msg` carrying an explicit W3C [`TraceContext`].
    fn tell_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + '_>>;

    /// Non-blockingly attempts to enqueue `msg` for remote delivery.
    fn try_tell(&self, msg: M) -> Result<(), TrySendError<M>>;

    /// Non-blockingly attempts to enqueue `msg` carrying an explicit W3C [`TraceContext`].
    fn try_tell_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Result<(), TrySendError<M>> {
        #[cfg(feature = "std")]
        {
            let _guard = crate::trace::enter_trace_context(trace);
            self.try_tell(msg)
        }
        #[cfg(not(feature = "std"))]
        {
            let _ = trace;
            self.try_tell(msg)
        }
    }

    /// Requests remote entity passivation.
    fn passivate(&self) -> Result<(), SendError<()>>;

    /// Registers a termination watch callback invoked when the remote actor or its
    /// hosting node terminates.
    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId;

    /// Cancels a previously registered remote watch callback.
    fn unwatch(&self, id: WatcherId) -> bool;
}

enum ActorRefInner<M> {
    Local(SharedMailboxTx<M>),
    #[cfg(feature = "cluster")]
    Remote {
        id: ActorId,
        target: Arc<dyn RemoteActorTarget<M>>,
    },
}

impl<M> Clone for ActorRefInner<M> {
    #[inline]
    fn clone(&self) -> Self {
        match self {
            Self::Local(tx) => Self::Local(tx.clone()),
            #[cfg(feature = "cluster")]
            Self::Remote { id, target } => Self::Remote {
                id: *id,
                target: Arc::clone(target),
            },
        }
    }
}

/// Future returned by [`ActorRef::tell`] and [`ActorRef::tell_traced`], resolving
/// with end-to-end bounded backpressure across local shards or remote cluster nodes.
pub struct ActorSendFuture<'a, M> {
    inner: ActorSendFutureInner<'a, M>,
}

enum ActorSendFutureInner<'a, M> {
    Local(SharedSendFuture<'a, M>),
    #[cfg(feature = "cluster")]
    Remote(Pin<Box<dyn Future<Output = Result<(), SendError<M>>> + Send + 'a>>),
}

impl<M> fmt::Debug for ActorSendFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorSendFuture").finish()
    }
}

impl<M> Future for ActorSendFuture<'_, M> {
    type Output = Result<(), SendError<M>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.inner {
            ActorSendFutureInner::Local(fut) => Pin::new(fut).poll(cx),
            #[cfg(feature = "cluster")]
            ActorSendFutureInner::Remote(fut) => fut.as_mut().poll(cx),
        }
    }
}

/// Strongly-typed, location-aware cross-shard actor reference (`Send + Sync + Clone`).
///
/// Works identically across Linux `io_uring` Glommio shards, Tokio `LocalSet`
/// shards, bare-metal UEFI cores, and remote cluster nodes (when `feature = "cluster"`
/// is enabled) with true per-actor bounded backpressure and zero overhead on the
/// local fast path.
pub struct ActorRef<M, T = NoAmbientTimer> {
    inner: ActorRefInner<M>,
    _timer: PhantomData<fn() -> T>,
}

impl<M, T> Clone for ActorRef<M, T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _timer: PhantomData,
        }
    }
}

impl<M, T> fmt::Debug for ActorRef<M, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorRef").field("id", &self.id()).finish()
    }
}

impl<M: Send + 'static, T: 'static> ActorRef<M, T> {
    /// Adapts this reference into a [`Recipient<SubMsg, T>`] that converts incoming
    /// `SubMsg` values into `M` using `adapter` (Akka/Pekko message adapter pattern).
    pub fn recipient<SubMsg, F>(&self, adapter: F) -> Recipient<SubMsg, T>
    where
        SubMsg: Send + 'static,
        F: Fn(SubMsg) -> M + Send + Sync + 'static,
    {
        Recipient {
            inner: Arc::new(AdaptedActorTarget {
                target: self.clone(),
                adapter,
            }),
            _timer: PhantomData,
        }
    }
}

impl<M, T> ActorRef<M, T> {
    /// Wraps a [`SharedMailboxTx<M>`] as a typed [`ActorRef<M, T>`].
    #[inline]
    pub const fn new(tx: SharedMailboxTx<M>) -> Self {
        Self {
            inner: ActorRefInner::Local(tx),
            _timer: PhantomData,
        }
    }

    /// Re-tags this reference with a different zero-sized ambient timer marker `U`.
    #[inline]
    pub fn with_timer<U>(self) -> ActorRef<M, U> {
        ActorRef {
            inner: self.inner,
            _timer: PhantomData,
        }
    }

    /// Wraps a remote cluster delivery backend as a location-transparent [`ActorRef`].
    #[cfg(feature = "cluster")]
    #[inline]
    pub fn from_remote(id: ActorId, target: Arc<dyn RemoteActorTarget<M>>) -> Self {
        Self {
            inner: ActorRefInner::Remote { id, target },
            _timer: PhantomData,
        }
    }

    /// Returns the persistent logical [`ActorId`] of the target actor.
    #[inline]
    pub const fn id(&self) -> ActorId {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.actor_id(),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { id, .. } => *id,
        }
    }

    /// Returns `true` if the target actor's mailbox is closed or draining.
    #[inline]
    pub fn is_closed(&self) -> bool {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.is_closed(),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => target.is_closed(),
        }
    }

    /// Returns a snapshot of the target mailbox's depth and lifetime counters.
    ///
    /// Returns zeroed metrics for remote actors whose mailboxes reside on another node.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.metrics(),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { .. } => MailboxMetrics::default(),
        }
    }

    /// Asynchronously sends `msg` to the target actor with end-to-end bounded backpressure.
    #[inline]
    pub fn tell(&self, msg: M) -> ActorSendFuture<'_, M> {
        match &self.inner {
            ActorRefInner::Local(tx) => ActorSendFuture {
                inner: ActorSendFutureInner::Local(tx.send(msg)),
            },
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => ActorSendFuture {
                inner: ActorSendFutureInner::Remote(target.tell(msg)),
            },
        }
    }

    /// Asynchronously sends `msg` to the target actor carrying an explicit W3C [`TraceContext`].
    #[inline]
    pub fn tell_traced(&self, msg: M, trace: Option<TraceContext>) -> ActorSendFuture<'_, M> {
        match &self.inner {
            ActorRefInner::Local(tx) => ActorSendFuture {
                inner: ActorSendFutureInner::Local(tx.send_traced(msg, trace)),
            },
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => ActorSendFuture {
                inner: ActorSendFutureInner::Remote(target.tell_traced(msg, trace)),
            },
        }
    }

    /// Non-blockingly attempts to enqueue `msg`, applying the mailbox's configured overflow policy.
    #[inline]
    pub fn try_tell(&self, msg: M) -> Result<(), TrySendError<M>> {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.try_send(msg),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => target.try_tell(msg),
        }
    }

    /// Non-blockingly attempts to enqueue `msg` carrying an explicit W3C [`TraceContext`].
    #[inline]
    pub fn try_tell_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Result<(), TrySendError<M>> {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.try_send_traced(msg, trace),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => target.try_tell_traced(msg, trace),
        }
    }

    /// Sends a typed request carrying an explicit W3C [`TraceContext`] and awaits its reply.
    pub async fn ask_traced<R: Send + 'static>(
        &self,
        trace: Option<TraceContext>,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        let (reply, rx) = ReplyTo::channel();
        self.tell_traced(make_msg(reply), trace)
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Queues an out-of-band Erlang `sys:get_status` probe onto a local/cross-shard actor's
    /// priority control lane (returns `false` for closed or remote actors).
    #[inline]
    pub fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.request_sys_status(reply),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { .. } => false,
        }
    }

    /// Queries this actor's live [`ActorSysStatus`] (`sys:get_status` analogue) over its
    /// priority control lane, succeeding even when the user mailbox is full.
    pub async fn sys_status(&self) -> Result<ActorSysStatus, AskError> {
        let (reply, rx) = ReplyTo::channel();
        if !self.request_sys_status(reply) {
            return Err(AskError::Closed);
        }
        rx.await
    }

    /// Sends a typed request and awaits its reply across the same shard, across cores,
    /// or across cluster nodes.
    pub async fn ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        self.ask_with::<ReplyTo<R>>(make_msg).await
    }

    /// Sends a request using any [`ReplyChannel`] implementation.
    pub async fn ask_with<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(make_msg(reply))
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Non-blockingly enqueues a typed request and awaits its reply if space was available.
    pub async fn try_ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        let (reply, rx) = ReplyTo::channel();
        match self.try_tell(make_msg(reply)) {
            Ok(()) => rx.await,
            Err(TrySendError::Full(_)) => Err(AskError::Full),
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => Err(AskError::Closed),
        }
    }

    /// Sends a high-priority [`SystemSignal::Stop`] (graceful stop after current message).
    #[inline]
    pub fn stop(&self) -> Result<(), SendError<()>> {
        self.send_system(SystemSignal::Stop)
            .map_err(|_| SendError::Closed(()))
    }

    /// Marks the mailbox draining and requests a graceful stop after queued messages finish.
    #[inline]
    pub fn drain_and_stop(&self) -> Result<(), SendError<()>> {
        self.send_system(SystemSignal::DrainAndStop)
            .map_err(|_| SendError::Closed(()))
    }

    /// Requests entity passivation: drains already-queued user messages then stops as passivated.
    #[inline]
    pub fn passivate(&self) -> Result<(), SendError<()>> {
        match &self.inner {
            ActorRefInner::Local(tx) => tx
                .send_system(SystemSignal::Passivate)
                .map_err(|_| SendError::Closed(())),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => target.passivate(),
        }
    }

    /// Sends a high-priority [`SystemSignal::Kill`] (immediate termination, bypasses restart).
    #[inline]
    pub fn kill(&self) -> Result<(), SendError<()>> {
        self.send_system(SystemSignal::Kill)
            .map_err(|_| SendError::Closed(()))
    }

    /// Enqueues a raw [`SystemSignal`] onto the actor's priority control lane.
    #[inline]
    pub fn send_system(&self, signal: SystemSignal) -> Result<(), SystemSignal> {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.send_system(signal),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { .. } => Err(signal),
        }
    }

    /// Registers a cross-core (or remote-cluster) watcher callback invoked once when
    /// this actor terminates (or immediately if the actor has already terminated or
    /// its hosting node is quarantined).
    #[inline]
    pub fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.watch(callback),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => target.watch_with(callback),
        }
    }

    /// Cancels a previously registered watcher subscription.
    #[inline]
    pub fn unwatch(&self, id: WatcherId) -> bool {
        match &self.inner {
            ActorRefInner::Local(tx) => tx.unwatch(id),
            #[cfg(feature = "cluster")]
            ActorRefInner::Remote { target, .. } => target.unwatch(id),
        }
    }
}

impl<M, T: AmbientTimer> ActorRef<M, T> {
    /// Sends a typed request with a whole-operation runtime timer deadline covering
    /// both backpressure waiting and waiting for the actor's reply.
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        ambient_timeout::<T, _>(duration, self.ask(make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }
}

trait RecipientTarget<SubMsg>: Send + Sync {
    fn id(&self) -> ActorId;
    fn is_closed(&self) -> bool;
    fn metrics(&self) -> MailboxMetrics;
    fn try_tell(&self, msg: SubMsg) -> Result<(), TrySendError<()>>;
    fn tell(&self, msg: SubMsg) -> Pin<Box<dyn Future<Output = Result<(), SendError<()>>> + Send>>;
    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId;
    fn unwatch(&self, id: WatcherId) -> bool;
}

struct AdaptedActorTarget<M, F, T> {
    target: ActorRef<M, T>,
    adapter: F,
}

impl<SubMsg, M, F, T> RecipientTarget<SubMsg> for AdaptedActorTarget<M, F, T>
where
    SubMsg: Send + 'static,
    M: Send + 'static,
    F: Fn(SubMsg) -> M + Send + Sync + 'static,
    T: 'static,
{
    fn id(&self) -> ActorId {
        self.target.id()
    }

    fn is_closed(&self) -> bool {
        self.target.is_closed()
    }

    fn metrics(&self) -> MailboxMetrics {
        self.target.metrics()
    }

    fn try_tell(&self, msg: SubMsg) -> Result<(), TrySendError<()>> {
        let mapped = (self.adapter)(msg);
        self.target.try_tell(mapped).map_err(|err| match err {
            TrySendError::Full(_) => TrySendError::Full(()),
            TrySendError::Closed(_) => TrySendError::Closed(()),
            TrySendError::Unavailable => TrySendError::Unavailable,
        })
    }

    fn tell(&self, msg: SubMsg) -> Pin<Box<dyn Future<Output = Result<(), SendError<()>>> + Send>> {
        let target = self.target.clone();
        let mapped = (self.adapter)(msg);
        Box::pin(async move {
            target.tell(mapped).await.map_err(|err| match err {
                SendError::Closed(_) => SendError::Closed(()),
                SendError::Unavailable => SendError::Unavailable,
            })
        })
    }

    fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId {
        self.target.watch_with(callback)
    }

    fn unwatch(&self, id: WatcherId) -> bool {
        self.target.unwatch(id)
    }
}

/// Protocol-narrowing, cross-shard (and cluster-ready) message sink (`Send + Sync + Clone`).
///
/// Decouples callers from the target actor's full protocol enum and lets callers
/// hold homogeneous collections (`Vec<Recipient<Event>>`) pointing to different
/// actor types across any shard or remote node without boxing messages in target
/// mailboxes.
pub struct Recipient<M, T = NoAmbientTimer> {
    inner: Arc<dyn RecipientTarget<M>>,
    _timer: PhantomData<fn() -> T>,
}

impl<M, T> Clone for Recipient<M, T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            _timer: PhantomData,
        }
    }
}

impl<M, T> fmt::Debug for Recipient<M, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Recipient")
            .field("id", &self.inner.id())
            .finish()
    }
}

impl<M: Send + 'static, T: 'static> From<ActorRef<M, T>> for Recipient<M, T> {
    fn from(actor_ref: ActorRef<M, T>) -> Self {
        actor_ref.recipient(|m| m)
    }
}

impl<M: Send + 'static, T> Recipient<M, T> {
    /// Re-tags this recipient with a different zero-sized ambient timer marker `U`.
    #[inline]
    pub fn with_timer<U>(self) -> Recipient<M, U> {
        Recipient {
            inner: self.inner,
            _timer: PhantomData,
        }
    }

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

    /// Asynchronously delivers `msg` through the adapter with end-to-end backpressure.
    pub async fn tell(&self, msg: M) -> Result<(), SendError<()>> {
        self.inner.tell(msg).await
    }

    /// Sends a typed request through the adapter and awaits the reply.
    pub async fn ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        let (reply, rx) = ReplyTo::channel();
        self.tell(make_msg(reply))
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    /// Non-blockingly enqueues a typed request through the adapter and awaits its reply if space
    /// was available.
    pub async fn try_ask<R: Send + 'static>(
        &self,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        let (reply, rx) = ReplyTo::channel();
        match self.try_tell(make_msg(reply)) {
            Ok(()) => rx.await,
            Err(TrySendError::Full(())) => Err(AskError::Full),
            Err(TrySendError::Closed(()) | TrySendError::Unavailable) => Err(AskError::Closed),
        }
    }

    /// Registers a cross-core watcher callback invoked when the underlying actor terminates
    /// (or immediately if already terminated).
    #[inline]
    pub fn watch_with(&self, callback: SharedWatchCallback) -> WatcherId {
        self.inner.watch_with(callback)
    }

    /// Cancels a previously registered watcher subscription on the underlying actor.
    #[inline]
    pub fn unwatch(&self, id: WatcherId) -> bool {
        self.inner.unwatch(id)
    }
}

impl<M: Send + 'static, T: AmbientTimer> Recipient<M, T> {
    /// Sends a typed request through the adapter with a whole-operation runtime deadline.
    pub async fn ask_timeout<R: Send + 'static>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(ReplyTo<R>) -> M,
    ) -> Result<R, AskError> {
        ambient_timeout::<T, _>(duration, self.ask(make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }
}

impl<M, T> ActorTarget<M> for ActorRef<M, T> {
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
        self.ask_with(make_msg)
    }

    async fn try_ask_msg<C: ReplyChannel>(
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
}

impl<M, T: AmbientTimer> TimedActorTarget<M> for ActorRef<M, T> {
    async fn ask_msg_timeout<C: ReplyChannel>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        ambient_timeout::<T, _>(duration, self.ask_with(make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }
}

impl<M: Send + 'static, T> ActorTarget<M> for Recipient<M, T> {
    type TellErrorPayload = ();

    #[inline]
    fn tell_msg(&self, msg: M) -> impl Future<Output = Result<(), SendError<()>>> {
        self.tell(msg)
    }

    #[inline]
    fn try_tell_msg(&self, msg: M) -> Result<(), TrySendError<()>> {
        self.try_tell(msg)
    }

    async fn ask_msg<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(make_msg(reply))
            .await
            .map_err(|_| AskError::Closed)?;
        rx.await
    }

    async fn try_ask_msg<C: ReplyChannel>(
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
}

impl<M: Send + 'static, T: AmbientTimer> TimedActorTarget<M> for Recipient<M, T> {
    async fn ask_msg_timeout<C: ReplyChannel>(
        &self,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, AskError> {
        ambient_timeout::<T, _>(duration, self.ask_msg(make_msg))
            .await
            .unwrap_or(Err(AskError::TimedOut(duration)))
    }
}

#[cfg(feature = "stream")]
impl<M: Send + 'static, T: 'static> crate::stream::StageChannel<M> for ActorRef<M, T> {
    #[inline]
    fn send_stage(&self, msg: M) -> impl Future<Output = Result<(), SendError<M>>> {
        self.tell(msg)
    }

    #[inline]
    fn try_send_stage(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.try_tell(msg)
    }

    #[inline]
    fn stop_stage(&self) {
        let _ = self.stop();
    }
}
