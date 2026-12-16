//! First-class dual-lane, lazy-allocating mailbox abstractions.
//!
//! Every actor mailbox separates:
//! 1. **System lane** ([`SystemSignal`]): Always drained before user messages and
//!    never blocked by a full user queue.
//! 2. **User lane** (`M`): Lazily allocates heap storage (`0` bytes until the first
//!    message arrives) while enforcing logical capacity bounds and backpressure.

pub mod local;
#[cfg(feature = "std")]
pub mod shared;

use alloc::{boxed::Box, collections::VecDeque, rc::Rc, sync::Arc, vec::Vec};
use core::{future::Future, pin::Pin};

use crate::{
    error::{DeadLetterEvent, ExitReason, SendError},
    id::{ActorId, Incarnation},
    observer::ActorSysStatus,
    reply::ReplyTo,
    trace::TraceContext,
};

pub use local::{
    LocalKillFuture, LocalMailboxRx, LocalMailboxTx, LocalRecvFuture, LocalRecvIntoMutFuture,
    LocalRecvSystemFuture, LocalRecvTracedFuture, LocalSendFuture, local_mailbox,
    local_mailbox_with_dead_letters, local_priority_mailbox,
};
#[cfg(feature = "std")]
pub use shared::{
    SharedKillFuture, SharedMailboxRx, SharedMailboxTx, SharedRecvFuture, SharedRecvIntoMutFuture,
    SharedRecvSystemFuture, SharedRecvTracedFuture, SharedRecvTracedMutFuture, SharedSendFuture,
    SharedWatchCallback, shared_mailbox, shared_mailbox_with_dead_letters, shared_priority_mailbox,
};

/// Priority lane assigned to a user message in a prioritized mailbox.
///
/// `High` messages are dequeued before `Normal` messages, and `Normal` before `Low`.
/// Under [`OverflowPolicy::DropOldest`], lower-priority lanes are evicted first so
/// bulk `Low`-priority traffic can never drop `Normal` or `High` messages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MessagePriority {
    /// Background/bulk messages; dequeued last and evicted first under `DropOldest`.
    Low,
    /// Default message priority.
    #[default]
    Normal,
    /// Urgent control/cancellation/heartbeat user messages; dequeued ahead of `Normal` and `Low`.
    High,
}

/// Intra-core dead-letter observability hook invoked outside mailbox borrows.
pub type DeadLetterHook = Rc<dyn Fn(DeadLetterEvent)>;

/// Thread-safe dead-letter observability hook for cross-shard mailboxes.
pub type SendDeadLetterHook = Arc<dyn Fn(DeadLetterEvent) + Send + Sync>;

/// Overflow behavior for non-blocking `try_tell` sends when a bounded user mailbox is full.
///
/// Async `tell().await` always applies backpressure by waiting for capacity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OverflowPolicy {
    /// Reject the incoming message with [`TrySendError::Full`](crate::error::TrySendError::Full).
    #[default]
    Reject,
    /// Evict the oldest queued user message to make room for the newest message.
    /// System signals are never evicted.
    DropOldest,
}

/// Configuration for an actor's mailbox and cooperative batching.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MailboxConfig {
    /// Logical maximum number of queued user messages (clamped to at least `1`).
    pub capacity: usize,
    /// Overflow behavior applied on non-blocking `try_tell`.
    pub overflow: OverflowPolicy,
    /// Maximum user messages processed per cooperative slice before yielding.
    pub batch_size: usize,
    /// Optional allocation capacity threshold above which an empty user queue
    /// shrinks back to reclaim memory for bursty-then-idle entity actors.
    pub shrink_threshold: Option<usize>,
    /// Maximum number of messages held in an actor's [`StashBuffer`].
    pub stash_capacity: usize,
}

impl Default for MailboxConfig {
    fn default() -> Self {
        Self {
            capacity: 256,
            overflow: OverflowPolicy::Reject,
            batch_size: 32,
            shrink_threshold: Some(128),
            stash_capacity: 128,
        }
    }
}

impl MailboxConfig {
    /// Creates a bounded mailbox configuration with the given user-lane capacity.
    #[inline]
    pub fn bounded(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            ..Self::default()
        }
    }

    /// Sets the overflow policy used for non-blocking `try_tell`.
    #[inline]
    pub const fn with_overflow(mut self, overflow: OverflowPolicy) -> Self {
        self.overflow = overflow;
        self
    }

    /// Sets the maximum user messages processed per cooperative slice.
    #[inline]
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Configures optional idle queue shrinking for high-density entity actors.
    #[inline]
    pub const fn with_shrink_threshold(mut self, threshold: Option<usize>) -> Self {
        self.shrink_threshold = threshold;
        self
    }

    /// Sets the maximum capacity of the actor's [`StashBuffer`].
    #[inline]
    pub const fn with_stash_capacity(mut self, stash_capacity: usize) -> Self {
        self.stash_capacity = stash_capacity;
        self
    }

    /// Effective logical capacity (always `>= 1`).
    #[inline]
    pub fn effective_capacity(&self) -> usize {
        self.capacity.max(1)
    }

    /// Effective cooperative batch size (always `>= 1`).
    #[inline]
    pub fn effective_batch_size(&self) -> usize {
        self.batch_size.max(1)
    }
}

/// Point-in-time snapshot of mailbox depth and lifetime counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MailboxMetrics {
    /// Current number of queued user messages.
    pub user_len: usize,
    /// Current number of queued system signals.
    pub system_len: usize,
    /// Configured logical user-lane capacity.
    pub capacity: usize,
    /// Cumulative user messages accepted into this mailbox.
    pub enqueued_total: u64,
    /// Cumulative user messages evicted under [`OverflowPolicy::DropOldest`].
    pub dropped_total: u64,
    /// Peak observed user-lane queue length.
    pub high_water_mark: usize,
}

/// Notification emitted to watchers when a monitored actor terminates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DownEvent {
    /// Logical identifier of the terminated actor.
    pub actor_id: ActorId,
    /// Final incarnation of the actor at termination.
    pub incarnation: Incarnation,
    /// Reason the actor stopped or crashed.
    pub reason: ExitReason,
}

/// High-priority out-of-band control signals delivered ahead of user messages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SystemSignal {
    /// Stop gracefully right after the current message completes.
    Stop,
    /// Stop accepting new user messages, process already-queued messages, then stop normally.
    DrainAndStop,
    /// Stop accepting new user messages, process already-queued messages, then stop as passivated.
    Passivate,
    /// Terminate immediately without restarting, reporting [`ExitReason::Killed`].
    Kill,
    /// A watched actor has terminated.
    Down(DownEvent),
    /// A bidirectionally linked peer has terminated (triggers failure unless `trap_exit` is enabled).
    Exit(DownEvent),
    /// Out-of-band Erlang `sys:get_status` inspection probe queued on the priority control lane.
    Inspect,
    /// Out-of-band adapter-internal timer wake carrying a monotonic epoch token.
    Timer(u64),
}

/// Next item dequeued from a dual-lane mailbox.
#[derive(Debug)]
pub enum MailboxItem<M> {
    /// High-priority control signal.
    System(SystemSignal),
    /// User-defined protocol message.
    User(M),
}

/// Compact item returned by hot-path exclusive-borrow mailbox receive methods.
///
/// Cold [`SystemSignal`] variants and attached W3C [`TraceContext`] payloads are boxed so
/// untraced user-message delivery stays compact (`size_of::<M>() + tag`, fitting in CPU
/// registers for small message types instead of copying full system/trace structs).
#[derive(Debug)]
pub enum MailboxRecvItem<M> {
    /// User-defined protocol message with no attached [`TraceContext`].
    User(M),
    /// User-defined protocol message carrying an attached W3C [`TraceContext`].
    UserTraced(Box<(M, TraceContext)>),
    /// High-priority control signal.
    System(Box<SystemSignal>),
    /// Mailbox is closed or finished draining (returned by async receive methods).
    Closed,
}

#[derive(Debug, Default)]
struct StashTraces {
    stashed: VecDeque<Option<TraceContext>>,
    replay: VecDeque<Option<TraceContext>>,
}

/// Bounded FIFO buffer for temporarily stashing messages during state transitions
/// (for example, while an entity actor loads its initial state before becoming active).
///
/// Allocates lazily (`0` bytes until the first message is stashed).
#[derive(Debug)]
pub struct StashBuffer<M> {
    capacity: usize,
    stashed: VecDeque<M>,
    replay: VecDeque<M>,
    traces: Option<Box<StashTraces>>,
}

impl<M> StashBuffer<M> {
    /// Creates an empty, lazy-allocating stash buffer with the given logical limit.
    #[inline]
    pub const fn new(capacity: usize) -> Self {
        Self {
            capacity,
            stashed: VecDeque::new(),
            replay: VecDeque::new(),
            traces: None,
        }
    }

    /// Stashes `msg` for later replay via [`Self::unstash_all`].
    ///
    /// Returns `Err(msg)` if the stash has reached its configured capacity.
    #[inline]
    pub fn stash(&mut self, msg: M) -> Result<(), M> {
        self.stash_with_trace(msg, None)
    }

    /// Stashes `msg` alongside an optional W3C [`TraceContext`] preserved on FIFO replay.
    pub fn stash_with_trace(&mut self, msg: M, trace: Option<TraceContext>) -> Result<(), M> {
        if self.stashed.len() >= self.capacity {
            return Err(msg);
        }
        if trace.is_some() && self.traces.is_none() {
            let mut st = VecDeque::with_capacity(self.stashed.len() + 1);
            st.resize(self.stashed.len(), None);
            let mut rp = VecDeque::with_capacity(self.replay.len());
            rp.resize(self.replay.len(), None);
            self.traces = Some(Box::new(StashTraces {
                stashed: st,
                replay: rp,
            }));
        }
        self.stashed.push_back(msg);
        if let Some(tr) = &mut self.traces {
            tr.stashed.push_back(trace);
        }
        Ok(())
    }

    /// Moves all currently stashed messages into the front of the replay queue
    /// in strict FIFO order so they are processed before newer mailbox messages.
    pub fn unstash_all(&mut self) {
        if self.stashed.is_empty() {
            return;
        }
        if self.replay.is_empty() {
            core::mem::swap(&mut self.replay, &mut self.stashed);
            if let Some(tr) = &mut self.traces {
                core::mem::swap(&mut tr.replay, &mut tr.stashed);
            }
        } else {
            while let Some(msg) = self.stashed.pop_back() {
                self.replay.push_front(msg);
            }
            if let Some(tr) = &mut self.traces {
                while let Some(t) = tr.stashed.pop_back() {
                    tr.replay.push_front(t);
                }
            }
        }
    }

    /// Pops the next unstashed message ready for replay, if any.
    #[inline]
    pub fn pop_replay(&mut self) -> Option<M> {
        self.pop_replay_traced().map(|(msg, _)| msg)
    }

    /// Pops the next unstashed message alongside its preserved W3C [`TraceContext`].
    #[inline]
    pub fn pop_replay_traced(&mut self) -> Option<(M, Option<TraceContext>)> {
        let msg = self.replay.pop_front()?;
        let trace = self
            .traces
            .as_mut()
            .and_then(|tr| tr.replay.pop_front().flatten());
        if self.stashed.is_empty() && self.replay.is_empty() {
            self.traces = None;
        }
        Some((msg, trace))
    }

    /// Number of messages currently held in the stash (not yet unstashed).
    #[inline]
    pub fn len(&self) -> usize {
        self.stashed.len()
    }

    /// Returns `true` if no messages are currently stashed.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.stashed.is_empty()
    }

    /// Number of unstashed messages waiting in the replay queue.
    #[inline]
    pub fn replay_len(&self) -> usize {
        self.replay.len()
    }

    /// Returns `true` if neither stashed nor replay messages remain.
    #[inline]
    pub fn all_empty(&self) -> bool {
        self.stashed.is_empty() && self.replay.is_empty()
    }

    /// Drains all stashed and replay messages into a vector for external dropping.
    pub fn drain_all(&mut self) -> Vec<M> {
        let mut out = Vec::with_capacity(self.replay.len() + self.stashed.len());
        out.extend(self.replay.drain(..));
        out.extend(self.stashed.drain(..));
        self.traces = None;
        out
    }
}

/// Thread-safe callback routing a [`SystemSignal`] into a cross-shard actor's
/// priority control lane (enabling zero-relay cross-core `ctx.watch`).
pub type SendSignalSender = Arc<dyn Fn(SystemSignal) + Send + Sync>;

/// Type-erased actor mailbox control and observability handle obtained via
/// zero-allocation unsized coercion from [`LocalMailboxTx`] or `SharedMailboxTx`.
pub trait TrackedMailbox {
    /// Returns a point-in-time snapshot of mailbox depth and counters.
    fn metrics(&self) -> MailboxMetrics;

    /// Queues an out-of-band Erlang `sys:get_status` inspection probe.
    fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool;

    /// Marks the mailbox draining and requests a graceful stop after queued messages finish.
    fn drain_and_stop(&self);

    /// Sends a high-priority [`SystemSignal::Kill`] immediately.
    fn kill(&self);
}

/// Erased self-message sender backing actor-local timers (`schedule_once` / `schedule_interval`)
/// and `pipe_to_self` identically for both [`LocalMailboxRx`] and cross-core `SharedMailboxRx`.
pub trait SelfMsgSender<M> {
    /// Asynchronously enqueues a scheduled self-message into the owning actor's mailbox.
    fn send_self(&self, msg: M) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>>>>;

    /// Asynchronously enqueues a self-message carrying an explicit W3C [`TraceContext`].
    fn send_self_traced(
        &self,
        msg: M,
        _trace: Option<TraceContext>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>>>> {
        self.send_self(msg)
    }
}

/// Receiving side of a dual-lane actor mailbox.
///
/// Implemented by [`LocalMailboxRx<M>`] (zero-atomic intra-core) and by
/// `SharedMailboxRx<M>` (behind `feature = "std"` for cross-core waking), allowing
/// the same cooperative actor runner to drive both identically.
pub trait MailboxReceiver<M> {
    /// Non-blockingly dequeues the next pending [`SystemSignal`], if any.
    fn try_recv_system(&self) -> Option<SystemSignal>;

    /// Non-blockingly dequeues the next item (prioritizing system signals over user messages).
    fn try_recv(&self) -> Option<MailboxItem<M>>;

    /// Asynchronously waits for the next mailbox item, returning `None` once the
    /// mailbox is closed or finished draining.
    fn recv(&self) -> impl Future<Output = Option<MailboxItem<M>>>;

    /// Asynchronously waits for the next [`SystemSignal`] without consuming queued
    /// user messages (used to interrupt supervisor restart backoff immediately).
    fn recv_system(&self) -> impl Future<Output = Option<SystemSignal>>;

    /// Resolves immediately once [`SystemSignal::Kill`] has been delivered (or the
    /// mailbox is closed), enabling immediate cancellation of stuck in-flight handlers.
    fn wait_for_kill(&self) -> impl Future<Output = ()>;

    /// Marks the mailbox as draining: rejects new user messages while allowing
    /// already-queued user messages and system signals to be processed.
    fn mark_draining(&self);

    /// Closes the mailbox, wakes all parked senders with `Closed`, notifies all
    /// registered watchers with `DownEvent`, and drops unread user messages.
    fn close(&self, incarnation: Incarnation, reason: ExitReason);

    /// Returns a point-in-time snapshot of mailbox depth and counters.
    fn metrics(&self) -> MailboxMetrics;

    /// Returns the number of queued user messages.
    fn user_len(&self) -> usize;

    /// Returns `true` if the mailbox is in draining mode.
    fn is_draining(&self) -> bool;

    /// Returns a [`SelfMsgSender<M>`] enabling actor-local timers to enqueue self-messages.
    fn self_sender(&self) -> Rc<dyn SelfMsgSender<M>>
    where
        M: 'static;

    /// Returns a `Send + Sync` control-lane sender if this mailbox supports cross-core signaling.
    fn send_signal_sender(&self) -> Option<SendSignalSender> {
        None
    }

    /// Non-blockingly dequeues the next item alongside its optional W3C [`TraceContext`].
    fn try_recv_traced(&self) -> Option<(MailboxItem<M>, Option<TraceContext>)> {
        self.try_recv().map(|item| (item, None))
    }

    /// Compact non-blocking dequeue optimized for the actor runner hot loop.
    ///
    /// Returns `Ok(Some(msg))` for a user message (writing `trace_out` only when a trace
    /// context is present), `Ok(None)` when empty, or `Err(Box<SystemSignal>)` when a
    /// high-priority system signal preempts user delivery, avoiding copying cold signal
    /// variants or absent trace contexts on every user message.
    #[inline]
    fn try_recv_into(
        &self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        match self.try_recv_traced() {
            Some((MailboxItem::User(msg), trace)) => {
                if trace.is_some() {
                    *trace_out = trace;
                }
                Ok(Some(msg))
            }
            Some((MailboxItem::System(sig), _)) => Err(Box::new(sig)),
            None => Ok(None),
        }
    }

    /// Exclusive-borrow variant of [`Self::try_recv_into`] allowing single-consumer
    /// mailboxes (such as `SharedMailboxRx`) to pop from their local batch without
    /// acquiring an uncontended mutex.
    #[inline]
    fn try_recv_into_mut(
        &mut self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        self.try_recv_into(trace_out)
    }

    /// Hot-loop batch dequeue returning a compact [`MailboxRecvItem`] without stack-allocating
    /// an `Option<TraceContext>` on untraced messages.
    ///
    /// Implementations may defer cross-core capacity credit release across consecutive batch
    /// pops; callers using this method MUST invoke [`Self::flush_local_credit`] before
    /// suspending, yielding, parking, or returning from the receive loop.
    #[inline]
    fn try_recv_batch_item(&mut self) -> Option<MailboxRecvItem<M>> {
        let mut trace = None;
        match self.try_recv_into_mut(&mut trace) {
            Ok(Some(msg)) => match trace {
                None => Some(MailboxRecvItem::User(msg)),
                Some(tc) => Some(MailboxRecvItem::UserTraced(Box::new((msg, tc)))),
            },
            Ok(None) => None,
            Err(sig) => Some(MailboxRecvItem::System(sig)),
        }
    }

    /// Flushes any deferred consumer batch capacity credit accumulated by
    /// [`Self::try_recv_batch_item`] and wakes blocked producers if space became available.
    #[inline]
    fn flush_local_credit(&mut self) {}

    /// Asynchronously waits for the next mailbox item alongside its optional W3C [`TraceContext`].
    fn recv_traced(&self) -> impl Future<Output = Option<(MailboxItem<M>, Option<TraceContext>)>> {
        async { self.recv().await.map(|item| (item, None)) }
    }

    /// Exclusive-borrow variant of [`Self::recv_traced`] allowing single-consumer
    /// mailboxes to refill their local batch in a single lock acquisition and record
    /// whether the mailbox became empty after dequeueing.
    #[inline]
    fn recv_traced_mut(
        &mut self,
    ) -> impl Future<Output = Option<(MailboxItem<M>, Option<TraceContext>)>> {
        self.recv_traced()
    }

    /// Compact exclusive-borrow async receive returning [`MailboxRecvItem`] directly
    /// without copying large `SystemSignal` or `Option<TraceContext>` frames on user messages.
    #[inline]
    fn recv_into_mut(&mut self) -> impl Future<Output = MailboxRecvItem<M>> {
        async move {
            match self.recv_traced_mut().await {
                Some((MailboxItem::User(msg), None)) => MailboxRecvItem::User(msg),
                Some((MailboxItem::User(msg), Some(tc))) => {
                    MailboxRecvItem::UserTraced(Box::new((msg, tc)))
                }
                Some((MailboxItem::System(sig), _)) => MailboxRecvItem::System(Box::new(sig)),
                None => MailboxRecvItem::Closed,
            }
        }
    }

    /// Returns `true` when the most recent [`Self::recv_traced_mut`] observed no
    /// remaining buffered or queued items, allowing the runner to skip a redundant
    /// non-blocking poll lock before returning to [`Self::recv_traced_mut`].
    #[inline]
    fn was_empty_after_recv(&mut self) -> bool {
        false
    }

    /// Returns a zero-extra-allocation [`SharedMailboxTx<M>`] clone plus type-erasure
    /// function pointers when backed by a `SharedMailboxRx`, avoiding eager `Rc`/`Arc`
    /// closure allocations at actor spawn.
    #[cfg(feature = "std")]
    #[inline]
    #[allow(clippy::type_complexity)]
    fn self_shared_tx_erased(
        &self,
    ) -> Option<(
        SharedMailboxTx<M>,
        fn(&SharedMailboxTx<M>) -> Arc<dyn core::any::Any + Send + Sync>,
        fn(&SharedMailboxTx<M>) -> SendSignalSender,
    )>
    where
        M: 'static,
    {
        None
    }

    /// Drains pending out-of-band Erlang `sys:get_status` inspection queries waiting on this mailbox.
    fn take_sys_status_queries(&self) -> Vec<ReplyTo<ActorSysStatus>> {
        Vec::new()
    }

    /// Returns an opaque type-erased cross-core self-handle (`Arc<dyn Any + Send + Sync>`)
    /// if this mailbox supports cross-shard references (implemented by `SharedMailboxRx`
    /// returning `SharedMailboxTx<M>`).
    fn self_any_ref(&self) -> Option<Arc<dyn core::any::Any + Send + Sync>>
    where
        M: 'static,
    {
        None
    }
}
