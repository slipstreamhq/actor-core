//! Strongly-typed, cross-core dual-lane, lazy-allocating mailbox (`Send + Sync`).
//!
//! Provides true per-actor end-to-end bounded backpressure across execution shards
//! (and external threads) with zero type erasure and zero shard-demuxer head-of-line
//! blocking. Cross-core wakeups work with any runtime's `Waker`.

use alloc::{boxed::Box, collections::VecDeque, rc::Rc, vec::Vec};
use core::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use crate::{
    error::{DeadLetterEvent, DeadLetterReason, ExitReason, SendError, TrySendError},
    id::{ActorId, Incarnation, WatcherId},
    mailbox::{
        DownEvent, MailboxConfig, MailboxItem, MailboxMetrics, MailboxReceiver, MessagePriority,
        OverflowPolicy, SelfMsgSender, SendDeadLetterHook, SendSignalSender, SystemSignal,
    },
    observer::{ActorSysStatus, MAX_PENDING_SYS_QUERIES},
    reply::ReplyTo,
    sync_loom::{Arc, AtomicBool, AtomicUsize, Mutex, Ordering, fence},
    trace::{TraceContext, current_trace_context},
};

/// Cross-core callback invoked once when a watched actor terminates.
pub type SharedWatchCallback = Box<dyn FnOnce(DownEvent) + Send>;

struct SendWaiter {
    id: u64,
    waker: Waker,
}

struct RecvWaker {
    token: u64,
    waker: Waker,
}

struct WatcherEntry {
    id: WatcherId,
    callback: SharedWatchCallback,
}

struct SystemPushWakes {
    recv_waker: Option<Waker>,
    kill_waker: Option<Waker>,
    drained_senders: Vec<Waker>,
}

type SharedTracedItem<M> = (MailboxItem<M>, Option<TraceContext>);

struct SharedTraceLanes {
    normal: VecDeque<Option<TraceContext>>,
    high: VecDeque<Option<TraceContext>>,
    low: VecDeque<Option<TraceContext>>,
}

struct SharedPriorityLanes<M> {
    high: VecDeque<M>,
    low: VecDeque<M>,
    classify: Box<dyn Fn(&M) -> MessagePriority + Send + Sync>,
}

#[repr(align(64))]
struct CachePadded<T>(T);

struct LocalBatch<M> {
    items: VecDeque<M>,
    traces: Option<VecDeque<Option<TraceContext>>>,
}

impl<M> LocalBatch<M> {
    const fn new() -> Self {
        Self {
            items: VecDeque::new(),
            traces: None,
        }
    }

    #[inline]
    fn pop_traced(&mut self, shrink_threshold: Option<usize>) -> Option<(M, Option<TraceContext>)> {
        let msg = self.items.pop_front()?;
        let trace = self
            .traces
            .as_mut()
            .and_then(|tr| tr.pop_front().flatten());
        if self.items.is_empty()
            && let Some(threshold) = shrink_threshold
        {
            if self.items.capacity() > threshold {
                self.items = VecDeque::new();
            }
            if let Some(tr) = &self.traces
                && tr.is_empty()
                && tr.capacity() > threshold
            {
                self.traces = None;
            }
        }
        Some((msg, trace))
    }

    fn drain_all(&mut self) -> Vec<M> {
        let mut out = Vec::with_capacity(self.items.len());
        out.extend(self.items.drain(..));
        self.traces = None;
        out
    }
}

struct SharedMailboxInner<M> {
    state: CachePadded<Mutex<SharedMailboxState<M>>>,
    /// Read-mostly control flags kept off the hot producer mutex cache line.
    has_system: AtomicBool,
    has_send_waiters: AtomicBool,
    batch_cap: usize,
    shrink_threshold: Option<usize>,
    local_remaining: CachePadded<AtomicUsize>,
}

impl<M> SharedMailboxInner<M> {
    fn new(
        actor_id: ActorId,
        config: MailboxConfig,
        dead_letter: Option<SendDeadLetterHook>,
        priority: Option<Box<SharedPriorityLanes<M>>>,
    ) -> Self {
        let capacity = config.effective_capacity();
        let batch_cap = if priority.is_some()
            || config.overflow != OverflowPolicy::Reject
            || capacity < 4
        {
            0
        } else {
            (capacity / 2).min(64)
        };
        let shrink_threshold = config.shrink_threshold;
        Self {
            state: CachePadded(Mutex::new(SharedMailboxState::new(
                actor_id,
                config,
                dead_letter,
                priority,
            ))),
            has_system: AtomicBool::new(false),
            has_send_waiters: AtomicBool::new(false),
            batch_cap,
            shrink_threshold,
            local_remaining: CachePadded(AtomicUsize::new(0)),
        }
    }
}

struct SharedMailboxState<M> {
    actor_id: ActorId,
    config: MailboxConfig,
    capacity: usize,
    system_queue: VecDeque<SystemSignal>,
    user_queue: VecDeque<M>,
    priority: Option<Box<SharedPriorityLanes<M>>>,
    traces: Option<Box<SharedTraceLanes>>,
    sys_queries: VecDeque<ReplyTo<ActorSysStatus>>,
    inspect_queued: bool,
    send_waiters: VecDeque<SendWaiter>,
    recv_waker: Option<RecvWaker>,
    kill_waker: Option<RecvWaker>,
    watchers: Vec<WatcherEntry>,
    next_waiter_id: u64,
    next_watcher_id: u64,
    draining: bool,
    killed: bool,
    closed: Option<(Incarnation, ExitReason)>,
    enqueued_total: u64,
    dropped_total: u64,
    high_water_mark: usize,
    dead_letter: Option<SendDeadLetterHook>,
}

impl<M> SharedMailboxState<M> {
    fn new(
        actor_id: ActorId,
        config: MailboxConfig,
        dead_letter: Option<SendDeadLetterHook>,
        priority: Option<Box<SharedPriorityLanes<M>>>,
    ) -> Self {
        let capacity = config.effective_capacity();
        Self {
            actor_id,
            config,
            capacity,
            system_queue: VecDeque::new(),
            user_queue: VecDeque::new(),
            priority,
            traces: None,
            sys_queries: VecDeque::new(),
            inspect_queued: false,
            send_waiters: VecDeque::new(),
            recv_waker: None,
            kill_waker: None,
            watchers: Vec::new(),
            next_waiter_id: 1,
            next_watcher_id: 1,
            draining: false,
            killed: false,
            closed: None,
            enqueued_total: 0,
            dropped_total: 0,
            high_water_mark: 0,
            dead_letter,
        }
    }

    #[inline]
    fn is_accepting_user(&self) -> bool {
        self.closed.is_none() && !self.draining
    }

    #[inline]
    fn total_user_len(&self) -> usize {
        self.user_queue.len()
            + self
                .priority
                .as_ref()
                .map_or(0, |p| p.high.len() + p.low.len())
    }

    #[inline]
    fn total_user_len_with(&self, local_rem: usize) -> usize {
        self.total_user_len() + local_rem
    }

    #[inline]
    fn is_full_with(&self, local_rem: usize) -> bool {
        self.total_user_len_with(local_rem) >= self.capacity
    }

    fn alloc_waiter_id(&mut self) -> u64 {
        let id = self.next_waiter_id;
        self.next_waiter_id = id.wrapping_add(1).max(1);
        id
    }

    #[inline]
    fn maybe_shrink_user_queue(&mut self) {
        if let Some(threshold) = self.config.shrink_threshold {
            if self.user_queue.is_empty() && self.user_queue.capacity() > threshold {
                self.user_queue = VecDeque::new();
            }
            if let Some(p) = &mut self.priority {
                if p.high.is_empty() && p.high.capacity() > threshold {
                    p.high = VecDeque::new();
                }
                if p.low.is_empty() && p.low.capacity() > threshold {
                    p.low = VecDeque::new();
                }
            }
            if let Some(tr) = &self.traces
                && tr.normal.is_empty()
                && tr.high.is_empty()
                && tr.low.is_empty()
                && (tr.normal.capacity() > threshold
                    || tr.high.capacity() > threshold
                    || tr.low.capacity() > threshold)
            {
                self.traces = None;
            }
        }
    }

    #[inline]
    fn record_enqueue_len(&mut self, len: usize) {
        self.enqueued_total = self.enqueued_total.saturating_add(1);
        if len > self.high_water_mark {
            self.high_water_mark = len;
        }
    }

    #[inline]
    fn record_enqueue(&mut self) {
        let len = self.total_user_len();
        self.record_enqueue_len(len);
    }

    fn ensure_traces(&mut self) -> &mut SharedTraceLanes {
        if self.traces.is_none() {
            let mut normal = VecDeque::with_capacity(self.user_queue.len() + 1);
            normal.resize(self.user_queue.len(), None);
            let (high_len, low_len) = self
                .priority
                .as_ref()
                .map_or((0, 0), |p| (p.high.len(), p.low.len()));
            let mut high = VecDeque::with_capacity(high_len);
            high.resize(high_len, None);
            let mut low = VecDeque::with_capacity(low_len);
            low.resize(low_len, None);
            self.traces = Some(Box::new(SharedTraceLanes { normal, high, low }));
        }
        self.traces.as_mut().expect("traces initialized")
    }

    #[inline]
    fn try_push_user(
        &mut self,
        msg: M,
        trace: Option<TraceContext>,
        allow_overflow: bool,
        batch_cap: usize,
        local_remaining: &AtomicUsize,
    ) -> Result<(Option<Waker>, Option<M>), TrySendError<M>> {
        if !self.is_accepting_user() {
            return Err(TrySendError::Closed(msg));
        }

        if self.priority.is_some() {
            let prio = {
                let p = self.priority.as_ref().expect("checked");
                (p.classify)(&msg)
            };
            let mut evicted = None;
            let full = {
                let p = self.priority.as_ref().expect("checked");
                self.user_queue.len() + p.high.len() + p.low.len() >= self.capacity
            };
            if full {
                if allow_overflow && self.config.overflow == OverflowPolicy::DropOldest {
                    let p = self.priority.as_mut().expect("checked");
                    evicted = match prio {
                        MessagePriority::Low => {
                            let e = p.low.pop_front();
                            if e.is_some()
                                && let Some(tr) = &mut self.traces
                            {
                                let _ = tr.low.pop_front();
                            }
                            e
                        }
                        MessagePriority::Normal => {
                            if let Some(e) = p.low.pop_front() {
                                if let Some(tr) = &mut self.traces {
                                    let _ = tr.low.pop_front();
                                }
                                Some(e)
                            } else {
                                let e = self.user_queue.pop_front();
                                if e.is_some()
                                    && let Some(tr) = &mut self.traces
                                {
                                    let _ = tr.normal.pop_front();
                                }
                                e
                            }
                        }
                        MessagePriority::High => {
                            if let Some(e) = p.low.pop_front() {
                                if let Some(tr) = &mut self.traces {
                                    let _ = tr.low.pop_front();
                                }
                                Some(e)
                            } else if let Some(e) = self.user_queue.pop_front() {
                                if let Some(tr) = &mut self.traces {
                                    let _ = tr.normal.pop_front();
                                }
                                Some(e)
                            } else {
                                let e = p.high.pop_front();
                                if e.is_some()
                                    && let Some(tr) = &mut self.traces
                                {
                                    let _ = tr.high.pop_front();
                                }
                                e
                            }
                        }
                    };
                    self.dropped_total = self.dropped_total.saturating_add(1);
                    if evicted.is_none() {
                        return Ok((None, Some(msg)));
                    }
                } else {
                    return Err(TrySendError::Full(msg));
                }
            }
            if trace.is_some() {
                let _ = self.ensure_traces();
            }
            match prio {
                MessagePriority::High => {
                    self.priority.as_mut().expect("checked").high.push_back(msg);
                    if let Some(tr) = &mut self.traces {
                        tr.high.push_back(trace);
                    }
                }
                MessagePriority::Normal => {
                    self.user_queue.push_back(msg);
                    if let Some(tr) = &mut self.traces {
                        tr.normal.push_back(trace);
                    }
                }
                MessagePriority::Low => {
                    self.priority.as_mut().expect("checked").low.push_back(msg);
                    if let Some(tr) = &mut self.traces {
                        tr.low.push_back(trace);
                    }
                }
            }
            self.record_enqueue();
            let recv_waker = self.recv_waker.take().map(|r| r.waker);
            return Ok((recv_waker, evicted));
        }

        let mut evicted = None;
        let q_len = self.user_queue.len();
        let full = if batch_cap == 0 {
            q_len >= self.capacity
        } else if q_len + batch_cap < self.capacity {
            false
        } else {
            q_len + local_remaining.load(Ordering::Acquire) >= self.capacity
        };
        if full {
            if allow_overflow && self.config.overflow == OverflowPolicy::DropOldest {
                evicted = self.user_queue.pop_front();
                if evicted.is_some()
                    && let Some(tr) = &mut self.traces
                {
                    let _ = tr.normal.pop_front();
                }
                self.dropped_total = self.dropped_total.saturating_add(1);
            } else {
                return Err(TrySendError::Full(msg));
            }
        }
        if trace.is_some() {
            let _ = self.ensure_traces();
        }
        self.user_queue.push_back(msg);
        if let Some(tr) = &mut self.traces {
            tr.normal.push_back(trace);
        }
        let len = self.user_queue.len();
        self.record_enqueue_len(len);
        let recv_waker = self.recv_waker.take().map(|r| r.waker);
        Ok((recv_waker, evicted))
    }

    fn push_system(&mut self, signal: SystemSignal) -> Result<SystemPushWakes, SystemSignal> {
        if self.closed.is_some() {
            return Err(signal);
        }
        let mut drained_senders = Vec::new();
        let mut kill_waker = None;
        if matches!(signal, SystemSignal::DrainAndStop | SystemSignal::Passivate) && !self.draining
        {
            self.draining = true;
            drained_senders = self.send_waiters.drain(..).map(|w| w.waker).collect();
        }
        if matches!(signal, SystemSignal::Kill) {
            self.killed = true;
            kill_waker = self.kill_waker.take().map(|r| r.waker);
        }
        self.system_queue.push_back(signal);
        let recv_waker = self.recv_waker.take().map(|r| r.waker);
        Ok(SystemPushWakes {
            recv_waker,
            kill_waker,
            drained_senders,
        })
    }

    fn pop_system(&mut self) -> Option<SystemSignal> {
        self.system_queue.pop_front()
    }

    #[inline]
    fn pop_user_traced(&mut self) -> Option<(M, Option<TraceContext>)> {
        if let Some(p) = &mut self.priority {
            if let Some(msg) = p.high.pop_front() {
                let trace = self
                    .traces
                    .as_mut()
                    .and_then(|tr| tr.high.pop_front().flatten());
                Some((msg, trace))
            } else if let Some(msg) = self.user_queue.pop_front() {
                let trace = self
                    .traces
                    .as_mut()
                    .and_then(|tr| tr.normal.pop_front().flatten());
                Some((msg, trace))
            } else if let Some(msg) = p.low.pop_front() {
                let trace = self
                    .traces
                    .as_mut()
                    .and_then(|tr| tr.low.pop_front().flatten());
                Some((msg, trace))
            } else {
                None
            }
        } else if let Some(msg) = self.user_queue.pop_front() {
            let trace = self
                .traces
                .as_mut()
                .and_then(|tr| tr.normal.pop_front().flatten());
            Some((msg, trace))
        } else {
            None
        }
    }

    fn drain_all_user(&mut self) -> Vec<M> {
        let mut out = Vec::with_capacity(self.total_user_len());
        if let Some(p) = &mut self.priority {
            out.extend(p.high.drain(..));
        }
        out.extend(self.user_queue.drain(..));
        if let Some(p) = &mut self.priority {
            out.extend(p.low.drain(..));
        }
        self.traces = None;
        out
    }

    fn metrics_with(&self, local_rem: usize) -> MailboxMetrics {
        let user_len = self.total_user_len_with(local_rem);
        MailboxMetrics {
            user_len,
            system_len: self.system_queue.len(),
            capacity: self.capacity,
            enqueued_total: self.enqueued_total,
            dropped_total: self.dropped_total,
            high_water_mark: self.high_water_mark.max(user_len),
        }
    }
}

fn emit_dead_letter(hook: Option<SendDeadLetterHook>, event: DeadLetterEvent) {
    #[cfg(feature = "tracing")]
    tracing::warn!(actor_id = %event.actor_id, reason = %event.reason, "actor dead letter");
    if let Some(hook) = hook {
        hook(event);
    }
}

/// Creates a connected cross-core dual-lane `(SharedMailboxTx<M>, SharedMailboxRx<M>)` pair.
pub fn shared_mailbox<M: Send>(
    actor_id: ActorId,
    config: MailboxConfig,
) -> (SharedMailboxTx<M>, SharedMailboxRx<M>) {
    shared_mailbox_with_dead_letters(actor_id, config, None)
}

/// Creates a connected cross-core dual-lane mailbox pair with an optional dead-letter hook.
pub fn shared_mailbox_with_dead_letters<M: Send>(
    actor_id: ActorId,
    config: MailboxConfig,
    dead_letter: Option<SendDeadLetterHook>,
) -> (SharedMailboxTx<M>, SharedMailboxRx<M>) {
    let inner = Arc::new(SharedMailboxInner::new(actor_id, config, dead_letter, None));
    (
        SharedMailboxTx {
            actor_id,
            inner: Arc::clone(&inner),
        },
        SharedMailboxRx {
            inner,
            local: Mutex::new(LocalBatch::new()),
        },
    )
}

/// Creates a prioritized cross-core dual-lane mailbox pair classifying user messages
/// into [`MessagePriority::High`], [`MessagePriority::Normal`], or [`MessagePriority::Low`].
pub fn shared_priority_mailbox<M: Send>(
    actor_id: ActorId,
    config: MailboxConfig,
    dead_letter: Option<SendDeadLetterHook>,
    classifier: impl Fn(&M) -> MessagePriority + Send + Sync + 'static,
) -> (SharedMailboxTx<M>, SharedMailboxRx<M>) {
    let lanes = Box::new(SharedPriorityLanes {
        high: VecDeque::new(),
        low: VecDeque::new(),
        classify: Box::new(classifier),
    });
    let inner = Arc::new(SharedMailboxInner::new(
        actor_id,
        config,
        dead_letter,
        Some(lanes),
    ));
    (
        SharedMailboxTx {
            actor_id,
            inner: Arc::clone(&inner),
        },
        SharedMailboxRx {
            inner,
            local: Mutex::new(LocalBatch::new()),
        },
    )
}

/// Cloneable, `Send + Sync` sending half of a [`shared_mailbox`].
pub struct SharedMailboxTx<M> {
    actor_id: ActorId,
    inner: Arc<SharedMailboxInner<M>>,
}

impl<M> Clone for SharedMailboxTx<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            actor_id: self.actor_id,
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<M> fmt::Debug for SharedMailboxTx<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedMailboxTx")
            .field("actor_id", &self.actor_id)
            .finish()
    }
}

impl<M> SharedMailboxTx<M> {
    /// Returns the persistent logical [`ActorId`] owning this mailbox.
    #[inline]
    pub const fn actor_id(&self) -> ActorId {
        self.actor_id
    }

    /// Returns `true` if the mailbox is closed or draining new user messages.
    #[inline]
    pub fn is_closed(&self) -> bool {
        let state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        !state.is_accepting_user()
    }

    /// Returns a point-in-time snapshot of mailbox depth and counters.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        let state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        state.metrics_with(self.inner.local_remaining.0.load(Ordering::Acquire))
    }

    /// Attempts to enqueue `msg` without waiting, automatically propagating any ambient W3C
    /// [`TraceContext`] and honoring the configured [`OverflowPolicy`].
    #[inline]
    pub fn try_send(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.try_send_traced(msg, current_trace_context())
    }

    /// Attempts to enqueue `msg` alongside an explicit W3C [`TraceContext`].
    #[inline]
    pub fn try_send_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Result<(), TrySendError<M>> {
        let (result, dead_letter) = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            let res = state.try_push_user(
                msg,
                trace,
                true,
                self.inner.batch_cap,
                &self.inner.local_remaining.0,
            );
            let dl = match &res {
                Ok((_, Some(_))) | Err(TrySendError::Closed(_)) => state.dead_letter.clone(),
                _ => None,
            };
            (res, dl)
        };
        match result {
            Ok((recv_waker, evicted)) => {
                let had_evicted = evicted.is_some();
                drop(evicted);
                if had_evicted {
                    emit_dead_letter(
                        dead_letter,
                        DeadLetterEvent {
                            actor_id: self.actor_id,
                            reason: DeadLetterReason::OverflowDropOldest,
                        },
                    );
                }
                if let Some(waker) = recv_waker {
                    waker.wake();
                }
                Ok(())
            }
            Err(TrySendError::Closed(msg)) => {
                emit_dead_letter(
                    dead_letter,
                    DeadLetterEvent {
                        actor_id: self.actor_id,
                        reason: DeadLetterReason::MailboxClosed,
                    },
                );
                Err(TrySendError::Closed(msg))
            }
            Err(err) => Err(err),
        }
    }

    /// Asynchronously enqueues `msg`, automatically propagating any ambient W3C [`TraceContext`]
    /// with bounded end-to-end backpressure across cores.
    #[inline]
    pub fn send(&self, msg: M) -> SharedSendFuture<'_, M> {
        SharedSendFuture {
            tx: self,
            msg: Some(msg),
            trace: current_trace_context(),
            explicit_trace: false,
            waiter_id: None,
        }
    }

    /// Asynchronously enqueues `msg` alongside an explicit W3C [`TraceContext`].
    #[inline]
    pub fn send_traced(&self, msg: M, trace: Option<TraceContext>) -> SharedSendFuture<'_, M> {
        SharedSendFuture {
            tx: self,
            msg: Some(msg),
            trace,
            explicit_trace: true,
            waiter_id: None,
        }
    }

    /// Queues an out-of-band Erlang `sys:get_status` inspection probe on the priority control lane.
    ///
    /// Returns `false` (dropping `reply`) if the mailbox is closed or already holds
    /// [`MAX_PENDING_SYS_QUERIES`] pending queries.
    pub fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        let (accepted, recv_waker, rejected) = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed.is_some() || state.sys_queries.len() >= MAX_PENDING_SYS_QUERIES {
                (false, None, Some(reply))
            } else {
                state.sys_queries.push_back(reply);
                let wake = if !state.inspect_queued {
                    state.inspect_queued = true;
                    state.system_queue.push_back(SystemSignal::Inspect);
                    self.inner.has_system.store(true, Ordering::Release);
                    state.recv_waker.take().map(|r| r.waker)
                } else {
                    None
                };
                (true, wake, None)
            }
        };
        drop(rejected);
        if let Some(waker) = recv_waker {
            waker.wake();
        }
        accepted
    }

    /// Enqueues a high-priority [`SystemSignal`] ahead of user messages.
    pub fn send_system(&self, signal: SystemSignal) -> Result<(), SystemSignal> {
        let result = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            let res = state.push_system(signal);
            if res.is_ok() {
                self.inner.has_system.store(true, Ordering::Release);
                if state.send_waiters.is_empty() {
                    self.inner.has_send_waiters.store(false, Ordering::Release);
                }
            }
            res
        };
        match result {
            Ok(wakes) => {
                if let Some(waker) = wakes.recv_waker {
                    waker.wake();
                }
                if let Some(waker) = wakes.kill_waker {
                    waker.wake();
                }
                for waker in wakes.drained_senders {
                    waker.wake();
                }
                Ok(())
            }
            Err(signal) => Err(signal),
        }
    }

    /// Registers a cross-core watcher callback invoked when this actor terminates
    /// (or immediately if the actor is already closed).
    pub fn watch(&self, callback: SharedWatchCallback) -> WatcherId {
        let immediate: Option<(WatcherId, DownEvent, SharedWatchCallback)> = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            let id = WatcherId(state.next_watcher_id);
            state.next_watcher_id = state.next_watcher_id.wrapping_add(1).max(1);
            if let Some((incarnation, reason)) = &state.closed {
                Some((
                    id,
                    DownEvent {
                        actor_id: state.actor_id,
                        incarnation: *incarnation,
                        reason: reason.clone(),
                    },
                    callback,
                ))
            } else {
                state.watchers.push(WatcherEntry { id, callback });
                return id;
            }
        };
        if let Some((id, event, cb)) = immediate {
            cb(event);
            return id;
        }
        unreachable!()
    }

    /// Cancels a previously registered watcher if the actor has not yet terminated.
    pub fn unwatch(&self, watcher_id: WatcherId) -> bool {
        let removed = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            state
                .watchers
                .iter()
                .position(|w| w.id == watcher_id)
                .map(|idx| state.watchers.swap_remove(idx))
        };
        let found = removed.is_some();
        drop(removed);
        found
    }

    /// Returns the number of currently registered death-watch callbacks on this mailbox.
    #[inline]
    pub fn watcher_count(&self) -> usize {
        self.inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watchers
            .len()
    }
}

/// Future returned by [`SharedMailboxTx::send`].
///
/// Unregisters on drop and hands off wakeups to the next waiting sender if dropped
/// after being woken so cross-core senders never stall on a non-full mailbox.
pub struct SharedSendFuture<'a, M> {
    tx: &'a SharedMailboxTx<M>,
    msg: Option<M>,
    trace: Option<TraceContext>,
    explicit_trace: bool,
    waiter_id: Option<u64>,
}

impl<M> fmt::Debug for SharedSendFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedSendFuture")
            .field("actor_id", &self.tx.actor_id)
            .field("waiting", &self.waiter_id.is_some())
            .finish()
    }
}

impl<M> Unpin for SharedSendFuture<'_, M> {}

impl<M> Future for SharedSendFuture<'_, M> {
    type Output = Result<(), SendError<M>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let msg = this
            .msg
            .take()
            .expect("SharedSendFuture polled after completion");

        let trace = if this.explicit_trace {
            this.trace
        } else {
            this.trace.or_else(current_trace_context)
        };
        let (outcome, dead_letter) = {
            let inner = &this.tx.inner;
            let mut state = inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            let res = match state.try_push_user(
                msg,
                trace,
                false,
                inner.batch_cap,
                &inner.local_remaining.0,
            ) {
                Ok((recv_waker, evicted)) => {
                    if let Some(id) = this.waiter_id.take()
                        && let Some(pos) = state.send_waiters.iter().position(|w| w.id == id)
                    {
                        state.send_waiters.remove(pos);
                        if state.send_waiters.is_empty() {
                            inner.has_send_waiters.store(false, Ordering::Release);
                        }
                    }
                    Ok((recv_waker, evicted))
                }
                Err(TrySendError::Closed(msg)) => {
                    if let Some(id) = this.waiter_id.take()
                        && let Some(pos) = state.send_waiters.iter().position(|w| w.id == id)
                    {
                        state.send_waiters.remove(pos);
                        if state.send_waiters.is_empty() {
                            inner.has_send_waiters.store(false, Ordering::Release);
                        }
                    }
                    Err(Ok(msg))
                }
                Err(TrySendError::Full(msg)) => {
                    match this.waiter_id {
                        Some(id) => {
                            if let Some(entry) =
                                state.send_waiters.iter_mut().find(|w| w.id == id)
                            {
                                if !entry.waker.will_wake(cx.waker()) {
                                    entry.waker = cx.waker().clone();
                                }
                            } else {
                                state.send_waiters.push_back(SendWaiter {
                                    id,
                                    waker: cx.waker().clone(),
                                });
                            }
                        }
                        None => {
                            let id = state.alloc_waiter_id();
                            this.waiter_id = Some(id);
                            state.send_waiters.push_back(SendWaiter {
                                id,
                                waker: cx.waker().clone(),
                            });
                        }
                    }
                    // RC11 Dekker publish: store Release, SeqCst fence, then load Acquire so
                    // a concurrent consumer local pop (store Release -> SeqCst fence -> load Acquire)
                    // cannot both miss has_send_waiters and leave this sender parked.
                    inner.has_send_waiters.store(true, Ordering::Release);
                    fence(Ordering::SeqCst);
                    if inner.batch_cap > 0
                        && !state.is_full_with(inner.local_remaining.0.load(Ordering::Acquire))
                    {
                        match state.try_push_user(
                            msg,
                            trace,
                            false,
                            inner.batch_cap,
                            &inner.local_remaining.0,
                        ) {
                            Ok((recv_waker, evicted)) => {
                                if let Some(id) = this.waiter_id.take()
                                    && let Some(pos) =
                                        state.send_waiters.iter().position(|w| w.id == id)
                                {
                                    state.send_waiters.remove(pos);
                                    if state.send_waiters.is_empty() {
                                        inner.has_send_waiters.store(false, Ordering::Release);
                                    }
                                }
                                Ok((recv_waker, evicted))
                            }
                            Err(TrySendError::Closed(msg)) => {
                                if let Some(id) = this.waiter_id.take()
                                    && let Some(pos) =
                                        state.send_waiters.iter().position(|w| w.id == id)
                                {
                                    state.send_waiters.remove(pos);
                                    if state.send_waiters.is_empty() {
                                        inner.has_send_waiters.store(false, Ordering::Release);
                                    }
                                }
                                Err(Ok(msg))
                            }
                            Err(TrySendError::Full(msg)) => Err(Err(msg)),
                            Err(TrySendError::Unavailable) => {
                                unreachable!("shared mailbox never returns TrySendError::Unavailable")
                            }
                        }
                    } else {
                        Err(Err(msg))
                    }
                }
                Err(TrySendError::Unavailable) => {
                    unreachable!("shared mailbox never returns TrySendError::Unavailable")
                }
            };
            let dl = match &res {
                Err(Ok(_)) => state.dead_letter.clone(),
                _ => None,
            };
            (res, dl)
        };

        match outcome {
            Ok((recv_waker, evicted)) => {
                drop(evicted);
                if let Some(waker) = recv_waker {
                    waker.wake();
                }
                Poll::Ready(Ok(()))
            }
            Err(Ok(msg)) => {
                emit_dead_letter(
                    dead_letter,
                    DeadLetterEvent {
                        actor_id: this.tx.actor_id,
                        reason: DeadLetterReason::MailboxClosed,
                    },
                );
                Poll::Ready(Err(SendError::Closed(msg)))
            }
            Err(Err(msg)) => {
                this.msg = Some(msg);
                Poll::Pending
            }
        }
    }
}

impl<M> Drop for SharedSendFuture<'_, M> {
    fn drop(&mut self) {
        let Some(id) = self.waiter_id.take() else {
            return;
        };
        let next_waker = {
            let inner = &self.tx.inner;
            let mut state = inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pos) = state.send_waiters.iter().position(|w| w.id == id) {
                state.send_waiters.remove(pos);
                if state.send_waiters.is_empty() {
                    inner.has_send_waiters.store(false, Ordering::Release);
                }
                None
            } else if self.msg.is_some()
                && (!state.is_full_with(inner.local_remaining.0.load(Ordering::Acquire))
                    || !state.is_accepting_user())
            {
                let w = state.send_waiters.pop_front().map(|w| w.waker);
                if state.send_waiters.is_empty() {
                    inner.has_send_waiters.store(false, Ordering::Release);
                }
                w
            } else {
                None
            }
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

/// Receiving half of a [`shared_mailbox`], owned by the actor task on its home shard.
pub struct SharedMailboxRx<M> {
    inner: Arc<SharedMailboxInner<M>>,
    /// Consumer-private uncontended batch cache preserving `SharedMailboxRx: Send + Sync`.
    /// Lock ordering invariant: always lock `local` BEFORE `inner.state` when both are held.
    local: Mutex<LocalBatch<M>>,
}

impl<M> fmt::Debug for SharedMailboxRx<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let actor_id = self
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .actor_id;
        f.debug_struct("SharedMailboxRx")
            .field("actor_id", &actor_id)
            .finish()
    }
}

impl<M> Drop for SharedMailboxRx<M> {
    fn drop(&mut self) {
        let already_closed = self
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed
            .is_some();
        if !already_closed {
            self.close_inner(Incarnation::INITIAL, ExitReason::Killed);
        }
    }
}

impl<M> SharedMailboxRx<M> {
    /// Pops one cached user message without touching `inner.state` unless a system signal
    /// is pending or a blocked sender needs waking.
    #[inline]
    fn try_pop_local_fast_into(&self, trace_out: &mut Option<TraceContext>) -> Option<M> {
        if self.inner.local_remaining.0.load(Ordering::Relaxed) == 0
            || self.inner.has_system.load(Ordering::Acquire)
        {
            return None;
        }
        let (msg, wake_sender) = {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            if self.inner.has_system.load(Ordering::Acquire) {
                return None;
            }
            let (msg, trace) = local.pop_traced(self.inner.shrink_threshold)?;
            if trace.is_some() {
                *trace_out = trace;
            }
            let new_len = local.items.len();
            self.inner.local_remaining.0.store(new_len, Ordering::Release);
            fence(Ordering::SeqCst);
            let check_waiters = self.inner.has_send_waiters.load(Ordering::Acquire);
            (msg, check_waiters)
        };
        if wake_sender {
            self.wake_one_sender_if_space();
        }
        Some(msg)
    }

    #[inline]
    fn try_pop_local_fast(&self) -> Option<SharedTracedItem<M>> {
        let mut trace = None;
        let msg = self.try_pop_local_fast_into(&mut trace)?;
        Some((MailboxItem::User(msg), trace))
    }

    #[cold]
    fn wake_one_sender_if_space(&self) {
        let waker = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if !state.send_waiters.is_empty()
                && !state.is_full_with(self.inner.local_remaining.0.load(Ordering::Acquire))
                && state.is_accepting_user()
            {
                let w = state.send_waiters.pop_front().map(|w| w.waker);
                if state.send_waiters.is_empty() {
                    self.inner.has_send_waiters.store(false, Ordering::Release);
                }
                w
            } else {
                None
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Steals up to `batch_cap` remaining user messages from `state` into `local` while
    /// both locks are held in canonical `local -> state` order.
    #[inline]
    fn refill_local_locked(
        &self,
        local: &mut LocalBatch<M>,
        state: &mut SharedMailboxState<M>,
    ) {
        if self.inner.batch_cap == 0 || !state.send_waiters.is_empty() || state.user_queue.is_empty()
        {
            return;
        }
        let available = state.user_queue.len();
        let take = available.min(self.inner.batch_cap);
        if state.traces.is_none() {
            local.traces = None;
        }
        if take == available {
            // O(1) ring-buffer swap when draining the whole user queue.
            core::mem::swap(&mut state.user_queue, &mut local.items);
            if let Some(tr) = &mut state.traces {
                let l_tr = local.traces.get_or_insert_with(VecDeque::new);
                core::mem::swap(&mut tr.normal, l_tr);
            }
        } else {
            local.items.extend(state.user_queue.drain(..take));
            if let Some(tr) = &mut state.traces {
                let l_tr = local
                    .traces
                    .get_or_insert_with(|| VecDeque::with_capacity(take));
                l_tr.extend(tr.normal.drain(..take));
            }
        }
        self.inner
            .local_remaining
            .0
            .store(local.items.len(), Ordering::SeqCst);
    }

    fn try_pop_slow_into(
        &self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        // Fast 1-lock path when `local` is empty and no batch refill is warranted
        // (single-message bursts, priority mailboxes, DropOldest, or saturated backpressure).
        if self.inner.batch_cap == 0 || self.inner.local_remaining.0.load(Ordering::Relaxed) == 0 {
            enum SingleLockStep<T> {
                Done(Result<Option<T>, Box<SystemSignal>>, Option<Waker>),
                NeedBatchRefill,
            }
            let step = {
                let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(sig) = state.system_queue.pop_front() {
                    if state.system_queue.is_empty() {
                        self.inner.has_system.store(false, Ordering::Release);
                    }
                    SingleLockStep::Done(Err(Box::new(sig)), None)
                } else if self.inner.batch_cap > 0
                    && (self.inner.local_remaining.0.load(Ordering::Acquire) > 0
                        || (state.user_queue.len() >= 2 && state.send_waiters.is_empty()))
                {
                    SingleLockStep::NeedBatchRefill
                } else if let Some((msg, trace)) = state.pop_user_traced() {
                    if trace.is_some() {
                        *trace_out = trace;
                    }
                    if state.user_queue.is_empty() {
                        state.maybe_shrink_user_queue();
                    }
                    let sender_waker = if !state.send_waiters.is_empty()
                        && !state.is_full_with(0)
                        && state.is_accepting_user()
                    {
                        let w = state.send_waiters.pop_front().map(|w| w.waker);
                        if state.send_waiters.is_empty() {
                            self.inner.has_send_waiters.store(false, Ordering::Release);
                        }
                        w
                    } else {
                        None
                    };
                    SingleLockStep::Done(Ok(Some(msg)), sender_waker)
                } else {
                    SingleLockStep::Done(Ok(None), None)
                }
            };
            match step {
                SingleLockStep::Done(res, sender_waker) => {
                    if let Some(waker) = sender_waker {
                        waker.wake();
                    }
                    return res;
                }
                SingleLockStep::NeedBatchRefill => {}
            }
        }

        // Canonical lock order: `local` BEFORE `inner.state`.
        let (res, sender_waker) = {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(sig) = state.system_queue.pop_front() {
                if state.system_queue.is_empty() {
                    self.inner.has_system.store(false, Ordering::Release);
                }
                (Err(Box::new(sig)), None)
            } else if let Some((msg, trace)) = local.pop_traced(self.inner.shrink_threshold) {
                if trace.is_some() {
                    *trace_out = trace;
                }
                let new_len = local.items.len();
                self.inner.local_remaining.0.store(new_len, Ordering::SeqCst);
                let sender_waker = if !state.send_waiters.is_empty()
                    && !state.is_full_with(new_len)
                    && state.is_accepting_user()
                {
                    let w = state.send_waiters.pop_front().map(|w| w.waker);
                    if state.send_waiters.is_empty() {
                        self.inner.has_send_waiters.store(false, Ordering::Release);
                    }
                    w
                } else {
                    None
                };
                (Ok(Some(msg)), sender_waker)
            } else if let Some((msg, trace)) = state.pop_user_traced() {
                if trace.is_some() {
                    *trace_out = trace;
                }
                self.refill_local_locked(&mut local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let sender_waker = if !state.send_waiters.is_empty()
                    && !state.is_full_with(local_rem)
                    && state.is_accepting_user()
                {
                    let w = state.send_waiters.pop_front().map(|w| w.waker);
                    if state.send_waiters.is_empty() {
                        self.inner.has_send_waiters.store(false, Ordering::Release);
                    }
                    w
                } else {
                    None
                };
                (Ok(Some(msg)), sender_waker)
            } else {
                (Ok(None), None)
            }
        };
        if let Some(waker) = sender_waker {
            waker.wake();
        }
        res
    }

    fn poll_recv_traced(
        &self,
        token: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<SharedTracedItem<M>>> {
        if let Some(item) = self.try_pop_local_fast() {
            *token = None;
            return Poll::Ready(Some(item));
        }

        // Fast 1-lock path when `local` is empty (avoids locking `local` on idle park
        // and on 1-item ping-pong wakeups).
        if self.inner.batch_cap == 0 || self.inner.local_remaining.0.load(Ordering::Relaxed) == 0 {
            enum SinglePollStep<T> {
                Ready(Option<SharedTracedItem<T>>, Option<Waker>),
                Pending,
                NeedBatchLock,
            }
            let step = {
                let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(sig) = state.system_queue.pop_front() {
                    if state.system_queue.is_empty() {
                        self.inner.has_system.store(false, Ordering::Release);
                    }
                    *token = None;
                    SinglePollStep::Ready(Some((MailboxItem::System(sig), None)), None)
                } else if self.inner.batch_cap > 0
                    && (self.inner.local_remaining.0.load(Ordering::Acquire) > 0
                        || (state.user_queue.len() >= 2 && state.send_waiters.is_empty()))
                {
                    SinglePollStep::NeedBatchLock
                } else if let Some((msg, trace)) = state.pop_user_traced() {
                    if state.user_queue.is_empty() {
                        state.maybe_shrink_user_queue();
                    }
                    let sender_waker = if !state.send_waiters.is_empty()
                        && !state.is_full_with(0)
                        && state.is_accepting_user()
                    {
                        let w = state.send_waiters.pop_front().map(|w| w.waker);
                        if state.send_waiters.is_empty() {
                            self.inner.has_send_waiters.store(false, Ordering::Release);
                        }
                        w
                    } else {
                        None
                    };
                    *token = None;
                    SinglePollStep::Ready(Some((MailboxItem::User(msg), trace)), sender_waker)
                } else if state.closed.is_some() || state.draining {
                    *token = None;
                    SinglePollStep::Ready(None, None)
                } else {
                    let tok = match *token {
                        Some(t) => t,
                        None => {
                            let t = state.alloc_waiter_id();
                            *token = Some(t);
                            t
                        }
                    };
                    let replace = match &state.recv_waker {
                        Some(existing) if existing.token == tok => {
                            !existing.waker.will_wake(cx.waker())
                        }
                        _ => true,
                    };
                    if replace {
                        state.recv_waker = Some(RecvWaker {
                            token: tok,
                            waker: cx.waker().clone(),
                        });
                    }
                    SinglePollStep::Pending
                }
            };
            match step {
                SinglePollStep::Ready(item, sender_waker) => {
                    if let Some(waker) = sender_waker {
                        waker.wake();
                    }
                    return Poll::Ready(item);
                }
                SinglePollStep::Pending => return Poll::Pending,
                SinglePollStep::NeedBatchLock => {}
            }
        }

        // Canonical lock order: `local` BEFORE `inner.state`.
        let outcome = {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(sig) = state.system_queue.pop_front() {
                if state.system_queue.is_empty() {
                    self.inner.has_system.store(false, Ordering::Release);
                }
                *token = None;
                Ok((Some((MailboxItem::System(sig), None)), None))
            } else if let Some((msg, trace)) = local.pop_traced(self.inner.shrink_threshold) {
                let new_len = local.items.len();
                self.inner.local_remaining.0.store(new_len, Ordering::SeqCst);
                let sender_waker = if !state.send_waiters.is_empty()
                    && !state.is_full_with(new_len)
                    && state.is_accepting_user()
                {
                    let w = state.send_waiters.pop_front().map(|w| w.waker);
                    if state.send_waiters.is_empty() {
                        self.inner.has_send_waiters.store(false, Ordering::Release);
                    }
                    w
                } else {
                    None
                };
                *token = None;
                Ok((Some((MailboxItem::User(msg), trace)), sender_waker))
            } else if let Some((msg, trace)) = state.pop_user_traced() {
                self.refill_local_locked(&mut local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let sender_waker = if !state.send_waiters.is_empty()
                    && !state.is_full_with(local_rem)
                    && state.is_accepting_user()
                {
                    let w = state.send_waiters.pop_front().map(|w| w.waker);
                    if state.send_waiters.is_empty() {
                        self.inner.has_send_waiters.store(false, Ordering::Release);
                    }
                    w
                } else {
                    None
                };
                *token = None;
                Ok((Some((MailboxItem::User(msg), trace)), sender_waker))
            } else if state.closed.is_some() || state.draining {
                *token = None;
                Ok((None, None))
            } else {
                let tok = match *token {
                    Some(t) => t,
                    None => {
                        let t = state.alloc_waiter_id();
                        *token = Some(t);
                        t
                    }
                };
                let replace = match &state.recv_waker {
                    Some(existing) if existing.token == tok => {
                        !existing.waker.will_wake(cx.waker())
                    }
                    _ => true,
                };
                if replace {
                    state.recv_waker = Some(RecvWaker {
                        token: tok,
                        waker: cx.waker().clone(),
                    });
                }
                Err(())
            }
        };

        match outcome {
            Ok((item, sender_waker)) => {
                if let Some(waker) = sender_waker {
                    waker.wake();
                }
                Poll::Ready(item)
            }
            Err(()) => Poll::Pending,
        }
    }

    fn close_inner(&self, incarnation: Incarnation, reason: ExitReason) {
        let (
            actor_id,
            event_reason,
            recv_waker,
            kill_waker,
            send_waiters,
            watchers,
            unread_local,
            unread_user,
            sys_queries,
            dead_letter,
        ) = {
            // Canonical lock order: `local` BEFORE `inner.state`.
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed.is_some() {
                return;
            }
            state.draining = true;
            state.closed = Some((incarnation, reason.clone()));
            let unread_local = local.drain_all();
            self.inner.local_remaining.0.store(0, Ordering::SeqCst);
            let recv_waker = state.recv_waker.take().map(|r| r.waker);
            let kill_waker = state.kill_waker.take().map(|r| r.waker);
            let send_waiters: Vec<Waker> = state.send_waiters.drain(..).map(|w| w.waker).collect();
            self.inner.has_send_waiters.store(false, Ordering::Release);
            let watchers = core::mem::take(&mut state.watchers);
            let unread_user = state.drain_all_user();
            let sys_queries: Vec<ReplyTo<ActorSysStatus>> = state.sys_queries.drain(..).collect();
            state.inspect_queued = false;
            let dead_letter = state.dead_letter.clone();
            state.system_queue.clear();
            self.inner.has_system.store(false, Ordering::Release);
            (
                state.actor_id,
                reason,
                recv_waker,
                kill_waker,
                send_waiters,
                watchers,
                unread_local,
                unread_user,
                sys_queries,
                dead_letter,
            )
        };
        drop(sys_queries);
        let unread_count = unread_local.len() + unread_user.len();
        drop(unread_local);
        drop(unread_user);
        if unread_count > 0 {
            emit_dead_letter(
                dead_letter,
                DeadLetterEvent {
                    actor_id,
                    reason: DeadLetterReason::UnreadOnClose(unread_count),
                },
            );
        }
        if let Some(waker) = recv_waker {
            waker.wake();
        }
        if let Some(waker) = kill_waker {
            waker.wake();
        }
        for waker in send_waiters {
            waker.wake();
        }
        for watcher in watchers {
            (watcher.callback)(DownEvent {
                actor_id,
                incarnation,
                reason: event_reason.clone(),
            });
        }
    }
}

/// Future returned by [`MailboxReceiver::recv`] for [`SharedMailboxRx`].
pub struct SharedRecvFuture<'a, M> {
    rx: &'a SharedMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for SharedRecvFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedRecvFuture").finish()
    }
}

impl<M> Unpin for SharedRecvFuture<'_, M> {}

impl<M> Future for SharedRecvFuture<'_, M> {
    type Output = Option<MailboxItem<M>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.rx
            .poll_recv_traced(&mut this.token, cx)
            .map(|opt| opt.map(|(item, _)| item))
    }
}

impl<M> Drop for SharedRecvFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Future returned by [`MailboxReceiver::recv_system`] for [`SharedMailboxRx`].
pub struct SharedRecvSystemFuture<'a, M> {
    rx: &'a SharedMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for SharedRecvSystemFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedRecvSystemFuture").finish()
    }
}

impl<M> Unpin for SharedRecvSystemFuture<'_, M> {}

impl<M> Future for SharedRecvSystemFuture<'_, M> {
    type Output = Option<SystemSignal>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut state = this
            .rx
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(sig) = state.pop_system() {
            if state.system_queue.is_empty() {
                this.rx.inner.has_system.store(false, Ordering::Release);
            }
            this.token = None;
            return Poll::Ready(Some(sig));
        }
        if state.closed.is_some() {
            this.token = None;
            return Poll::Ready(None);
        }
        let token = match this.token {
            Some(t) => t,
            None => {
                let t = state.alloc_waiter_id();
                this.token = Some(t);
                t
            }
        };
        let replace = match &state.recv_waker {
            Some(existing) if existing.token == token => !existing.waker.will_wake(cx.waker()),
            _ => true,
        };
        if replace {
            state.recv_waker = Some(RecvWaker {
                token,
                waker: cx.waker().clone(),
            });
        }
        Poll::Pending
    }
}

impl<M> Drop for SharedRecvSystemFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Future returned by [`MailboxReceiver::wait_for_kill`] for [`SharedMailboxRx`].
pub struct SharedKillFuture<'a, M> {
    rx: &'a SharedMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for SharedKillFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedKillFuture").finish()
    }
}

impl<M> Unpin for SharedKillFuture<'_, M> {}

impl<M> Future for SharedKillFuture<'_, M> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = this
            .rx
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.killed || state.closed.is_some() {
            this.token = None;
            return Poll::Ready(());
        }
        let token = match this.token {
            Some(t) => t,
            None => {
                let t = state.alloc_waiter_id();
                this.token = Some(t);
                t
            }
        };
        let replace = match &state.kill_waker {
            Some(existing) if existing.token == token => !existing.waker.will_wake(cx.waker()),
            _ => true,
        };
        if replace {
            state.kill_waker = Some(RecvWaker {
                token,
                waker: cx.waker().clone(),
            });
        }
        Poll::Pending
    }
}

impl<M> Drop for SharedKillFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.kill_waker.as_ref().is_some_and(|w| w.token == token) {
            state.kill_waker = None;
        }
    }
}

/// Future returned by [`MailboxReceiver::recv_traced`] for [`SharedMailboxRx`].
pub struct SharedRecvTracedFuture<'a, M> {
    rx: &'a SharedMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for SharedRecvTracedFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedRecvTracedFuture").finish()
    }
}

impl<M> Unpin for SharedRecvTracedFuture<'_, M> {}

impl<M> Future for SharedRecvTracedFuture<'_, M> {
    type Output = Option<SharedTracedItem<M>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.rx.poll_recv_traced(&mut this.token, cx)
    }
}

impl<M> Drop for SharedRecvTracedFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

impl<M: 'static> SelfMsgSender<M> for SharedMailboxTx<M> {
    fn send_self(&self, msg: M) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>>>> {
        let tx = self.clone();
        Box::pin(async move { tx.send_traced(msg, None).await })
    }

    fn send_self_traced(
        &self,
        msg: M,
        trace: Option<TraceContext>,
    ) -> Pin<Box<dyn Future<Output = Result<(), SendError<M>>>>> {
        let tx = self.clone();
        Box::pin(async move { tx.send_traced(msg, trace).await })
    }
}

impl<M: Send + 'static> MailboxReceiver<M> for SharedMailboxRx<M> {
    #[inline]
    fn try_recv_system(&self) -> Option<SystemSignal> {
        if !self.inner.has_system.load(Ordering::Acquire) {
            return None;
        }
        let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        let sig = state.pop_system();
        if state.system_queue.is_empty() {
            self.inner.has_system.store(false, Ordering::Release);
        }
        sig
    }

    #[inline]
    fn try_recv(&self) -> Option<MailboxItem<M>> {
        self.try_recv_traced().map(|(item, _)| item)
    }

    #[inline]
    fn try_recv_traced(&self) -> Option<SharedTracedItem<M>> {
        let mut trace = None;
        match self.try_recv_into(&mut trace) {
            Ok(Some(msg)) => Some((MailboxItem::User(msg), trace)),
            Ok(None) => None,
            Err(sig) => Some((MailboxItem::System(*sig), None)),
        }
    }

    #[inline]
    fn try_recv_into(
        &self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        if let Some(msg) = self.try_pop_local_fast_into(trace_out) {
            return Ok(Some(msg));
        }
        self.try_pop_slow_into(trace_out)
    }

    #[inline]
    fn recv(&self) -> impl Future<Output = Option<MailboxItem<M>>> {
        SharedRecvFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn recv_traced(&self) -> impl Future<Output = Option<SharedTracedItem<M>>> {
        SharedRecvTracedFuture {
            rx: self,
            token: None,
        }
    }

    fn take_sys_status_queries(&self) -> Vec<ReplyTo<ActorSysStatus>> {
        let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        state.inspect_queued = false;
        state.sys_queries.drain(..).collect()
    }

    #[inline]
    fn recv_system(&self) -> impl Future<Output = Option<SystemSignal>> {
        SharedRecvSystemFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn wait_for_kill(&self) -> impl Future<Output = ()> {
        SharedKillFuture {
            rx: self,
            token: None,
        }
    }

    fn mark_draining(&self) {
        let (recv_waker, drained_senders) = {
            let mut state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed.is_some() || state.draining {
                return;
            }
            state.draining = true;
            let senders: Vec<Waker> = state.send_waiters.drain(..).map(|w| w.waker).collect();
            self.inner.has_send_waiters.store(false, Ordering::Release);
            let recv = state.recv_waker.take().map(|r| r.waker);
            (recv, senders)
        };
        if let Some(waker) = recv_waker {
            waker.wake();
        }
        for waker in drained_senders {
            waker.wake();
        }
    }

    fn close(&self, incarnation: Incarnation, reason: ExitReason) {
        self.close_inner(incarnation, reason);
    }

    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        let state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        state.metrics_with(self.inner.local_remaining.0.load(Ordering::Acquire))
    }

    #[inline]
    fn user_len(&self) -> usize {
        let state = self.inner.state.0.lock().unwrap_or_else(|e| e.into_inner());
        state.total_user_len_with(self.inner.local_remaining.0.load(Ordering::Acquire))
    }

    #[inline]
    fn is_draining(&self) -> bool {
        self.inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .draining
    }

    fn self_sender(&self) -> Rc<dyn SelfMsgSender<M>>
    where
        M: 'static,
    {
        let actor_id = self
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .actor_id;
        Rc::new(SharedMailboxTx {
            actor_id,
            inner: Arc::clone(&self.inner),
        })
    }

    fn send_signal_sender(&self) -> Option<SendSignalSender> {
        let actor_id = self
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .actor_id;
        let tx = SharedMailboxTx {
            actor_id,
            inner: Arc::clone(&self.inner),
        };
        Some(std::sync::Arc::new(move |sig| {
            let _ = tx.send_system(sig);
        }))
    }

    fn self_any_ref(&self) -> Option<std::sync::Arc<dyn core::any::Any + Send + Sync>>
    where
        M: 'static,
    {
        let actor_id = self
            .inner
            .state
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .actor_id;
        let tx = SharedMailboxTx {
            actor_id,
            inner: Arc::clone(&self.inner),
        };
        Some(std::sync::Arc::new(tx))
    }
}

#[cfg(feature = "stream")]
impl<M: Send + 'static> crate::stream::StageChannel<M> for SharedMailboxTx<M> {
    #[inline]
    fn send_stage(&self, msg: M) -> impl Future<Output = Result<(), SendError<M>>> {
        self.send(msg)
    }

    #[inline]
    fn try_send_stage(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.try_send(msg)
    }

    #[inline]
    fn stop_stage(&self) {
        let _ = self.send_system(SystemSignal::Stop);
    }
}
