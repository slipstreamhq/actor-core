//! Zero-atomic, dual-lane, lazy-allocating intra-core mailbox (`!Send`).

use alloc::{boxed::Box, collections::VecDeque, rc::Rc, vec::Vec};
use core::{
    cell::RefCell,
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use crate::{
    error::{DeadLetterEvent, DeadLetterReason, ExitReason, SendError, TrySendError},
    id::{ActorId, Incarnation, WatcherId},
    mailbox::{
        DeadLetterHook, DownEvent, MailboxConfig, MailboxItem, MailboxMetrics, MailboxReceiver,
        MessagePriority, OverflowPolicy, SelfMsgSender, SystemSignal,
    },
    observer::{ActorSysStatus, MAX_PENDING_SYS_QUERIES},
    reply::ReplyTo,
    trace::{TraceContext, current_trace_context},
};

/// Callback invoked once when a watched local actor terminates.
pub type LocalWatchCallback = Box<dyn FnOnce(DownEvent)>;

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
    callback: LocalWatchCallback,
}

struct SystemPushWakes {
    recv_waker: Option<Waker>,
    kill_waker: Option<Waker>,
    drained_senders: Vec<Waker>,
}

struct LocalPriorityLanes<M> {
    high: VecDeque<M>,
    low: VecDeque<M>,
    classify: Box<dyn Fn(&M) -> MessagePriority>,
}

type TracedMailboxItem<M> = (MailboxItem<M>, Option<TraceContext>);

struct LocalTraceLanes {
    normal: VecDeque<Option<TraceContext>>,
    high: VecDeque<Option<TraceContext>>,
    low: VecDeque<Option<TraceContext>>,
}

struct LocalMailboxState<M> {
    actor_id: ActorId,
    config: MailboxConfig,
    capacity: usize,
    system_queue: VecDeque<SystemSignal>,
    user_queue: VecDeque<M>,
    priority: Option<Box<LocalPriorityLanes<M>>>,
    traces: Option<Box<LocalTraceLanes>>,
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
    dead_letter: Option<DeadLetterHook>,
}

impl<M> LocalMailboxState<M> {
    fn new(
        actor_id: ActorId,
        config: MailboxConfig,
        dead_letter: Option<DeadLetterHook>,
        priority: Option<Box<LocalPriorityLanes<M>>>,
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
    fn is_full(&self) -> bool {
        self.total_user_len() >= self.capacity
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

    fn ensure_traces(&mut self) -> &mut LocalTraceLanes {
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
            self.traces = Some(Box::new(LocalTraceLanes { normal, high, low }));
        }
        self.traces.as_mut().expect("traces initialized")
    }

    fn try_push_user(
        &mut self,
        msg: M,
        trace: Option<TraceContext>,
        allow_overflow: bool,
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
        if self.user_queue.len() >= self.capacity {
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
        if matches!(signal, SystemSignal::DrainAndStop | SystemSignal::Passivate) && !self.draining {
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

    #[inline]
    fn pop_any_into(
        &mut self,
        trace_out: &mut Option<TraceContext>,
    ) -> (Result<Option<M>, Box<SystemSignal>>, Option<Waker>) {
        if let Some(sig) = self.system_queue.pop_front() {
            return (Err(Box::new(sig)), None);
        }
        let msg = if let Some(p) = &mut self.priority {
            if let Some(m) = p.high.pop_front() {
                if let Some(tr) = &mut self.traces
                    && let Some(Some(tc)) = tr.high.pop_front()
                {
                    *trace_out = Some(tc);
                }
                Some(m)
            } else if let Some(m) = self.user_queue.pop_front() {
                if let Some(tr) = &mut self.traces
                    && let Some(Some(tc)) = tr.normal.pop_front()
                {
                    *trace_out = Some(tc);
                }
                Some(m)
            } else if let Some(m) = p.low.pop_front() {
                if let Some(tr) = &mut self.traces
                    && let Some(Some(tc)) = tr.low.pop_front()
                {
                    *trace_out = Some(tc);
                }
                Some(m)
            } else {
                None
            }
        } else if let Some(m) = self.user_queue.pop_front() {
            if let Some(tr) = &mut self.traces
                && let Some(Some(tc)) = tr.normal.pop_front()
            {
                *trace_out = Some(tc);
            }
            Some(m)
        } else {
            None
        };
        if let Some(msg) = msg {
            if self.user_queue.is_empty() {
                self.maybe_shrink_user_queue();
            }
            let sender_waker =
                if !self.send_waiters.is_empty() && !self.is_full() && self.is_accepting_user() {
                    self.send_waiters.pop_front().map(|w| w.waker)
                } else {
                    None
                };
            return (Ok(Some(msg)), sender_waker);
        }
        (Ok(None), None)
    }

    #[inline]
    fn pop_any_traced(&mut self) -> (Option<TracedMailboxItem<M>>, Option<Waker>) {
        if let Some(sig) = self.system_queue.pop_front() {
            return (Some((MailboxItem::System(sig), None)), None);
        }
        if let Some((msg, trace)) = self.pop_user_traced() {
            if self.user_queue.is_empty() {
                self.maybe_shrink_user_queue();
            }
            let sender_waker =
                if !self.send_waiters.is_empty() && !self.is_full() && self.is_accepting_user() {
                    self.send_waiters.pop_front().map(|w| w.waker)
                } else {
                    None
                };
            return (Some((MailboxItem::User(msg), trace)), sender_waker);
        }
        (None, None)
    }

    fn pop_any(&mut self) -> (Option<MailboxItem<M>>, Option<Waker>) {
        let (item, waker) = self.pop_any_traced();
        (item.map(|(m, _)| m), waker)
    }

    fn metrics(&self) -> MailboxMetrics {
        MailboxMetrics {
            user_len: self.total_user_len(),
            system_len: self.system_queue.len(),
            capacity: self.capacity,
            enqueued_total: self.enqueued_total,
            dropped_total: self.dropped_total,
            high_water_mark: self.high_water_mark,
        }
    }
}

/// Creates a connected intra-core dual-lane `(LocalMailboxTx<M>, LocalMailboxRx<M>)` pair.
pub fn local_mailbox<M>(
    actor_id: ActorId,
    config: MailboxConfig,
) -> (LocalMailboxTx<M>, LocalMailboxRx<M>) {
    local_mailbox_with_dead_letters(actor_id, config, None)
}

/// Creates a connected intra-core dual-lane mailbox pair with an optional dead-letter hook.
pub fn local_mailbox_with_dead_letters<M>(
    actor_id: ActorId,
    config: MailboxConfig,
    dead_letter: Option<DeadLetterHook>,
) -> (LocalMailboxTx<M>, LocalMailboxRx<M>) {
    let state = Rc::new(RefCell::new(LocalMailboxState::new(
        actor_id,
        config,
        dead_letter,
        None,
    )));
    (
        LocalMailboxTx {
            actor_id,
            state: Rc::clone(&state),
        },
        LocalMailboxRx { state },
    )
}

/// Creates a prioritized intra-core dual-lane mailbox pair classifying user messages
/// into [`MessagePriority::High`], [`MessagePriority::Normal`], or [`MessagePriority::Low`].
pub fn local_priority_mailbox<M>(
    actor_id: ActorId,
    config: MailboxConfig,
    dead_letter: Option<DeadLetterHook>,
    classifier: impl Fn(&M) -> MessagePriority + 'static,
) -> (LocalMailboxTx<M>, LocalMailboxRx<M>) {
    let lanes = Box::new(LocalPriorityLanes {
        high: VecDeque::new(),
        low: VecDeque::new(),
        classify: Box::new(classifier),
    });
    let state = Rc::new(RefCell::new(LocalMailboxState::new(
        actor_id,
        config,
        dead_letter,
        Some(lanes),
    )));
    (
        LocalMailboxTx {
            actor_id,
            state: Rc::clone(&state),
        },
        LocalMailboxRx { state },
    )
}

/// Cloneable, zero-atomic sending half of a [`local_mailbox`].
pub struct LocalMailboxTx<M> {
    actor_id: ActorId,
    state: Rc<RefCell<LocalMailboxState<M>>>,
}

impl<M> Clone for LocalMailboxTx<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            actor_id: self.actor_id,
            state: Rc::clone(&self.state),
        }
    }
}

impl<M> fmt::Debug for LocalMailboxTx<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalMailboxTx")
            .field("actor_id", &self.actor_id)
            .finish()
    }
}

impl<M> LocalMailboxTx<M> {
    /// Returns the logical [`ActorId`] owning this mailbox.
    #[inline]
    pub const fn actor_id(&self) -> ActorId {
        self.actor_id
    }

    /// Returns `true` if the mailbox is closed or draining new user messages.
    #[inline]
    pub fn is_closed(&self) -> bool {
        !self.state.borrow().is_accepting_user()
    }

    /// Returns a snapshot of mailbox depth and counters.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        self.state.borrow().metrics()
    }

    /// Attempts to enqueue `msg` without waiting, automatically propagating any ambient
    /// W3C [`TraceContext`] and honoring the configured [`OverflowPolicy`].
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
            let mut state = self.state.borrow_mut();
            let res = state.try_push_user(msg, trace, true);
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
                if had_evicted
                    && let Some(hook) = dead_letter
                {
                    hook(DeadLetterEvent {
                        actor_id: self.actor_id,
                        reason: DeadLetterReason::OverflowDropOldest,
                    });
                }
                if let Some(waker) = recv_waker {
                    waker.wake();
                }
                Ok(())
            }
            Err(TrySendError::Closed(msg)) => {
                if let Some(hook) = dead_letter {
                    hook(DeadLetterEvent {
                        actor_id: self.actor_id,
                        reason: DeadLetterReason::MailboxClosed,
                    });
                }
                Err(TrySendError::Closed(msg))
            }
            Err(err) => Err(err),
        }
    }

    /// Asynchronously enqueues `msg`, automatically propagating any ambient W3C [`TraceContext`].
    #[inline]
    pub fn send(&self, msg: M) -> LocalSendFuture<'_, M> {
        LocalSendFuture {
            tx: self,
            msg: Some(msg),
            trace: current_trace_context(),
            explicit_trace: false,
            waiter_id: None,
        }
    }

    /// Asynchronously enqueues `msg` alongside an explicit W3C [`TraceContext`].
    #[inline]
    pub fn send_traced(&self, msg: M, trace: Option<TraceContext>) -> LocalSendFuture<'_, M> {
        LocalSendFuture {
            tx: self,
            msg: Some(msg),
            trace,
            explicit_trace: true,
            waiter_id: None,
        }
    }

    /// Queues an out-of-band Erlang `sys:get_status` inspection probe on the priority lane.
    ///
    /// Returns `false` (dropping `reply`) if the mailbox is already closed or has reached
    /// [`MAX_PENDING_SYS_QUERIES`].
    pub fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        let (accepted, recv_waker, rejected) = {
            let mut state = self.state.borrow_mut();
            if state.closed.is_some() || state.sys_queries.len() >= MAX_PENDING_SYS_QUERIES {
                (false, None, Some(reply))
            } else {
                state.sys_queries.push_back(reply);
                let wake = if !state.inspect_queued {
                    state.inspect_queued = true;
                    state.system_queue.push_back(SystemSignal::Inspect);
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
            let mut state = self.state.borrow_mut();
            state.push_system(signal)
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

    /// Registers a watcher callback fired once when this actor terminates.
    ///
    /// If the mailbox is already closed, `callback` is invoked immediately with
    /// the recorded termination event so watchers never hang on dead actors.
    pub fn watch(&self, callback: LocalWatchCallback) -> WatcherId {
        let immediate: Option<(WatcherId, DownEvent, LocalWatchCallback)> = {
            let mut state = self.state.borrow_mut();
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

    /// Removes a previously registered watcher if the actor has not yet terminated.
    pub fn unwatch(&self, watcher_id: WatcherId) -> bool {
        let removed = {
            let mut state = self.state.borrow_mut();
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
}

/// Future returned by [`LocalMailboxTx::send`].
///
/// Properly unregisters on drop and passes on wakeups if dropped after being
/// woken so sibling senders never stall on a non-full mailbox.
pub struct LocalSendFuture<'a, M> {
    tx: &'a LocalMailboxTx<M>,
    msg: Option<M>,
    trace: Option<TraceContext>,
    explicit_trace: bool,
    waiter_id: Option<u64>,
}

impl<M> fmt::Debug for LocalSendFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalSendFuture")
            .field("actor_id", &self.tx.actor_id)
            .field("waiting", &self.waiter_id.is_some())
            .finish()
    }
}

impl<M> Unpin for LocalSendFuture<'_, M> {}

impl<M> Future for LocalSendFuture<'_, M> {
    type Output = Result<(), SendError<M>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let msg = this
            .msg
            .take()
            .expect("LocalSendFuture polled after completion");

        let trace = if this.explicit_trace {
            this.trace
        } else {
            this.trace.or_else(current_trace_context)
        };
        let (outcome, dead_letter) = {
            let mut state = this.tx.state.borrow_mut();
            let res = match state.try_push_user(msg, trace, false) {
                Ok((recv_waker, evicted)) => {
                    if let Some(id) = this.waiter_id.take()
                        && let Some(pos) = state.send_waiters.iter().position(|w| w.id == id)
                    {
                        state.send_waiters.remove(pos);
                    }
                    Ok((recv_waker, evicted))
                }
                Err(TrySendError::Closed(msg)) => {
                    if let Some(id) = this.waiter_id.take()
                        && let Some(pos) = state.send_waiters.iter().position(|w| w.id == id)
                    {
                        state.send_waiters.remove(pos);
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
                    Err(Err(msg))
                }
                Err(TrySendError::Unavailable) => {
                    unreachable!("local mailbox never returns TrySendError::Unavailable")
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
                if let Some(hook) = dead_letter {
                    hook(DeadLetterEvent {
                        actor_id: this.tx.actor_id,
                        reason: DeadLetterReason::MailboxClosed,
                    });
                }
                Poll::Ready(Err(SendError::Closed(msg)))
            }
            Err(Err(msg)) => {
                this.msg = Some(msg);
                Poll::Pending
            }
        }
    }
}

impl<M> Drop for LocalSendFuture<'_, M> {
    fn drop(&mut self) {
        let Some(id) = self.waiter_id.take() else {
            return;
        };
        let next_waker = {
            let mut state = self.tx.state.borrow_mut();
            if let Some(pos) = state.send_waiters.iter().position(|w| w.id == id) {
                state.send_waiters.remove(pos);
                None
            } else if self.msg.is_some() && (!state.is_full() || !state.is_accepting_user()) {
                state.send_waiters.pop_front().map(|w| w.waker)
            } else {
                None
            }
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

/// Receiving half of a [`local_mailbox`], owned by the actor runner task.
pub struct LocalMailboxRx<M> {
    state: Rc<RefCell<LocalMailboxState<M>>>,
}

impl<M> fmt::Debug for LocalMailboxRx<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalMailboxRx")
            .field("actor_id", &self.state.borrow().actor_id)
            .finish()
    }
}

impl<M> Drop for LocalMailboxRx<M> {
    fn drop(&mut self) {
        let already_closed = self.state.borrow().closed.is_some();
        if !already_closed {
            self.close(Incarnation::INITIAL, ExitReason::Killed);
        }
    }
}

/// Future returned by [`LocalMailboxRx::recv`].
pub struct LocalRecvFuture<'a, M> {
    rx: &'a LocalMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for LocalRecvFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRecvFuture").finish()
    }
}

impl<M> Unpin for LocalRecvFuture<'_, M> {}

impl<M> Future for LocalRecvFuture<'_, M> {
    type Output = Option<MailboxItem<M>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let outcome = {
            let mut state = this.rx.state.borrow_mut();
            let (item, sender_waker) = state.pop_any();
            if let Some(item) = item {
                this.token = None;
                Ok((Some(item), sender_waker))
            } else if state.closed.is_some() || state.draining {
                this.token = None;
                Ok((None, None))
            } else {
                let token = match this.token {
                    Some(t) => t,
                    None => {
                        let t = state.alloc_waiter_id();
                        this.token = Some(t);
                        t
                    }
                };
                let replace = match &state.recv_waker {
                    Some(existing) if existing.token == token => {
                        !existing.waker.will_wake(cx.waker())
                    }
                    _ => true,
                };
                if replace {
                    state.recv_waker = Some(RecvWaker {
                        token,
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
}

impl<M> Drop for LocalRecvFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.state.borrow_mut();
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Future returned by [`MailboxReceiver::recv_traced`] for [`LocalMailboxRx`].
pub struct LocalRecvTracedFuture<'a, M> {
    rx: &'a LocalMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for LocalRecvTracedFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRecvTracedFuture").finish()
    }
}

impl<M> Unpin for LocalRecvTracedFuture<'_, M> {}

impl<M> Future for LocalRecvTracedFuture<'_, M> {
    type Output = Option<(MailboxItem<M>, Option<TraceContext>)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let outcome = {
            let mut state = this.rx.state.borrow_mut();
            let (item, sender_waker) = state.pop_any_traced();
            if let Some(item) = item {
                this.token = None;
                Ok((Some(item), sender_waker))
            } else if state.closed.is_some() || state.draining {
                this.token = None;
                Ok((None, None))
            } else {
                let token = match this.token {
                    Some(t) => t,
                    None => {
                        let t = state.alloc_waiter_id();
                        this.token = Some(t);
                        t
                    }
                };
                let replace = match &state.recv_waker {
                    Some(existing) if existing.token == token => {
                        !existing.waker.will_wake(cx.waker())
                    }
                    _ => true,
                };
                if replace {
                    state.recv_waker = Some(RecvWaker {
                        token,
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
}

impl<M> Drop for LocalRecvTracedFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.state.borrow_mut();
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Future returned by [`MailboxReceiver::recv_system`] for [`LocalMailboxRx`].
pub struct LocalRecvSystemFuture<'a, M> {
    rx: &'a LocalMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for LocalRecvSystemFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRecvSystemFuture").finish()
    }
}

impl<M> Unpin for LocalRecvSystemFuture<'_, M> {}

impl<M> Future for LocalRecvSystemFuture<'_, M> {
    type Output = Option<SystemSignal>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut state = this.rx.state.borrow_mut();
        if let Some(sig) = state.pop_system() {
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

impl<M> Drop for LocalRecvSystemFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.state.borrow_mut();
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Future returned by [`MailboxReceiver::wait_for_kill`] for [`LocalMailboxRx`].
pub struct LocalKillFuture<'a, M> {
    rx: &'a LocalMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for LocalKillFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalKillFuture").finish()
    }
}

impl<M> Unpin for LocalKillFuture<'_, M> {}

impl<M> Future for LocalKillFuture<'_, M> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = this.rx.state.borrow_mut();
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

impl<M> Drop for LocalKillFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.state.borrow_mut();
        if state.kill_waker.as_ref().is_some_and(|w| w.token == token) {
            state.kill_waker = None;
        }
    }
}

impl<M: 'static> SelfMsgSender<M> for LocalMailboxTx<M> {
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

impl<M> MailboxReceiver<M> for LocalMailboxRx<M> {
    #[inline]
    fn try_recv_system(&self) -> Option<SystemSignal> {
        self.state.borrow_mut().pop_system()
    }

    #[inline]
    fn try_recv(&self) -> Option<MailboxItem<M>> {
        self.try_recv_traced().map(|(item, _)| item)
    }

    #[inline]
    fn try_recv_traced(&self) -> Option<(MailboxItem<M>, Option<TraceContext>)> {
        let (item, sender_waker) = {
            let mut state = self.state.borrow_mut();
            state.pop_any_traced()
        };
        if let Some(waker) = sender_waker {
            waker.wake();
        }
        item
    }

    #[inline]
    fn try_recv_into(
        &self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        let (res, sender_waker) = {
            let mut state = self.state.borrow_mut();
            state.pop_any_into(trace_out)
        };
        if let Some(waker) = sender_waker {
            waker.wake();
        }
        res
    }

    #[inline]
    fn recv(&self) -> impl Future<Output = Option<MailboxItem<M>>> {
        LocalRecvFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn recv_traced(&self) -> impl Future<Output = Option<(MailboxItem<M>, Option<TraceContext>)>> {
        LocalRecvTracedFuture {
            rx: self,
            token: None,
        }
    }

    fn take_sys_status_queries(&self) -> Vec<ReplyTo<ActorSysStatus>> {
        let mut state = self.state.borrow_mut();
        state.inspect_queued = false;
        state.sys_queries.drain(..).collect()
    }

    #[inline]
    fn recv_system(&self) -> impl Future<Output = Option<SystemSignal>> {
        LocalRecvSystemFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn wait_for_kill(&self) -> impl Future<Output = ()> {
        LocalKillFuture {
            rx: self,
            token: None,
        }
    }

    fn mark_draining(&self) {
        let (recv_waker, drained_senders) = {
            let mut state = self.state.borrow_mut();
            if state.closed.is_some() || state.draining {
                return;
            }
            state.draining = true;
            let senders: Vec<Waker> = state.send_waiters.drain(..).map(|w| w.waker).collect();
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
        let (
            actor_id,
            event_reason,
            recv_waker,
            kill_waker,
            send_waiters,
            watchers,
            unread_user,
            sys_queries,
            dead_letter,
        ) = {
            let mut state = self.state.borrow_mut();
            if state.closed.is_some() {
                return;
            }
            state.draining = true;
            state.closed = Some((incarnation, reason.clone()));
            let recv_waker = state.recv_waker.take().map(|r| r.waker);
            let kill_waker = state.kill_waker.take().map(|r| r.waker);
            let send_waiters: Vec<Waker> = state.send_waiters.drain(..).map(|w| w.waker).collect();
            let watchers = core::mem::take(&mut state.watchers);
            let unread_user = state.drain_all_user();
            let sys_queries: Vec<ReplyTo<ActorSysStatus>> = state.sys_queries.drain(..).collect();
            state.inspect_queued = false;
            let dead_letter = state.dead_letter.clone();
            state.system_queue.clear();
            (
                state.actor_id,
                reason,
                recv_waker,
                kill_waker,
                send_waiters,
                watchers,
                unread_user,
                sys_queries,
                dead_letter,
            )
        };
        drop(sys_queries);
        let unread_count = unread_user.len();
        drop(unread_user);
        if unread_count > 0
            && let Some(hook) = dead_letter
        {
            hook(DeadLetterEvent {
                actor_id,
                reason: DeadLetterReason::UnreadOnClose(unread_count),
            });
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

    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        self.state.borrow().metrics()
    }

    #[inline]
    fn user_len(&self) -> usize {
        self.state.borrow().total_user_len()
    }

    #[inline]
    fn is_draining(&self) -> bool {
        self.state.borrow().draining
    }

    fn self_sender(&self) -> Rc<dyn SelfMsgSender<M>>
    where
        M: 'static,
    {
        let actor_id = self.state.borrow().actor_id;
        Rc::new(LocalMailboxTx {
            actor_id,
            state: Rc::clone(&self.state),
        })
    }
}
