//! Zero-atomic, dual-lane, lazy-allocating intra-core mailbox (`!Send`).

use alloc::{boxed::Box, collections::VecDeque, rc::Rc, vec::Vec};
use core::{
    cell::{Cell, RefCell},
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
        MailboxRecvItem, MessagePriority, OverflowPolicy, SelfMsgSender, SystemSignal,
        TrackedMailbox,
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

const FLAG_DRAINING: u8 = 1 << 0;
const FLAG_KILLED: u8 = 1 << 1;
const FLAG_CLOSED: u8 = 1 << 2;
const FLAG_HAS_PRIORITY: u8 = 1 << 3;
const FLAG_HAS_TRACES: u8 = 1 << 4;
const FLAG_DROP_OLDEST: u8 = 1 << 5;
const CLOSED_REASON_SHIFT: u8 = 6;
const CLOSED_REASON_MASK: u8 = 0b11 << CLOSED_REASON_SHIFT;
const CLOSED_NORMAL: u8 = 0b01 << CLOSED_REASON_SHIFT;
const CLOSED_PASSIVATED: u8 = 0b10 << CLOSED_REASON_SHIFT;
const CLOSED_KILLED: u8 = 0b11 << CLOSED_REASON_SHIFT;

const CTRL_NONE: u8 = 0;
const CTRL_STOP: u8 = 1;
const CTRL_DRAIN_AND_STOP: u8 = 2;
const CTRL_PASSIVATE: u8 = 3;
const CTRL_KILL: u8 = 4;
const CTRL_INSPECT: u8 = 5;
const CTRL_QUEUED: u8 = 6;

#[inline]
const fn simple_ctrl_code(signal: &SystemSignal) -> u8 {
    match signal {
        SystemSignal::Stop => CTRL_STOP,
        SystemSignal::DrainAndStop => CTRL_DRAIN_AND_STOP,
        SystemSignal::Passivate => CTRL_PASSIVATE,
        SystemSignal::Kill => CTRL_KILL,
        SystemSignal::Inspect => CTRL_INSPECT,
        SystemSignal::Down(_) | SystemSignal::Exit(_) | SystemSignal::Timer(_) => CTRL_NONE,
    }
}

#[inline]
fn decode_simple_ctrl(code: u8) -> SystemSignal {
    match code {
        CTRL_STOP => SystemSignal::Stop,
        CTRL_DRAIN_AND_STOP => SystemSignal::DrainAndStop,
        CTRL_PASSIVATE => SystemSignal::Passivate,
        CTRL_KILL => SystemSignal::Kill,
        CTRL_INSPECT => SystemSignal::Inspect,
        _ => unreachable!("invalid inline control signal code"),
    }
}

struct LocalMailboxCold<M> {
    priority: Option<Box<LocalPriorityLanes<M>>>,
    traces: Option<Box<LocalTraceLanes>>,
    system_queue: VecDeque<SystemSignal>,
    send_waiters: VecDeque<SendWaiter>,
    sys_queries: VecDeque<ReplyTo<ActorSysStatus>>,
    inspect_queued: bool,
    kill_waker: Option<RecvWaker>,
    watchers: Vec<WatcherEntry>,
    closed: Option<(Incarnation, ExitReason)>,
    dropped_total: u64,
    next_watcher_id: u64,
}

impl<M> LocalMailboxCold<M> {
    fn new(priority: Option<Box<LocalPriorityLanes<M>>>) -> Self {
        Self {
            priority,
            traces: None,
            system_queue: VecDeque::new(),
            send_waiters: VecDeque::new(),
            sys_queries: VecDeque::new(),
            inspect_queued: false,
            kill_waker: None,
            watchers: Vec::new(),
            closed: None,
            dropped_total: 0,
            next_watcher_id: 1,
        }
    }
}

struct LocalMailboxState<M> {
    user_queue: VecDeque<M>,
    recv_waker: Option<RecvWaker>,
    capacity: usize,
    enqueued_total: u64,
    high_water_mark: usize,
    shrink_threshold: usize,
    next_waiter_id: u64,
    cold: Option<Box<LocalMailboxCold<M>>>,
    flags: u8,
    pending_ctrl: u8,
    has_send_waiters: bool,
}

struct LocalMailboxInner<M> {
    actor_id: ActorId,
    dead_letter: Option<DeadLetterHook>,
    state: RefCell<LocalMailboxState<M>>,
}

impl<M> LocalMailboxState<M> {
    fn new(config: MailboxConfig, priority: Option<Box<LocalPriorityLanes<M>>>) -> Self {
        let capacity = config.effective_capacity();
        let mut flags = 0u8;
        if config.overflow == OverflowPolicy::DropOldest {
            flags |= FLAG_DROP_OLDEST;
        }
        let cold = if priority.is_some() {
            flags |= FLAG_HAS_PRIORITY;
            Some(Box::new(LocalMailboxCold::new(priority)))
        } else {
            None
        };
        Self {
            user_queue: VecDeque::new(),
            recv_waker: None,
            capacity,
            enqueued_total: 0,
            high_water_mark: 0,
            shrink_threshold: config.shrink_threshold.unwrap_or(usize::MAX),
            next_waiter_id: 1,
            cold,
            flags,
            pending_ctrl: CTRL_NONE,
            has_send_waiters: false,
        }
    }

    #[inline]
    fn cold_mut(&mut self) -> &mut LocalMailboxCold<M> {
        self.cold
            .get_or_insert_with(|| Box::new(LocalMailboxCold::new(None)))
    }

    #[inline]
    fn is_closed(&self) -> bool {
        (self.flags & FLAG_CLOSED) != 0
    }

    #[inline]
    fn is_draining(&self) -> bool {
        (self.flags & FLAG_DRAINING) != 0
    }

    #[inline]
    fn is_killed(&self) -> bool {
        (self.flags & FLAG_KILLED) != 0
    }

    #[inline]
    fn has_priority(&self) -> bool {
        (self.flags & FLAG_HAS_PRIORITY) != 0
    }

    #[inline]
    fn has_traces(&self) -> bool {
        (self.flags & FLAG_HAS_TRACES) != 0
    }

    #[inline]
    fn is_drop_oldest(&self) -> bool {
        (self.flags & FLAG_DROP_OLDEST) != 0
    }

    #[inline]
    fn is_accepting_user(&self) -> bool {
        (self.flags & (FLAG_CLOSED | FLAG_DRAINING)) == 0
    }

    #[inline]
    fn total_user_len(&self) -> usize {
        if !self.has_priority() {
            return self.user_queue.len();
        }
        self.user_queue.len()
            + self
                .cold
                .as_ref()
                .and_then(|c| c.priority.as_ref())
                .map_or(0, |p| p.high.len() + p.low.len())
    }

    #[inline]
    fn has_system(&self) -> bool {
        self.pending_ctrl != CTRL_NONE
    }

    fn system_len(&self) -> usize {
        match self.pending_ctrl {
            CTRL_NONE => 0,
            CTRL_QUEUED => self.cold.as_ref().map_or(0, |c| c.system_queue.len()),
            _ => 1,
        }
    }

    fn enqueue_system_signal(&mut self, signal: SystemSignal) {
        if self.pending_ctrl == CTRL_NONE {
            let code = simple_ctrl_code(&signal);
            if code != CTRL_NONE {
                self.pending_ctrl = code;
                return;
            }
            self.cold_mut().system_queue.push_back(signal);
            self.pending_ctrl = CTRL_QUEUED;
        } else if self.pending_ctrl == CTRL_QUEUED {
            self.cold_mut().system_queue.push_back(signal);
        } else {
            let first = decode_simple_ctrl(self.pending_ctrl);
            let cold = self.cold_mut();
            cold.system_queue.push_back(first);
            cold.system_queue.push_back(signal);
            self.pending_ctrl = CTRL_QUEUED;
        }
    }

    fn clear_system(&mut self) {
        if self.pending_ctrl == CTRL_QUEUED
            && let Some(cold) = &mut self.cold
        {
            cold.system_queue.clear();
        }
        self.pending_ctrl = CTRL_NONE;
    }

    #[cold]
    #[inline(never)]
    fn update_or_push_send_waiter(&mut self, id: u64, waker: &Waker) {
        let cold = self.cold_mut();
        if let Some(entry) = cold.send_waiters.iter_mut().find(|w| w.id == id) {
            if !entry.waker.will_wake(waker) {
                entry.waker = waker.clone();
            }
        } else {
            cold.send_waiters.push_back(SendWaiter {
                id,
                waker: waker.clone(),
            });
        }
        self.has_send_waiters = true;
    }

    #[cold]
    #[inline(never)]
    fn push_new_send_waiter(&mut self, waker: &Waker) -> u64 {
        let id = self.alloc_waiter_id();
        self.cold_mut().send_waiters.push_back(SendWaiter {
            id,
            waker: waker.clone(),
        });
        self.has_send_waiters = true;
        id
    }

    #[cold]
    #[inline(never)]
    fn remove_send_waiter(&mut self, id: u64) -> bool {
        if !self.has_send_waiters {
            return false;
        }
        let Some(cold) = &mut self.cold else {
            self.has_send_waiters = false;
            return false;
        };
        if let Some(pos) = cold.send_waiters.iter().position(|w| w.id == id) {
            cold.send_waiters.remove(pos);
            self.has_send_waiters = !cold.send_waiters.is_empty();
            true
        } else {
            false
        }
    }

    #[cold]
    #[inline(never)]
    fn pop_send_waiter(&mut self) -> Option<Waker> {
        if !self.has_send_waiters {
            return None;
        }
        let Some(cold) = &mut self.cold else {
            self.has_send_waiters = false;
            return None;
        };
        let w = cold.send_waiters.pop_front().map(|w| w.waker);
        self.has_send_waiters = !cold.send_waiters.is_empty();
        w
    }

    #[inline]
    fn drain_send_waiters(&mut self) -> Vec<Waker> {
        if !self.has_send_waiters {
            return Vec::new();
        }
        self.drain_send_waiters_cold()
    }

    #[cold]
    #[inline(never)]
    fn drain_send_waiters_cold(&mut self) -> Vec<Waker> {
        self.has_send_waiters = false;
        self.cold
            .as_mut()
            .map_or_else(Vec::new, |c| c.send_waiters.drain(..).map(|w| w.waker).collect())
    }

    #[inline]
    fn is_idle_empty(&self) -> bool {
        !self.has_system()
            && self.total_user_len() == 0
            && (self.flags & (FLAG_DRAINING | FLAG_CLOSED)) == 0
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

    fn closed_event(&self) -> Option<(Incarnation, ExitReason)> {
        if !self.is_closed() {
            return None;
        }
        if let Some(c) = &self.cold
            && let Some(closed) = &c.closed
        {
            return Some(closed.clone());
        }
        match self.flags & CLOSED_REASON_MASK {
            CLOSED_NORMAL => Some((Incarnation::INITIAL, ExitReason::Normal)),
            CLOSED_PASSIVATED => Some((Incarnation::INITIAL, ExitReason::Passivated)),
            CLOSED_KILLED => Some((Incarnation::INITIAL, ExitReason::Killed)),
            _ => unreachable!("closed local mailbox always records reason"),
        }
    }

    #[inline]
    fn maybe_shrink_user_queue(&mut self) {
        let threshold = self.shrink_threshold;
        if threshold == usize::MAX {
            return;
        }
        if self.user_queue.is_empty() && self.user_queue.capacity() > threshold {
            self.user_queue = VecDeque::new();
        }
        if (self.flags & (FLAG_HAS_PRIORITY | FLAG_HAS_TRACES)) != 0
            && let Some(cold) = &mut self.cold
        {
            if let Some(p) = &mut cold.priority {
                if p.high.is_empty() && p.high.capacity() > threshold {
                    p.high = VecDeque::new();
                }
                if p.low.is_empty() && p.low.capacity() > threshold {
                    p.low = VecDeque::new();
                }
            }
            if let Some(tr) = &cold.traces
                && tr.normal.is_empty()
                && tr.high.is_empty()
                && tr.low.is_empty()
                && (tr.normal.capacity() > threshold
                    || tr.high.capacity() > threshold
                    || tr.low.capacity() > threshold)
            {
                cold.traces = None;
                self.flags &= !FLAG_HAS_TRACES;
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

    #[cold]
    fn ensure_traces(&mut self) {
        if self.has_traces() {
            return;
        }
        let normal_len = self.user_queue.len();
        let cold = self.cold_mut();
        if cold.traces.is_none() {
            let mut normal = VecDeque::with_capacity(normal_len + 1);
            normal.resize(normal_len, None);
            let (high_len, low_len) = cold
                .priority
                .as_ref()
                .map_or((0, 0), |p| (p.high.len(), p.low.len()));
            let mut high = VecDeque::with_capacity(high_len);
            high.resize(high_len, None);
            let mut low = VecDeque::with_capacity(low_len);
            low.resize(low_len, None);
            cold.traces = Some(Box::new(LocalTraceLanes { normal, high, low }));
        }
        self.flags |= FLAG_HAS_TRACES;
    }

    #[cold]
    fn try_push_user_priority(
        &mut self,
        msg: M,
        trace: Option<&TraceContext>,
        allow_overflow: bool,
    ) -> Result<(Option<Waker>, Option<M>), TrySendError<M>> {
        let prio = {
            let p = self
                .cold
                .as_ref()
                .and_then(|c| c.priority.as_ref())
                .expect("checked");
            (p.classify)(&msg)
        };
        let mut evicted = None;
        let full = self.total_user_len() >= self.capacity;
        if full {
            if allow_overflow && self.is_drop_oldest() {
                let cold = self.cold.as_mut().expect("checked");
                let p = cold.priority.as_mut().expect("checked");
                evicted = match prio {
                    MessagePriority::Low => {
                        let e = p.low.pop_front();
                        if e.is_some()
                            && let Some(tr) = &mut cold.traces
                        {
                            let _ = tr.low.pop_front();
                        }
                        e
                    }
                    MessagePriority::Normal => {
                        if let Some(e) = p.low.pop_front() {
                            if let Some(tr) = &mut cold.traces {
                                let _ = tr.low.pop_front();
                            }
                            Some(e)
                        } else {
                            let e = self.user_queue.pop_front();
                            if e.is_some()
                                && let Some(tr) = &mut cold.traces
                            {
                                let _ = tr.normal.pop_front();
                            }
                            e
                        }
                    }
                    MessagePriority::High => {
                        if let Some(e) = p.low.pop_front() {
                            if let Some(tr) = &mut cold.traces {
                                let _ = tr.low.pop_front();
                            }
                            Some(e)
                        } else if let Some(e) = self.user_queue.pop_front() {
                            if let Some(tr) = &mut cold.traces {
                                let _ = tr.normal.pop_front();
                            }
                            Some(e)
                        } else {
                            let e = p.high.pop_front();
                            if e.is_some()
                                && let Some(tr) = &mut cold.traces
                            {
                                let _ = tr.high.pop_front();
                            }
                            e
                        }
                    }
                };
                cold.dropped_total = cold.dropped_total.saturating_add(1);
                if evicted.is_none() {
                    return Ok((None, Some(msg)));
                }
            } else {
                return Err(TrySendError::Full(msg));
            }
        }
        if trace.is_some() {
            self.ensure_traces();
        }
        let tc = trace.copied();
        let cold = self.cold.as_mut().expect("checked");
        match prio {
            MessagePriority::High => {
                cold.priority.as_mut().expect("checked").high.push_back(msg);
                if let Some(tr) = &mut cold.traces {
                    tr.high.push_back(tc);
                }
            }
            MessagePriority::Normal => {
                self.user_queue.push_back(msg);
                if let Some(tr) = &mut cold.traces {
                    tr.normal.push_back(tc);
                }
            }
            MessagePriority::Low => {
                cold.priority.as_mut().expect("checked").low.push_back(msg);
                if let Some(tr) = &mut cold.traces {
                    tr.low.push_back(tc);
                }
            }
        }
        self.record_enqueue();
        let recv_waker = self.recv_waker.take().map(|r| r.waker);
        Ok((recv_waker, evicted))
    }

    #[cold]
    #[inline(never)]
    fn evict_oldest_user(&mut self) -> Option<M> {
        let evicted = self.user_queue.pop_front();
        if evicted.is_some()
            && self.has_traces()
            && let Some(cold) = &mut self.cold
            && let Some(tr) = &mut cold.traces
        {
            let _ = tr.normal.pop_front();
        }
        let cold = self.cold_mut();
        cold.dropped_total = cold.dropped_total.saturating_add(1);
        evicted
    }

    #[inline]
    fn try_push_user(
        &mut self,
        msg: M,
        trace: Option<&TraceContext>,
        allow_overflow: bool,
    ) -> Result<(Option<Waker>, Option<M>), TrySendError<M>> {
        if !self.is_accepting_user() {
            return Err(TrySendError::Closed(msg));
        }

        if self.has_priority() {
            return self.try_push_user_priority(msg, trace, allow_overflow);
        }

        let mut evicted = None;
        if self.user_queue.len() >= self.capacity {
            if allow_overflow && self.is_drop_oldest() {
                evicted = self.evict_oldest_user();
            } else {
                return Err(TrySendError::Full(msg));
            }
        }
        if trace.is_some() {
            self.ensure_traces();
        }
        self.user_queue.push_back(msg);
        if self.has_traces()
            && let Some(cold) = &mut self.cold
            && let Some(tr) = &mut cold.traces
        {
            tr.normal.push_back(trace.copied());
        }
        let len = self.user_queue.len();
        self.record_enqueue_len(len);
        let recv_waker = self.recv_waker.take().map(|r| r.waker);
        Ok((recv_waker, evicted))
    }

    fn push_system(&mut self, signal: SystemSignal) -> Result<SystemPushWakes, SystemSignal> {
        if self.is_closed() {
            return Err(signal);
        }
        let mut drained_senders = Vec::new();
        let mut kill_waker = None;
        if matches!(signal, SystemSignal::DrainAndStop | SystemSignal::Passivate)
            && !self.is_draining()
        {
            self.flags |= FLAG_DRAINING;
            drained_senders = self.drain_send_waiters();
        }
        if matches!(signal, SystemSignal::Kill) {
            self.flags |= FLAG_KILLED;
            if let Some(cold) = &mut self.cold {
                kill_waker = cold.kill_waker.take().map(|r| r.waker);
            }
        }
        self.enqueue_system_signal(signal);
        let recv_waker = self.recv_waker.take().map(|r| r.waker);
        Ok(SystemPushWakes {
            recv_waker,
            kill_waker,
            drained_senders,
        })
    }

    #[inline]
    fn pop_system(&mut self) -> Option<SystemSignal> {
        if self.pending_ctrl == CTRL_NONE {
            return None;
        }
        self.pop_system_cold()
    }

    #[cold]
    #[inline(never)]
    fn pop_system_cold(&mut self) -> Option<SystemSignal> {
        let code = self.pending_ctrl;
        if code != CTRL_QUEUED {
            self.pending_ctrl = CTRL_NONE;
            return Some(decode_simple_ctrl(code));
        }
        let cold = self.cold.as_mut()?;
        let sig = cold.system_queue.pop_front();
        if cold.system_queue.is_empty() {
            self.pending_ctrl = CTRL_NONE;
        }
        sig
    }

    #[cold]
    fn pop_user_priority_into(&mut self, trace_out: &mut Option<TraceContext>) -> Option<M> {
        let cold = self.cold.as_mut()?;
        let p = cold.priority.as_mut()?;
        if let Some(m) = p.high.pop_front() {
            if let Some(tr) = &mut cold.traces
                && let Some(Some(tc)) = tr.high.pop_front()
            {
                *trace_out = Some(tc);
            }
            Some(m)
        } else if let Some(m) = self.user_queue.pop_front() {
            if let Some(tr) = &mut cold.traces
                && let Some(Some(tc)) = tr.normal.pop_front()
            {
                *trace_out = Some(tc);
            }
            Some(m)
        } else if let Some(m) = p.low.pop_front() {
            if let Some(tr) = &mut cold.traces
                && let Some(Some(tc)) = tr.low.pop_front()
            {
                *trace_out = Some(tc);
            }
            Some(m)
        } else {
            None
        }
    }

    #[inline]
    fn pop_user_into(&mut self, trace_out: &mut Option<TraceContext>) -> Option<M> {
        if self.has_priority() {
            return self.pop_user_priority_into(trace_out);
        }
        let msg = self.user_queue.pop_front()?;
        if self.has_traces()
            && let Some(cold) = &mut self.cold
            && let Some(tr) = &mut cold.traces
            && let Some(Some(tc)) = tr.normal.pop_front()
        {
            *trace_out = Some(tc);
        }
        Some(msg)
    }

    fn drain_all_user(&mut self) -> Vec<M> {
        let mut out = Vec::with_capacity(self.total_user_len());
        if let Some(cold) = &mut self.cold {
            if let Some(p) = &mut cold.priority {
                out.extend(p.high.drain(..));
            }
            out.extend(self.user_queue.drain(..));
            if let Some(p) = &mut cold.priority {
                out.extend(p.low.drain(..));
            }
            cold.traces = None;
            self.flags &= !FLAG_HAS_TRACES;
        } else {
            out.extend(self.user_queue.drain(..));
        }
        out
    }

    #[inline]
    fn pop_any_recv_item(&mut self) -> (Option<MailboxRecvItem<M>>, Option<Waker>) {
        if let Some(sig) = self.pop_system() {
            return (Some(MailboxRecvItem::System(Box::new(sig))), None);
        }
        if !self.has_priority() && !self.has_traces() {
            let Some(msg) = self.user_queue.pop_front() else {
                return (None, None);
            };
            if self.user_queue.is_empty() {
                self.maybe_shrink_user_queue();
            }
            let sender_waker = if self.has_send_waiters && !self.is_full() && self.is_accepting_user()
            {
                self.pop_send_waiter()
            } else {
                None
            };
            return (Some(MailboxRecvItem::User(msg)), sender_waker);
        }
        self.pop_any_recv_item_cold()
    }

    #[cold]
    #[inline(never)]
    fn pop_any_recv_item_cold(&mut self) -> (Option<MailboxRecvItem<M>>, Option<Waker>) {
        let mut trace = None;
        let Some(msg) = self.pop_user_into(&mut trace) else {
            return (None, None);
        };
        if self.user_queue.is_empty() {
            self.maybe_shrink_user_queue();
        }
        let sender_waker = if self.has_send_waiters && !self.is_full() && self.is_accepting_user() {
            self.pop_send_waiter()
        } else {
            None
        };
        let item = match trace {
            None => MailboxRecvItem::User(msg),
            Some(tc) => MailboxRecvItem::UserTraced(Box::new((msg, tc))),
        };
        (Some(item), sender_waker)
    }

    #[inline]
    fn pop_any_into(
        &mut self,
        trace_out: &mut Option<TraceContext>,
    ) -> (Result<Option<M>, Box<SystemSignal>>, Option<Waker>) {
        if let Some(sig) = self.pop_system() {
            return (Err(Box::new(sig)), None);
        }
        if let Some(msg) = self.pop_user_into(trace_out) {
            if self.user_queue.is_empty() {
                self.maybe_shrink_user_queue();
            }
            let sender_waker = if self.has_send_waiters && !self.is_full() && self.is_accepting_user()
            {
                self.pop_send_waiter()
            } else {
                None
            };
            return (Ok(Some(msg)), sender_waker);
        }
        (Ok(None), None)
    }

    #[inline]
    fn pop_any_traced(&mut self) -> (Option<TracedMailboxItem<M>>, Option<Waker>) {
        if let Some(sig) = self.pop_system() {
            return (Some((MailboxItem::System(sig), None)), None);
        }
        let mut trace = None;
        if let Some(msg) = self.pop_user_into(&mut trace) {
            if self.user_queue.is_empty() {
                self.maybe_shrink_user_queue();
            }
            let sender_waker = if self.has_send_waiters && !self.is_full() && self.is_accepting_user()
            {
                self.pop_send_waiter()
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
            system_len: self.system_len(),
            capacity: self.capacity,
            enqueued_total: self.enqueued_total,
            dropped_total: self.cold.as_ref().map_or(0, |c| c.dropped_total),
            high_water_mark: self.high_water_mark,
        }
    }
}

impl<M> LocalMailboxInner<M> {
    fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        let (accepted, recv_waker, rejected) = {
            let mut state = self.state.borrow_mut();
            let pending_len = state.cold.as_ref().map_or(0, |c| c.sys_queries.len());
            if state.is_closed() || pending_len >= MAX_PENDING_SYS_QUERIES {
                (false, None, Some(reply))
            } else {
                let need_signal = {
                    let cold = state.cold_mut();
                    cold.sys_queries.push_back(reply);
                    if !cold.inspect_queued {
                        cold.inspect_queued = true;
                        true
                    } else {
                        false
                    }
                };
                let wake = if need_signal {
                    state.enqueue_system_signal(SystemSignal::Inspect);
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

    fn send_system(&self, signal: SystemSignal) -> Result<(), SystemSignal> {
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
}

impl<M> TrackedMailbox for LocalMailboxInner<M> {
    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        self.state.borrow().metrics()
    }

    #[inline]
    fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        LocalMailboxInner::request_sys_status(self, reply)
    }

    #[inline]
    fn drain_and_stop(&self) {
        let _ = self.send_system(SystemSignal::DrainAndStop);
    }

    #[inline]
    fn kill(&self) {
        let _ = self.send_system(SystemSignal::Kill);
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
    let inner = Rc::new(LocalMailboxInner {
        actor_id,
        dead_letter,
        state: RefCell::new(LocalMailboxState::new(config, None)),
    });
    (
        LocalMailboxTx {
            actor_id,
            inner: Rc::clone(&inner),
        },
        LocalMailboxRx {
            inner,
            drained_empty: Cell::new(false),
        },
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
    let inner = Rc::new(LocalMailboxInner {
        actor_id,
        dead_letter,
        state: RefCell::new(LocalMailboxState::new(config, Some(lanes))),
    });
    (
        LocalMailboxTx {
            actor_id,
            inner: Rc::clone(&inner),
        },
        LocalMailboxRx {
            inner,
            drained_empty: Cell::new(false),
        },
    )
}

/// Cloneable, zero-atomic sending half of a [`local_mailbox`].
pub struct LocalMailboxTx<M> {
    actor_id: ActorId,
    inner: Rc<LocalMailboxInner<M>>,
}

impl<M> Clone for LocalMailboxTx<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            actor_id: self.actor_id,
            inner: Rc::clone(&self.inner),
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

    /// Returns a type-erased [`TrackedMailbox`] handle backed by this mailbox with zero
    /// additional heap allocation.
    #[inline]
    pub fn tracked_handle(&self) -> Rc<dyn TrackedMailbox>
    where
        M: 'static,
    {
        Rc::clone(&self.inner) as Rc<dyn TrackedMailbox>
    }

    /// Returns `true` if the mailbox is closed or draining new user messages.
    #[inline]
    pub fn is_closed(&self) -> bool {
        !self.inner.state.borrow().is_accepting_user()
    }

    /// Returns a snapshot of mailbox depth and counters.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        self.inner.state.borrow().metrics()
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
        let result = {
            let mut state = self.inner.state.borrow_mut();
            state.try_push_user(msg, trace.as_ref(), true)
        };
        match result {
            Ok((recv_waker, evicted)) => {
                if evicted.is_some() {
                    drop(evicted);
                    if let Some(hook) = &self.inner.dead_letter {
                        hook(DeadLetterEvent {
                            actor_id: self.actor_id,
                            reason: DeadLetterReason::OverflowDropOldest,
                        });
                    }
                }
                if let Some(waker) = recv_waker {
                    waker.wake();
                }
                Ok(())
            }
            Err(TrySendError::Closed(msg)) => {
                if let Some(hook) = &self.inner.dead_letter {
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
        self.inner.request_sys_status(reply)
    }

    /// Enqueues a high-priority [`SystemSignal`] ahead of user messages.
    pub fn send_system(&self, signal: SystemSignal) -> Result<(), SystemSignal> {
        self.inner.send_system(signal)
    }

    /// Registers a watcher callback fired once when this actor terminates.
    ///
    /// If the mailbox is already closed, `callback` is invoked immediately with
    /// the recorded termination event so watchers never hang on dead actors.
    pub fn watch(&self, callback: LocalWatchCallback) -> WatcherId {
        let immediate: Option<(WatcherId, DownEvent, LocalWatchCallback)> = {
            let mut state = self.inner.state.borrow_mut();
            if let Some((incarnation, reason)) = state.closed_event() {
                let id = {
                    let cold = state.cold_mut();
                    let id = WatcherId(cold.next_watcher_id);
                    cold.next_watcher_id = cold.next_watcher_id.wrapping_add(1).max(1);
                    id
                };
                Some((
                    id,
                    DownEvent {
                        actor_id: self.actor_id,
                        incarnation,
                        reason,
                    },
                    callback,
                ))
            } else {
                let cold = state.cold_mut();
                let id = WatcherId(cold.next_watcher_id);
                cold.next_watcher_id = cold.next_watcher_id.wrapping_add(1).max(1);
                cold.watchers.push(WatcherEntry { id, callback });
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
            let mut state = self.inner.state.borrow_mut();
            state.cold.as_mut().and_then(|cold| {
                cold.watchers
                    .iter()
                    .position(|w| w.id == watcher_id)
                    .map(|idx| cold.watchers.swap_remove(idx))
            })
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
        let outcome = {
            let mut state = this.tx.inner.state.borrow_mut();
            match state.try_push_user(msg, trace.as_ref(), false) {
                Ok((recv_waker, evicted)) => {
                    if let Some(id) = this.waiter_id.take() {
                        state.remove_send_waiter(id);
                    }
                    Ok((recv_waker, evicted))
                }
                Err(TrySendError::Closed(msg)) => {
                    if let Some(id) = this.waiter_id.take() {
                        state.remove_send_waiter(id);
                    }
                    Err(Ok(msg))
                }
                Err(TrySendError::Full(msg)) => {
                    match this.waiter_id {
                        Some(id) => state.update_or_push_send_waiter(id, cx.waker()),
                        None => {
                            let id = state.push_new_send_waiter(cx.waker());
                            this.waiter_id = Some(id);
                        }
                    }
                    Err(Err(msg))
                }
                Err(TrySendError::Unavailable) => {
                    unreachable!("local mailbox never returns TrySendError::Unavailable")
                }
            }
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
                if let Some(hook) = &this.tx.inner.dead_letter {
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
            let mut state = self.tx.inner.state.borrow_mut();
            if state.remove_send_waiter(id) {
                None
            } else if self.msg.is_some() && (!state.is_full() || !state.is_accepting_user()) {
                state.pop_send_waiter()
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
    inner: Rc<LocalMailboxInner<M>>,
    drained_empty: Cell<bool>,
}

impl<M> fmt::Debug for LocalMailboxRx<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalMailboxRx")
            .field("actor_id", &self.inner.actor_id)
            .finish()
    }
}

impl<M> Drop for LocalMailboxRx<M> {
    fn drop(&mut self) {
        let already_closed = self.inner.state.borrow().is_closed();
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
            let mut state = this.rx.inner.state.borrow_mut();
            let (item, sender_waker) = state.pop_any();
            if let Some(item) = item {
                this.token = None;
                Ok((Some(item), sender_waker))
            } else if state.is_closed() || state.is_draining() {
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
        let mut state = self.rx.inner.state.borrow_mut();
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
            let mut state = this.rx.inner.state.borrow_mut();
            let (item, sender_waker) = state.pop_any_traced();
            if let Some(item) = item {
                let empty = matches!(item.0, MailboxItem::User(_)) && state.is_idle_empty();
                this.rx.drained_empty.set(empty);
                this.token = None;
                Ok((Some(item), sender_waker))
            } else if state.is_closed() || state.is_draining() {
                this.rx.drained_empty.set(false);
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
        let mut state = self.rx.inner.state.borrow_mut();
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Compact future returned by [`MailboxReceiver::recv_into_mut`] for [`LocalMailboxRx`].
pub struct LocalRecvIntoMutFuture<'a, M> {
    rx: &'a mut LocalMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for LocalRecvIntoMutFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRecvIntoMutFuture").finish()
    }
}

impl<M> Unpin for LocalRecvIntoMutFuture<'_, M> {}

impl<M> Future for LocalRecvIntoMutFuture<'_, M> {
    type Output = MailboxRecvItem<M>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let outcome = {
            let mut state = this.rx.inner.state.borrow_mut();
            let (item, sender_waker) = state.pop_any_recv_item();
            if let Some(item) = item {
                let empty = matches!(
                    item,
                    MailboxRecvItem::User(_) | MailboxRecvItem::UserTraced(_)
                ) && state.is_idle_empty();
                this.rx.drained_empty.set(empty);
                this.token = None;
                Ok((item, sender_waker))
            } else if state.is_closed() || state.is_draining() {
                this.rx.drained_empty.set(false);
                this.token = None;
                Ok((MailboxRecvItem::Closed, None))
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

impl<M> Drop for LocalRecvIntoMutFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.state.borrow_mut();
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
        let mut state = this.rx.inner.state.borrow_mut();
        if let Some(sig) = state.pop_system() {
            this.token = None;
            return Poll::Ready(Some(sig));
        }
        if state.is_closed() {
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
        let mut state = self.rx.inner.state.borrow_mut();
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
        let mut state = this.rx.inner.state.borrow_mut();
        if state.is_killed() || state.is_closed() {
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
        let cold = state.cold_mut();
        let replace = match &cold.kill_waker {
            Some(existing) if existing.token == token => !existing.waker.will_wake(cx.waker()),
            _ => true,
        };
        if replace {
            cold.kill_waker = Some(RecvWaker {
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
        let mut state = self.rx.inner.state.borrow_mut();
        if let Some(cold) = &mut state.cold
            && cold.kill_waker.as_ref().is_some_and(|w| w.token == token)
        {
            cold.kill_waker = None;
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
        self.inner.state.borrow_mut().pop_system()
    }

    #[inline]
    fn try_recv(&self) -> Option<MailboxItem<M>> {
        self.try_recv_traced().map(|(item, _)| item)
    }

    #[inline]
    fn try_recv_traced(&self) -> Option<(MailboxItem<M>, Option<TraceContext>)> {
        let (item, sender_waker) = {
            let mut state = self.inner.state.borrow_mut();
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
            let mut state = self.inner.state.borrow_mut();
            state.pop_any_into(trace_out)
        };
        if let Some(waker) = sender_waker {
            waker.wake();
        }
        res
    }

    #[inline]
    fn try_recv_batch_item(&mut self) -> Option<MailboxRecvItem<M>> {
        let (item, sender_waker) = {
            let mut state = self.inner.state.borrow_mut();
            state.pop_any_recv_item()
        };
        if let Some(waker) = sender_waker {
            waker.wake();
        }
        item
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

    #[inline]
    fn recv_into_mut(&mut self) -> impl Future<Output = MailboxRecvItem<M>> {
        LocalRecvIntoMutFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn was_empty_after_recv(&mut self) -> bool {
        self.drained_empty.get()
    }

    fn take_sys_status_queries(&self) -> Vec<ReplyTo<ActorSysStatus>> {
        let mut state = self.inner.state.borrow_mut();
        let Some(cold) = &mut state.cold else {
            return Vec::new();
        };
        cold.inspect_queued = false;
        cold.sys_queries.drain(..).collect()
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
            let mut state = self.inner.state.borrow_mut();
            if !state.is_accepting_user() {
                return;
            }
            state.flags |= FLAG_DRAINING;
            let senders = state.drain_send_waiters();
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
            event_reason,
            recv_waker,
            kill_waker,
            send_waiters,
            watchers,
            unread_user,
            sys_queries,
        ) = {
            let mut state = self.inner.state.borrow_mut();
            if state.is_closed() {
                return;
            }
            state.flags |= FLAG_DRAINING | FLAG_CLOSED;
            let simple_bits = if incarnation == Incarnation::INITIAL {
                match &reason {
                    ExitReason::Normal => CLOSED_NORMAL,
                    ExitReason::Passivated => CLOSED_PASSIVATED,
                    ExitReason::Killed => CLOSED_KILLED,
                    _ => 0,
                }
            } else {
                0
            };
            if simple_bits != 0 {
                state.flags = (state.flags & !CLOSED_REASON_MASK) | simple_bits;
                if let Some(cold) = &mut state.cold {
                    cold.closed = None;
                }
            } else {
                state.flags &= !CLOSED_REASON_MASK;
                state.cold_mut().closed = Some((incarnation, reason.clone()));
            }
            let recv_waker = state.recv_waker.take().map(|r| r.waker);
            let send_waiters = state.drain_send_waiters();
            let (kill_waker, watchers, sys_queries) = if let Some(cold) = &mut state.cold {
                cold.inspect_queued = false;
                (
                    cold.kill_waker.take().map(|r| r.waker),
                    core::mem::take(&mut cold.watchers),
                    cold.sys_queries.drain(..).collect::<Vec<_>>(),
                )
            } else {
                (None, Vec::new(), Vec::new())
            };
            let unread_user = state.drain_all_user();
            state.clear_system();
            (
                reason,
                recv_waker,
                kill_waker,
                send_waiters,
                watchers,
                unread_user,
                sys_queries,
            )
        };
        drop(sys_queries);
        let unread_count = unread_user.len();
        drop(unread_user);
        if unread_count > 0
            && let Some(hook) = &self.inner.dead_letter
        {
            hook(DeadLetterEvent {
                actor_id: self.inner.actor_id,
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
                actor_id: self.inner.actor_id,
                incarnation,
                reason: event_reason.clone(),
            });
        }
    }

    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        self.inner.state.borrow().metrics()
    }

    #[inline]
    fn user_len(&self) -> usize {
        self.inner.state.borrow().total_user_len()
    }

    #[inline]
    fn is_draining(&self) -> bool {
        self.inner.state.borrow().is_draining()
    }

    fn self_sender(&self) -> Rc<dyn SelfMsgSender<M>>
    where
        M: 'static,
    {
        Rc::new(LocalMailboxTx {
            actor_id: self.inner.actor_id,
            inner: Rc::clone(&self.inner),
        })
    }
}
