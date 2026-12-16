//! Strongly-typed, cross-core dual-lane, lazy-allocating mailbox (`Send + Sync`).
//!
//! Provides true per-actor end-to-end bounded backpressure across execution shards
//! (and external threads) with zero type erasure and zero shard-demuxer head-of-line
//! blocking. Cross-core wakeups work with any runtime's `Waker`.

use alloc::{boxed::Box, collections::VecDeque, rc::Rc, sync::Arc as StdArc, vec::Vec};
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
        DownEvent, MailboxConfig, MailboxItem, MailboxMetrics, MailboxReceiver, MailboxRecvItem,
        MessagePriority, OverflowPolicy, SelfMsgSender, SendDeadLetterHook, SendSignalSender,
        SystemSignal, TrackedMailbox,
    },
    observer::{ActorSysStatus, MAX_PENDING_SYS_QUERIES},
    reply::ReplyTo,
    sync_loom::{Arc, AtomicBool, AtomicUsize, Mutex, MutexGuard, Ordering},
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

/// High bit of `SharedMailboxInner::local_state`: set while `state.send_waiters` may be non-empty.
///
/// Packing `local_remaining` and `SEND_WAITERS_BIT` into one `AtomicUsize` gives consumer pops
/// (`fetch_sub(1, AcqRel)`) and producer parks (`fetch_or(SEND_WAITERS_BIT, AcqRel)`) a single
/// total modification order under C++20/RC11 without any `fence(SeqCst)`.
const SEND_WAITERS_BIT: usize = 1usize << (usize::BITS - 1);
const LOCAL_LEN_MASK: usize = !SEND_WAITERS_BIT;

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

const MAX_INLINE_WAKES: usize = 8;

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

enum WakeBatch {
    None,
    One(Waker),
    Many(Vec<Waker>),
}

impl WakeBatch {
    #[inline]
    fn wake_all(self) {
        match self {
            Self::None => {}
            Self::One(w) => w.wake(),
            Self::Many(ws) => Self::wake_many(ws),
        }
    }

    #[cold]
    #[inline(never)]
    fn wake_many(ws: Vec<Waker>) {
        for w in ws {
            w.wake();
        }
    }
}

struct LocalBatch<M> {
    items: VecDeque<M>,
    traces: Option<VecDeque<Option<TraceContext>>>,
    unflushed_pops: usize,
    drained_empty: bool,
}

impl<M> LocalBatch<M> {
    const fn new() -> Self {
        Self {
            items: VecDeque::new(),
            traces: None,
            unflushed_pops: 0,
            drained_empty: false,
        }
    }

    #[inline]
    fn take_unflushed(&mut self) -> usize {
        let n = self.unflushed_pops;
        self.unflushed_pops = 0;
        n
    }

    #[inline]
    fn pop_item(&mut self, shrink_threshold: usize) -> Option<MailboxRecvItem<M>> {
        let msg = self.items.pop_front()?;
        if self.traces.is_none() {
            if self.items.is_empty()
                && shrink_threshold != usize::MAX
                && self.items.capacity() > shrink_threshold
            {
                self.items = VecDeque::new();
            }
            return Some(MailboxRecvItem::User(msg));
        }
        Some(self.pop_item_traced_cold(msg, shrink_threshold))
    }

    #[cold]
    #[inline(never)]
    fn pop_item_traced_cold(&mut self, msg: M, shrink_threshold: usize) -> MailboxRecvItem<M> {
        let trace = self
            .traces
            .as_mut()
            .and_then(|tr| tr.pop_front().flatten());
        if self.items.is_empty() && shrink_threshold != usize::MAX {
            if self.items.capacity() > shrink_threshold {
                self.items = VecDeque::new();
            }
            if let Some(tr) = &self.traces
                && tr.is_empty()
                && tr.capacity() > shrink_threshold
            {
                self.traces = None;
            }
        }
        match trace {
            None => MailboxRecvItem::User(msg),
            Some(tc) => MailboxRecvItem::UserTraced(Box::new((msg, tc))),
        }
    }

    #[inline]
    fn pop_traced(&mut self, shrink_threshold: usize) -> Option<(M, Option<TraceContext>)> {
        let msg = self.items.pop_front()?;
        let trace = self
            .traces
            .as_mut()
            .and_then(|tr| tr.pop_front().flatten());
        if self.items.is_empty() && shrink_threshold != usize::MAX {
            if self.items.capacity() > shrink_threshold {
                self.items = VecDeque::new();
            }
            if let Some(tr) = &self.traces
                && tr.is_empty()
                && tr.capacity() > shrink_threshold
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
        self.unflushed_pops = 0;
        self.drained_empty = false;
        out
    }
}

struct SharedMailboxCold<M> {
    priority: Option<Box<SharedPriorityLanes<M>>>,
    traces: Option<Box<SharedTraceLanes>>,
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

impl<M> SharedMailboxCold<M> {
    fn new(priority: Option<Box<SharedPriorityLanes<M>>>) -> Self {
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

struct SharedMailboxInner<M> {
    actor_id: ActorId,
    dead_letter: Option<SendDeadLetterHook>,
    batch_cap: usize,
    flush_stride: usize,
    shrink_threshold: usize,
    /// Read-mostly control flag kept off the hot producer mutex cache line.
    has_system: AtomicBool,
    state: CachePadded<Mutex<SharedMailboxState<M>>>,
    /// Packed `local_remaining` (low bits) | `SEND_WAITERS_BIT` (MSB) on its own cache line.
    local_state: CachePadded<AtomicUsize>,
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
            (capacity / 2).min(128)
        };
        let flush_stride = if batch_cap == 0 {
            1
        } else {
            (batch_cap / 4).max(1)
        };
        let shrink_threshold = config.shrink_threshold.unwrap_or(usize::MAX);
        Self {
            actor_id,
            dead_letter,
            batch_cap,
            flush_stride,
            shrink_threshold,
            has_system: AtomicBool::new(false),
            state: CachePadded(Mutex::new(SharedMailboxState::new(config, priority))),
            local_state: CachePadded(AtomicUsize::new(0)),
        }
    }

    /// Acquires `state`, performing a short bounded userspace spin on contention before
    /// falling back to the OS mutex futex so ~20ns push/pop critical sections avoid
    /// kernel sleep/wake syscalls under multi-core fan-in.
    #[inline]
    fn lock_state(&self) -> MutexGuard<'_, SharedMailboxState<M>> {
        #[cfg(not(loom))]
        {
            match self.state.0.try_lock() {
                Ok(guard) => return guard,
                Err(std::sync::TryLockError::Poisoned(e)) => return e.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            self.lock_state_contended()
        }
        #[cfg(loom)]
        {
            self.state.0.lock().unwrap_or_else(|e| e.into_inner())
        }
    }

    #[cfg(not(loom))]
    #[cold]
    #[inline(never)]
    fn lock_state_contended(&self) -> MutexGuard<'_, SharedMailboxState<M>> {
        let mut spins = 4u32;
        for _ in 0..4 {
            for _ in 0..spins {
                core::hint::spin_loop();
            }
            match self.state.0.try_lock() {
                Ok(guard) => return guard,
                Err(std::sync::TryLockError::Poisoned(e)) => return e.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {}
            }
            spins <<= 1;
        }
        self.state.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[inline]
    fn load_local_len(&self) -> usize {
        self.local_state.0.load(Ordering::Acquire) & LOCAL_LEN_MASK
    }

    #[inline]
    fn load_local_len_relaxed(&self) -> usize {
        self.local_state.0.load(Ordering::Relaxed) & LOCAL_LEN_MASK
    }

    #[inline]
    fn clear_send_waiters_bit(&self) {
        self.local_state.0.fetch_and(LOCAL_LEN_MASK, Ordering::Release);
    }

    fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        let (accepted, recv_waker, rejected) = {
            let mut state = self.lock_state();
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
                    self.has_system.store(true, Ordering::Release);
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
            let mut state = self.lock_state();
            let res = state.push_system(signal);
            if let Ok(wakes) = &res {
                self.has_system.store(true, Ordering::Release);
                if !wakes.drained_senders.is_empty() && !state.has_send_waiters {
                    self.clear_send_waiters_bit();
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
}

impl<M> TrackedMailbox for SharedMailboxInner<M> {
    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        let state = self.lock_state();
        state.metrics_with(self.load_local_len())
    }

    #[inline]
    fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        SharedMailboxInner::request_sys_status(self, reply)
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

#[cfg(loom)]
impl<M> TrackedMailbox for SharedMailboxTx<M> {
    #[inline]
    fn metrics(&self) -> MailboxMetrics {
        self.inner.metrics()
    }

    #[inline]
    fn request_sys_status(&self, reply: ReplyTo<ActorSysStatus>) -> bool {
        self.inner.request_sys_status(reply)
    }

    #[inline]
    fn drain_and_stop(&self) {
        self.inner.drain_and_stop();
    }

    #[inline]
    fn kill(&self) {
        self.inner.kill();
    }
}

struct SharedMailboxState<M> {
    user_queue: VecDeque<M>,
    recv_waker: Option<RecvWaker>,
    capacity: usize,
    enqueued_total: u64,
    high_water_mark: usize,
    shrink_threshold: usize,
    next_waiter_id: u64,
    cold: Option<Box<SharedMailboxCold<M>>>,
    flags: u8,
    pending_ctrl: u8,
    has_send_waiters: bool,
}

impl<M> SharedMailboxState<M> {
    fn new(config: MailboxConfig, priority: Option<Box<SharedPriorityLanes<M>>>) -> Self {
        let capacity = config.effective_capacity();
        let mut flags = 0u8;
        if config.overflow == OverflowPolicy::DropOldest {
            flags |= FLAG_DROP_OLDEST;
        }
        let cold = if priority.is_some() {
            flags |= FLAG_HAS_PRIORITY;
            Some(Box::new(SharedMailboxCold::new(priority)))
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
    fn cold_mut(&mut self) -> &mut SharedMailboxCold<M> {
        self.cold
            .get_or_insert_with(|| Box::new(SharedMailboxCold::new(None)))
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
    fn total_user_len_with(&self, local_rem: usize) -> usize {
        self.total_user_len() + local_rem
    }

    #[inline]
    fn is_full_with(&self, local_rem: usize) -> bool {
        self.total_user_len_with(local_rem) >= self.capacity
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
    fn collect_sender_wakes(
        &mut self,
        inner: &SharedMailboxInner<M>,
        local_rem: usize,
    ) -> WakeBatch {
        if !self.has_send_waiters || !self.is_accepting_user() {
            return WakeBatch::None;
        }
        self.collect_sender_wakes_cold(inner, local_rem)
    }

    #[cold]
    #[inline(never)]
    fn collect_sender_wakes_cold(
        &mut self,
        inner: &SharedMailboxInner<M>,
        local_rem: usize,
    ) -> WakeBatch {
        let occupied = self.total_user_len_with(local_rem);
        let avail = self.capacity.saturating_sub(occupied);
        if avail == 0 {
            return WakeBatch::None;
        }
        let Some(first) = self.pop_send_waiter() else {
            inner.clear_send_waiters_bit();
            return WakeBatch::None;
        };
        if avail == 1 || !self.has_send_waiters {
            if !self.has_send_waiters {
                inner.clear_send_waiters_bit();
            }
            return WakeBatch::One(first);
        }
        let mut many = Vec::with_capacity(avail.min(MAX_INLINE_WAKES));
        many.push(first);
        while many.len() < avail {
            let Some(w) = self.pop_send_waiter() else {
                break;
            };
            many.push(w);
        }
        if !self.has_send_waiters {
            inner.clear_send_waiters_bit();
        }
        WakeBatch::Many(many)
    }

    #[inline]
    fn is_idle_empty(&self, local_rem: usize) -> bool {
        local_rem == 0
            && !self.has_system()
            && self.total_user_len() == 0
            && (self.flags & (FLAG_DRAINING | FLAG_CLOSED)) == 0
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
            _ => unreachable!("closed shared mailbox always records reason"),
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
            cold.traces = Some(Box::new(SharedTraceLanes { normal, high, low }));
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
        batch_cap: usize,
        local_state: &AtomicUsize,
    ) -> Result<(Option<Waker>, Option<M>), TrySendError<M>> {
        if !self.is_accepting_user() {
            return Err(TrySendError::Closed(msg));
        }

        if self.has_priority() {
            return self.try_push_user_priority(msg, trace, allow_overflow);
        }

        let mut evicted = None;
        let q_len = self.user_queue.len();
        let full = if batch_cap == 0 {
            q_len >= self.capacity
        } else if q_len + batch_cap < self.capacity {
            false
        } else {
            q_len + (local_state.load(Ordering::Acquire) & LOCAL_LEN_MASK) >= self.capacity
        };
        if full {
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

    #[inline]
    fn pop_user_recv_item(&mut self) -> Option<MailboxRecvItem<M>> {
        if !self.has_priority() && !self.has_traces() {
            return self.user_queue.pop_front().map(MailboxRecvItem::User);
        }
        self.pop_user_recv_item_cold()
    }

    #[cold]
    #[inline(never)]
    fn pop_user_recv_item_cold(&mut self) -> Option<MailboxRecvItem<M>> {
        let mut trace = None;
        let msg = self.pop_user_into(&mut trace)?;
        Some(match trace {
            None => MailboxRecvItem::User(msg),
            Some(tc) => MailboxRecvItem::UserTraced(Box::new((msg, tc))),
        })
    }

    #[inline]
    fn pop_user_traced(&mut self) -> Option<(M, Option<TraceContext>)> {
        let mut trace = None;
        let msg = self.pop_user_into(&mut trace)?;
        Some((msg, trace))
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

    fn metrics_with(&self, local_rem: usize) -> MailboxMetrics {
        let user_len = self.total_user_len_with(local_rem);
        MailboxMetrics {
            user_len,
            system_len: self.system_len(),
            capacity: self.capacity,
            enqueued_total: self.enqueued_total,
            dropped_total: self.cold.as_ref().map_or(0, |c| c.dropped_total),
            high_water_mark: self.high_water_mark.max(user_len),
        }
    }
}

#[cold]
fn emit_dead_letter(hook: Option<&SendDeadLetterHook>, event: DeadLetterEvent) {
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

    /// Returns a type-erased [`TrackedMailbox`] handle backed by this mailbox with zero
    /// additional heap allocation.
    #[inline]
    pub fn tracked_handle(&self) -> StdArc<dyn TrackedMailbox + Send + Sync>
    where
        M: Send + 'static,
    {
        #[cfg(not(loom))]
        {
            StdArc::clone(&self.inner) as StdArc<dyn TrackedMailbox + Send + Sync>
        }
        #[cfg(loom)]
        {
            StdArc::new(self.clone()) as StdArc<dyn TrackedMailbox + Send + Sync>
        }
    }

    /// Returns `true` if the mailbox is closed or draining new user messages.
    #[inline]
    pub fn is_closed(&self) -> bool {
        let state = self.inner.lock_state();
        !state.is_accepting_user()
    }

    /// Returns a point-in-time snapshot of mailbox depth and counters.
    #[inline]
    pub fn metrics(&self) -> MailboxMetrics {
        let state = self.inner.lock_state();
        state.metrics_with(self.inner.load_local_len())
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
        let result = {
            let mut state = self.inner.lock_state();
            state.try_push_user(
                msg,
                trace.as_ref(),
                true,
                self.inner.batch_cap,
                &self.inner.local_state.0,
            )
        };
        match result {
            Ok((recv_waker, evicted)) => {
                if evicted.is_some() {
                    drop(evicted);
                    emit_dead_letter(
                        self.inner.dead_letter.as_ref(),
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
                    self.inner.dead_letter.as_ref(),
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
        self.inner.request_sys_status(reply)
    }

    /// Enqueues a high-priority [`SystemSignal`] ahead of user messages.
    pub fn send_system(&self, signal: SystemSignal) -> Result<(), SystemSignal> {
        self.inner.send_system(signal)
    }

    /// Registers a cross-core watcher callback invoked when this actor terminates
    /// (or immediately if the actor is already closed).
    pub fn watch(&self, callback: SharedWatchCallback) -> WatcherId {
        let immediate: Option<(WatcherId, DownEvent, SharedWatchCallback)> = {
            let mut state = self.inner.lock_state();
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

    /// Cancels a previously registered watcher if the actor has not yet terminated.
    pub fn unwatch(&self, watcher_id: WatcherId) -> bool {
        let removed = {
            let mut state = self.inner.lock_state();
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

    /// Returns the number of currently registered death-watch callbacks on this mailbox.
    #[inline]
    pub fn watcher_count(&self) -> usize {
        self.inner
            .lock_state()
            .cold
            .as_ref()
            .map_or(0, |c| c.watchers.len())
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
        let outcome = {
            let inner = &this.tx.inner;
            let mut state = inner.lock_state();
            match state.try_push_user(
                msg,
                trace.as_ref(),
                false,
                inner.batch_cap,
                &inner.local_state.0,
            ) {
                Ok((recv_waker, evicted)) => {
                    if let Some(id) = this.waiter_id.take()
                        && state.remove_send_waiter(id)
                        && !state.has_send_waiters
                    {
                        inner.clear_send_waiters_bit();
                    }
                    Ok((recv_waker, evicted))
                }
                Err(TrySendError::Closed(msg)) => {
                    if let Some(id) = this.waiter_id.take()
                        && state.remove_send_waiter(id)
                        && !state.has_send_waiters
                    {
                        inner.clear_send_waiters_bit();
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
                    // Single-variable modification order against consumer `fetch_sub(n, AcqRel)`:
                    // either `fetch_or` reads the post-pop `local_remaining` (and we see space
                    // immediately below) or `fetch_sub` reads `SEND_WAITERS_BIT` and wakes us.
                    let prev = inner
                        .local_state
                        .0
                        .fetch_or(SEND_WAITERS_BIT, Ordering::AcqRel);
                    if inner.batch_cap > 0 && !state.is_full_with(prev & LOCAL_LEN_MASK) {
                        match state.try_push_user(
                            msg,
                            trace.as_ref(),
                            false,
                            inner.batch_cap,
                            &inner.local_state.0,
                        ) {
                            Ok((recv_waker, evicted)) => {
                                if let Some(id) = this.waiter_id.take()
                                    && state.remove_send_waiter(id)
                                    && !state.has_send_waiters
                                {
                                    inner.clear_send_waiters_bit();
                                }
                                Ok((recv_waker, evicted))
                            }
                            Err(TrySendError::Closed(msg)) => {
                                if let Some(id) = this.waiter_id.take()
                                    && state.remove_send_waiter(id)
                                    && !state.has_send_waiters
                                {
                                    inner.clear_send_waiters_bit();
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
                emit_dead_letter(
                    this.tx.inner.dead_letter.as_ref(),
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
            let mut state = inner.lock_state();
            if state.remove_send_waiter(id) {
                if !state.has_send_waiters {
                    inner.clear_send_waiters_bit();
                }
                None
            } else if self.msg.is_some()
                && (!state.is_full_with(inner.load_local_len()) || !state.is_accepting_user())
            {
                let w = state.pop_send_waiter();
                if w.is_some() && !state.has_send_waiters {
                    inner.clear_send_waiters_bit();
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
    /// Exclusive `&mut self` methods bypass locking via `Mutex::get_mut` under non-loom builds.
    local: Mutex<LocalBatch<M>>,
}

impl<M> fmt::Debug for SharedMailboxRx<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedMailboxRx")
            .field("actor_id", &self.inner.actor_id)
            .finish()
    }
}

impl<M> Drop for SharedMailboxRx<M> {
    fn drop(&mut self) {
        let already_closed = self.inner.lock_state().is_closed();
        if !already_closed {
            self.close_inner(Incarnation::INITIAL, ExitReason::Killed);
        }
    }
}

impl<M> SharedMailboxRx<M> {
    /// Flushes any deferred consumer batch pops back to `inner.local_state` and wakes
    /// waiting producers if `SEND_WAITERS_BIT` was set.
    #[inline]
    fn flush_local_credit_inner(&mut self) {
        let n = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;
            local.take_unflushed()
        };
        if n > 0 {
            let prev = self.inner.local_state.0.fetch_sub(n, Ordering::AcqRel);
            if (prev & SEND_WAITERS_BIT) != 0 {
                self.wake_senders_if_space();
            }
        }
    }

    /// Hot-loop batch pop with deferred credit release (zero locks and zero atomic RMWs
    /// for `flush_stride - 1` consecutive pops from `self.local`).
    #[inline]
    fn try_pop_local_batch_mut(&mut self) -> Option<MailboxRecvItem<M>> {
        if self.inner.has_system.load(Ordering::Acquire) {
            return None;
        }
        let shrink = self.inner.shrink_threshold;
        let flush_stride = self.inner.flush_stride;
        let (item, flush_n) = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let item = local.pop_item(shrink)?;
            local.unflushed_pops += 1;
            let flush_n = if local.unflushed_pops >= flush_stride || local.items.is_empty() {
                local.take_unflushed()
            } else {
                0
            };
            (item, flush_n)
        };
        if flush_n > 0 {
            let prev = self.inner.local_state.0.fetch_sub(flush_n, Ordering::AcqRel);
            if (prev & SEND_WAITERS_BIT) != 0 {
                self.wake_senders_if_space();
            }
        }
        Some(item)
    }

    /// Exclusive-borrow fast pop bypassing `self.local` mutex atomics and `fence(SeqCst)`.
    #[inline]
    fn try_pop_local_fast_into_mut(&mut self, trace_out: &mut Option<TraceContext>) -> Option<M> {
        if self.inner.has_system.load(Ordering::Acquire) {
            return None;
        }
        let shrink = self.inner.shrink_threshold;
        let (msg, dec) = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let (msg, trace) = local.pop_traced(shrink)?;
            if trace.is_some() {
                *trace_out = trace;
            }
            (msg, 1 + local.take_unflushed())
        };
        let prev = self.inner.local_state.0.fetch_sub(dec, Ordering::AcqRel);
        if (prev & SEND_WAITERS_BIT) != 0 {
            self.wake_senders_if_space();
        }
        Some(msg)
    }

    /// Pops one cached user message without touching `inner.state` unless a system signal
    /// is pending or a blocked sender needs waking.
    #[inline]
    fn try_pop_local_fast_into(&self, trace_out: &mut Option<TraceContext>) -> Option<M> {
        if self.inner.load_local_len_relaxed() == 0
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
            let dec = 1 + local.take_unflushed();
            let prev = self.inner.local_state.0.fetch_sub(dec, Ordering::AcqRel);
            (msg, (prev & SEND_WAITERS_BIT) != 0)
        };
        if wake_sender {
            self.wake_senders_if_space();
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
    #[inline(never)]
    fn wake_senders_if_space(&self) {
        let mut wakers: [Option<Waker>; MAX_INLINE_WAKES] = [const { None }; MAX_INLINE_WAKES];
        let mut count = 0usize;
        {
            let mut state = self.inner.lock_state();
            if state.has_send_waiters && state.is_accepting_user() {
                let local_rem = self.inner.load_local_len();
                let occupied = state.total_user_len_with(local_rem);
                let limit = state
                    .capacity
                    .saturating_sub(occupied)
                    .min(MAX_INLINE_WAKES);
                while count < limit {
                    let Some(w) = state.pop_send_waiter() else {
                        break;
                    };
                    wakers[count] = Some(w);
                    count += 1;
                }
                if !state.has_send_waiters {
                    self.inner.clear_send_waiters_bit();
                }
            }
        }
        for slot in &mut wakers[..count] {
            if let Some(waker) = slot.take() {
                waker.wake();
            }
        }
    }

    /// Steals up to `batch_cap` remaining user messages from `state` into `local` while
    /// both `local` and `state` are exclusively held.
    #[inline]
    fn refill_local_locked(
        inner: &SharedMailboxInner<M>,
        local: &mut LocalBatch<M>,
        state: &mut SharedMailboxState<M>,
    ) {
        if inner.batch_cap == 0 || state.user_queue.is_empty() {
            return;
        }
        debug_assert!(local.items.is_empty() && local.unflushed_pops == 0);
        let available = state.user_queue.len();
        let take = available.min(inner.batch_cap);
        if !state.has_traces() {
            local.traces = None;
        }
        if take == available {
            // O(1) ring-buffer swap when draining the whole user queue.
            core::mem::swap(&mut state.user_queue, &mut local.items);
            if state.has_traces()
                && let Some(cold) = &mut state.cold
                && let Some(tr) = &mut cold.traces
            {
                let l_tr = local.traces.get_or_insert_with(VecDeque::new);
                core::mem::swap(&mut tr.normal, l_tr);
            }
        } else {
            local.items.extend(state.user_queue.drain(..take));
            if state.has_traces()
                && let Some(cold) = &mut state.cold
                && let Some(tr) = &mut cold.traces
            {
                let l_tr = local
                    .traces
                    .get_or_insert_with(|| VecDeque::with_capacity(take));
                l_tr.extend(tr.normal.drain(..take));
            }
        }
        inner
            .local_state
            .0
            .fetch_add(local.items.len(), Ordering::Release);
    }

    /// Single-lock slow path for compact `try_recv_batch_item`.
    fn try_pop_slow_batch_mut(&mut self) -> Option<MailboxRecvItem<M>> {
        let inner = &self.inner;
        let (res, wakes) = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let mut state = inner.lock_state();
            let flushed = local.take_unflushed();
            if flushed > 0 {
                let _ = inner.local_state.0.fetch_sub(flushed, Ordering::AcqRel);
            }
            if let Some(sig) = state.pop_system() {
                if !state.has_system() {
                    inner.has_system.store(false, Ordering::Release);
                }
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, local.items.len())
                } else {
                    WakeBatch::None
                };
                (Some(MailboxRecvItem::System(Box::new(sig))), wakes)
            } else if let Some(item) = local.pop_item(inner.shrink_threshold) {
                let _ = inner.local_state.0.fetch_sub(1, Ordering::AcqRel);
                let new_len = local.items.len();
                let wakes = state.collect_sender_wakes(inner, new_len);
                (Some(item), wakes)
            } else if let Some(item) = state.pop_user_recv_item() {
                Self::refill_local_locked(inner, local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let wakes = state.collect_sender_wakes(inner, local_rem);
                (Some(item), wakes)
            } else {
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, 0)
                } else {
                    WakeBatch::None
                };
                (None, wakes)
            }
        };
        wakes.wake_all();
        res
    }

    /// Single-lock slow path for `&mut self` (never unlocks/relocks `inner.state` on batch refill).
    fn try_pop_slow_into_mut(
        &mut self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        let inner = &self.inner;
        let (res, wakes) = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let mut state = inner.lock_state();
            let flushed = local.take_unflushed();
            if flushed > 0 {
                let _ = inner.local_state.0.fetch_sub(flushed, Ordering::AcqRel);
            }
            if let Some(sig) = state.pop_system() {
                if !state.has_system() {
                    inner.has_system.store(false, Ordering::Release);
                }
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, local.items.len())
                } else {
                    WakeBatch::None
                };
                (Err(Box::new(sig)), wakes)
            } else if let Some((msg, trace)) = local.pop_traced(inner.shrink_threshold) {
                if trace.is_some() {
                    *trace_out = trace;
                }
                let _ = inner.local_state.0.fetch_sub(1, Ordering::AcqRel);
                let new_len = local.items.len();
                let wakes = state.collect_sender_wakes(inner, new_len);
                (Ok(Some(msg)), wakes)
            } else if let Some(msg) = state.pop_user_into(trace_out) {
                Self::refill_local_locked(inner, local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let wakes = state.collect_sender_wakes(inner, local_rem);
                (Ok(Some(msg)), wakes)
            } else {
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, 0)
                } else {
                    WakeBatch::None
                };
                (Ok(None), wakes)
            }
        };
        wakes.wake_all();
        res
    }

    fn try_pop_slow_into(
        &self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        // Fast 1-lock path when `local` is empty and no batch refill is warranted
        // (single-message bursts, priority mailboxes, or DropOldest).
        if self.inner.batch_cap == 0 || self.inner.load_local_len_relaxed() == 0 {
            enum SingleLockStep<T> {
                Done(Result<Option<T>, Box<SystemSignal>>, WakeBatch),
                NeedBatchRefill,
            }
            let step = {
                let mut state = self.inner.lock_state();
                if let Some(sig) = state.pop_system() {
                    if !state.has_system() {
                        self.inner.has_system.store(false, Ordering::Release);
                    }
                    SingleLockStep::Done(Err(Box::new(sig)), WakeBatch::None)
                } else if self.inner.batch_cap > 0
                    && (self.inner.load_local_len() > 0 || state.user_queue.len() >= 2)
                {
                    SingleLockStep::NeedBatchRefill
                } else if let Some(msg) = state.pop_user_into(trace_out) {
                    if state.user_queue.is_empty() {
                        state.maybe_shrink_user_queue();
                    }
                    let wakes = state.collect_sender_wakes(&self.inner, 0);
                    SingleLockStep::Done(Ok(Some(msg)), wakes)
                } else {
                    SingleLockStep::Done(Ok(None), WakeBatch::None)
                }
            };
            match step {
                SingleLockStep::Done(res, wakes) => {
                    wakes.wake_all();
                    return res;
                }
                SingleLockStep::NeedBatchRefill => {}
            }
        }

        // Canonical lock order: `local` BEFORE `inner.state`.
        let (res, wakes) = {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = self.inner.lock_state();
            let flushed = local.take_unflushed();
            if flushed > 0 {
                let _ = self
                    .inner
                    .local_state
                    .0
                    .fetch_sub(flushed, Ordering::AcqRel);
            }
            if let Some(sig) = state.pop_system() {
                if !state.has_system() {
                    self.inner.has_system.store(false, Ordering::Release);
                }
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(&self.inner, local.items.len())
                } else {
                    WakeBatch::None
                };
                (Err(Box::new(sig)), wakes)
            } else if let Some((msg, trace)) = local.pop_traced(self.inner.shrink_threshold) {
                if trace.is_some() {
                    *trace_out = trace;
                }
                let _ = self.inner.local_state.0.fetch_sub(1, Ordering::AcqRel);
                let new_len = local.items.len();
                let wakes = state.collect_sender_wakes(&self.inner, new_len);
                (Ok(Some(msg)), wakes)
            } else if let Some(msg) = state.pop_user_into(trace_out) {
                Self::refill_local_locked(&self.inner, &mut local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let wakes = state.collect_sender_wakes(&self.inner, local_rem);
                (Ok(Some(msg)), wakes)
            } else {
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(&self.inner, 0)
                } else {
                    WakeBatch::None
                };
                (Ok(None), wakes)
            }
        };
        wakes.wake_all();
        res
    }

    /// Exclusive-borrow fast pop for `poll_recv_into_mut` (flushes immediately so standalone
    /// `recv_into_mut().await` callers never leave deferred credit behind).
    #[inline]
    fn try_pop_local_fast_recv_mut(&mut self) -> Option<MailboxRecvItem<M>> {
        if self.inner.has_system.load(Ordering::Acquire) {
            return None;
        }
        let shrink = self.inner.shrink_threshold;
        let (item, dec) = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let item = local.pop_item(shrink)?;
            local.drained_empty = false;
            (item, 1 + local.take_unflushed())
        };
        let prev = self.inner.local_state.0.fetch_sub(dec, Ordering::AcqRel);
        if (prev & SEND_WAITERS_BIT) != 0 {
            self.wake_senders_if_space();
        }
        Some(item)
    }

    fn poll_recv_into_mut(
        &mut self,
        token: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<MailboxRecvItem<M>> {
        if let Some(item) = self.try_pop_local_fast_recv_mut() {
            *token = None;
            return Poll::Ready(item);
        }

        let inner = &self.inner;
        let outcome = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let mut state = inner.lock_state();
            let flushed = local.take_unflushed();
            if flushed > 0 {
                let _ = inner.local_state.0.fetch_sub(flushed, Ordering::AcqRel);
            }
            if let Some(sig) = state.pop_system() {
                if !state.has_system() {
                    inner.has_system.store(false, Ordering::Release);
                }
                local.drained_empty = false;
                *token = None;
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, local.items.len())
                } else {
                    WakeBatch::None
                };
                Ok((MailboxRecvItem::System(Box::new(sig)), wakes))
            } else if let Some(item) = local.pop_item(inner.shrink_threshold) {
                let _ = inner.local_state.0.fetch_sub(1, Ordering::AcqRel);
                let new_len = local.items.len();
                let wakes = state.collect_sender_wakes(inner, new_len);
                local.drained_empty = state.is_idle_empty(new_len);
                *token = None;
                Ok((item, wakes))
            } else if let Some(item) = state.pop_user_recv_item() {
                Self::refill_local_locked(inner, local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let wakes = state.collect_sender_wakes(inner, local_rem);
                local.drained_empty = state.is_idle_empty(local_rem);
                *token = None;
                Ok((item, wakes))
            } else if state.is_closed() || state.is_draining() {
                local.drained_empty = false;
                *token = None;
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, 0)
                } else {
                    WakeBatch::None
                };
                Ok((MailboxRecvItem::Closed, wakes))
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
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, 0)
                } else {
                    WakeBatch::None
                };
                Err(wakes)
            }
        };

        match outcome {
            Ok((item, wakes)) => {
                wakes.wake_all();
                Poll::Ready(item)
            }
            Err(wakes) => {
                wakes.wake_all();
                Poll::Pending
            }
        }
    }

    fn poll_recv_traced_mut(
        &mut self,
        token: &mut Option<u64>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<SharedTracedItem<M>>> {
        let mut fast_trace = None;
        if let Some(msg) = self.try_pop_local_fast_into_mut(&mut fast_trace) {
            #[cfg(not(loom))]
            {
                self.local
                    .get_mut()
                    .unwrap_or_else(|e| e.into_inner())
                    .drained_empty = false;
            }
            #[cfg(loom)]
            {
                self.local
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .drained_empty = false;
            }
            *token = None;
            return Poll::Ready(Some((MailboxItem::User(msg), fast_trace)));
        }

        let inner = &self.inner;
        let outcome = {
            #[cfg(not(loom))]
            let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let mut local_guard = self.local.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(loom)]
            let local = &mut *local_guard;

            let mut state = inner.lock_state();
            let flushed = local.take_unflushed();
            if flushed > 0 {
                let _ = inner.local_state.0.fetch_sub(flushed, Ordering::AcqRel);
            }
            if let Some(sig) = state.pop_system() {
                if !state.has_system() {
                    inner.has_system.store(false, Ordering::Release);
                }
                local.drained_empty = false;
                *token = None;
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, local.items.len())
                } else {
                    WakeBatch::None
                };
                Ok((Some((MailboxItem::System(sig), None)), wakes))
            } else if let Some((msg, trace)) = local.pop_traced(inner.shrink_threshold) {
                let _ = inner.local_state.0.fetch_sub(1, Ordering::AcqRel);
                let new_len = local.items.len();
                let wakes = state.collect_sender_wakes(inner, new_len);
                local.drained_empty = state.is_idle_empty(new_len);
                *token = None;
                Ok((Some((MailboxItem::User(msg), trace)), wakes))
            } else if let Some((msg, trace)) = state.pop_user_traced() {
                Self::refill_local_locked(inner, local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let wakes = state.collect_sender_wakes(inner, local_rem);
                local.drained_empty = state.is_idle_empty(local_rem);
                *token = None;
                Ok((Some((MailboxItem::User(msg), trace)), wakes))
            } else if state.is_closed() || state.is_draining() {
                local.drained_empty = false;
                *token = None;
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, 0)
                } else {
                    WakeBatch::None
                };
                Ok((None, wakes))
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
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(inner, 0)
                } else {
                    WakeBatch::None
                };
                Err(wakes)
            }
        };

        match outcome {
            Ok((item, wakes)) => {
                wakes.wake_all();
                Poll::Ready(item)
            }
            Err(wakes) => {
                wakes.wake_all();
                Poll::Pending
            }
        }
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
        if self.inner.batch_cap == 0 || self.inner.load_local_len_relaxed() == 0 {
            enum SinglePollStep<T> {
                Ready(Option<SharedTracedItem<T>>, WakeBatch),
                Pending,
                NeedBatchLock,
            }
            let step = {
                let mut state = self.inner.lock_state();
                if let Some(sig) = state.pop_system() {
                    if !state.has_system() {
                        self.inner.has_system.store(false, Ordering::Release);
                    }
                    *token = None;
                    SinglePollStep::Ready(Some((MailboxItem::System(sig), None)), WakeBatch::None)
                } else if self.inner.batch_cap > 0
                    && (self.inner.load_local_len() > 0 || state.user_queue.len() >= 2)
                {
                    SinglePollStep::NeedBatchLock
                } else if let Some((msg, trace)) = state.pop_user_traced() {
                    if state.user_queue.is_empty() {
                        state.maybe_shrink_user_queue();
                    }
                    let wakes = state.collect_sender_wakes(&self.inner, 0);
                    *token = None;
                    SinglePollStep::Ready(Some((MailboxItem::User(msg), trace)), wakes)
                } else if state.is_closed() || state.is_draining() {
                    *token = None;
                    SinglePollStep::Ready(None, WakeBatch::None)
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
                SinglePollStep::Ready(item, wakes) => {
                    wakes.wake_all();
                    return Poll::Ready(item);
                }
                SinglePollStep::Pending => return Poll::Pending,
                SinglePollStep::NeedBatchLock => {}
            }
        }

        // Canonical lock order: `local` BEFORE `inner.state`.
        let outcome = {
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = self.inner.lock_state();
            let flushed = local.take_unflushed();
            if flushed > 0 {
                let _ = self
                    .inner
                    .local_state
                    .0
                    .fetch_sub(flushed, Ordering::AcqRel);
            }
            if let Some(sig) = state.pop_system() {
                if !state.has_system() {
                    self.inner.has_system.store(false, Ordering::Release);
                }
                *token = None;
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(&self.inner, local.items.len())
                } else {
                    WakeBatch::None
                };
                Ok((Some((MailboxItem::System(sig), None)), wakes))
            } else if let Some((msg, trace)) = local.pop_traced(self.inner.shrink_threshold) {
                let _ = self.inner.local_state.0.fetch_sub(1, Ordering::AcqRel);
                let new_len = local.items.len();
                let wakes = state.collect_sender_wakes(&self.inner, new_len);
                *token = None;
                Ok((Some((MailboxItem::User(msg), trace)), wakes))
            } else if let Some((msg, trace)) = state.pop_user_traced() {
                Self::refill_local_locked(&self.inner, &mut local, &mut state);
                let local_rem = local.items.len();
                if state.user_queue.is_empty() && local_rem == 0 {
                    state.maybe_shrink_user_queue();
                }
                let wakes = state.collect_sender_wakes(&self.inner, local_rem);
                *token = None;
                Ok((Some((MailboxItem::User(msg), trace)), wakes))
            } else if state.is_closed() || state.is_draining() {
                *token = None;
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(&self.inner, 0)
                } else {
                    WakeBatch::None
                };
                Ok((None, wakes))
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
                let wakes = if flushed > 0 {
                    state.collect_sender_wakes(&self.inner, 0)
                } else {
                    WakeBatch::None
                };
                Err(wakes)
            }
        };

        match outcome {
            Ok((item, wakes)) => {
                wakes.wake_all();
                Poll::Ready(item)
            }
            Err(wakes) => {
                wakes.wake_all();
                Poll::Pending
            }
        }
    }

    fn close_inner(&self, incarnation: Incarnation, reason: ExitReason) {
        let (
            event_reason,
            recv_waker,
            kill_waker,
            send_waiters,
            watchers,
            unread_local,
            unread_user,
            sys_queries,
        ) = {
            // Canonical lock order: `local` BEFORE `inner.state`.
            let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            let mut state = self.inner.lock_state();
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
            let unread_local = local.drain_all();
            let recv_waker = state.recv_waker.take().map(|r| r.waker);
            let send_waiters = state.drain_send_waiters();
            self.inner.local_state.0.store(0, Ordering::Release);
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
            self.inner.has_system.store(false, Ordering::Release);
            (
                reason,
                recv_waker,
                kill_waker,
                send_waiters,
                watchers,
                unread_local,
                unread_user,
                sys_queries,
            )
        };
        drop(sys_queries);
        let unread_count = unread_local.len() + unread_user.len();
        drop(unread_local);
        drop(unread_user);
        if unread_count > 0 {
            emit_dead_letter(
                self.inner.dead_letter.as_ref(),
                DeadLetterEvent {
                    actor_id: self.inner.actor_id,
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
                actor_id: self.inner.actor_id,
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
        let mut state = self.rx.inner.lock_state();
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
        let mut state = this.rx.inner.lock_state();
        if let Some(sig) = state.pop_system() {
            if !state.has_system() {
                this.rx.inner.has_system.store(false, Ordering::Release);
            }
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

impl<M> Drop for SharedRecvSystemFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.lock_state();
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
        let mut state = this.rx.inner.lock_state();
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

impl<M> Drop for SharedKillFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.lock_state();
        if let Some(cold) = &mut state.cold
            && cold.kill_waker.as_ref().is_some_and(|w| w.token == token)
        {
            cold.kill_waker = None;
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
        let mut state = self.rx.inner.lock_state();
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Exclusive-borrow future returned by [`MailboxReceiver::recv_traced_mut`] for [`SharedMailboxRx`].
pub struct SharedRecvTracedMutFuture<'a, M> {
    rx: &'a mut SharedMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for SharedRecvTracedMutFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedRecvTracedMutFuture").finish()
    }
}

impl<M> Unpin for SharedRecvTracedMutFuture<'_, M> {}

impl<M> Future for SharedRecvTracedMutFuture<'_, M> {
    type Output = Option<SharedTracedItem<M>>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.rx.poll_recv_traced_mut(&mut this.token, cx)
    }
}

impl<M> Drop for SharedRecvTracedMutFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.lock_state();
        if state.recv_waker.as_ref().is_some_and(|w| w.token == token) {
            state.recv_waker = None;
        }
    }
}

/// Compact exclusive-borrow future returned by [`MailboxReceiver::recv_into_mut`] for
/// [`SharedMailboxRx`].
pub struct SharedRecvIntoMutFuture<'a, M> {
    rx: &'a mut SharedMailboxRx<M>,
    token: Option<u64>,
}

impl<M> fmt::Debug for SharedRecvIntoMutFuture<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedRecvIntoMutFuture").finish()
    }
}

impl<M> Unpin for SharedRecvIntoMutFuture<'_, M> {}

impl<M> Future for SharedRecvIntoMutFuture<'_, M> {
    type Output = MailboxRecvItem<M>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.rx.poll_recv_into_mut(&mut this.token, cx)
    }
}

impl<M> Drop for SharedRecvIntoMutFuture<'_, M> {
    fn drop(&mut self) {
        let Some(token) = self.token.take() else {
            return;
        };
        let mut state = self.rx.inner.lock_state();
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
        let mut state = self.inner.lock_state();
        let sig = state.pop_system();
        if !state.has_system() {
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
    fn try_recv_into_mut(
        &mut self,
        trace_out: &mut Option<TraceContext>,
    ) -> Result<Option<M>, Box<SystemSignal>> {
        if let Some(msg) = self.try_pop_local_fast_into_mut(trace_out) {
            return Ok(Some(msg));
        }
        self.try_pop_slow_into_mut(trace_out)
    }

    #[inline]
    fn try_recv_batch_item(&mut self) -> Option<MailboxRecvItem<M>> {
        if let Some(item) = self.try_pop_local_batch_mut() {
            return Some(item);
        }
        self.try_pop_slow_batch_mut()
    }

    #[inline]
    fn flush_local_credit(&mut self) {
        self.flush_local_credit_inner();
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

    #[inline]
    fn recv_traced_mut(&mut self) -> impl Future<Output = Option<SharedTracedItem<M>>> {
        SharedRecvTracedMutFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn recv_into_mut(&mut self) -> impl Future<Output = MailboxRecvItem<M>> {
        SharedRecvIntoMutFuture {
            rx: self,
            token: None,
        }
    }

    #[inline]
    fn was_empty_after_recv(&mut self) -> bool {
        #[cfg(not(loom))]
        {
            self.local
                .get_mut()
                .unwrap_or_else(|e| e.into_inner())
                .drained_empty
        }
        #[cfg(loom)]
        {
            self.local
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drained_empty
        }
    }

    fn take_sys_status_queries(&self) -> Vec<ReplyTo<ActorSysStatus>> {
        let mut state = self.inner.lock_state();
        let Some(cold) = &mut state.cold else {
            return Vec::new();
        };
        cold.inspect_queued = false;
        cold.sys_queries.drain(..).collect()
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
            let mut state = self.inner.lock_state();
            if !state.is_accepting_user() {
                return;
            }
            state.flags |= FLAG_DRAINING;
            let senders = state.drain_send_waiters();
            if !senders.is_empty() {
                self.inner.clear_send_waiters_bit();
            }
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
        let state = self.inner.lock_state();
        state.metrics_with(self.inner.load_local_len())
    }

    #[inline]
    fn user_len(&self) -> usize {
        let state = self.inner.lock_state();
        state.total_user_len_with(self.inner.load_local_len())
    }

    #[inline]
    fn is_draining(&self) -> bool {
        self.inner.lock_state().is_draining()
    }

    fn self_sender(&self) -> Rc<dyn SelfMsgSender<M>>
    where
        M: 'static,
    {
        Rc::new(SharedMailboxTx {
            actor_id: self.inner.actor_id,
            inner: Arc::clone(&self.inner),
        })
    }

    fn send_signal_sender(&self) -> Option<SendSignalSender> {
        let tx = SharedMailboxTx {
            actor_id: self.inner.actor_id,
            inner: Arc::clone(&self.inner),
        };
        Some(StdArc::new(move |sig| {
            let _ = tx.send_system(sig);
        }))
    }

    fn self_any_ref(&self) -> Option<StdArc<dyn core::any::Any + Send + Sync>>
    where
        M: 'static,
    {
        let tx = SharedMailboxTx {
            actor_id: self.inner.actor_id,
            inner: Arc::clone(&self.inner),
        };
        Some(StdArc::new(tx))
    }

    #[inline]
    fn self_shared_tx_erased(
        &self,
    ) -> Option<(
        SharedMailboxTx<M>,
        fn(&SharedMailboxTx<M>) -> StdArc<dyn core::any::Any + Send + Sync>,
        fn(&SharedMailboxTx<M>) -> SendSignalSender,
    )>
    where
        M: 'static,
    {
        fn to_any<T: Send + 'static>(
            tx: &SharedMailboxTx<T>,
        ) -> StdArc<dyn core::any::Any + Send + Sync> {
            StdArc::new(tx.clone())
        }
        fn to_send_signal<T: Send + 'static>(tx: &SharedMailboxTx<T>) -> SendSignalSender {
            let tx = tx.clone();
            StdArc::new(move |sig| {
                let _ = tx.send_system(sig);
            })
        }
        Some((
            SharedMailboxTx {
                actor_id: self.inner.actor_id,
                inner: Arc::clone(&self.inner),
            },
            to_any::<M>,
            to_send_signal::<M>,
        ))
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
