//! Exhaustive cross-core concurrency proofs using Loom (DPOR thread-interleaving verifier).
//!
//! Proves invariants from `docs/VERIFICATION.md`:
//! - `MB-1` (`NoLostWakeup`): dropping a woken `SendFuture` hands off wakeup to the next waiter.
//! - `MB-5` (`LockAndBorrowDiscipline`): zero `MutexGuard` held on the calling thread across
//!   `Waker::wake()`, user payload `Drop`, or watch callbacks.
//! - `MB-6` (`AskWholeDeadlineAndCancel`): `ReplyTo` send/cancel/drop races never leak or hang.
//! - `H2-3` (`CreditBasedNetworkBackpressure`): `CreditWindow` woken-waiter drop handoff &
//!   exact credit conservation.
//! - `REG-1` / `REG-2`: `Receptionist` concurrent register vs. actor-stop watch cleanup has
//!   zero AB-BA lock deadlock and never leaves stale handles or orphaned watchers.

#![forbid(unsafe_code)]

use std::{
    cell::Cell,
    collections::VecDeque,
    future::Future,
    ops::{Deref, DerefMut},
    pin::Pin,
    task::{Context, Poll, Wake, Waker},
};

use loom::{
    future::block_on,
    sync::{Arc, Mutex, MutexGuard},
    thread,
};
use std::sync::atomic::{AtomicUsize, Ordering};

loom::thread_local! {
    static HELD_LOCKS: Cell<usize> = Cell::new(0);
}

fn assert_no_locks_held(where_label: &'static str) {
    HELD_LOCKS.with(|depth| {
        assert_eq!(
            depth.get(),
            0,
            "MB-5/REG-2 violation: MutexGuard was still held during {where_label}"
        );
    });
}

struct TrackedMutex<T> {
    inner: Mutex<T>,
}

struct TrackedGuard<'a, T> {
    guard: MutexGuard<'a, T>,
}

impl<T> TrackedMutex<T> {
    fn new(val: T) -> Self {
        Self {
            inner: Mutex::new(val),
        }
    }

    fn lock(&self) -> TrackedGuard<'_, T> {
        let guard = self.inner.lock().unwrap();
        HELD_LOCKS.with(|d| d.set(d.get() + 1));
        TrackedGuard { guard }
    }
}

impl<T> Deref for TrackedGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> DerefMut for TrackedGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

impl<T> Drop for TrackedGuard<'_, T> {
    fn drop(&mut self) {
        HELD_LOCKS.with(|d| d.set(d.get() - 1));
    }
}

struct LockProbePayload {
    value: u32,
    drops: std::sync::Arc<AtomicUsize>,
}

impl Drop for LockProbePayload {
    fn drop(&mut self) {
        assert_no_locks_held("user payload Drop");
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

struct LockProbeWaker {
    inner: Waker,
}

impl Wake for LockProbeWaker {
    fn wake(self: std::sync::Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &std::sync::Arc<Self>) {
        assert_no_locks_held("Waker::wake()");
        self.inner.wake_by_ref();
    }
}

fn wrap_waker_with_lock_probe(inner: Waker) -> Waker {
    Waker::from(std::sync::Arc::new(LockProbeWaker { inner }))
}

struct MailboxSendWaiter {
    id: u64,
    waker: Waker,
}

struct LoomMailboxState<M> {
    capacity: usize,
    queue: VecDeque<M>,
    closed: bool,
    next_waiter_id: u64,
    send_waiters: VecDeque<MailboxSendWaiter>,
    recv_waker: Option<Waker>,
}

impl<M> LoomMailboxState<M> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            queue: VecDeque::new(),
            closed: false,
            next_waiter_id: 1,
            send_waiters: VecDeque::new(),
            recv_waker: None,
        }
    }

    fn is_full(&self) -> bool {
        self.queue.len() >= self.capacity
    }

    fn alloc_waiter_id(&mut self) -> u64 {
        let id = self.next_waiter_id;
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
        id
    }
}

struct LoomSendFuture<M: Send + 'static> {
    state: Arc<TrackedMutex<LoomMailboxState<M>>>,
    msg: Option<M>,
    waiter_id: Option<u64>,
}

impl<M: Send + 'static> Unpin for LoomSendFuture<M> {}

impl<M: Send + 'static> Future for LoomSendFuture<M> {
    type Output = Result<(), M>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let msg = this.msg.take().expect("polled after completion");
        let probed_waker = wrap_waker_with_lock_probe(cx.waker().clone());

        let outcome = {
            let mut guard = this.state.lock();
            if guard.closed {
                if let Some(id) = this.waiter_id.take()
                    && let Some(pos) = guard.send_waiters.iter().position(|w| w.id == id)
                {
                    guard.send_waiters.remove(pos);
                }
                Err(Ok(msg))
            } else if !guard.is_full() {
                guard.queue.push_back(msg);
                if let Some(id) = this.waiter_id.take()
                    && let Some(pos) = guard.send_waiters.iter().position(|w| w.id == id)
                {
                    guard.send_waiters.remove(pos);
                }
                Ok(guard.recv_waker.take())
            } else {
                match this.waiter_id {
                    Some(id) => {
                        if let Some(entry) = guard.send_waiters.iter_mut().find(|w| w.id == id) {
                            entry.waker = probed_waker;
                        } else {
                            guard.send_waiters.push_back(MailboxSendWaiter {
                                id,
                                waker: probed_waker,
                            });
                        }
                    }
                    None => {
                        let id = guard.alloc_waiter_id();
                        this.waiter_id = Some(id);
                        guard.send_waiters.push_back(MailboxSendWaiter {
                            id,
                            waker: probed_waker,
                        });
                    }
                }
                Err(Err(msg))
            }
        };

        match outcome {
            Ok(recv_waker) => {
                if let Some(w) = recv_waker {
                    w.wake();
                }
                Poll::Ready(Ok(()))
            }
            Err(Ok(m)) => Poll::Ready(Err(m)),
            Err(Err(m)) => {
                this.msg = Some(m);
                Poll::Pending
            }
        }
    }
}

impl<M: Send + 'static> Drop for LoomSendFuture<M> {
    fn drop(&mut self) {
        let Some(id) = self.waiter_id.take() else {
            return;
        };
        let next_waker = {
            let mut guard = self.state.lock();
            if let Some(pos) = guard.send_waiters.iter().position(|w| w.id == id) {
                guard.send_waiters.remove(pos);
                None
            } else if self.msg.is_some() && (!guard.is_full() || guard.closed) {
                guard.send_waiters.pop_front().map(|w| w.waker)
            } else {
                None
            }
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

struct LoomRecvFuture<M> {
    state: Arc<TrackedMutex<LoomMailboxState<M>>>,
}

impl<M> Future for LoomRecvFuture<M> {
    type Output = Option<M>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let outcome = {
            let mut guard = self.state.lock();
            if let Some(msg) = guard.queue.pop_front() {
                let sw = if !guard.is_full() && !guard.closed {
                    guard.send_waiters.pop_front().map(|w| w.waker)
                } else {
                    None
                };
                Some((Some(msg), sw))
            } else if guard.closed {
                Some((None, None))
            } else {
                guard.recv_waker = Some(wrap_waker_with_lock_probe(cx.waker().clone()));
                None
            }
        };
        match outcome {
            Some((item, sw)) => {
                if let Some(w) = sw {
                    w.wake();
                }
                Poll::Ready(item)
            }
            None => Poll::Pending,
        }
    }
}

/// Proves `MB-1` (`NoLostWakeup`) and `MB-5` (`LockAndBorrowDiscipline`):
/// When a woken `SharedMailbox` sender is dropped before re-polling, the next parked
/// sender MUST receive the handed-off wakeup and deliver its message, and no `MutexGuard`
/// is ever held across `Waker::wake()` or payload `Drop`.
#[test]
fn loom_shared_mailbox_woken_sender_drop_handoff_and_lock_discipline() {
    loom::model(|| {
        let state = Arc::new(TrackedMutex::new(LoomMailboxState::new(1)));
        let drops = std::sync::Arc::new(AtomicUsize::new(0));

        {
            let mut guard = state.lock();
            guard.queue.push_back(LockProbePayload {
                value: 1,
                drops: std::sync::Arc::clone(&drops),
            });
        }

        let mut cancelled_fut = LoomSendFuture {
            state: Arc::clone(&state),
            msg: Some(LockProbePayload {
                value: 2,
                drops: std::sync::Arc::clone(&drops),
            }),
            waiter_id: None,
        };
        let noop = noop_waker();
        let mut cx = Context::from_waker(&noop);
        assert!(Pin::new(&mut cancelled_fut).poll(&mut cx).is_pending());

        let s2_state = Arc::clone(&state);
        let s2_drops = std::sync::Arc::clone(&drops);
        let t2 = thread::spawn(move || {
            let fut = LoomSendFuture {
                state: s2_state,
                msg: Some(LockProbePayload {
                    value: 3,
                    drops: s2_drops,
                }),
                waiter_id: None,
            };
            assert!(block_on(fut).is_ok());
        });

        let r_state = Arc::clone(&state);
        let t_recv = thread::spawn(move || {
            let (m1, sw) = {
                let mut guard = r_state.lock();
                let m = guard.queue.pop_front().unwrap();
                let sw = if !guard.is_full() && !guard.closed {
                    guard.send_waiters.pop_front().map(|w| w.waker)
                } else {
                    None
                };
                (m, sw)
            };
            if let Some(w) = sw {
                w.wake();
            }
            assert_eq!(m1.value, 1);
            drop(m1);

            let m2 = block_on(LoomRecvFuture {
                state: Arc::clone(&r_state),
            })
            .unwrap();
            assert_eq!(m2.value, 3);
            drop(m2);
        });

        drop(cancelled_fut);
        t2.join().unwrap();
        t_recv.join().unwrap();

        assert_eq!(drops.load(Ordering::SeqCst), 3);
    });
}

enum LoomOneshotState<R> {
    Empty { waker: Option<Waker> },
    Sent(R),
    Closed,
}

struct LoomReplyTo<R> {
    state: Arc<TrackedMutex<LoomOneshotState<R>>>,
    completed: bool,
}

impl<R> LoomReplyTo<R> {
    fn channel() -> (Self, LoomReplyFuture<R>) {
        let state = Arc::new(TrackedMutex::new(LoomOneshotState::Empty { waker: None }));
        (
            Self {
                state: Arc::clone(&state),
                completed: false,
            },
            LoomReplyFuture { state },
        )
    }

    fn send(mut self, value: R) -> Result<(), R> {
        self.completed = true;
        let outcome = {
            let mut guard = self.state.lock();
            match std::mem::replace(&mut *guard, LoomOneshotState::Closed) {
                LoomOneshotState::Empty { waker } => {
                    *guard = LoomOneshotState::Sent(value);
                    Ok(waker)
                }
                LoomOneshotState::Closed => Err(value),
                LoomOneshotState::Sent(existing) => {
                    *guard = LoomOneshotState::Sent(existing);
                    Err(value)
                }
            }
        };
        match outcome {
            Ok(Some(w)) => {
                w.wake();
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(v) => Err(v),
        }
    }
}

impl<R> Drop for LoomReplyTo<R> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let waker = {
            let mut guard = self.state.lock();
            match std::mem::replace(&mut *guard, LoomOneshotState::Closed) {
                LoomOneshotState::Empty { waker } => waker,
                LoomOneshotState::Closed => None,
                LoomOneshotState::Sent(val) => {
                    *guard = LoomOneshotState::Sent(val);
                    None
                }
            }
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

struct LoomReplyFuture<R> {
    state: Arc<TrackedMutex<LoomOneshotState<R>>>,
}

impl<R: Send + 'static> Future for LoomReplyFuture<R> {
    type Output = Result<R, ()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let probed = wrap_waker_with_lock_probe(cx.waker().clone());
        let mut guard = self.state.lock();
        match std::mem::replace(&mut *guard, LoomOneshotState::Closed) {
            LoomOneshotState::Sent(val) => Poll::Ready(Ok(val)),
            LoomOneshotState::Closed => Poll::Ready(Err(())),
            LoomOneshotState::Empty { .. } => {
                *guard = LoomOneshotState::Empty {
                    waker: Some(probed),
                };
                Poll::Pending
            }
        }
    }
}

impl<R> Drop for LoomReplyFuture<R> {
    fn drop(&mut self) {
        let discarded = {
            let mut guard = self.state.lock();
            match std::mem::replace(&mut *guard, LoomOneshotState::Closed) {
                LoomOneshotState::Sent(val) => Some(val),
                LoomOneshotState::Empty { .. } | LoomOneshotState::Closed => None,
            }
        };
        drop(discarded);
    }
}

/// Proves `MB-6` (`AskWholeDeadlineAndCancel`) and `MB-5` on `ReplyTo`:
/// Concurrent `send()` vs `Future::poll()`, concurrent `send()` vs `Future::drop()`,
/// and concurrent `ReplyTo::drop()` vs `Future::poll()` never hang, never leak `R`,
/// and never hold the lock across `Waker::wake()` or `Drop`.
#[test]
fn loom_reply_to_send_cancel_and_drop_races() {
    loom::model(|| {
        let (tx, rx) = LoomReplyTo::<LockProbePayload>::channel();
        let drops = std::sync::Arc::new(AtomicUsize::new(0));
        let d_c = std::sync::Arc::clone(&drops);

        let sender = thread::spawn(move || {
            let _ = tx.send(LockProbePayload {
                value: 42,
                drops: d_c,
            });
        });

        let got = block_on(rx).expect("reply must arrive cleanly");
        assert_eq!(got.value, 42);
        drop(got);
        sender.join().unwrap();
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    });

    loom::model(|| {
        let (tx, rx) = LoomReplyTo::<LockProbePayload>::channel();
        let drops = std::sync::Arc::new(AtomicUsize::new(0));
        let d_c = std::sync::Arc::clone(&drops);

        let sender = thread::spawn(move || {
            let _ = tx.send(LockProbePayload {
                value: 99,
                drops: d_c,
            });
        });

        drop(rx);
        sender.join().unwrap();
        assert_eq!(
            drops.load(Ordering::SeqCst),
            1,
            "cancelled ReplyFuture must drop reply payload exactly once outside lock"
        );
    });

    loom::model(|| {
        let (tx, rx) = LoomReplyTo::<u32>::channel();
        let dropper = thread::spawn(move || {
            drop(tx);
        });
        assert_eq!(block_on(rx), Err(()));
        dropper.join().unwrap();
    });
}

struct LoomCreditWaiter {
    id: u64,
    waker: Waker,
    woken: bool,
}

struct LoomCreditWindow {
    available: u32,
    max_credits: u32,
    closed: bool,
    next_waiter_id: u64,
    waiters: VecDeque<LoomCreditWaiter>,
}

impl LoomCreditWindow {
    fn new(initial: u32, max_credits: u32) -> Self {
        Self {
            available: initial,
            max_credits,
            closed: false,
            next_waiter_id: 1,
            waiters: VecDeque::new(),
        }
    }

    fn poll_acquire(&mut self, waker: Waker, slot: &mut Option<u64>) -> Poll<Result<(), ()>> {
        if self.closed {
            if let Some(id) = slot.take()
                && let Some(pos) = self.waiters.iter().position(|w| w.id == id)
            {
                self.waiters.remove(pos);
            }
            return Poll::Ready(Err(()));
        }
        if self.available > 0 {
            self.available -= 1;
            if let Some(id) = slot.take()
                && let Some(pos) = self.waiters.iter().position(|w| w.id == id)
            {
                self.waiters.remove(pos);
            }
            return Poll::Ready(Ok(()));
        }
        if let Some(id) = *slot
            && let Some(entry) = self.waiters.iter_mut().find(|w| w.id == id)
        {
            entry.waker = waker;
            entry.woken = false;
            return Poll::Pending;
        }
        let id = self.next_waiter_id;
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1).max(1);
        self.waiters.push_back(LoomCreditWaiter {
            id,
            waker,
            woken: false,
        });
        *slot = Some(id);
        Poll::Pending
    }

    fn cancel_waiter(&mut self, waiter_id: u64) -> Option<Waker> {
        let pos = self.waiters.iter().position(|w| w.id == waiter_id)?;
        let removed = self.waiters.remove(pos)?;
        if removed.woken && (self.available > 0 || self.closed) {
            for waiter in &mut self.waiters {
                if !waiter.woken {
                    waiter.woken = true;
                    return Some(waiter.waker.clone());
                }
            }
        }
        None
    }

    fn grant(&mut self, credits: u32) -> Vec<Waker> {
        if self.closed || credits == 0 {
            return Vec::new();
        }
        self.available = self.available.saturating_add(credits).min(self.max_credits);
        let mut out = Vec::new();
        let mut budget = self.available as usize;
        for waiter in &mut self.waiters {
            if !waiter.woken && budget > 0 {
                waiter.woken = true;
                out.push(waiter.waker.clone());
                budget -= 1;
            }
        }
        out
    }
}

struct LoomAcquireFuture {
    win: Arc<TrackedMutex<LoomCreditWindow>>,
    slot: Option<u64>,
}

impl Future for LoomAcquireFuture {
    type Output = Result<(), ()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let probed = wrap_waker_with_lock_probe(cx.waker().clone());
        this.win.lock().poll_acquire(probed, &mut this.slot)
    }
}

impl Drop for LoomAcquireFuture {
    fn drop(&mut self) {
        let Some(id) = self.slot.take() else {
            return;
        };
        let handoff = self.win.lock().cancel_waiter(id);
        if let Some(w) = handoff {
            w.wake();
        }
    }
}

/// Proves `H2-3` (`CreditBasedNetworkBackpressure`):
/// Dropping a woken credit waiter hands off its credit wakeup to the next waiter with
/// zero lost wakeups, zero lock held across `wake()`, and exact credit conservation.
#[test]
fn loom_credit_window_woken_waiter_drop_handoff() {
    loom::model(|| {
        let win = Arc::new(TrackedMutex::new(LoomCreditWindow::new(0, 2)));

        let mut cancelled = LoomAcquireFuture {
            win: Arc::clone(&win),
            slot: None,
        };
        let noop = noop_waker();
        let mut cx = Context::from_waker(&noop);
        assert!(Pin::new(&mut cancelled).poll(&mut cx).is_pending());

        let w2 = Arc::clone(&win);
        let t2 = thread::spawn(move || {
            let fut = LoomAcquireFuture {
                win: w2,
                slot: None,
            };
            assert!(block_on(fut).is_ok());
        });

        let w3 = Arc::clone(&win);
        let t3 = thread::spawn(move || {
            let wakers = w3.lock().grant(1);
            for w in wakers {
                w.wake();
            }
        });

        drop(cancelled);
        t3.join().unwrap();
        t2.join().unwrap();

        assert_eq!(
            win.lock().available,
            0,
            "H2-3 violation: single granted credit must be consumed exactly once by waiter 2"
        );
    });
}

type WatchCallback = Box<dyn FnOnce() + Send>;

struct LoomActorWatchState {
    closed: bool,
    next_wid: u64,
    watchers: Vec<(u64, WatchCallback)>,
}

struct LoomReceptionist {
    entries: TrackedMutex<Vec<(u64, Option<u64>)>>,
}

impl LoomReceptionist {
    fn new() -> Self {
        Self {
            entries: TrackedMutex::new(Vec::new()),
        }
    }

    fn register(
        reg: &Arc<Self>,
        actor_id: u64,
        actor: &Arc<TrackedMutex<LoomActorWatchState>>,
    ) {
        let need_watch = {
            let mut entries = reg.entries.lock();
            if entries.iter().any(|(id, _)| *id == actor_id) {
                false
            } else {
                entries.push((actor_id, None));
                true
            }
        };
        if !need_watch {
            return;
        }
        let reg_cb = Arc::clone(reg);
        let cb: WatchCallback = Box::new(move || {
            assert_no_locks_held("Receptionist watch callback");
            reg_cb.deregister(actor_id);
        });
        let (wid, immediate_cb) = {
            let mut m = actor.lock();
            let wid = m.next_wid;
            m.next_wid += 1;
            if m.closed {
                (wid, Some(cb))
            } else {
                m.watchers.push((wid, cb));
                (wid, None)
            }
        };
        if let Some(cb) = immediate_cb {
            cb();
        }
        let orphan_wid = {
            let mut entries = reg.entries.lock();
            if let Some(slot) = entries.iter_mut().find(|(id, _)| *id == actor_id) {
                slot.1 = Some(wid);
                None
            } else {
                Some(wid)
            }
        };
        if let Some(w) = orphan_wid {
            actor.lock().watchers.retain(|(id, _)| *id != w);
        }
    }

    fn deregister(&self, actor_id: u64) {
        let mut entries = self.entries.lock();
        entries.retain(|(id, _)| *id != actor_id);
    }

    fn len(&self) -> usize {
        self.entries.lock().len()
    }
}

/// Proves `REG-1` (`NoStaleHandlesAfterStop`) and `REG-2` (`NoLockAcrossWatchOrDrop`):
/// Concurrent `Receptionist::register`, `find`, and actor stop/watch firing never
/// AB-BA deadlocks and always converges to zero stale handles and zero leaked watchers.
#[test]
fn loom_receptionist_concurrent_register_and_stop_cleanup() {
    loom::model(|| {
        let reg = Arc::new(LoomReceptionist::new());
        let actor = Arc::new(TrackedMutex::new(LoomActorWatchState {
            closed: false,
            next_wid: 1,
            watchers: Vec::new(),
        }));

        let reg_1 = Arc::clone(&reg);
        let actor_1 = Arc::clone(&actor);
        let t_reg = thread::spawn(move || {
            LoomReceptionist::register(&reg_1, 1, &actor_1);
        });

        let reg_2 = Arc::clone(&reg);
        let t_find = thread::spawn(move || {
            let count = reg_2.len();
            assert!(count <= 1);
        });

        let actor_3 = Arc::clone(&actor);
        let t_stop = thread::spawn(move || {
            let watchers = {
                let mut guard = actor_3.lock();
                guard.closed = true;
                std::mem::take(&mut guard.watchers)
            };
            for (_, cb) in watchers {
                assert_no_locks_held("actor close watch dispatch");
                cb();
            }
        });

        t_reg.join().unwrap();
        t_find.join().unwrap();
        t_stop.join().unwrap();

        assert_eq!(
            reg.len(),
            0,
            "REG-1 violation: stopped actor left a stale handle in Receptionist"
        );
        assert!(
            actor.lock().watchers.is_empty(),
            "REG-1 violation: leaked watcher after concurrent register + stop"
        );
    });
}

fn noop_waker() -> Waker {
    Waker::noop().clone()
}
