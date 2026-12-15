//! Deterministic Simulation Runtime (`SimRuntime`) for fast, reproducible
//! `#![no_std]` testing of mailbox backpressure, cooperative yielding, supervision,
//! and entity passivation races.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
    sync::Arc,
    task::Wake,
    vec::Vec,
};
use core::{
    cell::RefCell,
    fmt,
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll, Waker},
    time::Duration,
};

use crate::runtime::{ActorRuntime, Instant};

struct SimTask {
    future: Pin<Box<dyn Future<Output = ()>>>,
}

struct SimWakeFlag {
    woken: AtomicBool,
}

impl Wake for SimWakeFlag {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, Ordering::Release);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
    }
}

struct SimTimerEntry {
    deadline: Instant,
    fired: bool,
    waker: Option<Waker>,
}

struct SimState {
    now: Instant,
    next_id: u64,
    tasks: BTreeMap<u64, (SimTask, Arc<SimWakeFlag>)>,
    ready: VecDeque<u64>,
    timers: BTreeMap<u64, SimTimerEntry>,
    preempt_flag: bool,
    yield_count: u64,
}

impl SimState {
    fn new() -> Self {
        Self {
            now: Instant::ZERO,
            next_id: 1,
            tasks: BTreeMap::new(),
            ready: VecDeque::new(),
            timers: BTreeMap::new(),
            preempt_flag: false,
            yield_count: 0,
        }
    }

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = id.wrapping_add(1).max(1);
        id
    }

    fn collect_woken_tasks(&mut self) {
        for (&id, (_, flag)) in &self.tasks {
            if flag.woken.swap(false, Ordering::AcqRel) && !self.ready.contains(&id) {
                self.ready.push_back(id);
            }
        }
    }

    fn fire_due_timers(&mut self) -> Vec<Waker> {
        let now = self.now;
        let mut wakers = Vec::new();
        for entry in self.timers.values_mut() {
            if !entry.fired && entry.deadline <= now {
                entry.fired = true;
                if let Some(waker) = entry.waker.take() {
                    wakers.push(waker);
                }
            }
        }
        wakers
    }
}

/// Deterministic, single-threaded cooperative runtime with a controllable virtual clock.
#[derive(Clone)]
pub struct SimRuntime {
    state: Rc<RefCell<SimState>>,
}

impl fmt::Debug for SimRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("SimRuntime")
            .field("now", &state.now)
            .field("live_tasks", &state.tasks.len())
            .field("pending_timers", &state.timers.len())
            .finish()
    }
}

impl Default for SimRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl SimRuntime {
    /// Creates a new deterministic simulation runtime starting at `Instant::ZERO`.
    pub fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(SimState::new())),
        }
    }

    /// Sets the simulated preemption signal returned by [`ActorRuntime::need_preempt`].
    pub fn set_need_preempt(&self, preempt: bool) {
        self.state.borrow_mut().preempt_flag = preempt;
    }

    /// Returns how many times tasks yielded via [`ActorRuntime::yield_if_needed`].
    pub fn yield_count(&self) -> u64 {
        self.state.borrow().yield_count
    }

    /// Returns the number of live (not yet completed) tasks.
    pub fn live_tasks(&self) -> usize {
        self.state.borrow().tasks.len()
    }

    /// Advances the virtual clock by `duration` and wakes due timers without running tasks.
    pub fn advance(&self, duration: Duration) {
        let wakers = {
            let mut state = self.state.borrow_mut();
            state.now = state.now.saturating_add(duration);
            state.fire_due_timers()
        };
        for waker in wakers {
            waker.wake();
        }
    }

    /// Polls all ready tasks until no ready tasks remain at the current virtual timestamp.
    pub fn run_until_idle(&self) -> usize {
        let mut polls = 0usize;
        loop {
            let due_wakers = self.state.borrow_mut().fire_due_timers();
            for waker in due_wakers {
                waker.wake();
            }
            self.state.borrow_mut().collect_woken_tasks();
            let next_id = self.state.borrow_mut().ready.pop_front();
            let Some(id) = next_id else {
                break;
            };
            let removed = self.state.borrow_mut().tasks.remove(&id);
            let Some((mut task, flag)) = removed else {
                continue;
            };
            flag.woken.store(false, Ordering::Release);
            let waker = Waker::from(Arc::clone(&flag));
            let mut cx = Context::from_waker(&waker);
            polls += 1;
            match task.future.as_mut().poll(&mut cx) {
                Poll::Ready(()) => {}
                Poll::Pending => {
                    let re_woken = flag.woken.swap(false, Ordering::AcqRel);
                    let mut state = self.state.borrow_mut();
                    state.tasks.insert(id, (task, flag));
                    if re_woken && !state.ready.contains(&id) {
                        state.ready.push_back(id);
                    }
                }
            }
        }
        polls
    }

    /// Runs tasks until idle, stepping through every intermediate timer deadline up to `duration`.
    pub fn run_for(&self, duration: Duration) {
        let target = self.now().saturating_add(duration);
        loop {
            self.run_until_idle();
            let next_deadline = {
                let state = self.state.borrow();
                state
                    .timers
                    .values()
                    .filter(|t| !t.fired && t.deadline <= target)
                    .map(|t| t.deadline)
                    .min()
            };
            match next_deadline {
                Some(deadline) => {
                    let delta = deadline.saturating_duration_since(self.now());
                    self.advance(delta);
                }
                None => {
                    let remaining = target.saturating_duration_since(self.now());
                    if !remaining.is_zero() {
                        self.advance(remaining);
                        self.run_until_idle();
                    }
                    break;
                }
            }
        }
    }

    /// Runs a root future to completion on the simulator, auto-advancing virtual time
    /// across pending timers if all tasks park.
    pub fn block_on<F: Future + 'static>(&self, future: F) -> F::Output {
        let result: Rc<RefCell<Option<F::Output>>> = Rc::new(RefCell::new(None));
        let slot = Rc::clone(&result);
        self.spawn_local(async move {
            let out = future.await;
            *slot.borrow_mut() = Some(out);
        });
        loop {
            self.run_until_idle();
            if let Some(out) = result.borrow_mut().take() {
                return out;
            }
            let next_deadline = {
                let state = self.state.borrow();
                state
                    .timers
                    .values()
                    .filter(|t| !t.fired)
                    .map(|t| t.deadline)
                    .min()
            };
            let Some(deadline) = next_deadline else {
                panic!("SimRuntime::block_on deadlocked: no ready tasks and no pending timers");
            };
            let delta = deadline.saturating_duration_since(self.now());
            self.advance(delta);
        }
    }
}

/// Cooperative yield future for [`SimRuntime`].
pub struct SimYieldFuture {
    state: Rc<RefCell<SimState>>,
    yielded: bool,
}

impl fmt::Debug for SimYieldFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimYieldFuture")
            .field("yielded", &self.yielded)
            .finish()
    }
}

impl Future for SimYieldFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            self.state.borrow_mut().yield_count += 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

/// Virtual-clock sleep future for [`SimRuntime`].
pub struct SimSleepFuture {
    state: Rc<RefCell<SimState>>,
    deadline: Instant,
    timer_id: Option<u64>,
}

impl fmt::Debug for SimSleepFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimSleepFuture")
            .field("deadline", &self.deadline)
            .finish()
    }
}

impl Future for SimSleepFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut state = this.state.borrow_mut();
        if state.now >= this.deadline {
            if let Some(id) = this.timer_id.take() {
                state.timers.remove(&id);
            }
            return Poll::Ready(());
        }
        match this.timer_id {
            Some(id) => {
                if let Some(entry) = state.timers.get_mut(&id) {
                    if entry.fired {
                        state.timers.remove(&id);
                        this.timer_id = None;
                        return Poll::Ready(());
                    }
                    if entry
                        .waker
                        .as_ref()
                        .is_none_or(|w| !w.will_wake(cx.waker()))
                    {
                        entry.waker = Some(cx.waker().clone());
                    }
                }
            }
            None => {
                let id = state.alloc_id();
                this.timer_id = Some(id);
                state.timers.insert(
                    id,
                    SimTimerEntry {
                        deadline: this.deadline,
                        fired: false,
                        waker: Some(cx.waker().clone()),
                    },
                );
            }
        }
        Poll::Pending
    }
}

impl Drop for SimSleepFuture {
    fn drop(&mut self) {
        if let Some(id) = self.timer_id.take() {
            self.state.borrow_mut().timers.remove(&id);
        }
    }
}

impl ActorRuntime for SimRuntime {
    type SleepFuture = SimSleepFuture;

    fn spawn_local<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        let mut state = self.state.borrow_mut();
        let id = state.alloc_id();
        let flag = Arc::new(SimWakeFlag {
            woken: AtomicBool::new(false),
        });
        state.tasks.insert(
            id,
            (
                SimTask {
                    future: Box::pin(future),
                },
                flag,
            ),
        );
        state.ready.push_back(id);
    }

    #[inline]
    fn need_preempt(&self) -> bool {
        self.state.borrow().preempt_flag
    }

    #[inline]
    fn yield_if_needed(&self) -> impl Future<Output = ()> {
        SimYieldFuture {
            state: Rc::clone(&self.state),
            yielded: false,
        }
    }

    #[inline]
    fn now(&self) -> Instant {
        self.state.borrow().now
    }

    #[inline]
    fn sleep(&self, duration: Duration) -> Self::SleepFuture {
        let deadline = self.now().saturating_add(duration);
        SimSleepFuture {
            state: Rc::clone(&self.state),
            deadline,
            timer_id: None,
        }
    }
}
