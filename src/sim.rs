//! Deterministic Simulation Runtime (`SimRuntime`) for fast, reproducible
//! `#![no_std]` testing of mailbox backpressure, cooperative yielding, supervision,
//! and entity passivation races.
//!
//! Backed directly by the standalone Tier 0 [`dst_sim::SimExecutor`] engine,
//! unlocking seeded task-schedule fuzzing, spurious wakeups, timer jitter,
//! [`SimRng`], and FoundationDB-style [`BuggifyScope`] fault injection.

use core::{future::Future, time::Duration};

pub use dst_sim::{
    self, BuggifyConfig, BuggifyScope, SimExecutor, SimExecutorConfig, SimInstant, SimRng,
    SimSchedulePolicy, SimSleepFuture, SimYieldFuture,
};

use crate::runtime::{ActorRuntime, Instant};

/// Deterministic, single-threaded cooperative actor runtime with a controllable
/// virtual clock, pluggable task-schedule fuzzing, and built-in [`BuggifyScope`].
#[derive(Clone, Debug, Default)]
pub struct SimRuntime {
    executor: SimExecutor,
}

impl SimRuntime {
    /// Creates a new deterministic FIFO simulation runtime starting at `Instant::ZERO`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            executor: SimExecutor::new(),
        }
    }

    /// Creates a seeded deterministic simulation runtime using
    /// [`SimSchedulePolicy::RandomSeeded`].
    #[must_use]
    pub fn seeded(seed: u64) -> Self {
        Self {
            executor: SimExecutor::seeded(seed),
        }
    }

    /// Creates a simulation runtime with explicit [`SimExecutorConfig`].
    #[must_use]
    pub fn with_config(config: SimExecutorConfig) -> Self {
        Self {
            executor: SimExecutor::with_config(config),
        }
    }

    /// Borrows the underlying [`SimExecutor`].
    #[inline]
    #[must_use]
    pub const fn executor(&self) -> &SimExecutor {
        &self.executor
    }

    /// Returns the master PRNG seed configured on this runtime.
    #[inline]
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.executor.seed()
    }

    /// Sets the simulated preemption signal returned by [`ActorRuntime::need_preempt`].
    #[inline]
    pub fn set_need_preempt(&self, preempt: bool) {
        self.executor.set_need_preempt(preempt);
    }

    /// Returns how many times tasks yielded via [`ActorRuntime::yield_if_needed`].
    #[inline]
    #[must_use]
    pub fn yield_count(&self) -> u64 {
        self.executor.yield_count()
    }

    /// Returns total task polls executed on this runtime.
    #[inline]
    #[must_use]
    pub fn total_polls(&self) -> u64 {
        self.executor.total_polls()
    }

    /// Returns total spurious wakeups injected so far.
    #[inline]
    #[must_use]
    pub fn spurious_wakes_injected(&self) -> u64 {
        self.executor.spurious_wakes_injected()
    }

    /// Returns the number of live (not yet completed) tasks.
    #[inline]
    #[must_use]
    pub fn live_tasks(&self) -> usize {
        self.executor.live_tasks()
    }

    /// Runs a closure with mutable access to the runtime's deterministic [`SimRng`].
    #[inline]
    pub fn with_rng<R>(&self, f: impl FnOnce(&mut SimRng) -> R) -> R {
        self.executor.with_rng(f)
    }

    /// Runs a closure with mutable access to the runtime's [`BuggifyScope`].
    #[inline]
    pub fn with_buggify<R>(&self, f: impl FnOnce(&mut BuggifyScope) -> R) -> R {
        self.executor.with_buggify(f)
    }

    /// Advances the virtual clock by `duration` and wakes due timers without running tasks.
    #[inline]
    pub fn advance(&self, duration: Duration) {
        self.executor.advance(duration);
    }

    /// Polls at most one ready task, returning `true` if a task was polled.
    #[inline]
    pub fn step_one(&self) -> bool {
        self.executor.step_one()
    }

    /// Polls all ready tasks until no ready tasks remain at the current virtual timestamp.
    #[inline]
    pub fn run_until_idle(&self) -> usize {
        self.executor.run_until_idle()
    }

    /// Runs tasks until idle, stepping through every intermediate timer deadline up to `duration`.
    #[inline]
    pub fn run_for(&self, duration: Duration) {
        self.executor.run_for(duration);
    }

    /// Runs a root future to completion on the simulator, auto-advancing virtual time
    /// across pending timers if all tasks park.
    #[inline]
    pub fn block_on<F: Future + 'static>(&self, future: F) -> F::Output {
        self.executor.block_on(future)
    }
}

impl ActorRuntime for SimRuntime {
    type SleepFuture = SimSleepFuture;

    #[inline]
    fn spawn_local<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        self.executor.spawn_local(future);
    }

    #[inline]
    fn need_preempt(&self) -> bool {
        self.executor.need_preempt()
    }

    #[inline]
    fn yield_if_needed(&self) -> impl Future<Output = ()> {
        self.executor.yield_now()
    }

    #[inline]
    fn now(&self) -> Instant {
        Instant::from_nanos(self.executor.now().as_nanos())
    }

    #[inline]
    fn sleep(&self, duration: Duration) -> Self::SleepFuture {
        self.executor.sleep(duration)
    }
}
