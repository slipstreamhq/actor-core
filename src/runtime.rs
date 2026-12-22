//! OS-agnostic runtime, ambient timer, shutdown gate, and monotonic clock
//! abstractions for `actor-core`.

use alloc::{boxed::Box, rc::Rc, vec::Vec};
use core::{
    cell::RefCell,
    fmt,
    future::{Future, poll_fn},
    pin::{Pin, pin},
    task::{Poll, Waker},
    time::Duration,
};

use crate::{
    error::PanicPolicy,
    id::{ActorId, ActorIdGenerator},
    runner::PollBoundary,
};

/// Monotonic timestamp expressed as nanoseconds since an arbitrary runtime epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(pub u64);

impl Instant {
    /// Zero instant at runtime start.
    pub const ZERO: Self = Self(0);

    /// Constructs an [`Instant`] from nanoseconds.
    #[inline]
    pub const fn from_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Returns the raw nanosecond value.
    #[inline]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Advances this instant by `duration`, saturating at `u64::MAX` nanoseconds.
    #[inline]
    pub fn saturating_add(self, duration: Duration) -> Self {
        let add = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(add))
    }

    /// Returns the elapsed [`Duration`] since `earlier`, or [`Duration::ZERO`] if
    /// `earlier` is after `self`.
    #[inline]
    pub const fn saturating_duration_since(self, earlier: Self) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

/// Zero-sized marker for runtimes that expose an ambient thread-local timer
/// (for example Glommio `Timer::new`, Tokio `tokio::time::sleep`, or bare-metal
/// `glommio_metal_runtime::timer`).
///
/// Carried as a zero-byte `PhantomData` marker on cross-shard handles
/// ([`crate::ActorRef`], [`crate::Recipient`], [`crate::ShardRegion`],
/// [`crate::PoolRouter`], [`crate::TestProbe`]) so `ask_timeout` works on any
/// runtime without growing handles or requiring `+ Send` on `!Send` timers.
pub trait AmbientTimer: Copy + Default + Send + Sync + 'static {
    /// Sleep future produced by [`Self::sleep`].
    ///
    /// Deliberately does **not** require `Send` so `!Send` thread-per-core timers
    /// (Glommio `Timer`, bare-metal `MetalTimer`) implement it directly while
    /// `Send` timers (Tokio `Sleep`) propagate `Send` automatically to callers.
    type SleepFuture: Future<Output = ()>;

    /// Sleeps asynchronously for `duration` using the ambient runtime timer.
    fn sleep(duration: Duration) -> Self::SleepFuture;
}

/// Default zero-sized timer marker used when no ambient runtime timer is attached.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct NoAmbientTimer;

/// Races `future` against a whole-operation deadline on ambient timer `T`.
///
/// Polls `future` before arming/polling the timer so an immediately ready future
/// succeeds even when `duration` is [`Duration::ZERO`].
pub async fn ambient_timeout<T: AmbientTimer, F: Future>(
    duration: Duration,
    future: F,
) -> Result<F::Output, Duration> {
    let mut fut = pin!(future);
    if duration.is_zero() {
        return poll_fn(|cx| match fut.as_mut().poll(cx) {
            Poll::Ready(val) => Poll::Ready(Ok(val)),
            Poll::Pending => Poll::Ready(Err(duration)),
        })
        .await;
    }
    let mut sleep = pin!(T::sleep(duration));
    poll_fn(|cx| {
        if let Poll::Ready(val) = fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(val));
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(duration));
        }
        Poll::Pending
    })
    .await
}

/// Minimal thread-local cooperative runtime trait implemented by Glommio,
/// Tokio `LocalSet`, bare-metal `glommio-metal-runtime`, and `SimRuntime`.
pub trait ActorRuntime: Clone + 'static {
    /// Future returned by [`Self::sleep`].
    type SleepFuture: Future<Output = ()>;

    /// Spawns a `!Send` task onto the current shard/executor.
    fn spawn_local<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static;

    /// Returns `true` when the runtime advises cooperative yielding (e.g.,
    /// Glommio's latency ring preemption signal).
    fn need_preempt(&self) -> bool;

    /// Yields execution cooperatively when needed so sibling actors and latency-
    /// sensitive queues can make progress.
    fn yield_if_needed(&self) -> impl Future<Output = ()>;

    /// Returns the current monotonic timestamp on this shard.
    fn now(&self) -> Instant;

    /// Sleeps asynchronously for `duration`.
    fn sleep(&self, duration: Duration) -> Self::SleepFuture;
}

/// Races `future` against a whole-operation deadline on `runtime`.
///
/// The inner future is polled before the timer so a future completing on the
/// exact deadline succeeds rather than spuriously timing out.
pub async fn timeout<R: ActorRuntime, F: Future>(
    runtime: &R,
    duration: Duration,
    future: F,
) -> Result<F::Output, Duration> {
    let mut fut = pin!(future);
    let mut sleep = pin!(runtime.sleep(duration));
    poll_fn(|cx| {
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(duration));
        }
        Poll::Pending
    })
    .await
}

/// Shard-local `!Send` shutdown gate tracking spawned actor tasks.
///
/// Once [`Self::close`] begins, new spawns fail guard acquisition and
/// [`Self::close`] resolves only after every active task guard has been dropped.
pub trait ShutdownGate: Clone + 'static {
    /// Returns `true` while the gate still accepts newly spawned tasks.
    fn is_open(&self) -> bool;

    /// Prevents further spawns and resolves once all active tasks have exited.
    ///
    /// Implementations must be idempotent when called repeatedly (for example
    /// escalating after a timed-out graceful `close()`).
    fn close(&self) -> impl Future<Output = ()>;
}

struct TaskGateState {
    open: bool,
    active: usize,
    close_wakers: Vec<Waker>,
}

/// Pure `#![no_std]` shard-local `!Send` shutdown gate tracking all actor tasks
/// spawned on an [`crate::ActorSystem`].
///
/// Once [`Self::close`] begins, new spawns are rejected and [`Self::close`]
/// resolves only after every in-flight task has exited (including unwinds or
/// cancellations). Supports multiple concurrent `close()` callers safely.
#[derive(Clone)]
pub struct TaskGate {
    state: Rc<RefCell<TaskGateState>>,
}

impl fmt::Debug for TaskGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("TaskGate")
            .field("open", &state.open)
            .field("active", &state.active)
            .finish()
    }
}

impl Default for TaskGate {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII guard acquired from [`TaskGate::try_acquire_guard`]; decrements the
/// active task count on drop and wakes any pending [`TaskGate::close`] callers
/// once the count reaches zero.
pub struct GateGuard {
    state: Rc<RefCell<TaskGateState>>,
}

impl fmt::Debug for GateGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateGuard").finish()
    }
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        let wakers = {
            let mut st = self.state.borrow_mut();
            st.active = st.active.saturating_sub(1);
            if st.active == 0 && !st.open {
                core::mem::take(&mut st.close_wakers)
            } else {
                Vec::new()
            }
        };
        for w in wakers {
            w.wake();
        }
    }
}

impl TaskGate {
    /// Creates an open [`TaskGate`] with zero active tasks.
    pub fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(TaskGateState {
                open: true,
                active: 0,
                close_wakers: Vec::new(),
            })),
        }
    }

    /// Returns `true` if the gate is still accepting newly spawned tasks.
    #[inline]
    pub fn is_open(&self) -> bool {
        self.state.borrow().open
    }

    /// Returns the number of currently active tasks tracked by this gate.
    #[inline]
    pub fn active_count(&self) -> usize {
        self.state.borrow().active
    }

    /// Acquires a [`GateGuard`] if the gate is open, allowing callers to embed the
    /// guard directly inside a single spawned future without nesting a second async
    /// state machine.
    #[inline]
    pub fn try_acquire_guard(&self) -> Option<GateGuard> {
        {
            let mut st = self.state.borrow_mut();
            if !st.open {
                return None;
            }
            st.active += 1;
        }
        Some(GateGuard {
            state: Rc::clone(&self.state),
        })
    }

    /// Spawns `future` onto `spawn` if the gate is still open. Returns `false`
    /// and drops `future` once closing.
    pub fn spawn_with<F, S>(&self, future: F, spawn: S) -> bool
    where
        F: Future<Output = ()> + 'static,
        S: FnOnce(Pin<Box<dyn Future<Output = ()>>>),
    {
        let Some(guard) = self.try_acquire_guard() else {
            return false;
        };
        spawn(Box::pin(async move {
            let _guard = guard;
            future.await;
        }));
        true
    }

    /// Prevents further spawns and resolves once all active tasks have exited.
    pub async fn close(&self) {
        {
            let mut st = self.state.borrow_mut();
            st.open = false;
            if st.active == 0 {
                return;
            }
        }
        poll_fn(|cx| {
            let mut st = self.state.borrow_mut();
            if st.active == 0 {
                Poll::Ready(())
            } else {
                let waker = cx.waker();
                if !st.close_wakers.iter().any(|w| w.will_wake(waker)) {
                    st.close_wakers.push(waker.clone());
                }
                Poll::Pending
            }
        })
        .await;
    }
}

impl ShutdownGate for TaskGate {
    #[inline]
    fn is_open(&self) -> bool {
        TaskGate::is_open(self)
    }

    #[inline]
    fn close(&self) -> impl Future<Output = ()> {
        TaskGate::close(self)
    }
}

/// Extension of [`ActorRuntime`] providing gate-tracked single-frame task spawning,
/// an ambient timer marker, and a [`PollBoundary`] constructor for [`crate::ActorSystem`].
pub trait GatedActorRuntime: ActorRuntime {
    /// Shutdown gate type owned by [`crate::ActorSystem<Self>`].
    type Gate: ShutdownGate;
    /// RAII task guard embedded directly inside [`crate::run_actor_with_guard`].
    type Guard: 'static;
    /// Zero-sized ambient timer marker propagated to [`crate::ActorRef`] and [`crate::ShardRegion`].
    type Timer: Copy + Default + Send + Sync + 'static;
    /// Concrete [`PollBoundary`] produced for a [`PanicPolicy`].
    type Boundary: PollBoundary + Clone + 'static;

    /// Creates a new open shutdown gate and binds a runtime instance to it.
    fn new_gated() -> (Self, Self::Gate);

    /// Acquires a shutdown-gate guard if the gate is open, returning `None` once closing.
    fn try_acquire_guard(&self) -> Option<Self::Guard>;

    /// Spawns `future` directly onto the executor without an extra gate-wrapper
    /// future (used when the caller already holds [`Self::Guard`] inside `future`).
    fn spawn_unguarded<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static;

    /// Constructs the [`PollBoundary`] corresponding to `policy`.
    fn boundary(&self, policy: PanicPolicy) -> Self::Boundary;
}

/// Object-safe runtime bridge backing actor-local timers and `ctx.spawn_child`
/// without adding a runtime generic parameter to [`ActorContext`](crate::actor::ActorContext).
pub(crate) trait DynActorRuntime {
    fn spawn_boxed(&self, future: Pin<Box<dyn Future<Output = ()>>>);
    fn need_preempt(&self) -> bool;
    fn yield_boxed(&self) -> Pin<Box<dyn Future<Output = ()>>>;
    fn now(&self) -> Instant;
    fn sleep_boxed(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()>>>;
    fn next_actor_id(&self) -> ActorId;
}

struct RuntimeBridge<R> {
    runtime: R,
    id_gen: Rc<ActorIdGenerator>,
}

impl<R: ActorRuntime> DynActorRuntime for RuntimeBridge<R> {
    fn spawn_boxed(&self, future: Pin<Box<dyn Future<Output = ()>>>) {
        self.runtime.spawn_local(future);
    }

    fn need_preempt(&self) -> bool {
        self.runtime.need_preempt()
    }

    fn yield_boxed(&self) -> Pin<Box<dyn Future<Output = ()>>> {
        let rt = self.runtime.clone();
        Box::pin(async move { rt.yield_if_needed().await })
    }

    fn now(&self) -> Instant {
        self.runtime.now()
    }

    fn sleep_boxed(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()>>> {
        let rt = self.runtime.clone();
        Box::pin(async move { rt.sleep(duration).await })
    }

    fn next_actor_id(&self) -> ActorId {
        self.id_gen.next_id()
    }
}

/// Type-erased [`ActorRuntime`] handle used internally by [`ActorContext`](crate::actor::ActorContext)
/// and reusable across actors on the same shard via [`crate::run_actor_with_handles`].
#[derive(Clone)]
pub struct RuntimeHandle {
    inner: Rc<dyn DynActorRuntime>,
}

impl fmt::Debug for RuntimeHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeHandle").finish()
    }
}

impl RuntimeHandle {
    /// Creates a reusable type-erased runtime handle bound to `runtime` and `id_gen`.
    pub fn new<R: ActorRuntime>(runtime: R, id_gen: Rc<ActorIdGenerator>) -> Self {
        Self {
            inner: Rc::new(RuntimeBridge { runtime, id_gen }),
        }
    }

    #[inline]
    pub(crate) fn next_actor_id(&self) -> ActorId {
        self.inner.next_actor_id()
    }
}

impl ActorRuntime for RuntimeHandle {
    type SleepFuture = Pin<Box<dyn Future<Output = ()>>>;

    fn spawn_local<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        self.inner.spawn_boxed(Box::pin(future));
    }

    #[inline]
    fn need_preempt(&self) -> bool {
        self.inner.need_preempt()
    }

    fn yield_if_needed(&self) -> impl Future<Output = ()> {
        self.inner.yield_boxed()
    }

    #[inline]
    fn now(&self) -> Instant {
        self.inner.now()
    }

    #[inline]
    fn sleep(&self, duration: Duration) -> Self::SleepFuture {
        self.inner.sleep_boxed(duration)
    }
}
