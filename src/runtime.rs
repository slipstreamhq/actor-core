//! OS-agnostic runtime and monotonic clock abstraction for `actor-core`.

use alloc::{boxed::Box, rc::Rc};
use core::{
    fmt,
    future::{Future, poll_fn},
    pin::{Pin, pin},
    task::Poll,
    time::Duration,
};

use crate::id::{ActorId, ActorIdGenerator};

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

/// Minimal thread-local cooperative runtime trait implemented by Glommio and
/// by the deterministic simulation runtime (`SimRuntime`).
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
