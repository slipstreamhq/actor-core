//! Cancellable actor-local timers (`TimerHandle`) that auto-cancel on actor stop
//! or supervised restart and wake sleeping timer tasks immediately so shutdown
//! gates never stall.

use alloc::{collections::BTreeMap, rc::Rc, string::String, vec::Vec};
use core::{
    cell::RefCell,
    fmt,
    future::poll_fn,
    task::{Poll, Waker},
};

struct TimerCancelState {
    cancelled: bool,
    finished: bool,
    waker: Option<Waker>,
}

/// Handle to a scheduled actor timer (`schedule_once` / `schedule_interval`).
///
/// Cloning the handle shares cancellation control over the same timer; dropping
/// a handle does **not** cancel the timer (call [`Self::cancel`] explicitly, or
/// let actor stop/restart cancel it automatically).
#[derive(Clone)]
pub struct TimerHandle {
    state: Rc<RefCell<TimerCancelState>>,
}

impl fmt::Debug for TimerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.state.borrow();
        f.debug_struct("TimerHandle")
            .field("cancelled", &s.cancelled)
            .field("finished", &s.finished)
            .finish()
    }
}

impl TimerHandle {
    pub(crate) fn new() -> Self {
        Self {
            state: Rc::new(RefCell::new(TimerCancelState {
                cancelled: false,
                finished: false,
                waker: None,
            })),
        }
    }

    /// Cancels this timer immediately. Idempotent if already cancelled or completed.
    pub fn cancel(&self) {
        let waker = {
            let mut s = self.state.borrow_mut();
            if s.cancelled || s.finished {
                return;
            }
            s.cancelled = true;
            s.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Returns `true` if this timer has neither been cancelled nor finished firing.
    #[inline]
    pub fn is_active(&self) -> bool {
        let s = self.state.borrow();
        !s.cancelled && !s.finished
    }

    /// Returns `true` if [`Self::cancel`] was called.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.state.borrow().cancelled
    }

    pub(crate) fn mark_finished(&self) {
        let mut s = self.state.borrow_mut();
        s.finished = true;
        s.waker = None;
    }

    pub(crate) async fn wait_cancelled(&self) {
        poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if s.cancelled {
                Poll::Ready(())
            } else {
                if s.waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                    s.waker = Some(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await;
    }
}

/// Per-actor registry of active timers (unkeyed and keyed), pruned lazily and
/// cancelled on stop/restart.
#[derive(Default)]
pub(crate) struct TimerRegistry {
    handles: Vec<TimerHandle>,
    keyed: BTreeMap<String, TimerHandle>,
}

impl TimerRegistry {
    pub(crate) fn register(&mut self, handle: TimerHandle) {
        if self.handles.len() >= 16 {
            self.handles.retain(TimerHandle::is_active);
        }
        self.handles.push(handle);
    }

    pub(crate) fn register_keyed(
        &mut self,
        key: String,
        handle: TimerHandle,
    ) -> Option<TimerHandle> {
        if self.keyed.len() >= 16 {
            self.keyed.retain(|_, h| h.is_active());
        }
        self.keyed.insert(key, handle)
    }

    pub(crate) fn remove_key(&mut self, key: &str) -> Option<TimerHandle> {
        self.keyed.remove(key)
    }

    pub(crate) fn is_key_active(&self, key: &str) -> bool {
        self.keyed.get(key).is_some_and(TimerHandle::is_active)
    }

    pub(crate) fn active_count(&self) -> usize {
        self.handles.iter().filter(|h| h.is_active()).count()
            + self.keyed.values().filter(|h| h.is_active()).count()
    }

    pub(crate) fn take_all(&mut self) -> Vec<TimerHandle> {
        let mut all = core::mem::take(&mut self.handles);
        let keyed = core::mem::take(&mut self.keyed);
        all.extend(keyed.into_values());
        all
    }
}

pub(crate) fn cancel_all_timers(registry: &Rc<RefCell<TimerRegistry>>) {
    let handles = registry.borrow_mut().take_all();
    for h in handles {
        h.cancel();
    }
}
