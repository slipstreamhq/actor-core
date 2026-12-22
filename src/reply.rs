//! Strongly-typed request/reply channels (`LocalReplyTo<R>` and `ReplyTo<R>`).
//!
//! Two reply tokens cover both tiers without sacrificing type safety or hot-path cost:
//! - [`LocalReplyTo<R>`] is `!Send`, zero-atomic, and supports `!Send` replies for intra-core asks.
//! - [`ReplyTo<R>`] is `Send` (when `R: Send`), uses a single-allocation `SharedOneshot` on `std`
//!   (waking Glommio tasks across cores via `ForeignWake`), and accepts pluggable [`ReplySink`]
//!   implementations for Horizon 2 remote RPC correlation tokens.

use alloc::{boxed::Box, rc::Rc};
use core::{
    cell::RefCell,
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};

use crate::error::AskError;

/// Trait unifying [`LocalReplyTo<R>`] and [`ReplyTo<R>`] for ergonomic `ask` calls.
///
/// Because [`Self::Output`] is an associated type, callers write
/// `actor_ref.ask(|reply| MyMsg::Query { reply }).await` with zero manual type
/// annotations regardless of whether `reply` is a [`LocalReplyTo`] or a [`ReplyTo`].
pub trait ReplyChannel: Sized {
    /// The reply value produced by the target actor.
    type Output;
    /// Future awaited by the caller to receive the reply.
    type Future: Future<Output = Result<Self::Output, AskError>>;

    /// Allocates a connected `(reply_token, reply_future)` pair.
    fn channel() -> (Self, Self::Future);
}

enum LocalOneshotState<R> {
    Empty { waker: Option<Waker> },
    Sent(R),
    Closed,
}

/// Zero-atomic intra-core reply handle for `!Send` or same-shard `ask` requests.
pub struct LocalReplyTo<R> {
    state: Option<Rc<RefCell<LocalOneshotState<R>>>>,
}

impl<R> fmt::Debug for LocalReplyTo<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalReplyTo")
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl<R> LocalReplyTo<R> {
    /// Creates a new intra-core `(LocalReplyTo<R>, LocalOneshotFuture<R>)` pair.
    #[inline]
    pub fn channel() -> (Self, LocalOneshotFuture<R>) {
        let state = Rc::new(RefCell::new(LocalOneshotState::Empty { waker: None }));
        (
            Self {
                state: Some(Rc::clone(&state)),
            },
            LocalOneshotFuture { state: Some(state) },
        )
    }

    /// Returns `true` if the caller has dropped its reply future (e.g., timed out).
    #[inline]
    pub fn is_closed(&self) -> bool {
        match &self.state {
            None => true,
            Some(state) => matches!(*state.borrow(), LocalOneshotState::Closed),
        }
    }

    /// Sends the reply value to the awaiting caller.
    ///
    /// Returns `Err(value)` if the caller already cancelled or timed out.
    #[inline]
    pub fn send(mut self, value: R) -> Result<(), R> {
        let Some(state) = self.state.take() else {
            return Err(value);
        };
        let outcome = {
            let mut guard = state.borrow_mut();
            match &mut *guard {
                LocalOneshotState::Empty { waker } => {
                    let w = waker.take();
                    *guard = LocalOneshotState::Sent(value);
                    Ok(w)
                }
                LocalOneshotState::Closed | LocalOneshotState::Sent(_) => Err(value),
            }
        };
        match outcome {
            Ok(Some(waker)) => {
                waker.wake();
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(value) => Err(value),
        }
    }
}

impl<R> Drop for LocalReplyTo<R> {
    #[inline]
    fn drop(&mut self) {
        let Some(state) = self.state.take() else {
            return;
        };
        let waker = {
            let mut guard = state.borrow_mut();
            match &mut *guard {
                LocalOneshotState::Empty { waker } => {
                    let w = waker.take();
                    *guard = LocalOneshotState::Closed;
                    w
                }
                LocalOneshotState::Closed | LocalOneshotState::Sent(_) => None,
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Future awaiting a reply sent through [`LocalReplyTo<R>`].
pub struct LocalOneshotFuture<R> {
    state: Option<Rc<RefCell<LocalOneshotState<R>>>>,
}

impl<R> fmt::Debug for LocalOneshotFuture<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalOneshotFuture").finish()
    }
}

impl<R> Unpin for LocalOneshotFuture<R> {}

impl<R> Future for LocalOneshotFuture<R> {
    type Output = Result<R, AskError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(state) = this.state.as_ref() else {
            return Poll::Ready(Err(AskError::Closed));
        };
        let res = {
            let mut guard = state.borrow_mut();
            match &mut *guard {
                LocalOneshotState::Empty { waker } => {
                    if waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                        *waker = Some(cx.waker().clone());
                    }
                    return Poll::Pending;
                }
                LocalOneshotState::Closed => Err(AskError::Closed),
                LocalOneshotState::Sent(_) => {
                    let prev = core::mem::replace(&mut *guard, LocalOneshotState::Closed);
                    match prev {
                        LocalOneshotState::Sent(val) => Ok(val),
                        _ => unreachable!(),
                    }
                }
            }
        };
        this.state = None;
        Poll::Ready(res)
    }
}

impl<R> Drop for LocalOneshotFuture<R> {
    #[inline]
    fn drop(&mut self) {
        let Some(state) = self.state.take() else {
            return;
        };
        let dropped_value = {
            let mut guard = state.borrow_mut();
            match &mut *guard {
                LocalOneshotState::Closed => return,
                LocalOneshotState::Empty { .. } => {
                    *guard = LocalOneshotState::Closed;
                    None
                }
                LocalOneshotState::Sent(_) => {
                    match core::mem::replace(&mut *guard, LocalOneshotState::Closed) {
                        LocalOneshotState::Sent(val) => Some(val),
                        _ => unreachable!(),
                    }
                }
            }
        };
        drop(dropped_value);
    }
}

impl<R> ReplyChannel for LocalReplyTo<R> {
    type Output = R;
    type Future = LocalOneshotFuture<R>;

    #[inline]
    fn channel() -> (Self, Self::Future) {
        Self::channel()
    }
}

/// Pluggable transport sink backing [`ReplyTo<R>`] for custom or Horizon 2 remote replies.
pub trait ReplySink<R>: Send {
    /// Delivers the reply value, returning `Err(value)` if the receiver is gone.
    fn send(self: Box<Self>, value: R) -> Result<(), R>;

    /// Returns `true` if the caller has cancelled or timed out.
    fn is_closed(&self) -> bool;

    /// Called if [`ReplyTo<R>`] is dropped without calling [`Self::send`].
    fn close(self: Box<Self>) {}
}

mod shared {
    use super::*;
    #[cfg(all(feature = "std", loom))]
    use loom::sync::{Arc, Mutex};
    #[cfg(all(feature = "std", not(loom)))]
    use std::sync::{Arc, Mutex};
    #[cfg(feature = "std")]
    use spin as _;
    #[cfg(not(feature = "std"))]
    use alloc::sync::Arc;
    #[cfg(not(feature = "std"))]
    use spin::Mutex;

    #[cfg(feature = "std")]
    #[inline]
    fn lock_state<R>(m: &Mutex<SharedOneshotState<R>>) -> impl core::ops::DerefMut<Target = SharedOneshotState<R>> + '_ {
        m.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(not(feature = "std"))]
    #[inline]
    fn lock_state<R>(m: &Mutex<SharedOneshotState<R>>) -> impl core::ops::DerefMut<Target = SharedOneshotState<R>> + '_ {
        m.lock()
    }

    enum SharedOneshotState<R> {
        Empty { waker: Option<Waker> },
        Sent(R),
        Closed,
    }

    pub(super) struct SharedOneshotTx<R> {
        state: Arc<Mutex<SharedOneshotState<R>>>,
    }

    impl<R> SharedOneshotTx<R> {
        #[inline]
        pub(super) fn channel() -> (Self, ReplyFuture<R>) {
            let state = Arc::new(Mutex::new(SharedOneshotState::Empty { waker: None }));
            (
                Self {
                    state: Arc::clone(&state),
                },
                ReplyFuture { state: Some(state) },
            )
        }

        #[inline]
        pub(super) fn is_closed(&self) -> bool {
            let guard = lock_state(&self.state);
            matches!(*guard, SharedOneshotState::Closed)
        }

        #[inline]
        pub(super) fn send(self, value: R) -> Result<(), R> {
            let outcome = {
                let mut guard = lock_state(&self.state);
                match &mut *guard {
                    SharedOneshotState::Empty { waker } => {
                        let w = waker.take();
                        *guard = SharedOneshotState::Sent(value);
                        Ok(w)
                    }
                    SharedOneshotState::Closed | SharedOneshotState::Sent(_) => Err(value),
                }
            };
            match outcome {
                Ok(Some(waker)) => {
                    waker.wake();
                    Ok(())
                }
                Ok(None) => Ok(()),
                Err(value) => Err(value),
            }
        }

        #[inline]
        pub(super) fn close(self) {
            let waker = {
                let mut guard = lock_state(&self.state);
                match &mut *guard {
                    SharedOneshotState::Empty { waker } => {
                        let w = waker.take();
                        *guard = SharedOneshotState::Closed;
                        w
                    }
                    SharedOneshotState::Closed | SharedOneshotState::Sent(_) => None,
                }
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Future awaiting a reply sent through a cross-core [`ReplyTo<R>`].
    pub struct ReplyFuture<R> {
        state: Option<Arc<Mutex<SharedOneshotState<R>>>>,
    }

    impl<R> fmt::Debug for ReplyFuture<R> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("ReplyFuture").finish()
        }
    }

    impl<R> Unpin for ReplyFuture<R> {}

    impl<R> Future for ReplyFuture<R> {
        type Output = Result<R, AskError>;

        #[inline]
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            let Some(state) = this.state.as_ref() else {
                return Poll::Ready(Err(AskError::Closed));
            };
            let res = {
                let mut guard = lock_state(state);
                match &mut *guard {
                    SharedOneshotState::Empty { waker } => {
                        if waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                            *waker = Some(cx.waker().clone());
                        }
                        return Poll::Pending;
                    }
                    SharedOneshotState::Closed => Err(AskError::Closed),
                    SharedOneshotState::Sent(_) => {
                        let prev = core::mem::replace(&mut *guard, SharedOneshotState::Closed);
                        match prev {
                            SharedOneshotState::Sent(val) => Ok(val),
                            _ => unreachable!(),
                        }
                    }
                }
            };
            this.state = None;
            Poll::Ready(res)
        }
    }

    impl<R> Drop for ReplyFuture<R> {
        #[inline]
        fn drop(&mut self) {
            let Some(state) = self.state.take() else {
                return;
            };
            let dropped_value = {
                let mut guard = lock_state(&state);
                match core::mem::replace(&mut *guard, SharedOneshotState::Closed) {
                    SharedOneshotState::Sent(val) => Some(val),
                    SharedOneshotState::Empty { .. } | SharedOneshotState::Closed => None,
                }
            };
            drop(dropped_value);
        }
    }
}

pub use shared::ReplyFuture;

enum ReplyToInner<R> {
    Shared(shared::SharedOneshotTx<R>),
    /// Thin-pointer wrapper around the cold custom/remote sink so `ReplyTo<R>`
    /// stays 16 bytes (down from 24) on every in-process protocol message.
    Custom(Box<Box<dyn ReplySink<R> + Send>>),
}

/// Transport-agnostic, `Send` reply token for local, cross-shard, and future remote `ask` calls.
///
/// Actor handlers interact only with [`ReplyTo::send`] and [`ReplyTo::is_closed`],
/// remaining completely decoupled from whether the caller is on the same shard,
/// another Glommio core, or a remote cluster node.
pub struct ReplyTo<R> {
    inner: Option<ReplyToInner<R>>,
}

impl<R> fmt::Debug for ReplyTo<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyTo")
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl<R> ReplyTo<R> {
    /// Creates a [`ReplyTo<R>`] backed by a custom [`ReplySink<R>`] (e.g., a
    /// Horizon 2 network correlation sink or a `no_std` simulated transport sink).
    pub fn from_sink(sink: Box<dyn ReplySink<R> + Send>) -> Self {
        Self {
            inner: Some(ReplyToInner::Custom(Box::new(sink))),
        }
    }

    /// Creates a cross-core `(ReplyTo<R>, ReplyFuture<R>)` pair backed by a single-allocation
    /// shared oneshot compatible with Glommio's `ForeignWake` (and `spin::Mutex` under `#![no_std]`).
    #[inline]
    pub fn channel() -> (Self, ReplyFuture<R>) {
        let (tx, rx) = shared::SharedOneshotTx::channel();
        (
            Self {
                inner: Some(ReplyToInner::Shared(tx)),
            },
            rx,
        )
    }

    /// Returns `true` if the caller has dropped its reply future (e.g., timed out).
    #[inline]
    pub fn is_closed(&self) -> bool {
        match &self.inner {
            None => true,
            Some(ReplyToInner::Shared(tx)) => tx.is_closed(),
            Some(ReplyToInner::Custom(sink)) => sink.is_closed(),
        }
    }

    /// Sends the reply value back to the caller.
    ///
    /// Returns `Err(value)` if the caller is already gone.
    #[inline]
    pub fn send(mut self, value: R) -> Result<(), R> {
        match self.inner.take() {
            None => Err(value),
            Some(ReplyToInner::Shared(tx)) => tx.send(value),
            Some(ReplyToInner::Custom(sink)) => (*sink).send(value),
        }
    }
}

impl<R> Drop for ReplyTo<R> {
    #[inline]
    fn drop(&mut self) {
        match self.inner.take() {
            None => {}
            Some(ReplyToInner::Shared(tx)) => tx.close(),
            Some(ReplyToInner::Custom(sink)) => (*sink).close(),
        }
    }
}

impl<R> ReplyChannel for ReplyTo<R> {
    type Output = R;
    type Future = ReplyFuture<R>;

    #[inline]
    fn channel() -> (Self, Self::Future) {
        Self::channel()
    }
}

#[cfg(test)]
mod tests {
    use core::{
        future::Future,
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    use super::*;

    #[test]
    fn reply_to_channel_works_in_both_no_std_and_std() {
        let (tx, mut rx) = <ReplyTo<u64> as ReplyChannel>::channel();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(Pin::new(&mut rx).poll(&mut cx), Poll::Pending));
        assert!(!tx.is_closed());
        assert_eq!(tx.send(42), Ok(()));
        assert_eq!(Pin::new(&mut rx).poll(&mut cx), Poll::Ready(Ok(42)));

        let (tx2, rx2) = ReplyTo::<u64>::channel();
        drop(rx2);
        assert!(tx2.is_closed());
        assert_eq!(tx2.send(99), Err(99));

        let (tx3, mut rx3) = ReplyTo::<u64>::channel();
        drop(tx3);
        assert_eq!(
            Pin::new(&mut rx3).poll(&mut cx),
            Poll::Ready(Err(AskError::Closed))
        );
    }
}
