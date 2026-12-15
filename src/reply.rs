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
    state: Rc<RefCell<LocalOneshotState<R>>>,
    completed: bool,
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
    pub fn channel() -> (Self, LocalOneshotFuture<R>) {
        let state = Rc::new(RefCell::new(LocalOneshotState::Empty { waker: None }));
        (
            Self {
                state: Rc::clone(&state),
                completed: false,
            },
            LocalOneshotFuture { state },
        )
    }

    /// Returns `true` if the caller has dropped its reply future (e.g., timed out).
    #[inline]
    pub fn is_closed(&self) -> bool {
        matches!(*self.state.borrow(), LocalOneshotState::Closed)
    }

    /// Sends the reply value to the awaiting caller.
    ///
    /// Returns `Err(value)` if the caller already cancelled or timed out.
    pub fn send(mut self, value: R) -> Result<(), R> {
        self.completed = true;
        let outcome = {
            let mut guard = self.state.borrow_mut();
            match core::mem::replace(&mut *guard, LocalOneshotState::Closed) {
                LocalOneshotState::Empty { waker } => {
                    *guard = LocalOneshotState::Sent(value);
                    Ok(waker)
                }
                LocalOneshotState::Closed => Err(value),
                LocalOneshotState::Sent(existing) => {
                    *guard = LocalOneshotState::Sent(existing);
                    Err(value)
                }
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
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let waker = {
            let mut guard = self.state.borrow_mut();
            match core::mem::replace(&mut *guard, LocalOneshotState::Closed) {
                LocalOneshotState::Empty { waker } => waker,
                LocalOneshotState::Closed => None,
                LocalOneshotState::Sent(val) => {
                    *guard = LocalOneshotState::Sent(val);
                    None
                }
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Future awaiting a reply sent through [`LocalReplyTo<R>`].
pub struct LocalOneshotFuture<R> {
    state: Rc<RefCell<LocalOneshotState<R>>>,
}

impl<R> fmt::Debug for LocalOneshotFuture<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalOneshotFuture").finish()
    }
}

impl<R> Unpin for LocalOneshotFuture<R> {}

impl<R> Future for LocalOneshotFuture<R> {
    type Output = Result<R, AskError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = self.state.borrow_mut();
        match &mut *guard {
            LocalOneshotState::Empty { waker } => {
                if waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                    *waker = Some(cx.waker().clone());
                }
                Poll::Pending
            }
            LocalOneshotState::Closed => Poll::Ready(Err(AskError::Closed)),
            LocalOneshotState::Sent(_) => {
                let prev = core::mem::replace(&mut *guard, LocalOneshotState::Closed);
                match prev {
                    LocalOneshotState::Sent(val) => Poll::Ready(Ok(val)),
                    _ => unreachable!(),
                }
            }
        }
    }
}

impl<R> Drop for LocalOneshotFuture<R> {
    fn drop(&mut self) {
        let dropped_value = {
            let mut guard = self.state.borrow_mut();
            match core::mem::replace(&mut *guard, LocalOneshotState::Closed) {
                LocalOneshotState::Sent(val) => Some(val),
                LocalOneshotState::Empty { .. } | LocalOneshotState::Closed => None,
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

#[cfg(feature = "std")]
mod shared {
    use super::*;
    #[cfg(loom)]
    use loom::sync::{Arc, Mutex};
    #[cfg(not(loom))]
    use std::sync::{Arc, Mutex};

    enum SharedOneshotState<R> {
        Empty { waker: Option<Waker> },
        Sent(R),
        Closed,
    }

    pub(super) struct SharedOneshotTx<R> {
        state: Arc<Mutex<SharedOneshotState<R>>>,
    }

    impl<R> SharedOneshotTx<R> {
        pub(super) fn channel() -> (Self, ReplyFuture<R>) {
            let state = Arc::new(Mutex::new(SharedOneshotState::Empty { waker: None }));
            (
                Self {
                    state: Arc::clone(&state),
                },
                ReplyFuture { state },
            )
        }

        pub(super) fn is_closed(&self) -> bool {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            matches!(*guard, SharedOneshotState::Closed)
        }

        pub(super) fn send(self, value: R) -> Result<(), R> {
            let outcome = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                match core::mem::replace(&mut *guard, SharedOneshotState::Closed) {
                    SharedOneshotState::Empty { waker } => {
                        *guard = SharedOneshotState::Sent(value);
                        Ok(waker)
                    }
                    SharedOneshotState::Closed => Err(value),
                    SharedOneshotState::Sent(existing) => {
                        *guard = SharedOneshotState::Sent(existing);
                        Err(value)
                    }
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

        pub(super) fn close(self) {
            let waker = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                match core::mem::replace(&mut *guard, SharedOneshotState::Closed) {
                    SharedOneshotState::Empty { waker } => waker,
                    SharedOneshotState::Closed => None,
                    SharedOneshotState::Sent(val) => {
                        *guard = SharedOneshotState::Sent(val);
                        None
                    }
                }
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Future awaiting a reply sent through a cross-core [`ReplyTo<R>`].
    pub struct ReplyFuture<R> {
        state: Arc<Mutex<SharedOneshotState<R>>>,
    }

    impl<R> fmt::Debug for ReplyFuture<R> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("ReplyFuture").finish()
        }
    }

    impl<R> Unpin for ReplyFuture<R> {}

    impl<R> Future for ReplyFuture<R> {
        type Output = Result<R, AskError>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match &mut *guard {
                SharedOneshotState::Empty { waker } => {
                    if waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                        *waker = Some(cx.waker().clone());
                    }
                    Poll::Pending
                }
                SharedOneshotState::Closed => Poll::Ready(Err(AskError::Closed)),
                SharedOneshotState::Sent(_) => {
                    let prev = core::mem::replace(&mut *guard, SharedOneshotState::Closed);
                    match prev {
                        SharedOneshotState::Sent(val) => Poll::Ready(Ok(val)),
                        _ => unreachable!(),
                    }
                }
            }
        }
    }

    impl<R> Drop for ReplyFuture<R> {
        fn drop(&mut self) {
            let dropped_value = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                match core::mem::replace(&mut *guard, SharedOneshotState::Closed) {
                    SharedOneshotState::Sent(val) => Some(val),
                    SharedOneshotState::Empty { .. } | SharedOneshotState::Closed => None,
                }
            };
            drop(dropped_value);
        }
    }
}

#[cfg(feature = "std")]
pub use shared::ReplyFuture;

enum ReplyToInner<R> {
    #[cfg(feature = "std")]
    Shared(shared::SharedOneshotTx<R>),
    Custom(Box<dyn ReplySink<R> + Send>),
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
            inner: Some(ReplyToInner::Custom(sink)),
        }
    }

    /// Creates a cross-core `(ReplyTo<R>, ReplyFuture<R>)` pair backed by a single-allocation
    /// shared oneshot compatible with Glommio's `ForeignWake`.
    #[cfg(feature = "std")]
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
            #[cfg(feature = "std")]
            Some(ReplyToInner::Shared(tx)) => tx.is_closed(),
            Some(ReplyToInner::Custom(sink)) => sink.is_closed(),
        }
    }

    /// Sends the reply value back to the caller.
    ///
    /// Returns `Err(value)` if the caller is already gone.
    pub fn send(mut self, value: R) -> Result<(), R> {
        match self.inner.take() {
            None => Err(value),
            #[cfg(feature = "std")]
            Some(ReplyToInner::Shared(tx)) => tx.send(value),
            Some(ReplyToInner::Custom(sink)) => sink.send(value),
        }
    }
}

impl<R> Drop for ReplyTo<R> {
    fn drop(&mut self) {
        match self.inner.take() {
            None => {}
            #[cfg(feature = "std")]
            Some(ReplyToInner::Shared(tx)) => tx.close(),
            Some(ReplyToInner::Custom(sink)) => sink.close(),
        }
    }
}

#[cfg(feature = "std")]
impl<R> ReplyChannel for ReplyTo<R> {
    type Output = R;
    type Future = ReplyFuture<R>;

    #[inline]
    fn channel() -> (Self, Self::Future) {
        Self::channel()
    }
}
