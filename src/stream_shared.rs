//! Runtime-agnostic cross-shard `Send + Sync` streaming coordination primitives
//! ([`SharedKillSwitch`] and [`SharedSourceQueue`]).
//!
//! These primitives back multi-shard streaming pipelines on any `std` async runtime
//! without depending on a specific executor, and are verified directly under Loom
//! DPOR via `#[cfg(loom)]`.

use alloc::{boxed::Box, collections::VecDeque, string::String, vec::Vec};
use core::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
};
use std::sync::Arc;

use crate::{
    stream::{ProduceOutput, ProducerMsg, StageChannel, StageProducer, StreamEnvelope},
    stream_ops::{QueueOfferError, QueueOverflowPolicy},
    sync_loom::Mutex,
};

/// Trait implemented by runtime pipeline handles that can be attached to a [`SharedKillSwitch`].
pub trait SharedCancelHandle {
    /// Returns a `Send + Sync` callback cancelling the underlying pipeline.
    fn cancel_callback(&self) -> Arc<dyn Fn() + Send + Sync>;
}

struct SharedKillSwitchState {
    triggered: bool,
    callbacks: Vec<Box<dyn FnOnce() + Send>>,
}

/// Cross-shard `Send + Sync` coordinated shutdown switch (Akka Streams `SharedKillSwitch`).
///
/// Attaching any number of handles allows a single [`Self::shutdown`] call from
/// any thread or shard to cancel every attached pipeline simultaneously. Pipelines attached
/// *after* [`Self::shutdown`] has fired are cancelled immediately upon attachment.
#[derive(Clone)]
pub struct SharedKillSwitch {
    inner: Arc<Mutex<SharedKillSwitchState>>,
}

impl Default for SharedKillSwitch {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for SharedKillSwitch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("SharedKillSwitch")
            .field("triggered", &state.triggered)
            .field("attached", &state.callbacks.len())
            .finish()
    }
}

impl SharedKillSwitch {
    /// Creates an armed cross-shard [`SharedKillSwitch`].
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(SharedKillSwitchState {
                triggered: false,
                callbacks: Vec::new(),
            })),
        }
    }

    /// Attaches a cross-shard pipeline handle implementing [`SharedCancelHandle`] to this kill switch.
    pub fn attach<H: SharedCancelHandle>(&self, handle: &H) {
        let cb = handle.cancel_callback();
        self.attach_fn(move || cb());
    }

    /// Attaches an arbitrary `Send` cancellation callback triggered by [`Self::shutdown`].
    pub fn attach_fn(&self, cancel: impl FnOnce() + Send + 'static) {
        let already_triggered = {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if state.triggered {
                true
            } else {
                state.callbacks.push(Box::new(cancel));
                return;
            }
        };
        if already_triggered {
            cancel();
        }
    }

    /// Triggers cancellation across all attached pipelines (releases mutex before running callbacks).
    pub fn shutdown(&self) {
        let callbacks = {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            state.triggered = true;
            core::mem::take(&mut state.callbacks)
        };
        for cb in callbacks {
            cb();
        }
    }

    /// Returns `true` if [`Self::shutdown`] has already been triggered.
    #[inline]
    pub fn is_triggered(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .triggered
    }

    /// Returns the number of currently pending attached callbacks.
    #[inline]
    pub fn attached_count(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .callbacks
            .len()
    }
}

type ProducerNotifier = Arc<dyn Fn() + Send + Sync>;

struct SharedQueueState<T, A> {
    capacity: usize,
    overflow: QueueOverflowPolicy,
    items: VecDeque<StreamEnvelope<T, A>>,
    completed: bool,
    closed: bool,
    fail_reason: Option<String>,
    producer_notify: Option<ProducerNotifier>,
    waiters: VecDeque<(u64, Waker)>,
    next_waiter_id: u64,
}

/// Cross-shard `Send + Sync` imperative push handle feeding a pull-backpressured pipeline
/// (Akka Streams `Source.queue` analogue).
pub struct SharedSourceQueue<T, A = ()> {
    state: Arc<Mutex<SharedQueueState<T, A>>>,
}

impl<T, A> Clone for SharedSourceQueue<T, A> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

impl<T, A> fmt::Debug for SharedSourceQueue<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("SharedSourceQueue")
            .field("len", &s.items.len())
            .field("capacity", &s.capacity)
            .field("overflow", &s.overflow)
            .field("completed", &s.completed)
            .finish()
    }
}

/// Paired cross-shard `Send` [`StageProducer`] consuming items offered through a [`SharedSourceQueue`].
pub struct SharedQueueProducer<T, A = ()> {
    state: Arc<Mutex<SharedQueueState<T, A>>>,
}

impl<T, A> fmt::Debug for SharedQueueProducer<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("SharedQueueProducer")
            .field("buffered", &s.items.len())
            .finish()
    }
}

impl<T, A> Drop for SharedQueueProducer<T, A> {
    fn drop(&mut self) {
        let wakers: Vec<Waker> = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.closed = true;
            s.waiters.drain(..).map(|(_, w)| w).collect()
        };
        for w in wakers {
            w.wake();
        }
    }
}

/// Creates a paired cross-shard `(`[`SharedSourceQueue`]`, `[`SharedQueueProducer`]`)` with bounded
/// `capacity` and `overflow` policy.
pub fn shared_source_queue<T: Send + 'static, A: Send + 'static>(
    capacity: usize,
    overflow: QueueOverflowPolicy,
) -> (SharedSourceQueue<T, A>, SharedQueueProducer<T, A>) {
    let state = Arc::new(Mutex::new(SharedQueueState {
        capacity: capacity.max(1),
        overflow,
        items: VecDeque::new(),
        completed: false,
        closed: false,
        fail_reason: None,
        producer_notify: None,
        waiters: VecDeque::new(),
        next_waiter_id: 1,
    }));
    (
        SharedSourceQueue {
            state: Arc::clone(&state),
        },
        SharedQueueProducer { state },
    )
}

impl<T, A> SharedSourceQueue<T, A> {
    /// Binds a cross-shard notification callback invoked whenever items or terminal state
    /// become available for the owning producer.
    pub fn bind_notifier(&self, notify: impl Fn() + Send + Sync + 'static) {
        let notifier: ProducerNotifier = Arc::new(notify);
        let should_wake = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.producer_notify = Some(Arc::clone(&notifier));
            !s.items.is_empty() || s.completed || s.fail_reason.is_some()
        };
        if should_wake {
            notifier();
        }
    }

    /// Binds the owning [`ProducerActor`](crate::stream::ProducerActor)'s cross-shard
    /// [`StageChannel<ProducerMsg>`] so offers wake the producer with zero polling latency.
    pub fn bind_producer<C>(&self, producer_ref: C)
    where
        C: StageChannel<ProducerMsg> + Send + Sync + 'static,
    {
        self.bind_notifier(move || {
            let _ = producer_ref.try_send_stage(ProducerMsg::NotifyAvailable);
        });
    }

    /// Non-blocking attempt to push `env` into the queue, honoring [`QueueOverflowPolicy`].
    pub fn try_offer(
        &self,
        env: StreamEnvelope<T, A>,
    ) -> Result<(), QueueOfferError<StreamEnvelope<T, A>>> {
        let wake_prod = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.closed || s.completed || s.fail_reason.is_some() {
                return Err(QueueOfferError::Closed(env));
            }
            if s.items.len() >= s.capacity {
                match s.overflow {
                    QueueOverflowPolicy::Backpressure => {
                        return Err(QueueOfferError::Full(env));
                    }
                    QueueOverflowPolicy::DropOldest => {
                        let _ = s.items.pop_front();
                        s.items.push_back(env);
                    }
                    QueueOverflowPolicy::DropNewest => {
                        return Ok(());
                    }
                }
            } else {
                s.items.push_back(env);
            }
            s.producer_notify.clone()
        };
        if let Some(notify) = wake_prod {
            notify();
        }
        Ok(())
    }

    /// Asynchronously pushes `env` into the queue, awaiting downstream pull capacity when full
    /// under [`QueueOverflowPolicy::Backpressure`].
    pub fn offer(&self, env: StreamEnvelope<T, A>) -> SharedQueueOfferFuture<T, A> {
        SharedQueueOfferFuture {
            state: Arc::clone(&self.state),
            item: Some(env),
            waiter_id: None,
        }
    }

    /// Marks clean end-of-stream so the pipeline drains buffered items and completes.
    pub fn complete(&self) {
        let (wake_prod, wakers): (Option<ProducerNotifier>, Vec<Waker>) = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.completed = true;
            let ws = s.waiters.drain(..).map(|(_, w)| w).collect();
            (s.producer_notify.clone(), ws)
        };
        for w in wakers {
            w.wake();
        }
        if let Some(notify) = wake_prod {
            notify();
        }
    }

    /// Terminates the queue with an error reason propagated through the producer.
    pub fn fail(&self, reason: impl Into<String>) {
        let (wake_prod, wakers): (Option<ProducerNotifier>, Vec<Waker>) = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.fail_reason.is_none() {
                s.fail_reason = Some(reason.into());
            }
            let ws = s.waiters.drain(..).map(|(_, w)| w).collect();
            (s.producer_notify.clone(), ws)
        };
        for w in wakers {
            w.wake();
        }
        if let Some(notify) = wake_prod {
            notify();
        }
    }

    /// Returns the number of currently buffered items waiting for downstream demand.
    #[inline]
    pub fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .items
            .len()
    }

    /// Returns `true` if no items are currently buffered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .items
            .is_empty()
    }
}

/// Future returned by [`SharedSourceQueue::offer`] supporting multiple concurrent cross-thread
/// offerers with woken-sender drop handoff.
pub struct SharedQueueOfferFuture<T, A = ()> {
    state: Arc<Mutex<SharedQueueState<T, A>>>,
    item: Option<StreamEnvelope<T, A>>,
    waiter_id: Option<u64>,
}

impl<T, A> Unpin for SharedQueueOfferFuture<T, A> {}

impl<T, A> fmt::Debug for SharedQueueOfferFuture<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedQueueOfferFuture")
            .field("pending", &self.item.is_some())
            .finish()
    }
}

impl<T, A> Future for SharedQueueOfferFuture<T, A> {
    type Output = Result<(), QueueOfferError<StreamEnvelope<T, A>>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let wake_prod = {
            let mut s = this.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.closed || s.completed || s.fail_reason.is_some() {
                if let Some(id) = this.waiter_id.take() {
                    s.waiters.retain(|(wid, _)| *wid != id);
                }
                let env = this.item.take().expect("polled after completion");
                return Poll::Ready(Err(QueueOfferError::Closed(env)));
            }

            let can_push = s.items.len() < s.capacity
                || matches!(
                    s.overflow,
                    QueueOverflowPolicy::DropOldest | QueueOverflowPolicy::DropNewest
                );

            if !can_push {
                if let Some(id) = this.waiter_id {
                    if let Some((_, w)) = s.waiters.iter_mut().find(|(wid, _)| *wid == id) {
                        if !w.will_wake(cx.waker()) {
                            *w = cx.waker().clone();
                        }
                    } else {
                        s.waiters.push_back((id, cx.waker().clone()));
                    }
                } else {
                    let id = s.next_waiter_id;
                    s.next_waiter_id = s.next_waiter_id.wrapping_add(1).max(1);
                    this.waiter_id = Some(id);
                    s.waiters.push_back((id, cx.waker().clone()));
                }
                return Poll::Pending;
            }

            if let Some(id) = this.waiter_id.take() {
                s.waiters.retain(|(wid, _)| *wid != id);
            }
            let env = this.item.take().expect("polled after completion");
            if s.items.len() >= s.capacity {
                match s.overflow {
                    QueueOverflowPolicy::DropOldest => {
                        let _ = s.items.pop_front();
                        s.items.push_back(env);
                    }
                    QueueOverflowPolicy::DropNewest => {
                        return Poll::Ready(Ok(()));
                    }
                    QueueOverflowPolicy::Backpressure => unreachable!("checked above"),
                }
            } else {
                s.items.push_back(env);
            }
            s.producer_notify.clone()
        };

        if let Some(notify) = wake_prod {
            notify();
        }
        Poll::Ready(Ok(()))
    }
}

impl<T, A> Drop for SharedQueueOfferFuture<T, A> {
    fn drop(&mut self) {
        let handoff = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(id) = self.waiter_id.take() {
                s.waiters.retain(|(wid, _)| *wid != id);
            }
            if self.item.is_some() && s.items.len() < s.capacity {
                s.waiters.pop_front().map(|(_, w)| w)
            } else {
                None
            }
        };
        if let Some(w) = handoff {
            w.wake();
        }
    }
}

impl<T: Send + 'static, A: Send + 'static> StageProducer for SharedQueueProducer<T, A> {
    type Item = T;
    type Ack = A;
    type Error = String;

    async fn produce(&mut self, demand: usize) -> Result<ProduceOutput<T, A>, Self::Error> {
        let (out, wakers): (Result<ProduceOutput<T, A>, String>, Vec<Waker>) = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(reason) = s.fail_reason.clone() {
                (Err(reason), Vec::new())
            } else if !s.items.is_empty() {
                let take = demand.max(1).min(s.items.len());
                let mut batch = Vec::with_capacity(take);
                for _ in 0..take {
                    if let Some(env) = s.items.pop_front() {
                        batch.push(env);
                    }
                }
                let free_slots = s.capacity.saturating_sub(s.items.len());
                let mut ws = Vec::new();
                for _ in 0..free_slots {
                    if let Some((_, w)) = s.waiters.pop_front() {
                        ws.push(w);
                    } else {
                        break;
                    }
                }
                (Ok(ProduceOutput::Items(batch)), ws)
            } else if s.completed {
                (Ok(ProduceOutput::Complete), Vec::new())
            } else {
                (Ok(ProduceOutput::Pending), Vec::new())
            }
        };

        for w in wakers {
            w.wake();
        }
        out
    }
}
