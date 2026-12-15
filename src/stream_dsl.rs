//! Zero-cost compile-time fused fluent streaming combinator DSL (`#![no_std]`),
//! inspired by Akka Streams' `Source` / `Flow` combinators and Rust's `Iterator` adapters.
//!
//! Chaining `.filter(...).map(...).skip(...).take(...).scan(...).sliding(...).flat_map(...)`
//! on [`FlowBuilder`] or [`StreamSource`] monomorphizes the entire synchronous operator chain
//! into a single [`FlowProcessor`] actor with **zero intermediate mailboxes, zero heap boxing
//! per operator, and zero virtual dispatch**.
//!
//! Early termination operators (`.take(n)` and `.take_while(...)`) emit
//! [`ProcessOutput::EmitAndComplete`] so infinite upstream producers cancel immediately with
//! zero leaked tasks, while stateful operators (`.sliding(size, step)`) flush trailing partial
//! windows through all downstream fused stages via [`StageProcessor::on_complete`].

use alloc::{collections::VecDeque, rc::Rc, vec::Vec};
use core::{convert::Infallible, fmt, marker::PhantomData};

use crate::{
    id::ActorIdGenerator,
    runner::PollBoundary,
    runtime::ActorRuntime,
    stream::{
        BatchAcknowledger, BatchConfig, LocalPipelineHandle, ProcessOutput, ProduceOutput,
        StageBatchSink, StageConfig, StageProcessor, StageProducer, StreamEnvelope,
        spawn_local_pipeline_3,
    },
};

/// Upper bound on sliding window length accepted by [`FlowBuilder::sliding`] /
/// [`StreamSource::sliding`] to prevent unbounded memory growth from hostile configs.
pub const MAX_SLIDING_WINDOW_LEN: usize = 4_096;

/// Intermediate accumulator passed between compile-time fused [`SyncFlow`] stages.
#[derive(Debug)]
pub struct FlowBatch<Out, Ack> {
    /// Output envelopes emitted by this fused chain step.
    pub outputs: Vec<StreamEnvelope<Out, Ack>>,
    /// Ack tokens cleanly filtered out by intermediate filter/skip stages.
    pub filtered: Vec<Ack>,
    /// `true` once a terminating operator (`.take` / `.take_while`) closed the flow early.
    pub completed: bool,
}

impl<Out, Ack> Default for FlowBatch<Out, Ack> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Out, Ack> FlowBatch<Out, Ack> {
    /// Creates an empty [`FlowBatch`].
    #[inline]
    pub const fn new() -> Self {
        Self {
            outputs: Vec::new(),
            filtered: Vec::new(),
            completed: false,
        }
    }
}

/// Core trait implemented by every compile-time fused synchronous stream combinator.
pub trait SyncFlow: 'static {
    /// Input payload type entering this flow.
    type In: 'static;
    /// Output payload type leaving this flow.
    type Out: 'static;
    /// End-to-end acknowledgement token preserved across the flow.
    type Ack: 'static;

    /// Processes one input envelope, appending resulting outputs/filtered acks into `out`.
    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    );

    /// Flushes any trailing buffered items on clean upstream end-of-stream (e.g., `.sliding()`),
    /// propagating them through downstream fused combinators.
    fn finish(&mut self, _out: &mut FlowBatch<Self::Out, Self::Ack>) {}
}

type IdentityPhantom<T, A> = PhantomData<fn(T, A) -> (T, A)>;

/// Identity pass-through [`SyncFlow`] starting a [`FlowBuilder`] chain.
pub struct IdentityFlow<T, A = ()> {
    _marker: IdentityPhantom<T, A>,
}

impl<T, A> Default for IdentityFlow<T, A> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, A> fmt::Debug for IdentityFlow<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IdentityFlow").finish()
    }
}

impl<T, A> IdentityFlow<T, A> {
    /// Creates a zero-sized pass-through [`IdentityFlow`].
    #[inline]
    pub const fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T: 'static, A: 'static> SyncFlow for IdentityFlow<T, A> {
    type In = T;
    type Out = T;
    type Ack = A;

    #[inline]
    fn push(&mut self, item: StreamEnvelope<T, A>, out: &mut FlowBatch<T, A>) {
        out.outputs.push(item);
    }
}

/// Fused `.map(f)` combinator.
pub struct MapFlow<Prev, F, U> {
    prev: Prev,
    func: F,
    _out: PhantomData<fn() -> U>,
}

impl<Prev: fmt::Debug, F, U> fmt::Debug for MapFlow<Prev, F, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapFlow").field("prev", &self.prev).finish()
    }
}

impl<Prev, F, U> SyncFlow for MapFlow<Prev, F, U>
where
    Prev: SyncFlow,
    F: FnMut(Prev::Out) -> U + 'static,
    U: 'static,
{
    type In = Prev::In;
    type Out = U;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<U, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            out.outputs.push(env.map_payload(&mut self.func));
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<U, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            out.outputs.push(env.map_payload(&mut self.func));
        }
    }
}

/// Fused `.map_envelope(f)` combinator modifying payloads alongside metadata (`batch_key`, `event_time_ms`).
pub struct MapEnvelopeFlow<Prev, F, U> {
    prev: Prev,
    func: F,
    _out: PhantomData<fn() -> U>,
}

impl<Prev: fmt::Debug, F, U> fmt::Debug for MapEnvelopeFlow<Prev, F, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapEnvelopeFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev, F, U> SyncFlow for MapEnvelopeFlow<Prev, F, U>
where
    Prev: SyncFlow,
    F: FnMut(StreamEnvelope<Prev::Out, Prev::Ack>) -> StreamEnvelope<U, Prev::Ack> + 'static,
    U: 'static,
{
    type In = Prev::In;
    type Out = U;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<U, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            out.outputs.push((self.func)(env));
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<U, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            out.outputs.push((self.func)(env));
        }
    }
}

/// Fused `.batch_by(key_fn)` combinator stamping `env.batch_key` dynamically from payloads.
pub struct BatchByFlow<Prev, K> {
    prev: Prev,
    key_fn: K,
}

impl<Prev: fmt::Debug, K> fmt::Debug for BatchByFlow<Prev, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchByFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev, K> SyncFlow for BatchByFlow<Prev, K>
where
    Prev: SyncFlow,
    K: FnMut(&Prev::Out) -> u64 + 'static,
{
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let key = (self.key_fn)(&env.payload);
            out.outputs.push(env.with_batch_key(key));
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let key = (self.key_fn)(&env.payload);
            out.outputs.push(env.with_batch_key(key));
        }
    }
}

/// Fused `.with_event_time(ts_fn)` combinator stamping `env.event_time_ms` from payloads.
pub struct EventTimeFlow<Prev, E> {
    prev: Prev,
    ts_fn: E,
}

impl<Prev: fmt::Debug, E> fmt::Debug for EventTimeFlow<Prev, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventTimeFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev, E> SyncFlow for EventTimeFlow<Prev, E>
where
    Prev: SyncFlow,
    E: FnMut(&Prev::Out) -> u64 + 'static,
{
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let ts = (self.ts_fn)(&env.payload);
            out.outputs.push(env.with_event_time_ms(ts));
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let ts = (self.ts_fn)(&env.payload);
            out.outputs.push(env.with_event_time_ms(ts));
        }
    }
}

/// Fused `.filter(pred)` combinator preserving filtered acks in order.
pub struct FilterFlow<Prev, P> {
    prev: Prev,
    pred: P,
}

impl<Prev: fmt::Debug, P> fmt::Debug for FilterFlow<Prev, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilterFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev, P> SyncFlow for FilterFlow<Prev, P>
where
    Prev: SyncFlow,
    P: FnMut(&Prev::Out) -> bool + 'static,
{
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if (self.pred)(&env.payload) {
                out.outputs.push(env);
            } else {
                out.filtered.push(env.ack);
            }
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if (self.pred)(&env.payload) {
                out.outputs.push(env);
            } else {
                out.filtered.push(env.ack);
            }
        }
    }
}

/// Fused `.filter_map(f)` combinator.
pub struct FilterMapFlow<Prev, F, U> {
    prev: Prev,
    func: F,
    _out: PhantomData<fn() -> U>,
}

impl<Prev: fmt::Debug, F, U> fmt::Debug for FilterMapFlow<Prev, F, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilterMapFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev, F, U> SyncFlow for FilterMapFlow<Prev, F, U>
where
    Prev: SyncFlow,
    F: FnMut(Prev::Out) -> Option<U> + 'static,
    U: 'static,
{
    type In = Prev::In;
    type Out = U;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<U, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let StreamEnvelope {
                payload,
                ack,
                batch_key,
                event_time_ms,
            } = env;
            if let Some(mapped) = (self.func)(payload) {
                out.outputs.push(StreamEnvelope {
                    payload: mapped,
                    ack,
                    batch_key,
                    event_time_ms,
                });
            } else {
                out.filtered.push(ack);
            }
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<U, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let StreamEnvelope {
                payload,
                ack,
                batch_key,
                event_time_ms,
            } = env;
            if let Some(mapped) = (self.func)(payload) {
                out.outputs.push(StreamEnvelope {
                    payload: mapped,
                    ack,
                    batch_key,
                    event_time_ms,
                });
            } else {
                out.filtered.push(ack);
            }
        }
    }
}

/// Fused `.flat_map(f)` (`mapConcat`) combinator expanding each item into `0..N` outputs.
pub struct FlatMapFlow<Prev, F, It> {
    prev: Prev,
    func: F,
    _iter: PhantomData<fn() -> It>,
}

impl<Prev: fmt::Debug, F, It> fmt::Debug for FlatMapFlow<Prev, F, It> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlatMapFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev, F, It> SyncFlow for FlatMapFlow<Prev, F, It>
where
    Prev: SyncFlow,
    Prev::Ack: Clone,
    F: FnMut(Prev::Out) -> It + 'static,
    It: IntoIterator + 'static,
    It::Item: 'static,
{
    type In = Prev::In;
    type Out = It::Item;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<It::Item, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let StreamEnvelope {
                payload,
                ack,
                batch_key,
                event_time_ms,
            } = env;
            let mut produced = false;
            for sub in (self.func)(payload) {
                produced = true;
                out.outputs.push(StreamEnvelope {
                    payload: sub,
                    ack: ack.clone(),
                    batch_key,
                    event_time_ms,
                });
            }
            if !produced {
                out.filtered.push(ack);
            }
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<It::Item, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let StreamEnvelope {
                payload,
                ack,
                batch_key,
                event_time_ms,
            } = env;
            let mut produced = false;
            for sub in (self.func)(payload) {
                produced = true;
                out.outputs.push(StreamEnvelope {
                    payload: sub,
                    ack: ack.clone(),
                    batch_key,
                    event_time_ms,
                });
            }
            if !produced {
                out.filtered.push(ack);
            }
        }
    }
}

/// Fused `.skip(n)` (`drop(n)`) combinator dropping the first `n` items cleanly.
pub struct SkipFlow<Prev> {
    prev: Prev,
    remaining: usize,
}

impl<Prev: fmt::Debug> fmt::Debug for SkipFlow<Prev> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SkipFlow")
            .field("prev", &self.prev)
            .field("remaining", &self.remaining)
            .finish()
    }
}

impl<Prev: SyncFlow> SyncFlow for SkipFlow<Prev> {
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if self.remaining > 0 {
                self.remaining -= 1;
                out.filtered.push(env.ack);
            } else {
                out.outputs.push(env);
            }
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if self.remaining > 0 {
                self.remaining -= 1;
                out.filtered.push(env.ack);
            } else {
                out.outputs.push(env);
            }
        }
    }
}

/// Fused `.take(n)` combinator emitting at most `n` items then completing and cancelling upstream.
pub struct TakeFlow<Prev> {
    prev: Prev,
    remaining: usize,
}

impl<Prev: fmt::Debug> fmt::Debug for TakeFlow<Prev> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TakeFlow")
            .field("prev", &self.prev)
            .field("remaining", &self.remaining)
            .finish()
    }
}

impl<Prev: SyncFlow> SyncFlow for TakeFlow<Prev> {
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        if self.remaining == 0 {
            out.completed = true;
            return;
        }
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if self.remaining == 0 {
                out.completed = true;
                break;
            }
            self.remaining -= 1;
            out.outputs.push(env);
            if self.remaining == 0 {
                out.completed = true;
                break;
            }
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        if self.remaining == 0 {
            return;
        }
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if self.remaining == 0 {
                break;
            }
            self.remaining -= 1;
            out.outputs.push(env);
        }
    }
}

/// Fused `.take_while(pred)` combinator completing upstream on the first non-matching item.
pub struct TakeWhileFlow<Prev, P> {
    prev: Prev,
    pred: P,
    done: bool,
}

impl<Prev: fmt::Debug, P> fmt::Debug for TakeWhileFlow<Prev, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TakeWhileFlow")
            .field("prev", &self.prev)
            .field("done", &self.done)
            .finish()
    }
}

impl<Prev, P> SyncFlow for TakeWhileFlow<Prev, P>
where
    Prev: SyncFlow,
    P: FnMut(&Prev::Out) -> bool + 'static,
{
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        if self.done {
            out.completed = true;
            return;
        }
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if (self.pred)(&env.payload) {
                out.outputs.push(env);
            } else {
                self.done = true;
                out.completed = true;
                break;
            }
        }
        if mid.completed {
            self.done = true;
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        if self.done {
            return;
        }
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if (self.pred)(&env.payload) {
                out.outputs.push(env);
            } else {
                self.done = true;
                break;
            }
        }
    }
}

/// Fused `.scan(init, f)` stateful running accumulator combinator.
pub struct ScanFlow<Prev, S, F, U> {
    prev: Prev,
    state: S,
    func: F,
    _out: PhantomData<fn() -> U>,
}

impl<Prev: fmt::Debug, S: fmt::Debug, F, U> fmt::Debug for ScanFlow<Prev, S, F, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanFlow")
            .field("prev", &self.prev)
            .field("state", &self.state)
            .finish()
    }
}

impl<Prev, S, F, U> SyncFlow for ScanFlow<Prev, S, F, U>
where
    Prev: SyncFlow,
    S: 'static,
    F: FnMut(&mut S, Prev::Out) -> U + 'static,
    U: 'static,
{
    type In = Prev::In;
    type Out = U;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<U, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let mapped = env.map_payload(|v| (self.func)(&mut self.state, v));
            out.outputs.push(mapped);
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<U, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            let mapped = env.map_payload(|v| (self.func)(&mut self.state, v));
            out.outputs.push(mapped);
        }
    }
}

/// Fused `.sliding(size, step)` count-based sliding window combinator (Akka Streams `sliding` / `grouped`).
pub struct SlidingFlow<Prev: SyncFlow> {
    prev: Prev,
    size: usize,
    step: usize,
    skip_next: usize,
    has_unemitted: bool,
    buf: VecDeque<Prev::Out>,
    last_meta: Option<(Prev::Ack, u64, Option<u64>)>,
}

impl<Prev: SyncFlow + fmt::Debug> fmt::Debug for SlidingFlow<Prev> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlidingFlow")
            .field("prev", &self.prev)
            .field("size", &self.size)
            .field("step", &self.step)
            .field("buffered", &self.buf.len())
            .finish()
    }
}

impl<Prev> SlidingFlow<Prev>
where
    Prev: SyncFlow,
    Prev::Out: Clone,
    Prev::Ack: Clone,
{
    fn accept_env(
        &mut self,
        env: StreamEnvelope<Prev::Out, Prev::Ack>,
        out: &mut FlowBatch<Vec<Prev::Out>, Prev::Ack>,
    ) {
        if self.skip_next > 0 {
            self.skip_next -= 1;
            out.filtered.push(env.ack);
            return;
        }
        let StreamEnvelope {
            payload,
            ack,
            batch_key,
            event_time_ms,
        } = env;
        self.buf.push_back(payload);
        self.has_unemitted = true;
        self.last_meta = Some((ack.clone(), batch_key, event_time_ms));
        if self.buf.len() >= self.size {
            let window: Vec<Prev::Out> = self.buf.iter().cloned().collect();
            self.has_unemitted = false;
            out.outputs.push(StreamEnvelope {
                payload: window,
                ack,
                batch_key,
                event_time_ms,
            });
            if self.step >= self.size {
                self.buf.clear();
                self.skip_next = self.step - self.size;
            } else {
                for _ in 0..self.step {
                    let _ = self.buf.pop_front();
                }
            }
        }
    }

    fn flush_tail(&mut self, out: &mut FlowBatch<Vec<Prev::Out>, Prev::Ack>) {
        if self.has_unemitted
            && !self.buf.is_empty()
            && let Some((ack, batch_key, event_time_ms)) = self.last_meta.take()
        {
            let tail: Vec<Prev::Out> = self.buf.drain(..).collect();
            self.has_unemitted = false;
            out.outputs.push(StreamEnvelope {
                payload: tail,
                ack,
                batch_key,
                event_time_ms,
            });
        }
    }
}

impl<Prev> SyncFlow for SlidingFlow<Prev>
where
    Prev: SyncFlow,
    Prev::Out: Clone,
    Prev::Ack: Clone,
{
    type In = Prev::In;
    type Out = Vec<Prev::Out>;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Vec<Prev::Out>, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            self.accept_env(env, out);
        }
        if mid.completed {
            self.flush_tail(out);
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Vec<Prev::Out>, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            self.accept_env(env, out);
        }
        self.flush_tail(out);
    }
}

/// Fused `.dedup_consecutive()` combinator dropping consecutive equal elements.
pub struct DedupFlow<Prev: SyncFlow> {
    prev: Prev,
    last: Option<Prev::Out>,
}

impl<Prev: SyncFlow + fmt::Debug> fmt::Debug for DedupFlow<Prev> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DedupFlow")
            .field("prev", &self.prev)
            .finish()
    }
}

impl<Prev> SyncFlow for DedupFlow<Prev>
where
    Prev: SyncFlow,
    Prev::Out: PartialEq + Clone,
{
    type In = Prev::In;
    type Out = Prev::Out;
    type Ack = Prev::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.prev.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if self.last.as_ref() == Some(&env.payload) {
                out.filtered.push(env.ack);
            } else {
                self.last = Some(env.payload.clone());
                out.outputs.push(env);
            }
        }
        if mid.completed {
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.prev.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            if self.last.as_ref() == Some(&env.payload) {
                out.filtered.push(env.ack);
            } else {
                self.last = Some(env.payload.clone());
                out.outputs.push(env);
            }
        }
    }
}

/// Fused composition of two reusable [`SyncFlow`] chains (`A` followed by `B`).
pub struct ChainFlow<A, B> {
    first: A,
    second: B,
}

impl<A: fmt::Debug, B: fmt::Debug> fmt::Debug for ChainFlow<A, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChainFlow")
            .field("first", &self.first)
            .field("second", &self.second)
            .finish()
    }
}

impl<A, B> SyncFlow for ChainFlow<A, B>
where
    A: SyncFlow,
    B: SyncFlow<In = A::Out, Ack = A::Ack>,
{
    type In = A::In;
    type Out = B::Out;
    type Ack = A::Ack;

    fn push(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
        out: &mut FlowBatch<Self::Out, Self::Ack>,
    ) {
        let mut mid = FlowBatch::new();
        self.first.push(item, &mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            self.second.push(env, out);
            if out.completed {
                return;
            }
        }
        if mid.completed {
            self.second.finish(out);
            out.completed = true;
        }
    }

    fn finish(&mut self, out: &mut FlowBatch<Self::Out, Self::Ack>) {
        let mut mid = FlowBatch::new();
        self.first.finish(&mut mid);
        out.filtered.extend(mid.filtered);
        for env in mid.outputs {
            self.second.push(env, out);
            if out.completed {
                return;
            }
        }
        self.second.finish(out);
    }
}

/// [`StageProcessor`] adapter executing any compile-time fused [`SyncFlow`] inside a single
/// [`crate::ProcessorActor`] with zero intermediate mailboxes.
pub struct FlowProcessor<F: SyncFlow> {
    flow: F,
}

impl<F: SyncFlow + fmt::Debug> fmt::Debug for FlowProcessor<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowProcessor")
            .field("flow", &self.flow)
            .finish()
    }
}

impl<F: SyncFlow> FlowProcessor<F> {
    /// Wraps a [`SyncFlow`] as a [`StageProcessor`].
    #[inline]
    pub const fn new(flow: F) -> Self {
        Self { flow }
    }
}

impl<F: SyncFlow> StageProcessor for FlowProcessor<F> {
    type In = F::In;
    type Out = F::Out;
    type Ack = F::Ack;
    type Error = Infallible;

    async fn process(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
    ) -> Result<ProcessOutput<Self::Out, Self::Ack>, Self::Error> {
        let mut batch = FlowBatch::new();
        self.flow.push(item, &mut batch);
        if batch.completed {
            return Ok(ProcessOutput::EmitAndComplete(batch.outputs));
        }
        match batch.outputs.len() {
            0 => match batch.filtered.into_iter().next() {
                Some(ack) => Ok(ProcessOutput::Filter(ack)),
                None => Ok(ProcessOutput::EmitMany(Vec::new())),
            },
            1 => Ok(ProcessOutput::Emit(
                batch.outputs.into_iter().next().expect("len == 1"),
            )),
            _ => Ok(ProcessOutput::EmitMany(batch.outputs)),
        }
    }

    async fn on_complete(
        &mut self,
    ) -> Result<Vec<StreamEnvelope<Self::Out, Self::Ack>>, Self::Error> {
        let mut batch = FlowBatch::new();
        self.flow.finish(&mut batch);
        Ok(batch.outputs)
    }
}

/// Reusable fluent combinator builder (Akka Streams `Flow` analogue) fusing chained
/// synchronous operators at compile time into one zero-boxing [`FlowProcessor`].
pub struct FlowBuilder<F: SyncFlow> {
    flow: F,
}

impl<F: SyncFlow + fmt::Debug> fmt::Debug for FlowBuilder<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlowBuilder")
            .field("flow", &self.flow)
            .finish()
    }
}

impl<T: 'static, A: 'static> FlowBuilder<IdentityFlow<T, A>> {
    /// Starts a new reusable [`FlowBuilder`] accepting items of type `T` with ack token `A`.
    #[inline]
    pub const fn identity() -> Self {
        Self {
            flow: IdentityFlow::new(),
        }
    }
}

impl<F: SyncFlow> FlowBuilder<F> {
    /// Transforms each item payload `1 -> 1`, preserving `ack`, `batch_key`, and `event_time_ms`.
    #[inline]
    pub fn map<U: 'static, M: FnMut(F::Out) -> U + 'static>(
        self,
        func: M,
    ) -> FlowBuilder<MapFlow<F, M, U>> {
        FlowBuilder {
            flow: MapFlow {
                prev: self.flow,
                func,
                _out: PhantomData,
            },
        }
    }

    /// Transforms each [`StreamEnvelope`] directly (payload + metadata).
    #[inline]
    pub fn map_envelope<
        U: 'static,
        M: FnMut(StreamEnvelope<F::Out, F::Ack>) -> StreamEnvelope<U, F::Ack> + 'static,
    >(
        self,
        func: M,
    ) -> FlowBuilder<MapEnvelopeFlow<F, M, U>> {
        FlowBuilder {
            flow: MapEnvelopeFlow {
                prev: self.flow,
                func,
                _out: PhantomData,
            },
        }
    }

    /// Keeps only items satisfying `pred`, forwarding dropped ack tokens cleanly in order.
    #[inline]
    pub fn filter<P: FnMut(&F::Out) -> bool + 'static>(
        self,
        pred: P,
    ) -> FlowBuilder<FilterFlow<F, P>> {
        FlowBuilder {
            flow: FilterFlow {
                prev: self.flow,
                pred,
            },
        }
    }

    /// Maps and filters items in a single step.
    #[inline]
    pub fn filter_map<U: 'static, M: FnMut(F::Out) -> Option<U> + 'static>(
        self,
        func: M,
    ) -> FlowBuilder<FilterMapFlow<F, M, U>> {
        FlowBuilder {
            flow: FilterMapFlow {
                prev: self.flow,
                func,
                _out: PhantomData,
            },
        }
    }

    /// Expands each item into `0..N` outputs (Akka Streams `mapConcat`).
    #[inline]
    pub fn flat_map<It, M>(self, func: M) -> FlowBuilder<FlatMapFlow<F, M, It>>
    where
        F::Ack: Clone,
        It: IntoIterator + 'static,
        It::Item: 'static,
        M: FnMut(F::Out) -> It + 'static,
    {
        FlowBuilder {
            flow: FlatMapFlow {
                prev: self.flow,
                func,
                _iter: PhantomData,
            },
        }
    }

    /// Drops the first `count` items (Akka Streams `drop`).
    #[inline]
    pub fn skip(self, count: usize) -> FlowBuilder<SkipFlow<F>> {
        FlowBuilder {
            flow: SkipFlow {
                prev: self.flow,
                remaining: count,
            },
        }
    }

    /// Emits at most `count` items, then cancels upstream and completes cleanly.
    #[inline]
    pub fn take(self, count: usize) -> FlowBuilder<TakeFlow<F>> {
        FlowBuilder {
            flow: TakeFlow {
                prev: self.flow,
                remaining: count,
            },
        }
    }

    /// Emits items while `pred` returns `true`, cancelling upstream upon the first `false`.
    #[inline]
    pub fn take_while<P: FnMut(&F::Out) -> bool + 'static>(
        self,
        pred: P,
    ) -> FlowBuilder<TakeWhileFlow<F, P>> {
        FlowBuilder {
            flow: TakeWhileFlow {
                prev: self.flow,
                pred,
                done: false,
            },
        }
    }

    /// Stateful running fold emitting one `U` per input element (Akka Streams `scan`).
    #[inline]
    pub fn scan<S: 'static, U: 'static, M: FnMut(&mut S, F::Out) -> U + 'static>(
        self,
        initial: S,
        func: M,
    ) -> FlowBuilder<ScanFlow<F, S, M, U>> {
        FlowBuilder {
            flow: ScanFlow {
                prev: self.flow,
                state: initial,
                func,
                _out: PhantomData,
            },
        }
    }

    /// Count-based sliding windows of length `size` (`1..=MAX_SLIDING_WINDOW_LEN`) stepping by `step` (`>= 1`).
    #[inline]
    pub fn sliding(self, size: usize, step: usize) -> FlowBuilder<SlidingFlow<F>>
    where
        F::Out: Clone,
        F::Ack: Clone,
    {
        FlowBuilder {
            flow: SlidingFlow {
                prev: self.flow,
                size: size.clamp(1, MAX_SLIDING_WINDOW_LEN),
                step: step.max(1),
                skip_next: 0,
                has_unemitted: false,
                buf: VecDeque::new(),
                last_meta: None,
            },
        }
    }

    /// Fixed-size tumbling chunks of length `size` (`1..=MAX_SLIDING_WINDOW_LEN`, Akka Streams `grouped`).
    #[inline]
    pub fn grouped(self, size: usize) -> FlowBuilder<SlidingFlow<F>>
    where
        F::Out: Clone,
        F::Ack: Clone,
    {
        let n = size.clamp(1, MAX_SLIDING_WINDOW_LEN);
        self.sliding(n, n)
    }

    /// Drops consecutive duplicate elements (`Out: PartialEq + Clone`).
    #[inline]
    pub fn dedup_consecutive(self) -> FlowBuilder<DedupFlow<F>>
    where
        F::Out: PartialEq + Clone,
    {
        FlowBuilder {
            flow: DedupFlow {
                prev: self.flow,
                last: None,
            },
        }
    }

    /// Assigns `env.batch_key` dynamically from each payload for keyed sink batching.
    #[inline]
    pub fn batch_by<K: FnMut(&F::Out) -> u64 + 'static>(
        self,
        key_fn: K,
    ) -> FlowBuilder<BatchByFlow<F, K>> {
        FlowBuilder {
            flow: BatchByFlow {
                prev: self.flow,
                key_fn,
            },
        }
    }

    /// Assigns `env.event_time_ms` dynamically from each payload for event-time windowing.
    #[inline]
    pub fn with_event_time<E: FnMut(&F::Out) -> u64 + 'static>(
        self,
        ts_fn: E,
    ) -> FlowBuilder<EventTimeFlow<F, E>> {
        FlowBuilder {
            flow: EventTimeFlow {
                prev: self.flow,
                ts_fn,
            },
        }
    }

    /// Fuses another reusable [`FlowBuilder`] directly onto the end of this flow.
    #[inline]
    pub fn via<G: SyncFlow<In = F::Out, Ack = F::Ack>>(
        self,
        next: FlowBuilder<G>,
    ) -> FlowBuilder<ChainFlow<F, G>> {
        FlowBuilder {
            flow: ChainFlow {
                first: self.flow,
                second: next.flow,
            },
        }
    }

    /// Converts this fused flow into a single [`FlowProcessor`] implementing [`StageProcessor`].
    #[inline]
    pub fn into_processor(self) -> FlowProcessor<F> {
        FlowProcessor::new(self.flow)
    }

    /// Unwraps the inner [`SyncFlow`] implementation.
    #[inline]
    pub fn into_inner(self) -> F {
        self.flow
    }
}

/// Pull-driven [`StageProducer`] lazily pulling items from any Rust [`Iterator`].
pub struct IterProducer<I> {
    iter: I,
}

impl<I> fmt::Debug for IterProducer<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IterProducer").finish()
    }
}

impl<I: Iterator + 'static> IterProducer<I>
where
    I::Item: 'static,
{
    /// Wraps any `'static` iterator as a demand-driven [`StageProducer`].
    #[inline]
    pub fn new(iter: impl IntoIterator<IntoIter = I>) -> Self {
        Self {
            iter: iter.into_iter(),
        }
    }
}

impl<I: Iterator + 'static> StageProducer for IterProducer<I>
where
    I::Item: 'static,
{
    type Item = I::Item;
    type Ack = ();
    type Error = Infallible;

    async fn produce(
        &mut self,
        demand: usize,
    ) -> Result<ProduceOutput<Self::Item, ()>, Self::Error> {
        let take = demand.max(1);
        let mut items = Vec::with_capacity(take.min(64));
        for _ in 0..take {
            match self.iter.next() {
                Some(v) => items.push(StreamEnvelope::new(v)),
                None => break,
            }
        }
        if items.is_empty() {
            Ok(ProduceOutput::Complete)
        } else {
            Ok(ProduceOutput::Items(items))
        }
    }
}

/// Fluent streaming pipeline builder (Akka Streams `Source` analogue) pairing any
/// [`StageProducer`] with a compile-time fused [`FlowBuilder`].
pub struct StreamSource<P: StageProducer, F: SyncFlow<In = P::Item, Ack = P::Ack>> {
    producer: P,
    flow: FlowBuilder<F>,
    producer_config: StageConfig,
    processor_config: StageConfig,
}

impl<P: StageProducer, F: SyncFlow<In = P::Item, Ack = P::Ack>> fmt::Debug for StreamSource<P, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamSource")
            .field("producer_config", &self.producer_config)
            .field("processor_config", &self.processor_config)
            .finish()
    }
}

impl<I: Iterator + 'static>
    StreamSource<IterProducer<I>, IdentityFlow<I::Item, ()>>
where
    I::Item: 'static,
{
    /// Creates a [`StreamSource`] lazily pulling from any Rust `IntoIterator`.
    #[inline]
    #[allow(clippy::should_implement_trait)]
    pub fn from_iter(iter: impl IntoIterator<IntoIter = I>) -> Self {
        Self::from_producer(IterProducer::new(iter))
    }
}

impl<P: StageProducer> StreamSource<P, IdentityFlow<P::Item, P::Ack>> {
    /// Creates a [`StreamSource`] wrapping any custom [`StageProducer`].
    #[inline]
    pub fn from_producer(producer: P) -> Self {
        Self {
            producer,
            flow: FlowBuilder::identity(),
            producer_config: StageConfig::default(),
            processor_config: StageConfig::default(),
        }
    }
}

impl<P: StageProducer, F: SyncFlow<In = P::Item, Ack = P::Ack>> StreamSource<P, F> {
    /// Overrides the producer stage's [`StageConfig`].
    #[must_use]
    pub const fn with_producer_config(mut self, config: StageConfig) -> Self {
        self.producer_config = config;
        self
    }

    /// Overrides the fused processor stage's [`StageConfig`].
    #[must_use]
    pub const fn with_processor_config(mut self, config: StageConfig) -> Self {
        self.processor_config = config;
        self
    }

    /// Fuses `.map(f)` onto this source.
    #[inline]
    pub fn map<U: 'static, M: FnMut(F::Out) -> U + 'static>(
        self,
        func: M,
    ) -> StreamSource<P, MapFlow<F, M, U>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.map(func),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.map_envelope(f)` onto this source.
    #[inline]
    pub fn map_envelope<
        U: 'static,
        M: FnMut(StreamEnvelope<F::Out, F::Ack>) -> StreamEnvelope<U, F::Ack> + 'static,
    >(
        self,
        func: M,
    ) -> StreamSource<P, MapEnvelopeFlow<F, M, U>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.map_envelope(func),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.filter(pred)` onto this source.
    #[inline]
    pub fn filter<Pred: FnMut(&F::Out) -> bool + 'static>(
        self,
        pred: Pred,
    ) -> StreamSource<P, FilterFlow<F, Pred>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.filter(pred),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.filter_map(f)` onto this source.
    #[inline]
    pub fn filter_map<U: 'static, M: FnMut(F::Out) -> Option<U> + 'static>(
        self,
        func: M,
    ) -> StreamSource<P, FilterMapFlow<F, M, U>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.filter_map(func),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.flat_map(f)` (`mapConcat`) onto this source.
    #[inline]
    pub fn flat_map<It, M>(self, func: M) -> StreamSource<P, FlatMapFlow<F, M, It>>
    where
        F::Ack: Clone,
        It: IntoIterator + 'static,
        It::Item: 'static,
        M: FnMut(F::Out) -> It + 'static,
    {
        StreamSource {
            producer: self.producer,
            flow: self.flow.flat_map(func),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.skip(count)` (`drop`) onto this source.
    #[inline]
    pub fn skip(self, count: usize) -> StreamSource<P, SkipFlow<F>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.skip(count),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.take(count)` onto this source (cancels upstream immediately after `count` items).
    #[inline]
    pub fn take(self, count: usize) -> StreamSource<P, TakeFlow<F>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.take(count),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.take_while(pred)` onto this source.
    #[inline]
    pub fn take_while<Pred: FnMut(&F::Out) -> bool + 'static>(
        self,
        pred: Pred,
    ) -> StreamSource<P, TakeWhileFlow<F, Pred>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.take_while(pred),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.scan(initial, f)` onto this source.
    #[inline]
    pub fn scan<S: 'static, U: 'static, M: FnMut(&mut S, F::Out) -> U + 'static>(
        self,
        initial: S,
        func: M,
    ) -> StreamSource<P, ScanFlow<F, S, M, U>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.scan(initial, func),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses count-based `.sliding(size, step)` windows onto this source.
    #[inline]
    pub fn sliding(self, size: usize, step: usize) -> StreamSource<P, SlidingFlow<F>>
    where
        F::Out: Clone,
        F::Ack: Clone,
    {
        StreamSource {
            producer: self.producer,
            flow: self.flow.sliding(size, step),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses fixed-size `.grouped(size)` chunks (Akka Streams `grouped`) onto this source.
    #[inline]
    pub fn grouped(self, size: usize) -> StreamSource<P, SlidingFlow<F>>
    where
        F::Out: Clone,
        F::Ack: Clone,
    {
        StreamSource {
            producer: self.producer,
            flow: self.flow.grouped(size),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.dedup_consecutive()` onto this source.
    #[inline]
    pub fn dedup_consecutive(self) -> StreamSource<P, DedupFlow<F>>
    where
        F::Out: PartialEq + Clone,
    {
        StreamSource {
            producer: self.producer,
            flow: self.flow.dedup_consecutive(),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.batch_by(key_fn)` onto this source.
    #[inline]
    pub fn batch_by<K: FnMut(&F::Out) -> u64 + 'static>(
        self,
        key_fn: K,
    ) -> StreamSource<P, BatchByFlow<F, K>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.batch_by(key_fn),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses `.with_event_time(ts_fn)` onto this source.
    #[inline]
    pub fn with_event_time<E: FnMut(&F::Out) -> u64 + 'static>(
        self,
        ts_fn: E,
    ) -> StreamSource<P, EventTimeFlow<F, E>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.with_event_time(ts_fn),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Fuses a reusable [`FlowBuilder`] onto this source.
    #[inline]
    pub fn via<G: SyncFlow<In = F::Out, Ack = F::Ack>>(
        self,
        flow: FlowBuilder<G>,
    ) -> StreamSource<P, ChainFlow<F, G>> {
        StreamSource {
            producer: self.producer,
            flow: self.flow.via(flow),
            producer_config: self.producer_config,
            processor_config: self.processor_config,
        }
    }

    /// Extracts the underlying `(producer, fused_processor, producer_config, processor_config)`.
    #[inline]
    pub fn into_parts(self) -> (P, FlowProcessor<F>, StageConfig, StageConfig) {
        (
            self.producer,
            self.flow.into_processor(),
            self.producer_config,
            self.processor_config,
        )
    }

    /// Materializes and runs this fused source -> flow -> sink pipeline on any [`ActorRuntime`]
    /// (such as `SimRuntime` in `#![no_std]` DST tests).
    pub fn run_on<S, Ack, R, B>(
        self,
        runtime: R,
        boundary: B,
        id_gen: Rc<ActorIdGenerator>,
        sink: S,
        acknowledger: Ack,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        R: ActorRuntime,
        B: PollBoundary + Clone,
    {
        let (producer, processor, prod_cfg, proc_cfg) = self.into_parts();
        spawn_local_pipeline_3(
            runtime,
            boundary,
            id_gen,
            producer,
            processor,
            sink,
            acknowledger,
            prod_cfg,
            proc_cfg,
            batch_config,
        )
    }
}
