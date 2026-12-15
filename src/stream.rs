//! Demand-driven pull-backpressured streaming pipelines (`#![no_std]`), inspired by
//! Elixir's `GenStage` / `Broadway` and Akka Streams.
//!
//! Provides composable `Producer -> Processor -> BatchSink` actor stages where:
//!
//! - **Pull-based demand conservation:** Downstream stages grant bounded credit
//!   (`min_demand` / `max_demand`) upstream; upstream stages never emit beyond granted
//!   demand and remain responsive to control signals while paused (`demand == 0`).
//! - **Deadlock-free DAG messaging:** Forward data flows strictly downstream
//!   (`Producer -> Processor -> BatchSink`), while reverse control (`Demand`, `Cancel`)
//!   is non-blocking with automatic coalesced retry on transient mailbox saturation —
//!   eliminating two-actor bounded-mailbox cycle deadlocks by construction.
//! - **Filter & expansion conservation:** Filtered items replenish upstream demand
//!   immediately without stalling, while `1 -> N` fan-out (`EmitMany`) buffers surplus
//!   items locally and pauses upstream demand until downstream drains them.
//! - **Broadway-style ack-on-commit:** Filtered and failed markers flow inline along
//!   the ordered forward channel so [`BatchAcknowledger`] commits offsets strictly
//!   after preceding batches durably flush (never advancing past uncommitted data).
//! - **Transport-agnostic [`StageChannel`]:** Implemented for zero-atomic [`LocalRef`]
//!   in core (intra-shard & `SimRuntime` DST) and for cross-shard `ActorRef` in
//!   `glommio-actors`.

use alloc::{
    collections::{BTreeMap, VecDeque},
    format,
    rc::Rc,
    string::String,
    vec::Vec,
};
use core::{fmt, future::Future, marker::PhantomData, time::Duration};

use crate::{
    actor::{Actor, ActorContext, SignalSender},
    error::{SendError, TrySendError},
    id::ActorIdGenerator,
    mailbox::{MailboxConfig, local_mailbox},
    projection::{ProjectionOffset, ProjectionOffsetStore, TaggedEventEnvelope, TaggedEventStream},
    refs::LocalRef,
    reply::{LocalOneshotFuture, LocalReplyTo, ReplyTo},
    runner::{PollBoundary, RunnerHooks, run_actor},
    runtime::ActorRuntime,
    supervision::ActorConfig,
};

/// Default high-water demand window requested by downstream stages.
pub const DEFAULT_STAGE_MAX_DEMAND: usize = 64;

/// Default maximum buffered items retained on a stage before pausing upstream pulls.
pub const DEFAULT_STAGE_MAX_BUFFER: usize = 256;

/// Default maximum batch size flushed at once by [`BatchSinkActor`].
pub const DEFAULT_BATCH_MAX_SIZE: usize = 32;

const KEY_PRODUCER_POLL: &str = "stream.producer.poll";
const KEY_DEMAND_RETRY: &str = "stream.demand.retry";
const KEY_BATCH_FLUSH_PREFIX: &str = "stream.batch.flush";

/// Configuration controlling pull demand windows and retry timings for a streaming stage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageConfig {
    /// Maximum outstanding unfulfilled demand granted upstream (clamped `>= 1`).
    pub max_demand: usize,
    /// Low-water threshold at or below which downstream requests a refill (`< max_demand`).
    pub min_demand: usize,
    /// Soft cap on buffered items held locally before pausing further upstream demand.
    pub max_buffer: usize,
    /// Poll interval used when a [`StageProducer`] yields [`ProduceOutput::Pending`].
    pub poll_interval: Duration,
    /// Retry interval when a reverse non-blocking `Demand` message hits a full upstream mailbox.
    pub demand_retry_interval: Duration,
}

impl Default for StageConfig {
    fn default() -> Self {
        Self {
            max_demand: DEFAULT_STAGE_MAX_DEMAND,
            min_demand: DEFAULT_STAGE_MAX_DEMAND / 2,
            max_buffer: DEFAULT_STAGE_MAX_BUFFER,
            poll_interval: Duration::from_millis(10),
            demand_retry_interval: Duration::from_millis(2),
        }
    }
}

impl StageConfig {
    /// Creates a [`StageConfig`] with explicit `max_demand` and `min_demand` watermarks.
    #[must_use]
    pub fn with_demand(mut self, max_demand: usize, min_demand: usize) -> Self {
        let max_d = max_demand.max(1);
        let min_d = min_demand.min(max_d.saturating_sub(1));
        self.max_demand = max_d;
        self.min_demand = min_d;
        self
    }

    /// Sets the local pending-output soft buffer cap.
    #[must_use]
    pub fn with_max_buffer(mut self, max_buffer: usize) -> Self {
        self.max_buffer = max_buffer.max(1);
        self
    }

    /// Sets the poll interval used when a producer returns [`ProduceOutput::Pending`].
    #[must_use]
    pub const fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Sets the retry interval when reverse `Demand` signals encounter a transiently full mailbox.
    #[must_use]
    pub const fn with_demand_retry_interval(mut self, interval: Duration) -> Self {
        self.demand_retry_interval = interval;
        self
    }

    #[inline]
    pub(crate) fn effective_max_demand(self) -> usize {
        self.max_demand.max(1)
    }

    #[inline]
    pub(crate) fn effective_min_demand(self) -> usize {
        let max_d = self.effective_max_demand();
        self.min_demand.min(max_d.saturating_sub(1))
    }

    #[inline]
    pub(crate) fn effective_poll_interval(self) -> Duration {
        if self.poll_interval.is_zero() {
            Duration::from_millis(1)
        } else {
            self.poll_interval
        }
    }

    #[inline]
    pub(crate) fn effective_retry_interval(self) -> Duration {
        if self.demand_retry_interval.is_zero() {
            Duration::from_millis(1)
        } else {
            self.demand_retry_interval
        }
    }
}

/// Failure handling policy when [`StageBatchSink::flush_batch`] returns `Err`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BatchErrorPolicy {
    /// Nack all items in the failed batch via [`BatchAcknowledger::on_nack`] and keep processing.
    #[default]
    ContinueAndNack,
    /// Nack all items in the failed batch, cancel upstream, report failure on completion,
    /// and exit the sink actor with an error (allowing supervision restart).
    FailStage,
}

/// Configuration for [`BatchSinkActor`] controlling demand window, batch sizing,
/// flush timeout, and error policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchConfig {
    /// Pull-demand window and retry settings for the sink stage.
    pub stage: StageConfig,
    /// Maximum items accumulated per `batch_key` before an immediate flush (clamped `>= 1`).
    pub max_batch_size: usize,
    /// Maximum wait after the first item enters an empty batch before flushing partially
    /// (`Duration::ZERO` disables timer-based partial flushes).
    pub max_batch_timeout: Duration,
    /// Policy applied when [`StageBatchSink::flush_batch`] fails.
    pub error_policy: BatchErrorPolicy,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            stage: StageConfig::default(),
            max_batch_size: DEFAULT_BATCH_MAX_SIZE,
            max_batch_timeout: Duration::from_millis(25),
            error_policy: BatchErrorPolicy::ContinueAndNack,
        }
    }
}

impl BatchConfig {
    /// Sets the pull-demand window (`max_demand`, `min_demand`).
    #[must_use]
    pub fn with_demand(mut self, max_demand: usize, min_demand: usize) -> Self {
        self.stage = self.stage.with_demand(max_demand, min_demand);
        self
    }

    /// Sets the maximum number of items flushed in one batch (`>= 1`).
    #[must_use]
    pub fn with_max_batch_size(mut self, size: usize) -> Self {
        self.max_batch_size = size.max(1);
        self
    }

    /// Sets the maximum wait before flushing a partial non-empty batch (`Duration::ZERO` disables).
    #[must_use]
    pub const fn with_max_batch_timeout(mut self, timeout: Duration) -> Self {
        self.max_batch_timeout = timeout;
        self
    }

    /// Sets the [`BatchErrorPolicy`] invoked on flush failures.
    #[must_use]
    pub const fn with_error_policy(mut self, policy: BatchErrorPolicy) -> Self {
        self.error_policy = policy;
        self
    }

    #[inline]
    fn effective_batch_size(self) -> usize {
        self.max_batch_size.max(1)
    }
}

/// Point-in-time throughput, demand, and error telemetry for any streaming stage actor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StageMetrics {
    /// Total items received or pulled into this stage.
    pub items_in: u64,
    /// Total items emitted downstream or passed to [`StageBatchSink::flush_batch`].
    pub items_out: u64,
    /// Total items filtered out cleanly (`ProcessOutput::Filter`).
    pub items_filtered: u64,
    /// Total items failed at processing or batch flush time.
    pub items_failed: u64,
    /// Total batches successfully flushed by a sink stage.
    pub batches_flushed: u64,
    /// Total batches that failed during flush.
    pub batches_failed: u64,
    /// Total ack tokens acknowledged via [`BatchAcknowledger::on_ack`].
    pub acked_items: u64,
    /// Total ack tokens negatively acknowledged via [`BatchAcknowledger::on_nack`].
    pub nacked_items: u64,
    /// Current unfulfilled demand (downstream demand on producer/processor; in-flight on sink).
    pub outstanding_demand: usize,
    /// Current number of items buffered locally in this stage.
    pub buffered_items: usize,
    /// `true` once the stage has observed clean end-of-stream completion.
    pub completed: bool,
}

/// Transport-agnostic stage messaging channel implemented by zero-atomic [`LocalRef`]
/// (intra-shard & DST) and cross-shard `ActorRef` (multi-core Glommio pipelines).
pub trait StageChannel<M>: Clone + 'static {
    /// Asynchronously sends `msg`, honoring mailbox backpressure.
    fn send_stage(&self, msg: M) -> impl Future<Output = Result<(), SendError<M>>>;

    /// Non-blocking attempt to send `msg` (used for reverse control to keep the wait graph a DAG).
    fn try_send_stage(&self, msg: M) -> Result<(), TrySendError<M>>;

    /// Requests graceful stop on the target stage actor.
    fn stop_stage(&self);
}

impl<M: 'static> StageChannel<M> for LocalRef<M> {
    #[inline]
    fn send_stage(&self, msg: M) -> impl Future<Output = Result<(), SendError<M>>> {
        self.tell(msg)
    }

    #[inline]
    fn try_send_stage(&self, msg: M) -> Result<(), TrySendError<M>> {
        self.try_tell(msg)
    }

    #[inline]
    fn stop_stage(&self) {
        let _ = self.stop();
    }
}

/// Message envelope carrying one pipeline item alongside its ack token, `batch_key`,
/// and optional event-time timestamp (`event_time_ms`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamEnvelope<T, A = ()> {
    /// Domain payload flowing through the pipeline.
    pub payload: T,
    /// End-to-end acknowledgement token (e.g., [`ProjectionOffset`], queue receipt, or `()`).
    pub ack: A,
    /// Grouping key used by [`BatchSinkActor`] to partition concurrent batches (default `0`).
    pub batch_key: u64,
    /// Optional event-time timestamp in milliseconds used by event-time windowing & watermarks.
    pub event_time_ms: Option<u64>,
}

impl<T> StreamEnvelope<T, ()> {
    /// Wraps `payload` with unit ack token `()`, default `batch_key = 0`, and no event timestamp.
    #[inline]
    pub const fn new(payload: T) -> Self {
        Self {
            payload,
            ack: (),
            batch_key: 0,
            event_time_ms: None,
        }
    }
}

impl<T, A> StreamEnvelope<T, A> {
    /// Wraps `payload` with explicit acknowledgement token `ack`, default `batch_key = 0`,
    /// and no event timestamp.
    #[inline]
    pub const fn with_ack(payload: T, ack: A) -> Self {
        Self {
            payload,
            ack,
            batch_key: 0,
            event_time_ms: None,
        }
    }

    /// Assigns a `batch_key` partitioning this item into an independent batch inside [`BatchSinkActor`].
    #[inline]
    #[must_use]
    pub const fn with_batch_key(mut self, batch_key: u64) -> Self {
        self.batch_key = batch_key;
        self
    }

    /// Attaches an event-time timestamp in milliseconds to this envelope.
    #[inline]
    #[must_use]
    pub const fn with_event_time_ms(mut self, event_time_ms: u64) -> Self {
        self.event_time_ms = Some(event_time_ms);
        self
    }

    /// Maps the inner payload while preserving `ack`, `batch_key`, and `event_time_ms`.
    #[inline]
    pub fn map_payload<U>(self, f: impl FnOnce(T) -> U) -> StreamEnvelope<U, A> {
        StreamEnvelope {
            payload: f(self.payload),
            ack: self.ack,
            batch_key: self.batch_key,
            event_time_ms: self.event_time_ms,
        }
    }
}

/// Output returned by one pull invocation of [`StageProducer::produce`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProduceOutput<T, A = ()> {
    /// One or more items produced in response to downstream demand.
    Items(Vec<StreamEnvelope<T, A>>),
    /// Items accompanied by an explicit monotonic event-time watermark emitted strictly after them.
    ItemsWithWatermark {
        /// Items emitted in this batch.
        items: Vec<StreamEnvelope<T, A>>,
        /// Monotonic event-time watermark in milliseconds emitted after `items`.
        watermark_ms: u64,
    },
    /// Advances the downstream event-time watermark without emitting items (useful during idle gaps).
    Watermark(u64),
    /// No items are currently available; the producer remains subscribed and will retry
    /// on the configured poll interval or immediately upon [`ProducerMsg::NotifyAvailable`].
    Pending,
    /// End-of-stream reached cleanly; downstream stages will flush and complete.
    Complete,
}

/// Pull-driven source stage emitting items only when downstream grants demand.
pub trait StageProducer: 'static {
    /// Emitted item payload type.
    type Item: 'static;
    /// End-to-end acknowledgement token carried alongside each item.
    type Ack: 'static;
    /// Error type returned on fatal source failure.
    type Error: fmt::Display + 'static;

    /// Pulls up to `demand` items from the underlying source.
    fn produce(
        &mut self,
        demand: usize,
    ) -> impl Future<Output = Result<ProduceOutput<Self::Item, Self::Ack>, Self::Error>>;
}

/// Result returned by [`StageProcessor::process`] for one input [`StreamEnvelope`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProcessOutput<U, A = ()> {
    /// Transform `1 -> 1` and emit forward.
    Emit(StreamEnvelope<U, A>),
    /// Expand `1 -> N` and emit forward (buffered safely if `N` exceeds current downstream demand).
    EmitMany(Vec<StreamEnvelope<U, A>>),
    /// Filter out this item cleanly while preserving ordered acknowledgement of `ack`.
    Filter(A),
    /// Mark this item as failed without halting the pipeline; `ack` is nacked in order.
    Fail {
        /// Acknowledgement token of the failed input item.
        ack: A,
        /// Human-readable diagnostic reason forwarded to [`BatchAcknowledger::on_nack`].
        reason: String,
    },
    /// Emit zero or more final items, immediately cancel upstream, drain downstream,
    /// and complete the stage cleanly (used by `.take(n)` and `.take_while(...)`).
    EmitAndComplete(Vec<StreamEnvelope<U, A>>),
}

/// Ordered batch of [`StreamEnvelope`] values emitted by a stage.
pub type EnvelopeBatch<T, A> = Vec<StreamEnvelope<T, A>>;

/// Transforming / filtering / expanding middle stage sitting between a producer and a sink.
pub trait StageProcessor: 'static {
    /// Input payload type received from upstream.
    type In: 'static;
    /// Output payload type emitted downstream.
    type Out: 'static;
    /// Acknowledgement token preserved end-to-end.
    type Ack: 'static;
    /// Error type returned on unrecoverable processor failure.
    type Error: fmt::Display + 'static;

    /// Processes a single [`StreamEnvelope`], returning transform, filter, expand, failure,
    /// or early stream completion.
    fn process(
        &mut self,
        item: StreamEnvelope<Self::In, Self::Ack>,
    ) -> impl Future<Output = Result<ProcessOutput<Self::Out, Self::Ack>, Self::Error>>;

    /// Optional end-of-stream flush hook invoked once when upstream completes cleanly,
    /// returning any final buffered items (e.g., a trailing partial window in `.sliding()`).
    fn on_complete(
        &mut self,
    ) -> impl Future<Output = Result<EnvelopeBatch<Self::Out, Self::Ack>, Self::Error>> {
        async { Ok(Vec::new()) }
    }
}

/// Batch commit consumer invoked by [`BatchSinkActor`] when a batch reaches `max_batch_size`,
/// hits `max_batch_timeout`, or drains on clean end-of-stream.
pub trait StageBatchSink: 'static {
    /// Item payload type accumulated into batches.
    type Item: 'static;
    /// Error type returned when committing a batch fails.
    type Error: fmt::Display + 'static;

    /// Durably commits `items` belonging to `batch_key`.
    fn flush_batch(
        &mut self,
        batch_key: u64,
        items: Vec<Self::Item>,
    ) -> impl Future<Output = Result<(), Self::Error>>;
}

/// Disposition attached to each acknowledged token in [`BatchAcknowledger::on_ack`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckStatus {
    /// Item was committed by a successful [`StageBatchSink::flush_batch`].
    Committed,
    /// Item was cleanly filtered out upstream and safely reached the commit point in order.
    Filtered,
}

/// Broadway-style end-to-end acknowledger invoked by [`BatchSinkActor`] strictly after
/// batch flush outcomes are known.
pub trait BatchAcknowledger<A>: 'static {
    /// Invoked after items are durably committed (or safely passed as filtered in order).
    fn on_ack(&mut self, acked: Vec<(A, AckStatus)>) -> impl Future<Output = ()>;

    /// Invoked when items fail processing or belong to a batch whose flush returned `Err`.
    fn on_nack(&mut self, failed: Vec<(A, String)>) -> impl Future<Output = ()>;
}

/// Zero-overhead [`BatchAcknowledger`] discarding acknowledgements when none are needed.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopAcknowledger;

impl<A: 'static> BatchAcknowledger<A> for NoopAcknowledger {
    #[inline]
    async fn on_ack(&mut self, _acked: Vec<(A, AckStatus)>) {}

    #[inline]
    async fn on_nack(&mut self, _failed: Vec<(A, String)>) {}
}

/// [`StageProducer`] wrapping any [`TaggedEventStream<E>`] (`eventsByTag`) so WAL projections
/// can drive demand-backpressured `Producer -> Processor -> BatchSink` pipelines directly.
pub struct TaggedStreamProducer<S, E> {
    stream: S,
    tag: String,
    cursor: Option<ProjectionOffset>,
    stop_on_empty: bool,
    _marker: PhantomData<fn() -> E>,
}

impl<S, E> fmt::Debug for TaggedStreamProducer<S, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaggedStreamProducer")
            .field("tag", &self.tag)
            .field("cursor", &self.cursor)
            .field("stop_on_empty", &self.stop_on_empty)
            .finish()
    }
}

impl<S, E> TaggedStreamProducer<S, E> {
    /// Creates a live tailing producer yielding events tagged with `tag` strictly after `after_offset`.
    ///
    /// Returns [`ProduceOutput::Pending`] when caught up to the WAL head; call
    /// [`Self::complete_when_caught_up`] for bounded backfill pipelines that should finish on EOF.
    pub fn new(stream: S, tag: impl Into<String>, after_offset: Option<ProjectionOffset>) -> Self {
        Self {
            stream,
            tag: tag.into(),
            cursor: after_offset,
            stop_on_empty: false,
            _marker: PhantomData,
        }
    }

    /// Configures this producer to emit [`ProduceOutput::Complete`] once no more tagged events exist.
    #[must_use]
    pub const fn complete_when_caught_up(mut self, complete: bool) -> Self {
        self.stop_on_empty = complete;
        self
    }

    /// Returns the last [`ProjectionOffset`] pulled from the underlying stream.
    #[inline]
    pub const fn cursor(&self) -> Option<ProjectionOffset> {
        self.cursor
    }
}

impl<S, E> StageProducer for TaggedStreamProducer<S, E>
where
    S: TaggedEventStream<E>,
    E: 'static,
{
    type Item = TaggedEventEnvelope<E>;
    type Ack = ProjectionOffset;
    type Error = crate::persistence::JournalError;

    async fn produce(
        &mut self,
        demand: usize,
    ) -> Result<ProduceOutput<Self::Item, Self::Ack>, Self::Error> {
        let events = self
            .stream
            .load_events_by_tag(&self.tag, self.cursor, demand.max(1))
            .await?;
        if events.is_empty() {
            return Ok(if self.stop_on_empty {
                ProduceOutput::Complete
            } else {
                ProduceOutput::Pending
            });
        }
        if let Some(last) = events.last() {
            self.cursor = Some(last.offset);
        }
        let items = events
            .into_iter()
            .map(|ev| {
                let offset = ev.offset;
                let event_time_ms = ev.timestamp_ns / 1_000_000;
                StreamEnvelope::with_ack(ev, offset).with_event_time_ms(event_time_ms)
            })
            .collect();
        Ok(ProduceOutput::Items(items))
    }
}

/// [`BatchAcknowledger`] checkpointing the highest committed [`ProjectionOffset`] into any
/// [`ProjectionOffsetStore`] (such as `InMemoryOffsetStore` or `GlommioOffsetStore`).
///
/// Designed for sequential single-key (`batch_key == 0`) WAL projection pipelines: checkpoints
/// advance monotonically only after batches durably flush, and never advance on nack.
pub struct OffsetStoreAcknowledger<O> {
    store: O,
    projection_name: String,
    last_saved: Option<ProjectionOffset>,
}

impl<O> fmt::Debug for OffsetStoreAcknowledger<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OffsetStoreAcknowledger")
            .field("projection_name", &self.projection_name)
            .field("last_saved", &self.last_saved)
            .finish()
    }
}

impl<O> OffsetStoreAcknowledger<O> {
    /// Creates an acknowledger saving offsets under `projection_name` into `store`.
    pub fn new(store: O, projection_name: impl Into<String>) -> Self {
        Self {
            store,
            projection_name: projection_name.into(),
            last_saved: None,
        }
    }

    /// Returns the most recent [`ProjectionOffset`] durably saved by this acknowledger.
    #[inline]
    pub const fn last_saved(&self) -> Option<ProjectionOffset> {
        self.last_saved
    }
}

impl<O: ProjectionOffsetStore> BatchAcknowledger<ProjectionOffset> for OffsetStoreAcknowledger<O> {
    async fn on_ack(&mut self, acked: Vec<(ProjectionOffset, AckStatus)>) {
        if let Some(max_off) = acked.into_iter().map(|(off, _)| off).max()
            && self.last_saved.is_none_or(|prev| max_off > prev)
            && self
                .store
                .save_offset(&self.projection_name, max_off)
                .await
                .is_ok()
        {
            self.last_saved = Some(max_off);
        }
    }

    async fn on_nack(&mut self, _failed: Vec<(ProjectionOffset, String)>) {}
}

type AsyncProducerMarker<T, A, E> = PhantomData<fn() -> (T, A, E)>;

/// Zero-boilerplate [`StageProducer`] wrapping a `!Send` async closure.
///
/// Ideal for polling custom SQL tables, Redis streams, HTTP pagination cursors, or
/// external brokers inside pull-backpressured streaming pipelines without declaring a
/// dedicated struct.
pub struct AsyncFnProducer<T, A, E, F, Fut> {
    func: F,
    _marker: PhantomData<fn(usize) -> Fut>,
    _types: AsyncProducerMarker<T, A, E>,
}

impl<T, A, E, F, Fut> fmt::Debug for AsyncFnProducer<T, A, E, F, Fut> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFnProducer").finish_non_exhaustive()
    }
}

impl<T, A, E, F, Fut> AsyncFnProducer<T, A, E, F, Fut>
where
    T: 'static,
    A: 'static,
    E: fmt::Display + 'static,
    Fut: Future<Output = Result<ProduceOutput<T, A>, E>> + 'static,
    F: FnMut(usize) -> Fut + 'static,
{
    /// Constructs an [`AsyncFnProducer`] from `func(demand) -> Result<ProduceOutput<T, A>, E>`.
    #[inline]
    pub const fn new(func: F) -> Self {
        Self {
            func,
            _marker: PhantomData,
            _types: PhantomData,
        }
    }
}

impl<T, A, E, F, Fut> StageProducer for AsyncFnProducer<T, A, E, F, Fut>
where
    T: 'static,
    A: 'static,
    E: fmt::Display + 'static,
    Fut: Future<Output = Result<ProduceOutput<T, A>, E>> + 'static,
    F: FnMut(usize) -> Fut + 'static,
{
    type Item = T;
    type Ack = A;
    type Error = E;

    fn produce(
        &mut self,
        demand: usize,
    ) -> impl Future<Output = Result<ProduceOutput<Self::Item, Self::Ack>, Self::Error>> {
        (self.func)(demand)
    }
}

/// Zero-boilerplate [`StageBatchSink`] wrapping a `!Send` async closure.
///
/// Ideal for batched SQL `INSERT ... ON CONFLICT DO UPDATE` / `COPY`, Redis pipelines,
/// object-store uploads, or HTTP bulk ingestion with full pull backpressure and ordered
/// [`BatchAcknowledger`] commits.
pub struct AsyncFnBatchSink<T, E, F, Fut> {
    func: F,
    _marker: PhantomData<fn(u64, Vec<T>) -> Fut>,
    _err: PhantomData<fn() -> E>,
}

impl<T, E, F, Fut> fmt::Debug for AsyncFnBatchSink<T, E, F, Fut> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFnBatchSink").finish_non_exhaustive()
    }
}

impl<T, E, F, Fut> AsyncFnBatchSink<T, E, F, Fut>
where
    T: 'static,
    E: fmt::Display + 'static,
    Fut: Future<Output = Result<(), E>> + 'static,
    F: FnMut(u64, Vec<T>) -> Fut + 'static,
{
    /// Constructs an [`AsyncFnBatchSink`] from `func(batch_key, items) -> Result<(), E>`.
    #[inline]
    pub const fn new(func: F) -> Self {
        Self {
            func,
            _marker: PhantomData,
            _err: PhantomData,
        }
    }
}

impl<T, E, F, Fut> StageBatchSink for AsyncFnBatchSink<T, E, F, Fut>
where
    T: 'static,
    E: fmt::Display + 'static,
    Fut: Future<Output = Result<(), E>> + 'static,
    F: FnMut(u64, Vec<T>) -> Fut + 'static,
{
    type Item = T;
    type Error = E;

    fn flush_batch(
        &mut self,
        batch_key: u64,
        items: Vec<Self::Item>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        (self.func)(batch_key, items)
    }
}

/// Control messages accepted by [`ProducerActor`] (and upstream control interface for demand).
#[derive(Debug)]
pub enum ProducerMsg {
    /// Grants `count` additional demand items from downstream.
    Demand(usize),
    /// Wakes a [`ProduceOutput::Pending`] producer immediately without waiting for `poll_interval`.
    NotifyAvailable,
    /// Cancels production and stops the producer cleanly.
    Cancel,
    /// Queries point-in-time [`StageMetrics`] from this producer.
    Metrics(ReplyTo<StageMetrics>),
    /// Internal timer/yield wake driving the next bounded pull step.
    PollTick,
}

/// Forward data and control protocol accepted by [`ProcessorActor`] and [`BatchSinkActor`].
#[derive(Debug)]
pub enum StageMsg<T, A = ()> {
    /// Ordered batch of items emitted by upstream (strictly bounded by granted demand).
    Batch(Vec<StreamEnvelope<T, A>>),
    /// Inline notification that upstream filtered an item cleanly (does not consume demand).
    Filtered(A),
    /// Inline notification that upstream failed an item cleanly (does not consume demand).
    FailedItem {
        /// Acknowledgement token of the failed item.
        ack: A,
        /// Diagnostic failure reason.
        reason: String,
    },
    /// Monotonic event-time watermark in milliseconds asserting no earlier non-late events follow.
    Watermark(u64),
    /// Upstream end-of-stream marker; stages drain buffered output and flush before completing.
    Complete,
    /// Downstream grants `count` additional demand items (used by [`ProcessorActor`]).
    Demand(usize),
    /// Downstream or external caller cancels the stage immediately.
    Cancel,
    /// Queries point-in-time [`StageMetrics`] from this stage.
    Metrics(ReplyTo<StageMetrics>),
    /// Internal timer wake flushing a partial batch if `epoch` still matches.
    FlushTimeout {
        /// Target batch key to flush.
        batch_key: u64,
        /// Monotonic batch epoch preventing stale timer flushes.
        epoch: u64,
    },
    /// Internal timer wake retrying deferred reverse `Demand` after a transiently full mailbox.
    DemandRetryTick,
}

/// Abstraction over reverse control channels (`ProducerMsg` or `StageMsg`) so
/// [`ProcessorActor`] and [`BatchSinkActor`] can attach to either a [`ProducerActor`]
/// or another upstream [`ProcessorActor`] interchangeably.
pub trait UpstreamControl: Clone + 'static {
    /// Non-blocking attempt to grant `demand` items upstream.
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>>;

    /// Best-effort non-blocking cancellation sent upstream.
    fn send_cancel(&self);
}

/// Wrapper adapting any `StageChannel<ProducerMsg>` as an [`UpstreamControl`].
pub struct ProducerUpstream<C> {
    channel: C,
}

impl<C: Clone> Clone for ProducerUpstream<C> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
        }
    }
}

impl<C: fmt::Debug> fmt::Debug for ProducerUpstream<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProducerUpstream")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C> ProducerUpstream<C> {
    /// Wraps a [`ProducerActor`] channel as an [`UpstreamControl`].
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self { channel }
    }
}

impl<C: StageChannel<ProducerMsg>> UpstreamControl for ProducerUpstream<C> {
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>> {
        self.channel
            .try_send_stage(ProducerMsg::Demand(demand))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(demand),
                TrySendError::Closed(_) => TrySendError::Closed(demand),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    }

    fn send_cancel(&self) {
        if self.channel.try_send_stage(ProducerMsg::Cancel).is_err() {
            self.channel.stop_stage();
        }
    }
}

/// Wrapper adapting any `StageChannel<StageMsg<T, A>>` (an upstream [`ProcessorActor`])
/// as an [`UpstreamControl`].
pub struct StageUpstream<C, T, A> {
    channel: C,
    _marker: PhantomData<fn(T, A)>,
}

impl<C: Clone, T, A> Clone for StageUpstream<C, T, A> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, T, A> fmt::Debug for StageUpstream<C, T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StageUpstream")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, T, A> StageUpstream<C, T, A> {
    /// Wraps an upstream [`ProcessorActor`] channel as an [`UpstreamControl`].
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, T, A> UpstreamControl for StageUpstream<C, T, A>
where
    C: StageChannel<StageMsg<T, A>>,
    T: 'static,
    A: 'static,
{
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>> {
        self.channel
            .try_send_stage(StageMsg::Demand(demand))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(demand),
                TrySendError::Closed(_) => TrySendError::Closed(demand),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    }

    fn send_cancel(&self) {
        if self.channel.try_send_stage(StageMsg::Cancel).is_err() {
            self.channel.stop_stage();
        }
    }
}

/// Actor adapter driving a [`StageProducer`] strictly in response to downstream demand.
pub struct ProducerActor<P: StageProducer, Down> {
    producer: P,
    downstream: Down,
    config: StageConfig,
    downstream_demand: usize,
    pending_out: VecDeque<StreamEnvelope<P::Item, P::Ack>>,
    pending_watermark: Option<u64>,
    last_emitted_watermark: Option<u64>,
    source_exhausted: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<P: StageProducer, Down> fmt::Debug for ProducerActor<P, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProducerActor")
            .field("downstream_demand", &self.downstream_demand)
            .field("pending_out", &self.pending_out.len())
            .field("completed", &self.completed)
            .field("cancelled", &self.cancelled)
            .finish()
    }
}

impl<P, Down> ProducerActor<P, Down>
where
    P: StageProducer,
    Down: StageChannel<StageMsg<P::Item, P::Ack>>,
{
    /// Creates a new [`ProducerActor`] emitting downstream to `downstream`.
    pub fn new(producer: P, downstream: Down, config: StageConfig) -> Self {
        Self {
            producer,
            downstream,
            config,
            downstream_demand: 0,
            pending_out: VecDeque::new(),
            pending_watermark: None,
            last_emitted_watermark: None,
            source_exhausted: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = self.pending_out.len();
        m.completed = self.completed;
        m
    }

    async fn flush_pending_watermark(&mut self) -> bool {
        if !self.pending_out.is_empty() {
            return true;
        }
        if let Some(wm) = self.pending_watermark.take()
            && self.last_emitted_watermark.is_none_or(|prev| wm > prev)
        {
            if self.downstream.send_stage(StageMsg::Watermark(wm)).await.is_err() {
                self.cancelled = true;
                return false;
            }
            self.last_emitted_watermark = Some(wm);
        }
        true
    }

    async fn emit_pending_if_possible(&mut self) -> bool {
        if !self.pending_out.is_empty() && self.downstream_demand > 0 {
            let take = self.downstream_demand.min(self.pending_out.len());
            let mut batch = Vec::with_capacity(take);
            for _ in 0..take {
                if let Some(item) = self.pending_out.pop_front() {
                    batch.push(item);
                }
            }
            let sent_len = batch.len();
            if self.downstream.send_stage(StageMsg::Batch(batch)).await.is_err() {
                self.cancelled = true;
                return false;
            }
            self.downstream_demand = self.downstream_demand.saturating_sub(sent_len);
            self.metrics.items_out = self.metrics.items_out.saturating_add(sent_len as u64);
        }
        self.flush_pending_watermark().await
    }

    async fn finish_if_drained(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        if self.source_exhausted && self.pending_out.is_empty() && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_PRODUCER_POLL);
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
            return true;
        }
        false
    }

    async fn pump_once(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), P::Error> {
        if self.completed || self.cancelled {
            return Ok(());
        }

        if !self.emit_pending_if_possible().await {
            ctx.stop();
            return Ok(());
        }
        if self.finish_if_drained(ctx).await {
            return Ok(());
        }

        if self.downstream_demand == 0 || self.source_exhausted {
            return Ok(());
        }

        let want = self
            .downstream_demand
            .min(self.config.effective_max_demand());
        match self.producer.produce(want).await? {
            ProduceOutput::Items(items) => {
                if items.is_empty() {
                    ctx.schedule_once_keyed(
                        KEY_PRODUCER_POLL,
                        self.config.effective_poll_interval(),
                        ProducerMsg::PollTick,
                    );
                    return Ok(());
                }
                ctx.cancel_timer_key(KEY_PRODUCER_POLL);
                self.metrics.items_in = self.metrics.items_in.saturating_add(items.len() as u64);
                self.pending_out.extend(items);
                if !self.emit_pending_if_possible().await {
                    ctx.stop();
                    return Ok(());
                }
                if self.downstream_demand > 0 && !self.cancelled {
                    ctx.schedule_once_keyed(
                        KEY_PRODUCER_POLL,
                        Duration::ZERO,
                        ProducerMsg::PollTick,
                    );
                }
            }
            ProduceOutput::ItemsWithWatermark {
                items,
                watermark_ms,
            } => {
                ctx.cancel_timer_key(KEY_PRODUCER_POLL);
                if !items.is_empty() {
                    self.metrics.items_in =
                        self.metrics.items_in.saturating_add(items.len() as u64);
                    self.pending_out.extend(items);
                }
                self.pending_watermark = Some(
                    self.pending_watermark
                        .map_or(watermark_ms, |prev| prev.max(watermark_ms)),
                );
                if !self.emit_pending_if_possible().await {
                    ctx.stop();
                    return Ok(());
                }
                if self.downstream_demand > 0 && !self.cancelled {
                    ctx.schedule_once_keyed(
                        KEY_PRODUCER_POLL,
                        Duration::ZERO,
                        ProducerMsg::PollTick,
                    );
                }
            }
            ProduceOutput::Watermark(watermark_ms) => {
                self.pending_watermark = Some(
                    self.pending_watermark
                        .map_or(watermark_ms, |prev| prev.max(watermark_ms)),
                );
                if !self.flush_pending_watermark().await {
                    ctx.stop();
                    return Ok(());
                }
                ctx.schedule_once_keyed(
                    KEY_PRODUCER_POLL,
                    self.config.effective_poll_interval(),
                    ProducerMsg::PollTick,
                );
            }
            ProduceOutput::Pending => {
                ctx.schedule_once_keyed(
                    KEY_PRODUCER_POLL,
                    self.config.effective_poll_interval(),
                    ProducerMsg::PollTick,
                );
            }
            ProduceOutput::Complete => {
                self.source_exhausted = true;
                let _ = self.finish_if_drained(ctx).await;
            }
        }
        Ok(())
    }
}

impl<P, Down> Actor for ProducerActor<P, Down>
where
    P: StageProducer,
    Down: StageChannel<StageMsg<P::Item, P::Ack>>,
{
    type Msg = ProducerMsg;
    type Error = P::Error;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            ProducerMsg::Demand(count) => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                self.downstream_demand = self.downstream_demand.saturating_add(count);
                self.pump_once(ctx).await?;
            }
            ProducerMsg::NotifyAvailable | ProducerMsg::PollTick => {
                self.pump_once(ctx).await?;
            }
            ProducerMsg::Cancel => {
                self.cancelled = true;
                ctx.cancel_timer_key(KEY_PRODUCER_POLL);
                ctx.stop();
            }
            ProducerMsg::Metrics(reply) => {
                let _ = reply.send(self.snapshot_metrics());
            }
        }
        Ok(())
    }

    async fn on_stop(
        &mut self,
        _reason: &crate::error::ExitReason,
        ctx: &mut ActorContext<Self>,
    ) {
        if !self.completed && !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_PRODUCER_POLL);
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
        }
    }
}

enum ForwardItem<U, A> {
    Emit(StreamEnvelope<U, A>),
    Filtered(A),
    Failed { ack: A, reason: String },
    Watermark(u64),
}

/// Actor adapter driving a [`StageProcessor`] between an [`UpstreamControl`] and a downstream
/// [`StageChannel`], conserving pull demand across filtering (`1 -> 0`) and expansion (`1 -> N`).
pub struct ProcessorActor<Pr: StageProcessor, Up, Down> {
    processor: Pr,
    upstream: Up,
    downstream: Down,
    config: StageConfig,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    out_buffer: VecDeque<ForwardItem<Pr::Out, Pr::Ack>>,
    buffered_emits: usize,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<Pr: StageProcessor, Up, Down> fmt::Debug for ProcessorActor<Pr, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProcessorActor")
            .field("downstream_demand", &self.downstream_demand)
            .field("upstream_inflight", &self.upstream_inflight)
            .field("buffered_emits", &self.buffered_emits)
            .field("completed", &self.completed)
            .field("cancelled", &self.cancelled)
            .finish()
    }
}

impl<Pr, Up, Down> ProcessorActor<Pr, Up, Down>
where
    Pr: StageProcessor,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<Pr::Out, Pr::Ack>>,
{
    /// Creates a new [`ProcessorActor`] bridged between `upstream` and `downstream`.
    pub fn new(processor: Pr, upstream: Up, downstream: Down, config: StageConfig) -> Self {
        Self {
            processor,
            upstream,
            downstream,
            config,
            downstream_demand: 0,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            out_buffer: VecDeque::new(),
            buffered_emits: 0,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = self.buffered_emits;
        m.completed = self.completed;
        m
    }

    fn push_forward(&mut self, item: ForwardItem<Pr::Out, Pr::Ack>) {
        if matches!(item, ForwardItem::Emit(_)) {
            self.buffered_emits = self.buffered_emits.saturating_add(1);
        }
        self.out_buffer.push_back(item);
    }

    fn try_flush_deferred_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        let pending = self.deferred_upstream_demand;
        match self.upstream.try_send_demand(pending) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    StageMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled {
            return;
        }
        if self.buffered_emits >= self.config.max_buffer.max(1) {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let needed = self
            .downstream_demand
            .saturating_sub(self.buffered_emits)
            .min(max_d);
        let total_requested = self.upstream_inflight;
        if total_requested <= min_d && needed > total_requested {
            let ask = needed - total_requested;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut emit_batch: Vec<StreamEnvelope<Pr::Out, Pr::Ack>> = Vec::new();
        while let Some(front) = self.out_buffer.front() {
            match front {
                ForwardItem::Emit(_) => {
                    if self.downstream_demand == 0 {
                        break;
                    }
                    let Some(ForwardItem::Emit(env)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                ForwardItem::Filtered(_)
                | ForwardItem::Failed { .. }
                | ForwardItem::Watermark(_) => {
                    if !emit_batch.is_empty() {
                        let count = emit_batch.len() as u64;
                        let batch = core::mem::take(&mut emit_batch);
                        if self.downstream.send_stage(StageMsg::Batch(batch)).await.is_err() {
                            self.cancel_all(ctx);
                            return false;
                        }
                        self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                    }
                    let msg = match self.out_buffer.pop_front() {
                        Some(ForwardItem::Filtered(ack)) => StageMsg::Filtered(ack),
                        Some(ForwardItem::Failed { ack, reason }) => {
                            StageMsg::FailedItem { ack, reason }
                        }
                        Some(ForwardItem::Watermark(wm)) => StageMsg::Watermark(wm),
                        _ => unreachable!("front checked"),
                    };
                    if self.downstream.send_stage(msg).await.is_err() {
                        self.cancel_all(ctx);
                        return false;
                    }
                }
            }
        }

        if !emit_batch.is_empty() {
            let count = emit_batch.len() as u64;
            if self
                .downstream
                .send_stage(StageMsg::Batch(emit_batch))
                .await
                .is_err()
            {
                self.cancel_all(ctx);
                return false;
            }
            self.metrics.items_out = self.metrics.items_out.saturating_add(count);
        }

        if self.upstream_complete && self.out_buffer.is_empty() && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<Pr, Up, Down> Actor for ProcessorActor<Pr, Up, Down>
where
    Pr: StageProcessor,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<Pr::Out, Pr::Ack>>,
{
    type Msg = StageMsg<Pr::In, Pr::Ack>;
    type Error = Pr::Error;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            StageMsg::Demand(count) => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                self.downstream_demand = self.downstream_demand.saturating_add(count);
                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            StageMsg::Batch(items) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                self.upstream_inflight = self.upstream_inflight.saturating_sub(arrived);
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);

                for item in items {
                    match self.processor.process(item).await? {
                        ProcessOutput::Emit(out) => {
                            self.push_forward(ForwardItem::Emit(out));
                        }
                        ProcessOutput::EmitMany(outs) => {
                            for out in outs {
                                self.push_forward(ForwardItem::Emit(out));
                            }
                        }
                        ProcessOutput::Filter(ack) => {
                            self.metrics.items_filtered =
                                self.metrics.items_filtered.saturating_add(1);
                            self.push_forward(ForwardItem::Filtered(ack));
                        }
                        ProcessOutput::Fail { ack, reason } => {
                            self.metrics.items_failed =
                                self.metrics.items_failed.saturating_add(1);
                            self.push_forward(ForwardItem::Failed { ack, reason });
                        }
                        ProcessOutput::EmitAndComplete(outs) => {
                            for out in outs {
                                self.push_forward(ForwardItem::Emit(out));
                            }
                            if !self.upstream_complete {
                                self.upstream_complete = true;
                                ctx.cancel_timer_key(KEY_DEMAND_RETRY);
                                self.upstream.send_cancel();
                            }
                            break;
                        }
                    }
                }

                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            StageMsg::Filtered(ack) => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.push_forward(ForwardItem::Filtered(ack));
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            StageMsg::FailedItem { ack, reason } => {
                if !self.cancelled {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.push_forward(ForwardItem::Failed { ack, reason });
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            StageMsg::Watermark(wm) => {
                if !self.cancelled {
                    self.push_forward(ForwardItem::Watermark(wm));
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            StageMsg::Complete => {
                if !self.upstream_complete {
                    self.upstream_complete = true;
                    let trailing = self.processor.on_complete().await?;
                    for out in trailing {
                        self.push_forward(ForwardItem::Emit(out));
                    }
                }
                let _ = self.drain_downstream(ctx).await;
            }
            StageMsg::Cancel => {
                self.cancel_all(ctx);
            }
            StageMsg::Metrics(reply) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            StageMsg::DemandRetryTick => {
                self.try_flush_deferred_demand(ctx);
            }
            StageMsg::FlushTimeout { .. } => {}
        }
        Ok(())
    }

    async fn on_stop(
        &mut self,
        _reason: &crate::error::ExitReason,
        ctx: &mut ActorContext<Self>,
    ) {
        if !self.completed && !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
        }
    }
}

struct PendingBatch<T, A> {
    items: Vec<T>,
    acks: Vec<A>,
    epoch: u64,
}

impl<T, A> PendingBatch<T, A> {
    fn new(capacity: usize, epoch: u64) -> Self {
        Self {
            items: Vec::with_capacity(capacity),
            acks: Vec::with_capacity(capacity),
            epoch,
        }
    }
}

enum CompleteNotifier {
    Local(LocalReplyTo<Result<StageMetrics, String>>),
    Shared(ReplyTo<Result<StageMetrics, String>>),
}

impl CompleteNotifier {
    fn send(self, value: Result<StageMetrics, String>) {
        match self {
            Self::Local(reply) => {
                let _ = reply.send(value);
            }
            Self::Shared(reply) => {
                let _ = reply.send(value);
            }
        }
    }
}

/// Terminal actor stage pulling bounded batches from upstream, flushing on
/// `max_batch_size` / `max_batch_timeout` / `Complete`, and invoking [`BatchAcknowledger`]
/// strictly after commit.
pub struct BatchSinkActor<S: StageBatchSink, A, Ack, Up> {
    sink: S,
    acknowledger: Ack,
    upstream: Up,
    config: BatchConfig,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    batches: BTreeMap<u64, PendingBatch<S::Item, A>>,
    next_batch_epoch: u64,
    buffered_total: usize,
    deferred_filtered: Vec<A>,
    deferred_failed: Vec<(A, String)>,
    on_complete: Option<CompleteNotifier>,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<S: StageBatchSink, A, Ack, Up> fmt::Debug for BatchSinkActor<S, A, Ack, Up> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchSinkActor")
            .field("upstream_inflight", &self.upstream_inflight)
            .field("buffered_total", &self.buffered_total)
            .field("open_batch_keys", &self.batches.len())
            .field("completed", &self.completed)
            .field("cancelled", &self.cancelled)
            .finish()
    }
}

impl<S, A, Ack, Up> BatchSinkActor<S, A, Ack, Up>
where
    S: StageBatchSink,
    A: 'static,
    Ack: BatchAcknowledger<A>,
    Up: UpstreamControl,
{
    /// Creates a new [`BatchSinkActor`] pulling from `upstream` with optional completion notifier.
    pub fn new(
        sink: S,
        acknowledger: Ack,
        upstream: Up,
        config: BatchConfig,
        on_complete: Option<ReplyTo<Result<StageMetrics, String>>>,
    ) -> Self {
        Self {
            sink,
            acknowledger,
            upstream,
            config,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            batches: BTreeMap::new(),
            next_batch_epoch: 1,
            buffered_total: 0,
            deferred_filtered: Vec::new(),
            deferred_failed: Vec::new(),
            on_complete: on_complete.map(CompleteNotifier::Shared),
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    /// Attaches a `#![no_std]` zero-atomic [`LocalReplyTo`] completion notifier to this sink.
    #[must_use]
    pub fn with_local_complete(
        mut self,
        reply: LocalReplyTo<Result<StageMetrics, String>>,
    ) -> Self {
        self.on_complete = Some(CompleteNotifier::Local(reply));
        self
    }

    fn flush_timer_key(batch_key: u64) -> String {
        format!("{KEY_BATCH_FLUSH_PREFIX}:{batch_key}")
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.upstream_inflight;
        m.buffered_items = self.buffered_total;
        m.completed = self.completed;
        m
    }

    fn try_flush_deferred_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.completed || self.cancelled {
            return;
        }
        let pending = self.deferred_upstream_demand;
        match self.upstream.try_send_demand(pending) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_DEMAND_RETRY,
                    self.config.stage.effective_retry_interval(),
                    StageMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            }
        }
    }

    #[inline]
    fn effective_max_demand(&self) -> usize {
        self.config
            .stage
            .effective_max_demand()
            .max(self.config.effective_batch_size())
    }

    #[inline]
    fn effective_min_demand(&self) -> usize {
        let max_d = self.effective_max_demand();
        self.config.stage.min_demand.min(max_d.saturating_sub(1))
    }

    fn replenish_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.completed || self.cancelled {
            return;
        }
        let max_d = self.effective_max_demand();
        let min_d = self.effective_min_demand();
        let uncommitted = self.upstream_inflight.saturating_add(self.buffered_total);
        if self.upstream_inflight <= min_d && uncommitted < max_d {
            let ask = max_d - uncommitted;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn flush_deferred_non_batch_acks(&mut self) {
        if !self.deferred_failed.is_empty() {
            let failed = core::mem::take(&mut self.deferred_failed);
            let n = failed.len() as u64;
            self.acknowledger.on_nack(failed).await;
            self.metrics.nacked_items = self.metrics.nacked_items.saturating_add(n);
        }
        if self.batches.is_empty() && !self.deferred_filtered.is_empty() {
            let filtered = core::mem::take(&mut self.deferred_filtered);
            let n = filtered.len() as u64;
            let entries = filtered
                .into_iter()
                .map(|ack| (ack, AckStatus::Filtered))
                .collect();
            self.acknowledger.on_ack(entries).await;
            self.metrics.acked_items = self.metrics.acked_items.saturating_add(n);
        }
    }

    async fn flush_key(
        &mut self,
        batch_key: u64,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), S::Error> {
        let Some(batch) = self.batches.remove(&batch_key) else {
            return Ok(());
        };
        ctx.cancel_timer_key(&Self::flush_timer_key(batch_key));

        let count = batch.items.len();
        if count == 0 {
            return Ok(());
        }
        self.buffered_total = self.buffered_total.saturating_sub(count);

        match self.sink.flush_batch(batch_key, batch.items).await {
            Ok(()) => {
                self.metrics.batches_flushed = self.metrics.batches_flushed.saturating_add(1);
                self.metrics.items_out = self.metrics.items_out.saturating_add(count as u64);

                let mut ack_entries: Vec<(A, AckStatus)> = batch
                    .acks
                    .into_iter()
                    .map(|ack| (ack, AckStatus::Committed))
                    .collect();
                if self.batches.is_empty() && !self.deferred_filtered.is_empty() {
                    let filtered = core::mem::take(&mut self.deferred_filtered);
                    ack_entries.extend(filtered.into_iter().map(|ack| (ack, AckStatus::Filtered)));
                }
                let ack_count = ack_entries.len() as u64;
                self.acknowledger.on_ack(ack_entries).await;
                self.metrics.acked_items = self.metrics.acked_items.saturating_add(ack_count);
                if !self.deferred_failed.is_empty() {
                    let failed = core::mem::take(&mut self.deferred_failed);
                    let n = failed.len() as u64;
                    self.acknowledger.on_nack(failed).await;
                    self.metrics.nacked_items = self.metrics.nacked_items.saturating_add(n);
                }
                Ok(())
            }
            Err(err) => {
                let reason = format!("{err}");
                self.metrics.batches_failed = self.metrics.batches_failed.saturating_add(1);
                self.metrics.items_failed =
                    self.metrics.items_failed.saturating_add(count as u64);
                let mut nacks: Vec<(A, String)> = batch
                    .acks
                    .into_iter()
                    .map(|ack| (ack, reason.clone()))
                    .collect();
                if !self.deferred_failed.is_empty() {
                    nacks.append(&mut self.deferred_failed);
                }
                let n = nacks.len() as u64;
                self.acknowledger.on_nack(nacks).await;
                self.metrics.nacked_items = self.metrics.nacked_items.saturating_add(n);

                match self.config.error_policy {
                    BatchErrorPolicy::ContinueAndNack => Ok(()),
                    BatchErrorPolicy::FailStage => {
                        self.cancelled = true;
                        ctx.cancel_timer_key(KEY_DEMAND_RETRY);
                        self.upstream.send_cancel();
                        if let Some(reply) = self.on_complete.take() {
                            reply.send(Err(reason));
                        }
                        Err(err)
                    }
                }
            }
        }
    }

    async fn flush_all(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), S::Error> {
        let keys: Vec<u64> = self.batches.keys().copied().collect();
        for key in keys {
            self.flush_key(key, ctx).await?;
        }
        self.flush_deferred_non_batch_acks().await;
        Ok(())
    }
}

impl<S, A, Ack, Up> Actor for BatchSinkActor<S, A, Ack, Up>
where
    S: StageBatchSink,
    A: 'static,
    Ack: BatchAcknowledger<A>,
    Up: UpstreamControl,
{
    type Msg = StageMsg<S::Item, A>;
    type Error = S::Error;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
        self.replenish_demand(ctx);
        Ok(())
    }

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            StageMsg::Batch(items) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                self.upstream_inflight = self.upstream_inflight.saturating_sub(arrived);
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);

                let max_batch = self.config.effective_batch_size();
                let flush_timeout = self.config.max_batch_timeout;

                for env in items {
                    let key = env.batch_key;
                    let is_new = !self.batches.contains_key(&key);
                    let epoch = if is_new {
                        let e = self.next_batch_epoch;
                        self.next_batch_epoch = self.next_batch_epoch.wrapping_add(1).max(1);
                        self.batches
                            .insert(key, PendingBatch::new(max_batch.min(64), e));
                        if !flush_timeout.is_zero() {
                            ctx.schedule_once_keyed(
                                Self::flush_timer_key(key),
                                flush_timeout,
                                StageMsg::FlushTimeout {
                                    batch_key: key,
                                    epoch: e,
                                },
                            );
                        }
                        e
                    } else {
                        self.batches[&key].epoch
                    };
                    let _ = epoch;

                    if let Some(batch) = self.batches.get_mut(&key) {
                        batch.items.push(env.payload);
                        batch.acks.push(env.ack);
                        self.buffered_total = self.buffered_total.saturating_add(1);
                        if batch.items.len() >= max_batch {
                            self.flush_key(key, ctx).await?;
                        }
                    }
                }

                if flush_timeout.is_zero()
                    && self.upstream_inflight == 0
                    && self.buffered_total >= self.effective_max_demand()
                    && let Some((&largest_key, _)) =
                        self.batches.iter().max_by_key(|(_, b)| b.items.len())
                {
                    self.flush_key(largest_key, ctx).await?;
                }

                self.replenish_demand(ctx);
            }
            StageMsg::Filtered(ack) => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.deferred_filtered.push(ack);
                    self.flush_deferred_non_batch_acks().await;
                }
            }
            StageMsg::FailedItem { ack, reason } => {
                if !self.cancelled {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.deferred_failed.push((ack, reason));
                    self.flush_deferred_non_batch_acks().await;
                }
            }
            StageMsg::FlushTimeout { batch_key, epoch } => {
                if !self.cancelled
                    && self
                        .batches
                        .get(&batch_key)
                        .is_some_and(|b| b.epoch == epoch && !b.items.is_empty())
                {
                    self.flush_key(batch_key, ctx).await?;
                    self.replenish_demand(ctx);
                }
            }
            StageMsg::Complete => {
                if !self.completed && !self.cancelled {
                    self.flush_all(ctx).await?;
                    self.completed = true;
                    ctx.cancel_timer_key(KEY_DEMAND_RETRY);
                    let snap = self.snapshot_metrics();
                    if let Some(reply) = self.on_complete.take() {
                        reply.send(Ok(snap));
                    }
                    ctx.stop();
                }
            }
            StageMsg::Cancel => {
                if !self.cancelled {
                    self.cancelled = true;
                    ctx.cancel_timer_key(KEY_DEMAND_RETRY);
                    self.upstream.send_cancel();
                    if let Some(reply) = self.on_complete.take() {
                        reply.send(Err(String::from("pipeline cancelled")));
                    }
                    ctx.stop();
                }
            }
            StageMsg::Metrics(reply) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            StageMsg::DemandRetryTick => {
                self.try_flush_deferred_demand(ctx);
            }
            StageMsg::Demand(_) | StageMsg::Watermark(_) => {}
        }
        Ok(())
    }

    async fn on_stop(
        &mut self,
        _reason: &crate::error::ExitReason,
        ctx: &mut ActorContext<Self>,
    ) {
        if !self.completed && !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_DEMAND_RETRY);
            self.upstream.send_cancel();
            if let Some(reply) = self.on_complete.take() {
                reply.send(Err(String::from("pipeline stopped before completion")));
            }
        }
    }
}

type LocalMetricsFn = Rc<dyn Fn(ReplyTo<StageMetrics>) -> Result<(), TrySendError<()>>>;

/// Handle controlling a zero-atomic shard-local demand-driven streaming pipeline
/// (`Producer -> [Processor] -> BatchSink`).
pub struct LocalPipelineHandle {
    producer: LocalRef<ProducerMsg>,
    processor_metrics: Option<LocalMetricsFn>,
    sink_metrics: LocalMetricsFn,
    cancel_sink: Rc<dyn Fn()>,
    complete_rx: Option<LocalOneshotFuture<Result<StageMetrics, String>>>,
}

impl fmt::Debug for LocalPipelineHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalPipelineHandle")
            .field("producer_id", &self.producer.id())
            .field("has_processor", &self.processor_metrics.is_some())
            .finish()
    }
}

impl LocalPipelineHandle {
    /// Constructs a [`LocalPipelineHandle`] from pre-wired stage handles and completion receiver.
    pub fn from_parts(
        producer: LocalRef<ProducerMsg>,
        processor_metrics: Option<LocalMetricsFn>,
        sink_metrics: LocalMetricsFn,
        cancel_sink: Rc<dyn Fn()>,
        complete_rx: LocalOneshotFuture<Result<StageMetrics, String>>,
    ) -> Self {
        Self {
            producer,
            processor_metrics,
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        }
    }

    /// Returns the underlying [`LocalRef<ProducerMsg>`] for direct control signals.
    #[inline]
    pub const fn producer_ref(&self) -> &LocalRef<ProducerMsg> {
        &self.producer
    }

    /// Wakes a [`ProduceOutput::Pending`] producer immediately without waiting for `poll_interval`.
    #[inline]
    pub fn notify_available(&self) {
        let _ = self.producer.try_tell(ProducerMsg::NotifyAvailable);
    }

    /// Requests graceful downstream-to-upstream cancellation of all stages in this pipeline.
    #[inline]
    pub fn cancel(&self) {
        (self.cancel_sink)();
    }

    #[inline]
    pub(crate) fn cancel_callback(&self) -> Rc<dyn Fn()> {
        Rc::clone(&self.cancel_sink)
    }

    /// Takes the completion future resolving once the pipeline finishes draining and flushing
    /// (returns `None` if already taken).
    pub fn take_completion(
        &mut self,
    ) -> Option<LocalOneshotFuture<Result<StageMetrics, String>>> {
        self.complete_rx.take()
    }

    /// Awaits end-of-stream completion (or cancellation/failure), returning the sink's final [`StageMetrics`].
    pub async fn wait_complete(&mut self) -> Result<Result<StageMetrics, String>, crate::error::AskError> {
        match self.complete_rx.take() {
            Some(rx) => rx.await,
            None => Err(crate::error::AskError::Closed),
        }
    }

    /// Requests live [`StageMetrics`] from the processor stage using an explicit [`ReplyTo`] token
    /// (works in pure `#![no_std]`; returns `false` if this is a 2-stage pipeline or closed).
    pub fn request_processor_metrics(&self, reply: ReplyTo<StageMetrics>) -> bool {
        self.processor_metrics
            .as_ref()
            .is_some_and(|f| f(reply).is_ok())
    }

    /// Requests live [`StageMetrics`] from the sink stage using an explicit [`ReplyTo`] token
    /// (works in pure `#![no_std]`; returns `false` if closed).
    pub fn request_sink_metrics(&self, reply: ReplyTo<StageMetrics>) -> bool {
        (self.sink_metrics)(reply).is_ok()
    }

    /// Queries live [`StageMetrics`] from the producer stage.
    #[cfg(feature = "std")]
    pub async fn producer_metrics(&self) -> Result<StageMetrics, crate::error::AskError> {
        self.producer.ask(ProducerMsg::Metrics).await
    }

    /// Queries live [`StageMetrics`] from the processor stage (`None` for 2-stage pipelines).
    #[cfg(feature = "std")]
    pub async fn processor_metrics(&self) -> Option<Result<StageMetrics, crate::error::AskError>> {
        let f = self.processor_metrics.as_ref()?;
        let (reply, rx) = ReplyTo::channel();
        if f(reply).is_err() {
            return Some(Err(crate::error::AskError::Closed));
        }
        Some(rx.await)
    }

    /// Queries live [`StageMetrics`] from the batch sink stage.
    #[cfg(feature = "std")]
    pub async fn sink_metrics(&self) -> Result<StageMetrics, crate::error::AskError> {
        let (reply, rx) = ReplyTo::channel();
        if (self.sink_metrics)(reply).is_err() {
            return Err(crate::error::AskError::Closed);
        }
        rx.await
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_local_stage<A, R, B>(
    actor: A,
    actor_id: crate::id::ActorId,
    tx: crate::mailbox::LocalMailboxTx<A::Msg>,
    rx: crate::mailbox::LocalMailboxRx<A::Msg>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    id_gen: Rc<ActorIdGenerator>,
) where
    A: Actor,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let addr = LocalRef::new(tx.clone());
    let sig_tx: SignalSender = Rc::new(move |sig| {
        let _ = tx.send_system(sig);
    });
    let mut opt = Some(actor);
    runtime.spawn_local({
        let runtime = runtime.clone();
        async move {
            let _ = run_actor(
                actor_id,
                move || opt.take().expect("pipeline stage spawns once"),
                rx,
                sig_tx,
                Some(addr),
                config,
                runtime,
                boundary,
                RunnerHooks {
                    on_passivate: None,
                    on_exit: None,
                    id_gen: Some(id_gen),
                    services: None,
                },
            )
            .await;
        }
    });
}

/// Spawns a zero-atomic 2-stage demand-driven pipeline (`Producer -> BatchSink`) on any
/// [`ActorRuntime`] (such as `SimRuntime` for deterministic simulation testing).
#[allow(clippy::too_many_arguments)]
pub fn spawn_local_pipeline_2<P, S, Ack, R, B>(
    runtime: R,
    boundary: B,
    id_gen: Rc<ActorIdGenerator>,
    producer: P,
    sink: S,
    acknowledger: Ack,
    producer_config: StageConfig,
    batch_config: BatchConfig,
) -> LocalPipelineHandle
where
    P: StageProducer,
    S: StageBatchSink<Item = P::Item>,
    Ack: BatchAcknowledger<P::Ack>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let mb_cap = batch_config
        .stage
        .effective_max_demand()
        .max(batch_config.effective_batch_size())
        .max(32);
    let actor_cfg = ActorConfig::default().with_mailbox(MailboxConfig::bounded(mb_cap));

    let prod_id = id_gen.next_id();
    let (prod_tx, prod_rx) = local_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
    let prod_ref = LocalRef::new(prod_tx.clone());

    let sink_id = id_gen.next_id();
    let (sink_tx, sink_rx) =
        local_mailbox::<StageMsg<P::Item, P::Ack>>(sink_id, actor_cfg.mailbox);
    let sink_ref = LocalRef::new(sink_tx.clone());

    let (complete_tx, complete_rx) = LocalReplyTo::channel();

    let prod_actor = ProducerActor::new(producer, sink_ref.clone(), producer_config);
    let sink_actor = BatchSinkActor::new(
        sink,
        acknowledger,
        ProducerUpstream::new(prod_ref.clone()),
        batch_config,
        None,
    )
    .with_local_complete(complete_tx);

    spawn_local_stage(
        prod_actor,
        prod_id,
        prod_tx,
        prod_rx,
        actor_cfg,
        runtime.clone(),
        boundary.clone(),
        Rc::clone(&id_gen),
    );
    spawn_local_stage(
        sink_actor,
        sink_id,
        sink_tx,
        sink_rx,
        actor_cfg,
        runtime,
        boundary,
        id_gen,
    );

    let sink_for_metrics = sink_ref.clone();
    let sink_metrics: LocalMetricsFn = Rc::new(move |reply| {
        sink_for_metrics
            .try_tell(StageMsg::Metrics(reply))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(()),
                TrySendError::Closed(_) => TrySendError::Closed(()),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    });
    let cancel_sink: Rc<dyn Fn()> = Rc::new(move || {
        if sink_ref.try_tell(StageMsg::Cancel).is_err() {
            let _ = sink_ref.stop();
        }
    });

    LocalPipelineHandle::from_parts(prod_ref, None, sink_metrics, cancel_sink, complete_rx)
}

/// Spawns a zero-atomic 3-stage demand-driven pipeline (`Producer -> Processor -> BatchSink`)
/// on any [`ActorRuntime`] (such as `SimRuntime` for deterministic simulation testing).
#[allow(clippy::too_many_arguments)]
pub fn spawn_local_pipeline_3<P, Pr, S, Ack, R, B>(
    runtime: R,
    boundary: B,
    id_gen: Rc<ActorIdGenerator>,
    producer: P,
    processor: Pr,
    sink: S,
    acknowledger: Ack,
    producer_config: StageConfig,
    processor_config: StageConfig,
    batch_config: BatchConfig,
) -> LocalPipelineHandle
where
    P: StageProducer,
    Pr: StageProcessor<In = P::Item, Ack = P::Ack>,
    S: StageBatchSink<Item = Pr::Out>,
    Ack: BatchAcknowledger<P::Ack>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let mb_cap = batch_config
        .stage
        .effective_max_demand()
        .max(processor_config.effective_max_demand())
        .max(batch_config.effective_batch_size())
        .max(32);
    let actor_cfg = ActorConfig::default().with_mailbox(MailboxConfig::bounded(mb_cap));

    let prod_id = id_gen.next_id();
    let (prod_tx, prod_rx) = local_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
    let prod_ref = LocalRef::new(prod_tx.clone());

    let proc_id = id_gen.next_id();
    let (proc_tx, proc_rx) =
        local_mailbox::<StageMsg<P::Item, P::Ack>>(proc_id, actor_cfg.mailbox);
    let proc_ref = LocalRef::new(proc_tx.clone());

    let sink_id = id_gen.next_id();
    let (sink_tx, sink_rx) =
        local_mailbox::<StageMsg<Pr::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
    let sink_ref = LocalRef::new(sink_tx.clone());

    let (complete_tx, complete_rx) = LocalReplyTo::channel();

    let prod_actor = ProducerActor::new(producer, proc_ref.clone(), producer_config);
    let proc_actor = ProcessorActor::new(
        processor,
        ProducerUpstream::new(prod_ref.clone()),
        sink_ref.clone(),
        processor_config,
    );
    let sink_actor = BatchSinkActor::new(
        sink,
        acknowledger,
        StageUpstream::new(proc_ref.clone()),
        batch_config,
        None,
    )
    .with_local_complete(complete_tx);

    spawn_local_stage(
        prod_actor,
        prod_id,
        prod_tx,
        prod_rx,
        actor_cfg,
        runtime.clone(),
        boundary.clone(),
        Rc::clone(&id_gen),
    );
    spawn_local_stage(
        proc_actor,
        proc_id,
        proc_tx,
        proc_rx,
        actor_cfg,
        runtime.clone(),
        boundary.clone(),
        Rc::clone(&id_gen),
    );
    spawn_local_stage(
        sink_actor,
        sink_id,
        sink_tx,
        sink_rx,
        actor_cfg,
        runtime,
        boundary,
        id_gen,
    );

    let proc_for_metrics = proc_ref;
    let processor_metrics: LocalMetricsFn = Rc::new(move |reply| {
        proc_for_metrics
            .try_tell(StageMsg::Metrics(reply))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(()),
                TrySendError::Closed(_) => TrySendError::Closed(()),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    });
    let sink_for_metrics = sink_ref.clone();
    let sink_metrics: LocalMetricsFn = Rc::new(move |reply| {
        sink_for_metrics
            .try_tell(StageMsg::Metrics(reply))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(()),
                TrySendError::Closed(_) => TrySendError::Closed(()),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    });
    let cancel_sink: Rc<dyn Fn()> = Rc::new(move || {
        if sink_ref.try_tell(StageMsg::Cancel).is_err() {
            let _ = sink_ref.stop();
        }
    });

    LocalPipelineHandle::from_parts(
        prod_ref,
        Some(processor_metrics),
        sink_metrics,
        cancel_sink,
        complete_rx,
    )
}
