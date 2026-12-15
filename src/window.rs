//! Event-time watermarks and incremental windowing (`#![no_std]`) for streaming pipelines.
//!
//! Provides Flink / Apache Beam style event-time processing directly on top of
//! [`crate::stream`] and [`crate::stream_graph`]:
//!
//! - [`WindowAssigner`]: Fixed [`Tumbling`](WindowAssigner::Tumbling), overlapping
//!   [`Sliding`](WindowAssigner::Sliding) (bounded against hostile slide ratios), and
//!   per-key merging [`Session`](WindowAssigner::Session) windows.
//! - [`WatermarkStrategy`]: Automatic [`BoundedOutOfOrderness`](WatermarkStrategy::BoundedOutOfOrderness)
//!   extraction from [`StreamEnvelope::event_time_ms`] or [`UpstreamOnly`](WatermarkStrategy::UpstreamOnly)
//!   alignment downstream of [`crate::MergeActor`].
//! - [`WindowAggregator`]: Incremental O(1)-state aggregation with `add` / `merge` / `result`
//!   so session merges and allowed-lateness re-firings never retain raw event buffers.
//! - [`EventTimeWindowActor`]: Pull-backpressured windowing stage supporting `allowed_lateness_ms`
//!   re-firings, bounded active-window memory caps, deterministic `(end_ms, start_ms, key)` firing
//!   order, clean EOF drain (`Watermark(u64::MAX)`), and late-event side-output routing
//!   (`with_side_output`).

use alloc::{
    collections::{BTreeMap, VecDeque},
    vec::Vec,
};
use core::fmt;

use crate::{
    actor::{Actor, ActorContext},
    error::{ExitReason, SendError, TrySendError},
    stream::{
        StageChannel, StageConfig, StageMetrics, StageMsg, StreamEnvelope, UpstreamControl,
    },
};

/// Default upper cap on concurrently open `(key, window)` accumulators per shard.
pub const DEFAULT_MAX_ACTIVE_WINDOWS: usize = 65_536;

/// Upper bound on overlapping sliding windows assigned to a single event (prevents OOM on
/// hostile `size_ms / slide_ms` configurations).
pub const MAX_SLIDING_WINDOWS_PER_ITEM: usize = 1_024;

const KEY_WINDOW_DEMAND_RETRY: &str = "stream.window.demand_retry";

/// Half-open event-time interval `[start_ms, end_ms)` in milliseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WindowBounds {
    /// Inclusive window start timestamp in milliseconds.
    pub start_ms: u64,
    /// Exclusive window end timestamp in milliseconds (fires when `watermark_ms >= end_ms`).
    pub end_ms: u64,
}

impl WindowBounds {
    /// Constructs a `[start_ms, end_ms)` [`WindowBounds`].
    #[inline]
    pub const fn new(start_ms: u64, end_ms: u64) -> Self {
        Self { start_ms, end_ms }
    }

    /// Returns `true` if `self` and `other` overlap or touch at their boundaries.
    #[inline]
    pub const fn overlaps_or_touches(self, other: Self) -> bool {
        self.start_ms <= other.end_ms && other.start_ms <= self.end_ms
    }

    /// Returns the smallest interval covering both `self` and `other`.
    #[inline]
    pub fn union(self, other: Self) -> Self {
        Self {
            start_ms: self.start_ms.min(other.start_ms),
            end_ms: self.end_ms.max(other.end_ms),
        }
    }
}

impl fmt::Display for WindowBounds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}, {})", self.start_ms, self.end_ms)
    }
}

/// Strategy assigning event timestamps into event-time windows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowAssigner {
    /// Fixed disjoint windows of `size_ms` milliseconds: `[k * size, (k + 1) * size)`.
    Tumbling {
        /// Window length in milliseconds (clamped `>= 1`).
        size_ms: u64,
    },
    /// Fixed overlapping windows of length `size_ms` advancing every `slide_ms` milliseconds.
    Sliding {
        /// Window length in milliseconds (clamped `>= 1`).
        size_ms: u64,
        /// Slide step in milliseconds (clamped `>= 1`).
        slide_ms: u64,
    },
    /// Per-key dynamic inactivity-gap session windows merging overlapping/touching sessions.
    Session {
        /// Inactivity gap in milliseconds after the last event before closing a session (`>= 1`).
        gap_ms: u64,
    },
}

impl WindowAssigner {
    /// Assigns `ts_ms` to deterministic ascending [`WindowBounds`] for tumbling or sliding modes
    /// (for [`Self::Session`], returns the single initial candidate `[ts_ms, ts_ms + gap_ms)`).
    pub fn assign(&self, ts_ms: u64) -> Vec<WindowBounds> {
        match *self {
            Self::Tumbling { size_ms } => {
                let size = size_ms.max(1);
                let start = (ts_ms / size).saturating_mul(size);
                let end = start.saturating_add(size);
                alloc::vec![WindowBounds::new(start, end)]
            }
            Self::Sliding { size_ms, slide_ms } => {
                let size = size_ms.max(1);
                let slide = slide_ms.max(1);
                let last_start = (ts_ms / slide).saturating_mul(slide);
                let mut windows = Vec::new();
                let mut start = last_start;
                loop {
                    let end = start.saturating_add(size);
                    if end <= ts_ms {
                        break;
                    }
                    windows.push(WindowBounds::new(start, end));
                    if windows.len() >= MAX_SLIDING_WINDOWS_PER_ITEM || start < slide {
                        break;
                    }
                    start -= slide;
                }
                windows.reverse();
                windows
            }
            Self::Session { gap_ms } => {
                let gap = gap_ms.max(1);
                alloc::vec![WindowBounds::new(ts_ms, ts_ms.saturating_add(gap))]
            }
        }
    }
}

/// Strategy governing how [`EventTimeWindowActor`] advances its event-time watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatermarkStrategy {
    /// Tracks `max_seen_event_time_ms.saturating_sub(max_out_of_orderness_ms)` from incoming
    /// items while also honoring any higher explicit upstream `StageMsg::Watermark`.
    BoundedOutOfOrderness {
        /// Allowed out-of-orderness slack in milliseconds before closing windows.
        max_out_of_orderness_ms: u64,
    },
    /// Advances watermark strictly from explicit upstream `StageMsg::Watermark` markers
    /// (recommended downstream of [`crate::MergeActor`] multi-branch watermark alignment).
    UpstreamOnly,
}

impl Default for WatermarkStrategy {
    fn default() -> Self {
        Self::BoundedOutOfOrderness {
            max_out_of_orderness_ms: 0,
        }
    }
}

/// Configuration for [`EventTimeWindowActor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowConfig {
    /// Windowing semantics (`Tumbling`, `Sliding`, or merging `Session`).
    pub assigner: WindowAssigner,
    /// Watermark advancement strategy.
    pub watermark: WatermarkStrategy,
    /// Grace window in milliseconds after `window.end_ms` during which late events still
    /// update the window and trigger an updated firing (`is_late_firing = true`).
    pub allowed_lateness_ms: u64,
    /// Maximum concurrently tracked `(key, window)` accumulators before dropping excess entries.
    pub max_active_windows: usize,
    /// Pull-demand window and retry timings.
    pub stage: StageConfig,
}

impl WindowConfig {
    /// Creates a [`WindowConfig`] with the given [`WindowAssigner`] and default settings.
    pub fn new(assigner: WindowAssigner) -> Self {
        Self {
            assigner,
            watermark: WatermarkStrategy::default(),
            allowed_lateness_ms: 0,
            max_active_windows: DEFAULT_MAX_ACTIVE_WINDOWS,
            stage: StageConfig::default(),
        }
    }

    /// Sets the [`WatermarkStrategy`].
    #[must_use]
    pub const fn with_watermark(mut self, watermark: WatermarkStrategy) -> Self {
        self.watermark = watermark;
        self
    }

    /// Sets `allowed_lateness_ms` for late-event window updates before GC / side-output.
    #[must_use]
    pub const fn with_allowed_lateness_ms(mut self, ms: u64) -> Self {
        self.allowed_lateness_ms = ms;
        self
    }

    /// Caps the maximum number of concurrently active `(key, window)` states.
    #[must_use]
    pub fn with_max_active_windows(mut self, cap: usize) -> Self {
        self.max_active_windows = cap.max(1);
        self
    }

    /// Sets pull-demand watermarks (`max_demand`, `min_demand`).
    #[must_use]
    pub fn with_demand(mut self, max_demand: usize, min_demand: usize) -> Self {
        self.stage = self.stage.with_demand(max_demand, min_demand);
        self
    }
}

/// Incremental per-key window aggregation trait (Flink `AggregateFunction` analogue).
///
/// Maintains O(1) memory per `(Key, WindowBounds)` and supports session window merging and
/// allowed-lateness re-firings without cloning accumulators or storing raw event lists.
pub trait WindowAggregator: 'static {
    /// Input event payload type.
    type Item: 'static;
    /// Grouping key type.
    type Key: Ord + Clone + 'static;
    /// Incremental accumulator state stored per active `(Key, WindowBounds)`.
    type Acc: 'static;
    /// Output aggregate type emitted inside [`WindowedOutput`].
    type Out: 'static;

    /// Extracts the partition/grouping key from `item`.
    fn key_of(&self, item: &Self::Item) -> Self::Key;

    /// Creates an empty initial accumulator for a new window.
    fn create_accumulator(&self) -> Self::Acc;

    /// Incorporates one event into `acc`.
    fn add(&self, acc: &mut Self::Acc, item: &Self::Item);

    /// Merges `other` into `acc` when two overlapping session windows coalesce.
    fn merge(&self, acc: &mut Self::Acc, other: Self::Acc);

    /// Projects the current aggregate output for `(key, window)` without consuming `acc`.
    fn result(&self, key: &Self::Key, window: WindowBounds, acc: &Self::Acc) -> Self::Out;
}

/// Emitted aggregate result for one closed (or late-updated) event-time window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowedOutput<K, Out> {
    /// Grouping key of this window.
    pub key: K,
    /// Event-time interval `[start_ms, end_ms)` of this window.
    pub window: WindowBounds,
    /// Aggregated window result.
    pub value: Out,
    /// `false` on the initial watermark firing; `true` on allowed-lateness update firings.
    pub is_late_firing: bool,
}

/// Zero-sized no-op [`StageChannel`] used as the default side-output channel when late
/// events are dropped rather than routed to a side-output sink.
#[derive(Clone, Copy, Debug, Default)]
pub struct DropChannel;

impl<M: 'static> StageChannel<M> for DropChannel {
    #[inline]
    async fn send_stage(&self, _msg: M) -> Result<(), SendError<M>> {
        Ok(())
    }

    #[inline]
    fn try_send_stage(&self, _msg: M) -> Result<(), TrySendError<M>> {
        Ok(())
    }

    #[inline]
    fn stop_stage(&self) {}
}

struct WindowSlot<Acc> {
    acc: Acc,
    fired: bool,
}

enum WindowOutItem<K, Out> {
    Emit(StreamEnvelope<WindowedOutput<K, Out>, ()>),
    Watermark(u64),
}

/// Pull-backpressured event-time windowing stage supporting tumbling, sliding, and merging
/// session windows, bounded-out-of-orderness watermarks, allowed lateness, and late-event
/// side-output routing.
pub struct EventTimeWindowActor<Agg: WindowAggregator, A, Up, Down, SideDown = DropChannel> {
    aggregator: Agg,
    upstream: Up,
    downstream: Down,
    side_output: Option<SideDown>,
    config: WindowConfig,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    max_event_time_ms: Option<u64>,
    current_watermark_ms: Option<u64>,
    active_windows_count: usize,
    windows: BTreeMap<Agg::Key, BTreeMap<WindowBounds, WindowSlot<Agg::Acc>>>,
    out_buffer: VecDeque<WindowOutItem<Agg::Key, Agg::Out>>,
    buffered_emits: usize,
    late_dropped: u64,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
    _ack: core::marker::PhantomData<fn(A)>,
}

impl<Agg: WindowAggregator, A, Up, Down, SideDown> fmt::Debug
    for EventTimeWindowActor<Agg, A, Up, Down, SideDown>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventTimeWindowActor")
            .field("active_windows", &self.active_windows_count)
            .field("current_watermark_ms", &self.current_watermark_ms)
            .field("buffered_emits", &self.buffered_emits)
            .field("late_dropped", &self.late_dropped)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<Agg, A, Up, Down> EventTimeWindowActor<Agg, A, Up, Down, DropChannel>
where
    Agg: WindowAggregator,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>>,
{
    /// Creates an [`EventTimeWindowActor`] that drops truly late events (beyond
    /// `window.end_ms + allowed_lateness_ms`). Call [`Self::with_side_output`] to route late
    /// events to a dedicated side-output channel instead.
    pub fn new(aggregator: Agg, upstream: Up, downstream: Down, config: WindowConfig) -> Self {
        Self {
            aggregator,
            upstream,
            downstream,
            side_output: None,
            config,
            downstream_demand: 0,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            max_event_time_ms: None,
            current_watermark_ms: None,
            active_windows_count: 0,
            windows: BTreeMap::new(),
            out_buffer: VecDeque::new(),
            buffered_emits: 0,
            late_dropped: 0,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
            _ack: core::marker::PhantomData,
        }
    }

    /// Attaches a side-output [`StageChannel`] receiving all truly late input envelopes
    /// arriving past `window.end_ms + allowed_lateness_ms` (Flink `sideOutputLateData`).
    pub fn with_side_output<SideDown>(
        self,
        side_output: SideDown,
    ) -> EventTimeWindowActor<Agg, A, Up, Down, SideDown>
    where
        SideDown: StageChannel<StageMsg<Agg::Item, A>>,
    {
        EventTimeWindowActor {
            aggregator: self.aggregator,
            upstream: self.upstream,
            downstream: self.downstream,
            side_output: Some(side_output),
            config: self.config,
            downstream_demand: self.downstream_demand,
            upstream_inflight: self.upstream_inflight,
            deferred_upstream_demand: self.deferred_upstream_demand,
            max_event_time_ms: self.max_event_time_ms,
            current_watermark_ms: self.current_watermark_ms,
            active_windows_count: self.active_windows_count,
            windows: self.windows,
            out_buffer: self.out_buffer,
            buffered_emits: self.buffered_emits,
            late_dropped: self.late_dropped,
            upstream_complete: self.upstream_complete,
            completed: self.completed,
            cancelled: self.cancelled,
            metrics: self.metrics,
            _ack: core::marker::PhantomData,
        }
    }
}

impl<Agg, A, Up, Down, SideDown> EventTimeWindowActor<Agg, A, Up, Down, SideDown>
where
    Agg: WindowAggregator,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>>,
    SideDown: StageChannel<StageMsg<Agg::Item, A>>,
{
    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = self.buffered_emits;
        m.completed = self.completed;
        m
    }

    fn push_window_output(
        &mut self,
        key: Agg::Key,
        window: WindowBounds,
        value: Agg::Out,
        is_late_firing: bool,
    ) {
        let env = StreamEnvelope::new(WindowedOutput {
            key,
            window,
            value,
            is_late_firing,
        })
        .with_event_time_ms(window.end_ms.saturating_sub(1));
        self.buffered_emits = self.buffered_emits.saturating_add(1);
        self.out_buffer.push_back(WindowOutItem::Emit(env));
    }

    fn is_truly_late(&self, window_end_ms: u64) -> bool {
        let Some(wm) = self.current_watermark_ms else {
            return false;
        };
        let cutoff = window_end_ms.saturating_add(self.config.allowed_lateness_ms);
        wm >= cutoff
    }

    fn is_within_allowed_lateness(&self, window_end_ms: u64) -> bool {
        let Some(wm) = self.current_watermark_ms else {
            return false;
        };
        wm >= window_end_ms && wm < window_end_ms.saturating_add(self.config.allowed_lateness_ms)
    }

    async fn emit_late_side_output(&mut self, env: StreamEnvelope<Agg::Item, A>) {
        self.late_dropped = self.late_dropped.saturating_add(1);
        self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
        if let Some(side) = &self.side_output {
            let _ = side.send_stage(StageMsg::Batch(alloc::vec![env])).await;
        }
    }

    async fn ingest_item(&mut self, env: StreamEnvelope<Agg::Item, A>) {
        let ts = env.event_time_ms.unwrap_or_else(|| self.current_watermark_ms.unwrap_or(0));
        let key = self.aggregator.key_of(&env.payload);
        let max_cap = self.config.max_active_windows.max(1);

        match self.config.assigner {
            WindowAssigner::Tumbling { .. } | WindowAssigner::Sliding { .. } => {
                let assigned = self.config.assigner.assign(ts);
                let mut any_accepted = false;
                let mut late_firings = Vec::new();

                for bounds in assigned {
                    if self.is_truly_late(bounds.end_ms) {
                        continue;
                    }
                    let is_late_update = self.is_within_allowed_lateness(bounds.end_ms);
                    let key_map = self.windows.entry(key.clone()).or_default();
                    if let Some(slot) = key_map.get_mut(&bounds) {
                        self.aggregator.add(&mut slot.acc, &env.payload);
                        any_accepted = true;
                        if is_late_update {
                            slot.fired = true;
                            let val = self.aggregator.result(&key, bounds, &slot.acc);
                            late_firings.push((bounds, val));
                        }
                    } else if self.active_windows_count < max_cap {
                        let mut acc = self.aggregator.create_accumulator();
                        self.aggregator.add(&mut acc, &env.payload);
                        let val_opt = is_late_update
                            .then(|| self.aggregator.result(&key, bounds, &acc));
                        key_map.insert(
                            bounds,
                            WindowSlot {
                                acc,
                                fired: is_late_update,
                            },
                        );
                        self.active_windows_count = self.active_windows_count.saturating_add(1);
                        any_accepted = true;
                        if let Some(val) = val_opt {
                            late_firings.push((bounds, val));
                        }
                    }
                    if key_map.is_empty() {
                        self.windows.remove(&key);
                    }
                }

                for (bounds, val) in late_firings {
                    self.push_window_output(key.clone(), bounds, val, true);
                }

                if !any_accepted {
                    self.emit_late_side_output(env).await;
                }
            }
            WindowAssigner::Session { gap_ms } => {
                let gap = gap_ms.max(1);
                let cand = WindowBounds::new(ts, ts.saturating_add(gap));

                let overlapping_keys: Vec<WindowBounds> = self
                    .windows
                    .get(&key)
                    .map(|m| {
                        m.keys()
                            .copied()
                            .filter(|w| w.overlaps_or_touches(cand))
                            .collect()
                    })
                    .unwrap_or_default();

                if overlapping_keys.is_empty() && self.is_truly_late(cand.end_ms) {
                    self.emit_late_side_output(env).await;
                    return;
                }

                if overlapping_keys.is_empty() && self.active_windows_count >= max_cap {
                    self.emit_late_side_output(env).await;
                    return;
                }

                let mut merged_bounds = cand;
                let mut merged_acc = self.aggregator.create_accumulator();
                let mut any_previously_fired = false;

                if let Some(key_map) = self.windows.get_mut(&key) {
                    for old_b in overlapping_keys {
                        if let Some(slot) = key_map.remove(&old_b) {
                            self.active_windows_count = self.active_windows_count.saturating_sub(1);
                            merged_bounds = merged_bounds.union(old_b);
                            self.aggregator.merge(&mut merged_acc, slot.acc);
                            any_previously_fired |= slot.fired;
                        }
                    }
                }
                self.aggregator.add(&mut merged_acc, &env.payload);

                let late_update = self.is_within_allowed_lateness(merged_bounds.end_ms);
                let emit_now = if late_update || (any_previously_fired && self.is_truly_late(merged_bounds.end_ms)) {
                    Some(self.aggregator.result(&key, merged_bounds, &merged_acc))
                } else {
                    None
                };

                if !self.is_truly_late(merged_bounds.end_ms) {
                    let key_map = self.windows.entry(key.clone()).or_default();
                    key_map.insert(
                        merged_bounds,
                        WindowSlot {
                            acc: merged_acc,
                            fired: emit_now.is_some(),
                        },
                    );
                    self.active_windows_count = self.active_windows_count.saturating_add(1);
                }

                if let Some(val) = emit_now {
                    self.push_window_output(key, merged_bounds, val, true);
                }
            }
        }

        if let WatermarkStrategy::BoundedOutOfOrderness {
            max_out_of_orderness_ms,
        } = self.config.watermark
        {
            self.max_event_time_ms = Some(self.max_event_time_ms.map_or(ts, |prev| prev.max(ts)));
            if let Some(max_ts) = self.max_event_time_ms {
                let candidate_wm = max_ts.saturating_sub(max_out_of_orderness_ms);
                self.advance_watermark(candidate_wm, true);
            }
        }
    }

    fn advance_watermark(&mut self, wm: u64, forward_marker: bool) {
        if self.current_watermark_ms.is_some_and(|prev| wm <= prev) {
            return;
        }
        self.current_watermark_ms = Some(wm);

        let allowed = self.config.allowed_lateness_ms;
        let mut to_fire: Vec<(u64, u64, Agg::Key, Agg::Out)> = Vec::new();
        let mut empty_keys: Vec<Agg::Key> = Vec::new();

        for (key, key_map) in &mut self.windows {
            let mut to_gc = Vec::new();
            for (&bounds, slot) in key_map.iter_mut() {
                if !slot.fired && bounds.end_ms <= wm {
                    slot.fired = true;
                    let val = self.aggregator.result(key, bounds, &slot.acc);
                    to_fire.push((bounds.end_ms, bounds.start_ms, key.clone(), val));
                }
                if bounds.end_ms.saturating_add(allowed) <= wm {
                    to_gc.push(bounds);
                }
            }
            for b in to_gc {
                if key_map.remove(&b).is_some() {
                    self.active_windows_count = self.active_windows_count.saturating_sub(1);
                }
            }
            if key_map.is_empty() {
                empty_keys.push(key.clone());
            }
        }
        for k in empty_keys {
            self.windows.remove(&k);
        }

        to_fire.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        for (end_ms, start_ms, key, val) in to_fire {
            self.push_window_output(key, WindowBounds::new(start_ms, end_ms), val, false);
        }
        if forward_marker {
            self.out_buffer.push_back(WindowOutItem::Watermark(wm));
        }
    }

    fn try_flush_deferred_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        let pending = self.deferred_upstream_demand;
        match self.upstream.try_send_demand(pending) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_WINDOW_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_WINDOW_DEMAND_RETRY,
                    self.config.stage.effective_retry_interval(),
                    StageMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_WINDOW_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled {
            return;
        }
        if self.downstream_demand == 0 || self.buffered_emits >= self.downstream_demand {
            return;
        }
        let max_d = self.config.stage.effective_max_demand();
        let min_d = self.config.stage.effective_min_demand();
        if self.upstream_inflight <= min_d && self.upstream_inflight < max_d {
            let ask = max_d - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut emit_batch = Vec::new();
        while let Some(front) = self.out_buffer.front() {
            match front {
                WindowOutItem::Emit(_) => {
                    if self.downstream_demand == 0 {
                        break;
                    }
                    let Some(WindowOutItem::Emit(env)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                WindowOutItem::Watermark(_) => {
                    if !emit_batch.is_empty() {
                        let count = emit_batch.len() as u64;
                        let batch = core::mem::take(&mut emit_batch);
                        if self.downstream.send_stage(StageMsg::Batch(batch)).await.is_err() {
                            self.cancel_all(ctx);
                            return false;
                        }
                        self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                    }
                    let Some(WindowOutItem::Watermark(wm)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    if self.downstream.send_stage(StageMsg::Watermark(wm)).await.is_err() {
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
            ctx.cancel_timer_key(KEY_WINDOW_DEMAND_RETRY);
            if let Some(side) = &self.side_output {
                let _ = side.send_stage(StageMsg::Complete).await;
            }
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_WINDOW_DEMAND_RETRY);
            self.upstream.send_cancel();
            if let Some(side) = &self.side_output
                && side.try_send_stage(StageMsg::Cancel).is_err()
            {
                side.stop_stage();
            }
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<Agg, A, Up, Down, SideDown> Actor for EventTimeWindowActor<Agg, A, Up, Down, SideDown>
where
    Agg: WindowAggregator,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>>,
    SideDown: StageChannel<StageMsg<Agg::Item, A>>,
{
    type Msg = StageMsg<Agg::Item, A>;
    type Error = core::convert::Infallible;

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
                    self.ingest_item(item).await;
                }
                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            StageMsg::Watermark(wm) => {
                if !self.cancelled {
                    self.advance_watermark(wm, true);
                    if self.drain_downstream(ctx).await {
                        self.replenish_upstream(ctx);
                    }
                }
            }
            StageMsg::Complete => {
                self.upstream_complete = true;
                self.advance_watermark(u64::MAX, false);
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
            StageMsg::Filtered(_)
            | StageMsg::FailedItem { .. }
            | StageMsg::FlushTimeout { .. } => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}
