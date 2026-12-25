//! Event-time watermarks and incremental windowing (`#![no_std]`) for streaming pipelines.
//!
//! Built directly on top of the standalone Tier 0 [`window_core::WindowEngine`]
//! state machine, wrapped as a pull-backpressured [`EventTimeWindowActor`] stage
//! for [`crate::stream`] and [`crate::stream_graph`]:
//!
//! - [`WindowAssigner`][]: Fixed [`Tumbling`](WindowAssigner::Tumbling), overlapping
//!   [`Sliding`](WindowAssigner::Sliding) (bounded against hostile slide ratios), and
//!   per-key merging [`Session`](WindowAssigner::Session) windows.
//! - [`WatermarkStrategy`][]: Automatic [`BoundedOutOfOrderness`](WatermarkStrategy::BoundedOutOfOrderness)
//!   extraction from [`StreamEnvelope::event_time_ms`] or [`UpstreamOnly`](WatermarkStrategy::UpstreamOnly)
//!   alignment downstream of [`crate::MergeActor`].
//! - [`WindowAggregator`][]: Incremental O(1)-state aggregation with `add` / `merge` / `result`
//!   so session merges and allowed-lateness re-firings never retain raw event buffers.
//! - [`EventTimeWindowActor`][]: Pull-backpressured windowing stage supporting `allowed_lateness_ms`
//!   re-firings, bounded active-window memory caps, deterministic `(end_ms, start_ms, key)` firing
//!   order, clean EOF drain (`Watermark(u64::MAX)`), and late-event side-output routing
//!   (`with_side_output`).

use alloc::vec::Vec;
use core::fmt;

pub use window_core::{
    self, DEFAULT_MAX_ACTIVE_WINDOWS, MAX_SLIDING_WINDOWS_PER_ITEM, WatermarkStrategy,
    WindowAggregator, WindowAssigner, WindowBounds, WindowEngine, WindowEngineConfig, WindowEvent,
    WindowedOutput,
};

use crate::{
    actor::{Actor, ActorContext},
    error::{ExitReason, SendError, TrySendError},
    stream::{StageChannel, StageConfig, StageMetrics, StageMsg, StreamEnvelope, UpstreamControl},
};

const KEY_WINDOW_DEMAND_RETRY: &str = "stream.window.demand_retry";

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
    #[must_use]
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

    /// Converts the pure windowing parameters into a [`WindowEngineConfig`].
    #[must_use]
    pub fn to_engine_config(&self) -> WindowEngineConfig {
        WindowEngineConfig::new(self.assigner)
            .with_watermark(self.watermark)
            .with_allowed_lateness_ms(self.allowed_lateness_ms)
            .with_max_active_windows(self.max_active_windows)
    }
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

/// Pull-backpressured event-time windowing stage supporting tumbling, sliding, and merging
/// session windows, bounded-out-of-orderness watermarks, allowed lateness, and late-event
/// side-output routing.
pub struct EventTimeWindowActor<Agg: WindowAggregator, A, Up, Down, SideDown = DropChannel> {
    engine: WindowEngine<Agg>,
    upstream: Up,
    downstream: Down,
    side_output: Option<SideDown>,
    stage_config: StageConfig,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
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
            .field("active_windows", &self.engine.active_windows())
            .field("current_watermark_ms", &self.engine.current_watermark_ms())
            .field("buffered_emits", &self.engine.buffered_outputs())
            .field("late_dropped", &self.engine.late_dropped())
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
        let engine = WindowEngine::new(aggregator, config.to_engine_config());
        Self {
            engine,
            upstream,
            downstream,
            side_output: None,
            stage_config: config.stage,
            downstream_demand: 0,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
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
            engine: self.engine,
            upstream: self.upstream,
            downstream: self.downstream,
            side_output: Some(side_output),
            stage_config: self.stage_config,
            downstream_demand: self.downstream_demand,
            upstream_inflight: self.upstream_inflight,
            deferred_upstream_demand: self.deferred_upstream_demand,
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
        m.buffered_items = self.engine.buffered_outputs();
        m.completed = self.completed;
        m
    }

    async fn emit_late_side_output(&mut self, env: StreamEnvelope<Agg::Item, A>) {
        self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
        if let Some(side) = &self.side_output {
            let _ = side.send_stage(StageMsg::Batch(alloc::vec![env])).await;
        }
    }

    async fn ingest_item(&mut self, env: StreamEnvelope<Agg::Item, A>) {
        let accepted = self.engine.ingest(&env.payload, env.event_time_ms);
        if !accepted {
            self.emit_late_side_output(env).await;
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
                    self.stage_config.effective_retry_interval(),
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
        if self.downstream_demand == 0 || self.engine.buffered_outputs() >= self.downstream_demand {
            return;
        }
        let max_d = self.stage_config.effective_max_demand();
        let min_d = self.stage_config.effective_min_demand();
        if self.upstream_inflight <= min_d && self.upstream_inflight < max_d {
            let ask = max_d - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut emit_batch = Vec::new();
        while let Some(front) = self.engine.peek_event() {
            match front {
                WindowEvent::Output(_) => {
                    if self.downstream_demand == 0 {
                        break;
                    }
                    let Some(WindowEvent::Output(out)) = self.engine.pop_event() else {
                        unreachable!("front checked");
                    };
                    let event_time_ms = out.window.end_ms.saturating_sub(1);
                    let env = StreamEnvelope::new(out).with_event_time_ms(event_time_ms);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                WindowEvent::Watermark(_) => {
                    if !emit_batch.is_empty() {
                        let count = emit_batch.len() as u64;
                        let batch = core::mem::take(&mut emit_batch);
                        if self.downstream.send_stage(StageMsg::Batch(batch)).await.is_err() {
                            self.cancel_all(ctx);
                            return false;
                        }
                        self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                    }
                    let Some(WindowEvent::Watermark(wm)) = self.engine.pop_event() else {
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

        if self.upstream_complete && self.engine.is_out_empty() && !self.completed {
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
                    self.engine.advance_watermark(wm, true);
                    if self.drain_downstream(ctx).await {
                        self.replenish_upstream(ctx);
                    }
                }
            }
            StageMsg::Complete => {
                self.upstream_complete = true;
                self.engine.flush_eof();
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
