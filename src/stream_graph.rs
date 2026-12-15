//! Akka Streams concurrency, rate-limiting, kill-switch, and fan-out/fan-in graph stages
//! (`#![no_std]`) composable directly with [`crate::stream`].
//!
//! - [`MapAsyncActor`] (`mapAsync` / `mapAsyncUnordered`): Bounded-in-flight concurrent async
//!   processing via `ctx.pipe_to_self` with strict sequence reordering (`AsyncOrder::Ordered`)
//!   or immediate completion emission (`AsyncOrder::Unordered`) and automatic cancellation on stop.
//! - [`ThrottleActor`] & [`ThrottleConfig`]: Exact integer token-bucket rate limiter backed by
//!   pull demand and virtual/monotonic runtime timers (zero drift, zero busy-spin).
//! - [`LocalKillSwitch`]: Coordinated single-call shutdown across multiple local pipelines.
//! - **Fan-out stages** ([`BalanceActor`], [`BroadcastActor`], [`PartitionActor`]): Connected to
//!   any downstream stage via [`IndexedUpstream`] and to any upstream stage via [`FanOutInputChannel`].
//! - **Fan-in stage** ([`MergeActor`]): Merges `N` upstream branches via [`MergeBranchChannel`]
//!   with fair round-robin credit conservation and instant credit reclamation when a branch finishes.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    rc::Rc,
    string::String,
    vec,
    vec::Vec,
};
use core::{cell::RefCell, fmt, future::Future, marker::PhantomData, time::Duration};

use crate::{
    actor::{Actor, ActorContext},
    error::{ExitReason, SendError, TrySendError},
    reply::ReplyTo,
    runtime::Instant,
    stream::{
        LocalPipelineHandle, ProcessOutput, StageChannel, StageConfig, StageMetrics, StageMsg,
        StreamEnvelope, UpstreamControl,
    },
};

const KEY_GRAPH_DEMAND_RETRY: &str = "stream.graph.demand_retry";
const KEY_THROTTLE_REFILL: &str = "stream.throttle.refill";

enum BufferedEntry<T, A> {
    Emit(StreamEnvelope<T, A>),
    Filtered(A),
    Failed { ack: A, reason: String },
    Watermark(u64),
}

/// Output ordering mode for [`MapAsyncActor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AsyncOrder {
    /// Preserves exact upstream input sequence order (`mapAsync(parallelism)`).
    #[default]
    Ordered,
    /// Emits each async result immediately upon completion (`mapAsyncUnordered(parallelism)`).
    Unordered,
}

/// Concurrent async mapper invoked by [`MapAsyncActor`] up to `parallelism` times concurrently.
///
/// Takes `&self` and returns a `'static` future so multiple in-flight operations execute
/// simultaneously on the same shard without `&mut self` borrowing conflicts.
pub trait AsyncStageMapper: 'static {
    /// Input payload type.
    type In: 'static;
    /// Output payload type.
    type Out: 'static;
    /// Acknowledgement token preserved end-to-end.
    type Ack: 'static;
    /// Error type halting the stage on fatal failure.
    type Error: fmt::Display + 'static;

    /// Spawns/returns a future transforming `item` into a [`ProcessOutput`].
    fn map(
        &self,
        item: StreamEnvelope<Self::In, Self::Ack>,
    ) -> impl Future<Output = Result<ProcessOutput<Self::Out, Self::Ack>, Self::Error>> + 'static;
}

type MapperPhantom<In, Out, Ack, E> = PhantomData<fn(In, Ack) -> (Out, E)>;

/// Closure adapter implementing [`AsyncStageMapper`] for any `Fn(StreamEnvelope<In, Ack>) -> Fut`.
pub struct FnAsyncMapper<F, In, Out, Ack, E> {
    func: F,
    _marker: MapperPhantom<In, Out, Ack, E>,
}

impl<F, In, Out, Ack, E> fmt::Debug for FnAsyncMapper<F, In, Out, Ack, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FnAsyncMapper").finish()
    }
}

impl<F, Fut, In, Out, Ack, E> FnAsyncMapper<F, In, Out, Ack, E>
where
    F: Fn(StreamEnvelope<In, Ack>) -> Fut + 'static,
    Fut: Future<Output = Result<ProcessOutput<Out, Ack>, E>> + 'static,
    In: 'static,
    Out: 'static,
    Ack: 'static,
    E: fmt::Display + 'static,
{
    /// Wraps an async closure as an [`AsyncStageMapper`].
    #[inline]
    pub const fn new(func: F) -> Self {
        Self {
            func,
            _marker: PhantomData,
        }
    }
}

impl<F, Fut, In, Out, Ack, E> AsyncStageMapper for FnAsyncMapper<F, In, Out, Ack, E>
where
    F: Fn(StreamEnvelope<In, Ack>) -> Fut + 'static,
    Fut: Future<Output = Result<ProcessOutput<Out, Ack>, E>> + 'static,
    In: 'static,
    Out: 'static,
    Ack: 'static,
    E: fmt::Display + 'static,
{
    type In = In;
    type Out = Out;
    type Ack = Ack;
    type Error = E;

    #[inline]
    fn map(
        &self,
        item: StreamEnvelope<In, Ack>,
    ) -> impl Future<Output = Result<ProcessOutput<Out, Ack>, E>> + 'static {
        (self.func)(item)
    }
}

/// Mailbox protocol accepted by [`MapAsyncActor`].
#[derive(Debug)]
pub enum MapAsyncMsg<In, Out, Ack, E> {
    /// Standard pipeline data/control message forwarded from upstream or downstream.
    Stage(StageMsg<In, Ack>),
    /// Internal completion callback piped back from a linked in-flight async task.
    TaskDone {
        /// Monotonic sequence number assigned when the input arrived.
        seq: u64,
        /// Outcome returned by [`AsyncStageMapper::map`].
        result: Result<ProcessOutput<Out, Ack>, E>,
    },
}

/// [`StageChannel`] adapter letting any upstream stage feed [`MapAsyncActor`].
pub struct MapAsyncInputChannel<C, In, Out, Ack, E> {
    channel: C,
    _marker: PhantomData<fn(In, Out, Ack, E)>,
}

impl<C: Clone, In, Out, Ack, E> Clone for MapAsyncInputChannel<C, In, Out, Ack, E> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, In, Out, Ack, E> fmt::Debug for MapAsyncInputChannel<C, In, Out, Ack, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapAsyncInputChannel")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, In, Out, Ack, E> MapAsyncInputChannel<C, In, Out, Ack, E> {
    /// Wraps a channel targeting [`MapAsyncActor`] as a `StageChannel<StageMsg<In, Ack>>`.
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, In, Out, Ack, E> StageChannel<StageMsg<In, Ack>> for MapAsyncInputChannel<C, In, Out, Ack, E>
where
    C: StageChannel<MapAsyncMsg<In, Out, Ack, E>>,
    In: 'static,
    Out: 'static,
    Ack: 'static,
    E: 'static,
{
    fn send_stage(
        &self,
        msg: StageMsg<In, Ack>,
    ) -> impl Future<Output = Result<(), SendError<StageMsg<In, Ack>>>> {
        let ch = self.channel.clone();
        async move {
            ch.send_stage(MapAsyncMsg::Stage(msg))
                .await
                .map_err(|err| match err {
                    SendError::Closed(MapAsyncMsg::Stage(inner)) => SendError::Closed(inner),
                    SendError::Unavailable => SendError::Unavailable,
                    SendError::Closed(MapAsyncMsg::TaskDone { .. }) => {
                        unreachable!("only Stage variant sent")
                    }
                })
        }
    }

    fn try_send_stage(
        &self,
        msg: StageMsg<In, Ack>,
    ) -> Result<(), TrySendError<StageMsg<In, Ack>>> {
        self.channel
            .try_send_stage(MapAsyncMsg::Stage(msg))
            .map_err(|err| match err {
                TrySendError::Full(MapAsyncMsg::Stage(inner)) => TrySendError::Full(inner),
                TrySendError::Closed(MapAsyncMsg::Stage(inner)) => TrySendError::Closed(inner),
                TrySendError::Unavailable => TrySendError::Unavailable,
                _ => unreachable!("only Stage variant sent"),
            })
    }

    fn stop_stage(&self) {
        self.channel.stop_stage();
    }
}

/// [`UpstreamControl`] adapter letting a downstream stage request demand from [`MapAsyncActor`].
pub struct MapAsyncUpstream<C, In, Out, Ack, E> {
    channel: C,
    _marker: PhantomData<fn(In, Out, Ack, E)>,
}

impl<C: Clone, In, Out, Ack, E> Clone for MapAsyncUpstream<C, In, Out, Ack, E> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, In, Out, Ack, E> fmt::Debug for MapAsyncUpstream<C, In, Out, Ack, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapAsyncUpstream")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, In, Out, Ack, E> MapAsyncUpstream<C, In, Out, Ack, E> {
    /// Wraps a [`MapAsyncActor`] channel as an [`UpstreamControl`].
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, In, Out, Ack, E> UpstreamControl for MapAsyncUpstream<C, In, Out, Ack, E>
where
    C: StageChannel<MapAsyncMsg<In, Out, Ack, E>>,
    In: 'static,
    Out: 'static,
    Ack: 'static,
    E: 'static,
{
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>> {
        self.channel
            .try_send_stage(MapAsyncMsg::Stage(StageMsg::Demand(demand)))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(demand),
                TrySendError::Closed(_) => TrySendError::Closed(demand),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    }

    fn send_cancel(&self) {
        if self
            .channel
            .try_send_stage(MapAsyncMsg::Stage(StageMsg::Cancel))
            .is_err()
        {
            self.channel.stop_stage();
        }
    }
}

enum MapPendingInput<In, Ack> {
    Item(u64, StreamEnvelope<In, Ack>),
    Filtered(u64, Ack),
    Failed(u64, Ack, String),
    Watermark(u64, u64),
}

enum MapReadySlot<Out, Ack> {
    Output(ProcessOutput<Out, Ack>),
    PassthroughFiltered(Ack),
    PassthroughFailed(Ack, String),
    Watermark(u64),
}

/// Bounded-in-flight concurrent async stage implementing Akka Streams `mapAsync(parallelism)`
/// and `mapAsyncUnordered(parallelism)` on a single shard via `ctx.pipe_to_self`.
pub struct MapAsyncActor<M: AsyncStageMapper, Up, Down> {
    mapper: M,
    upstream: Up,
    downstream: Down,
    config: StageConfig,
    parallelism: usize,
    order: AsyncOrder,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    next_seq: u64,
    next_emit_seq: u64,
    in_flight: usize,
    pending_in: VecDeque<MapPendingInput<M::In, M::Ack>>,
    reorder_buf: BTreeMap<u64, MapReadySlot<M::Out, M::Ack>>,
    out_buffer: VecDeque<BufferedEntry<M::Out, M::Ack>>,
    buffered_emits: usize,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<M: AsyncStageMapper, Up, Down> fmt::Debug for MapAsyncActor<M, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapAsyncActor")
            .field("parallelism", &self.parallelism)
            .field("order", &self.order)
            .field("in_flight", &self.in_flight)
            .field("downstream_demand", &self.downstream_demand)
            .field("buffered_emits", &self.buffered_emits)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<M, Up, Down> MapAsyncActor<M, Up, Down>
where
    M: AsyncStageMapper,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<M::Out, M::Ack>>,
{
    /// Creates a new [`MapAsyncActor`] with bounded concurrency `parallelism` (`>= 1`) and `order`.
    pub fn new(
        mapper: M,
        upstream: Up,
        downstream: Down,
        parallelism: usize,
        order: AsyncOrder,
        config: StageConfig,
    ) -> Self {
        Self {
            mapper,
            upstream,
            downstream,
            config,
            parallelism: parallelism.max(1),
            order,
            downstream_demand: 0,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            next_seq: 0,
            next_emit_seq: 0,
            in_flight: 0,
            pending_in: VecDeque::new(),
            reorder_buf: BTreeMap::new(),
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
        m.buffered_items = self
            .in_flight
            .saturating_add(self.pending_in.len())
            .saturating_add(self.reorder_buf.len())
            .saturating_add(self.buffered_emits);
        m.completed = self.completed;
        m
    }

    fn push_ready_slot(&mut self, slot: MapReadySlot<M::Out, M::Ack>) {
        match slot {
            MapReadySlot::Output(ProcessOutput::Emit(out)) => {
                self.buffered_emits = self.buffered_emits.saturating_add(1);
                self.out_buffer.push_back(BufferedEntry::Emit(out));
            }
            MapReadySlot::Output(ProcessOutput::EmitMany(outs)) => {
                for out in outs {
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.out_buffer.push_back(BufferedEntry::Emit(out));
                }
            }
            MapReadySlot::Output(ProcessOutput::Filter(ack)) => {
                self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                self.out_buffer.push_back(BufferedEntry::Filtered(ack));
            }
            MapReadySlot::Output(ProcessOutput::Fail { ack, reason }) => {
                self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                self.out_buffer
                    .push_back(BufferedEntry::Failed { ack, reason });
            }
            MapReadySlot::Output(ProcessOutput::EmitAndComplete(outs)) => {
                for out in outs {
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.out_buffer.push_back(BufferedEntry::Emit(out));
                }
                if !self.upstream_complete {
                    self.upstream_complete = true;
                    self.pending_in.clear();
                    self.upstream.send_cancel();
                }
            }
            MapReadySlot::PassthroughFiltered(ack) => {
                self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                self.out_buffer.push_back(BufferedEntry::Filtered(ack));
            }
            MapReadySlot::PassthroughFailed(ack, reason) => {
                self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                self.out_buffer
                    .push_back(BufferedEntry::Failed { ack, reason });
            }
            MapReadySlot::Watermark(wm) => {
                self.out_buffer.push_back(BufferedEntry::Watermark(wm));
            }
        }
    }

    fn record_slot(&mut self, seq: u64, slot: MapReadySlot<M::Out, M::Ack>) {
        match self.order {
            AsyncOrder::Unordered => self.push_ready_slot(slot),
            AsyncOrder::Ordered => {
                self.reorder_buf.insert(seq, slot);
                while let Some(ready) = self.reorder_buf.remove(&self.next_emit_seq) {
                    self.next_emit_seq = self.next_emit_seq.saturating_add(1);
                    self.push_ready_slot(ready);
                }
            }
        }
    }

    fn launch_available_tasks(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled {
            return;
        }
        while let Some(front) = self.pending_in.front() {
            match front {
                MapPendingInput::Item(_, _) => {
                    if self.in_flight >= self.parallelism {
                        break;
                    }
                    let Some(MapPendingInput::Item(seq, env)) = self.pending_in.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.in_flight = self.in_flight.saturating_add(1);
                    let fut = self.mapper.map(env);
                    let _ = ctx.pipe_to_self(fut, move |result| MapAsyncMsg::TaskDone {
                        seq,
                        result,
                    });
                }
                MapPendingInput::Filtered(_, _) => {
                    let Some(MapPendingInput::Filtered(seq, ack)) = self.pending_in.pop_front()
                    else {
                        unreachable!("front checked");
                    };
                    self.record_slot(seq, MapReadySlot::PassthroughFiltered(ack));
                }
                MapPendingInput::Failed(_, _, _) => {
                    let Some(MapPendingInput::Failed(seq, ack, reason)) =
                        self.pending_in.pop_front()
                    else {
                        unreachable!("front checked");
                    };
                    self.record_slot(seq, MapReadySlot::PassthroughFailed(ack, reason));
                }
                MapPendingInput::Watermark(_, _) => {
                    let Some(MapPendingInput::Watermark(seq, wm)) = self.pending_in.pop_front()
                    else {
                        unreachable!("front checked");
                    };
                    self.record_slot(seq, MapReadySlot::Watermark(wm));
                }
            }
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
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_GRAPH_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    MapAsyncMsg::Stage(StageMsg::DemandRetryTick),
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled {
            return;
        }
        let local_load = self
            .in_flight
            .saturating_add(self.pending_in.len())
            .saturating_add(self.reorder_buf.len())
            .saturating_add(self.buffered_emits);
        if local_load >= self.config.max_buffer.max(self.parallelism) {
            return;
        }
        let max_d = self.config.effective_max_demand().max(self.parallelism);
        let min_d = self.config.min_demand.min(max_d.saturating_sub(1));
        let target = self.downstream_demand.min(max_d);
        let total_accounted = self.upstream_inflight.saturating_add(local_load);
        if (total_accounted <= min_d || (self.in_flight < self.parallelism && self.upstream_inflight == 0))
            && target > total_accounted
        {
            let ask = target - total_accounted;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut emit_batch: Vec<StreamEnvelope<M::Out, M::Ack>> = Vec::new();
        while let Some(front) = self.out_buffer.front() {
            match front {
                BufferedEntry::Emit(_) => {
                    if self.downstream_demand == 0 {
                        break;
                    }
                    let Some(BufferedEntry::Emit(env)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                BufferedEntry::Filtered(_)
                | BufferedEntry::Failed { .. }
                | BufferedEntry::Watermark(_) => {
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
                        Some(BufferedEntry::Filtered(ack)) => StageMsg::Filtered(ack),
                        Some(BufferedEntry::Failed { ack, reason }) => {
                            StageMsg::FailedItem { ack, reason }
                        }
                        Some(BufferedEntry::Watermark(wm)) => StageMsg::Watermark(wm),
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

        if self.upstream_complete
            && self.pending_in.is_empty()
            && self.in_flight == 0
            && self.reorder_buf.is_empty()
            && self.out_buffer.is_empty()
            && !self.completed
        {
            self.completed = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_all_timers();
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<M, Up, Down> Actor for MapAsyncActor<M, Up, Down>
where
    M: AsyncStageMapper,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<M::Out, M::Ack>>,
{
    type Msg = MapAsyncMsg<M::In, M::Out, M::Ack, M::Error>;
    type Error = M::Error;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            MapAsyncMsg::TaskDone { seq, result } => {
                self.in_flight = self.in_flight.saturating_sub(1);
                if self.cancelled {
                    return Ok(());
                }
                match result {
                    Ok(out) => {
                        self.record_slot(seq, MapReadySlot::Output(out));
                        self.launch_available_tasks(ctx);
                        if self.drain_downstream(ctx).await {
                            self.replenish_upstream(ctx);
                        }
                    }
                    Err(err) => {
                        self.cancel_all(ctx);
                        return Err(err);
                    }
                }
            }
            MapAsyncMsg::Stage(StageMsg::Demand(count)) => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                self.downstream_demand = self.downstream_demand.saturating_add(count);
                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            MapAsyncMsg::Stage(StageMsg::Batch(items)) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                self.upstream_inflight = self.upstream_inflight.saturating_sub(arrived);
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);
                for item in items {
                    let seq = self.next_seq;
                    self.next_seq = self.next_seq.saturating_add(1);
                    self.pending_in.push_back(MapPendingInput::Item(seq, item));
                }
                self.launch_available_tasks(ctx);
                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            MapAsyncMsg::Stage(StageMsg::Filtered(ack)) => {
                if !self.cancelled {
                    let seq = self.next_seq;
                    self.next_seq = self.next_seq.saturating_add(1);
                    self.pending_in.push_back(MapPendingInput::Filtered(seq, ack));
                    self.launch_available_tasks(ctx);
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MapAsyncMsg::Stage(StageMsg::FailedItem { ack, reason }) => {
                if !self.cancelled {
                    let seq = self.next_seq;
                    self.next_seq = self.next_seq.saturating_add(1);
                    self.pending_in
                        .push_back(MapPendingInput::Failed(seq, ack, reason));
                    self.launch_available_tasks(ctx);
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MapAsyncMsg::Stage(StageMsg::Watermark(wm)) => {
                if !self.cancelled {
                    let seq = self.next_seq;
                    self.next_seq = self.next_seq.saturating_add(1);
                    self.pending_in.push_back(MapPendingInput::Watermark(seq, wm));
                    self.launch_available_tasks(ctx);
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MapAsyncMsg::Stage(StageMsg::Complete) => {
                self.upstream_complete = true;
                self.launch_available_tasks(ctx);
                let _ = self.drain_downstream(ctx).await;
            }
            MapAsyncMsg::Stage(StageMsg::Cancel) => {
                self.cancel_all(ctx);
            }
            MapAsyncMsg::Stage(StageMsg::Metrics(reply)) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            MapAsyncMsg::Stage(StageMsg::DemandRetryTick) => {
                self.try_flush_deferred_demand(ctx);
            }
            MapAsyncMsg::Stage(StageMsg::FlushTimeout { .. }) => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancelled = true;
            ctx.cancel_all_timers();
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
        }
    }
}

/// Token-bucket rate-limiting configuration for [`ThrottleActor`] (`throttle(elements, per, max_burst)`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThrottleConfig {
    /// Number of elements permitted per `per` interval (`>= 1`).
    pub elements: usize,
    /// Refill period duration (`>= 1us`).
    pub per: Duration,
    /// Maximum token burst capacity (`>= elements`).
    pub max_burst: usize,
    /// Underlying pull-demand stage settings.
    pub stage: StageConfig,
}

impl ThrottleConfig {
    /// Creates a [`ThrottleConfig`] allowing `elements` items every `per` with `max_burst` burst.
    pub fn new(elements: usize, per: Duration, max_burst: usize) -> Self {
        let els = elements.max(1);
        let period = if per.is_zero() {
            Duration::from_millis(1)
        } else {
            per
        };
        Self {
            elements: els,
            per: period,
            max_burst: max_burst.max(els),
            stage: StageConfig::default(),
        }
    }

    /// Sets the pull-demand window for this throttle stage.
    #[must_use]
    pub fn with_demand(mut self, max_demand: usize, min_demand: usize) -> Self {
        self.stage = self.stage.with_demand(max_demand, min_demand);
        self
    }

    fn per_token_nanos(&self) -> u128 {
        let per_ns = self.per.as_nanos().max(1);
        let els = self.elements.max(1) as u128;
        per_ns.div_ceil(els).max(1)
    }
}

/// Exact integer token-bucket rate limiter stage (`Akka Streams::throttle` analogue).
///
/// Backpressures upstream naturally whenever tokens are exhausted, using runtime timers
/// (100% deterministic under `SimRuntime` virtual time and accurate on Glommio).
pub struct ThrottleActor<T, A, Up, Down> {
    upstream: Up,
    downstream: Down,
    config: ThrottleConfig,
    tokens: usize,
    last_refill: Option<Instant>,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    out_buffer: VecDeque<BufferedEntry<T, A>>,
    buffered_emits: usize,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, Up, Down> fmt::Debug for ThrottleActor<T, A, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThrottleActor")
            .field("tokens", &self.tokens)
            .field("downstream_demand", &self.downstream_demand)
            .field("buffered_emits", &self.buffered_emits)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, Up, Down> ThrottleActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    /// Creates a new [`ThrottleActor`] enforcing `config` between `upstream` and `downstream`.
    pub fn new(upstream: Up, downstream: Down, config: ThrottleConfig) -> Self {
        let burst = config.max_burst.max(config.elements.max(1));
        Self {
            upstream,
            downstream,
            config,
            tokens: burst,
            last_refill: None,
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

    fn refill_tokens(&mut self, now: Instant) {
        let Some(last) = self.last_refill else {
            self.last_refill = Some(now);
            return;
        };
        let max_burst = self.config.max_burst.max(self.config.elements.max(1));
        if self.tokens >= max_burst {
            self.last_refill = Some(now);
            return;
        }
        let elapsed_ns = now.saturating_duration_since(last).as_nanos();
        let per_ns = self.config.per.as_nanos().max(1);
        let els = self.config.elements.max(1) as u128;
        let gained_u128 = elapsed_ns.saturating_mul(els) / per_ns;
        if gained_u128 > 0 {
            let gained = usize::try_from(gained_u128).unwrap_or(usize::MAX);
            self.tokens = self.tokens.saturating_add(gained).min(max_burst);
            if self.tokens >= max_burst {
                self.last_refill = Some(now);
            } else {
                let consumed_ns = gained_u128.saturating_mul(per_ns) / els;
                let consumed_dur =
                    Duration::from_nanos(u64::try_from(consumed_ns).unwrap_or(u64::MAX));
                self.last_refill = Some(last.saturating_add(consumed_dur));
            }
        }
    }

    fn schedule_refill_if_needed(&self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed {
            return;
        }
        if self.tokens == 0 && self.buffered_emits > 0 && self.downstream_demand > 0 {
            let now = ctx.now();
            let last = self.last_refill.unwrap_or(now);
            let elapsed_ns = now.saturating_duration_since(last).as_nanos();
            let per_token = self.config.per_token_nanos();
            let wait_ns = per_token.saturating_sub(elapsed_ns).max(1);
            let wait = Duration::from_nanos(u64::try_from(wait_ns).unwrap_or(u64::MAX));
            ctx.schedule_once_keyed(
                KEY_THROTTLE_REFILL,
                wait,
                StageMsg::FlushTimeout {
                    batch_key: 0,
                    epoch: 0,
                },
            );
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
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_GRAPH_DEMAND_RETRY,
                    self.config.stage.effective_retry_interval(),
                    StageMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled {
            return;
        }
        let max_d = self.config.stage.effective_max_demand();
        let min_d = self.config.stage.effective_min_demand();
        let needed = self
            .downstream_demand
            .saturating_sub(self.buffered_emits)
            .min(max_d);
        if self.upstream_inflight <= min_d && needed > self.upstream_inflight {
            let ask = needed - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        self.refill_tokens(ctx.now());
        let mut emit_batch = Vec::new();
        while let Some(front) = self.out_buffer.front() {
            match front {
                BufferedEntry::Emit(_) => {
                    if self.downstream_demand == 0 || self.tokens == 0 {
                        break;
                    }
                    let Some(BufferedEntry::Emit(env)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.tokens = self.tokens.saturating_sub(1);
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                BufferedEntry::Filtered(_)
                | BufferedEntry::Failed { .. }
                | BufferedEntry::Watermark(_) => {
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
                        Some(BufferedEntry::Filtered(ack)) => StageMsg::Filtered(ack),
                        Some(BufferedEntry::Failed { ack, reason }) => {
                            StageMsg::FailedItem { ack, reason }
                        }
                        Some(BufferedEntry::Watermark(wm)) => StageMsg::Watermark(wm),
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
            ctx.cancel_all_timers();
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        } else {
            self.schedule_refill_if_needed(ctx);
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_all_timers();
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<T, A, Up, Down> Actor for ThrottleActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    type Msg = StageMsg<T, A>;
    type Error = core::convert::Infallible;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
        self.last_refill = Some(ctx.now());
        Ok(())
    }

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
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.out_buffer.push_back(BufferedEntry::Emit(item));
                }
                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            StageMsg::Filtered(ack) => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.out_buffer.push_back(BufferedEntry::Filtered(ack));
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            StageMsg::FailedItem { ack, reason } => {
                if !self.cancelled {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.out_buffer
                        .push_back(BufferedEntry::Failed { ack, reason });
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            StageMsg::Watermark(wm) => {
                if !self.cancelled {
                    self.out_buffer.push_back(BufferedEntry::Watermark(wm));
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            StageMsg::FlushTimeout { .. } => {
                if self.drain_downstream(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            StageMsg::Complete => {
                self.upstream_complete = true;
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
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancelled = true;
            ctx.cancel_all_timers();
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
        }
    }
}

/// Protocol accepted by fan-out stages ([`BalanceActor`], [`BroadcastActor`], [`PartitionActor`]).
#[derive(Debug)]
pub enum FanOutMsg<T, A = ()> {
    /// Upstream data/completion/cancel message wrapped via [`FanOutInputChannel`].
    Data(StageMsg<T, A>),
    /// Downstream branch `index` grants `count` demand items via [`IndexedUpstream`].
    DemandFrom {
        /// Zero-based downstream branch index.
        index: usize,
        /// Additional demand granted by branch `index`.
        count: usize,
    },
    /// Downstream branch `index` cancelled its subscription via [`IndexedUpstream`].
    CancelFrom {
        /// Zero-based downstream branch index.
        index: usize,
    },
    /// Queries point-in-time [`StageMetrics`] from this fan-out stage.
    Metrics(ReplyTo<StageMetrics>),
    /// Internal retry tick for deferred reverse demand.
    DemandRetryTick,
}

/// [`StageChannel`] adapter letting any upstream stage feed a [`FanOutMsg`] stage.
pub struct FanOutInputChannel<C, T, A> {
    channel: C,
    _marker: PhantomData<fn(T, A)>,
}

impl<C: Clone, T, A> Clone for FanOutInputChannel<C, T, A> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, T, A> fmt::Debug for FanOutInputChannel<C, T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FanOutInputChannel")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, T, A> FanOutInputChannel<C, T, A> {
    /// Wraps a fan-out channel as a `StageChannel<StageMsg<T, A>>`.
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, T, A> StageChannel<StageMsg<T, A>> for FanOutInputChannel<C, T, A>
where
    C: StageChannel<FanOutMsg<T, A>>,
    T: 'static,
    A: 'static,
{
    fn send_stage(
        &self,
        msg: StageMsg<T, A>,
    ) -> impl Future<Output = Result<(), SendError<StageMsg<T, A>>>> {
        let ch = self.channel.clone();
        async move {
            ch.send_stage(FanOutMsg::Data(msg))
                .await
                .map_err(|err| match err {
                    SendError::Closed(FanOutMsg::Data(inner)) => SendError::Closed(inner),
                    SendError::Unavailable => SendError::Unavailable,
                    SendError::Closed(_) => unreachable!("only Data variant sent"),
                })
        }
    }

    fn try_send_stage(&self, msg: StageMsg<T, A>) -> Result<(), TrySendError<StageMsg<T, A>>> {
        self.channel
            .try_send_stage(FanOutMsg::Data(msg))
            .map_err(|err| match err {
                TrySendError::Full(FanOutMsg::Data(inner)) => TrySendError::Full(inner),
                TrySendError::Closed(FanOutMsg::Data(inner)) => TrySendError::Closed(inner),
                TrySendError::Unavailable => TrySendError::Unavailable,
                _ => unreachable!("only Data variant sent"),
            })
    }

    fn stop_stage(&self) {
        self.channel.stop_stage();
    }
}

/// [`UpstreamControl`] adapter tagging a downstream branch's `Demand` and `Cancel` signals
/// with its zero-based `index` when attached to [`BalanceActor`], [`BroadcastActor`], or
/// [`PartitionActor`].
pub struct IndexedUpstream<C, T, A> {
    channel: C,
    index: usize,
    _marker: PhantomData<fn(T, A)>,
}

impl<C: Clone, T, A> Clone for IndexedUpstream<C, T, A> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            index: self.index,
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, T, A> fmt::Debug for IndexedUpstream<C, T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IndexedUpstream")
            .field("index", &self.index)
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, T, A> IndexedUpstream<C, T, A> {
    /// Creates an [`IndexedUpstream`] targeting branch `index` on a fan-out actor.
    #[inline]
    pub const fn new(channel: C, index: usize) -> Self {
        Self {
            channel,
            index,
            _marker: PhantomData,
        }
    }
}

impl<C, T, A> UpstreamControl for IndexedUpstream<C, T, A>
where
    C: StageChannel<FanOutMsg<T, A>>,
    T: 'static,
    A: 'static,
{
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>> {
        self.channel
            .try_send_stage(FanOutMsg::DemandFrom {
                index: self.index,
                count: demand,
            })
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(demand),
                TrySendError::Closed(_) => TrySendError::Closed(demand),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    }

    fn send_cancel(&self) {
        let _ = self
            .channel
            .try_send_stage(FanOutMsg::CancelFrom { index: self.index });
    }
}

/// Work-stealing `1 -> N` load-balancing fan-out stage (Akka Streams `Balance` analogue).
///
/// Dispatches each incoming item to the live downstream worker with the largest remaining
/// demand (breaking ties round-robin), keeping fast workers fed while slow workers apply
/// natural pull backpressure.
pub struct BalanceActor<T, A, Up, Down> {
    upstream: Up,
    downstreams: Vec<Down>,
    alive: Vec<bool>,
    worker_demand: Vec<usize>,
    rr_cursor: usize,
    config: StageConfig,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    pending: VecDeque<BufferedEntry<T, A>>,
    buffered_emits: usize,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, Up, Down> fmt::Debug for BalanceActor<T, A, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BalanceActor")
            .field("workers", &self.downstreams.len())
            .field("buffered_emits", &self.buffered_emits)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, Up, Down> BalanceActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    /// Creates a [`BalanceActor`] distributing upstream items across `downstreams`.
    pub fn new(upstream: Up, downstreams: Vec<Down>, config: StageConfig) -> Self {
        let n = downstreams.len();
        Self {
            upstream,
            downstreams,
            alive: vec![true; n],
            worker_demand: vec![0; n],
            rr_cursor: 0,
            config,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            pending: VecDeque::new(),
            buffered_emits: 0,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn total_worker_demand(&self) -> usize {
        self.worker_demand
            .iter()
            .zip(&self.alive)
            .filter(|(_, alive)| **alive)
            .fold(0usize, |acc, (&d, _)| acc.saturating_add(d))
    }

    fn any_alive(&self) -> bool {
        self.alive.iter().any(|&a| a)
    }

    fn first_alive(&self) -> Option<usize> {
        self.alive.iter().position(|&a| a)
    }

    fn pick_worker(&mut self) -> Option<usize> {
        let n = self.downstreams.len();
        if n == 0 {
            return None;
        }
        let mut best_idx = None;
        let mut best_demand = 0usize;
        for step in 0..n {
            let idx = (self.rr_cursor + step) % n;
            if self.alive[idx] && self.worker_demand[idx] > best_demand {
                best_demand = self.worker_demand[idx];
                best_idx = Some(idx);
            }
        }
        if let Some(idx) = best_idx {
            self.rr_cursor = (idx + 1) % n;
        }
        best_idx
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.total_worker_demand();
        m.buffered_items = self.buffered_emits;
        m.completed = self.completed;
        m
    }

    fn try_flush_deferred_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        let pending = self.deferred_upstream_demand;
        match self.upstream.try_send_demand(pending) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_GRAPH_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    FanOutMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled || !self.any_alive() {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let needed = self
            .total_worker_demand()
            .saturating_sub(self.buffered_emits)
            .min(max_d);
        if self.upstream_inflight <= min_d && needed > self.upstream_inflight {
            let ask = needed - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_pending(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let n = self.downstreams.len();
        let mut per_worker: Vec<Vec<StreamEnvelope<T, A>>> = (0..n).map(|_| Vec::new()).collect();

        while let Some(front) = self.pending.front() {
            match front {
                BufferedEntry::Emit(_) => {
                    let Some(idx) = self.pick_worker() else {
                        break;
                    };
                    let Some(BufferedEntry::Emit(env)) = self.pending.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.worker_demand[idx] = self.worker_demand[idx].saturating_sub(1);
                    per_worker[idx].push(env);
                }
                BufferedEntry::Watermark(_) => {
                    let Some(BufferedEntry::Watermark(wm)) = self.pending.pop_front() else {
                        unreachable!("front checked");
                    };
                    for idx in 0..self.downstreams.len() {
                        if !self.alive[idx] {
                            continue;
                        }
                        if !per_worker[idx].is_empty() {
                            let batch = core::mem::take(&mut per_worker[idx]);
                            let count = batch.len() as u64;
                            if self.downstreams[idx]
                                .send_stage(StageMsg::Batch(batch))
                                .await
                                .is_err()
                            {
                                self.alive[idx] = false;
                                self.worker_demand[idx] = 0;
                                continue;
                            }
                            self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                        }
                        if self.downstreams[idx]
                            .send_stage(StageMsg::Watermark(wm))
                            .await
                            .is_err()
                        {
                            self.alive[idx] = false;
                            self.worker_demand[idx] = 0;
                        }
                    }
                }
                BufferedEntry::Filtered(_) | BufferedEntry::Failed { .. } => {
                    let Some(idx) = self.first_alive() else {
                        self.cancel_all(ctx);
                        return false;
                    };
                    if !per_worker[idx].is_empty() {
                        let batch = core::mem::take(&mut per_worker[idx]);
                        let count = batch.len() as u64;
                        if self.downstreams[idx]
                            .send_stage(StageMsg::Batch(batch))
                            .await
                            .is_err()
                        {
                            self.alive[idx] = false;
                            self.worker_demand[idx] = 0;
                            continue;
                        }
                        self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                    }
                    let msg = match self.pending.pop_front() {
                        Some(BufferedEntry::Filtered(ack)) => StageMsg::Filtered(ack),
                        Some(BufferedEntry::Failed { ack, reason }) => {
                            StageMsg::FailedItem { ack, reason }
                        }
                        _ => unreachable!("front checked"),
                    };
                    if self.downstreams[idx].send_stage(msg).await.is_err() {
                        self.alive[idx] = false;
                        self.worker_demand[idx] = 0;
                    }
                }
            }
        }

        for (idx, batch) in per_worker.into_iter().enumerate() {
            if batch.is_empty() {
                continue;
            }
            let count = batch.len() as u64;
            if self.downstreams[idx]
                .send_stage(StageMsg::Batch(batch))
                .await
                .is_err()
            {
                self.alive[idx] = false;
                self.worker_demand[idx] = 0;
            } else {
                self.metrics.items_out = self.metrics.items_out.saturating_add(count);
            }
        }

        if !self.any_alive() {
            self.cancel_all(ctx);
            return false;
        }

        if self.upstream_complete && self.pending.is_empty() && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            for (idx, down) in self.downstreams.iter().enumerate() {
                if self.alive[idx] {
                    let _ = down.send_stage(StageMsg::Complete).await;
                }
            }
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            self.upstream.send_cancel();
            for (idx, down) in self.downstreams.iter().enumerate() {
                if self.alive[idx] && down.try_send_stage(StageMsg::Cancel).is_err() {
                    down.stop_stage();
                }
            }
            ctx.stop();
        }
    }
}

impl<T, A, Up, Down> Actor for BalanceActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    type Msg = FanOutMsg<T, A>;
    type Error = core::convert::Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            FanOutMsg::DemandFrom { index, count } => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                if let Some(slot) = self.worker_demand.get_mut(index)
                    && self.alive.get(index).copied().unwrap_or(false)
                {
                    *slot = slot.saturating_add(count);
                    if self.drain_pending(ctx).await {
                        self.replenish_upstream(ctx);
                    }
                }
            }
            FanOutMsg::CancelFrom { index } => {
                if let Some(a) = self.alive.get_mut(index) {
                    *a = false;
                }
                if let Some(d) = self.worker_demand.get_mut(index) {
                    *d = 0;
                }
                if !self.any_alive() {
                    self.cancel_all(ctx);
                }
            }
            FanOutMsg::Data(StageMsg::Batch(items)) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                self.upstream_inflight = self.upstream_inflight.saturating_sub(arrived);
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);
                for item in items {
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.pending.push_back(BufferedEntry::Emit(item));
                }
                if self.drain_pending(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            FanOutMsg::Data(StageMsg::Filtered(ack)) => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.pending.push_back(BufferedEntry::Filtered(ack));
                    let _ = self.drain_pending(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::FailedItem { ack, reason }) => {
                if !self.cancelled {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.pending
                        .push_back(BufferedEntry::Failed { ack, reason });
                    let _ = self.drain_pending(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::Watermark(wm)) => {
                if !self.cancelled {
                    self.pending.push_back(BufferedEntry::Watermark(wm));
                    let _ = self.drain_pending(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::Complete) => {
                self.upstream_complete = true;
                let _ = self.drain_pending(ctx).await;
            }
            FanOutMsg::Data(StageMsg::Cancel) => {
                self.cancel_all(ctx);
            }
            FanOutMsg::Metrics(reply) | FanOutMsg::Data(StageMsg::Metrics(reply)) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            FanOutMsg::DemandRetryTick | FanOutMsg::Data(StageMsg::DemandRetryTick) => {
                self.try_flush_deferred_demand(ctx);
            }
            FanOutMsg::Data(StageMsg::Demand(_) | StageMsg::FlushTimeout { .. }) => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}

/// Broadcast `1 -> N` fan-out stage (Akka Streams `Broadcast` analogue) cloning every item
/// to all live subscribers with slowest-consumer backpressure (`min` demand across live branches).
pub struct BroadcastActor<T, A, Up, Down> {
    upstream: Up,
    downstreams: Vec<Down>,
    alive: Vec<bool>,
    worker_demand: Vec<usize>,
    config: StageConfig,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    pending: VecDeque<BufferedEntry<T, A>>,
    buffered_emits: usize,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, Up, Down> fmt::Debug for BroadcastActor<T, A, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BroadcastActor")
            .field("subscribers", &self.downstreams.len())
            .field("buffered_emits", &self.buffered_emits)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, Up, Down> BroadcastActor<T, A, Up, Down>
where
    T: Clone + 'static,
    A: Clone + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    /// Creates a [`BroadcastActor`] fanning out cloned items to every branch in `downstreams`.
    pub fn new(upstream: Up, downstreams: Vec<Down>, config: StageConfig) -> Self {
        let n = downstreams.len();
        Self {
            upstream,
            downstreams,
            alive: vec![true; n],
            worker_demand: vec![0; n],
            config,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            pending: VecDeque::new(),
            buffered_emits: 0,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn min_live_demand(&self) -> usize {
        self.worker_demand
            .iter()
            .zip(&self.alive)
            .filter(|(_, alive)| **alive)
            .map(|(&d, _)| d)
            .min()
            .unwrap_or(0)
    }

    fn any_alive(&self) -> bool {
        self.alive.iter().any(|&a| a)
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.min_live_demand();
        m.buffered_items = self.buffered_emits;
        m.completed = self.completed;
        m
    }

    fn try_flush_deferred_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        let pending = self.deferred_upstream_demand;
        match self.upstream.try_send_demand(pending) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_GRAPH_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    FanOutMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled || !self.any_alive() {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let needed = self
            .min_live_demand()
            .saturating_sub(self.buffered_emits)
            .min(max_d);
        if self.upstream_inflight <= min_d && needed > self.upstream_inflight {
            let ask = needed - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_pending(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut batch_to_send: Vec<StreamEnvelope<T, A>> = Vec::new();
        while let Some(front) = self.pending.front() {
            match front {
                BufferedEntry::Emit(_) => {
                    if self.min_live_demand() == 0 {
                        break;
                    }
                    let Some(BufferedEntry::Emit(env)) = self.pending.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    for (idx, d) in self.worker_demand.iter_mut().enumerate() {
                        if self.alive[idx] {
                            *d = d.saturating_sub(1);
                        }
                    }
                    batch_to_send.push(env);
                }
                BufferedEntry::Filtered(_)
                | BufferedEntry::Failed { .. }
                | BufferedEntry::Watermark(_) => {
                    if !batch_to_send.is_empty() {
                        let batch = core::mem::take(&mut batch_to_send);
                        self.broadcast_batch(batch).await;
                    }
                    let entry = self.pending.pop_front().expect("front checked");
                    for idx in 0..self.downstreams.len() {
                        if !self.alive[idx] {
                            continue;
                        }
                        let msg = match &entry {
                            BufferedEntry::Filtered(ack) => StageMsg::Filtered(ack.clone()),
                            BufferedEntry::Failed { ack, reason } => StageMsg::FailedItem {
                                ack: ack.clone(),
                                reason: reason.clone(),
                            },
                            BufferedEntry::Watermark(wm) => StageMsg::Watermark(*wm),
                            BufferedEntry::Emit(_) => unreachable!("checked"),
                        };
                        if self.downstreams[idx].send_stage(msg).await.is_err() {
                            self.alive[idx] = false;
                            self.worker_demand[idx] = 0;
                        }
                    }
                }
            }
        }

        if !batch_to_send.is_empty() {
            self.broadcast_batch(batch_to_send).await;
        }

        if !self.any_alive() {
            self.cancel_all(ctx);
            return false;
        }

        if self.upstream_complete && self.pending.is_empty() && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            for (idx, down) in self.downstreams.iter().enumerate() {
                if self.alive[idx] {
                    let _ = down.send_stage(StageMsg::Complete).await;
                }
            }
            ctx.stop();
        }
        true
    }

    async fn broadcast_batch(&mut self, batch: Vec<StreamEnvelope<T, A>>) {
        let count = batch.len() as u64;
        for idx in 0..self.downstreams.len() {
            if !self.alive[idx] {
                continue;
            }
            if self.downstreams[idx]
                .send_stage(StageMsg::Batch(batch.clone()))
                .await
                .is_err()
            {
                self.alive[idx] = false;
                self.worker_demand[idx] = 0;
            } else {
                self.metrics.items_out = self.metrics.items_out.saturating_add(count);
            }
        }
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            self.upstream.send_cancel();
            for (idx, down) in self.downstreams.iter().enumerate() {
                if self.alive[idx] && down.try_send_stage(StageMsg::Cancel).is_err() {
                    down.stop_stage();
                }
            }
            ctx.stop();
        }
    }
}

impl<T, A, Up, Down> Actor for BroadcastActor<T, A, Up, Down>
where
    T: Clone + 'static,
    A: Clone + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    type Msg = FanOutMsg<T, A>;
    type Error = core::convert::Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            FanOutMsg::DemandFrom { index, count } => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                if let Some(slot) = self.worker_demand.get_mut(index)
                    && self.alive.get(index).copied().unwrap_or(false)
                {
                    *slot = slot.saturating_add(count);
                    if self.drain_pending(ctx).await {
                        self.replenish_upstream(ctx);
                    }
                }
            }
            FanOutMsg::CancelFrom { index } => {
                if let Some(a) = self.alive.get_mut(index) {
                    *a = false;
                }
                if let Some(d) = self.worker_demand.get_mut(index) {
                    *d = 0;
                }
                if !self.any_alive() {
                    self.cancel_all(ctx);
                } else if self.drain_pending(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            FanOutMsg::Data(StageMsg::Batch(items)) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                self.upstream_inflight = self.upstream_inflight.saturating_sub(arrived);
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);
                for item in items {
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.pending.push_back(BufferedEntry::Emit(item));
                }
                if self.drain_pending(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            FanOutMsg::Data(StageMsg::Filtered(ack)) => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.pending.push_back(BufferedEntry::Filtered(ack));
                    let _ = self.drain_pending(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::FailedItem { ack, reason }) => {
                if !self.cancelled {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.pending
                        .push_back(BufferedEntry::Failed { ack, reason });
                    let _ = self.drain_pending(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::Watermark(wm)) => {
                if !self.cancelled {
                    self.pending.push_back(BufferedEntry::Watermark(wm));
                    let _ = self.drain_pending(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::Complete) => {
                self.upstream_complete = true;
                let _ = self.drain_pending(ctx).await;
            }
            FanOutMsg::Data(StageMsg::Cancel) => {
                self.cancel_all(ctx);
            }
            FanOutMsg::Metrics(reply) | FanOutMsg::Data(StageMsg::Metrics(reply)) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            FanOutMsg::DemandRetryTick | FanOutMsg::Data(StageMsg::DemandRetryTick) => {
                self.try_flush_deferred_demand(ctx);
            }
            FanOutMsg::Data(StageMsg::Demand(_) | StageMsg::FlushTimeout { .. }) => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}

/// Keyed `1 -> N` routing fan-out stage (Akka Streams `Partition` analogue).
///
/// Routes each item deterministically to `downstreams[partitioner(&item.payload) % N]`
/// with bounded per-partition queues so active partitions continue making progress while
/// any slow partition filling its `max_buffer` cap cleanly backpressures upstream.
pub struct PartitionActor<T, A, F, Up, Down> {
    upstream: Up,
    downstreams: Vec<Down>,
    partitioner: F,
    alive: Vec<bool>,
    sent_complete: Vec<bool>,
    worker_demand: Vec<usize>,
    queues: Vec<VecDeque<BufferedEntry<T, A>>>,
    config: StageConfig,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, F, Up, Down> fmt::Debug for PartitionActor<T, A, F, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionActor")
            .field("partitions", &self.downstreams.len())
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, F, Up, Down> PartitionActor<T, A, F, Up, Down>
where
    T: 'static,
    A: 'static,
    F: Fn(&T) -> usize + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    /// Creates a [`PartitionActor`] routing items across `downstreams` using `partitioner`.
    pub fn new(upstream: Up, downstreams: Vec<Down>, partitioner: F, config: StageConfig) -> Self {
        let n = downstreams.len();
        Self {
            upstream,
            downstreams,
            partitioner,
            alive: vec![true; n],
            sent_complete: vec![false; n],
            worker_demand: vec![0; n],
            queues: (0..n).map(|_| VecDeque::new()).collect(),
            config,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn any_alive(&self) -> bool {
        self.alive.iter().any(|&a| a)
    }

    fn total_buffered(&self) -> usize {
        self.queues.iter().map(VecDeque::len).sum()
    }

    fn max_live_queue(&self) -> usize {
        self.queues
            .iter()
            .zip(&self.alive)
            .filter(|(_, alive)| **alive)
            .map(|(q, _)| q.len())
            .max()
            .unwrap_or(0)
    }

    fn max_live_demand(&self) -> usize {
        self.worker_demand
            .iter()
            .zip(&self.alive)
            .filter(|(_, alive)| **alive)
            .map(|(&d, _)| d)
            .max()
            .unwrap_or(0)
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.max_live_demand();
        m.buffered_items = self.total_buffered();
        m.completed = self.completed;
        m
    }

    fn try_flush_deferred_demand(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        let pending = self.deferred_upstream_demand;
        match self.upstream.try_send_demand(pending) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_GRAPH_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    FanOutMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            }
        }
    }

    fn replenish_upstream(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled || !self.any_alive() {
            return;
        }
        let max_buf = self.config.max_buffer.max(1);
        let headroom = max_buf.saturating_sub(self.max_live_queue());
        if headroom == 0 {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let sum_demand: usize = self
            .worker_demand
            .iter()
            .zip(&self.alive)
            .filter(|(_, a)| **a)
            .fold(0usize, |acc, (&d, _)| acc.saturating_add(d));
        let needed = sum_demand.min(headroom).min(max_d);
        if self.upstream_inflight <= min_d && needed > self.upstream_inflight {
            let ask = needed - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.try_flush_deferred_demand(ctx);
    }

    async fn drain_partitions(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        for idx in 0..self.downstreams.len() {
            if !self.alive[idx] {
                self.queues[idx].clear();
                continue;
            }
            let mut batch = Vec::new();
            while let Some(front) = self.queues[idx].front() {
                match front {
                    BufferedEntry::Emit(_) => {
                        if self.worker_demand[idx] == 0 {
                            break;
                        }
                        let Some(BufferedEntry::Emit(env)) = self.queues[idx].pop_front() else {
                            unreachable!("front checked");
                        };
                        self.worker_demand[idx] = self.worker_demand[idx].saturating_sub(1);
                        batch.push(env);
                    }
                    BufferedEntry::Filtered(_)
                    | BufferedEntry::Failed { .. }
                    | BufferedEntry::Watermark(_) => {
                        if !batch.is_empty() {
                            let count = batch.len() as u64;
                            let send_b = core::mem::take(&mut batch);
                            if self.downstreams[idx]
                                .send_stage(StageMsg::Batch(send_b))
                                .await
                                .is_err()
                            {
                                self.alive[idx] = false;
                                self.worker_demand[idx] = 0;
                                self.queues[idx].clear();
                                break;
                            }
                            self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                        }
                        let msg = match self.queues[idx].pop_front() {
                            Some(BufferedEntry::Filtered(ack)) => StageMsg::Filtered(ack),
                            Some(BufferedEntry::Failed { ack, reason }) => {
                                StageMsg::FailedItem { ack, reason }
                            }
                            Some(BufferedEntry::Watermark(wm)) => StageMsg::Watermark(wm),
                            _ => unreachable!("front checked"),
                        };
                        if self.downstreams[idx].send_stage(msg).await.is_err() {
                            self.alive[idx] = false;
                            self.worker_demand[idx] = 0;
                            self.queues[idx].clear();
                            break;
                        }
                    }
                }
            }
            if !batch.is_empty() && self.alive[idx] {
                let count = batch.len() as u64;
                if self.downstreams[idx]
                    .send_stage(StageMsg::Batch(batch))
                    .await
                    .is_err()
                {
                    self.alive[idx] = false;
                    self.worker_demand[idx] = 0;
                    self.queues[idx].clear();
                } else {
                    self.metrics.items_out = self.metrics.items_out.saturating_add(count);
                }
            }
            if self.upstream_complete
                && self.alive[idx]
                && self.queues[idx].is_empty()
                && !self.sent_complete[idx]
            {
                self.sent_complete[idx] = true;
                let _ = self.downstreams[idx].send_stage(StageMsg::Complete).await;
            }
        }

        if !self.any_alive() {
            self.cancel_all(ctx);
            return false;
        }

        if self.upstream_complete
            && (0..self.downstreams.len()).all(|i| !self.alive[i] || self.sent_complete[i])
            && !self.completed
        {
            self.completed = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            self.upstream.send_cancel();
            for (idx, down) in self.downstreams.iter().enumerate() {
                if self.alive[idx] && down.try_send_stage(StageMsg::Cancel).is_err() {
                    down.stop_stage();
                }
            }
            ctx.stop();
        }
    }
}

impl<T, A, F, Up, Down> Actor for PartitionActor<T, A, F, Up, Down>
where
    T: 'static,
    A: 'static,
    F: Fn(&T) -> usize + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    type Msg = FanOutMsg<T, A>;
    type Error = core::convert::Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            FanOutMsg::DemandFrom { index, count } => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                if let Some(slot) = self.worker_demand.get_mut(index)
                    && self.alive.get(index).copied().unwrap_or(false)
                {
                    *slot = slot.saturating_add(count);
                    if self.drain_partitions(ctx).await {
                        self.replenish_upstream(ctx);
                    }
                }
            }
            FanOutMsg::CancelFrom { index } => {
                if let Some(a) = self.alive.get_mut(index) {
                    *a = false;
                }
                if let Some(d) = self.worker_demand.get_mut(index) {
                    *d = 0;
                }
                if let Some(q) = self.queues.get_mut(index) {
                    q.clear();
                }
                if !self.any_alive() {
                    self.cancel_all(ctx);
                } else if self.drain_partitions(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            FanOutMsg::Data(StageMsg::Batch(items)) => {
                if self.cancelled || items.is_empty() || self.downstreams.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                self.upstream_inflight = self.upstream_inflight.saturating_sub(arrived);
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);
                let n = self.downstreams.len();
                for item in items {
                    let target = (self.partitioner)(&item.payload) % n;
                    if self.alive[target] {
                        self.queues[target].push_back(BufferedEntry::Emit(item));
                    }
                }
                if self.drain_partitions(ctx).await {
                    self.replenish_upstream(ctx);
                }
            }
            FanOutMsg::Data(StageMsg::Filtered(ack)) => {
                if !self.cancelled
                    && let Some(idx) = self.alive.iter().position(|&a| a)
                {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.queues[idx].push_back(BufferedEntry::Filtered(ack));
                    let _ = self.drain_partitions(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::FailedItem { ack, reason }) => {
                if !self.cancelled
                    && let Some(idx) = self.alive.iter().position(|&a| a)
                {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.queues[idx].push_back(BufferedEntry::Failed { ack, reason });
                    let _ = self.drain_partitions(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::Watermark(wm)) => {
                if !self.cancelled {
                    for idx in 0..self.downstreams.len() {
                        if self.alive[idx] {
                            self.queues[idx].push_back(BufferedEntry::Watermark(wm));
                        }
                    }
                    let _ = self.drain_partitions(ctx).await;
                }
            }
            FanOutMsg::Data(StageMsg::Complete) => {
                self.upstream_complete = true;
                let _ = self.drain_partitions(ctx).await;
            }
            FanOutMsg::Data(StageMsg::Cancel) => {
                self.cancel_all(ctx);
            }
            FanOutMsg::Metrics(reply) | FanOutMsg::Data(StageMsg::Metrics(reply)) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            FanOutMsg::DemandRetryTick | FanOutMsg::Data(StageMsg::DemandRetryTick) => {
                self.try_flush_deferred_demand(ctx);
            }
            FanOutMsg::Data(StageMsg::Demand(_) | StageMsg::FlushTimeout { .. }) => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}

/// Protocol accepted by the `N -> 1` fan-in [`MergeActor`].
#[derive(Debug)]
pub enum MergeMsg<T, A = ()> {
    /// Upstream branch `index` sends a [`StageMsg`] wrapped via [`MergeBranchChannel`].
    Branch {
        /// Zero-based upstream branch index.
        index: usize,
        /// Forward message from branch `index`.
        msg: StageMsg<T, A>,
    },
    /// Downstream grants `count` additional demand items.
    Demand(usize),
    /// Downstream cancels the merged stream.
    Cancel,
    /// Queries point-in-time [`StageMetrics`] from this merge stage.
    Metrics(ReplyTo<StageMetrics>),
    /// Internal retry tick for deferred reverse demand.
    DemandRetryTick,
}

/// [`StageChannel`] adapter tagging an upstream branch's output with its `index` for [`MergeActor`].
pub struct MergeBranchChannel<C, T, A> {
    channel: C,
    index: usize,
    _marker: PhantomData<fn(T, A)>,
}

impl<C: Clone, T, A> Clone for MergeBranchChannel<C, T, A> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            index: self.index,
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, T, A> fmt::Debug for MergeBranchChannel<C, T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MergeBranchChannel")
            .field("index", &self.index)
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, T, A> MergeBranchChannel<C, T, A> {
    /// Wraps a [`MergeActor`] channel as branch `index`'s downstream `StageChannel`.
    #[inline]
    pub const fn new(channel: C, index: usize) -> Self {
        Self {
            channel,
            index,
            _marker: PhantomData,
        }
    }
}

impl<C, T, A> StageChannel<StageMsg<T, A>> for MergeBranchChannel<C, T, A>
where
    C: StageChannel<MergeMsg<T, A>>,
    T: 'static,
    A: 'static,
{
    fn send_stage(
        &self,
        msg: StageMsg<T, A>,
    ) -> impl Future<Output = Result<(), SendError<StageMsg<T, A>>>> {
        let ch = self.channel.clone();
        let index = self.index;
        async move {
            ch.send_stage(MergeMsg::Branch { index, msg })
                .await
                .map_err(|err| match err {
                    SendError::Closed(MergeMsg::Branch { msg: inner, .. }) => {
                        SendError::Closed(inner)
                    }
                    SendError::Unavailable => SendError::Unavailable,
                    SendError::Closed(_) => unreachable!("only Branch variant sent"),
                })
        }
    }

    fn try_send_stage(&self, msg: StageMsg<T, A>) -> Result<(), TrySendError<StageMsg<T, A>>> {
        self.channel
            .try_send_stage(MergeMsg::Branch {
                index: self.index,
                msg,
            })
            .map_err(|err| match err {
                TrySendError::Full(MergeMsg::Branch { msg: inner, .. }) => {
                    TrySendError::Full(inner)
                }
                TrySendError::Closed(MergeMsg::Branch { msg: inner, .. }) => {
                    TrySendError::Closed(inner)
                }
                TrySendError::Unavailable => TrySendError::Unavailable,
                _ => unreachable!("only Branch variant sent"),
            })
    }

    fn stop_stage(&self) {
        self.channel.stop_stage();
    }
}

/// [`UpstreamControl`] adapter letting a downstream stage request demand from [`MergeActor`].
pub struct MergeUpstream<C, T, A> {
    channel: C,
    _marker: PhantomData<fn(T, A)>,
}

impl<C: Clone, T, A> Clone for MergeUpstream<C, T, A> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, T, A> fmt::Debug for MergeUpstream<C, T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MergeUpstream")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, T, A> MergeUpstream<C, T, A> {
    /// Wraps a [`MergeActor`] channel as an [`UpstreamControl`].
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, T, A> UpstreamControl for MergeUpstream<C, T, A>
where
    C: StageChannel<MergeMsg<T, A>>,
    T: 'static,
    A: 'static,
{
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>> {
        self.channel
            .try_send_stage(MergeMsg::Demand(demand))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(demand),
                TrySendError::Closed(_) => TrySendError::Closed(demand),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    }

    fn send_cancel(&self) {
        if self.channel.try_send_stage(MergeMsg::Cancel).is_err() {
            self.channel.stop_stage();
        }
    }
}

/// Fair `N -> 1` fan-in stage (Akka Streams `Merge` analogue) conserving total demand across
/// all `N` upstreams and immediately reclaiming unused demand when any branch completes.
pub struct MergeActor<T, A, Up, Down> {
    upstreams: Vec<Up>,
    downstream: Down,
    branch_done: Vec<bool>,
    branch_inflight: Vec<usize>,
    branch_deferred: Vec<usize>,
    branch_watermark: Vec<Option<u64>>,
    emitted_watermark: Option<u64>,
    rr_cursor: usize,
    config: StageConfig,
    downstream_demand: usize,
    out_buffer: VecDeque<BufferedEntry<T, A>>,
    buffered_emits: usize,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, Up, Down> fmt::Debug for MergeActor<T, A, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MergeActor")
            .field("branches", &self.upstreams.len())
            .field("downstream_demand", &self.downstream_demand)
            .field("buffered_emits", &self.buffered_emits)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, Up, Down> MergeActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    /// Creates a [`MergeActor`] combining `upstreams` into a single `downstream` channel.
    pub fn new(upstreams: Vec<Up>, downstream: Down, config: StageConfig) -> Self {
        let n = upstreams.len();
        Self {
            upstreams,
            downstream,
            branch_done: vec![false; n],
            branch_inflight: vec![0; n],
            branch_deferred: vec![0; n],
            branch_watermark: vec![None; n],
            emitted_watermark: None,
            rr_cursor: 0,
            config,
            downstream_demand: 0,
            out_buffer: VecDeque::new(),
            buffered_emits: 0,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn total_inflight(&self) -> usize {
        self.branch_inflight
            .iter()
            .zip(&self.branch_done)
            .filter(|(_, done)| !**done)
            .fold(0usize, |acc, (&d, _)| acc.saturating_add(d))
    }

    fn all_branches_done(&self) -> bool {
        self.branch_done.iter().all(|&d| d)
    }

    fn maybe_advance_merged_watermark(&mut self) {
        let mut min_live: Option<u64> = None;
        for idx in 0..self.upstreams.len() {
            if self.branch_done[idx] {
                continue;
            }
            let Some(wm) = self.branch_watermark[idx] else {
                return;
            };
            min_live = Some(min_live.map_or(wm, |cur| cur.min(wm)));
        }
        if let Some(aligned) = min_live
            && self.emitted_watermark.is_none_or(|prev| aligned > prev)
        {
            self.emitted_watermark = Some(aligned);
            self.out_buffer.push_back(BufferedEntry::Watermark(aligned));
        }
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = self.buffered_emits;
        m.completed = self.completed;
        m
    }

    fn flush_deferred_demands(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed {
            return;
        }
        let mut needs_retry = false;
        for idx in 0..self.upstreams.len() {
            if self.branch_done[idx] || self.branch_deferred[idx] == 0 {
                continue;
            }
            let pending = self.branch_deferred[idx];
            match self.upstreams[idx].try_send_demand(pending) {
                Ok(()) => {
                    self.branch_deferred[idx] = 0;
                }
                Err(TrySendError::Full(_)) => {
                    needs_retry = true;
                }
                Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                    self.branch_deferred[idx] = 0;
                }
            }
        }
        if needs_retry {
            ctx.schedule_once_keyed(
                KEY_GRAPH_DEMAND_RETRY,
                self.config.effective_retry_interval(),
                MergeMsg::DemandRetryTick,
            );
        } else {
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
        }
    }

    fn replenish_upstreams(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed || self.all_branches_done() {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let needed = self
            .downstream_demand
            .saturating_sub(self.buffered_emits)
            .min(max_d);
        let cur_inflight = self.total_inflight();
        let live_indices: Vec<usize> = (0..self.upstreams.len())
            .filter(|&i| !self.branch_done[i])
            .collect();
        let has_starved_branch = live_indices.iter().any(|&i| self.branch_inflight[i] == 0);
        if (cur_inflight <= min_d || has_starved_branch) && needed > cur_inflight && !live_indices.is_empty() {
            let mut to_grant = needed - cur_inflight;
            let live_count = live_indices.len();
            let start = self.rr_cursor % live_count;
            let mut granted_any = false;
            for offset in 0..live_count {
                if to_grant == 0 {
                    break;
                }
                let idx = live_indices[(start + offset) % live_count];
                if self.branch_inflight[idx] == 0 {
                    self.branch_inflight[idx] = self.branch_inflight[idx].saturating_add(1);
                    self.branch_deferred[idx] = self.branch_deferred[idx].saturating_add(1);
                    to_grant -= 1;
                    granted_any = true;
                }
            }
            if to_grant > 0 && cur_inflight <= min_d {
                let base = to_grant / live_count;
                let rem = to_grant % live_count;
                for offset in 0..live_count {
                    let idx = live_indices[(start + offset) % live_count];
                    let grant = base + usize::from(offset < rem);
                    if grant > 0 {
                        self.branch_inflight[idx] = self.branch_inflight[idx].saturating_add(grant);
                        self.branch_deferred[idx] = self.branch_deferred[idx].saturating_add(grant);
                        to_grant = to_grant.saturating_sub(grant);
                        granted_any = true;
                    }
                }
                let _ = to_grant;
            }
            if granted_any {
                self.rr_cursor = (start + 1) % live_count;
            }
        }
        self.flush_deferred_demands(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut emit_batch = Vec::new();
        while let Some(front) = self.out_buffer.front() {
            match front {
                BufferedEntry::Emit(_) => {
                    if self.downstream_demand == 0 {
                        break;
                    }
                    let Some(BufferedEntry::Emit(env)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                BufferedEntry::Filtered(_)
                | BufferedEntry::Failed { .. }
                | BufferedEntry::Watermark(_) => {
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
                        Some(BufferedEntry::Filtered(ack)) => StageMsg::Filtered(ack),
                        Some(BufferedEntry::Failed { ack, reason }) => {
                            StageMsg::FailedItem { ack, reason }
                        }
                        Some(BufferedEntry::Watermark(wm)) => StageMsg::Watermark(wm),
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

        if self.all_branches_done() && self.out_buffer.is_empty() && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_GRAPH_DEMAND_RETRY);
            for (idx, up) in self.upstreams.iter().enumerate() {
                if !self.branch_done[idx] {
                    up.send_cancel();
                }
            }
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<T, A, Up, Down> Actor for MergeActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    type Msg = MergeMsg<T, A>;
    type Error = core::convert::Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            MergeMsg::Demand(count) => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                self.downstream_demand = self.downstream_demand.saturating_add(count);
                if self.drain_downstream(ctx).await {
                    self.replenish_upstreams(ctx);
                }
            }
            MergeMsg::Branch {
                index,
                msg: StageMsg::Batch(items),
            } => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                let arrived = items.len();
                if let Some(slot) = self.branch_inflight.get_mut(index) {
                    *slot = slot.saturating_sub(arrived);
                }
                self.metrics.items_in = self.metrics.items_in.saturating_add(arrived as u64);
                for item in items {
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.out_buffer.push_back(BufferedEntry::Emit(item));
                }
                if self.drain_downstream(ctx).await {
                    self.replenish_upstreams(ctx);
                }
            }
            MergeMsg::Branch {
                msg: StageMsg::Filtered(ack),
                ..
            } => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.out_buffer.push_back(BufferedEntry::Filtered(ack));
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MergeMsg::Branch {
                msg: StageMsg::FailedItem { ack, reason },
                ..
            } => {
                if !self.cancelled {
                    self.metrics.items_failed = self.metrics.items_failed.saturating_add(1);
                    self.out_buffer
                        .push_back(BufferedEntry::Failed { ack, reason });
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MergeMsg::Branch {
                index,
                msg: StageMsg::Watermark(wm),
            } => {
                if !self.cancelled {
                    if let Some(slot) = self.branch_watermark.get_mut(index) {
                        *slot = Some(slot.map_or(wm, |prev| prev.max(wm)));
                    }
                    self.maybe_advance_merged_watermark();
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MergeMsg::Branch {
                index,
                msg: StageMsg::Complete,
            } => {
                if let Some(done) = self.branch_done.get_mut(index) {
                    *done = true;
                }
                if let Some(slot) = self.branch_inflight.get_mut(index) {
                    *slot = 0;
                }
                if let Some(def) = self.branch_deferred.get_mut(index) {
                    *def = 0;
                }
                self.maybe_advance_merged_watermark();
                if self.drain_downstream(ctx).await {
                    self.replenish_upstreams(ctx);
                }
            }
            MergeMsg::Branch {
                msg: StageMsg::Cancel,
                ..
            }
            | MergeMsg::Cancel => {
                self.cancel_all(ctx);
            }
            MergeMsg::Metrics(reply)
            | MergeMsg::Branch {
                msg: StageMsg::Metrics(reply),
                ..
            } => {
                let _ = reply.send(self.snapshot_metrics());
            }
            MergeMsg::DemandRetryTick
            | MergeMsg::Branch {
                msg: StageMsg::DemandRetryTick,
                ..
            } => {
                self.flush_deferred_demands(ctx);
            }
            MergeMsg::Branch {
                msg: StageMsg::Demand(_) | StageMsg::FlushTimeout { .. },
                ..
            } => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}

struct LocalKillSwitchState {
    triggered: bool,
    callbacks: Vec<Box<dyn FnOnce()>>,
}

/// Shard-local coordinated shutdown switch (Akka Streams `SharedKillSwitch` local analogue).
///
/// Attaching multiple [`LocalPipelineHandle`]s allows a single [`Self::shutdown`] call to
/// cancel every attached pipeline simultaneously. Pipelines attached *after* [`Self::shutdown`]
/// has already fired are cancelled immediately upon attachment.
#[derive(Clone)]
pub struct LocalKillSwitch {
    inner: Rc<RefCell<LocalKillSwitchState>>,
}

impl Default for LocalKillSwitch {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for LocalKillSwitch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.borrow();
        f.debug_struct("LocalKillSwitch")
            .field("triggered", &state.triggered)
            .field("attached", &state.callbacks.len())
            .finish()
    }
}

impl LocalKillSwitch {
    /// Creates an armed [`LocalKillSwitch`].
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(LocalKillSwitchState {
                triggered: false,
                callbacks: Vec::new(),
            })),
        }
    }

    /// Attaches a [`LocalPipelineHandle`] to this kill switch.
    pub fn attach(&self, handle: &LocalPipelineHandle) {
        let cb = handle.cancel_callback();
        self.attach_fn(move || cb());
    }

    /// Attaches an arbitrary cancel callback invoked when [`Self::shutdown`] triggers.
    pub fn attach_fn(&self, cancel: impl FnOnce() + 'static) {
        let already_triggered = {
            let mut state = self.inner.borrow_mut();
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

    /// Triggers cancellation across all attached pipelines (idempotent; releases borrows before callbacks).
    pub fn shutdown(&self) {
        let callbacks = {
            let mut state = self.inner.borrow_mut();
            state.triggered = true;
            core::mem::take(&mut state.callbacks)
        };
        for cb in callbacks {
            cb();
        }
    }

    /// Returns `true` if [`Self::shutdown`] has been triggered.
    #[inline]
    pub fn is_triggered(&self) -> bool {
        self.inner.borrow().triggered
    }

    /// Returns the number of currently pending attached callbacks.
    #[inline]
    pub fn attached_count(&self) -> usize {
        self.inner.borrow().callbacks.len()
    }
}
