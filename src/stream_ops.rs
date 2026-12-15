//! Secondary Akka Streams graph, smoothing, imperative-queue, and backoff-recovery stages
//! (`#![no_std]`):
//!
//! - [`ZipActor`]: Lockstep `(L, R)` pairing from two heterogeneous upstream streams with
//!   automatic opposite-side cancellation on first EOF and aligned `min` watermark propagation.
//! - [`ConcatActor`]: Sequential `N -> 1` concatenation draining branch `0`, then `1`, ..., `N-1`
//!   in strict order while keeping inactive branches paused at `0` demand.
//! - [`ConflateActor`]: O(1)-memory lossy/summarizing burst folder smoothing fast producers
//!   ahead of slow downstream consumers.
//! - [`ExtrapolateActor`]: Keeps fast downstream consumers fed by extrapolating from the last
//!   observed upstream value during silent intervals while respecting upstream completion.
//! - [`LocalSourceQueue`] & [`LocalQueueProducer`]: Imperative push-into-stream bridge
//!   (`Akka Streams::Source.queue`) supporting `Backpressure` (multi-waiter async `offer().await`
//!   with woken-drop handoff), `DropOldest`, and `DropNewest`.
//! - [`RestartProducer`] & [`RestartSourceConfig`]: Automatic exponential-backoff producer
//!   recovery (`Akka Streams::RestartSource.withBackoff`) preserving downstream stages.

use alloc::{
    collections::VecDeque,
    rc::Rc,
    string::String,
    vec,
    vec::Vec,
};
use core::{
    cell::RefCell,
    convert::Infallible,
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

use crate::{
    actor::{Actor, ActorContext},
    error::{ExitReason, SendError, TrySendError},
    refs::LocalRef,
    reply::ReplyTo,
    runtime::ActorRuntime,
    stream::{
        ProduceOutput, ProducerMsg, StageChannel, StageConfig, StageMetrics, StageMsg,
        StageProducer, StreamEnvelope, UpstreamControl,
    },
    stream_graph::MergeMsg,
};

const KEY_OPS_DEMAND_RETRY: &str = "stream.ops.demand_retry";
const KEY_EXTRAPOLATE_TICK: &str = "stream.extrapolate.tick";

/// Protocol accepted by the lockstep 2-input [`ZipActor`].
#[derive(Debug)]
pub enum ZipMsg<L, R, AL = (), AR = ()> {
    /// Forward message from the left upstream wrapped via [`ZipLeftChannel`].
    Left(StageMsg<L, AL>),
    /// Forward message from the right upstream wrapped via [`ZipRightChannel`].
    Right(StageMsg<R, AR>),
    /// Downstream grants `count` additional paired output demand.
    Demand(usize),
    /// Downstream cancels the zipped stream.
    Cancel,
    /// Queries point-in-time [`StageMetrics`] from this zip stage.
    Metrics(ReplyTo<StageMetrics>),
    /// Internal retry tick for deferred reverse demand.
    DemandRetryTick,
}

type ZipPhantom<L, R, AL, AR> = PhantomData<fn(L, R, AL, AR)>;

/// [`StageChannel`] adapter targeting the left input of a [`ZipActor`].
pub struct ZipLeftChannel<C, L, R, AL, AR> {
    channel: C,
    _marker: ZipPhantom<L, R, AL, AR>,
}

impl<C: Clone, L, R, AL, AR> Clone for ZipLeftChannel<C, L, R, AL, AR> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, L, R, AL, AR> fmt::Debug for ZipLeftChannel<C, L, R, AL, AR> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZipLeftChannel")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, L, R, AL, AR> ZipLeftChannel<C, L, R, AL, AR> {
    /// Wraps a [`ZipActor`] channel as the left upstream's downstream channel.
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, L, R, AL, AR> StageChannel<StageMsg<L, AL>> for ZipLeftChannel<C, L, R, AL, AR>
where
    C: StageChannel<ZipMsg<L, R, AL, AR>>,
    L: 'static,
    R: 'static,
    AL: 'static,
    AR: 'static,
{
    fn send_stage(
        &self,
        msg: StageMsg<L, AL>,
    ) -> impl Future<Output = Result<(), SendError<StageMsg<L, AL>>>> {
        let ch = self.channel.clone();
        async move {
            ch.send_stage(ZipMsg::Left(msg))
                .await
                .map_err(|err| match err {
                    SendError::Closed(ZipMsg::Left(inner)) => SendError::Closed(inner),
                    SendError::Unavailable => SendError::Unavailable,
                    SendError::Closed(_) => unreachable!("only Left variant sent"),
                })
        }
    }

    fn try_send_stage(&self, msg: StageMsg<L, AL>) -> Result<(), TrySendError<StageMsg<L, AL>>> {
        self.channel
            .try_send_stage(ZipMsg::Left(msg))
            .map_err(|err| match err {
                TrySendError::Full(ZipMsg::Left(inner)) => TrySendError::Full(inner),
                TrySendError::Closed(ZipMsg::Left(inner)) => TrySendError::Closed(inner),
                TrySendError::Unavailable => TrySendError::Unavailable,
                _ => unreachable!("only Left variant sent"),
            })
    }

    fn stop_stage(&self) {
        self.channel.stop_stage();
    }
}

/// [`StageChannel`] adapter targeting the right input of a [`ZipActor`].
pub struct ZipRightChannel<C, L, R, AL, AR> {
    channel: C,
    _marker: ZipPhantom<L, R, AL, AR>,
}

impl<C: Clone, L, R, AL, AR> Clone for ZipRightChannel<C, L, R, AL, AR> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, L, R, AL, AR> fmt::Debug for ZipRightChannel<C, L, R, AL, AR> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZipRightChannel")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, L, R, AL, AR> ZipRightChannel<C, L, R, AL, AR> {
    /// Wraps a [`ZipActor`] channel as the right upstream's downstream channel.
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, L, R, AL, AR> StageChannel<StageMsg<R, AR>> for ZipRightChannel<C, L, R, AL, AR>
where
    C: StageChannel<ZipMsg<L, R, AL, AR>>,
    L: 'static,
    R: 'static,
    AL: 'static,
    AR: 'static,
{
    fn send_stage(
        &self,
        msg: StageMsg<R, AR>,
    ) -> impl Future<Output = Result<(), SendError<StageMsg<R, AR>>>> {
        let ch = self.channel.clone();
        async move {
            ch.send_stage(ZipMsg::Right(msg))
                .await
                .map_err(|err| match err {
                    SendError::Closed(ZipMsg::Right(inner)) => SendError::Closed(inner),
                    SendError::Unavailable => SendError::Unavailable,
                    SendError::Closed(_) => unreachable!("only Right variant sent"),
                })
        }
    }

    fn try_send_stage(&self, msg: StageMsg<R, AR>) -> Result<(), TrySendError<StageMsg<R, AR>>> {
        self.channel
            .try_send_stage(ZipMsg::Right(msg))
            .map_err(|err| match err {
                TrySendError::Full(ZipMsg::Right(inner)) => TrySendError::Full(inner),
                TrySendError::Closed(ZipMsg::Right(inner)) => TrySendError::Closed(inner),
                TrySendError::Unavailable => TrySendError::Unavailable,
                _ => unreachable!("only Right variant sent"),
            })
    }

    fn stop_stage(&self) {
        self.channel.stop_stage();
    }
}

/// [`UpstreamControl`] adapter letting a downstream stage request paired demand from [`ZipActor`].
pub struct ZipUpstream<C, L, R, AL, AR> {
    channel: C,
    _marker: ZipPhantom<L, R, AL, AR>,
}

impl<C: Clone, L, R, AL, AR> Clone for ZipUpstream<C, L, R, AL, AR> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            _marker: PhantomData,
        }
    }
}

impl<C: fmt::Debug, L, R, AL, AR> fmt::Debug for ZipUpstream<C, L, R, AL, AR> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZipUpstream")
            .field("channel", &self.channel)
            .finish()
    }
}

impl<C, L, R, AL, AR> ZipUpstream<C, L, R, AL, AR> {
    /// Wraps a [`ZipActor`] channel as an [`UpstreamControl`].
    #[inline]
    pub const fn new(channel: C) -> Self {
        Self {
            channel,
            _marker: PhantomData,
        }
    }
}

impl<C, L, R, AL, AR> UpstreamControl for ZipUpstream<C, L, R, AL, AR>
where
    C: StageChannel<ZipMsg<L, R, AL, AR>>,
    L: 'static,
    R: 'static,
    AL: 'static,
    AR: 'static,
{
    fn try_send_demand(&self, demand: usize) -> Result<(), TrySendError<usize>> {
        self.channel
            .try_send_stage(ZipMsg::Demand(demand))
            .map_err(|err| match err {
                TrySendError::Full(_) => TrySendError::Full(demand),
                TrySendError::Closed(_) => TrySendError::Closed(demand),
                TrySendError::Unavailable => TrySendError::Unavailable,
            })
    }

    fn send_cancel(&self) {
        if self.channel.try_send_stage(ZipMsg::Cancel).is_err() {
            self.channel.stop_stage();
        }
    }
}

/// Lockstep `2 -> 1` zip stage (Akka Streams `Zip`) emitting `(L, R)` pairs and cancelling
/// the opposite upstream automatically as soon as either input finishes with an empty buffer.
pub struct ZipActor<L, R, AL, AR, UpL, UpR, Down> {
    left_up: UpL,
    right_up: UpR,
    downstream: Down,
    config: StageConfig,
    downstream_demand: usize,
    left_buf: VecDeque<StreamEnvelope<L, AL>>,
    right_buf: VecDeque<StreamEnvelope<R, AR>>,
    left_inflight: usize,
    right_inflight: usize,
    left_deferred: usize,
    right_deferred: usize,
    left_done: bool,
    right_done: bool,
    left_wm: Option<u64>,
    right_wm: Option<u64>,
    emitted_wm: Option<u64>,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<L, R, AL, AR, UpL, UpR, Down> fmt::Debug for ZipActor<L, R, AL, AR, UpL, UpR, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZipActor")
            .field("left_buf", &self.left_buf.len())
            .field("right_buf", &self.right_buf.len())
            .field("downstream_demand", &self.downstream_demand)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<L, R, AL, AR, UpL, UpR, Down> ZipActor<L, R, AL, AR, UpL, UpR, Down>
where
    L: 'static,
    R: 'static,
    AL: 'static,
    AR: 'static,
    UpL: UpstreamControl,
    UpR: UpstreamControl,
    Down: StageChannel<StageMsg<(L, R), (AL, AR)>>,
{
    /// Creates a new [`ZipActor`] pairing `left_up` and `right_up` into `downstream`.
    pub fn new(left_up: UpL, right_up: UpR, downstream: Down, config: StageConfig) -> Self {
        Self {
            left_up,
            right_up,
            downstream,
            config,
            downstream_demand: 0,
            left_buf: VecDeque::new(),
            right_buf: VecDeque::new(),
            left_inflight: 0,
            right_inflight: 0,
            left_deferred: 0,
            right_deferred: 0,
            left_done: false,
            right_done: false,
            left_wm: None,
            right_wm: None,
            emitted_wm: None,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = self.left_buf.len().saturating_add(self.right_buf.len());
        m.completed = self.completed;
        m
    }

    fn flush_deferred(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed {
            return;
        }
        let mut retry = false;
        if !self.left_done && self.left_deferred > 0 {
            match self.left_up.try_send_demand(self.left_deferred) {
                Ok(()) => self.left_deferred = 0,
                Err(TrySendError::Full(_)) => retry = true,
                Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                    self.left_deferred = 0;
                }
            }
        }
        if !self.right_done && self.right_deferred > 0 {
            match self.right_up.try_send_demand(self.right_deferred) {
                Ok(()) => self.right_deferred = 0,
                Err(TrySendError::Full(_)) => retry = true,
                Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                    self.right_deferred = 0;
                }
            }
        }
        if retry {
            ctx.schedule_once_keyed(
                KEY_OPS_DEMAND_RETRY,
                self.config.effective_retry_interval(),
                ZipMsg::DemandRetryTick,
            );
        } else {
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
        }
    }

    fn replenish(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed || self.downstream_demand == 0 {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let target = self.downstream_demand.min(max_d);

        if !self.left_done {
            let have = self.left_buf.len().saturating_add(self.left_inflight);
            if have <= min_d && target > have {
                let ask = target - have;
                self.left_inflight = self.left_inflight.saturating_add(ask);
                self.left_deferred = self.left_deferred.saturating_add(ask);
            }
        }
        if !self.right_done {
            let have = self.right_buf.len().saturating_add(self.right_inflight);
            if have <= min_d && target > have {
                let ask = target - have;
                self.right_inflight = self.right_inflight.saturating_add(ask);
                self.right_deferred = self.right_deferred.saturating_add(ask);
            }
        }
        self.flush_deferred(ctx);
    }

    async fn emit_pairs(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut batch = Vec::new();
        while self.downstream_demand > 0 && !self.left_buf.is_empty() && !self.right_buf.is_empty()
        {
            let l = self.left_buf.pop_front().expect("checked non-empty");
            let r = self.right_buf.pop_front().expect("checked non-empty");
            self.downstream_demand = self.downstream_demand.saturating_sub(1);
            let ts = match (l.event_time_ms, r.event_time_ms) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) | (None, Some(a)) => Some(a),
                (None, None) => None,
            };
            let mut env = StreamEnvelope::with_ack((l.payload, r.payload), (l.ack, r.ack))
                .with_batch_key(l.batch_key);
            if let Some(t) = ts {
                env = env.with_event_time_ms(t);
            }
            batch.push(env);
        }

        if !batch.is_empty() {
            let count = batch.len() as u64;
            if self.downstream.send_stage(StageMsg::Batch(batch)).await.is_err() {
                self.cancel_all(ctx);
                return false;
            }
            self.metrics.items_out = self.metrics.items_out.saturating_add(count);
        }

        if let (Some(lw), Some(rw)) = (self.left_wm, self.right_wm) {
            let aligned = lw.min(rw);
            if self.emitted_wm.is_none_or(|prev| aligned > prev) {
                self.emitted_wm = Some(aligned);
                if self
                    .downstream
                    .send_stage(StageMsg::Watermark(aligned))
                    .await
                    .is_err()
                {
                    self.cancel_all(ctx);
                    return false;
                }
            }
        }

        let left_exhausted = self.left_done && self.left_buf.is_empty();
        let right_exhausted = self.right_done && self.right_buf.is_empty();
        if (left_exhausted || right_exhausted) && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            if !self.left_done {
                self.left_up.send_cancel();
            }
            if !self.right_done {
                self.right_up.send_cancel();
            }
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            if !self.left_done {
                self.left_up.send_cancel();
            }
            if !self.right_done {
                self.right_up.send_cancel();
            }
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<L, R, AL, AR, UpL, UpR, Down> Actor for ZipActor<L, R, AL, AR, UpL, UpR, Down>
where
    L: 'static,
    R: 'static,
    AL: 'static,
    AR: 'static,
    UpL: UpstreamControl,
    UpR: UpstreamControl,
    Down: StageChannel<StageMsg<(L, R), (AL, AR)>>,
{
    type Msg = ZipMsg<L, R, AL, AR>;
    type Error = Infallible;

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        match msg {
            ZipMsg::Demand(count) => {
                if count == 0 || self.completed || self.cancelled {
                    return Ok(());
                }
                self.downstream_demand = self.downstream_demand.saturating_add(count);
                if self.emit_pairs(ctx).await {
                    self.replenish(ctx);
                }
            }
            ZipMsg::Left(StageMsg::Batch(items)) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                self.left_inflight = self.left_inflight.saturating_sub(items.len());
                self.metrics.items_in = self.metrics.items_in.saturating_add(items.len() as u64);
                self.left_buf.extend(items);
                if self.emit_pairs(ctx).await {
                    self.replenish(ctx);
                }
            }
            ZipMsg::Right(StageMsg::Batch(items)) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                self.right_inflight = self.right_inflight.saturating_sub(items.len());
                self.metrics.items_in = self.metrics.items_in.saturating_add(items.len() as u64);
                self.right_buf.extend(items);
                if self.emit_pairs(ctx).await {
                    self.replenish(ctx);
                }
            }
            ZipMsg::Left(StageMsg::Watermark(wm)) => {
                self.left_wm = Some(self.left_wm.map_or(wm, |p| p.max(wm)));
                let _ = self.emit_pairs(ctx).await;
            }
            ZipMsg::Right(StageMsg::Watermark(wm)) => {
                self.right_wm = Some(self.right_wm.map_or(wm, |p| p.max(wm)));
                let _ = self.emit_pairs(ctx).await;
            }
            ZipMsg::Left(StageMsg::Complete) => {
                self.left_done = true;
                self.left_inflight = 0;
                self.left_deferred = 0;
                let _ = self.emit_pairs(ctx).await;
            }
            ZipMsg::Right(StageMsg::Complete) => {
                self.right_done = true;
                self.right_inflight = 0;
                self.right_deferred = 0;
                let _ = self.emit_pairs(ctx).await;
            }
            ZipMsg::Left(StageMsg::Cancel)
            | ZipMsg::Right(StageMsg::Cancel)
            | ZipMsg::Cancel => {
                self.cancel_all(ctx);
            }
            ZipMsg::Metrics(reply)
            | ZipMsg::Left(StageMsg::Metrics(reply))
            | ZipMsg::Right(StageMsg::Metrics(reply)) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            ZipMsg::DemandRetryTick
            | ZipMsg::Left(StageMsg::DemandRetryTick)
            | ZipMsg::Right(StageMsg::DemandRetryTick) => {
                self.flush_deferred(ctx);
            }
            ZipMsg::Left(_) | ZipMsg::Right(_) => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}

enum ConcatEntry<T, A> {
    Emit(StreamEnvelope<T, A>),
    Filtered(A),
    Failed { ack: A, reason: String },
    Watermark(u64),
}

/// Strict sequential `N -> 1` concatenation stage (Akka Streams `Concat`), reusing
/// [`MergeMsg`] / [`crate::MergeBranchChannel`] / [`crate::MergeUpstream`].
///
/// Drains upstream `0` completely to EOF before requesting a single item from upstream `1`,
/// keeping inactive branches paused at zero demand.
pub struct ConcatActor<T, A, Up, Down> {
    upstreams: Vec<Up>,
    downstream: Down,
    active_index: usize,
    branch_done: Vec<bool>,
    active_inflight: usize,
    active_deferred: usize,
    config: StageConfig,
    downstream_demand: usize,
    out_buffer: VecDeque<ConcatEntry<T, A>>,
    buffered_emits: usize,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, Up, Down> fmt::Debug for ConcatActor<T, A, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConcatActor")
            .field("branches", &self.upstreams.len())
            .field("active_index", &self.active_index)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, Up, Down> ConcatActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    /// Creates a [`ConcatActor`] concatenating `upstreams` strictly in index order `0..N`.
    pub fn new(upstreams: Vec<Up>, downstream: Down, config: StageConfig) -> Self {
        let n = upstreams.len();
        Self {
            upstreams,
            downstream,
            active_index: 0,
            branch_done: vec![false; n],
            active_inflight: 0,
            active_deferred: 0,
            config,
            downstream_demand: 0,
            out_buffer: VecDeque::new(),
            buffered_emits: 0,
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

    fn advance_active(&mut self) {
        while self.active_index < self.upstreams.len() && self.branch_done[self.active_index] {
            self.active_index += 1;
            self.active_inflight = 0;
            self.active_deferred = 0;
        }
    }

    fn flush_deferred(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed {
            return;
        }
        self.advance_active();
        if self.active_index >= self.upstreams.len() || self.active_deferred == 0 {
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            return;
        }
        match self.upstreams[self.active_index].try_send_demand(self.active_deferred) {
            Ok(()) => {
                self.active_deferred = 0;
                ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_OPS_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    MergeMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.active_deferred = 0;
                ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            }
        }
    }

    fn replenish(&mut self, ctx: &mut ActorContext<Self>) {
        if self.cancelled || self.completed {
            return;
        }
        self.advance_active();
        if self.active_index >= self.upstreams.len() {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let needed = self
            .downstream_demand
            .saturating_sub(self.buffered_emits)
            .min(max_d);
        if self.active_inflight <= min_d && needed > self.active_inflight {
            let ask = needed - self.active_inflight;
            self.active_inflight = self.active_inflight.saturating_add(ask);
            self.active_deferred = self.active_deferred.saturating_add(ask);
        }
        self.flush_deferred(ctx);
    }

    async fn drain_downstream(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut emit_batch = Vec::new();
        while let Some(front) = self.out_buffer.front() {
            match front {
                ConcatEntry::Emit(_) => {
                    if self.downstream_demand == 0 {
                        break;
                    }
                    let Some(ConcatEntry::Emit(env)) = self.out_buffer.pop_front() else {
                        unreachable!("front checked");
                    };
                    self.buffered_emits = self.buffered_emits.saturating_sub(1);
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    emit_batch.push(env);
                }
                ConcatEntry::Filtered(_)
                | ConcatEntry::Failed { .. }
                | ConcatEntry::Watermark(_) => {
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
                        Some(ConcatEntry::Filtered(ack)) => StageMsg::Filtered(ack),
                        Some(ConcatEntry::Failed { ack, reason }) => {
                            StageMsg::FailedItem { ack, reason }
                        }
                        Some(ConcatEntry::Watermark(wm)) => StageMsg::Watermark(wm),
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

        self.advance_active();
        if self.active_index >= self.upstreams.len() && self.out_buffer.is_empty() && !self.completed
        {
            self.completed = true;
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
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

impl<T, A, Up, Down> Actor for ConcatActor<T, A, Up, Down>
where
    T: 'static,
    A: 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, A>>,
{
    type Msg = MergeMsg<T, A>;
    type Error = Infallible;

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
                    self.replenish(ctx);
                }
            }
            MergeMsg::Branch {
                index,
                msg: StageMsg::Batch(items),
            } => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                if index == self.active_index {
                    self.active_inflight = self.active_inflight.saturating_sub(items.len());
                }
                self.metrics.items_in = self.metrics.items_in.saturating_add(items.len() as u64);
                for item in items {
                    self.buffered_emits = self.buffered_emits.saturating_add(1);
                    self.out_buffer.push_back(ConcatEntry::Emit(item));
                }
                if self.drain_downstream(ctx).await {
                    self.replenish(ctx);
                }
            }
            MergeMsg::Branch {
                msg: StageMsg::Filtered(ack),
                ..
            } => {
                if !self.cancelled {
                    self.metrics.items_filtered = self.metrics.items_filtered.saturating_add(1);
                    self.out_buffer.push_back(ConcatEntry::Filtered(ack));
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
                        .push_back(ConcatEntry::Failed { ack, reason });
                    let _ = self.drain_downstream(ctx).await;
                }
            }
            MergeMsg::Branch {
                msg: StageMsg::Watermark(wm),
                ..
            } => {
                if !self.cancelled {
                    self.out_buffer.push_back(ConcatEntry::Watermark(wm));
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
                if index == self.active_index {
                    self.advance_active();
                }
                if self.drain_downstream(ctx).await {
                    self.replenish(ctx);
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
                self.flush_deferred(ctx);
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

/// O(1)-memory burst-folding smoothing stage (Akka Streams `Conflate`).
///
/// Continuously pulls from a fast upstream even when `downstream_demand == 0`, folding excess
/// items into a single summary `S` via `seed` and `aggregate` until downstream asks for the next
/// summary.
pub struct ConflateActor<T, S, A, SeedFn, AggFn, Up, Down> {
    seed: SeedFn,
    aggregate: AggFn,
    upstream: Up,
    downstream: Down,
    config: StageConfig,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    summary: Option<StreamEnvelope<S, ()>>,
    pending_wm: Option<u64>,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
    _marker: PhantomData<fn(T, A)>,
}

impl<T, S, A, SeedFn, AggFn, Up, Down> fmt::Debug
    for ConflateActor<T, S, A, SeedFn, AggFn, Up, Down>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConflateActor")
            .field("has_summary", &self.summary.is_some())
            .field("downstream_demand", &self.downstream_demand)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, S, A, SeedFn, AggFn, Up, Down> ConflateActor<T, S, A, SeedFn, AggFn, Up, Down>
where
    T: 'static,
    S: 'static,
    A: 'static,
    SeedFn: FnMut(T) -> S + 'static,
    AggFn: FnMut(S, T) -> S + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<S, ()>>,
{
    /// Creates a [`ConflateActor`] folding bursts with `seed` (first item) and `aggregate` (subsequent).
    pub fn new(
        seed: SeedFn,
        aggregate: AggFn,
        upstream: Up,
        downstream: Down,
        config: StageConfig,
    ) -> Self {
        Self {
            seed,
            aggregate,
            upstream,
            downstream,
            config,
            downstream_demand: 0,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            summary: None,
            pending_wm: None,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
            _marker: PhantomData,
        }
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = usize::from(self.summary.is_some());
        m.completed = self.completed;
        m
    }

    fn flush_deferred(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        match self.upstream.try_send_demand(self.deferred_upstream_demand) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_OPS_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    StageMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            }
        }
    }

    fn replenish_always(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        if self.upstream_inflight <= min_d && self.upstream_inflight < max_d {
            let ask = max_d - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.flush_deferred(ctx);
    }

    async fn emit_if_ready(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        if self.downstream_demand > 0
            && let Some(env) = self.summary.take()
        {
            self.downstream_demand = self.downstream_demand.saturating_sub(1);
            if self
                .downstream
                .send_stage(StageMsg::Batch(vec![env]))
                .await
                .is_err()
            {
                self.cancel_all(ctx);
                return false;
            }
            self.metrics.items_out = self.metrics.items_out.saturating_add(1);
        }

        if self.summary.is_none()
            && let Some(wm) = self.pending_wm.take()
            && self.downstream.send_stage(StageMsg::Watermark(wm)).await.is_err()
        {
            self.cancel_all(ctx);
            return false;
        }

        if self.upstream_complete && self.summary.is_none() && !self.completed {
            self.completed = true;
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        }
        true
    }

    fn cancel_all(&mut self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled {
            self.cancelled = true;
            ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            self.upstream.send_cancel();
            if self.downstream.try_send_stage(StageMsg::Cancel).is_err() {
                self.downstream.stop_stage();
            }
            ctx.stop();
        }
    }
}

impl<T, S, A, SeedFn, AggFn, Up, Down> Actor for ConflateActor<T, S, A, SeedFn, AggFn, Up, Down>
where
    T: 'static,
    S: 'static,
    A: 'static,
    SeedFn: FnMut(T) -> S + 'static,
    AggFn: FnMut(S, T) -> S + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<S, ()>>,
{
    type Msg = StageMsg<T, A>;
    type Error = Infallible;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
        self.replenish_always(ctx);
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
                if self.emit_if_ready(ctx).await {
                    self.replenish_always(ctx);
                }
            }
            StageMsg::Batch(items) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                self.upstream_inflight = self.upstream_inflight.saturating_sub(items.len());
                self.metrics.items_in = self.metrics.items_in.saturating_add(items.len() as u64);
                for env in items {
                    let ts = env.event_time_ms;
                    let key = env.batch_key;
                    let next_summary = match self.summary.take() {
                        None => (self.seed)(env.payload),
                        Some(prev) => (self.aggregate)(prev.payload, env.payload),
                    };
                    let mut out_env = StreamEnvelope::new(next_summary).with_batch_key(key);
                    if let Some(t) = ts {
                        out_env = out_env.with_event_time_ms(t);
                    }
                    self.summary = Some(out_env);
                }
                if self.emit_if_ready(ctx).await {
                    self.replenish_always(ctx);
                }
            }
            StageMsg::Watermark(wm) => {
                if !self.cancelled {
                    self.pending_wm = Some(self.pending_wm.map_or(wm, |p| p.max(wm)));
                    let _ = self.emit_if_ready(ctx).await;
                }
            }
            StageMsg::Complete => {
                self.upstream_complete = true;
                let _ = self.emit_if_ready(ctx).await;
            }
            StageMsg::Cancel => {
                self.cancel_all(ctx);
            }
            StageMsg::Metrics(reply) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            StageMsg::DemandRetryTick => {
                self.flush_deferred(ctx);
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

/// Fast-consumer smoothing stage (Akka Streams `Extrapolate`) synthesizing fallback items from
/// the most recently observed upstream value whenever downstream has demand and upstream is quiet.
pub struct ExtrapolateActor<T, A, ExtrapFn, Up, Down> {
    extrapolate: ExtrapFn,
    upstream: Up,
    downstream: Down,
    config: StageConfig,
    extrapolate_interval: Duration,
    last_value: Option<T>,
    downstream_demand: usize,
    upstream_inflight: usize,
    deferred_upstream_demand: usize,
    fresh_buf: VecDeque<StreamEnvelope<T, A>>,
    pending_wm: Option<u64>,
    upstream_complete: bool,
    completed: bool,
    cancelled: bool,
    metrics: StageMetrics,
}

impl<T, A, ExtrapFn, Up, Down> fmt::Debug for ExtrapolateActor<T, A, ExtrapFn, Up, Down> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtrapolateActor")
            .field("has_last_value", &self.last_value.is_some())
            .field("downstream_demand", &self.downstream_demand)
            .field("completed", &self.completed)
            .finish()
    }
}

impl<T, A, ExtrapFn, Up, Down> ExtrapolateActor<T, A, ExtrapFn, Up, Down>
where
    T: Clone + 'static,
    A: 'static,
    ExtrapFn: FnMut(&T) -> T + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, ()>>,
{
    /// Creates an [`ExtrapolateActor`] emitting synthesized values every `extrapolate_interval`
    /// while upstream is silent and downstream has unfulfilled demand.
    pub fn new(
        initial: Option<T>,
        extrapolate: ExtrapFn,
        upstream: Up,
        downstream: Down,
        extrapolate_interval: Duration,
        config: StageConfig,
    ) -> Self {
        let interval = if extrapolate_interval.is_zero() {
            Duration::from_millis(1)
        } else {
            extrapolate_interval
        };
        Self {
            extrapolate,
            upstream,
            downstream,
            config,
            extrapolate_interval: interval,
            last_value: initial,
            downstream_demand: 0,
            upstream_inflight: 0,
            deferred_upstream_demand: 0,
            fresh_buf: VecDeque::new(),
            pending_wm: None,
            upstream_complete: false,
            completed: false,
            cancelled: false,
            metrics: StageMetrics::default(),
        }
    }

    fn snapshot_metrics(&self) -> StageMetrics {
        let mut m = self.metrics;
        m.outstanding_demand = self.downstream_demand;
        m.buffered_items = self.fresh_buf.len();
        m.completed = self.completed;
        m
    }

    fn flush_deferred(&mut self, ctx: &mut ActorContext<Self>) {
        if self.deferred_upstream_demand == 0 || self.upstream_complete || self.cancelled {
            return;
        }
        match self.upstream.try_send_demand(self.deferred_upstream_demand) {
            Ok(()) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            }
            Err(TrySendError::Full(_)) => {
                ctx.schedule_once_keyed(
                    KEY_OPS_DEMAND_RETRY,
                    self.config.effective_retry_interval(),
                    StageMsg::DemandRetryTick,
                );
            }
            Err(TrySendError::Closed(_) | TrySendError::Unavailable) => {
                self.deferred_upstream_demand = 0;
                ctx.cancel_timer_key(KEY_OPS_DEMAND_RETRY);
            }
        }
    }

    fn replenish(&mut self, ctx: &mut ActorContext<Self>) {
        if self.upstream_complete || self.cancelled {
            return;
        }
        let max_d = self.config.effective_max_demand();
        let min_d = self.config.effective_min_demand();
        let needed = self
            .downstream_demand
            .saturating_sub(self.fresh_buf.len())
            .min(max_d);
        if self.upstream_inflight <= min_d && needed > self.upstream_inflight {
            let ask = needed - self.upstream_inflight;
            self.upstream_inflight = self.upstream_inflight.saturating_add(ask);
            self.deferred_upstream_demand = self.deferred_upstream_demand.saturating_add(ask);
        }
        self.flush_deferred(ctx);
    }

    fn arm_extrapolate_if_needed(&self, ctx: &mut ActorContext<Self>) {
        if !self.cancelled
            && !self.completed
            && !self.upstream_complete
            && self.downstream_demand > 0
            && self.fresh_buf.is_empty()
            && self.last_value.is_some()
        {
            ctx.schedule_once_keyed(
                KEY_EXTRAPOLATE_TICK,
                self.extrapolate_interval,
                StageMsg::FlushTimeout {
                    batch_key: 0,
                    epoch: 0,
                },
            );
        } else {
            ctx.cancel_timer_key(KEY_EXTRAPOLATE_TICK);
        }
    }

    async fn drain_fresh(&mut self, ctx: &mut ActorContext<Self>) -> bool {
        let mut batch = Vec::new();
        while self.downstream_demand > 0
            && let Some(env) = self.fresh_buf.pop_front()
        {
            self.downstream_demand = self.downstream_demand.saturating_sub(1);
            self.last_value = Some(env.payload.clone());
            let mut out = StreamEnvelope::new(env.payload).with_batch_key(env.batch_key);
            if let Some(t) = env.event_time_ms {
                out = out.with_event_time_ms(t);
            }
            batch.push(out);
        }
        if !batch.is_empty() {
            let count = batch.len() as u64;
            if self.downstream.send_stage(StageMsg::Batch(batch)).await.is_err() {
                self.cancel_all(ctx);
                return false;
            }
            self.metrics.items_out = self.metrics.items_out.saturating_add(count);
        }

        if self.fresh_buf.is_empty()
            && let Some(wm) = self.pending_wm.take()
            && self.downstream.send_stage(StageMsg::Watermark(wm)).await.is_err()
        {
            self.cancel_all(ctx);
            return false;
        }

        if self.upstream_complete && self.fresh_buf.is_empty() && !self.completed {
            self.completed = true;
            ctx.cancel_all_timers();
            let _ = self.downstream.send_stage(StageMsg::Complete).await;
            ctx.stop();
        } else {
            self.arm_extrapolate_if_needed(ctx);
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

impl<T, A, ExtrapFn, Up, Down> Actor for ExtrapolateActor<T, A, ExtrapFn, Up, Down>
where
    T: Clone + 'static,
    A: 'static,
    ExtrapFn: FnMut(&T) -> T + 'static,
    Up: UpstreamControl,
    Down: StageChannel<StageMsg<T, ()>>,
{
    type Msg = StageMsg<T, A>;
    type Error = Infallible;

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
                if self.drain_fresh(ctx).await {
                    self.replenish(ctx);
                }
            }
            StageMsg::Batch(items) => {
                if self.cancelled || items.is_empty() {
                    return Ok(());
                }
                self.upstream_inflight = self.upstream_inflight.saturating_sub(items.len());
                self.metrics.items_in = self.metrics.items_in.saturating_add(items.len() as u64);
                self.fresh_buf.extend(items);
                if self.drain_fresh(ctx).await {
                    self.replenish(ctx);
                }
            }
            StageMsg::FlushTimeout { .. } => {
                if !self.cancelled
                    && !self.completed
                    && !self.upstream_complete
                    && self.fresh_buf.is_empty()
                    && self.downstream_demand > 0
                    && let Some(prev) = self.last_value.as_ref()
                {
                    let next_val = (self.extrapolate)(prev);
                    self.last_value = Some(next_val.clone());
                    self.downstream_demand = self.downstream_demand.saturating_sub(1);
                    if self
                        .downstream
                        .send_stage(StageMsg::Batch(vec![StreamEnvelope::new(next_val)]))
                        .await
                        .is_err()
                    {
                        self.cancel_all(ctx);
                        return Ok(());
                    }
                    self.metrics.items_out = self.metrics.items_out.saturating_add(1);
                    self.arm_extrapolate_if_needed(ctx);
                }
            }
            StageMsg::Complete => {
                self.upstream_complete = true;
                let _ = self.drain_fresh(ctx).await;
            }
            StageMsg::Cancel => {
                self.cancel_all(ctx);
            }
            StageMsg::Metrics(reply) => {
                let _ = reply.send(self.snapshot_metrics());
            }
            StageMsg::DemandRetryTick => {
                self.flush_deferred(ctx);
            }
            StageMsg::Watermark(wm) => {
                if !self.cancelled {
                    self.pending_wm = Some(self.pending_wm.map_or(wm, |p| p.max(wm)));
                    let _ = self.drain_fresh(ctx).await;
                }
            }
            StageMsg::Filtered(_) | StageMsg::FailedItem { .. } => {}
        }
        Ok(())
    }

    async fn on_stop(&mut self, _reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        if !self.completed && !self.cancelled {
            self.cancel_all(ctx);
        }
    }
}

/// Overflow handling policy for [`LocalSourceQueue`] (and cross-shard `SharedSourceQueue`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QueueOverflowPolicy {
    /// Applies true async backpressure via `offer().await` (returns `Err(Full)` on `try_offer`).
    #[default]
    Backpressure,
    /// Evicts the oldest queued element to make room for the newly offered element.
    DropOldest,
    /// Drops the newly offered element silently when full (`Ok(())`).
    DropNewest,
}

/// Error returned when offering an item to a source queue fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueOfferError<T> {
    /// Queue buffer is at capacity under [`QueueOverflowPolicy::Backpressure`].
    Full(T),
    /// Queue was completed, failed, or its downstream producer stopped.
    Closed(T),
}

impl<T> fmt::Display for QueueOfferError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("source queue is full"),
            Self::Closed(_) => f.write_str("source queue is closed"),
        }
    }
}

impl<T: fmt::Debug> core::error::Error for QueueOfferError<T> {}

struct LocalQueueState<T, A> {
    capacity: usize,
    overflow: QueueOverflowPolicy,
    items: VecDeque<StreamEnvelope<T, A>>,
    completed: bool,
    closed: bool,
    fail_reason: Option<String>,
    producer_ref: Option<LocalRef<ProducerMsg>>,
    waiters: VecDeque<(u64, Waker)>,
    next_waiter_id: u64,
}

/// Zero-atomic shard-local imperative push handle feeding a pull-backpressured pipeline
/// (Akka Streams `Source.queue` analogue).
pub struct LocalSourceQueue<T, A = ()> {
    state: Rc<RefCell<LocalQueueState<T, A>>>,
}

impl<T, A> Clone for LocalSourceQueue<T, A> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            state: Rc::clone(&self.state),
        }
    }
}

impl<T, A> fmt::Debug for LocalSourceQueue<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.state.borrow();
        f.debug_struct("LocalSourceQueue")
            .field("len", &s.items.len())
            .field("capacity", &s.capacity)
            .field("overflow", &s.overflow)
            .field("completed", &s.completed)
            .finish()
    }
}

/// Paired [`StageProducer`] consuming items offered through a [`LocalSourceQueue`].
pub struct LocalQueueProducer<T, A = ()> {
    state: Rc<RefCell<LocalQueueState<T, A>>>,
}

impl<T, A> fmt::Debug for LocalQueueProducer<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalQueueProducer")
            .field("buffered", &self.state.borrow().items.len())
            .finish()
    }
}

impl<T, A> Drop for LocalQueueProducer<T, A> {
    fn drop(&mut self) {
        let wakers: Vec<Waker> = {
            let mut s = self.state.borrow_mut();
            s.closed = true;
            s.waiters.drain(..).map(|(_, w)| w).collect()
        };
        for w in wakers {
            w.wake();
        }
    }
}

/// Creates a paired `(`[`LocalSourceQueue`]`, `[`LocalQueueProducer`]`)` with bounded `capacity`
/// and `overflow` policy (`Akka Streams::Source.queue`).
pub fn local_source_queue<T, A>(
    capacity: usize,
    overflow: QueueOverflowPolicy,
) -> (LocalSourceQueue<T, A>, LocalQueueProducer<T, A>) {
    let state = Rc::new(RefCell::new(LocalQueueState {
        capacity: capacity.max(1),
        overflow,
        items: VecDeque::new(),
        completed: false,
        closed: false,
        fail_reason: None,
        producer_ref: None,
        waiters: VecDeque::new(),
        next_waiter_id: 1,
    }));
    (
        LocalSourceQueue {
            state: Rc::clone(&state),
        },
        LocalQueueProducer { state },
    )
}

impl<T, A> LocalSourceQueue<T, A> {
    /// Binds the owning [`crate::stream::ProducerActor`]'s [`LocalRef<ProducerMsg>`] so offers wake the
    /// producer with zero polling latency.
    pub fn bind_producer(&self, producer_ref: LocalRef<ProducerMsg>) {
        let should_wake = {
            let mut s = self.state.borrow_mut();
            s.producer_ref = Some(producer_ref.clone());
            !s.items.is_empty() || s.completed || s.fail_reason.is_some()
        };
        if should_wake {
            let _ = producer_ref.try_tell(ProducerMsg::NotifyAvailable);
        }
    }

    /// Non-blocking attempt to push `env` into the queue, honoring [`QueueOverflowPolicy`].
    pub fn try_offer(
        &self,
        env: StreamEnvelope<T, A>,
    ) -> Result<(), QueueOfferError<StreamEnvelope<T, A>>> {
        let wake_prod = {
            let mut s = self.state.borrow_mut();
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
            s.producer_ref.clone()
        };
        if let Some(prod) = wake_prod {
            let _ = prod.try_tell(ProducerMsg::NotifyAvailable);
        }
        Ok(())
    }

    /// Asynchronously pushes `env` into the queue, awaiting downstream pull capacity when full
    /// under [`QueueOverflowPolicy::Backpressure`].
    pub fn offer(&self, env: StreamEnvelope<T, A>) -> LocalQueueOfferFuture<T, A> {
        LocalQueueOfferFuture {
            state: Rc::clone(&self.state),
            item: Some(env),
            waiter_id: None,
        }
    }

    /// Marks clean end-of-stream so the pipeline drains all buffered items and completes.
    pub fn complete(&self) {
        let (wake_prod, wakers): (Option<LocalRef<ProducerMsg>>, Vec<Waker>) = {
            let mut s = self.state.borrow_mut();
            s.completed = true;
            let ws = s.waiters.drain(..).map(|(_, w)| w).collect();
            (s.producer_ref.clone(), ws)
        };
        for w in wakers {
            w.wake();
        }
        if let Some(prod) = wake_prod {
            let _ = prod.try_tell(ProducerMsg::NotifyAvailable);
        }
    }

    /// Terminates the queue with an error reason propagated through the producer.
    pub fn fail(&self, reason: impl Into<String>) {
        let (wake_prod, wakers): (Option<LocalRef<ProducerMsg>>, Vec<Waker>) = {
            let mut s = self.state.borrow_mut();
            if s.fail_reason.is_none() {
                s.fail_reason = Some(reason.into());
            }
            let ws = s.waiters.drain(..).map(|(_, w)| w).collect();
            (s.producer_ref.clone(), ws)
        };
        for w in wakers {
            w.wake();
        }
        if let Some(prod) = wake_prod {
            let _ = prod.try_tell(ProducerMsg::NotifyAvailable);
        }
    }

    /// Returns the number of currently buffered items waiting for downstream demand.
    #[inline]
    pub fn len(&self) -> usize {
        self.state.borrow().items.len()
    }

    /// Returns `true` if no items are currently buffered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.state.borrow().items.is_empty()
    }
}

/// Future returned by [`LocalSourceQueue::offer`] supporting multiple concurrent offerers with
/// woken-sender drop handoff.
pub struct LocalQueueOfferFuture<T, A = ()> {
    state: Rc<RefCell<LocalQueueState<T, A>>>,
    item: Option<StreamEnvelope<T, A>>,
    waiter_id: Option<u64>,
}

impl<T, A> Unpin for LocalQueueOfferFuture<T, A> {}

impl<T, A> fmt::Debug for LocalQueueOfferFuture<T, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalQueueOfferFuture")
            .field("pending", &self.item.is_some())
            .finish()
    }
}

impl<T, A> Future for LocalQueueOfferFuture<T, A> {
    type Output = Result<(), QueueOfferError<StreamEnvelope<T, A>>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let wake_prod = {
            let mut s = this.state.borrow_mut();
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
            s.producer_ref.clone()
        };

        if let Some(prod) = wake_prod {
            let _ = prod.try_tell(ProducerMsg::NotifyAvailable);
        }
        Poll::Ready(Ok(()))
    }
}

impl<T, A> Drop for LocalQueueOfferFuture<T, A> {
    fn drop(&mut self) {
        let handoff = {
            let mut s = self.state.borrow_mut();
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

impl<T: 'static, A: 'static> StageProducer for LocalQueueProducer<T, A> {
    type Item = T;
    type Ack = A;
    type Error = String;

    async fn produce(
        &mut self,
        demand: usize,
    ) -> Result<ProduceOutput<T, A>, Self::Error> {
        let (out, wakers): (Result<ProduceOutput<T, A>, String>, Vec<Waker>) = {
            let mut s = self.state.borrow_mut();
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

/// Configuration for [`RestartProducer`] (`Akka Streams::RestartSource.withBackoff`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestartSourceConfig {
    /// Initial backoff delay before recreating a failed producer.
    pub min_backoff: Duration,
    /// Upper cap on exponential backoff delay.
    pub max_backoff: Duration,
    /// Optional cap on total restarts (`None` = unlimited restarts).
    pub max_restarts: Option<usize>,
}

impl Default for RestartSourceConfig {
    fn default() -> Self {
        Self {
            min_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_secs(5),
            max_restarts: Some(5),
        }
    }
}

impl RestartSourceConfig {
    /// Creates a [`RestartSourceConfig`] with explicit `min_backoff`, `max_backoff`, and `max_restarts`.
    pub fn new(min_backoff: Duration, max_backoff: Duration, max_restarts: Option<usize>) -> Self {
        let min_b = if min_backoff.is_zero() {
            Duration::from_millis(1)
        } else {
            min_backoff
        };
        Self {
            min_backoff: min_b,
            max_backoff: max_backoff.max(min_b),
            max_restarts,
        }
    }
}

/// Backoff-restarting [`StageProducer`] wrapper (Akka Streams `RestartSource.withBackoff`).
///
/// Whenever the inner producer returns `Err`, sleeps exponential backoff on `runtime` and
/// constructs a fresh inner producer via `factory` without disrupting downstream stages.
pub struct RestartProducer<F, P, R> {
    factory: F,
    current: Option<P>,
    runtime: R,
    config: RestartSourceConfig,
    consecutive_failures: u32,
    total_restarts: usize,
}

impl<F, P, R> fmt::Debug for RestartProducer<F, P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestartProducer")
            .field("total_restarts", &self.total_restarts)
            .field("consecutive_failures", &self.consecutive_failures)
            .finish()
    }
}

impl<F, P, R> RestartProducer<F, P, R>
where
    F: FnMut() -> P + 'static,
    P: StageProducer,
    R: ActorRuntime,
{
    /// Creates a [`RestartProducer`] backed by `factory`, `runtime`, and `config`.
    pub fn new(factory: F, runtime: R, config: RestartSourceConfig) -> Self {
        Self {
            factory,
            current: None,
            runtime,
            config,
            consecutive_failures: 0,
            total_restarts: 0,
        }
    }

    /// Returns total restarts executed so far.
    #[inline]
    pub const fn total_restarts(&self) -> usize {
        self.total_restarts
    }
}

impl<F, P, R> StageProducer for RestartProducer<F, P, R>
where
    F: FnMut() -> P + 'static,
    P: StageProducer,
    R: ActorRuntime,
{
    type Item = P::Item;
    type Ack = P::Ack;
    type Error = P::Error;

    async fn produce(
        &mut self,
        demand: usize,
    ) -> Result<ProduceOutput<Self::Item, Self::Ack>, Self::Error> {
        loop {
            if self.current.is_none() {
                self.current = Some((self.factory)());
            }
            let cur = self.current.as_mut().expect("just initialized");
            match cur.produce(demand).await {
                Ok(out) => {
                    if matches!(
                        out,
                        ProduceOutput::Items(_) | ProduceOutput::ItemsWithWatermark { .. }
                    ) {
                        self.consecutive_failures = 0;
                    }
                    return Ok(out);
                }
                Err(err) => {
                    self.current = None;
                    if let Some(limit) = self.config.max_restarts
                        && self.total_restarts >= limit
                    {
                        return Err(err);
                    }
                    let shift = self.consecutive_failures.min(20);
                    let factor = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
                    let delay = self
                        .config
                        .min_backoff
                        .saturating_mul(factor)
                        .min(self.config.max_backoff);
                    self.total_restarts = self.total_restarts.saturating_add(1);
                    self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                    self.runtime.sleep(delay).await;
                }
            }
        }
    }
}
