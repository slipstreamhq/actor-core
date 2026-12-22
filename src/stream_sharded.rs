//! Runtime-agnostic `#![no_std]` multi-shard and shard-local demand-driven
//! streaming pipelines (`Producer -> [Processor] -> BatchSink`).
//!
//! Provides [`PipelineHandle<T>`], [`ActorSystem`] local pipeline spawners,
//! [`ShardedCore`] cross-shard pipeline spawners (2-stage, 3-stage, `map_async`,
//! balanced diamond, windowed, and two-stage partitioned fan-in), and
//! [`SharedSourceExt`] for compile-time fused [`StreamSource`] pipelines.

use alloc::{format, rc::Rc, string::String, vec::Vec};
use core::{cell::RefCell, convert::Infallible, fmt, future::Future, time::Duration};

use crate::{
    actor_ref::ActorRef,
    error::{AskError, PanicPolicy, TrySendError},
    id::{ActorId, ShardId},
    mailbox::{MailboxConfig, local_mailbox_with_dead_letters, shared_mailbox},
    refs::LocalRef,
    reply::{LocalReplyTo, ReplyFuture, ReplyTo},
    runner::RunnerHooks,
    runtime::{GatedActorRuntime, NoAmbientTimer},
    sharded::ShardedCore,
    stream::{
        BatchAcknowledger, BatchConfig, BatchSinkActor, LocalPipelineHandle, NoopAcknowledger,
        ProcessorActor, ProducerActor, ProducerMsg, ProducerUpstream, StageBatchSink, StageConfig,
        StageMetrics, StageMsg, StageProcessor, StageProducer, StageUpstream,
    },
    stream_dsl::{StreamSource, SyncFlow},
    stream_graph::{
        AsyncOrder, AsyncStageMapper, BalanceActor, FanOutInputChannel, FanOutMsg, IndexedUpstream,
        MapAsyncActor, MapAsyncInputChannel, MapAsyncMsg, MapAsyncUpstream, MergeActor,
        MergeBranchChannel, MergeMsg, MergeUpstream,
    },
    stream_shared::SharedCancelHandle,
    supervision::ActorConfig,
    sync_loom::Arc,
    system::ActorSystem,
    window::{EventTimeWindowActor, WindowAggregator, WindowConfig, WindowedOutput},
};

type SharedMetricsFn =
    Arc<dyn Fn(ReplyTo<StageMetrics>) -> Result<(), TrySendError<()>> + Send + Sync>;

/// Cross-shard `Send + Sync` handle controlling a multi-core demand-driven streaming pipeline
/// spawned on [`ShardedCore`].
pub struct PipelineHandle<T = NoAmbientTimer> {
    producer: ActorRef<ProducerMsg, T>,
    extra_producers: Vec<ActorRef<ProducerMsg, T>>,
    processor_metrics: Option<SharedMetricsFn>,
    sink_metrics: SharedMetricsFn,
    cancel_sink: Arc<dyn Fn() + Send + Sync>,
    complete_rx: Option<ReplyFuture<Result<StageMetrics, String>>>,
}

impl<T> fmt::Debug for PipelineHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineHandle")
            .field("producer_id", &self.producer.id())
            .field("total_producers", &(1 + self.extra_producers.len()))
            .field("has_processor", &self.processor_metrics.is_some())
            .finish()
    }
}

impl<T> PipelineHandle<T> {
    /// Returns the primary cross-shard [`ActorRef<ProducerMsg, T>`] for direct control.
    #[inline]
    pub const fn producer_ref(&self) -> &ActorRef<ProducerMsg, T> {
        &self.producer
    }

    /// Returns all upstream [`ActorRef<ProducerMsg, T>`] handles (`1` for single-source
    /// pipelines, `N` for multi-partition fan-in pipelines).
    pub fn all_producer_refs(&self) -> Vec<ActorRef<ProducerMsg, T>> {
        let mut out = Vec::with_capacity(1 + self.extra_producers.len());
        out.push(self.producer.clone());
        out.extend(self.extra_producers.iter().cloned());
        out
    }

    /// Wakes all paused (`Pending`) producer stages immediately without waiting for `poll_interval`.
    #[inline]
    pub fn notify_available(&self) {
        let _ = self.producer.try_tell(ProducerMsg::NotifyAvailable);
        for extra in &self.extra_producers {
            let _ = extra.try_tell(ProducerMsg::NotifyAvailable);
        }
    }

    /// Requests graceful downstream-to-upstream cancellation of all pipeline stages.
    #[inline]
    pub fn cancel(&self) {
        (self.cancel_sink)();
    }

    /// Takes the completion future resolving once the sink finishes draining and flushing.
    pub fn take_completion(&mut self) -> Option<ReplyFuture<Result<StageMetrics, String>>> {
        self.complete_rx.take()
    }

    /// Awaits pipeline completion (or cancellation/failure), returning the sink's final [`StageMetrics`].
    pub async fn wait_complete(&mut self) -> Result<Result<StageMetrics, String>, AskError> {
        match self.complete_rx.take() {
            Some(rx) => rx.await,
            None => Err(AskError::Closed),
        }
    }

    /// Queries live [`StageMetrics`] from the producer stage across shards.
    pub async fn producer_metrics(&self) -> Result<StageMetrics, AskError> {
        self.producer.ask(ProducerMsg::Metrics).await
    }

    /// Queries live [`StageMetrics`] from the processor stage (`None` for 2-stage pipelines).
    pub async fn processor_metrics(&self) -> Option<Result<StageMetrics, AskError>> {
        let f = self.processor_metrics.as_ref()?;
        let (reply, rx) = ReplyTo::channel();
        if f(reply).is_err() {
            return Some(Err(AskError::Closed));
        }
        Some(rx.await)
    }

    /// Queries live [`StageMetrics`] from the batch sink stage across shards.
    pub async fn sink_metrics(&self) -> Result<StageMetrics, AskError> {
        let (reply, rx) = ReplyTo::channel();
        if (self.sink_metrics)(reply).is_err() {
            return Err(AskError::Closed);
        }
        rx.await
    }
}

impl<T> SharedCancelHandle for PipelineHandle<T> {
    #[inline]
    fn cancel_callback(&self) -> Arc<dyn Fn() + Send + Sync> {
        Arc::clone(&self.cancel_sink)
    }
}

fn pipeline_mailbox_capacity(
    producer_cfg: StageConfig,
    processor_cfg: Option<StageConfig>,
    batch_cfg: BatchConfig,
) -> usize {
    batch_cfg
        .stage
        .max_demand
        .max(batch_cfg.max_batch_size)
        .max(producer_cfg.max_demand)
        .max(processor_cfg.map_or(0, |c| c.max_demand))
        .max(32)
}

impl<R: GatedActorRuntime> ActorSystem<R> {
    /// Spawns a zero-atomic 2-stage demand-driven pipeline (`Producer -> BatchSink`) on this shard.
    pub fn spawn_pipeline_2<P, S, Ack>(
        &self,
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
    {
        let mb_cap = pipeline_mailbox_capacity(producer_config, None, batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<StageMsg<P::Item, P::Ack>>(
            sink_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            sink_ref.clone(),
            producer_config,
        ));
        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                acknowledger,
                ProducerUpstream::new(prod_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );

        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("pipeline producer spawns once")
        });
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("pipeline sink spawns once")
        });

        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        LocalPipelineHandle::from_parts(prod_ref, None, sink_metrics, cancel_sink, complete_rx)
    }

    /// Spawns a zero-atomic 3-stage demand-driven pipeline (`Producer -> Processor -> BatchSink`)
    /// on this shard.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_pipeline_3<P, Pr, S, Ack>(
        &self,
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
    {
        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(processor_config), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let proc_id = self.next_actor_id();
        let (proc_tx, proc_rx) = local_mailbox_with_dead_letters::<StageMsg<P::Item, P::Ack>>(
            proc_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let proc_ref = LocalRef::new(proc_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<StageMsg<Pr::Out, P::Ack>>(
            sink_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            proc_ref.clone(),
            producer_config,
        ));
        let mut proc_opt = Some(ProcessorActor::new(
            processor,
            ProducerUpstream::new(prod_ref.clone()),
            sink_ref.clone(),
            processor_config,
        ));
        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                acknowledger,
                StageUpstream::new(proc_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );

        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("pipeline producer spawns once")
        });
        let _ = self.spawn_local_from_mailbox(proc_id, proc_tx, proc_rx, actor_cfg, move || {
            proc_opt.take().expect("pipeline processor spawns once")
        });
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("pipeline sink spawns once")
        });

        let proc_for_metrics = proc_ref;
        let processor_metrics = Rc::new(move |reply| {
            proc_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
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

    /// Spawns a zero-atomic 3-stage concurrent pipeline
    /// (`Producer -> MapAsyncActor(parallelism, order) -> BatchSink`) on this shard.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_map_async_pipeline<P, M, S, Ack>(
        &self,
        producer: P,
        mapper: M,
        sink: S,
        acknowledger: Ack,
        parallelism: usize,
        order: AsyncOrder,
        producer_config: StageConfig,
        mapper_config: StageConfig,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        P: StageProducer,
        M: AsyncStageMapper<In = P::Item, Ack = P::Ack>,
        S: StageBatchSink<Item = M::Out>,
        Ack: BatchAcknowledger<P::Ack>,
    {
        let mb_cap = pipeline_mailbox_capacity(producer_config, Some(mapper_config), batch_config)
            .max(parallelism.saturating_mul(2));
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let map_id = self.next_actor_id();
        let (map_tx, map_rx) = local_mailbox_with_dead_letters::<
            MapAsyncMsg<P::Item, M::Out, P::Ack, M::Error>,
        >(
            map_id, actor_cfg.mailbox, self.current_dead_letter_local()
        );
        let map_ref = LocalRef::new(map_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<StageMsg<M::Out, P::Ack>>(
            sink_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            MapAsyncInputChannel::new(map_ref.clone()),
            producer_config,
        ));
        let mut map_opt = Some(MapAsyncActor::new(
            mapper,
            ProducerUpstream::new(prod_ref.clone()),
            sink_ref.clone(),
            parallelism,
            order,
            mapper_config,
        ));
        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                acknowledger,
                MapAsyncUpstream::new(map_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );

        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("map_async producer spawns once")
        });
        let _ = self.spawn_local_from_mailbox(map_id, map_tx, map_rx, actor_cfg, move || {
            map_opt.take().expect("map_async processor spawns once")
        });
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("map_async sink spawns once")
        });

        let map_for_metrics = map_ref;
        let processor_metrics = Rc::new(move |reply| {
            map_for_metrics
                .try_tell(MapAsyncMsg::Stage(StageMsg::Metrics(reply)))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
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

    /// Spawns a zero-atomic 3-stage event-time windowed pipeline
    /// (`Producer -> EventTimeWindowActor -> BatchSink`) on this shard, with optional
    /// late-event side-output routing (`side_output`).
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_windowed_pipeline<P, Agg, S>(
        &self,
        producer: P,
        aggregator: Agg,
        sink: S,
        side_output: Option<LocalRef<StageMsg<P::Item, P::Ack>>>,
        producer_config: StageConfig,
        window_config: WindowConfig,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        P: StageProducer,
        Agg: WindowAggregator<Item = P::Item>,
        S: StageBatchSink<Item = WindowedOutput<Agg::Key, Agg::Out>>,
    {
        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(window_config.stage), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let prod_id = self.next_actor_id();
        let (prod_tx, prod_rx) = local_mailbox_with_dead_letters::<ProducerMsg>(
            prod_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let prod_ref = LocalRef::new(prod_tx.clone());

        let win_id = self.next_actor_id();
        let (win_tx, win_rx) = local_mailbox_with_dead_letters::<StageMsg<P::Item, P::Ack>>(
            win_id,
            actor_cfg.mailbox,
            self.current_dead_letter_local(),
        );
        let win_ref = LocalRef::new(win_tx.clone());

        let sink_id = self.next_actor_id();
        let (sink_tx, sink_rx) = local_mailbox_with_dead_letters::<
            StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>,
        >(
            sink_id, actor_cfg.mailbox, self.current_dead_letter_local()
        );
        let sink_ref = LocalRef::new(sink_tx.clone());

        let (complete_tx, complete_rx) = LocalReplyTo::channel();
        let mut prod_opt = Some(ProducerActor::new(
            producer,
            win_ref.clone(),
            producer_config,
        ));
        let _ = self.spawn_local_from_mailbox(prod_id, prod_tx, prod_rx, actor_cfg, move || {
            prod_opt.take().expect("windowed producer spawns once")
        });

        match side_output {
            Some(side) => {
                let mut win_opt = Some(
                    EventTimeWindowActor::new(
                        aggregator,
                        ProducerUpstream::new(prod_ref.clone()),
                        sink_ref.clone(),
                        window_config,
                    )
                    .with_side_output(side),
                );
                let _ =
                    self.spawn_local_from_mailbox(win_id, win_tx, win_rx, actor_cfg, move || {
                        win_opt.take().expect("windowed stage spawns once")
                    });
            }
            None => {
                let mut win_opt = Some(EventTimeWindowActor::new(
                    aggregator,
                    ProducerUpstream::new(prod_ref.clone()),
                    sink_ref.clone(),
                    window_config,
                ));
                let _ =
                    self.spawn_local_from_mailbox(win_id, win_tx, win_rx, actor_cfg, move || {
                        win_opt.take().expect("windowed stage spawns once")
                    });
            }
        }

        let mut sink_opt = Some(
            BatchSinkActor::new(
                sink,
                NoopAcknowledger,
                StageUpstream::new(win_ref.clone()),
                batch_config,
                None,
            )
            .with_local_complete(complete_tx),
        );
        let _ = self.spawn_local_from_mailbox(sink_id, sink_tx, sink_rx, actor_cfg, move || {
            sink_opt.take().expect("windowed sink spawns once")
        });

        let win_for_metrics = win_ref;
        let processor_metrics = Rc::new(move |reply| {
            win_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics = Rc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink = Rc::new(move || {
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
}

impl<R: GatedActorRuntime> ShardedCore<R> {
    async fn alloc_actor_id_on_shard(&self, shard: ShardId) -> Result<ActorId, AskError> {
        self.exec_on_shard(shard, |sys| sys.next_actor_id()).await
    }

    /// Spawns a cross-shard 2-stage demand-driven pipeline (`Producer -> BatchSink`) placing
    /// each stage on its chosen shard.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_pipeline_2<P, S, Ack, PF, SF>(
        &self,
        producer_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        sink_factory: SF,
        producer_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        S: StageBatchSink<Item = P::Item>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&ActorSystem<R>) -> P + Send + 'static,
        SF: FnOnce(&ActorSystem<R>) -> (S, Ack) + Send + 'static,
    {
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap = pipeline_mailbox_capacity(producer_config, None, batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::<ProducerMsg, R::Timer>::new(prod_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<P::Item, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::<StageMsg<P::Item, P::Ack>, R::Timer>::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let sink_ref_for_prod = sink_ref.clone();
        self.exec_on_shard(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                sink_ref_for_prod,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded pipeline producer spawns once"),
            );
        })
        .await?;

        let prod_ref_for_sink = prod_ref.clone();
        if let Err(err) = self
            .exec_on_shard(sink_shard, move |sys| {
                let (sink, ack) = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    ack,
                    ProducerUpstream::new(prod_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded pipeline sink spawns once"),
                );
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: None,
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a cross-shard 3-stage demand-driven pipeline (`Producer -> Processor -> BatchSink`).
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_pipeline_3<P, Pr, S, Ack, PF, PrF, SF>(
        &self,
        producer_shard: ShardId,
        processor_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        processor_factory: PrF,
        sink_factory: SF,
        producer_config: StageConfig,
        processor_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        Pr: StageProcessor<In = P::Item, Ack = P::Ack>,
        Pr::Out: Send,
        S: StageBatchSink<Item = Pr::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&ActorSystem<R>) -> P + Send + 'static,
        PrF: FnOnce(&ActorSystem<R>) -> Pr + Send + 'static,
        SF: FnOnce(&ActorSystem<R>) -> (S, Ack) + Send + 'static,
    {
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let proc_id = self.alloc_actor_id_on_shard(processor_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(processor_config), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::<ProducerMsg, R::Timer>::new(prod_tx.clone());

        let (proc_tx, proc_rx) =
            shared_mailbox::<StageMsg<P::Item, P::Ack>>(proc_id, actor_cfg.mailbox);
        let proc_ref = ActorRef::<StageMsg<P::Item, P::Ack>, R::Timer>::new(proc_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<Pr::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::<StageMsg<Pr::Out, P::Ack>, R::Timer>::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let proc_ref_for_prod = proc_ref.clone();
        self.exec_on_shard(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                proc_ref_for_prod,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded pipeline producer spawns once"),
            );
        })
        .await?;

        let prod_ref_for_proc = prod_ref.clone();
        let sink_ref_for_proc = sink_ref.clone();
        if let Err(err) = self
            .exec_on_shard(processor_shard, move |sys| {
                let processor = processor_factory(sys);
                let mut opt = Some(ProcessorActor::new(
                    processor,
                    ProducerUpstream::new(prod_ref_for_proc),
                    sink_ref_for_proc,
                    processor_config,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    proc_id,
                    proc_tx,
                    proc_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded pipeline processor spawns once"),
                );
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let proc_ref_for_sink = proc_ref.clone();
        if let Err(err) = self
            .exec_on_shard(sink_shard, move |sys| {
                let (sink, ack) = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    ack,
                    StageUpstream::new(proc_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded pipeline sink spawns once"),
                );
            })
            .await
        {
            let _ = proc_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }

        let proc_for_metrics = proc_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            proc_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a cross-shard 3-stage concurrent pipeline
    /// (`Producer -> MapAsyncActor(parallelism, order) -> BatchSink`).
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_map_async_pipeline<P, M, S, Ack, PF, MF, SF>(
        &self,
        producer_shard: ShardId,
        mapper_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        mapper_factory: MF,
        sink_factory: SF,
        parallelism: usize,
        order: AsyncOrder,
        producer_config: StageConfig,
        mapper_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        M: AsyncStageMapper<In = P::Item, Ack = P::Ack>,
        M::Out: Send,
        M::Error: Send,
        S: StageBatchSink<Item = M::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&ActorSystem<R>) -> P + Send + 'static,
        MF: FnOnce(&ActorSystem<R>) -> M + Send + 'static,
        SF: FnOnce(&ActorSystem<R>) -> (S, Ack) + Send + 'static,
    {
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let map_id = self.alloc_actor_id_on_shard(mapper_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap = pipeline_mailbox_capacity(producer_config, Some(mapper_config), batch_config)
            .max(parallelism.saturating_mul(2));
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::<ProducerMsg, R::Timer>::new(prod_tx.clone());

        let (map_tx, map_rx) = shared_mailbox::<MapAsyncMsg<P::Item, M::Out, P::Ack, M::Error>>(
            map_id,
            actor_cfg.mailbox,
        );
        let map_ref =
            ActorRef::<MapAsyncMsg<P::Item, M::Out, P::Ack, M::Error>, R::Timer>::new(map_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<M::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::<StageMsg<M::Out, P::Ack>, R::Timer>::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let map_ref_for_prod = map_ref.clone();
        self.exec_on_shard(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                MapAsyncInputChannel::new(map_ref_for_prod),
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded map_async producer spawns once"),
            );
        })
        .await?;

        let prod_ref_for_map = prod_ref.clone();
        let sink_ref_for_map = sink_ref.clone();
        if let Err(err) = self
            .exec_on_shard(mapper_shard, move |sys| {
                let mapper = mapper_factory(sys);
                let mut opt = Some(MapAsyncActor::new(
                    mapper,
                    ProducerUpstream::new(prod_ref_for_map),
                    sink_ref_for_map,
                    parallelism,
                    order,
                    mapper_config,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    map_id,
                    map_tx,
                    map_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded map_async mapper spawns once"),
                );
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let map_ref_for_sink = map_ref.clone();
        if let Err(err) = self
            .exec_on_shard(sink_shard, move |sys| {
                let (sink, ack) = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    ack,
                    MapAsyncUpstream::new(map_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded map_async sink spawns once"),
                );
            })
            .await
        {
            let _ = map_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }

        let map_for_metrics = map_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            map_for_metrics
                .try_tell(MapAsyncMsg::Stage(StageMsg::Metrics(reply)))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a multi-shard work-stealing diamond pipeline:
    /// `Producer -> Balance -> [Processor on worker_shards] -> Merge -> BatchSink`.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_balanced_pipeline<P, Pr, S, Ack, PF, WF, SF>(
        &self,
        producer_shard: ShardId,
        worker_shards: &[ShardId],
        sink_shard: ShardId,
        producer_factory: PF,
        worker_factory: WF,
        sink_factory: SF,
        producer_config: StageConfig,
        worker_config: StageConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        Pr: StageProcessor<In = P::Item, Ack = P::Ack>,
        Pr::Out: Send,
        S: StageBatchSink<Item = Pr::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        PF: FnOnce(&ActorSystem<R>) -> P + Send + 'static,
        WF: Fn(usize, &ActorSystem<R>) -> Pr + Send + Sync + 'static,
        SF: FnOnce(&ActorSystem<R>) -> (S, Ack) + Send + 'static,
    {
        if worker_shards.is_empty() {
            return Err(AskError::Closed);
        }
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let bal_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let mut worker_ids = Vec::with_capacity(worker_shards.len());
        for &ws in worker_shards {
            worker_ids.push(self.alloc_actor_id_on_shard(ws).await?);
        }
        let merge_id = self.alloc_actor_id_on_shard(sink_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap = pipeline_mailbox_capacity(producer_config, Some(worker_config), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::<ProducerMsg, R::Timer>::new(prod_tx.clone());

        let (bal_tx, bal_rx) =
            shared_mailbox::<FanOutMsg<P::Item, P::Ack>>(bal_id, actor_cfg.mailbox);
        let bal_ref = ActorRef::<FanOutMsg<P::Item, P::Ack>, R::Timer>::new(bal_tx.clone());

        let mut worker_channels = Vec::with_capacity(worker_ids.len());
        let mut worker_refs = Vec::with_capacity(worker_ids.len());
        for &wid in &worker_ids {
            let (tx, rx) = shared_mailbox::<StageMsg<P::Item, P::Ack>>(wid, actor_cfg.mailbox);
            worker_refs.push(ActorRef::<StageMsg<P::Item, P::Ack>, R::Timer>::new(
                tx.clone(),
            ));
            worker_channels.push((wid, tx, rx));
        }

        let (merge_tx, merge_rx) =
            shared_mailbox::<MergeMsg<Pr::Out, P::Ack>>(merge_id, actor_cfg.mailbox);
        let merge_ref = ActorRef::<MergeMsg<Pr::Out, P::Ack>, R::Timer>::new(merge_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<Pr::Out, P::Ack>>(sink_id, actor_cfg.mailbox);
        let sink_ref = ActorRef::<StageMsg<Pr::Out, P::Ack>, R::Timer>::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let bal_ref_for_prod = bal_ref.clone();
        let prod_ref_for_bal = prod_ref.clone();
        let worker_refs_for_bal = worker_refs.clone();
        self.exec_on_shard(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut p_opt = Some(ProducerActor::new(
                producer,
                FanOutInputChannel::new(bal_ref_for_prod),
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || p_opt.take().expect("balanced producer spawns once"),
            );

            let mut b_opt = Some(BalanceActor::new(
                ProducerUpstream::new(prod_ref_for_bal),
                worker_refs_for_bal,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                bal_id,
                bal_tx,
                bal_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || b_opt.take().expect("balance stage spawns once"),
            );
        })
        .await?;

        let worker_factory = Arc::new(worker_factory);
        for (idx, ((wid, wtx, wrx), &ws)) in worker_channels
            .into_iter()
            .zip(worker_shards.iter())
            .enumerate()
        {
            let wf = Arc::clone(&worker_factory);
            let bal_up = IndexedUpstream::new(bal_ref.clone(), idx);
            let merge_down = MergeBranchChannel::new(merge_ref.clone(), idx);
            self.exec_on_shard(ws, move |sys| {
                let proc = wf(idx, sys);
                let mut opt = Some(ProcessorActor::new(proc, bal_up, merge_down, worker_config));
                let _ = sys.spawn_shared_from_mailbox(
                    wid,
                    wtx,
                    wrx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("balanced worker spawns once"),
                );
            })
            .await?;
        }

        let worker_upstreams: Vec<_> = worker_refs.into_iter().map(StageUpstream::new).collect();
        let sink_ref_for_merge = sink_ref.clone();
        let merge_ref_for_sink = merge_ref.clone();
        self.exec_on_shard(sink_shard, move |sys| {
            let mut m_opt = Some(MergeActor::new(
                worker_upstreams,
                sink_ref_for_merge,
                batch_config.stage,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                merge_id,
                merge_tx,
                merge_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || m_opt.take().expect("merge stage spawns once"),
            );

            let (sink, ack) = sink_factory(sys);
            let mut s_opt = Some(BatchSinkActor::new(
                sink,
                ack,
                MergeUpstream::new(merge_ref_for_sink),
                batch_config,
                Some(complete_tx),
            ));
            let _ = sys.spawn_shared_from_mailbox(
                sink_id,
                sink_tx,
                sink_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || s_opt.take().expect("balanced sink spawns once"),
            );
        })
        .await?;

        let merge_for_metrics = merge_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            merge_for_metrics
                .try_tell(MergeMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a cross-shard 3-stage event-time windowed pipeline with optional late-event
    /// side-output routing (`side_output`).
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub async fn spawn_windowed_pipeline<P, Agg, S, PF, AF, SF>(
        &self,
        producer_shard: ShardId,
        window_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        aggregator_factory: AF,
        sink_factory: SF,
        side_output: Option<ActorRef<StageMsg<P::Item, P::Ack>, R::Timer>>,
        producer_config: StageConfig,
        window_config: WindowConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        Agg: WindowAggregator<Item = P::Item>,
        Agg::Key: Send,
        Agg::Out: Send,
        S: StageBatchSink<Item = WindowedOutput<Agg::Key, Agg::Out>>,
        PF: FnOnce(&ActorSystem<R>) -> P + Send + 'static,
        AF: FnOnce(&ActorSystem<R>) -> Agg + Send + 'static,
        SF: FnOnce(&ActorSystem<R>) -> S + Send + 'static,
    {
        let prod_id = self.alloc_actor_id_on_shard(producer_shard).await?;
        let win_id = self.alloc_actor_id_on_shard(window_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        let mb_cap =
            pipeline_mailbox_capacity(producer_config, Some(window_config.stage), batch_config);
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
        let prod_ref = ActorRef::<ProducerMsg, R::Timer>::new(prod_tx.clone());

        let (win_tx, win_rx) =
            shared_mailbox::<StageMsg<P::Item, P::Ack>>(win_id, actor_cfg.mailbox);
        let win_ref = ActorRef::<StageMsg<P::Item, P::Ack>, R::Timer>::new(win_tx.clone());

        let (sink_tx, sink_rx) = shared_mailbox::<StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>>(
            sink_id,
            actor_cfg.mailbox,
        );
        let sink_ref =
            ActorRef::<StageMsg<WindowedOutput<Agg::Key, Agg::Out>, ()>, R::Timer>::new(
                sink_tx.clone(),
            );

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let win_ref_for_prod = win_ref.clone();
        self.exec_on_shard(producer_shard, move |sys| {
            let producer = producer_factory(sys);
            let mut opt = Some(ProducerActor::new(
                producer,
                win_ref_for_prod,
                producer_config,
            ));
            let _ = sys.spawn_shared_from_mailbox(
                prod_id,
                prod_tx,
                prod_rx,
                actor_cfg,
                RunnerHooks::default(),
                move || opt.take().expect("sharded windowed producer spawns once"),
            );
        })
        .await?;

        let prod_ref_for_win = prod_ref.clone();
        let sink_ref_for_win = sink_ref.clone();
        if let Err(err) = self
            .exec_on_shard(window_shard, move |sys| {
                let agg = aggregator_factory(sys);
                match side_output {
                    Some(side) => {
                        let mut opt = Some(
                            EventTimeWindowActor::new(
                                agg,
                                ProducerUpstream::new(prod_ref_for_win),
                                sink_ref_for_win,
                                window_config,
                            )
                            .with_side_output(side),
                        );
                        let _ = sys.spawn_shared_from_mailbox(
                            win_id,
                            win_tx,
                            win_rx,
                            actor_cfg,
                            RunnerHooks::default(),
                            move || opt.take().expect("sharded window stage spawns once"),
                        );
                    }
                    None => {
                        let mut opt = Some(EventTimeWindowActor::new(
                            agg,
                            ProducerUpstream::new(prod_ref_for_win),
                            sink_ref_for_win,
                            window_config,
                        ));
                        let _ = sys.spawn_shared_from_mailbox(
                            win_id,
                            win_tx,
                            win_rx,
                            actor_cfg,
                            RunnerHooks::default(),
                            move || opt.take().expect("sharded window stage spawns once"),
                        );
                    }
                }
            })
            .await
        {
            let _ = prod_ref.stop();
            return Err(err);
        }

        let win_ref_for_sink = win_ref.clone();
        if let Err(err) = self
            .exec_on_shard(sink_shard, move |sys| {
                let sink = sink_factory(sys);
                let mut opt = Some(BatchSinkActor::new(
                    sink,
                    NoopAcknowledger,
                    StageUpstream::new(win_ref_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || opt.take().expect("sharded window sink spawns once"),
                );
            })
            .await
        {
            let _ = win_ref.stop();
            let _ = prod_ref.stop();
            return Err(err);
        }

        let win_for_metrics = win_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            win_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        Ok(PipelineHandle {
            producer: prod_ref,
            extra_producers: Vec::new(),
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }

    /// Spawns a two-stage cross-partition event-time fan-in streaming pipeline.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_partitioned_window_pipeline<P, LocalAgg, GlobalAgg, S, PF, LAF, GAF, SF>(
        &self,
        branch_shards: &[ShardId],
        global_shard: ShardId,
        sink_shard: ShardId,
        producer_factory: PF,
        local_agg_factory: LAF,
        global_agg_factory: GAF,
        sink_factory: SF,
        producer_config: StageConfig,
        local_window_config: WindowConfig,
        global_window_config: WindowConfig,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: StageProducer,
        P::Item: Send,
        P::Ack: Send,
        LocalAgg: WindowAggregator<Item = P::Item>,
        LocalAgg::Key: Send,
        LocalAgg::Out: Send,
        GlobalAgg: WindowAggregator<Item = WindowedOutput<LocalAgg::Key, LocalAgg::Out>>,
        GlobalAgg::Key: Send,
        GlobalAgg::Out: Send,
        S: StageBatchSink<Item = WindowedOutput<GlobalAgg::Key, GlobalAgg::Out>>,
        PF: Fn(usize, &ActorSystem<R>) -> P + Send + Sync + 'static,
        LAF: Fn(usize, &ActorSystem<R>) -> LocalAgg + Send + Sync + 'static,
        GAF: FnOnce(&ActorSystem<R>) -> GlobalAgg + Send + 'static,
        SF: FnOnce(&ActorSystem<R>) -> S + Send + 'static,
    {
        if branch_shards.is_empty() {
            return Err(AskError::Closed);
        }

        let mb_cap = pipeline_mailbox_capacity(
            producer_config,
            Some(local_window_config.stage),
            batch_config,
        )
        .max(global_window_config.stage.max_demand.saturating_mul(2))
        .max(branch_shards.len().saturating_mul(16));
        let actor_cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::bounded(mb_cap))
            .with_panic_policy(PanicPolicy::Isolate);

        let merge_id = self.alloc_actor_id_on_shard(global_shard).await?;
        let global_win_id = self.alloc_actor_id_on_shard(global_shard).await?;
        let sink_id = self.alloc_actor_id_on_shard(sink_shard).await?;

        type LocalOut<LA> =
            WindowedOutput<<LA as WindowAggregator>::Key, <LA as WindowAggregator>::Out>;
        type GlobalOut<GA> =
            WindowedOutput<<GA as WindowAggregator>::Key, <GA as WindowAggregator>::Out>;

        let (merge_tx, merge_rx) =
            shared_mailbox::<MergeMsg<LocalOut<LocalAgg>, ()>>(merge_id, actor_cfg.mailbox);
        let merge_ref =
            ActorRef::<MergeMsg<LocalOut<LocalAgg>, ()>, R::Timer>::new(merge_tx.clone());

        let (global_tx, global_rx) =
            shared_mailbox::<StageMsg<LocalOut<LocalAgg>, ()>>(global_win_id, actor_cfg.mailbox);
        let global_ref =
            ActorRef::<StageMsg<LocalOut<LocalAgg>, ()>, R::Timer>::new(global_tx.clone());

        let (sink_tx, sink_rx) =
            shared_mailbox::<StageMsg<GlobalOut<GlobalAgg>, ()>>(sink_id, actor_cfg.mailbox);
        let sink_ref =
            ActorRef::<StageMsg<GlobalOut<GlobalAgg>, ()>, R::Timer>::new(sink_tx.clone());

        let (complete_tx, complete_rx) = ReplyTo::channel();

        let producer_factory = Arc::new(producer_factory);
        let local_agg_factory = Arc::new(local_agg_factory);

        type LocalWinRef<P, R> = ActorRef<StageMsg<<P as StageProducer>::Item, <P as StageProducer>::Ack>, <R as GatedActorRuntime>::Timer>;
        let mut prod_refs: Vec<ActorRef<ProducerMsg, R::Timer>> =
            Vec::with_capacity(branch_shards.len());
        let mut local_win_refs: Vec<LocalWinRef<P, R>> =
            Vec::with_capacity(branch_shards.len());

        for (idx, &branch_shard) in branch_shards.iter().enumerate() {
            let prod_id = match self.alloc_actor_id_on_shard(branch_shard).await {
                Ok(id) => id,
                Err(err) => {
                    for w in &local_win_refs {
                        let _ = w.stop();
                    }
                    for p in &prod_refs {
                        let _ = p.stop();
                    }
                    return Err(err);
                }
            };
            let local_win_id = match self.alloc_actor_id_on_shard(branch_shard).await {
                Ok(id) => id,
                Err(err) => {
                    for w in &local_win_refs {
                        let _ = w.stop();
                    }
                    for p in &prod_refs {
                        let _ = p.stop();
                    }
                    return Err(err);
                }
            };

            let (prod_tx, prod_rx) = shared_mailbox::<ProducerMsg>(prod_id, actor_cfg.mailbox);
            let prod_ref = ActorRef::<ProducerMsg, R::Timer>::new(prod_tx.clone());
            let (win_tx, win_rx) =
                shared_mailbox::<StageMsg<P::Item, P::Ack>>(local_win_id, actor_cfg.mailbox);
            let win_ref = ActorRef::<StageMsg<P::Item, P::Ack>, R::Timer>::new(win_tx.clone());

            let pf = Arc::clone(&producer_factory);
            let laf = Arc::clone(&local_agg_factory);
            let win_for_prod = win_ref.clone();
            let prod_for_win = prod_ref.clone();
            let merge_down = MergeBranchChannel::new(merge_ref.clone(), idx);

            if let Err(err) = self
                .exec_on_shard(branch_shard, move |sys| {
                    let producer = pf(idx, sys);
                    let mut p_opt =
                        Some(ProducerActor::new(producer, win_for_prod, producer_config));
                    let _ = sys.spawn_shared_from_mailbox(
                        prod_id,
                        prod_tx,
                        prod_rx,
                        actor_cfg,
                        RunnerHooks::default(),
                        move || p_opt.take().expect("partitioned producer spawns once"),
                    );

                    let local_agg = laf(idx, sys);
                    let mut w_opt = Some(EventTimeWindowActor::new(
                        local_agg,
                        ProducerUpstream::new(prod_for_win),
                        merge_down,
                        local_window_config,
                    ));
                    let _ = sys.spawn_shared_from_mailbox(
                        local_win_id,
                        win_tx,
                        win_rx,
                        actor_cfg,
                        RunnerHooks::default(),
                        move || w_opt.take().expect("partitioned local window spawns once"),
                    );
                })
                .await
            {
                for w in &local_win_refs {
                    let _ = w.stop();
                }
                for p in &prod_refs {
                    let _ = p.stop();
                }
                return Err(err);
            }

            prod_refs.push(prod_ref);
            local_win_refs.push(win_ref);
        }

        let local_upstreams: Vec<_> = local_win_refs
            .iter()
            .cloned()
            .map(StageUpstream::new)
            .collect();
        let global_for_merge = global_ref.clone();
        let merge_for_global = merge_ref.clone();
        let sink_for_global = sink_ref.clone();
        if let Err(err) = self
            .exec_on_shard(global_shard, move |sys| {
                let mut m_opt = Some(MergeActor::new(
                    local_upstreams,
                    global_for_merge,
                    global_window_config.stage,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    merge_id,
                    merge_tx,
                    merge_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || m_opt.take().expect("partitioned merge actor spawns once"),
                );

                let global_agg = global_agg_factory(sys);
                let mut gw_opt = Some(EventTimeWindowActor::new(
                    global_agg,
                    MergeUpstream::new(merge_for_global),
                    sink_for_global,
                    global_window_config,
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    global_win_id,
                    global_tx,
                    global_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || {
                        gw_opt
                            .take()
                            .expect("partitioned global window spawns once")
                    },
                );
            })
            .await
        {
            for w in &local_win_refs {
                let _ = w.stop();
            }
            for p in &prod_refs {
                let _ = p.stop();
            }
            return Err(err);
        }

        let global_for_sink = global_ref.clone();
        if let Err(err) = self
            .exec_on_shard(sink_shard, move |sys| {
                let sink = sink_factory(sys);
                let mut s_opt = Some(BatchSinkActor::new(
                    sink,
                    NoopAcknowledger,
                    StageUpstream::new(global_for_sink),
                    batch_config,
                    Some(complete_tx),
                ));
                let _ = sys.spawn_shared_from_mailbox(
                    sink_id,
                    sink_tx,
                    sink_rx,
                    actor_cfg,
                    RunnerHooks::default(),
                    move || s_opt.take().expect("partitioned sink spawns once"),
                );
            })
            .await
        {
            let _ = global_ref.stop();
            let _ = merge_ref.stop();
            for w in &local_win_refs {
                let _ = w.stop();
            }
            for p in &prod_refs {
                let _ = p.stop();
            }
            return Err(err);
        }

        let global_for_metrics = global_ref;
        let processor_metrics: SharedMetricsFn = Arc::new(move |reply| {
            global_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let sink_for_metrics = sink_ref.clone();
        let sink_metrics: SharedMetricsFn = Arc::new(move |reply| {
            sink_for_metrics
                .try_tell(StageMsg::Metrics(reply))
                .map_err(|err| match err {
                    TrySendError::Full(_) => TrySendError::Full(()),
                    TrySendError::Closed(_) => TrySendError::Closed(()),
                    TrySendError::Unavailable => TrySendError::Unavailable,
                })
        });
        let cancel_sink: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if sink_ref.try_tell(StageMsg::Cancel).is_err() {
                let _ = sink_ref.stop();
            }
        });

        let mut prod_iter = prod_refs.into_iter();
        let first_prod = prod_iter.next().expect("non-empty branch_shards checked");
        let extra_producers = prod_iter.collect();

        Ok(PipelineHandle {
            producer: first_prod,
            extra_producers,
            processor_metrics: Some(processor_metrics),
            sink_metrics,
            cancel_sink,
            complete_rx: Some(complete_rx),
        })
    }
}

struct LocalCollectSink<T> {
    items: Rc<RefCell<Vec<T>>>,
}

impl<T: 'static> StageBatchSink for LocalCollectSink<T> {
    type Item = T;
    type Error = Infallible;

    async fn flush_batch(&mut self, _batch_key: u64, items: Vec<T>) -> Result<(), Infallible> {
        self.items.borrow_mut().extend(items);
        Ok(())
    }
}

/// Runtime-agnostic execution extensions for fluent compile-time fused [`StreamSource`] pipelines.
pub trait SharedSourceExt<P, F, R>: Sized
where
    P: StageProducer,
    F: SyncFlow<In = P::Item, Ack = P::Ack>,
    R: GatedActorRuntime,
{
    /// Spawns this fused pipeline onto a single shard's [`ActorSystem<R>`] with zero atomics.
    fn run_local_on_system<S, Ack>(
        self,
        system: &ActorSystem<R>,
        sink: S,
        acknowledger: Ack,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>;

    /// Executes this fused pipeline on a single shard's [`ActorSystem<R>`] and collects all
    /// emitted payloads into a `Vec<F::Out>`.
    fn collect_local_on_system(
        self,
        system: &ActorSystem<R>,
    ) -> impl Future<Output = Result<Vec<F::Out>, String>>;

    /// Spawns this fused pipeline across distinct shards on [`ShardedCore<R>`].
    #[allow(clippy::too_many_arguments)]
    fn run_on_sharded_core<S, Ack, SF>(
        self,
        sharded: &ShardedCore<R>,
        producer_shard: ShardId,
        processor_shard: ShardId,
        sink_shard: ShardId,
        sink_factory: SF,
        batch_config: BatchConfig,
    ) -> impl Future<Output = Result<PipelineHandle<R::Timer>, AskError>>
    where
        P: Send,
        P::Item: Send,
        P::Ack: Send,
        F: Send,
        F::Out: Send,
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        SF: FnOnce(&ActorSystem<R>) -> (S, Ack) + Send + 'static;
}

impl<P, F, R> SharedSourceExt<P, F, R> for StreamSource<P, F>
where
    P: StageProducer,
    F: SyncFlow<In = P::Item, Ack = P::Ack>,
    R: GatedActorRuntime,
{
    fn run_local_on_system<S, Ack>(
        self,
        system: &ActorSystem<R>,
        sink: S,
        acknowledger: Ack,
        batch_config: BatchConfig,
    ) -> LocalPipelineHandle
    where
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
    {
        let (producer, processor, prod_cfg, proc_cfg) = self.into_parts();
        system.spawn_pipeline_3(
            producer,
            processor,
            sink,
            acknowledger,
            prod_cfg,
            proc_cfg,
            batch_config,
        )
    }

    async fn collect_local_on_system(self, system: &ActorSystem<R>) -> Result<Vec<F::Out>, String> {
        let out = Rc::new(RefCell::new(Vec::new()));
        let mut handle = self.run_local_on_system(
            system,
            LocalCollectSink {
                items: Rc::clone(&out),
            },
            NoopAcknowledger,
            BatchConfig::default()
                .with_max_batch_size(64)
                .with_max_batch_timeout(Duration::ZERO),
        );
        match handle.wait_complete().await {
            Ok(Ok(_metrics)) => Ok(Rc::try_unwrap(out)
                .map(RefCell::into_inner)
                .unwrap_or_else(|rc| core::mem::take(&mut *rc.borrow_mut()))),
            Ok(Err(reason)) => Err(reason),
            Err(err) => Err(format!("stream pipeline terminated unexpectedly: {err}")),
        }
    }

    async fn run_on_sharded_core<S, Ack, SF>(
        self,
        sharded: &ShardedCore<R>,
        producer_shard: ShardId,
        processor_shard: ShardId,
        sink_shard: ShardId,
        sink_factory: SF,
        batch_config: BatchConfig,
    ) -> Result<PipelineHandle<R::Timer>, AskError>
    where
        P: Send,
        P::Item: Send,
        P::Ack: Send,
        F: Send,
        F::Out: Send,
        S: StageBatchSink<Item = F::Out>,
        Ack: BatchAcknowledger<P::Ack>,
        SF: FnOnce(&ActorSystem<R>) -> (S, Ack) + Send + 'static,
    {
        let (producer, processor, prod_cfg, proc_cfg) = self.into_parts();
        sharded
            .spawn_pipeline_3(
                producer_shard,
                processor_shard,
                sink_shard,
                move |_| producer,
                move |_| processor,
                sink_factory,
                prod_cfg,
                proc_cfg,
                batch_config,
            )
            .await
    }
}
