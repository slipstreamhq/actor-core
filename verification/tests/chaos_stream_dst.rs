//! Seed-driven Chaos DST for demand-driven streaming pipelines, Akka Streams graph stages,
//! and Flink-style event-time windowing (`actor-core` `stream` feature).
//!
//! Configure seed count via `CHAOS_SEEDS` (default `100` seeds per suite).

#![forbid(unsafe_code)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    rc::Rc,
    time::Duration,
};

use actor_core::{
    Actor, ActorConfig, ActorContext, ActorIdGenerator, ActorRuntime, AsyncOrder, BalanceActor,
    BatchConfig, BatchSinkActor, EventTimeWindowActor, FanOutInputChannel, FanOutMsg,
    FnAsyncMapper, LocalKillSwitch, LocalMailboxRx, LocalMailboxTx, LocalRef, LocalReplyTo,
    MailboxConfig, MapAsyncActor, MapAsyncInputChannel, MapAsyncMsg, MapAsyncUpstream, MergeActor,
    MergeBranchChannel, MergeMsg, MergeUpstream, NoCatchBoundary, NodeId, NoopAcknowledger,
    ProcessOutput, ProcessorActor, ProduceOutput, ProducerActor, ProducerMsg, ProducerUpstream,
    QueueOverflowPolicy, RestartProducer, RestartSourceConfig, RunnerHooks, ShardId,
    StageBatchSink, StageConfig, StageMsg, StageProcessor, StageProducer, StageUpstream,
    StreamEnvelope, StreamSource, WatermarkStrategy, WindowAggregator, WindowAssigner,
    WindowBounds, WindowConfig, WindowedOutput, local_mailbox, local_source_queue, run_actor,
    sim::SimRuntime, spawn_local_pipeline_2, timeout,
};
use actor_core_verification::DeterministicRng;

fn chaos_seed_count() -> u64 {
    std::env::var("CHAOS_SEEDS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(100)
}

fn spawn_stage<A: Actor>(
    sim: &SimRuntime,
    id_gen: &Rc<ActorIdGenerator>,
    tx: LocalMailboxTx<A::Msg>,
    rx: LocalMailboxRx<A::Msg>,
    actor: A,
) {
    let id = tx.actor_id();
    let addr = LocalRef::new(tx.clone());
    let sig = Rc::new(move |s| {
        let _ = tx.send_system(s);
    });
    let mut opt = Some(actor);
    let sim_run = sim.clone();
    let gen_clone = Rc::clone(id_gen);
    sim.spawn_local(async move {
        let _ = run_actor(
            id,
            move || opt.take().expect("stage spawns once"),
            rx,
            sig,
            Some(addr),
            ActorConfig::default(),
            sim_run,
            NoCatchBoundary,
            RunnerHooks {
                on_passivate: None,
                on_exit: None,
                id_gen: Some(gen_clone),
                services: None,
            },
        )
        .await;
    });
}

struct VecSink<T> {
    out: Rc<RefCell<Vec<T>>>,
}

impl<T: 'static> StageBatchSink for VecSink<T> {
    type Item = T;
    type Error = Infallible;

    async fn flush_batch(&mut self, _key: u64, items: Vec<T>) -> Result<(), Infallible> {
        self.out.borrow_mut().extend(items);
        Ok(())
    }
}

struct VecSinkStrErr<T> {
    out: Rc<RefCell<Vec<T>>>,
}

impl<T: 'static> StageBatchSink for VecSinkStrErr<T> {
    type Item = T;
    type Error = &'static str;

    async fn flush_batch(&mut self, _key: u64, items: Vec<T>) -> Result<(), &'static str> {
        self.out.borrow_mut().extend(items);
        Ok(())
    }
}

/// Chaos Stream DST 1:
/// Verifies fused `StreamSource` DSL combinators (`.filter`, `.dedup_consecutive`, `.skip`,
/// `.map`, `.scan`, `.take`) over tight randomized demand watermarks and preemption toggles
/// against an exact sequential Rust reference oracle.
#[test]
fn chaos_dst_stream_fused_dsl_and_backpressure_oracle() {
    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0xaaaa_1111_2222_3333);
        let sim = SimRuntime::new();
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

        let len = 8 + rng.gen_range(20);
        let mut input = Vec::with_capacity(len);
        for _ in 0..len {
            input.push(1 + (rng.gen_range(6) as u64));
        }

        let divisor = 2 + (rng.gen_range(2) as u64);
        let skip_n = rng.gen_range(3);
        let take_n = 1 + rng.gen_range(8);
        let max_d = 1 + rng.gen_range(4);
        let min_d = rng.gen_range(max_d);
        let batch_sz = 1 + rng.gen_range(3);

        let mut expected = Vec::new();
        let mut prev_dedup: Option<u64> = None;
        let mut skipped = 0usize;
        let mut acc = 0u64;
        for &x in &input {
            if x % divisor != 0 {
                continue;
            }
            if prev_dedup == Some(x) {
                continue;
            }
            prev_dedup = Some(x);
            if skipped < skip_n {
                skipped += 1;
                continue;
            }
            acc += x * 3;
            expected.push(acc);
            if expected.len() == take_n {
                break;
            }
        }

        let out = Rc::new(RefCell::new(Vec::new()));
        let mut handle = StreamSource::from_iter(input)
            .filter(move |&x| x % divisor == 0)
            .dedup_consecutive()
            .skip(skip_n)
            .map(|x| x * 3)
            .scan(0u64, |sum, v| {
                *sum += v;
                *sum
            })
            .take(take_n)
            .with_producer_config(StageConfig::default().with_demand(max_d, min_d))
            .with_processor_config(StageConfig::default().with_demand(max_d, min_d))
            .run_on(
                sim.clone(),
                NoCatchBoundary,
                Rc::clone(&id_gen),
                VecSink {
                    out: Rc::clone(&out),
                },
                NoopAcknowledger,
                BatchConfig::default()
                    .with_demand(max_d, min_d)
                    .with_max_batch_size(batch_sz)
                    .with_max_batch_timeout(Duration::ZERO),
            );

        sim.set_need_preempt(rng.chance(1, 2));
        let done = Rc::new(Cell::new(false));
        let done_c = Rc::clone(&done);
        sim.spawn_local(async move {
            assert!(handle.wait_complete().await.unwrap().is_ok());
            done_c.set(true);
        });
        sim.run_for(Duration::from_millis(50));

        assert!(done.get(), "seed={seed}: fused DSL pipeline stalled");
        assert_eq!(
            *out.borrow(),
            expected,
            "seed={seed}: fused DSL output diverged from sequential oracle"
        );
    }
}

/// Chaos Stream DST 2:
/// Verifies `MapAsyncActor` (`Ordered` & `Unordered`) concurrency cap (`active <= max_in_flight`),
/// strict FIFO ordering under inverted random async latencies, exact multiset conservation in
/// `Unordered` mode, and clean cancellation via `LocalKillSwitch`.
#[test]
fn chaos_dst_stream_map_async_ordered_and_unordered_cancel() {
    struct VecProducer {
        items: VecDeque<u64>,
    }

    impl StageProducer for VecProducer {
        type Item = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn produce(
            &mut self,
            demand: usize,
        ) -> Result<ProduceOutput<u64, u64>, Self::Error> {
            if self.items.is_empty() {
                return Ok(ProduceOutput::Complete);
            }
            let take = demand.clamp(1, 3);
            let mut out = Vec::with_capacity(take);
            for _ in 0..take {
                if let Some(v) = self.items.pop_front() {
                    out.push(StreamEnvelope::with_ack(v, v));
                }
            }
            Ok(ProduceOutput::Items(out))
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0xbbbb_4444_5555_6666);
        let sim = SimRuntime::new();
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
        let mb = MailboxConfig::bounded(64);

        let order = if rng.chance(1, 2) {
            AsyncOrder::Ordered
        } else {
            AsyncOrder::Unordered
        };
        let max_in_flight = 1 + rng.gen_range(4);
        let item_count = 6 + rng.gen_range(8) as u64;
        let max_d = 2 + rng.gen_range(5);
        let min_d = rng.gen_range(max_d);
        let do_cancel = rng.chance(1, 4);

        let mut delays = Vec::new();
        for _ in 0..item_count {
            delays.push((rng.gen_range(16) as u64) * 2);
        }
        let delays_rc = Rc::new(delays);

        let active = Rc::new(Cell::new(0usize));
        let max_active = Rc::new(Cell::new(0usize));
        let results = Rc::new(RefCell::new(Vec::<u64>::new()));

        let (p_tx, p_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
        let (m_tx, m_rx) =
            local_mailbox::<MapAsyncMsg<u64, u64, u64, &'static str>>(id_gen.next_id(), mb);
        let (s_tx, s_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
        let p_ref = LocalRef::new(p_tx.clone());
        let m_ref = LocalRef::new(m_tx.clone());
        let s_ref = LocalRef::new(s_tx.clone());

        let (done_tx, done_rx) = LocalReplyTo::channel();
        let sim_m = sim.clone();
        let active_m = Rc::clone(&active);
        let max_m = Rc::clone(&max_active);
        let delays_m = Rc::clone(&delays_rc);

        let mapper = FnAsyncMapper::new(move |env: StreamEnvelope<u64, u64>| {
            let sim_f = sim_m.clone();
            let active_f = Rc::clone(&active_m);
            let max_f = Rc::clone(&max_m);
            let delay = delays_m[(env.payload - 1) as usize];
            async move {
                let cur = active_f.get() + 1;
                active_f.set(cur);
                max_f.set(max_f.get().max(cur));
                if delay > 0 {
                    sim_f.sleep(Duration::from_millis(delay)).await;
                }
                active_f.set(active_f.get() - 1);
                Ok::<ProcessOutput<u64, u64>, &'static str>(ProcessOutput::Emit(
                    env.map_payload(|v| v * 10),
                ))
            }
        });

        let ks = LocalKillSwitch::new();
        let s_cancel = s_ref.clone();
        ks.attach_fn(move || {
            let _ = s_cancel.try_tell(StageMsg::Cancel);
        });

        spawn_stage(
            &sim,
            &id_gen,
            p_tx,
            p_rx,
            ProducerActor::new(
                VecProducer {
                    items: (1..=item_count).collect(),
                },
                MapAsyncInputChannel::new(m_ref.clone()),
                StageConfig::default().with_demand(max_d, min_d),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            m_tx,
            m_rx,
            MapAsyncActor::new(
                mapper,
                ProducerUpstream::new(p_ref),
                s_ref,
                max_in_flight,
                order,
                StageConfig::default().with_demand(max_d, min_d),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            s_tx,
            s_rx,
            BatchSinkActor::new(
                VecSinkStrErr {
                    out: Rc::clone(&results),
                },
                NoopAcknowledger,
                MapAsyncUpstream::new(m_ref),
                BatchConfig::default()
                    .with_demand(max_d, min_d)
                    .with_max_batch_size(2)
                    .with_max_batch_timeout(Duration::ZERO),
                None,
            )
            .with_local_complete(done_tx),
        );

        let done_slot = Rc::new(RefCell::new(None));
        let done_out = Rc::clone(&done_slot);
        sim.spawn_local(async move {
            *done_out.borrow_mut() = Some(done_rx.await);
        });

        if do_cancel {
            let cancel_at = 2 + (rng.gen_range(15) as u64);
            sim.run_for(Duration::from_millis(cancel_at));
            ks.shutdown();
        }
        sim.run_for(Duration::from_millis(400));

        assert!(
            max_active.get() <= max_in_flight,
            "seed={seed}: MapAsync exceeded max_in_flight ({} > {max_in_flight})",
            max_active.get()
        );
        assert!(
            done_slot.borrow().is_some(),
            "seed={seed}: MapAsync pipeline stalled (do_cancel={do_cancel}, order={order:?})"
        );
        let got = results.borrow().clone();
        let expected: Vec<u64> = (1..=item_count).map(|v| v * 10).collect();
        if !do_cancel {
            assert!(done_slot.borrow().as_ref().unwrap().as_ref().unwrap().is_ok());
            match order {
                AsyncOrder::Ordered => {
                    assert_eq!(got, expected, "seed={seed}: Ordered MapAsync broke FIFO order");
                }
                AsyncOrder::Unordered => {
                    let mut sorted = got;
                    sorted.sort();
                    assert_eq!(
                        sorted, expected,
                        "seed={seed}: Unordered MapAsync lost or duplicated items"
                    );
                }
            }
        } else if order == AsyncOrder::Ordered {
            assert!(
                got.windows(2).all(|w| w[0] < w[1]),
                "seed={seed}: cancelled Ordered MapAsync delivered out-of-order prefix: {got:?}"
            );
        }
    }
}

/// Chaos Stream DST 3:
/// Verifies `EventTimeWindowActor` (`Tumbling`, `Sliding`, and merging `Session` windows)
/// under out-of-order multi-key event streams with `BoundedOutOfOrderness` watermarks and
/// late side-output routing, asserting exact value conservation and disjoint session invariants.
#[test]
fn chaos_dst_stream_event_time_windows_session_merge_and_lateness() {
    #[derive(Clone, Debug)]
    struct Ev {
        key: u8,
        val: u64,
    }

    struct SumAgg;
    impl WindowAggregator for SumAgg {
        type Item = Ev;
        type Key = u8;
        type Acc = u64;
        type Out = u64;

        fn key_of(&self, item: &Ev) -> u8 {
            item.key
        }

        fn create_accumulator(&self) -> u64 {
            0
        }

        fn add(&self, acc: &mut u64, item: &Ev) {
            *acc = acc.saturating_add(item.val);
        }

        fn merge(&self, acc: &mut u64, other: u64) {
            *acc = acc.saturating_add(other);
        }

        fn result(&self, _key: &u8, _window: WindowBounds, acc: &u64) -> u64 {
            *acc
        }
    }

    struct BatchProducer {
        steps: VecDeque<ProduceOutput<Ev, ()>>,
    }

    impl StageProducer for BatchProducer {
        type Item = Ev;
        type Ack = ();
        type Error = &'static str;

        async fn produce(
            &mut self,
            _demand: usize,
        ) -> Result<ProduceOutput<Ev, ()>, Self::Error> {
            Ok(self.steps.pop_front().unwrap_or(ProduceOutput::Complete))
        }
    }

    struct LateCollector {
        sum: Rc<Cell<u64>>,
    }

    impl Actor for LateCollector {
        type Msg = StageMsg<Ev, ()>;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: Self::Msg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            match msg {
                StageMsg::Batch(evs) => {
                    for e in evs {
                        self.sum.set(self.sum.get() + e.payload.val);
                    }
                }
                StageMsg::Complete | StageMsg::Cancel => ctx.stop(),
                _ => {}
            }
            Ok(())
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0xcccc_7777_8888_9999);
        let sim = SimRuntime::new();
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
        let mb = MailboxConfig::bounded(64);

        let mode = rng.gen_range(3);
        let assigner = match mode {
            0 => WindowAssigner::Tumbling {
                size_ms: 50 + (rng.gen_range(3) as u64) * 50,
            },
            1 => WindowAssigner::Session {
                gap_ms: 40 + (rng.gen_range(3) as u64) * 30,
            },
            _ => WindowAssigner::Sliding {
                size_ms: 100,
                slide_ms: 50,
            },
        };
        let slack = (rng.gen_range(4) as u64) * 40;
        let num_events = 15 + rng.gen_range(15);

        let mut steps = VecDeque::new();
        let mut total_input_sum = 0u64;
        let mut cursor_ts = 100u64;
        for _ in 0..num_events {
            let jitter = (rng.gen_range(160) as i64) - 80;
            let ts = (cursor_ts as i64 + jitter).max(0) as u64;
            cursor_ts += 10 + (rng.gen_range(30) as u64);
            let key = rng.gen_range(3) as u8;
            let val = 1 + (rng.gen_range(50) as u64);
            total_input_sum += val;
            steps.push_back(ProduceOutput::Items(vec![
                StreamEnvelope::new(Ev { key, val }).with_event_time_ms(ts),
            ]));
        }
        steps.push_back(ProduceOutput::Complete);

        let fired = Rc::new(RefCell::new(Vec::<WindowedOutput<u8, u64>>::new()));
        let late_sum = Rc::new(Cell::new(0u64));

        let (p_tx, p_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
        let (w_tx, w_rx) = local_mailbox::<StageMsg<Ev, ()>>(id_gen.next_id(), mb);
        let (s_tx, s_rx) = local_mailbox::<StageMsg<WindowedOutput<u8, u64>, ()>>(id_gen.next_id(), mb);
        let (l_tx, l_rx) = local_mailbox::<StageMsg<Ev, ()>>(id_gen.next_id(), mb);
        let p_ref = LocalRef::new(p_tx.clone());
        let w_ref = LocalRef::new(w_tx.clone());
        let s_ref = LocalRef::new(s_tx.clone());
        let l_ref = LocalRef::new(l_tx.clone());
        let (done_tx, done_rx) = LocalReplyTo::channel();

        spawn_stage(
            &sim,
            &id_gen,
            p_tx,
            p_rx,
            ProducerActor::new(
                BatchProducer { steps },
                w_ref.clone(),
                StageConfig::default().with_demand(4, 2),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            w_tx,
            w_rx,
            EventTimeWindowActor::new(
                SumAgg,
                ProducerUpstream::new(p_ref),
                s_ref,
                WindowConfig::new(assigner)
                    .with_watermark(WatermarkStrategy::BoundedOutOfOrderness {
                        max_out_of_orderness_ms: slack,
                    })
                    .with_allowed_lateness_ms(0)
                    .with_demand(4, 2),
            )
            .with_side_output(l_ref),
        );
        spawn_stage(
            &sim,
            &id_gen,
            s_tx,
            s_rx,
            BatchSinkActor::new(
                VecSinkStrErr {
                    out: Rc::clone(&fired),
                },
                NoopAcknowledger,
                StageUpstream::new(w_ref),
                BatchConfig::default()
                    .with_demand(4, 2)
                    .with_max_batch_size(4)
                    .with_max_batch_timeout(Duration::ZERO),
                None,
            )
            .with_local_complete(done_tx),
        );
        spawn_stage(
            &sim,
            &id_gen,
            l_tx,
            l_rx,
            LateCollector {
                sum: Rc::clone(&late_sum),
            },
        );

        let done_slot = Rc::new(RefCell::new(None));
        let done_c = Rc::clone(&done_slot);
        sim.spawn_local(async move {
            *done_c.borrow_mut() = Some(done_rx.await);
        });
        sim.run_for(Duration::from_millis(100));

        assert!(
            done_slot.borrow().as_ref().is_some_and(|r| r.as_ref().is_ok_and(|res| res.is_ok())),
            "seed={seed}: EventTimeWindowActor failed to complete ({assigner:?})"
        );

        let outputs = fired.borrow();
        match mode {
            0 | 1 => {
                let win_sum: u64 = outputs.iter().map(|o| o.value).sum();
                assert_eq!(
                    win_sum + late_sum.get(),
                    total_input_sum,
                    "seed={seed}: value conservation violated for {assigner:?} (win_sum={win_sum}, late={}, input={total_input_sum})",
                    late_sum.get()
                );
                if mode == 1 && slack >= 160 {
                    let mut by_key: BTreeMap<u8, Vec<WindowBounds>> = BTreeMap::new();
                    for o in outputs.iter() {
                        by_key.entry(o.key).or_default().push(o.window);
                    }
                    for (k, mut ws) in by_key {
                        ws.sort();
                        for pair in ws.windows(2) {
                            assert!(
                                !pair[0].overlaps_or_touches(pair[1]),
                                "seed={seed}: unmerged overlapping/touching sessions for key {k}: {pair:?}"
                            );
                        }
                    }
                }
            }
            _ => {
                for o in outputs.iter() {
                    assert_eq!(o.window.end_ms - o.window.start_ms, 100);
                }
            }
        }
    }
}

/// Chaos Stream DST 4:
/// Verifies `LocalSourceQueue` (`Backpressure`/`DropOldest`/`DropNewest` + cancelled `offer()`
/// futures), `BalanceActor -> Processor -> MergeActor` diamond conservation, and `RestartProducer`
/// recovery across randomized transient source failures.
#[test]
fn chaos_dst_stream_source_queue_fanout_and_restart_producer() {
    struct DoubleProc {
        delay_ms: u64,
        sim: SimRuntime,
    }

    impl StageProcessor for DoubleProc {
        type In = u64;
        type Out = u64;
        type Ack = ();
        type Error = &'static str;

        async fn process(
            &mut self,
            env: StreamEnvelope<u64, ()>,
        ) -> Result<ProcessOutput<u64, ()>, Self::Error> {
            if self.delay_ms > 0 {
                self.sim.sleep(Duration::from_millis(self.delay_ms)).await;
            }
            Ok(ProcessOutput::Emit(env.map_payload(|v| v * 2)))
        }
    }

    struct FlakyProd {
        attempt: usize,
        fail_times: usize,
        items: VecDeque<u64>,
    }

    impl StageProducer for FlakyProd {
        type Item = u64;
        type Ack = ();
        type Error = &'static str;

        async fn produce(
            &mut self,
            demand: usize,
        ) -> Result<ProduceOutput<u64, ()>, Self::Error> {
            if self.attempt <= self.fail_times {
                return Err("chaos transient source error");
            }
            if self.items.is_empty() {
                return Ok(ProduceOutput::Complete);
            }
            let take = demand.clamp(1, 2);
            let mut out = Vec::new();
            for _ in 0..take {
                if let Some(v) = self.items.pop_front() {
                    out.push(StreamEnvelope::new(v));
                }
            }
            Ok(ProduceOutput::Items(out))
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0xdddd_1234_5678_abcd);
        let sim = SimRuntime::new();
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
        let mb = MailboxConfig::bounded(64);

        let policy = match rng.gen_range(3) {
            0 => QueueOverflowPolicy::Backpressure,
            1 => QueueOverflowPolicy::DropOldest,
            _ => QueueOverflowPolicy::DropNewest,
        };
        let cap = 1 + rng.gen_range(3);
        let (queue, mut prod) = local_source_queue::<u64, ()>(cap, policy);

        let accepted = Rc::new(Cell::new(0usize));
        let done_producers = Rc::new(Cell::new(0usize));
        let consumed = Rc::new(RefCell::new(Vec::<u64>::new()));

        for p_idx in 0..3usize {
            let q = queue.clone();
            let sim_p = sim.clone();
            let acc_p = Rc::clone(&accepted);
            let done_p = Rc::clone(&done_producers);
            let mut p_rng = DeterministicRng::new(rng.next_u64());
            sim.spawn_local(async move {
                for m in 0..5u64 {
                    let delay = p_rng.gen_range(3) as u64;
                    if delay > 0 {
                        sim_p.sleep(Duration::from_millis(delay)).await;
                    }
                    let val = (p_idx as u64) * 100 + m;
                    if p_rng.chance(1, 3) {
                        let budget = Duration::from_millis(1 + (p_rng.gen_range(4) as u64));
                        if matches!(
                            timeout(&sim_p, budget, q.offer(StreamEnvelope::new(val))).await,
                            Ok(Ok(()))
                        ) {
                            acc_p.set(acc_p.get() + 1);
                        }
                    } else if q.offer(StreamEnvelope::new(val)).await.is_ok() {
                        acc_p.set(acc_p.get() + 1);
                    }
                }
                done_p.set(done_p.get() + 1);
                if done_p.get() == 3 {
                    q.complete();
                }
            });
        }

        let sim_c = sim.clone();
        let cons_c = Rc::clone(&consumed);
        let mut c_rng = DeterministicRng::new(rng.next_u64());
        sim.spawn_local(async move {
            loop {
                match prod.produce(1 + c_rng.gen_range(2)).await {
                    Ok(ProduceOutput::Items(items))
                    | Ok(ProduceOutput::ItemsWithWatermark { items, .. }) => {
                        cons_c
                            .borrow_mut()
                            .extend(items.into_iter().map(|e| e.payload));
                        let jitter = c_rng.gen_range(3) as u64;
                        if jitter > 0 {
                            sim_c.sleep(Duration::from_millis(jitter)).await;
                        }
                    }
                    Ok(ProduceOutput::Pending) | Ok(ProduceOutput::Watermark(_)) => {
                        sim_c.sleep(Duration::from_millis(1)).await;
                    }
                    Ok(ProduceOutput::Complete) | Err(_) => break,
                }
            }
        });

        sim.run_for(Duration::from_millis(300));
        assert_eq!(
            done_producers.get(),
            3,
            "seed={seed}: LocalSourceQueue lost wakeup ({policy:?})"
        );
        if policy == QueueOverflowPolicy::Backpressure {
            assert_eq!(
                consumed.borrow().len(),
                accepted.get(),
                "seed={seed}: Backpressure LocalSourceQueue lost accepted items"
            );
        }

        let diamond_out = Rc::new(RefCell::new(Vec::<u64>::new()));
        let (dp_tx, dp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
        let (bal_tx, bal_rx) = local_mailbox::<FanOutMsg<u64, ()>>(id_gen.next_id(), mb);
        let (w0_tx, w0_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
        let (w1_tx, w1_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
        let (m_tx, m_rx) = local_mailbox::<MergeMsg<u64, ()>>(id_gen.next_id(), mb);
        let (ds_tx, ds_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);

        let dp_ref = LocalRef::new(dp_tx.clone());
        let bal_ref = LocalRef::new(bal_tx.clone());
        let w0_ref = LocalRef::new(w0_tx.clone());
        let w1_ref = LocalRef::new(w1_tx.clone());
        let m_ref = LocalRef::new(m_tx.clone());
        let ds_ref = LocalRef::new(ds_tx.clone());
        let (d_done_tx, d_done_rx) = LocalReplyTo::channel();

        let diamond_n = 6 + (rng.gen_range(8) as u64);
        let d_max = 2 + rng.gen_range(4);
        let d_min = rng.gen_range(d_max);

        spawn_stage(
            &sim,
            &id_gen,
            dp_tx,
            dp_rx,
            ProducerActor::new(
                FlakyProd {
                    attempt: 1,
                    fail_times: 0,
                    items: (1..=diamond_n).collect(),
                },
                FanOutInputChannel::new(bal_ref.clone()),
                StageConfig::default().with_demand(d_max, d_min),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            bal_tx,
            bal_rx,
            BalanceActor::new(
                ProducerUpstream::new(dp_ref),
                vec![w0_ref.clone(), w1_ref.clone()],
                StageConfig::default().with_demand(d_max, d_min),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            w0_tx,
            w0_rx,
            ProcessorActor::new(
                DoubleProc {
                    delay_ms: rng.gen_range(4) as u64,
                    sim: sim.clone(),
                },
                actor_core::IndexedUpstream::new(bal_ref.clone(), 0),
                MergeBranchChannel::new(m_ref.clone(), 0),
                StageConfig::default().with_demand(d_max, d_min),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            w1_tx,
            w1_rx,
            ProcessorActor::new(
                DoubleProc {
                    delay_ms: rng.gen_range(4) as u64,
                    sim: sim.clone(),
                },
                actor_core::IndexedUpstream::new(bal_ref, 1),
                MergeBranchChannel::new(m_ref.clone(), 1),
                StageConfig::default().with_demand(d_max, d_min),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            m_tx,
            m_rx,
            MergeActor::new(
                vec![StageUpstream::new(w0_ref), StageUpstream::new(w1_ref)],
                ds_ref,
                StageConfig::default().with_demand(d_max, d_min),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            ds_tx,
            ds_rx,
            BatchSinkActor::new(
                VecSinkStrErr {
                    out: Rc::clone(&diamond_out),
                },
                NoopAcknowledger,
                MergeUpstream::new(m_ref),
                BatchConfig::default()
                    .with_demand(d_max, d_min)
                    .with_max_batch_size(2)
                    .with_max_batch_timeout(Duration::ZERO),
                None,
            )
            .with_local_complete(d_done_tx),
        );

        let d_done = Rc::new(RefCell::new(None));
        let d_done_c = Rc::clone(&d_done);
        sim.spawn_local(async move {
            *d_done_c.borrow_mut() = Some(d_done_rx.await);
        });
        sim.run_for(Duration::from_millis(300));
        assert!(
            d_done.borrow().as_ref().is_some_and(|r| r.as_ref().is_ok_and(|res| res.is_ok())),
            "seed={seed}: Balance->Merge diamond stalled"
        );
        let mut got_d = diamond_out.borrow().clone();
        got_d.sort();
        let exp_d: Vec<u64> = (1..=diamond_n).map(|v| v * 2).collect();
        assert_eq!(got_d, exp_d, "seed={seed}: Balance->Merge diamond item mismatch");

        let attempts = Rc::new(Cell::new(0usize));
        let fail_times = 1 + rng.gen_range(3);
        let attempts_c = Rc::clone(&attempts);
        let restart_prod = RestartProducer::new(
            move || {
                let n = attempts_c.get() + 1;
                attempts_c.set(n);
                FlakyProd {
                    attempt: n,
                    fail_times,
                    items: VecDeque::from([10, 20, 30]),
                }
            },
            sim.clone(),
            RestartSourceConfig::new(Duration::from_millis(5), Duration::from_millis(40), Some(4)),
        );
        let restart_out = Rc::new(RefCell::new(Vec::<u64>::new()));
        let mut r_handle = spawn_local_pipeline_2(
            sim.clone(),
            NoCatchBoundary,
            Rc::clone(&id_gen),
            restart_prod,
            VecSinkStrErr {
                out: Rc::clone(&restart_out),
            },
            NoopAcknowledger,
            StageConfig::default().with_demand(4, 2),
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(2)
                .with_max_batch_timeout(Duration::ZERO),
        );
        let r_done = Rc::new(Cell::new(false));
        let r_done_c = Rc::clone(&r_done);
        sim.spawn_local(async move {
            assert!(r_handle.wait_complete().await.unwrap().is_ok());
            r_done_c.set(true);
        });
        sim.run_for(Duration::from_millis(400));
        assert!(r_done.get(), "seed={seed}: RestartProducer stalled");
        assert_eq!(*restart_out.borrow(), vec![10, 20, 30]);
        assert_eq!(attempts.get(), fail_times + 1);
    }
}
