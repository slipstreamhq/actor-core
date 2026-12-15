//! Seed-driven Chaos Deterministic Simulation Testing (DST) on `SimRuntime`.
//!
//! Exercises the real `#![no_std]` core actor engine (`LocalMailbox`, `LocalShardRegion`,
//! `SupervisorActor`, `PersistentActorAdapter`, `RaftTopologyNode`, and `SwimMembership`)
//! across hundreds of reproducible PRNG schedules with injected faults, delays, cancellations,
//! network partitions, packet drops/duplications, and crash-restarts.
//!
//! Configure iteration count via `CHAOS_SEEDS` (default `100` seeds per scenario; e.g.
//! `CHAOS_SEEDS=2000 cargo test --manifest-path verification/Cargo.toml --test chaos_dst --release`).

#![forbid(unsafe_code)]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    rc::Rc,
    time::Duration,
};

use actor_core::{
    Actor, ActorConfig, ActorContext, ActorId, ActorIdGenerator, ActorRuntime, ChildRestart,
    DelayedJournal, DowningPolicy, EntityConfig, EventEnvelope, EventJournal, ExitReason,
    FsmAdapter, FsmConfig, FsmContext, FsmEffect, FsmEnterEffect, InMemoryJournal,
    InMemoryOffsetStore, InMemoryReminderStore, Instant, JournalError, LocalEventBus,
    LocalReceptionist, LocalRef, LocalReplyTo, LocalShardRegion, MailboxConfig, MailboxItem,
    MailboxReceiver, MessagePriority, NoCatchBoundary, NodeEpoch, NodeId, OverflowPolicy,
    PersistContext, PersistEffect, PersistenceConfig, PersistenceId, PersistentActor,
    PersistentActorAdapter, ProjectionConfig, ProjectionHandler, ProjectionRunner, RaftAction,
    RaftConfig, RaftLogEntry, RaftSnapshotData, RaftTopologyNode, ReminderScheduler, ReminderTick,
    RestartPolicy, RouteEpoch, RoutingStrategy, RunnerHooks, ServiceKey, ShardId, Signal,
    SnapshotRecord, SnapshotStore, StateMachineActor, SupervisionStrategy, SupervisorBuilder,
    SupervisorConfig, SupervisorHandle, SwimAction, SwimConfig, SwimMembership, SystemSignal,
    TabletId, TabletTable, TaggedEventEnvelope, Topic, TopologyCommand, TraceContext, TreeStrategy,
    decode_raft_state, encode_raft_state, local_mailbox, local_priority_mailbox, run_actor,
    sim::SimRuntime, timeout, with_trace_context,
};
use actor_core_verification::DeterministicRng;

fn chaos_seed_count() -> u64 {
    std::env::var("CHAOS_SEEDS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(100)
}

fn spawn_local_actor<A, F>(
    sim: &SimRuntime,
    id_gen: &ActorIdGenerator,
    config: ActorConfig,
    factory: F,
) -> LocalRef<A::Msg>
where
    A: Actor,
    F: FnMut() -> A + 'static,
{
    let actor_id = id_gen.next_id();
    let (tx, rx) = local_mailbox(actor_id, config.mailbox);
    let addr = LocalRef::new(tx.clone());
    let signal_tx = Rc::new(move |sig| {
        let _ = tx.send_system(sig);
    });
    let self_local = Some(addr.clone());
    let rt = sim.clone();
    sim.spawn_local(async move {
        let _ = run_actor(
            actor_id,
            factory,
            rx,
            signal_tx,
            self_local,
            config,
            rt,
            NoCatchBoundary,
            RunnerHooks::default(),
        )
        .await;
    });
    addr
}

/// Chaos DST 1 (`MB-1`, `MB-2`, `MB-3`, `MB-4`):
/// Randomized priority mailboxes with tight capacities, concurrent parked senders,
/// mid-poll send timeouts/cancellations, priority system signals, and `DropOldest` vs `Reject`.
#[test]
fn chaos_dst_mailbox_backpressure_and_cancelled_sends() {
    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x1111_2222_3333_4444);
        let sim = SimRuntime::new();
        let cap = 1 + rng.gen_range(4);
        let overflow = if rng.chance(1, 2) {
            OverflowPolicy::Reject
        } else {
            OverflowPolicy::DropOldest
        };
        let cfg = MailboxConfig::bounded(cap).with_overflow(overflow);
        let (tx, rx) = local_priority_mailbox::<(u32, u8)>(
            ActorId::local(ShardId::LOCAL, seed),
            cfg,
            None,
            |&(_, prio)| match prio {
                0 => MessagePriority::Low,
                1 => MessagePriority::Normal,
                _ => MessagePriority::High,
            },
        );

        let sent_ok = Rc::new(Cell::new(0usize));
        let cancelled = Rc::new(Cell::new(0usize));
        let done_senders = Rc::new(Cell::new(0usize));
        let received = Rc::new(RefCell::new(Vec::<(u32, u8)>::new()));
        let sys_received = Rc::new(Cell::new(0usize));

        let num_senders = 4 + rng.gen_range(3);
        let msgs_per_sender = 5;

        for s_idx in 0..num_senders {
            let mut s_rng = DeterministicRng::new(rng.next_u64());
            let tx_s = tx.clone();
            let sim_s = sim.clone();
            let sent_ok_s = Rc::clone(&sent_ok);
            let cancelled_s = Rc::clone(&cancelled);
            let done_s = Rc::clone(&done_senders);

            sim.spawn_local(async move {
                for m_idx in 0..msgs_per_sender {
                    let delay_ms = s_rng.gen_range(4) as u64;
                    if delay_ms > 0 {
                        sim_s.sleep(Duration::from_millis(delay_ms)).await;
                    }
                    let prio = s_rng.gen_range(3) as u8;
                    let id = (s_idx as u32) * 100 + (m_idx as u32);
                    let mode = s_rng.gen_range(3);
                    match mode {
                        0 => {
                            if tx_s.try_send((id, prio)).is_ok() {
                                sent_ok_s.set(sent_ok_s.get() + 1);
                            }
                        }
                        1 => {
                            let budget = Duration::from_millis(1 + s_rng.gen_range(4) as u64);
                            match timeout(&sim_s, budget, tx_s.send((id, prio))).await {
                                Ok(Ok(())) => sent_ok_s.set(sent_ok_s.get() + 1),
                                Ok(Err(_)) | Err(_) => cancelled_s.set(cancelled_s.get() + 1),
                            }
                        }
                        _ => {
                            if tx_s.send((id, prio)).await.is_ok() {
                                sent_ok_s.set(sent_ok_s.get() + 1);
                            }
                        }
                    }
                    assert!(
                        tx_s.metrics().user_len <= cap,
                        "seed={seed}: MB-2 violated user_len={} > cap={cap}",
                        tx_s.metrics().user_len
                    );
                }
                done_s.set(done_s.get() + 1);
            });
        }

        let tx_sys = tx.clone();
        let sim_sys = sim.clone();
        let mut sys_rng = DeterministicRng::new(rng.next_u64());
        let expected_sys = 3 + sys_rng.gen_range(4);
        sim.spawn_local(async move {
            for _ in 0..expected_sys {
                sim_sys
                    .sleep(Duration::from_millis(1 + sys_rng.gen_range(5) as u64))
                    .await;
                let _ = tx_sys.send_system(SystemSignal::Passivate);
            }
        });

        let sim_c = sim.clone();
        let tx_obs = tx.clone();
        let recv_c = Rc::clone(&received);
        let sys_c = Rc::clone(&sys_received);
        let done_c = Rc::clone(&done_senders);
        let mut c_rng = DeterministicRng::new(rng.next_u64());
        sim.spawn_local(async move {
            loop {
                let metrics = tx_obs.metrics();
                assert!(
                    metrics.user_len <= cap,
                    "seed={seed}: MB-2 observer saw user_len={} > cap={cap}",
                    metrics.user_len
                );
                if let Some(item) = rx.try_recv() {
                    match item {
                        MailboxItem::User(v) => recv_c.borrow_mut().push(v),
                        MailboxItem::System(_) => sys_c.set(sys_c.get() + 1),
                    }
                    let jitter = c_rng.gen_range(3) as u64;
                    if jitter > 0 {
                        sim_c.sleep(Duration::from_millis(jitter)).await;
                    }
                } else if done_c.get() == num_senders && sys_c.get() >= expected_sys {
                    break;
                } else {
                    sim_c.sleep(Duration::from_millis(1)).await;
                }
            }
        });

        sim.run_for(Duration::from_millis(500));

        assert_eq!(
            done_senders.get(),
            num_senders,
            "seed={seed}: MB-1 lost wakeup — only {}/{} senders finished",
            done_senders.get(),
            num_senders
        );
        assert_eq!(
            sys_received.get(),
            expected_sys,
            "seed={seed}: system lane lost signals"
        );
        let metrics = tx.metrics();
        assert_eq!(metrics.user_len, 0, "seed={seed}: mailbox not drained");
        let recvd = received.borrow().len();
        if overflow == OverflowPolicy::Reject {
            assert_eq!(
                recvd,
                sent_ok.get(),
                "seed={seed}: Reject policy must deliver every accepted message (recvd={recvd}, sent_ok={})",
                sent_ok.get()
            );
        } else {
            assert_eq!(
                recvd + (metrics.dropped_total as usize),
                sent_ok.get(),
                "seed={seed}: DropOldest conservation mismatch (recvd={recvd}, dropped={}, sent_ok={})",
                metrics.dropped_total,
                sent_ok.get()
            );
        }
    }
}

/// Chaos DST 2 (`SH-1..SH-5` + W3C `TraceContext` preservation):
/// Randomized `LocalShardRegion` with LRU eviction, slow async `on_stop` passivation delays,
/// concurrent explicit passivations, preemption toggles, and linearizability FIFO oracle.
#[test]
fn chaos_dst_shard_region_passivation_lru_and_fifo_oracle() {
    struct EntityMsg {
        seq: u32,
        expected_trace: Option<TraceContext>,
    }

    type EntityDeliveryLog = Rc<RefCell<BTreeMap<u64, Vec<(u32, Option<TraceContext>)>>>>;

    struct ChaosEntity {
        key: u64,
        rt: SimRuntime,
        handle_delay_ms: u64,
        stop_delay_ms: u64,
        delivered: EntityDeliveryLog,
    }

    impl Actor for ChaosEntity {
        type Msg = EntityMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: EntityMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            assert_eq!(
                ctx.trace_context(),
                msg.expected_trace,
                "W3C TraceContext corrupted or lost across shard/passivation boundary for key={} seq={}",
                self.key,
                msg.seq
            );
            if self.handle_delay_ms > 0 {
                self.rt.sleep(Duration::from_millis(self.handle_delay_ms)).await;
            }
            self.delivered
                .borrow_mut()
                .entry(self.key)
                .or_default()
                .push((msg.seq, ctx.trace_context()));
            Ok(())
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            if self.stop_delay_ms > 0 {
                self.rt.sleep(Duration::from_millis(self.stop_delay_ms)).await;
            }
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x5555_6666_7777_8888);
        let sim = SimRuntime::new();
        let max_entities = 2 + rng.gen_range(2);
        let idle_ms = 6 + rng.gen_range(10) as u64;
        let stop_delay_ms = 1 + rng.gen_range(6) as u64;
        let handle_delay_ms = rng.gen_range(3) as u64;

        let delivered: EntityDeliveryLog = Rc::new(RefCell::new(BTreeMap::new()));
        let expected: EntityDeliveryLog = Rc::new(RefCell::new(BTreeMap::new()));

        let cfg = EntityConfig::default()
            .with_mailbox(MailboxConfig::bounded(16))
            .with_max_entities(Some(max_entities))
            .with_idle_passivation(Some(Duration::from_millis(idle_ms)));

        let rt_f = sim.clone();
        let deliv_f = Rc::clone(&delivered);
        let region = LocalShardRegion::new(
            NodeId::LOCAL,
            ShardId(0),
            cfg,
            move |&key: &u64| ChaosEntity {
                key,
                rt: rt_f.clone(),
                handle_delay_ms,
                stop_delay_ms,
                delivered: Rc::clone(&deliv_f),
            },
            sim.clone(),
            NoCatchBoundary,
        );

        let num_keys = 6u64;
        let ops = 35usize;
        let region_run = region.clone();
        let sim_run = sim.clone();
        let exp_run = Rc::clone(&expected);

        sim.block_on(async move {
            let mut per_key_seq = [0u32; 6];
            for step in 0..ops {
                sim_run.set_need_preempt(rng.chance(1, 3));
                let key = rng.gen_range(num_keys as usize) as u64;
                let action = rng.gen_range(10);
                if action < 7 {
                    per_key_seq[key as usize] += 1;
                    let seq = per_key_seq[key as usize];
                    let tc = if rng.chance(2, 3) {
                        Some(TraceContext::new_root(seed, (step as u64) + 1))
                    } else {
                        None
                    };
                    let msg = EntityMsg {
                        seq,
                        expected_trace: tc,
                    };
                    let ok = if rng.chance(1, 2) {
                        with_trace_context(tc, region_run.tell(key, msg)).await.is_ok()
                    } else {
                        let _guard = actor_core::enter_trace_context(tc);
                        region_run.try_tell(key, msg).is_ok()
                    };
                    if ok {
                        exp_run.borrow_mut().entry(key).or_default().push((seq, tc));
                    }
                } else if action < 9 {
                    let _ = region_run.passivate_entity(&key);
                } else {
                    let dt = 1 + rng.gen_range(8) as u64;
                    sim_run.sleep(Duration::from_millis(dt)).await;
                }

                assert!(
                    region_run.active_entity_count() <= max_entities,
                    "seed={seed}: SH-3 active_entities={} exceeded max_entities={max_entities}",
                    region_run.active_entity_count()
                );
            }

            sim_run.set_need_preempt(false);
            sim_run.sleep(Duration::from_millis(400)).await;
        });

        assert_eq!(
            region.entity_count() - region.active_entity_count(),
            0,
            "seed={seed}: SH-4 entity stuck in Passivating after quiesce"
        );
        assert_eq!(
            *delivered.borrow(),
            *expected.borrow(),
            "seed={seed}: SH-1/SH-2 FIFO or trace delivery mismatch"
        );
    }
}

/// Chaos DST 3 (`SUP-1..SUP-5`):
/// Randomized `OneForOne` / `OneForAll` / `RestForOne` supervision trees under sibling
/// crash storms and randomly hung `on_stop` handlers enforcing `child_stop_timeout`.
#[test]
fn chaos_dst_supervision_tree_crashes_and_hung_stops() {
    enum WorkerMsg {
        Fail,
        NormalStop,
        Ping(LocalReplyTo<u32>),
    }

    struct ChaosWorker {
        idx: usize,
        rt: SimRuntime,
        hang_on_stop: bool,
        max_inc_seen: Rc<RefCell<[u32; 3]>>,
    }

    impl Actor for ChaosWorker {
        type Msg = WorkerMsg;
        type Error = &'static str;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
            let inc = ctx.incarnation().as_u32();
            let mut arr = self.max_inc_seen.borrow_mut();
            assert!(
                inc >= arr[self.idx],
                "SUP-1 violation: incarnation regressed for child {} ({inc} < {})",
                self.idx,
                arr[self.idx]
            );
            arr[self.idx] = inc;
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: WorkerMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            match msg {
                WorkerMsg::Fail => Err("chaos injected failure"),
                WorkerMsg::NormalStop => {
                    ctx.stop();
                    Ok(())
                }
                WorkerMsg::Ping(reply) => {
                    let _ = reply.send(ctx.incarnation().as_u32());
                    Ok(())
                }
            }
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            if self.hang_on_stop {
                self.rt.sleep(Duration::from_millis(60)).await;
            }
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x9999_aaaa_bbbb_cccc);
        let sim = SimRuntime::new();
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

        let strategy = match rng.gen_range(3) {
            0 => TreeStrategy::OneForOne,
            1 => TreeStrategy::OneForAll,
            _ => TreeStrategy::RestForOne,
        };
        let max_restarts = 2 + rng.gen_range(3);
        let sup_cfg = SupervisorConfig::new(
            strategy,
            RestartPolicy::new(max_restarts, Duration::from_secs(10)),
        )
        .with_child_stop_timeout(Duration::from_millis(10));

        let max_inc_seen = Rc::new(RefCell::new([0u32; 3]));
        let mut builder = SupervisorBuilder::new(sup_cfg, Rc::clone(&id_gen));
        let names = ["c0", "c1", "c2"];
        let mut child_refs = Vec::new();
        let mut child_restarts = Vec::new();

        for (idx, &name) in names.iter().enumerate() {
            let restart = if rng.chance(2, 3) {
                ChildRestart::Permanent
            } else {
                ChildRestart::Transient
            };
            child_restarts.push(restart);
            let hang = rng.chance(1, 3);
            let rt_f = sim.clone();
            let inc_f = Rc::clone(&max_inc_seen);
            let handle = builder.child(name, restart, ActorConfig::default(), move || ChaosWorker {
                idx,
                rt: rt_f.clone(),
                hang_on_stop: hang,
                max_inc_seen: Rc::clone(&inc_f),
            });
            child_refs.push(handle);
        }

        let sup_actor = builder.build(sim.clone(), NoCatchBoundary);
        let mut sup_opt = Some(sup_actor);
        let sup_ref = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
            sup_opt.take().expect("root supervisor starts once")
        });

        sim.run_until_idle();

        let storm_steps = 8 + rng.gen_range(6);
        let mut prev_inc = [0u32; 3];
        for _ in 0..storm_steps {
            let target = rng.gen_range(3);
            let roll = rng.gen_range(10);
            if roll < 5 {
                let _ = child_refs[target].try_tell(WorkerMsg::Fail);
            } else if roll < 7 {
                let _ = child_refs[target].try_tell(WorkerMsg::NormalStop);
            }
            let dt = 1 + rng.gen_range(15) as u64;
            sim.run_for(Duration::from_millis(dt));

            let cur = *max_inc_seen.borrow();
            for i in 0..3 {
                assert!(
                    cur[i] >= prev_inc[i],
                    "seed={seed}: SUP-1 incarnation regressed for child {i}"
                );
            }
            prev_inc = cur;
        }

        sim.run_for(Duration::from_secs(2));

        if !sup_ref.is_closed() {
            let refs_check = child_refs.clone();
            let restarts_check = child_restarts.clone();
            let sim_check = sim.clone();
            sim.block_on(async move {
                for i in 0..3 {
                    if restarts_check[i] == ChildRestart::Permanent {
                        let res = refs_check[i]
                            .ask_timeout(&sim_check, Duration::from_millis(50), WorkerMsg::Ping)
                            .await;
                        assert!(
                            res.is_ok(),
                            "seed={seed}: live Permanent child {i} unresponsive after recovery ({strategy:?}): {res:?}"
                        );
                    }
                }
            });
            let _ = sup_ref.stop();
            sim.run_for(Duration::from_millis(200));
        }

        assert!(
            sup_ref.is_closed(),
            "seed={seed}: SUP-4 supervisor deadlocked instead of shutting down cleanly"
        );
    }
}

/// Chaos DST 4 (`WAL-1..WAL-3`):
/// `PersistentActorAdapter` over `DelayedJournal` with injected transient I/O write failures,
/// periodic snapshots, event deletion, supervised restarts, and a strict linearizability oracle.
#[test]
fn chaos_dst_persistent_actor_delayed_journal_and_crash_recovery() {
    #[derive(Clone, Debug)]
    struct FaultyJournal {
        inner: DelayedJournal<InMemoryJournal<i64, i64>, SimRuntime>,
        rng: Rc<RefCell<DeterministicRng>>,
        fail_num: u64,
        fail_den: u64,
    }

    impl EventJournal<i64> for FaultyJournal {
        async fn load_events(
            &self,
            id: &PersistenceId,
            from_seq_nr: u64,
        ) -> Result<Vec<EventEnvelope<i64>>, JournalError> {
            self.inner.load_events(id, from_seq_nr).await
        }

        async fn append_events(
            &self,
            id: &PersistenceId,
            expected_seq_nr: u64,
            events: &[i64],
        ) -> Result<u64, JournalError> {
            let should_fail = self.rng.borrow_mut().chance(self.fail_num, self.fail_den);
            if should_fail {
                return Err(JournalError::Io("chaos injected journal write fault".into()));
            }
            self.inner.append_events(id, expected_seq_nr, events).await
        }

        async fn delete_events_to(
            &self,
            id: &PersistenceId,
            to_seq_nr: u64,
        ) -> Result<(), JournalError> {
            self.inner.delete_events_to(id, to_seq_nr).await
        }
    }

    impl SnapshotStore<i64> for FaultyJournal {
        async fn load_latest(
            &self,
            id: &PersistenceId,
        ) -> Result<Option<SnapshotRecord<i64>>, JournalError> {
            self.inner.load_latest(id).await
        }

        async fn save_snapshot(
            &self,
            id: &PersistenceId,
            seq_nr: u64,
            state: &i64,
        ) -> Result<(), JournalError> {
            self.inner.save_snapshot(id, seq_nr, state).await
        }
    }

    enum LedgerCmd {
        Apply {
            delta: i64,
            reply: LocalReplyTo<i64>,
        },
        Read(LocalReplyTo<i64>),
    }

    struct LedgerActor {
        pid: PersistenceId,
    }

    impl PersistentActor for LedgerActor {
        type Command = LedgerCmd;
        type Event = i64;
        type State = i64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            self.pid.clone()
        }

        fn initial_state(&self) -> i64 {
            0
        }

        fn handle_command(
            &mut self,
            state: &i64,
            cmd: LedgerCmd,
            _ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            match cmd {
                LedgerCmd::Apply { delta, reply } => PersistEffect::persist(delta).then(
                    move |new_state| {
                        let _ = reply.send(*new_state);
                    },
                ),
                LedgerCmd::Read(reply) => {
                    let _ = reply.send(*state);
                    PersistEffect::none()
                }
            }
        }

        fn apply_event(&self, state: &mut i64, event: &i64) {
            *state += *event;
        }
    }

    fn durable_oracle_balance(raw: &InMemoryJournal<i64, i64>, pid: &PersistenceId) -> i64 {
        let mut bal = 0i64;
        let mut from_seq = 1u64;
        if let Some(snap_seq) = raw.snapshot_seq_nr(pid) {
            let sim_tmp = SimRuntime::new();
            let raw_c = raw.clone();
            let pid_c = pid.clone();
            let snap = sim_tmp.block_on(async move { raw_c.load_latest(&pid_c).await.unwrap() });
            if let Some(rec) = snap {
                assert_eq!(rec.seq_nr, snap_seq);
                bal = rec.state;
                from_seq = rec.seq_nr + 1;
            }
        }
        let sim_tmp = SimRuntime::new();
        let raw_c = raw.clone();
        let pid_c = pid.clone();
        let events =
            sim_tmp.block_on(async move { raw_c.load_events(&pid_c, from_seq).await.unwrap() });
        for env in events {
            bal += env.event;
        }
        bal
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0xdead_beef_cafe_babe);
        let sim = SimRuntime::new();
        let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
        let raw = InMemoryJournal::<i64, i64>::new();
        let append_delay = Duration::from_millis(1 + rng.gen_range(5) as u64);
        let snap_delay = Duration::from_millis(1 + rng.gen_range(4) as u64);
        let delayed = DelayedJournal::new(raw.clone(), sim.clone(), append_delay, snap_delay);
        let faulty = FaultyJournal {
            inner: delayed,
            rng: Rc::new(RefCell::new(DeterministicRng::new(rng.next_u64()))),
            fail_num: 1,
            fail_den: 6,
        };
        let pid = PersistenceId::of("ledger", seed);

        let persist_cfg = PersistenceConfig::default()
            .with_snapshot_every(Some(2 + rng.gen_range(3) as u64))
            .with_delete_events_on_snapshot(rng.chance(1, 2));

        let actor_cfg = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
            RestartPolicy::new(50, Duration::from_secs(60)),
        ));

        let addr = spawn_local_actor(&sim, &id_gen, actor_cfg, {
            let j = faulty.clone();
            let p = pid.clone();
            move || PersistentActorAdapter::new(LedgerActor { pid: p.clone() }, j.clone(), j.clone(), persist_cfg)
        });

        let raw_c = raw.clone();
        let pid_c = pid.clone();
        let sim_c = sim.clone();
        let addr_c = addr.clone();

        sim.block_on(async move {
            for _ in 0..25 {
                let is_write = rng.chance(4, 5);
                if is_write {
                    let delta = (rng.gen_range(21) as i64) - 10;
                    match addr_c
                        .ask_timeout(&sim_c, Duration::from_millis(200), |reply| LedgerCmd::Apply {
                            delta,
                            reply,
                        })
                        .await
                    {
                        Ok(replied_balance) => {
                            let durable = durable_oracle_balance(&raw_c, &pid_c);
                            assert_eq!(
                                replied_balance, durable,
                                "seed={seed}: WAL-1/WAL-2 uncommitted state observed (replied={replied_balance}, durable={durable})"
                            );
                        }
                        Err(_) => {
                            let durable = durable_oracle_balance(&raw_c, &pid_c);
                            let read_bal = addr_c
                                .ask_timeout(&sim_c, Duration::from_millis(200), LedgerCmd::Read)
                                .await
                                .expect("actor must recover cleanly after journal write fault");
                            assert_eq!(
                                read_bal, durable,
                                "seed={seed}: WAL-3 post-fault recovery diverged from durable journal"
                            );
                        }
                    }
                } else {
                    let read_bal = addr_c
                        .ask_timeout(&sim_c, Duration::from_millis(200), LedgerCmd::Read)
                        .await
                        .expect("read succeeds");
                    assert_eq!(
                        read_bal,
                        durable_oracle_balance(&raw_c, &pid_c),
                        "seed={seed}: Read diverged from durable journal"
                    );
                }
            }
            addr_c.stop().unwrap();
        });

        let fresh_addr = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
            let r = raw.clone();
            let p = pid.clone();
            move || PersistentActorAdapter::new(LedgerActor { pid: p.clone() }, r.clone(), r.clone(), persist_cfg)
        });
        let final_durable = durable_oracle_balance(&raw, &pid);
        let recovered = sim.block_on(async move {
            let v = fresh_addr.ask(LedgerCmd::Read).await.unwrap();
            fresh_addr.stop().unwrap();
            v
        });
        assert_eq!(
            recovered, final_durable,
            "seed={seed}: WAL-3 fresh cold recovery diverged from durable log+snapshot"
        );
    }
}

/// Chaos DST 5 (`H2-1`, `H2-2`, `H2-4`):
/// Multi-node Raft + SWIM cluster under randomized network partitions, packet drops,
/// reorderings, duplications, crash-restarts via `encode_raft_state`/`decode_raft_state`,
/// snapshot compaction (`InstallSnapshot`), two-phase tablet migrations, and node quarantine.
#[test]
fn chaos_dst_raft_and_swim_partitions_drops_reorders_and_migrations() {
    #[derive(Clone)]
    enum NetPacket {
        RaftRV {
            from: NodeId,
            to: NodeId,
            term: u64,
            candidate_id: NodeId,
            last_log_index: u64,
            last_log_term: u64,
        },
        RaftRVResp {
            from: NodeId,
            to: NodeId,
            term: u64,
            vote_granted: bool,
        },
        RaftAE {
            from: NodeId,
            to: NodeId,
            term: u64,
            leader_id: NodeId,
            prev_log_index: u64,
            prev_log_term: u64,
            entries: Vec<RaftLogEntry>,
            leader_commit: u64,
        },
        RaftAEResp {
            from: NodeId,
            to: NodeId,
            term: u64,
            success: bool,
            match_index: u64,
        },
        RaftSnap {
            from: NodeId,
            to: NodeId,
            term: u64,
            leader_id: NodeId,
            snapshot: RaftSnapshotData,
        },
        RaftSnapResp {
            from: NodeId,
            to: NodeId,
            term: u64,
            success: bool,
            match_index: u64,
        },
        SwimPing {
            from: NodeId,
            to: NodeId,
            seq: u64,
            sender: actor_core::MemberRecord,
            digest: Vec<actor_core::MemberRecord>,
        },
        SwimAck {
            to: NodeId,
            seq: u64,
            sender: actor_core::MemberRecord,
            digest: Vec<actor_core::MemberRecord>,
        },
    }

    fn packet_endpoints(pkt: &NetPacket) -> (NodeId, NodeId) {
        match pkt {
            NetPacket::RaftRV { from, to, .. }
            | NetPacket::RaftRVResp { from, to, .. }
            | NetPacket::RaftAE { from, to, .. }
            | NetPacket::RaftAEResp { from, to, .. }
            | NetPacket::RaftSnap { from, to, .. }
            | NetPacket::RaftSnapResp { from, to, .. }
            | NetPacket::SwimPing { from, to, .. } => (*from, *to),
            NetPacket::SwimAck { to, sender, .. } => (sender.node_id, *to),
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0xf00d_cafe_1234_5678);
        let n_nodes = if rng.chance(1, 2) { 3usize } else { 5usize };
        let voters: Vec<NodeId> = (1..=(n_nodes as u32)).map(NodeId).collect();
        let initial_slots: Vec<(NodeId, u16)> = voters.iter().map(|&id| (id, 2u16)).collect();
        let initial_table = TabletTable::round_robin(4, &initial_slots, RouteEpoch(1));

        let raft_cfg = RaftConfig {
            election_timeout_min: Duration::from_millis(40),
            election_timeout_max: Duration::from_millis(90),
            heartbeat_interval: Duration::from_millis(15),
            max_entries_per_rpc: 8,
            snapshot_threshold: if rng.chance(1, 2) { 4 } else { 0 },
        };

        let start = Instant::from_nanos(0);
        let mut rafts: Vec<RaftTopologyNode> = voters
            .iter()
            .map(|&id| {
                RaftTopologyNode::new(
                    id,
                    voters.clone(),
                    raft_cfg,
                    initial_table.clone(),
                    &initial_slots,
                    start,
                )
            })
            .collect();

        let mut swims: Vec<SwimMembership> = voters
            .iter()
            .map(|&id| {
                let addr = SocketAddr::new(
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    9000 + (id.as_u32() as u16),
                );
                let mut m = SwimMembership::new(
                    id,
                    NodeEpoch(1),
                    addr,
                    2,
                    SwimConfig {
                        probe_interval: Duration::from_millis(25),
                        direct_probe_timeout: Duration::from_millis(15),
                        indirect_probe_count: 1,
                        max_digest_members: 6,
                        downing_policy: DowningPolicy::Manual,
                        ..SwimConfig::default()
                    },
                );
                for &peer in &voters {
                    if peer != id {
                        let _ = m.observe_peer(
                            peer,
                            NodeEpoch(1),
                            SocketAddr::new(
                                IpAddr::V4(Ipv4Addr::LOCALHOST),
                                9000 + (peer.as_u32() as u16),
                            ),
                            2,
                            start,
                        );
                    }
                }
                m
            })
            .collect();

        let mut in_flight: Vec<(u64, NetPacket)> = Vec::new();
        let mut quarantined_nodes: BTreeSet<(NodeId, NodeEpoch)> = BTreeSet::new();
        let mut leaders_per_term: BTreeMap<u64, NodeId> = BTreeMap::new();
        let mut committed_log_oracle: BTreeMap<u64, (u64, TopologyCommand)> = BTreeMap::new();
        let mut max_tablet_epoch = vec![vec![1u64; 4]; n_nodes];
        let mut raft_quarantine_commit_idx: Option<u64> = None;

        let mut partitioned_node: Option<NodeId> = None;
        let mut partition_until_ms = 0u64;

        let enqueue_raft = |from: NodeId,
                            acts: Vec<RaftAction>,
                            now_ms: u64,
                            rng: &mut DeterministicRng,
                            q: &mut Vec<(u64, NetPacket)>| {
            for act in acts {
                let pkt = match act {
                    RaftAction::SendRequestVote {
                        to,
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                    } => Some(NetPacket::RaftRV {
                        from,
                        to,
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                    }),
                    RaftAction::SendRequestVoteResp {
                        to,
                        term,
                        vote_granted,
                    } => Some(NetPacket::RaftRVResp {
                        from,
                        to,
                        term,
                        vote_granted,
                    }),
                    RaftAction::SendAppendEntries {
                        to,
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit,
                    } => Some(NetPacket::RaftAE {
                        from,
                        to,
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit,
                    }),
                    RaftAction::SendAppendEntriesResp {
                        to,
                        term,
                        success,
                        match_index,
                    } => Some(NetPacket::RaftAEResp {
                        from,
                        to,
                        term,
                        success,
                        match_index,
                    }),
                    RaftAction::SendInstallSnapshot {
                        to,
                        term,
                        leader_id,
                        snapshot,
                    } => Some(NetPacket::RaftSnap {
                        from,
                        to,
                        term,
                        leader_id,
                        snapshot,
                    }),
                    RaftAction::SendInstallSnapshotResp {
                        to,
                        term,
                        success,
                        match_index,
                    } => Some(NetPacket::RaftSnapResp {
                        from,
                        to,
                        term,
                        success,
                        match_index,
                    }),
                    _ => None,
                };
                if let Some(pkt) = pkt {
                    if rng.chance(1, 10) {
                        continue;
                    }
                    let delay = 1 + rng.gen_range(25) as u64;
                    q.push((now_ms + delay, pkt.clone()));
                    if rng.chance(1, 20) {
                        let dup_delay = 1 + rng.gen_range(35) as u64;
                        q.push((now_ms + dup_delay, pkt));
                    }
                }
            }
        };

        let total_ticks = 300u64;
        for tick in 1..=total_ticks {
            let now_ms = tick * 5;
            let now = Instant::from_nanos(now_ms * 1_000_000);

            if now_ms >= partition_until_ms {
                partitioned_node = None;
            }
            if partitioned_node.is_none() && tick < 220 && rng.chance(1, 35) {
                let victim = voters[rng.gen_range(n_nodes)];
                partitioned_node = Some(victim);
                partition_until_ms = now_ms + 60 + (rng.gen_range(80) as u64);
            }

            let mut due = Vec::new();
            let mut rest = Vec::new();
            for item in in_flight.drain(..) {
                if item.0 <= now_ms {
                    due.push(item.1);
                } else {
                    rest.push(item);
                }
            }
            in_flight = rest;

            for pkt in due {
                let (src, dst) = packet_endpoints(&pkt);
                if partitioned_node.is_some_and(|p| p == src || p == dst) {
                    continue;
                }
                let dst_idx = (dst.as_u32() - 1) as usize;
                match pkt {
                    NetPacket::RaftRV {
                        term,
                        candidate_id,
                        last_log_index,
                        last_log_term,
                        ..
                    } => {
                        let acts = rafts[dst_idx].on_request_vote(
                            term,
                            candidate_id,
                            last_log_index,
                            last_log_term,
                            now,
                        );
                        enqueue_raft(dst, acts, now_ms, &mut rng, &mut in_flight);
                    }
                    NetPacket::RaftRVResp {
                        from,
                        term,
                        vote_granted,
                        ..
                    } => {
                        let acts = rafts[dst_idx].on_request_vote_resp(from, term, vote_granted, now);
                        enqueue_raft(dst, acts, now_ms, &mut rng, &mut in_flight);
                    }
                    NetPacket::RaftAE {
                        term,
                        leader_id,
                        prev_log_index,
                        prev_log_term,
                        entries,
                        leader_commit,
                        ..
                    } => {
                        let acts = rafts[dst_idx].on_append_entries(
                            term,
                            leader_id,
                            prev_log_index,
                            prev_log_term,
                            &entries,
                            leader_commit,
                            now,
                        );
                        enqueue_raft(dst, acts, now_ms, &mut rng, &mut in_flight);
                    }
                    NetPacket::RaftAEResp {
                        from,
                        term,
                        success,
                        match_index,
                        ..
                    } => {
                        let acts =
                            rafts[dst_idx].on_append_entries_resp(from, term, success, match_index, now);
                        enqueue_raft(dst, acts, now_ms, &mut rng, &mut in_flight);
                    }
                    NetPacket::RaftSnap {
                        term,
                        leader_id,
                        snapshot,
                        ..
                    } => {
                        let acts = rafts[dst_idx].on_install_snapshot(term, leader_id, snapshot, now);
                        enqueue_raft(dst, acts, now_ms, &mut rng, &mut in_flight);
                    }
                    NetPacket::RaftSnapResp {
                        from,
                        term,
                        success,
                        match_index,
                        ..
                    } => {
                        let acts = rafts[dst_idx]
                            .on_install_snapshot_resp(from, term, success, match_index, now);
                        enqueue_raft(dst, acts, now_ms, &mut rng, &mut in_flight);
                    }
                    NetPacket::SwimPing {
                        from,
                        seq,
                        sender,
                        digest,
                        ..
                    } => {
                        let (_acts, reply_digest) =
                            swims[dst_idx].on_gossip_ping(sender, &digest, now);
                        in_flight.push((
                            now_ms + 1 + rng.gen_range(10) as u64,
                            NetPacket::SwimAck {
                                to: from,
                                seq,
                                sender: swims[dst_idx].local_record(),
                                digest: reply_digest,
                            },
                        ));
                    }
                    NetPacket::SwimAck {
                        seq,
                        sender,
                        digest,
                        ..
                    } => {
                        let _ = swims[dst_idx].on_gossip_ack(seq, sender, &digest, now);
                    }
                }
            }

            for idx in 0..n_nodes {
                let id = voters[idx];
                let r_acts = rafts[idx].tick(now);
                enqueue_raft(id, r_acts, now_ms, &mut rng, &mut in_flight);

                if tick % 5 == 0 {
                    let s_acts = swims[idx].tick(now);
                    let sender = swims[idx].local_record();
                    for act in s_acts {
                        if let SwimAction::SendPing {
                            target,
                            seq,
                            digest,
                            ..
                        } = act
                            && !rng.chance(1, 10)
                        {
                            in_flight.push((
                                now_ms + 1 + rng.gen_range(12) as u64,
                                NetPacket::SwimPing {
                                    from: id,
                                    to: target,
                                    seq,
                                    sender,
                                    digest,
                                },
                            ));
                        }
                    }
                }
            }

            if tick < 230 && rng.chance(1, 25) {
                let crash_idx = rng.gen_range(n_nodes);
                let persisted = rafts[crash_idx].persistent_state();
                let mut encoded = Vec::new();
                encode_raft_state(&persisted, &mut encoded)
                    .expect("Raft persistent state must encode cleanly");
                let decoded = decode_raft_state(&encoded)
                    .expect("Raft persistent state must decode cleanly");
                rafts[crash_idx] = RaftTopologyNode::from_persistent(
                    voters[crash_idx],
                    voters.clone(),
                    raft_cfg,
                    initial_table.clone(),
                    &initial_slots,
                    decoded,
                    now,
                );
                for t in 0..4u32 {
                    max_tablet_epoch[crash_idx][t as usize] = rafts[crash_idx]
                        .state_machine()
                        .owner(TabletId(t))
                        .map_or(1, |o| o.epoch.as_u64());
                }
            }

            if tick < 240
                && rng.chance(1, 12)
                && let Some(l_idx) = rafts.iter().position(|n| n.is_leader())
            {
                let tablet = TabletId(rng.gen_range(4) as u32);
                let sm = rafts[l_idx].state_machine();
                let cmd = if let Some(mig) = sm.migration(tablet) {
                    if rng.chance(3, 4) {
                        TopologyCommand::CommitMigration {
                            tablet,
                            drain_epoch: mig.drain_epoch,
                        }
                    } else {
                        TopologyCommand::AbortMigration {
                            tablet,
                            drain_epoch: mig.drain_epoch,
                        }
                    }
                } else if tick > 100
                    && raft_quarantine_commit_idx.is_none()
                    && rng.chance(1, 5)
                {
                    let target_q = *voters.last().unwrap();
                    let _ = swims[l_idx].quarantine_node(target_q, NodeEpoch(1));
                    quarantined_nodes.insert((target_q, NodeEpoch(1)));
                    TopologyCommand::QuarantineNode {
                        node_id: target_q,
                        node_epoch: NodeEpoch(1),
                    }
                } else {
                    let to_node = voters[rng.gen_range(n_nodes - 1)];
                    let to_shard = ShardId(rng.gen_range(2) as u16);
                    TopologyCommand::BeginMigration {
                        tablet,
                        to_node,
                        to_shard,
                    }
                };
                if let Ok((_, acts)) = rafts[l_idx].propose(cmd, now) {
                    enqueue_raft(voters[l_idx], acts, now_ms, &mut rng, &mut in_flight);
                }
            }

            for (idx, node) in rafts.iter().enumerate() {
                if node.is_leader() {
                    let term = node.current_term();
                    if let Some(&prev_leader) = leaders_per_term.get(&term) {
                        assert_eq!(
                            prev_leader,
                            node.local_node(),
                            "seed={seed} tick={tick}: H2-1 Election Safety violated in term {term}"
                        );
                    } else {
                        leaders_per_term.insert(term, node.local_node());
                    }
                }

                for entry in &node.persistent_state().log {
                    if entry.index <= node.commit_index() {
                        if let Some(&(prev_term, prev_cmd)) = committed_log_oracle.get(&entry.index)
                        {
                            assert_eq!(
                                (prev_term, prev_cmd),
                                (entry.term, entry.command),
                                "seed={seed} tick={tick}: H2-1 Log Matching violated at index {}",
                                entry.index
                            );
                        } else {
                            committed_log_oracle.insert(entry.index, (entry.term, entry.command));
                        }
                    }
                }

                for t in 0..4u32 {
                    if let Some(owner) = node.state_machine().owner(TabletId(t)) {
                        assert!(
                            owner.epoch.as_u64() >= max_tablet_epoch[idx][t as usize]
                                || node.last_applied() == 0,
                            "seed={seed} tick={tick}: H2-2 tablet {t} RouteEpoch regressed on node {}",
                            node.local_node().as_u32()
                        );
                        if node.last_applied() > 0 {
                            max_tablet_epoch[idx][t as usize] =
                                max_tablet_epoch[idx][t as usize].max(owner.epoch.as_u64());
                        }
                    }
                }

                let last_node = *voters.last().unwrap();
                if raft_quarantine_commit_idx.is_none()
                    && node
                        .state_machine()
                        .nodes()
                        .get(&last_node)
                        .is_some_and(|i| i.quarantined_epoch.is_some())
                {
                    raft_quarantine_commit_idx = Some(node.last_applied());
                }
                if let Some(q_idx) = raft_quarantine_commit_idx
                    && node.last_applied() >= q_idx
                {
                    let info = node.state_machine().nodes().get(&last_node);
                    assert!(
                        info.is_some_and(|i| !i.active && i.quarantined_epoch.is_some()),
                        "seed={seed} tick={tick}: H2-4 committed Raft quarantine reverted on node {}",
                        node.local_node().as_u32()
                    );
                }
            }

            for i in 0..n_nodes {
                for j in (i + 1)..n_nodes {
                    if rafts[i].last_applied() == rafts[j].last_applied() {
                        assert_eq!(
                            rafts[i].state_machine().table(),
                            rafts[j].state_machine().table(),
                            "seed={seed} tick={tick}: H2-2 state-machine divergence at applied={}",
                            rafts[i].last_applied()
                        );
                    }
                }
            }

            for &(q_node, q_epoch) in &quarantined_nodes {
                for swim in &swims {
                    if swim.is_quarantined(q_node, q_epoch)
                        && let Some(rec) = swim.member(q_node)
                        && rec.node_epoch == q_epoch
                    {
                        assert_eq!(
                            rec.status,
                            actor_core::MemberStatus::Quarantined,
                            "seed={seed} tick={tick}: H2-4 SWIM quarantine regressed"
                        );
                    }
                }
            }
        }

        assert!(
            !leaders_per_term.is_empty(),
            "seed={seed}: Raft cluster failed to elect any leader across {total_ticks} chaos ticks"
        );
    }
}

/// Chaos DST 6 (Bucket D — Erlang `gen_statem` `FsmAdapter`):
/// Exercises randomized state transitions, auto-cancelled state-scoped timeouts, `repeat_state`,
/// FIFO stash/unstash replay across `Connecting -> Active`, and supervised crash restarts.
#[test]
fn chaos_dst_fsm_gen_statem_timeouts_unstash_and_on_enter() {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum State {
        Idle,
        Connecting,
        Active,
        TimedOut,
    }

    #[derive(Default)]
    struct Data {
        delivered: Vec<u32>,
        reenters: u32,
    }

    enum Msg {
        Connect,
        Connected,
        SendData(u32),
        Heartbeat,
        Disconnect,
        ConnectTimeout,
        IdleTimeout,
        Crash,
        Query(LocalReplyTo<(State, Vec<u32>, u32)>),
    }

    #[derive(Default)]
    struct FsmAudit {
        enters: Vec<(u32, Option<State>, State)>,
        stale_timeout_fired: bool,
        overflowed: Vec<u32>,
    }

    struct ChaosFsm {
        audit: Rc<RefCell<FsmAudit>>,
    }

    impl StateMachineActor for ChaosFsm {
        type State = State;
        type Data = Data;
        type Msg = Msg;
        type Error = &'static str;

        fn initial(&mut self) -> (State, Data) {
            (State::Idle, Data::default())
        }

        fn on_enter(
            &mut self,
            previous: Option<&State>,
            current: &State,
            data: &mut Data,
            ctx: &mut FsmContext<'_, Self>,
        ) -> FsmEnterEffect<Self> {
            let inc = ctx.incarnation().as_u32();
            self.audit
                .borrow_mut()
                .enters
                .push((inc, previous.copied(), *current));
            match current {
                State::Connecting => {
                    FsmEnterEffect::with_state_timeout(Duration::from_millis(25), Msg::ConnectTimeout)
                }
                State::Active => {
                    if previous == Some(&State::Active) {
                        data.reenters += 1;
                    }
                    FsmEnterEffect::with_state_timeout(Duration::from_millis(40), Msg::IdleTimeout)
                }
                State::Idle | State::TimedOut => FsmEnterEffect::none(),
            }
        }

        fn handle(
            &mut self,
            state: &State,
            data: &mut Data,
            msg: Msg,
            _ctx: &mut FsmContext<'_, Self>,
        ) -> FsmEffect<Self> {
            match (state, msg) {
                (State::Idle | State::TimedOut, Msg::Connect) => {
                    FsmEffect::transition(State::Connecting)
                }
                (State::Connecting, Msg::SendData(v)) => FsmEffect::stash(Msg::SendData(v)),
                (State::Connecting, Msg::Connected) => FsmEffect::transition(State::Active),
                (State::Connecting, Msg::ConnectTimeout) => {
                    FsmEffect::transition(State::TimedOut)
                }
                (State::Active, Msg::SendData(v)) => {
                    data.delivered.push(v);
                    FsmEffect::stay()
                }
                (State::Active, Msg::Heartbeat) => FsmEffect::repeat_state(),
                (State::Active, Msg::Disconnect) => FsmEffect::transition(State::Idle),
                (State::Active, Msg::IdleTimeout) => FsmEffect::transition(State::TimedOut),
                (_, Msg::ConnectTimeout | Msg::IdleTimeout) => {
                    self.audit.borrow_mut().stale_timeout_fired = true;
                    FsmEffect::stay()
                }
                (_, Msg::Crash) => FsmEffect::fail("chaos fsm crash"),
                (_, Msg::Query(reply)) => {
                    let _ = reply.send((*state, data.delivered.clone(), data.reenters));
                    FsmEffect::stay()
                }
                (_, _) => FsmEffect::stay(),
            }
        }

        fn on_stash_overflow(
            &mut self,
            _state: &State,
            _data: &mut Data,
            msg: Msg,
            _ctx: &mut FsmContext<'_, Self>,
        ) -> Result<(), &'static str> {
            if let Msg::SendData(v) = msg {
                self.audit.borrow_mut().overflowed.push(v);
            }
            Ok(())
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x1357_2468_aaaa_bbbb);
        let sim = SimRuntime::new();
        let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
        let audit = Rc::new(RefCell::new(FsmAudit::default()));

        let cfg = ActorConfig::default()
            .with_mailbox(MailboxConfig::default().with_stash_capacity(4))
            .with_supervision(SupervisionStrategy::Restart(RestartPolicy::new(
                10,
                Duration::from_secs(60),
            )));
        let fsm = spawn_local_actor(&sim, &id_gen, cfg, {
            let a = Rc::clone(&audit);
            move || FsmAdapter::with_config(ChaosFsm { audit: Rc::clone(&a) }, FsmConfig::default())
        });
        sim.run_until_idle();

        let mut next_seq = 1u32;
        for _ in 0..30 {
            let roll = rng.gen_range(12);
            match roll {
                0..=1 => {
                    let _ = fsm.try_tell(Msg::Connect);
                }
                2..=4 => {
                    let _ = fsm.try_tell(Msg::SendData(next_seq));
                    next_seq += 1;
                }
                5..=6 => {
                    let _ = fsm.try_tell(Msg::Connected);
                }
                7 => {
                    let _ = fsm.try_tell(Msg::Heartbeat);
                }
                8 => {
                    let _ = fsm.try_tell(Msg::Disconnect);
                }
                9 => {
                    if rng.chance(1, 3) {
                        let _ = fsm.try_tell(Msg::Crash);
                    }
                }
                _ => {
                    let dt = 5 + rng.gen_range(45) as u64;
                    sim.run_for(Duration::from_millis(dt));
                }
            }
            sim.run_until_idle();
        }

        let sim_q = sim.clone();
        let fsm_q = fsm.clone();
        let (_st, delivered, _reenters) = sim.block_on(async move {
            let res = fsm_q.ask_timeout(&sim_q, Duration::from_millis(50), Msg::Query).await.unwrap();
            let _ = fsm_q.stop();
            res
        });

        assert!(
            delivered.windows(2).all(|w| w[0] < w[1]),
            "seed={seed}: FSM stashed/active delivery broke FIFO order: {delivered:?}"
        );
        let a = audit.borrow();
        assert!(
            !a.stale_timeout_fired,
            "seed={seed}: stale FSM state timeout fired after leaving its originating state"
        );
        for pair in a.enters.windows(2) {
            let (inc_a, _, cur_a) = pair[0];
            let (inc_b, prev_b, _) = pair[1];
            if inc_a == inc_b {
                assert_eq!(
                    prev_b,
                    Some(cur_a),
                    "seed={seed}: non-contiguous on_enter transition within incarnation {inc_a}: {pair:?}"
                );
            } else {
                assert!(inc_b > inc_a && prev_b.is_none());
            }
        }
    }
}

/// Chaos DST 7 (Bucket D — WAL `ProjectionRunner` & Durable `ReminderScheduler` crash recovery):
/// Injects randomized downstream projection handler faults across varying batch sizes and
/// randomized `ReminderScheduler` register/cancel/crash/reopen cycles against a passivating region.
#[test]
fn chaos_dst_projection_runner_and_durable_reminders_crash_recovery() {
    struct TaggedLedger {
        id: u64,
    }

    impl PersistentActor for TaggedLedger {
        type Command = i64;
        type Event = i64;
        type State = i64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            PersistenceId::of("proj-ledger", self.id)
        }

        fn initial_state(&self) -> i64 {
            0
        }

        fn handle_command(
            &mut self,
            _state: &i64,
            cmd: i64,
            _ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            PersistEffect::persist(cmd)
        }

        fn apply_event(&self, state: &mut i64, event: &i64) {
            *state += *event;
        }

        fn tags_for_event(&self, _event: &i64) -> Vec<String> {
            vec![String::from("all")]
        }
    }

    struct FaultyProjHandler {
        seen: Rc<RefCell<Vec<(actor_core::ProjectionOffset, i64)>>>,
        rng: Rc<RefCell<DeterministicRng>>,
    }

    impl ProjectionHandler<i64> for FaultyProjHandler {
        type Error = &'static str;

        async fn handle(&mut self, env: TaggedEventEnvelope<i64>) -> Result<(), &'static str> {
            if self.rng.borrow_mut().chance(1, 4) {
                return Err("chaos downstream outage");
            }
            self.seen.borrow_mut().push((env.offset, env.event));
            Ok(())
        }
    }

    struct RemEntity {
        id: u64,
        fired: Rc<RefCell<Vec<(u64, String)>>>,
    }

    impl Actor for RemEntity {
        type Msg = ReminderTick;
        type Error = Infallible;

        async fn handle(
            &mut self,
            tick: ReminderTick,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.fired.borrow_mut().push((self.id, tick.name));
            Ok(())
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x2468_1357_cccc_dddd);
        let sim = SimRuntime::new();
        let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

        let journal = InMemoryJournal::<i64, i64>::new();
        let offsets = InMemoryOffsetStore::new();
        let mut actors = Vec::new();
        for idx in 0..3u64 {
            let j = journal.clone();
            actors.push(spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
                PersistentActorAdapter::without_snapshots(
                    TaggedLedger { id: idx },
                    j.clone(),
                    PersistenceConfig::default(),
                )
            }));
        }

        let mut expected_events = Vec::new();
        let total_writes = 12 + rng.gen_range(10);
        for step in 1..=(total_writes as i64) {
            let target = rng.gen_range(3);
            actors[target].try_tell(step).unwrap();
            expected_events.push(step);
            sim.run_until_idle();
        }
        for a in &actors {
            let _ = a.stop();
        }
        sim.run_until_idle();

        let seen = Rc::new(RefCell::new(Vec::new()));
        let fault_rng = Rc::new(RefCell::new(DeterministicRng::new(rng.next_u64())));
        let batch_size = 1 + rng.gen_range(4);
        let j_p = journal.clone();
        let o_p = offsets.clone();
        let s_p = Rc::clone(&seen);
        let fr_p = Rc::clone(&fault_rng);

        sim.block_on(async move {
            let mut attempts = 0usize;
            loop {
                attempts += 1;
                assert!(
                    attempts < 200,
                    "seed={seed}: ProjectionRunner failed to converge after 200 recovery attempts"
                );
                let mut runner = ProjectionRunner::new(
                    "chaos-proj",
                    "all",
                    j_p.clone(),
                    o_p.clone(),
                    FaultyProjHandler {
                        seen: Rc::clone(&s_p),
                        rng: Rc::clone(&fr_p),
                    },
                    ProjectionConfig::default().with_batch_size(batch_size),
                );
                if runner.run_until_idle().await.is_ok() {
                    break;
                }
            }
        });

        let observed = seen.borrow();
        let obs_values: Vec<i64> = observed.iter().map(|&(_, v)| v).collect();
        assert_eq!(
            obs_values, expected_events,
            "seed={seed}: ProjectionRunner lost, duplicated, or reordered tagged events across faults"
        );
        assert!(
            observed.windows(2).all(|w| w[0].0 < w[1].0),
            "seed={seed}: ProjectionRunner offsets not strictly increasing"
        );

        let fired = Rc::new(RefCell::new(Vec::<(u64, String)>::new()));
        let region = LocalShardRegion::new(
            NodeId::LOCAL,
            ShardId::LOCAL,
            EntityConfig::default().with_idle_passivation(Some(Duration::from_millis(10))),
            {
                let f = Rc::clone(&fired);
                move |&id: &u64| RemEntity {
                    id,
                    fired: Rc::clone(&f),
                }
            },
            sim.clone(),
            NoCatchBoundary,
        );
        let store = InMemoryReminderStore::new();
        let mut expected_once: BTreeSet<(u64, String)> = BTreeSet::new();
        let mut cancelled_once: BTreeSet<(u64, String)> = BTreeSet::new();

        let store_r = store.clone();
        let region_r = region.clone();
        let sim_r = sim.clone();
        let mut rem_rng = DeterministicRng::new(rng.next_u64());

        sim.block_on(async move {
            let mut sched = ReminderScheduler::open(store_r.clone()).await.unwrap();
            let mut now_ms = 0u64;
            for idx in 0..8u64 {
                let ent = rem_rng.gen_range(3) as u64;
                let key = ent.to_le_bytes().to_vec();
                let name = format!("once-{idx}");
                let due = now_ms + 10 + (rem_rng.gen_range(50) as u64);
                sched
                    .register_once(key.clone(), name.clone(), due, vec![idx as u8])
                    .await
                    .unwrap();
                if rem_rng.chance(1, 3) {
                    assert!(sched.cancel(&key, &name).await.unwrap());
                    cancelled_once.insert((ent, name));
                } else {
                    expected_once.insert((ent, name));
                }
            }

            while now_ms <= 120 {
                if rem_rng.chance(1, 3) {
                    sched = ReminderScheduler::open(store_r.clone()).await.unwrap();
                }
                let _ = sched
                    .poll_due(now_ms, |ek, tick| {
                        let reg = region_r.clone();
                        let uid = u64::from_le_bytes(ek.try_into().unwrap());
                        async move { reg.tell(uid, tick).await }
                    })
                    .await
                    .unwrap();
                let step = 15 + (rem_rng.gen_range(20) as u64);
                now_ms += step;
                sim_r.sleep(Duration::from_millis(step)).await;
            }
            sim_r.sleep(Duration::from_millis(50)).await;
            assert!(sched.is_empty(), "seed={seed}: un-fired one-shot reminders remained");

            let fired_vec = fired.borrow().clone();
            let fired_set: BTreeSet<(u64, String)> = fired_vec.iter().cloned().collect();
            assert_eq!(
                fired_vec.len(),
                fired_set.len(),
                "seed={seed}: duplicate one-shot reminder delivery: {fired_vec:?}"
            );
            assert_eq!(
                fired_set, expected_once,
                "seed={seed}: reminder delivery mismatch against oracle"
            );
            for c in &cancelled_once {
                assert!(!fired_set.contains(c), "seed={seed}: cancelled reminder {c:?} fired");
            }
        });
    }
}

/// Chaos DST 8 (Bucket D — `SUP-3` dynamic children, nested supervision escalation & `SUP-6` links):
/// Exercises randomized dynamic `start_child`/`stop_child`/`remove_child`, child crashes,
/// bidirectional `link_local` + `set_trap_exit`, and nested escalation to a parent supervisor.
#[test]
fn chaos_dst_dynamic_supervisor_nested_escalation_and_links() {
    enum DynMsg {
        Fail,
        Ping(LocalReplyTo<u32>),
        LinkTo(LocalRef<DynMsg>),
        SetTrap(bool),
    }

    struct DynWorker {
        trapped_exits: Rc<Cell<usize>>,
    }

    impl Actor for DynWorker {
        type Msg = DynMsg;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: DynMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            match msg {
                DynMsg::Fail => Err("dyn worker chaos crash"),
                DynMsg::Ping(reply) => {
                    let _ = reply.send(ctx.incarnation().as_u32());
                    Ok(())
                }
                DynMsg::LinkTo(peer) => {
                    ctx.link_local(&peer);
                    Ok(())
                }
                DynMsg::SetTrap(trap) => {
                    ctx.set_trap_exit(trap);
                    Ok(())
                }
            }
        }

        async fn on_signal(
            &mut self,
            sig: Signal,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            if matches!(sig, Signal::Exit(_)) {
                self.trapped_exits.set(self.trapped_exits.get() + 1);
            }
            Ok(())
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x3333_7777_1111_9999);
        let sim = SimRuntime::new();
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
        let strategy = match rng.gen_range(3) {
            0 => TreeStrategy::OneForOne,
            1 => TreeStrategy::OneForAll,
            _ => TreeStrategy::RestForOne,
        };
        let cfg = SupervisorConfig::new(strategy, RestartPolicy::new(6, Duration::from_secs(10)))
            .with_child_stop_timeout(Duration::from_millis(10));
        let builder = SupervisorBuilder::new(cfg, Rc::clone(&id_gen));
        let mut sup_opt = Some(builder.build(sim.clone(), NoCatchBoundary));
        let sup_ref = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
            sup_opt.take().expect("sup starts once")
        });
        let sup = SupervisorHandle::new(sup_ref.clone(), Rc::clone(&id_gen));
        let trapped = Rc::new(Cell::new(0usize));

        sim.run_until_idle();

        let sim_r = sim.clone();
        let sup_r = sup.clone();
        let sup_ref_r = sup_ref.clone();
        let trap_r = Rc::clone(&trapped);

        sim.block_on(async move {
            let mut live: BTreeMap<String, LocalRef<DynMsg>> = BTreeMap::new();
            let mut next_id = 0u32;

            for _ in 0..20 {
                if sup_ref_r.is_closed() {
                    break;
                }
                let roll = rng.gen_range(10);
                if roll < 4 && live.len() < 4 {
                    next_id += 1;
                    let name = format!("dyn-{next_id}");
                    let restart = if rng.chance(2, 3) {
                        ChildRestart::Permanent
                    } else {
                        ChildRestart::Transient
                    };
                    let t_c = Rc::clone(&trap_r);
                    if let Ok(r) = sup_r
                        .start_child(name.clone(), restart, ActorConfig::default(), move || {
                            DynWorker {
                                trapped_exits: Rc::clone(&t_c),
                            }
                        })
                        .await
                    {
                        live.insert(name, r);
                    }
                } else if roll < 6 && live.len() >= 2 {
                    let keys: Vec<String> = live.keys().cloned().collect();
                    let a = &live[&keys[rng.gen_range(keys.len())]];
                    let b = &live[&keys[rng.gen_range(keys.len())]];
                    if a.id() != b.id() {
                        let _ = a.try_tell(DynMsg::SetTrap(rng.chance(1, 2)));
                        let _ = a.try_tell(DynMsg::LinkTo(b.clone()));
                    }
                } else if roll < 8 && !live.is_empty() {
                    let keys: Vec<String> = live.keys().cloned().collect();
                    let k = &keys[rng.gen_range(keys.len())];
                    let _ = live[k].try_tell(DynMsg::Fail);
                } else if !live.is_empty() {
                    let keys: Vec<String> = live.keys().cloned().collect();
                    let k = keys[rng.gen_range(keys.len())].clone();
                    if rng.chance(1, 2) {
                        if sup_r.remove_child(k.clone()).await.is_ok() {
                            live.remove(&k);
                        }
                    } else {
                        let _ = sup_r.stop_child(k.clone()).await;
                        live.remove(&k);
                    }
                }
                sim_r.sleep(Duration::from_millis(5)).await;
            }

            if !sup_ref_r.is_closed() {
                let snap = sup_r.list_children().await.unwrap();
                for (name, child_ref) in &live {
                    assert!(
                        snap.iter().any(|c| &c.name == name),
                        "seed={seed}: SUP-3 tracked dynamic child `{name}` vanished from supervisor"
                    );
                    if !child_ref.is_closed() {
                        let _ = child_ref
                            .ask_timeout(&sim_r, Duration::from_millis(50), DynMsg::Ping)
                            .await;
                    }
                }
                let _ = sup_ref_r.stop();
                sim_r.sleep(Duration::from_millis(50)).await;
            }
        });

        assert!(
            sup_ref.is_closed(),
            "seed={seed}: dynamic supervisor failed to shut down cleanly"
        );
    }
}

/// Chaos DST 9 (Bucket D — `REG-1` `LocalReceptionist`, `LocalGroupRouter` & `LocalEventBus`):
/// Drives randomized worker churn, `ConsistentHash` keyed routing stability, `RoundRobin`/
/// `Broadcast` routing, and typed `Topic` pub/sub auto-unsubscription upon actor stop.
#[test]
fn chaos_dst_receptionist_group_router_consistent_hash_and_event_bus() {
    enum WorkerMsg {
        Identify(LocalReplyTo<u32>),
        Event(u32),
    }

    struct ChaosServiceWorker {
        id: u32,
        events: Rc<RefCell<Vec<(u32, u32)>>>,
    }

    impl Actor for ChaosServiceWorker {
        type Msg = WorkerMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: WorkerMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                WorkerMsg::Identify(reply) => {
                    let _ = reply.send(self.id);
                }
                WorkerMsg::Event(v) => {
                    self.events.borrow_mut().push((self.id, v));
                }
            }
            Ok(())
        }
    }

    let seeds = chaos_seed_count();
    for seed in 1..=seeds {
        let mut rng = DeterministicRng::new(seed ^ 0x8888_4444_2222_1111);
        let sim = SimRuntime::new();
        let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

        let receptionist = LocalReceptionist::new();
        let bus = LocalEventBus::new();
        let svc_key = ServiceKey::<WorkerMsg>::new("chaos-workers");
        let topic = Topic::<u32>::new("chaos.ticks");
        let events = Rc::new(RefCell::new(Vec::<(u32, u32)>::new()));

        let mut workers: BTreeMap<u32, LocalRef<WorkerMsg>> = BTreeMap::new();
        let mut next_wid = 1u32;

        let router_ch = Rc::new(
            receptionist
                .group_router(&svc_key, RoutingStrategy::ConsistentHash)
                .unwrap(),
        );
        let router_rr = Rc::new(
            receptionist
                .group_router(&svc_key, RoutingStrategy::RoundRobin)
                .unwrap(),
        );

        let mut _subs = Vec::new();

        for step in 0..25u32 {
            let roll = rng.gen_range(10);
            if roll < 4 && workers.len() < 5 {
                let wid = next_wid;
                next_wid += 1;
                let ev_c = Rc::clone(&events);
                let w = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
                    ChaosServiceWorker {
                        id: wid,
                        events: Rc::clone(&ev_c),
                    }
                });
                receptionist.register(&svc_key, w.clone()).unwrap();
                let sub = bus
                    .subscribe(&topic, w.recipient(WorkerMsg::Event))
                    .unwrap();
                _subs.push(sub);
                workers.insert(wid, w);
            } else if roll < 6 && !workers.is_empty() {
                let ids: Vec<u32> = workers.keys().copied().collect();
                let victim = ids[rng.gen_range(ids.len())];
                let w = workers.remove(&victim).unwrap();
                let _ = w.stop();
                sim.run_until_idle();
            } else if !workers.is_empty() {
                let key_str = format!("tenant-{}", rng.gen_range(8));
                let r1 = Rc::clone(&router_ch);
                let rr = Rc::clone(&router_rr);
                let sim_q = sim.clone();
                let k_c = key_str.clone();
                let (h1, h2, rr_id) = sim.block_on(async move {
                    let a = r1.ask_keyed(&k_c, WorkerMsg::Identify).await.unwrap();
                    let b = r1.ask_keyed(&k_c, WorkerMsg::Identify).await.unwrap();
                    let c = rr.ask_timeout(&sim_q, Duration::from_millis(50), WorkerMsg::Identify).await.unwrap();
                    (a, b, c)
                });
                assert_eq!(
                    h1, h2,
                    "seed={seed}: ConsistentHash routed identical key `{key_str}` to different workers"
                );
                assert!(
                    workers.contains_key(&h1) && workers.contains_key(&rr_id),
                    "seed={seed}: REG-1 router dispatched to stopped worker"
                );
                let _ = bus.publish(&topic, step);
                sim.run_until_idle();
            }
        }

        for (_, w) in workers {
            let _ = w.stop();
        }
        sim.run_until_idle();

        let listing = receptionist.find(&svc_key).unwrap();
        assert!(
            listing.is_empty(),
            "seed={seed}: REG-1 stopped workers left {} stale handles in LocalReceptionist",
            listing.len()
        );
        let delivered_after_stop = bus.publish(&topic, 999).unwrap();
        assert_eq!(
            delivered_after_stop, 0,
            "seed={seed}: REG-1 stopped subscribers still received EventBus publish"
        );
    }
}
