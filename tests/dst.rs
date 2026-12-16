//! Deterministic simulation & adversarial state-machine tests for `actor-core`.

use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    future::Future,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use actor_core::{
    Actor, ActorConfig, ActorContext, ActorId, ActorIdGenerator, ActorRuntime, AskError,
    ChildRestart, DEFAULT_MAX_FRAME_BYTES, DeadLetterEvent, DeadLetterReason, DelayedJournal,
    DownEvent, DynamicChildError, EntityConfig, ExitReason, HashPartitioner, InMemoryJournal,
    Incarnation, JournalError, Listing, LocalEventBus, LocalReceptionist, LocalRecipient,
    LocalRef, LocalReplyTo, LocalShardRegion, LocalTestProbe, MailboxConfig, MailboxItem,
    MailboxReceiver, MessagePriority, NoCatchBoundary, NodeId, OverflowPolicy, Partitioner,
    PersistContext, PersistEffect, PersistenceConfig, PersistenceId, PersistentActor,
    PersistentActorAdapter, ProbeError, PubSubError, ReceptionistError, RecoveryMode,
    RestartPolicy, RouterError, RoutingStrategy, RunnerHooks, ServiceKey, ShardError, ShardId,
    Signal, SupervisionStrategy, SupervisorBuilder, SupervisorConfig, SupervisorHandle,
    SupervisorMsg, SystemSignal, TimerHandle, Topic, TreeStrategy, TrySendError, WalFormatError,
    crc32c, local_mailbox, local_mailbox_with_dead_letters, local_priority_mailbox, run_actor,
    sim::SimRuntime,
    wal_format::{
        WAL_SEGMENT_HEADER_LEN, decode_single_frame, decode_snapshot, encode_event_frame,
        encode_segment_header, encode_snapshot, scan_segment, snapshot_filename_stem,
    },
};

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

#[test]
fn mailbox_multi_sender_interleaving_and_woken_drop_handoff() {
    let sim = SimRuntime::new();
    let actor_id = ActorId::local(ShardId::LOCAL, 1);
    let (tx, rx) = local_mailbox::<u32>(actor_id, MailboxConfig::bounded(1));

    assert_eq!(tx.metrics().user_len, 0);
    assert_eq!(tx.metrics().capacity, 1);

    tx.try_send(10).expect("first item fits");
    assert!(matches!(tx.try_send(99), Err(TrySendError::Full(99))));

    let s1_woke = Arc::new(AtomicBool::new(false));
    let s2_done = Rc::new(Cell::new(false));

    let mut fut1 = Box::pin(tx.send(20));
    let mut fut2 = Box::pin(tx.send(30));

    let s1_flag = Arc::clone(&s1_woke);
    let waker1 = make_flag_waker(move || s1_flag.store(true, Ordering::Release));
    let mut cx1 = Context::from_waker(&waker1);
    assert!(matches!(fut1.as_mut().poll(&mut cx1), Poll::Pending));

    let s2_woke = Arc::new(AtomicBool::new(false));
    let s2_flag = Arc::clone(&s2_woke);
    let waker2 = make_flag_waker(move || s2_flag.store(true, Ordering::Release));
    let mut cx2 = Context::from_waker(&waker2);
    assert!(matches!(fut2.as_mut().poll(&mut cx2), Poll::Pending));

    assert!(matches!(rx.try_recv(), Some(MailboxItem::User(10))));
    assert!(
        s1_woke.load(Ordering::Acquire),
        "receiver pop must wake first parked sender"
    );
    assert!(
        !s2_woke.load(Ordering::Acquire),
        "only one sender should wake for one freed slot"
    );

    drop(fut1);
    assert!(
        s2_woke.load(Ordering::Acquire),
        "dropping a woken sender before re-poll must hand off wakeup to sibling sender"
    );
    assert!(matches!(fut2.as_mut().poll(&mut cx2), Poll::Ready(Ok(()))));
    s2_done.set(true);
    assert!(s2_done.get());
    assert!(matches!(rx.try_recv(), Some(MailboxItem::User(30))));

    let tx_a = tx.clone();
    let tx_b = tx.clone();
    let done_count = Rc::new(Cell::new(0usize));
    let d1 = Rc::clone(&done_count);
    let d2 = Rc::clone(&done_count);

    tx.try_send(100).unwrap();
    sim.spawn_local(async move {
        tx_a.send(101).await.unwrap();
        d1.set(d1.get() + 1);
    });
    sim.spawn_local(async move {
        tx_b.send(102).await.unwrap();
        d2.set(d2.get() + 1);
    });

    sim.run_until_idle();
    assert_eq!(done_count.get(), 0);

    let mut received = Vec::new();
    while let Some(MailboxItem::User(v)) = rx.try_recv() {
        received.push(v);
        sim.run_until_idle();
    }
    assert_eq!(done_count.get(), 2);
    assert_eq!(received, vec![100, 101, 102]);
}

#[test]
fn mailbox_priority_system_lane_and_drop_oldest_overflow() {
    let actor_id = ActorId::local(ShardId::LOCAL, 2);
    let config = MailboxConfig::bounded(2).with_overflow(OverflowPolicy::DropOldest);
    let (tx, rx) = local_mailbox::<u32>(actor_id, config);

    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    tx.try_send(3).unwrap();

    let metrics = tx.metrics();
    assert_eq!(metrics.user_len, 2);
    assert_eq!(metrics.dropped_total, 1);
    assert_eq!(metrics.high_water_mark, 2);

    tx.send_system(SystemSignal::Stop).unwrap();
    assert!(matches!(
        rx.try_recv(),
        Some(MailboxItem::System(SystemSignal::Stop))
    ));
    assert!(matches!(rx.try_recv(), Some(MailboxItem::User(2))));
    assert!(matches!(rx.try_recv(), Some(MailboxItem::User(3))));
}

#[test]
fn ask_timeout_covers_backpressure_and_marks_reply_closed() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    enum SlowMsg {
        Hold(Duration, LocalReplyTo<()>),
        Ping(LocalReplyTo<u32>),
    }

    struct SlowActor {
        rt: SimRuntime,
        skipped_closed: Rc<Cell<bool>>,
    }

    impl Actor for SlowActor {
        type Msg = SlowMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: SlowMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                SlowMsg::Hold(dur, reply) => {
                    self.rt.sleep(dur).await;
                    let _ = reply.send(());
                }
                SlowMsg::Ping(reply) => {
                    self.rt.sleep(Duration::from_millis(200)).await;
                    if reply.is_closed() {
                        self.skipped_closed.set(true);
                    } else {
                        let _ = reply.send(42);
                    }
                }
            }
            Ok(())
        }
    }

    let skipped = Rc::new(Cell::new(false));
    let skipped_clone = Rc::clone(&skipped);
    let rt_clone = sim.clone();
    let addr = spawn_local_actor(
        &sim,
        &id_gen,
        ActorConfig::default().with_mailbox(MailboxConfig::bounded(1)),
        move || SlowActor {
            rt: rt_clone.clone(),
            skipped_closed: Rc::clone(&skipped_clone),
        },
    );

    let sim_a = sim.clone();
    let addr_a = addr.clone();
    sim.block_on(async move {
        let addr_hold = addr_a.clone();
        sim_a.spawn_local(async move {
            let _ = addr_hold
                .ask(|reply| SlowMsg::Hold(Duration::from_millis(500), reply))
                .await;
        });
        sim_a.sleep(Duration::from_millis(1)).await;

        addr_a
            .try_tell(SlowMsg::Ping(LocalReplyTo::channel().0))
            .expect("fills capacity=1 queue");

        let err = addr_a
            .ask_timeout(&sim_a, Duration::from_millis(50), SlowMsg::Ping)
            .await
            .expect_err("must time out while waiting for mailbox capacity");
        assert_eq!(err, AskError::TimedOut(Duration::from_millis(50)));

        sim_a.sleep(Duration::from_millis(800)).await;
        assert!(
            skipped.get(),
            "actor must observe reply.is_closed() for timed-out/dropped caller"
        );

        let val = addr_a
            .ask_timeout(&sim_a, Duration::from_millis(500), SlowMsg::Ping)
            .await
            .expect("subsequent ask succeeds cleanly");
        assert_eq!(val, 42);
        addr_a.stop().unwrap();
    });
}

#[test]
fn stash_replays_in_exact_fifo_order_before_newer_messages() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    #[derive(Debug)]
    enum LoaderMsg {
        Work(u32),
        Loaded,
        Snapshot(LocalReplyTo<Vec<u32>>),
    }

    struct LoaderActor {
        ready: bool,
        log: Vec<u32>,
    }

    impl Actor for LoaderActor {
        type Msg = LoaderMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: LoaderMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                LoaderMsg::Loaded => {
                    self.ready = true;
                    ctx.unstash_all();
                }
                other if !self.ready => {
                    ctx.stash(other).expect("stash has room");
                }
                LoaderMsg::Work(n) => self.log.push(n),
                LoaderMsg::Snapshot(reply) => {
                    let _ = reply.send(self.log.clone());
                }
            }
            Ok(())
        }
    }

    let addr = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || LoaderActor {
        ready: false,
        log: Vec::new(),
    });

    let result = sim.block_on(async move {
        for i in 1..=4 {
            addr.tell(LoaderMsg::Work(i)).await.unwrap();
        }
        addr.tell(LoaderMsg::Loaded).await.unwrap();
        addr.tell(LoaderMsg::Work(5)).await.unwrap();
        let snap = addr.ask(LoaderMsg::Snapshot).await.unwrap();
        addr.stop().unwrap();
        snap
    });

    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[test]
fn cooperative_batch_budget_and_need_preempt_prevent_starvation() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    struct BurstActor {
        tag: &'static str,
        order: Rc<RefCell<Vec<&'static str>>>,
    }

    impl Actor for BurstActor {
        type Msg = ();
        type Error = Infallible;

        async fn handle(
            &mut self,
            _msg: (),
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.order.borrow_mut().push(self.tag);
            Ok(())
        }
    }

    let order = Rc::new(RefCell::new(Vec::new()));
    let config = ActorConfig::default().with_mailbox(MailboxConfig::bounded(64).with_batch_size(2));
    let order_a = Rc::clone(&order);
    let order_b = Rc::clone(&order);

    let a = spawn_local_actor(&sim, &id_gen, config, move || BurstActor {
        tag: "A",
        order: Rc::clone(&order_a),
    });
    let b = spawn_local_actor(&sim, &id_gen, config, move || BurstActor {
        tag: "B",
        order: Rc::clone(&order_b),
    });

    for _ in 0..6 {
        a.try_tell(()).unwrap();
        b.try_tell(()).unwrap();
    }

    sim.run_until_idle();
    assert!(sim.yield_count() >= 4, "batch_size=2 must yield cooperatively");
    let log = order.borrow().clone();
    assert_eq!(log.len(), 12);
    assert_eq!(&log[0..4], &["A", "A", "B", "B"]);

    sim.set_need_preempt(true);
    order.borrow_mut().clear();
    for _ in 0..3 {
        a.try_tell(()).unwrap();
        b.try_tell(()).unwrap();
    }
    sim.run_until_idle();
    assert_eq!(&order.borrow()[0..4], &["A", "B", "A", "B"]);

    a.stop().unwrap();
    b.stop().unwrap();
    sim.run_until_idle();
}

#[test]
fn supervision_restarts_preserve_ref_and_mailbox_and_notify_watchers() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    enum FlakyMsg {
        Fail,
        QueryIncarnation(LocalReplyTo<Incarnation>),
    }

    struct FlakyActor {
        restarts_seen: Rc<Cell<u32>>,
    }

    impl Actor for FlakyActor {
        type Msg = FlakyMsg;
        type Error = &'static str;

        async fn on_restart(
            &mut self,
            _reason: &ExitReason,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            self.restarts_seen.set(self.restarts_seen.get() + 1);
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: FlakyMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                FlakyMsg::Fail => Err("boom"),
                FlakyMsg::QueryIncarnation(reply) => {
                    let _ = reply.send(ctx.incarnation());
                    Ok(())
                }
            }
        }
    }

    let restarts_seen = Rc::new(Cell::new(0));
    let restarts_clone = Rc::clone(&restarts_seen);
    let config = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
        RestartPolicy::new(2, Duration::from_secs(10)).with_backoff(Duration::from_millis(50)),
    ));

    let flaky = spawn_local_actor(&sim, &id_gen, config, move || FlakyActor {
        restarts_seen: Rc::clone(&restarts_clone),
    });

    let down_events: Rc<RefCell<Vec<DownEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let down_sink = Rc::clone(&down_events);
    flaky.watch_with(Box::new(move |ev| {
        down_sink.borrow_mut().push(ev);
    }));

    let flaky_run = flaky.clone();
    let sim_run = sim.clone();
    sim.block_on(async move {
        assert_eq!(
            flaky_run.ask(FlakyMsg::QueryIncarnation).await.unwrap(),
            Incarnation(0)
        );

        flaky_run.tell(FlakyMsg::Fail).await.unwrap();
        let inc1 = flaky_run.ask(FlakyMsg::QueryIncarnation).await.unwrap();
        assert_eq!(inc1, Incarnation(1));
        assert_eq!(restarts_seen.get(), 1);

        flaky_run.tell(FlakyMsg::Fail).await.unwrap();
        let inc2 = flaky_run.ask(FlakyMsg::QueryIncarnation).await.unwrap();
        assert_eq!(inc2, Incarnation(2));

        flaky_run.tell(FlakyMsg::Fail).await.unwrap();
        let err = flaky_run
            .ask(FlakyMsg::QueryIncarnation)
            .await
            .expect_err("third failure exceeds max_restarts=2");
        assert_eq!(err, AskError::Closed);
        sim_run.sleep(Duration::from_millis(1)).await;
    });

    let events = down_events.borrow();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].actor_id, flaky.id());
    assert_eq!(events[0].incarnation, Incarnation(2));
    assert!(matches!(
        events[0].reason,
        ExitReason::RestartLimitExceeded { .. }
    ));

    let late_down = Rc::new(Cell::new(false));
    let late_flag = Rc::clone(&late_down);
    flaky.watch_with(Box::new(move |_| late_flag.set(true)));
    assert!(
        late_down.get(),
        "watching an already-dead actor must fire DownEvent immediately"
    );
}

#[test]
fn kill_interrupts_restart_backoff_immediately() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    struct AlwaysFail;
    impl Actor for AlwaysFail {
        type Msg = ();
        type Error = &'static str;

        async fn handle(&mut self, _msg: (), _ctx: &mut ActorContext<Self>) -> Result<(), &'static str> {
            Err("fail")
        }
    }

    let config = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
        RestartPolicy::new(5, Duration::from_secs(60)).with_backoff(Duration::from_secs(30)),
    ));
    let addr = spawn_local_actor(&sim, &id_gen, config, || AlwaysFail);

    let done = Rc::new(Cell::new(false));
    let done_flag = Rc::clone(&done);
    addr.watch_with(Box::new(move |ev| {
        assert_eq!(ev.reason, ExitReason::Killed);
        done_flag.set(true);
    }));

    addr.try_tell(()).unwrap();
    sim.run_until_idle();
    assert!(!done.get(), "actor should now be sleeping in 30s backoff");

    addr.kill().unwrap();
    sim.run_until_idle();
    assert!(
        done.get(),
        "Kill must interrupt 30s restart backoff immediately at virtual t=0"
    );
    assert_eq!(sim.now().as_nanos(), 0);
}

#[test]
fn kill_cancels_inflight_stuck_handler_immediately() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    struct StuckActor {
        rt: SimRuntime,
        stopped_hook_ran: Rc<Cell<bool>>,
    }

    impl Actor for StuckActor {
        type Msg = LocalReplyTo<()>;
        type Error = Infallible;

        async fn handle(
            &mut self,
            reply: LocalReplyTo<()>,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.rt.sleep(Duration::from_secs(60)).await;
            let _ = reply.send(());
            Ok(())
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            self.stopped_hook_ran.set(true);
        }
    }

    let stopped_hook_ran = Rc::new(Cell::new(false));
    let hook_flag = Rc::clone(&stopped_hook_ran);
    let rt_clone = sim.clone();
    let addr = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || StuckActor {
        rt: rt_clone.clone(),
        stopped_hook_ran: Rc::clone(&hook_flag),
    });

    let down = Rc::new(RefCell::new(None));
    let down_slot = Rc::clone(&down);
    addr.watch_with(Box::new(move |ev| {
        *down_slot.borrow_mut() = Some(ev);
    }));

    let ask_res = Rc::new(RefCell::new(None));
    let ask_slot = Rc::clone(&ask_res);
    let addr_ask = addr.clone();
    sim.spawn_local(async move {
        let res = addr_ask.ask(|r| r).await;
        *ask_slot.borrow_mut() = Some(res);
    });

    sim.run_until_idle();
    assert!(down.borrow().is_none(), "actor should be blocked in 60s sleep");

    addr.kill().unwrap();
    sim.run_until_idle();

    assert_eq!(
        sim.now().as_nanos(),
        0,
        "Kill must cancel the in-flight 60s handler immediately without waiting for timer"
    );
    let ev = down.borrow().clone().expect("watcher notified on kill");
    assert_eq!(ev.reason, ExitReason::Killed);
    assert_eq!(*ask_res.borrow(), Some(Err(AskError::Closed)));
    assert!(
        !stopped_hook_ran.get(),
        "Kill skips graceful on_stop hook so stuck shutdown hooks cannot hang"
    );
}

#[test]
fn watch_delivers_signal_down_to_watching_actor() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    struct Worker;
    impl Actor for Worker {
        type Msg = ();
        type Error = Infallible;

        async fn handle(&mut self, _: (), _: &mut ActorContext<Self>) -> Result<(), Infallible> {
            Ok(())
        }
    }

    struct Watcher {
        target: LocalRef<()>,
        seen: Rc<RefCell<Option<DownEvent>>>,
    }

    impl Actor for Watcher {
        type Msg = ();
        type Error = Infallible;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            ctx.watch_local(&self.target);
            Ok(())
        }

        async fn handle(&mut self, _: (), _: &mut ActorContext<Self>) -> Result<(), Infallible> {
            Ok(())
        }

        async fn on_signal(
            &mut self,
            signal: Signal,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            if let Signal::Down(ev) = signal {
                *self.seen.borrow_mut() = Some(ev);
                ctx.stop();
            }
            Ok(())
        }
    }

    let worker = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || Worker);
    let seen = Rc::new(RefCell::new(None));
    let seen_clone = Rc::clone(&seen);
    let target = worker.clone();
    let _watcher = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || Watcher {
        target: target.clone(),
        seen: Rc::clone(&seen_clone),
    });

    sim.run_until_idle();
    worker.stop().unwrap();
    sim.run_until_idle();

    let ev = seen.borrow().clone().expect("watcher must receive Signal::Down");
    assert_eq!(ev.actor_id, worker.id());
    assert_eq!(ev.reason, ExitReason::Normal);
}

#[test]
fn shard_region_per_entity_concurrency_and_passivation_race_safety() {
    let sim = SimRuntime::new();

    enum WalletMsg {
        Credit(i64),
        SlowCredit(i64, Duration, LocalReplyTo<i64>),
        Balance(LocalReplyTo<i64>),
    }

    struct WalletEntity {
        user_id: u64,
        balance: i64,
        rt: SimRuntime,
        store: Rc<RefCell<std::collections::BTreeMap<u64, i64>>>,
        applied_order: Rc<RefCell<Vec<i64>>>,
        stop_delay: Duration,
        passivated_count: Rc<Cell<u32>>,
    }

    impl Actor for WalletEntity {
        type Msg = WalletMsg;
        type Error = Infallible;

        async fn on_start(&mut self, _ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            self.balance = *self.store.borrow().get(&self.user_id).unwrap_or(&0);
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: WalletMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                WalletMsg::Credit(delta) => {
                    self.balance += delta;
                    self.applied_order.borrow_mut().push(delta);
                }
                WalletMsg::SlowCredit(delta, delay, reply) => {
                    self.rt.sleep(delay).await;
                    self.balance += delta;
                    let _ = reply.send(self.balance);
                }
                WalletMsg::Balance(reply) => {
                    let _ = reply.send(self.balance);
                }
            }
            Ok(())
        }

        async fn on_stop(
            &mut self,
            reason: &ExitReason,
            _ctx: &mut ActorContext<Self>,
        ) -> () {
            if !self.stop_delay.is_zero() {
                self.rt.sleep(self.stop_delay).await;
            }
            self.store.borrow_mut().insert(self.user_id, self.balance);
            if *reason == ExitReason::Passivated {
                self.passivated_count.set(self.passivated_count.get() + 1);
            }
        }
    }

    let store = Rc::new(RefCell::new(std::collections::BTreeMap::new()));
    let applied_order = Rc::new(RefCell::new(Vec::new()));
    let passivated_count = Rc::new(Cell::new(0));

    let config = EntityConfig::default()
        .with_mailbox(MailboxConfig::bounded(32))
        .with_idle_passivation(Some(Duration::from_millis(100)));

    let store_f = Rc::clone(&store);
    let order_f = Rc::clone(&applied_order);
    let pass_f = Rc::clone(&passivated_count);
    let rt_f = sim.clone();

    let region = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId(0),
        config,
        move |&user_id| WalletEntity {
            user_id,
            balance: 0,
            rt: rt_f.clone(),
            store: Rc::clone(&store_f),
            applied_order: Rc::clone(&order_f),
            stop_delay: Duration::from_millis(50),
            passivated_count: Rc::clone(&pass_f),
        },
        sim.clone(),
        NoCatchBoundary,
    );

    let region_run = region.clone();
    let sim_run = sim.clone();
    sim.block_on(async move {
        let slow_region = region_run.clone();
        let slow_done = Rc::new(Cell::new(false));
        let slow_flag = Rc::clone(&slow_done);
        sim_run.spawn_local(async move {
            let bal = slow_region
                .ask(1u64, |r| {
                    WalletMsg::SlowCredit(100, Duration::from_millis(500), r)
                })
                .await
                .unwrap();
            assert_eq!(bal, 100);
            slow_flag.set(true);
        });

        let user2_bal = region_run
            .ask(2u64, |r| WalletMsg::SlowCredit(7, Duration::ZERO, r))
            .await
            .unwrap();
        assert_eq!(user2_bal, 7);
        assert!(
            !slow_done.get(),
            "user 2 must complete without waiting on user 1's slow async I/O"
        );

        sim_run.sleep(Duration::from_millis(200)).await;
        assert!(
            !region_run.contains_entity(&2),
            "idle user 2 must passivate and be evicted from entity map"
        );
        assert!(region_run.contains_entity(&1));

        sim_run.sleep(Duration::from_millis(500)).await;
        assert!(slow_done.get());
        assert_eq!(region_run.entity_count(), 0);
        assert_eq!(passivated_count.get(), 2);

        applied_order.borrow_mut().clear();
        region_run.tell(1u64, WalletMsg::Credit(1)).await.unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert!(region_run.passivate_entity(&1));

        for delta in 2..=11 {
            region_run
                .tell(1u64, WalletMsg::Credit(delta))
                .await
                .unwrap();
        }

        let final_balance = region_run.ask(1u64, WalletMsg::Balance).await.unwrap();
        assert_eq!(final_balance, 100 + (1..=11).sum::<i64>());
        assert_eq!(
            *applied_order.borrow(),
            (1..=11).collect::<Vec<i64>>(),
            "messages arriving during async on_stop must buffer and replay in strict FIFO order"
        );

        region_run.shutdown().await;
        assert_eq!(region_run.entity_count(), 0);
        assert!(matches!(
            region_run.try_tell(99, WalletMsg::Credit(1)),
            Err(ShardError::Closed(_))
        ));
    });
}

#[test]
fn actor_timers_once_interval_cancel_and_auto_cancel_on_restart() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    enum TimerMsg {
        OnceFired,
        CancelledFired,
        IntervalTick(u32),
        Fail,
        Query(LocalReplyTo<(u32, u32, usize)>),
    }

    struct TimerActor {
        once_hits: Rc<Cell<u32>>,
        cancelled_hits: Rc<Cell<u32>>,
        interval_ticks: Rc<Cell<u32>>,
        long_timer: Option<TimerHandle>,
    }

    impl Actor for TimerActor {
        type Msg = TimerMsg;
        type Error = &'static str;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), &'static str> {
            let inc = ctx.incarnation().as_u32();
            if inc == 0 {
                ctx.schedule_once(Duration::from_millis(50), TimerMsg::OnceFired);
                let cancelled =
                    ctx.schedule_once(Duration::from_millis(25), TimerMsg::CancelledFired);
                cancelled.cancel();
                assert!(cancelled.is_cancelled());
            }
            ctx.schedule_interval(Duration::from_millis(40), move || {
                TimerMsg::IntervalTick(inc)
            });
            self.long_timer = Some(ctx.schedule_once(Duration::from_secs(3600), TimerMsg::OnceFired));
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: TimerMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                TimerMsg::OnceFired => self.once_hits.set(self.once_hits.get() + 1),
                TimerMsg::CancelledFired => {
                    self.cancelled_hits.set(self.cancelled_hits.get() + 1);
                }
                TimerMsg::IntervalTick(tick_inc) => {
                    assert_eq!(
                        tick_inc,
                        ctx.incarnation().as_u32(),
                        "stale timer from old incarnation must never deliver after restart"
                    );
                    self.interval_ticks.set(self.interval_ticks.get() + 1);
                }
                TimerMsg::Fail => return Err("restart"),
                TimerMsg::Query(reply) => {
                    let _ = reply.send((
                        self.once_hits.get(),
                        self.interval_ticks.get(),
                        ctx.active_timer_count(),
                    ));
                }
            }
            Ok(())
        }
    }

    let once_hits = Rc::new(Cell::new(0));
    let cancelled_hits = Rc::new(Cell::new(0));
    let interval_ticks = Rc::new(Cell::new(0));

    let o = Rc::clone(&once_hits);
    let c = Rc::clone(&cancelled_hits);
    let it = Rc::clone(&interval_ticks);

    let config = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
        RestartPolicy::new(3, Duration::from_secs(10)),
    ));
    let addr = spawn_local_actor(&sim, &id_gen, config, move || TimerActor {
        once_hits: Rc::clone(&o),
        cancelled_hits: Rc::clone(&c),
        interval_ticks: Rc::clone(&it),
        long_timer: None,
    });

    let sim_run = sim.clone();
    let addr_run = addr.clone();
    sim.block_on(async move {
        sim_run.sleep(Duration::from_millis(100)).await;
        let (once, ticks, active) = addr_run.ask(TimerMsg::Query).await.unwrap();
        assert_eq!(once, 1, "one-shot timer fires once at 50ms");
        assert_eq!(cancelled_hits.get(), 0, "cancelled timer must never fire");
        assert_eq!(ticks, 2, "40ms interval fires twice within 100ms");
        assert_eq!(active, 2, "interval + 1-hour timer remain active");

        interval_ticks.set(0);
        addr_run.tell(TimerMsg::Fail).await.unwrap();
        sim_run.sleep(Duration::from_millis(100)).await;
        let (_, ticks_after_restart, active_after_restart) =
            addr_run.ask(TimerMsg::Query).await.unwrap();
        assert_eq!(
            ticks_after_restart, 2,
            "old incarnation interval timer must auto-cancel on restart (no duplicate ticks)"
        );
        assert_eq!(active_after_restart, 2);

        addr_run.stop().unwrap();
    });

    sim.run_until_idle();
    assert_eq!(
        sim.live_tasks(),
        0,
        "stopping actor must wake and exit even a 1-hour sleeping timer immediately"
    );
}

#[test]
fn child_actors_ordered_subtree_teardown_and_kill_propagation() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    struct LeafChild {
        name: &'static str,
        stop_delay: Duration,
        rt: SimRuntime,
        events: Rc<RefCell<Vec<&'static str>>>,
    }

    impl Actor for LeafChild {
        type Msg = LocalReplyTo<()>;
        type Error = Infallible;

        async fn handle(
            &mut self,
            reply: LocalReplyTo<()>,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.rt.sleep(Duration::from_secs(60)).await;
            let _ = reply.send(());
            Ok(())
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            if !self.stop_delay.is_zero() {
                self.rt.sleep(self.stop_delay).await;
            }
            self.events.borrow_mut().push(self.name);
        }
    }

    enum ParentMsg {
        SpawnTemp(LocalReplyTo<LocalRef<LocalReplyTo<()>>>),
        ChildCount(LocalReplyTo<usize>),
        BlockChild,
    }

    struct ParentActor {
        rt: SimRuntime,
        events: Rc<RefCell<Vec<&'static str>>>,
        child_ref: Option<LocalRef<LocalReplyTo<()>>>,
    }

    impl Actor for ParentActor {
        type Msg = ParentMsg;
        type Error = Infallible;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            let rt = self.rt.clone();
            let ev = Rc::clone(&self.events);
            let child = ctx.spawn_child(move || LeafChild {
                name: "child-stop",
                stop_delay: Duration::from_millis(30),
                rt: rt.clone(),
                events: Rc::clone(&ev),
            });
            self.child_ref = Some(child);
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: ParentMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                ParentMsg::SpawnTemp(reply) => {
                    let rt = self.rt.clone();
                    let ev = Rc::clone(&self.events);
                    let temp = ctx.spawn_child(move || LeafChild {
                        name: "temp-stop",
                        stop_delay: Duration::ZERO,
                        rt: rt.clone(),
                        events: Rc::clone(&ev),
                    });
                    let _ = reply.send(temp);
                }
                ParentMsg::ChildCount(reply) => {
                    let _ = reply.send(ctx.child_count());
                }
                ParentMsg::BlockChild => {
                    if let Some(child) = &self.child_ref {
                        let (r, _rx) = LocalReplyTo::channel();
                        let _ = child.try_tell(r);
                    }
                }
            }
            Ok(())
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            self.events.borrow_mut().push("parent-stop");
        }
    }

    let events = Rc::new(RefCell::new(Vec::new()));
    let ev_clone = Rc::clone(&events);
    let rt_clone = sim.clone();
    let parent = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || ParentActor {
        rt: rt_clone.clone(),
        events: Rc::clone(&ev_clone),
        child_ref: None,
    });

    let sim_run = sim.clone();
    let parent_run = parent.clone();
    sim.block_on(async move {
        assert_eq!(parent_run.ask(ParentMsg::ChildCount).await.unwrap(), 1);
        let temp = parent_run.ask(ParentMsg::SpawnTemp).await.unwrap();
        assert_eq!(parent_run.ask(ParentMsg::ChildCount).await.unwrap(), 2);

        temp.stop().unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert_eq!(
            parent_run.ask(ParentMsg::ChildCount).await.unwrap(),
            1,
            "stopped ephemeral child must be removed from parent registry"
        );

        parent_run.stop().unwrap();
        sim_run.sleep(Duration::from_millis(50)).await;
    });

    assert_eq!(
        *events.borrow(),
        vec!["temp-stop", "child-stop", "parent-stop"],
        "children must complete on_stop before parent on_stop runs"
    );
    assert_eq!(sim.live_tasks(), 0);

    let events2 = Rc::new(RefCell::new(Vec::new()));
    let ev2 = Rc::clone(&events2);
    let rt2 = sim.clone();
    let parent2 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || ParentActor {
        rt: rt2.clone(),
        events: Rc::clone(&ev2),
        child_ref: None,
    });
    parent2.try_tell(ParentMsg::BlockChild).unwrap();
    sim.run_until_idle();
    let t_before = sim.now();
    parent2.kill().unwrap();
    sim.run_until_idle();
    assert_eq!(
        sim.now(),
        t_before,
        "Kill on parent must immediately kill stuck 60s child without waiting"
    );
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn local_recipient_adapts_heterogeneous_actors_and_supports_ask() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    #[derive(Clone, Copy)]
    struct WalletChanged {
        user_id: u64,
        delta: i64,
    }

    enum AuditMsg {
        Record(WalletChanged),
        Count(LocalReplyTo<usize>),
    }

    struct AuditActor {
        seen: usize,
    }

    impl Actor for AuditActor {
        type Msg = AuditMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: AuditMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                AuditMsg::Record(ev) => {
                    assert_eq!(ev.user_id, 1);
                    self.seen += 1;
                }
                AuditMsg::Count(r) => {
                    let _ = r.send(self.seen);
                }
            }
            Ok(())
        }
    }

    enum SumMsg {
        Add(i64),
        Total(LocalReplyTo<i64>),
    }

    struct SumActor {
        total: i64,
    }

    impl Actor for SumActor {
        type Msg = SumMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: SumMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                SumMsg::Add(d) => self.total += d,
                SumMsg::Total(r) => {
                    let _ = r.send(self.total);
                }
            }
            Ok(())
        }
    }

    let audit = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || AuditActor {
        seen: 0,
    });
    let sum = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || SumActor {
        total: 0,
    });

    let listeners: Vec<LocalRecipient<WalletChanged>> = vec![
        audit.recipient(AuditMsg::Record),
        sum.recipient(|ev: WalletChanged| SumMsg::Add(ev.delta)),
    ];
    let query_recipient: LocalRecipient<LocalReplyTo<i64>> = sum.recipient(SumMsg::Total);

    sim.block_on(async move {
        for delta in [10, 25, -5] {
            let ev = WalletChanged { user_id: 1, delta };
            for listener in &listeners {
                listener.tell(ev).await.unwrap();
            }
        }
        assert_eq!(audit.ask(AuditMsg::Count).await.unwrap(), 3);
        assert_eq!(query_recipient.ask(|r| r).await.unwrap(), 30);
        audit.stop().unwrap();
        sum.stop().unwrap();
    });
}

#[test]
fn bidirectional_links_propagate_failure_and_respect_trap_exit() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);

    enum PeerMsg {
        LinkTo(LocalRef<PeerMsg>),
        Fail,
        Ping(LocalReplyTo<&'static str>),
    }

    struct PeerActor {
        trap_exit: bool,
        trapped: Rc<RefCell<Vec<DownEvent>>>,
    }

    impl Actor for PeerActor {
        type Msg = PeerMsg;
        type Error = &'static str;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), &'static str> {
            ctx.set_trap_exit(self.trap_exit);
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: PeerMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                PeerMsg::LinkTo(other) => {
                    ctx.link_local(&other);
                    Ok(())
                }
                PeerMsg::Fail => Err("peer failure"),
                PeerMsg::Ping(reply) => {
                    let _ = reply.send("ok");
                    Ok(())
                }
            }
        }

        async fn on_signal(
            &mut self,
            signal: Signal,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            if let Signal::Exit(ev) = signal {
                self.trapped.borrow_mut().push(ev);
            }
            Ok(())
        }
    }

    let empty = Rc::new(RefCell::new(Vec::new()));
    let a = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&empty);
        move || PeerActor {
            trap_exit: false,
            trapped: Rc::clone(&t),
        }
    });
    let b = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&empty);
        move || PeerActor {
            trap_exit: false,
            trapped: Rc::clone(&t),
        }
    });

    let a_down = Rc::new(RefCell::new(None));
    let a_slot = Rc::clone(&a_down);
    a.watch_with(Box::new(move |ev| *a_slot.borrow_mut() = Some(ev)));

    a.try_tell(PeerMsg::LinkTo(b.clone())).unwrap();
    sim.run_until_idle();
    b.try_tell(PeerMsg::Fail).unwrap();
    sim.run_until_idle();

    let ev = a_down
        .borrow()
        .clone()
        .expect("non-trapping linked peer must exit on abnormal peer failure");
    assert!(matches!(ev.reason, ExitReason::LinkedExit { source, .. } if source == b.id()));

    let c = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&empty);
        move || PeerActor {
            trap_exit: false,
            trapped: Rc::clone(&t),
        }
    });
    let d = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&empty);
        move || PeerActor {
            trap_exit: false,
            trapped: Rc::clone(&t),
        }
    });
    c.try_tell(PeerMsg::LinkTo(d.clone())).unwrap();
    sim.run_until_idle();
    d.stop().unwrap();
    sim.run_until_idle();
    let res = sim.block_on({
        let c = c.clone();
        async move { c.ask(PeerMsg::Ping).await.unwrap() }
    });
    assert_eq!(res, "ok", "normal exit must not kill non-trapping linked peer");
    c.stop().unwrap();

    let trapped = Rc::new(RefCell::new(Vec::new()));
    let e = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&trapped);
        move || PeerActor {
            trap_exit: true,
            trapped: Rc::clone(&t),
        }
    });
    let f = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&empty);
        move || PeerActor {
            trap_exit: false,
            trapped: Rc::clone(&t),
        }
    });
    e.try_tell(PeerMsg::LinkTo(f.clone())).unwrap();
    sim.run_until_idle();
    f.try_tell(PeerMsg::Fail).unwrap();
    sim.run_until_idle();

    assert_eq!(trapped.borrow().len(), 1);
    assert_eq!(trapped.borrow()[0].actor_id, f.id());
    assert!(trapped.borrow()[0].reason.is_failure());
    let e_alive = sim.block_on({
        let e = e.clone();
        async move { e.ask(PeerMsg::Ping).await.unwrap() }
    });
    assert_eq!(e_alive, "ok", "trap_exit=true actor survives peer crash");
    e.stop().unwrap();
    sim.run_until_idle();
}

#[test]
fn dead_letter_hook_reports_overflow_unread_on_close_and_closed_sends() {
    let sim = SimRuntime::new();
    let actor_id = ActorId::local(ShardId::LOCAL, 77);
    let events: Rc<RefCell<Vec<DeadLetterEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let ev_hook = Rc::clone(&events);

    let config = MailboxConfig::bounded(2).with_overflow(OverflowPolicy::DropOldest);
    let (tx, rx) = local_mailbox_with_dead_letters::<u32>(
        actor_id,
        config,
        Some(Rc::new(move |ev| ev_hook.borrow_mut().push(ev))),
    );

    tx.try_send(1).unwrap();
    tx.try_send(2).unwrap();
    tx.try_send(3).unwrap();

    rx.close(Incarnation::INITIAL, ExitReason::Normal);
    assert!(tx.try_send(4).is_err());

    sim.block_on({
        let tx = tx.clone();
        async move {
            assert!(tx.send(5).await.is_err());
        }
    });

    let reasons: Vec<DeadLetterReason> = events.borrow().iter().map(|e| e.reason).collect();
    assert_eq!(
        reasons,
        vec![
            DeadLetterReason::OverflowDropOldest,
            DeadLetterReason::UnreadOnClose(2),
            DeadLetterReason::MailboxClosed,
            DeadLetterReason::MailboxClosed,
        ]
    );
}

#[test]
fn supervisor_rest_for_one_and_one_for_all_preserve_order_and_refs() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum NodeMsg {
        Fail,
        QueryIncarnation(LocalReplyTo<Incarnation>),
    }

    struct TrackedNode {
        name: &'static str,
        log: Rc<RefCell<Vec<String>>>,
    }

    impl Actor for TrackedNode {
        type Msg = NodeMsg;
        type Error = &'static str;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), &'static str> {
            self.log
                .borrow_mut()
                .push(format!("start:{}:{}", self.name, ctx.incarnation().as_u32()));
            Ok(())
        }

        async fn on_restart(
            &mut self,
            _reason: &ExitReason,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            self.log
                .borrow_mut()
                .push(format!("restart:{}:{}", self.name, ctx.incarnation().as_u32()));
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: NodeMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                NodeMsg::Fail => Err("boom"),
                NodeMsg::QueryIncarnation(reply) => {
                    let _ = reply.send(ctx.incarnation());
                    Ok(())
                }
            }
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            self.log.borrow_mut().push(format!("stop:{}", self.name));
        }
    }

    let log = Rc::new(RefCell::new(Vec::new()));
    let mut builder = SupervisorBuilder::new(
        SupervisorConfig::new(
            TreeStrategy::RestForOne,
            RestartPolicy::new(5, Duration::from_secs(10)),
        ),
        Rc::clone(&id_gen),
    );
    let db = builder.child("db", ChildRestart::Permanent, ActorConfig::default(), {
        let l = Rc::clone(&log);
        move || TrackedNode {
            name: "db",
            log: Rc::clone(&l),
        }
    });
    let cache = builder.child("cache", ChildRestart::Permanent, ActorConfig::default(), {
        let l = Rc::clone(&log);
        move || TrackedNode {
            name: "cache",
            log: Rc::clone(&l),
        }
    });
    let api = builder.child("api", ChildRestart::Permanent, ActorConfig::default(), {
        let l = Rc::clone(&log);
        move || TrackedNode {
            name: "api",
            log: Rc::clone(&l),
        }
    });

    let sup_actor = builder.build(sim.clone(), NoCatchBoundary);
    let mut sup_opt = Some(sup_actor);
    let sup_ref = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_opt.take().expect("root supervisor starts once")
    });

    sim.run_until_idle();
    assert_eq!(
        *log.borrow(),
        vec!["start:db:0", "start:cache:0", "start:api:0"]
    );
    log.borrow_mut().clear();

    cache.try_tell(NodeMsg::Fail).unwrap();
    sim.run_until_idle();

    assert_eq!(
        *log.borrow(),
        vec!["stop:cache", "stop:api", "restart:cache:1", "restart:api:1"],
        "RestForOne must leave earlier sibling db untouched, stop later sibling api, then restart cache->api"
    );

    let (db_inc, cache_inc, api_inc, children) = sim.block_on({
        let db = db.clone();
        let cache = cache.clone();
        let api = api.clone();
        let sup_ref = sup_ref.clone();
        async move {
            (
                db.ask(NodeMsg::QueryIncarnation).await.unwrap(),
                cache.ask(NodeMsg::QueryIncarnation).await.unwrap(),
                api.ask(NodeMsg::QueryIncarnation).await.unwrap(),
                sup_ref.ask(SupervisorMsg::ListChildren).await.unwrap(),
            )
        }
    });
    assert_eq!(db_inc, Incarnation(0));
    assert_eq!(cache_inc, Incarnation(1));
    assert_eq!(api_inc, Incarnation(1));
    assert_eq!(children[0].restarts, 0);
    assert_eq!(children[1].restarts, 1);
    assert_eq!(children[2].restarts, 1);

    sup_ref.stop().unwrap();
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);

    let log_all = Rc::new(RefCell::new(Vec::new()));
    let mut b_all = SupervisorBuilder::new(
        SupervisorConfig::new(
            TreeStrategy::OneForAll,
            RestartPolicy::new(5, Duration::from_secs(10)),
        ),
        Rc::clone(&id_gen),
    );
    let _db2 = b_all.child("db", ChildRestart::Permanent, ActorConfig::default(), {
        let l = Rc::clone(&log_all);
        move || TrackedNode {
            name: "db",
            log: Rc::clone(&l),
        }
    });
    let cache2 = b_all.child("cache", ChildRestart::Permanent, ActorConfig::default(), {
        let l = Rc::clone(&log_all);
        move || TrackedNode {
            name: "cache",
            log: Rc::clone(&l),
        }
    });
    let _api2 = b_all.child("api", ChildRestart::Permanent, ActorConfig::default(), {
        let l = Rc::clone(&log_all);
        move || TrackedNode {
            name: "api",
            log: Rc::clone(&l),
        }
    });
    let mut sup_all_opt = Some(b_all.build(sim.clone(), NoCatchBoundary));
    let sup_all = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_all_opt.take().unwrap()
    });
    sim.run_until_idle();
    log_all.borrow_mut().clear();

    cache2.try_tell(NodeMsg::Fail).unwrap();
    sim.run_until_idle();
    assert_eq!(
        *log_all.borrow(),
        vec![
            "stop:cache",
            "stop:api",
            "stop:db",
            "restart:db:1",
            "restart:cache:1",
            "restart:api:1"
        ],
        "OneForAll must stop all siblings in reverse order then restart all in startup order"
    );
    sup_all.stop().unwrap();
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn supervisor_policies_and_force_suspend_hung_sibling() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum WorkerMsg {
        Hang,
        Fail,
        Ping(LocalReplyTo<Incarnation>),
    }

    struct Worker {
        rt: SimRuntime,
    }

    impl Actor for Worker {
        type Msg = WorkerMsg;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: WorkerMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                WorkerMsg::Hang => {
                    self.rt.sleep(Duration::from_secs(60)).await;
                    Ok(())
                }
                WorkerMsg::Fail => Err("crash"),
                WorkerMsg::Ping(reply) => {
                    let _ = reply.send(ctx.incarnation());
                    Ok(())
                }
            }
        }
    }

    let cfg = SupervisorConfig::new(
        TreeStrategy::OneForAll,
        RestartPolicy::new(3, Duration::from_secs(10)),
    )
    .with_child_stop_timeout(Duration::from_millis(50));

    let mut builder = SupervisorBuilder::new(cfg, Rc::clone(&id_gen));
    let w1 = builder.child("w1", ChildRestart::Permanent, ActorConfig::default(), {
        let rt = sim.clone();
        move || Worker { rt: rt.clone() }
    });
    let w2 = builder.child("w2", ChildRestart::Permanent, ActorConfig::default(), {
        let rt = sim.clone();
        move || Worker { rt: rt.clone() }
    });
    let temp = builder.child("temp", ChildRestart::Temporary, ActorConfig::default(), {
        let rt = sim.clone();
        move || Worker { rt: rt.clone() }
    });
    let trans = builder.child("trans", ChildRestart::Transient, ActorConfig::default(), {
        let rt = sim.clone();
        move || Worker { rt: rt.clone() }
    });

    let mut sup_opt = Some(builder.build(sim.clone(), NoCatchBoundary));
    let sup = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_opt.take().unwrap()
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        temp.tell(WorkerMsg::Fail).await.unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert!(temp.is_closed(), "Temporary child must not restart on failure");

        trans.stop().unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert!(trans.is_closed(), "Transient child must not restart on Normal stop");

        w2.tell(WorkerMsg::Hang).await.unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;

        let t0 = sim_run.now();
        w1.tell(WorkerMsg::Fail).await.unwrap();
        assert_eq!(w1.ask(WorkerMsg::Ping).await.unwrap(), Incarnation(1));
        assert_eq!(w2.ask(WorkerMsg::Ping).await.unwrap(), Incarnation(1));
        let elapsed = sim_run.now().saturating_duration_since(t0);
        assert!(
            elapsed < Duration::from_secs(1),
            "hung sibling w2 must be force-suspended after 50ms timeout instead of waiting 60s (took {elapsed:?})"
        );

        sup.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn nested_supervision_tree_escalates_restart_limit_to_grandparent() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum LeafMsg {
        Fail,
        Ping(LocalReplyTo<u32>),
    }

    struct Leaf {
        generation: u32,
    }

    impl Actor for Leaf {
        type Msg = LeafMsg;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: LeafMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                LeafMsg::Fail => Err("leaf crash"),
                LeafMsg::Ping(reply) => {
                    let _ = reply.send(self.generation);
                    Ok(())
                }
            }
        }
    }

    let sub_starts = Rc::new(Cell::new(0u32));
    let latest_leaf: Rc<RefCell<Option<LocalRef<LeafMsg>>>> = Rc::new(RefCell::new(None));

    let mut root_builder = SupervisorBuilder::new(
        SupervisorConfig::new(
            TreeStrategy::OneForOne,
            RestartPolicy::new(2, Duration::from_secs(10)),
        ),
        Rc::clone(&id_gen),
    );

    let sub_starts_f = Rc::clone(&sub_starts);
    let latest_leaf_f = Rc::clone(&latest_leaf);
    let sim_f = sim.clone();
    let id_gen_f = Rc::clone(&id_gen);
    let _sub_sup_ref = root_builder.child(
        "storage-sub-sup",
        ChildRestart::Permanent,
        ActorConfig::default(),
        move || {
            let generation = sub_starts_f.get() + 1;
            sub_starts_f.set(generation);
            let mut sub_builder = SupervisorBuilder::new(
                SupervisorConfig::new(
                    TreeStrategy::OneForOne,
                    RestartPolicy::new(1, Duration::from_secs(10)),
                ),
                Rc::clone(&id_gen_f),
            );
            let leaf = sub_builder.child(
                "leaf",
                ChildRestart::Permanent,
                ActorConfig::default(),
                move || Leaf { generation },
            );
            *latest_leaf_f.borrow_mut() = Some(leaf);
            sub_builder.build(sim_f.clone(), NoCatchBoundary)
        },
    );

    let mut root_opt = Some(root_builder.build(sim.clone(), NoCatchBoundary));
    let root_ref = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        root_opt.take().unwrap()
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        sim_run.sleep(Duration::from_millis(1)).await;
        assert_eq!(sub_starts.get(), 1);
        let leaf1 = latest_leaf.borrow().clone().unwrap();
        assert_eq!(leaf1.ask(LeafMsg::Ping).await.unwrap(), 1);

        leaf1.tell(LeafMsg::Fail).await.unwrap();
        assert_eq!(
            leaf1.ask(LeafMsg::Ping).await.unwrap(),
            1,
            "first crash is handled locally by sub-supervisor"
        );
        assert_eq!(sub_starts.get(), 1);

        leaf1.tell(LeafMsg::Fail).await.unwrap();
        sim_run.sleep(Duration::from_millis(5)).await;
        assert_eq!(
            sub_starts.get(),
            2,
            "second crash exceeds sub-supervisor budget=1 and escalates to root supervisor"
        );
        let leaf2 = latest_leaf.borrow().clone().unwrap();
        assert_eq!(leaf2.ask(LeafMsg::Ping).await.unwrap(), 2);

        root_ref.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn supervisor_concurrent_sibling_failure_ignores_stale_incarnation() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum NodeMsg {
        Fail,
        Ping(LocalReplyTo<Incarnation>),
    }

    struct Node;

    impl Actor for Node {
        type Msg = NodeMsg;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: NodeMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                NodeMsg::Fail => Err("boom"),
                NodeMsg::Ping(reply) => {
                    let _ = reply.send(ctx.incarnation());
                    Ok(())
                }
            }
        }
    }

    let cfg = SupervisorConfig::new(
        TreeStrategy::RestForOne,
        RestartPolicy::new(5, Duration::from_secs(10)),
    );
    let mut builder = SupervisorBuilder::new(cfg, Rc::clone(&id_gen));
    let a = builder.child("a", ChildRestart::Permanent, ActorConfig::default(), || Node);
    let b = builder.child("b", ChildRestart::Permanent, ActorConfig::default(), || Node);
    let c = builder.child("c", ChildRestart::Permanent, ActorConfig::default(), || Node);

    let mut sup_opt = Some(builder.build(sim.clone(), NoCatchBoundary));
    let sup = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_opt.take().unwrap()
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        assert_eq!(a.ask(NodeMsg::Ping).await.unwrap(), Incarnation(0));
        assert_eq!(b.ask(NodeMsg::Ping).await.unwrap(), Incarnation(0));
        assert_eq!(c.ask(NodeMsg::Ping).await.unwrap(), Incarnation(0));

        b.try_tell(NodeMsg::Fail).unwrap();
        c.try_tell(NodeMsg::Fail).unwrap();
        sim_run.sleep(Duration::from_millis(5)).await;

        assert_eq!(a.ask(NodeMsg::Ping).await.unwrap(), Incarnation(0));
        assert_eq!(b.ask(NodeMsg::Ping).await.unwrap(), Incarnation(1));
        assert_eq!(c.ask(NodeMsg::Ping).await.unwrap(), Incarnation(1));

        let snap = sup.ask(SupervisorMsg::ListChildren).await.unwrap();
        assert_eq!(snap[0].restarts, 0);
        assert_eq!(snap[1].restarts, 1);
        assert_eq!(
            snap[2].restarts, 1,
            "stale ChildExited(c, inc=0) must be ignored after RestForOne already restarted c to inc=1"
        );

        sup.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn supervisor_hung_on_stop_during_terminate_does_not_deadlock() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    struct HungOnStop {
        rt: SimRuntime,
    }

    impl Actor for HungOnStop {
        type Msg = LocalReplyTo<()>;
        type Error = Infallible;

        async fn handle(
            &mut self,
            reply: LocalReplyTo<()>,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            let _ = reply.send(());
            Ok(())
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            self.rt.sleep(Duration::from_secs(60)).await;
        }
    }

    let cfg = SupervisorConfig::new(
        TreeStrategy::OneForOne,
        RestartPolicy::new(2, Duration::from_secs(10)),
    )
    .with_child_stop_timeout(Duration::from_millis(50));

    let mut builder = SupervisorBuilder::new(cfg, Rc::clone(&id_gen));
    let c1 = builder.child("c1", ChildRestart::Permanent, ActorConfig::default(), {
        let rt = sim.clone();
        move || HungOnStop { rt: rt.clone() }
    });
    let c2 = builder.child("c2", ChildRestart::Permanent, ActorConfig::default(), {
        let rt = sim.clone();
        move || HungOnStop { rt: rt.clone() }
    });

    let mut sup_opt = Some(builder.build(sim.clone(), NoCatchBoundary));
    let sup = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_opt.take().unwrap()
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        c1.ask(|r| r).await.unwrap();
        c2.ask(|r| r).await.unwrap();

        let t0 = sim_run.now();
        let stopped = sup
            .ask(|reply| SupervisorMsg::StopChild {
                name: String::from("c1"),
                reply,
            })
            .await
            .unwrap();
        assert!(stopped);
        assert!(c1.is_closed());
        let elapsed = sim_run.now().saturating_duration_since(t0);
        assert!(
            elapsed < Duration::from_secs(1),
            "hung on_stop must escalate to forced Terminate after 50ms without deadlocking (took {elapsed:?})"
        );

        let t1 = sim_run.now();
        sup.stop().unwrap();
        sim_run.sleep(Duration::from_millis(200)).await;
        assert!(c2.is_closed());
        assert!(sup.is_closed());
        assert!(sim_run.now().saturating_duration_since(t1) < Duration::from_secs(1));
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn wal_format_crc32c_vector_roundtrip_torn_tail_and_hostile_fuzz() {
    assert_eq!(
        crc32c(b"123456789"),
        0xE306_9283,
        "CRC32C must match RFC 3720 / iSCSI standard check vector"
    );

    let mut seg = encode_segment_header().to_vec();
    let f1_off = seg.len();
    let f1_len = encode_event_frame(
        "wallet:ユーザー🚀:42",
        1,
        1_000,
        b"credit:100",
        DEFAULT_MAX_FRAME_BYTES,
        &mut seg,
    )
    .unwrap();
    let f2_off = seg.len();
    let f2_len = encode_event_frame(
        "wallet:43",
        1,
        2_000,
        b"",
        DEFAULT_MAX_FRAME_BYTES,
        &mut seg,
    )
    .unwrap();
    let f3_off = seg.len();
    encode_event_frame(
        "wallet:ユーザー🚀:42",
        2,
        3_000,
        b"debit:40",
        DEFAULT_MAX_FRAME_BYTES,
        &mut seg,
    )
    .unwrap();

    let strict = scan_segment(&seg, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).unwrap();
    assert_eq!(strict.frames.len(), 3);
    assert_eq!(strict.valid_end_offset, seg.len());
    assert_eq!(strict.truncated_tail_bytes, 0);
    assert_eq!(strict.frames[0].persistence_id, "wallet:ユーザー🚀:42");
    assert_eq!(strict.frames[0].payload, b"credit:100");
    assert_eq!(strict.frames[1].payload, b"");
    assert_eq!(strict.frames[2].seq_nr, 2);

    for cut in WAL_SEGMENT_HEADER_LEN..seg.len() {
        let truncated = &seg[..cut];
        let is_exact_boundary = cut == WAL_SEGMENT_HEADER_LEN || cut == f2_off || cut == f3_off;
        if is_exact_boundary {
            assert!(
                scan_segment(truncated, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).is_ok(),
                "Strict mode must accept clean frame boundary at byte {cut}"
            );
        } else {
            assert!(
                scan_segment(truncated, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).is_err(),
                "Strict mode must reject mid-frame truncation at byte {cut}"
            );
        }
        let recovered =
            scan_segment(truncated, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::TruncateTail).unwrap();
        let expected_frames = if cut < f2_off {
            0
        } else if cut < f3_off {
            1
        } else {
            2
        };
        assert_eq!(recovered.frames.len(), expected_frames);
        assert_eq!(recovered.valid_end_offset + recovered.truncated_tail_bytes, cut);
    }

    for flip_pos in 0..seg.len() {
        let mut bad = seg.clone();
        bad[flip_pos] ^= 0x01;
        assert!(
            scan_segment(&bad, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).is_err(),
            "single-bit flip at offset {flip_pos} must be detected by CRC32C"
        );
    }

    let standalone =
        decode_single_frame(&seg[f1_off..f1_off + f1_len], f1_off, DEFAULT_MAX_FRAME_BYTES)
            .unwrap();
    assert_eq!(standalone.persistence_id, "wallet:ユーザー🚀:42");
    assert_eq!(f1_off + f1_len, f2_off);
    assert_eq!(f2_off + f2_len, f3_off);

    let mut snap = Vec::new();
    encode_snapshot(
        "wallet:../escape/🚀\0id",
        77,
        9_999,
        b"state-bytes",
        DEFAULT_MAX_FRAME_BYTES,
        &mut snap,
    )
    .unwrap();
    let dec_snap = decode_snapshot(&snap, DEFAULT_MAX_FRAME_BYTES).unwrap();
    assert_eq!(dec_snap.persistence_id, "wallet:../escape/🚀\0id");
    assert_eq!(dec_snap.seq_nr, 77);
    assert_eq!(dec_snap.payload, b"state-bytes");

    let mut bad_snap = snap.clone();
    bad_snap[20] ^= 0x80;
    assert_eq!(
        decode_snapshot(&bad_snap, DEFAULT_MAX_FRAME_BYTES),
        Err(WalFormatError::BadChecksum { offset: 0 })
    );

    let hostile_stem = snapshot_filename_stem("../../../etc/passwd\0🚀");
    assert!(hostile_stem.len() <= 210);
    assert!(
        hostile_stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );
    let long_id = "x".repeat(400);
    let long_stem = snapshot_filename_stem(&long_id);
    assert!(long_stem.len() <= 210);
    assert!(
        long_stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    );

    let mut rng_state: u64 = 0xD1B5_4A32_D192_ED03;
    let mut next_u64 = || {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };

    for iter in 0..20_000usize {
        let len = (next_u64() % 128) as usize;
        let mut buf = Vec::with_capacity(len);
        if iter % 3 == 0 && len >= WAL_SEGMENT_HEADER_LEN {
            buf.extend_from_slice(&encode_segment_header());
            while buf.len() < len {
                buf.push((next_u64() & 0xFF) as u8);
            }
        } else {
            for _ in 0..len {
                buf.push((next_u64() & 0xFF) as u8);
            }
        }
        let _ = scan_segment(&buf, 4096, RecoveryMode::TruncateTail);
        let _ = scan_segment(&buf, 4096, RecoveryMode::Strict);
        let _ = decode_single_frame(&buf, 0, 4096);
        let _ = decode_snapshot(&buf, 4096);
    }
}

#[test]
fn local_receptionist_watch_auto_deregister_type_mismatch_and_group_router() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let receptionist = LocalReceptionist::new();

    enum WorkMsg {
        Ping(LocalReplyTo<u32>),
        BroadcastTick,
    }

    enum AdaptedWorkerMsg {
        Wrapped(WorkMsg),
    }

    struct Worker {
        id: u32,
        ticks: Rc<Cell<u32>>,
    }

    impl Actor for Worker {
        type Msg = WorkMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: WorkMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                WorkMsg::Ping(reply) => {
                    let _ = reply.send(self.id);
                }
                WorkMsg::BroadcastTick => {
                    self.ticks.set(self.ticks.get() + 1);
                }
            }
            Ok(())
        }
    }

    struct AdaptedWorker {
        id: u32,
        ticks: Rc<Cell<u32>>,
    }

    impl Actor for AdaptedWorker {
        type Msg = AdaptedWorkerMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: AdaptedWorkerMsg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            let AdaptedWorkerMsg::Wrapped(inner) = msg;
            match inner {
                WorkMsg::Ping(reply) => {
                    let _ = reply.send(self.id);
                }
                WorkMsg::BroadcastTick => {
                    self.ticks.set(self.ticks.get() + 1);
                }
            }
            Ok(())
        }
    }

    struct Observer {
        seen_counts: Rc<RefCell<Vec<usize>>>,
    }

    impl Actor for Observer {
        type Msg = Listing<LocalRecipient<WorkMsg>>;
        type Error = Infallible;

        async fn handle(
            &mut self,
            listing: Listing<LocalRecipient<WorkMsg>>,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.seen_counts.borrow_mut().push(listing.len());
            Ok(())
        }
    }

    let key = ServiceKey::<WorkMsg>::new("workers");
    let wrong_key = ServiceKey::<u64>::new("workers");

    let ticks = Rc::new(Cell::new(0u32));
    let w1 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&ticks);
        move || Worker {
            id: 1,
            ticks: Rc::clone(&t),
        }
    });
    let w2 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&ticks);
        move || Worker {
            id: 2,
            ticks: Rc::clone(&t),
        }
    });
    let w3 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let t = Rc::clone(&ticks);
        move || AdaptedWorker {
            id: 3,
            ticks: Rc::clone(&t),
        }
    });

    let seen_counts = Rc::new(RefCell::new(Vec::new()));
    let observer = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let c = Rc::clone(&seen_counts);
        move || Observer {
            seen_counts: Rc::clone(&c),
        }
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        let _sub_id = receptionist.subscribe(&key, observer.clone()).unwrap();
        let router = receptionist
            .group_router(&key, RoutingStrategy::RoundRobin)
            .unwrap();
        assert_eq!(router.routee_count(), 0);
        assert_eq!(
            router.try_tell(WorkMsg::BroadcastTick),
            Err(RouterError::NoRoutees)
        );

        receptionist.register(&key, w1.clone()).unwrap();
        receptionist.register(&key, w1.clone()).unwrap();
        receptionist.register(&key, w2.clone()).unwrap();
        receptionist
            .register(&key, w3.recipient(AdaptedWorkerMsg::Wrapped))
            .unwrap();

        assert!(matches!(
            receptionist.find(&wrong_key),
            Err(ReceptionistError::TypeMismatch { .. })
        ));

        let listing = receptionist.find(&key).unwrap();
        assert_eq!(listing.len(), 3);
        assert!(listing.contains_id(w1.id()));
        assert!(listing.contains_id(w2.id()));
        assert!(listing.contains_id(w3.id()));
        assert_eq!(router.routee_count(), 3);

        let mut replies = Vec::new();
        for _ in 0..6 {
            replies.push(router.ask(WorkMsg::Ping).await.unwrap());
        }
        assert_eq!(replies, vec![1, 2, 3, 1, 2, 3]);

        let delivered = router
            .broadcast_with(|| WorkMsg::BroadcastTick)
            .await
            .unwrap();
        assert_eq!(delivered, 3);
        sim_run.sleep(Duration::from_millis(1)).await;
        assert_eq!(ticks.get(), 3);

        w2.stop().unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert_eq!(router.routee_count(), 2);
        assert!(!receptionist.find(&key).unwrap().contains_id(w2.id()));

        let closed_err = receptionist.register(&key, w2.clone()).unwrap_err();
        assert_eq!(closed_err, ReceptionistError::ActorClosed(w2.id()));

        let after_stop = [
            router.ask(WorkMsg::Ping).await.unwrap(),
            router.ask(WorkMsg::Ping).await.unwrap(),
        ];
        assert!(after_stop.contains(&1) && after_stop.contains(&3));

        observer.stop().unwrap();
        w1.stop().unwrap();
        w3.stop().unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert_eq!(router.routee_count(), 0);
        assert!(seen_counts.borrow().starts_with(&[0, 1, 1, 2, 3, 2]));
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn persistent_actor_recovery_snapshots_stash_and_fault_injection() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum BankCmd {
        Freeze,
        Unfreeze,
        Deposit { amount: i64, reply: LocalReplyTo<i64> },
        GetBalance(LocalReplyTo<i64>),
    }

    #[derive(Clone, Debug)]
    enum BankEvent {
        Frozen,
        Unfrozen,
        Deposited(i64),
    }

    #[derive(Clone, Debug, Default)]
    struct BankState {
        balance: i64,
        frozen: bool,
    }

    struct BankActor {
        id: PersistenceId,
    }

    impl PersistentActor for BankActor {
        type Command = BankCmd;
        type Event = BankEvent;
        type State = BankState;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            self.id.clone()
        }

        fn initial_state(&self) -> BankState {
            BankState::default()
        }

        fn handle_command(
            &mut self,
            state: &BankState,
            cmd: BankCmd,
            _ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            match cmd {
                BankCmd::Freeze => PersistEffect::persist(BankEvent::Frozen),
                BankCmd::Unfreeze => PersistEffect::persist(BankEvent::Unfrozen).and_unstash_all(),
                BankCmd::Deposit { amount, reply } => {
                    if state.frozen {
                        return PersistEffect::stash(BankCmd::Deposit { amount, reply });
                    }
                    PersistEffect::persist(BankEvent::Deposited(amount)).then(
                        move |s: &BankState| {
                            let _ = reply.send(s.balance);
                        },
                    )
                }
                BankCmd::GetBalance(reply) => {
                    let _ = reply.send(state.balance);
                    PersistEffect::none()
                }
            }
        }

        fn apply_event(&self, state: &mut BankState, event: &BankEvent) {
            match *event {
                BankEvent::Frozen => state.frozen = true,
                BankEvent::Unfrozen => state.frozen = false,
                BankEvent::Deposited(amount) => state.balance += amount,
            }
        }
    }

    let raw_journal = InMemoryJournal::<BankEvent, BankState>::new();
    let journal = DelayedJournal::new(
        raw_journal.clone(),
        sim.clone(),
        Duration::from_millis(5),
        Duration::from_millis(2),
    );
    let pid = PersistenceId::of("bank", 7);

    let persist_cfg = PersistenceConfig::default()
        .with_snapshot_every(Some(3))
        .with_delete_events_on_snapshot(true);

    let actor_cfg = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
        RestartPolicy::new(5, Duration::from_secs(10)),
    ));

    let bank = spawn_local_actor(&sim, &id_gen, actor_cfg, {
        let j = journal.clone();
        let pid = pid.clone();
        move || {
            PersistentActorAdapter::new(
                BankActor { id: pid.clone() },
                j.clone(),
                j.clone(),
                persist_cfg,
            )
        }
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        let b1 = bank
            .ask(|reply| BankCmd::Deposit { amount: 100, reply })
            .await
            .unwrap();
        assert_eq!(b1, 100);

        bank.tell(BankCmd::Freeze).await.unwrap();
        let (stashed_reply, stashed_rx) = LocalReplyTo::channel();
        bank.tell(BankCmd::Deposit {
            amount: 50,
            reply: stashed_reply,
        })
        .await
        .unwrap();
        sim_run.sleep(Duration::from_millis(10)).await;
        assert_eq!(bank.ask(BankCmd::GetBalance).await.unwrap(), 100);

        bank.tell(BankCmd::Unfreeze).await.unwrap();
        assert_eq!(stashed_rx.await.unwrap(), 150);

        assert_eq!(raw_journal.snapshot_seq_nr(&pid), Some(3));
        assert_eq!(raw_journal.retained_event_count(&pid), 1);

        raw_journal.fail_next_append(JournalError::Io(String::from("transient disk error")));
        let failed = bank
            .ask(|reply| BankCmd::Deposit { amount: 999, reply })
            .await;
        assert_eq!(failed, Err(AskError::Closed));
        assert_eq!(
            bank.ask(BankCmd::GetBalance).await.unwrap(),
            150,
            "failed append before write must not mutate durable state"
        );

        raw_journal
            .fail_next_append_after_write(JournalError::Io(String::from("crash before ack")));
        let crashed = bank
            .ask(|reply| BankCmd::Deposit { amount: 25, reply })
            .await;
        assert_eq!(crashed, Err(AskError::Closed));
        assert_eq!(
            bank.ask(BankCmd::GetBalance).await.unwrap(),
            175,
            "restart after post-write crash must reload committed +25 event from journal"
        );

        bank.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn persistent_entity_in_shard_region_survives_passivation_and_reactivation() {
    let sim = SimRuntime::new();

    enum WalletCmd {
        Credit { amount: i64, reply: LocalReplyTo<i64> },
        GetBalance(LocalReplyTo<i64>),
    }

    #[derive(Clone)]
    struct Credited(i64);

    struct WalletEntity {
        user_id: u64,
    }

    impl PersistentActor for WalletEntity {
        type Command = WalletCmd;
        type Event = Credited;
        type State = i64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            PersistenceId::of("wallet", self.user_id)
        }

        fn initial_state(&self) -> i64 {
            0
        }

        fn handle_command(
            &mut self,
            state: &i64,
            cmd: WalletCmd,
            _ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            match cmd {
                WalletCmd::Credit { amount, reply } => {
                    PersistEffect::persist(Credited(amount)).then(move |bal| {
                        let _ = reply.send(*bal);
                    })
                }
                WalletCmd::GetBalance(reply) => {
                    let _ = reply.send(*state);
                    PersistEffect::none()
                }
            }
        }

        fn apply_event(&self, state: &mut i64, event: &Credited) {
            *state += event.0;
        }
    }

    let journal = InMemoryJournal::<Credited, i64>::new();
    let region = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        EntityConfig::default().with_idle_passivation(Some(Duration::from_millis(50))),
        {
            let j = journal.clone();
            move |&user_id: &u64| {
                PersistentActorAdapter::new(
                    WalletEntity { user_id },
                    j.clone(),
                    j.clone(),
                    PersistenceConfig::default()
                        .with_snapshot_every(None)
                        .with_snapshot_on_passivate(true),
                )
            }
        },
        sim.clone(),
        NoCatchBoundary,
    );

    let sim_run = sim.clone();
    sim.block_on(async move {
        assert_eq!(
            region
                .ask(42u64, |reply| WalletCmd::Credit { amount: 100, reply })
                .await
                .unwrap(),
            100
        );
        assert_eq!(
            region
                .ask(42u64, |reply| WalletCmd::Credit { amount: 50, reply })
                .await
                .unwrap(),
            150
        );
        assert_eq!(region.entity_count(), 1);

        sim_run.sleep(Duration::from_millis(80)).await;
        assert_eq!(
            region.entity_count(),
            0,
            "idle entity must passivate and reclaim RAM"
        );
        assert_eq!(
            journal.snapshot_seq_nr(&PersistenceId::of("wallet", 42)),
            Some(2),
            "snapshot_on_passivate must checkpoint dirty state before exit"
        );

        assert_eq!(
            region.ask(42u64, WalletCmd::GetBalance).await.unwrap(),
            150,
            "reactivated entity must recover exact balance from snapshot"
        );
        assert_eq!(
            region
                .ask(42u64, |reply| WalletCmd::Credit { amount: 25, reply })
                .await
                .unwrap(),
            175
        );

        region.shutdown().await;
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn pipe_to_self_stays_responsive_cancels_on_stop_and_keyed_replaces_inflight() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum FetchMsg {
        StartSlow(u32),
        StartKeyed { value: u32, delay: Duration },
        StartForever,
        Fetched(u32),
        Ping(LocalReplyTo<usize>),
        DrainLog(LocalReplyTo<Vec<u32>>),
    }

    struct Fetcher {
        rt: SimRuntime,
        results: Vec<u32>,
    }

    impl Actor for Fetcher {
        type Msg = FetchMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: FetchMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                FetchMsg::StartSlow(val) => {
                    let rt = self.rt.clone();
                    ctx.pipe_to_self(
                        async move {
                            rt.sleep(Duration::from_millis(50)).await;
                            val
                        },
                        FetchMsg::Fetched,
                    );
                }
                FetchMsg::StartKeyed { value, delay } => {
                    let rt = self.rt.clone();
                    ctx.pipe_to_self_keyed(
                        "lookup",
                        async move {
                            rt.sleep(delay).await;
                            value
                        },
                        FetchMsg::Fetched,
                    );
                }
                FetchMsg::StartForever => {
                    let rt = self.rt.clone();
                    ctx.pipe_to_self(
                        async move {
                            rt.sleep(Duration::from_secs(60)).await;
                            999u32
                        },
                        FetchMsg::Fetched,
                    );
                }
                FetchMsg::Fetched(val) => {
                    self.results.push(val);
                }
                FetchMsg::Ping(reply) => {
                    let _ = reply.send(self.results.len());
                }
                FetchMsg::DrainLog(reply) => {
                    let _ = reply.send(core::mem::take(&mut self.results));
                }
            }
            Ok(())
        }
    }

    let actor = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let rt = sim.clone();
        move || Fetcher {
            rt: rt.clone(),
            results: Vec::new(),
        }
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        let t0 = sim_run.now();
        actor.tell(FetchMsg::StartSlow(42)).await.unwrap();
        let immediate_count = actor.ask(FetchMsg::Ping).await.unwrap();
        assert_eq!(immediate_count, 0);
        assert_eq!(
            sim_run.now().saturating_duration_since(t0),
            Duration::ZERO,
            "pipe_to_self must keep actor immediately responsive to Ping while future runs"
        );

        sim_run.sleep(Duration::from_millis(60)).await;
        assert_eq!(actor.ask(FetchMsg::DrainLog).await.unwrap(), vec![42]);

        actor
            .tell(FetchMsg::StartKeyed {
                value: 1,
                delay: Duration::from_millis(50),
            })
            .await
            .unwrap();
        sim_run.sleep(Duration::from_millis(10)).await;
        actor
            .tell(FetchMsg::StartKeyed {
                value: 2,
                delay: Duration::from_millis(10),
            })
            .await
            .unwrap();
        sim_run.sleep(Duration::from_millis(60)).await;
        assert_eq!(
            actor.ask(FetchMsg::DrainLog).await.unwrap(),
            vec![2],
            "pipe_to_self_keyed must cancel superseded in-flight future"
        );

        let t_stop = sim_run.now();
        actor.tell(FetchMsg::StartForever).await.unwrap();
        actor.stop().unwrap();
        sim_run.sleep(Duration::from_millis(1)).await;
        assert!(actor.is_closed());
        assert!(sim_run.now().saturating_duration_since(t_stop) < Duration::from_secs(1));
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn keyed_timers_replace_debounce_cancel_and_auto_cancel_on_restart() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum TimerMsg {
        Debounce(u32),
        StartPoll,
        CancelPoll(LocalReplyTo<bool>),
        IsPollActive(LocalReplyTo<bool>),
        Tick(u32),
        Crash,
        Log(LocalReplyTo<Vec<u32>>),
    }

    struct TimerActor {
        log: Rc<RefCell<Vec<u32>>>,
    }

    impl Actor for TimerActor {
        type Msg = TimerMsg;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: TimerMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                TimerMsg::Debounce(val) => {
                    ctx.schedule_once_keyed("debounce", Duration::from_millis(50), TimerMsg::Tick(val));
                }
                TimerMsg::StartPoll => {
                    ctx.schedule_interval_keyed("poll", Duration::from_millis(20), || {
                        TimerMsg::Tick(100)
                    });
                }
                TimerMsg::CancelPoll(reply) => {
                    let _ = reply.send(ctx.cancel_timer_key("poll"));
                }
                TimerMsg::IsPollActive(reply) => {
                    let _ = reply.send(ctx.is_timer_key_active("poll"));
                }
                TimerMsg::Tick(v) => {
                    self.log.borrow_mut().push(v);
                }
                TimerMsg::Crash => return Err("restart"),
                TimerMsg::Log(reply) => {
                    let _ = reply.send(self.log.borrow().clone());
                }
            }
            Ok(())
        }
    }

    let log = Rc::new(RefCell::new(Vec::new()));
    let cfg = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
        RestartPolicy::new(3, Duration::from_secs(10)),
    ));
    let actor = spawn_local_actor(&sim, &id_gen, cfg, {
        let log = Rc::clone(&log);
        move || TimerActor {
            log: Rc::clone(&log),
        }
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        actor.tell(TimerMsg::Debounce(1)).await.unwrap();
        sim_run.sleep(Duration::from_millis(30)).await;
        actor.tell(TimerMsg::Debounce(2)).await.unwrap();
        sim_run.sleep(Duration::from_millis(30)).await;
        assert!(
            actor.ask(TimerMsg::Log).await.unwrap().is_empty(),
            "replaced debounce timer (1) must NOT fire at t=50ms"
        );
        sim_run.sleep(Duration::from_millis(30)).await;
        assert_eq!(actor.ask(TimerMsg::Log).await.unwrap(), vec![2]);

        actor.tell(TimerMsg::StartPoll).await.unwrap();
        assert!(actor.ask(TimerMsg::IsPollActive).await.unwrap());
        sim_run.sleep(Duration::from_millis(45)).await;
        let before_cancel = actor.ask(TimerMsg::Log).await.unwrap().len();
        assert!(before_cancel >= 3);
        assert!(actor.ask(TimerMsg::CancelPoll).await.unwrap());
        assert!(!actor.ask(TimerMsg::CancelPoll).await.unwrap());
        assert!(!actor.ask(TimerMsg::IsPollActive).await.unwrap());

        let count_after_cancel = actor.ask(TimerMsg::Log).await.unwrap().len();
        sim_run.sleep(Duration::from_millis(60)).await;
        assert_eq!(actor.ask(TimerMsg::Log).await.unwrap().len(), count_after_cancel);

        actor.tell(TimerMsg::Debounce(99)).await.unwrap();
        actor.tell(TimerMsg::Crash).await.unwrap();
        sim_run.sleep(Duration::from_millis(80)).await;
        assert!(
            !actor.ask(TimerMsg::Log).await.unwrap().contains(&99),
            "keyed timer from prior incarnation must cancel on restart"
        );

        actor.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn dynamic_supervisor_start_remove_duplicate_start_failure_and_rest_for_one() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum DynMsg {
        Fail,
        Ping(LocalReplyTo<Incarnation>),
    }

    struct DynWorker {
        fail_on_start: bool,
    }

    impl Actor for DynWorker {
        type Msg = DynMsg;
        type Error = &'static str;

        async fn on_start(&mut self, _ctx: &mut ActorContext<Self>) -> Result<(), &'static str> {
            if self.fail_on_start {
                Err("bad init")
            } else {
                Ok(())
            }
        }

        async fn handle(
            &mut self,
            msg: DynMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), &'static str> {
            match msg {
                DynMsg::Fail => Err("boom"),
                DynMsg::Ping(reply) => {
                    let _ = reply.send(ctx.incarnation());
                    Ok(())
                }
            }
        }
    }

    let builder = SupervisorBuilder::new(
        SupervisorConfig::new(
            TreeStrategy::RestForOne,
            RestartPolicy::new(5, Duration::from_secs(10)),
        ),
        Rc::clone(&id_gen),
    );
    let mut sup_opt = Some(builder.build(sim.clone(), NoCatchBoundary));
    let sup_ref = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_opt.take().unwrap()
    });
    let sup = SupervisorHandle::new(sup_ref, Rc::clone(&id_gen));

    let sim_run = sim.clone();
    sim.block_on(async move {
        assert!(sup.list_children().await.unwrap().is_empty());

        let a = sup
            .start_child("a", ChildRestart::Permanent, ActorConfig::default(), || {
                DynWorker {
                    fail_on_start: false,
                }
            })
            .await
            .unwrap();
        let b = sup
            .start_child("b", ChildRestart::Permanent, ActorConfig::default(), || {
                DynWorker {
                    fail_on_start: false,
                }
            })
            .await
            .unwrap();
        let c = sup
            .start_child("c", ChildRestart::Permanent, ActorConfig::default(), || {
                DynWorker {
                    fail_on_start: false,
                }
            })
            .await
            .unwrap();

        let dup = sup
            .start_child("b", ChildRestart::Permanent, ActorConfig::default(), || {
                DynWorker {
                    fail_on_start: false,
                }
            })
            .await
            .unwrap_err();
        assert_eq!(dup, DynamicChildError::DuplicateName(String::from("b")));

        let bad = sup
            .start_child(
                "broken",
                ChildRestart::Permanent,
                ActorConfig::default(),
                || DynWorker {
                    fail_on_start: true,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(bad, DynamicChildError::StartFailed(_)));
        assert_eq!(
            sup.list_children().await.unwrap().len(),
            3,
            "failed dynamic child must not crash supervisor or leak a slot"
        );

        assert!(sup.remove_child("b").await.unwrap());
        assert!(b.is_closed());
        assert_eq!(sup.list_children().await.unwrap().len(), 2);

        c.tell(DynMsg::Fail).await.unwrap();
        sim_run.sleep(Duration::from_millis(5)).await;
        assert_eq!(a.ask(DynMsg::Ping).await.unwrap(), Incarnation(0));
        assert_eq!(
            c.ask(DynMsg::Ping).await.unwrap(),
            Incarnation(1),
            "ActorId exit routing must survive removal of earlier sibling"
        );

        let b_reborn = sup
            .start_child("b", ChildRestart::Permanent, ActorConfig::default(), || {
                DynWorker {
                    fail_on_start: false,
                }
            })
            .await
            .unwrap();
        assert_eq!(b_reborn.ask(DynMsg::Ping).await.unwrap(), Incarnation(0));
        assert_eq!(sup.list_children().await.unwrap().len(), 3);

        sup.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn persist_context_provides_keyed_timers_pipe_to_self_and_recovery_hook() {
    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    enum SessionCmd {
        ApplyAsyncFee { amount: i64, reply: LocalReplyTo<i64> },
        CommitFee { fee: i64, reply: LocalReplyTo<i64> },
        IdleTick,
        Status(LocalReplyTo<(i64, u64, bool)>),
    }

    #[derive(Clone)]
    struct BalanceChanged(i64);

    struct SessionAccount {
        id: PersistenceId,
        rt: SimRuntime,
        recovered_seq: u64,
        idle_fired: bool,
    }

    impl PersistentActor for SessionAccount {
        type Command = SessionCmd;
        type Event = BalanceChanged;
        type State = i64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            self.id.clone()
        }

        fn initial_state(&self) -> i64 {
            0
        }

        fn on_recovery_complete(
            &mut self,
            _state: &i64,
            ctx: &mut PersistContext<'_, Self>,
        ) {
            self.recovered_seq = ctx.last_seq_nr();
            ctx.schedule_once_keyed("idle", Duration::from_millis(40), SessionCmd::IdleTick);
        }

        fn handle_command(
            &mut self,
            state: &i64,
            cmd: SessionCmd,
            ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            match cmd {
                SessionCmd::ApplyAsyncFee { amount, reply } => {
                    let rt = self.rt.clone();
                    ctx.pipe_to_self(
                        async move {
                            rt.sleep(Duration::from_millis(15)).await;
                            amount
                        },
                        move |fee| SessionCmd::CommitFee { fee, reply },
                    );
                    PersistEffect::none()
                }
                SessionCmd::CommitFee { fee, reply } => {
                    ctx.schedule_once_keyed(
                        "idle",
                        Duration::from_millis(40),
                        SessionCmd::IdleTick,
                    );
                    PersistEffect::persist(BalanceChanged(fee)).then(move |bal: &i64| {
                        let _ = reply.send(*bal);
                    })
                }
                SessionCmd::IdleTick => {
                    self.idle_fired = true;
                    PersistEffect::none()
                }
                SessionCmd::Status(reply) => {
                    let _ = reply.send((*state, ctx.last_seq_nr(), self.idle_fired));
                    PersistEffect::none()
                }
            }
        }

        fn apply_event(&self, state: &mut i64, event: &BalanceChanged) {
            *state += event.0;
        }
    }

    let journal = InMemoryJournal::<BalanceChanged, i64>::new();
    let pid = PersistenceId::of("session", 9);

    let sim_seed = sim.clone();
    let j_seed = journal.clone();
    let pid_seed = pid.clone();
    sim.block_on(async move {
        use actor_core::EventJournal;
        j_seed
            .append_events(&pid_seed, 0, &[BalanceChanged(500)])
            .await
            .unwrap();
        let _ = sim_seed.now();
    });

    let actor = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), {
        let j = journal.clone();
        let pid = pid.clone();
        let rt = sim.clone();
        move || {
            PersistentActorAdapter::new(
                SessionAccount {
                    id: pid.clone(),
                    rt: rt.clone(),
                    recovered_seq: 0,
                    idle_fired: false,
                },
                j.clone(),
                j.clone(),
                PersistenceConfig::default(),
            )
        }
    });

    let sim_run = sim.clone();
    sim.block_on(async move {
        let (bal, seq, idle) = actor.ask(SessionCmd::Status).await.unwrap();
        assert_eq!((bal, seq, idle), (500, 1, false));

        let t0 = sim_run.now();
        let (fee_reply, fee_rx) = LocalReplyTo::channel();
        actor
            .tell(SessionCmd::ApplyAsyncFee {
                amount: -25,
                reply: fee_reply,
            })
            .await
            .unwrap();

        let (mid_bal, _, _) = actor.ask(SessionCmd::Status).await.unwrap();
        assert_eq!(mid_bal, 500);
        assert_eq!(
            sim_run.now().saturating_duration_since(t0),
            Duration::ZERO,
            "PersistContext::pipe_to_self must not block concurrent Status queries"
        );

        assert_eq!(fee_rx.await.unwrap(), 475);
        assert_eq!(actor.ask(SessionCmd::Status).await.unwrap(), (475, 2, false));

        sim_run.sleep(Duration::from_millis(50)).await;
        assert_eq!(actor.ask(SessionCmd::Status).await.unwrap(), (475, 2, true));

        actor.stop().unwrap();
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn shard_region_max_entities_lru_passivation_and_reactivation() {
    let sim = SimRuntime::new();

    enum CounterCmd {
        Add { delta: i64, reply: LocalReplyTo<i64> },
        Get(LocalReplyTo<i64>),
    }

    #[derive(Clone)]
    struct Added(i64);

    struct CounterEntity {
        id: u64,
    }

    impl PersistentActor for CounterEntity {
        type Command = CounterCmd;
        type Event = Added;
        type State = i64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            PersistenceId::of("ctr", self.id)
        }

        fn initial_state(&self) -> i64 {
            0
        }

        fn handle_command(
            &mut self,
            state: &i64,
            cmd: CounterCmd,
            _ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            match cmd {
                CounterCmd::Add { delta, reply } => {
                    PersistEffect::persist(Added(delta)).then(move |val: &i64| {
                        let _ = reply.send(*val);
                    })
                }
                CounterCmd::Get(reply) => {
                    let _ = reply.send(*state);
                    PersistEffect::none()
                }
            }
        }

        fn apply_event(&self, state: &mut i64, event: &Added) {
            *state += event.0;
        }
    }

    let journal = InMemoryJournal::<Added, i64>::new();
    let region = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        EntityConfig::default().with_max_entities(Some(2)),
        {
            let j = journal.clone();
            move |&id: &u64| {
                PersistentActorAdapter::new(
                    CounterEntity { id },
                    j.clone(),
                    j.clone(),
                    PersistenceConfig::default()
                        .with_snapshot_every(None)
                        .with_snapshot_on_passivate(true),
                )
            }
        },
        sim.clone(),
        NoCatchBoundary,
    );

    let sim_run = sim.clone();
    sim.block_on(async move {
        assert_eq!(
            region
                .ask(1u64, |reply| CounterCmd::Add { delta: 10, reply })
                .await
                .unwrap(),
            10
        );
        assert_eq!(
            region
                .ask(2u64, |reply| CounterCmd::Add { delta: 20, reply })
                .await
                .unwrap(),
            20
        );
        assert_eq!(region.active_entity_count(), 2);

        assert_eq!(region.ask(1u64, CounterCmd::Get).await.unwrap(), 10);

        assert_eq!(
            region
                .ask(3u64, |reply| CounterCmd::Add { delta: 30, reply })
                .await
                .unwrap(),
            30
        );
        sim_run.sleep(Duration::from_millis(1)).await;

        assert_eq!(region.active_entity_count(), 2);
        assert_eq!(region.lru_evictions_total(), 1);
        assert!(!region.contains_entity(&2u64), "entity 2 was LRU and must be evicted");
        assert!(region.contains_entity(&1u64));
        assert!(region.contains_entity(&3u64));
        assert_eq!(
            journal.snapshot_seq_nr(&PersistenceId::of("ctr", 2)),
            Some(1),
            "LRU passivation must trigger snapshot_on_passivate"
        );

        assert_eq!(
            region.ask(2u64, CounterCmd::Get).await.unwrap(),
            20,
            "reactivating evicted entity 2 must recover persisted state"
        );
        sim_run.sleep(Duration::from_millis(1)).await;
        assert_eq!(region.lru_evictions_total(), 2);
        assert!(!region.contains_entity(&1u64), "entity 1 became LRU and must be evicted next");

        region.shutdown().await;
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn priority_local_mailbox_dequeues_high_before_normal_before_low_and_protects_drop_oldest() {
    #[derive(Debug, PartialEq, Eq)]
    enum Job {
        High(u32),
        Normal(u32),
        Low(u32),
    }

    let id = ActorId::new(NodeId::LOCAL, ShardId::LOCAL, actor_core::LocalId(1));
    let dead_letters = Rc::new(RefCell::new(Vec::new()));
    let dl_sink = Rc::clone(&dead_letters);
    let cfg = MailboxConfig::bounded(4).with_overflow(OverflowPolicy::DropOldest);

    let (tx, rx) = local_priority_mailbox(
        id,
        cfg,
        Some(Rc::new(move |ev| dl_sink.borrow_mut().push(ev.reason))),
        |job: &Job| match job {
            Job::High(_) => MessagePriority::High,
            Job::Normal(_) => MessagePriority::Normal,
            Job::Low(_) => MessagePriority::Low,
        },
    );

    tx.try_send(Job::Low(1)).unwrap();
    tx.try_send(Job::Normal(1)).unwrap();
    tx.try_send(Job::High(1)).unwrap();
    tx.try_send(Job::Low(2)).unwrap();
    assert_eq!(tx.metrics().user_len, 4);

    tx.try_send(Job::High(2)).unwrap();
    assert_eq!(tx.metrics().user_len, 4);

    let mut drained = Vec::new();
    while let Some(MailboxItem::User(job)) = rx.try_recv() {
        drained.push(job);
    }
    assert_eq!(
        drained,
        vec![Job::High(1), Job::High(2), Job::Normal(1), Job::Low(2)],
        "DropOldest must evict Low(1) first and dequeue High > Normal > Low"
    );

    tx.try_send(Job::High(10)).unwrap();
    tx.try_send(Job::High(11)).unwrap();
    tx.try_send(Job::High(12)).unwrap();
    tx.try_send(Job::High(13)).unwrap();
    tx.try_send(Job::Low(99)).unwrap();

    let mut drained_high = Vec::new();
    while let Some(MailboxItem::User(job)) = rx.try_recv() {
        drained_high.push(job);
    }
    assert_eq!(
        drained_high,
        vec![Job::High(10), Job::High(11), Job::High(12), Job::High(13)],
        "Low message must never evict queued High messages under DropOldest"
    );
    assert_eq!(
        dead_letters
            .borrow()
            .iter()
            .filter(|r| **r == DeadLetterReason::OverflowDropOldest)
            .count(),
        2
    );
}

#[test]
fn local_test_probe_expect_no_msg_receive_n_and_fish_for_msg() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let probe = LocalTestProbe::<u32>::new(id_gen.next_id());
    let probe_ref = probe.actor_ref();

    let sim_run = sim.clone();
    sim.block_on(async move {
        assert_eq!(
            probe.expect_no_msg(&sim_run, Duration::from_millis(20)).await,
            Ok(())
        );

        let rt = sim_run.clone();
        let tx = probe_ref.clone();
        sim_run.spawn_local(async move {
            rt.sleep(Duration::from_millis(10)).await;
            let _ = tx.tell(1).await;
            let _ = tx.tell(2).await;
            let _ = tx.tell(3).await;
            rt.sleep(Duration::from_millis(5)).await;
            let _ = tx.tell(99).await;
            let _ = tx.tell(42).await;
        });

        let batch = probe
            .receive_n(&sim_run, 3, Duration::from_millis(50))
            .await
            .unwrap();
        assert_eq!(batch, vec![1, 2, 3]);

        let fished = probe
            .fish_for_msg(&sim_run, Duration::from_millis(50), |m| {
                (m == 42).then_some("found-42")
            })
            .await
            .unwrap();
        assert_eq!(fished, "found-42");

        assert_eq!(
            probe.expect_msg(&sim_run, Duration::from_millis(10)).await,
            Err(ProbeError::TimedOut(Duration::from_millis(10)))
        );

        probe_ref.try_tell(7).unwrap();
        assert_eq!(
            probe.expect_no_msg(&sim_run, Duration::from_millis(10)).await,
            Err(ProbeError::UnexpectedMessage)
        );
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn local_event_bus_typed_topics_auto_unsubscribe_and_type_mismatch() {
    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let bus = LocalEventBus::new();

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct OrderCreated(u64);

    let topic = Topic::<OrderCreated>::new("orders.created");
    let wrong_topic = Topic::<u64>::new("orders.created");

    let p1 = LocalTestProbe::<OrderCreated>::new(id_gen.next_id());
    let p2 = LocalTestProbe::<OrderCreated>::new(id_gen.next_id());

    let sim_run = sim.clone();
    sim.block_on(async move {
        let _s1 = bus.subscribe(&topic, p1.actor_ref()).unwrap();
        let _s2 = bus.subscribe(&topic, p2.actor_ref()).unwrap();
        assert_eq!(bus.subscriber_count(&topic).unwrap(), 2);

        assert!(matches!(
            bus.publish(&wrong_topic, 123),
            Err(PubSubError::TypeMismatch { .. })
        ));

        assert_eq!(bus.publish(&topic, OrderCreated(10)).unwrap(), 2);
        assert_eq!(
            bus.publish_async(&topic, OrderCreated(20)).await.unwrap(),
            2
        );

        assert_eq!(
            p1.receive_n(&sim_run, 2, Duration::from_millis(10))
                .await
                .unwrap(),
            vec![OrderCreated(10), OrderCreated(20)]
        );
        assert_eq!(
            p2.receive_n(&sim_run, 2, Duration::from_millis(10))
                .await
                .unwrap(),
            vec![OrderCreated(10), OrderCreated(20)]
        );

        p2.close();
        assert_eq!(
            bus.subscriber_count(&topic).unwrap(),
            1,
            "closing subscriber must auto-unsubscribe via watch_with"
        );
        assert_eq!(
            bus.subscribe(&topic, p2.actor_ref()),
            Err(PubSubError::ActorClosed(p2.id()))
        );
        assert_eq!(bus.publish(&topic, OrderCreated(30)).unwrap(), 1);
        assert_eq!(
            p1.expect_msg(&sim_run, Duration::from_millis(10))
                .await
                .unwrap(),
            OrderCreated(30)
        );
    });
    sim.run_until_idle();
    assert_eq!(sim.live_tasks(), 0);
}

#[test]
fn hash_partitioner_is_deterministic_and_balanced() {
    let partitioner = HashPartitioner;
    let mut counts = [0usize; 8];
    for user_id in 0u64..800 {
        let s1 = partitioner.shard_for(&user_id, 8);
        let s2 = partitioner.shard_for(&user_id, 8);
        assert_eq!(s1, s2);
        assert!(s1.as_usize() < 8);
        counts[s1.as_usize()] += 1;
    }
    for c in counts {
        assert!(c > 50, "expected balanced shard distribution, got {counts:?}");
    }
}

#[test]
fn remote_wire_roundtrip_all_variants_with_and_without_crc32c() {
    use actor_core::{
        CorrelationId, DEFAULT_REMOTE_MAX_FRAME_BYTES, DeliveryOutcome, HelloStatus, NodeEpoch,
        RegionId, RemoteErrorCode, RouteEpoch, TabletId, TellMode, WireError, WireFrame,
        decode_frame, decode_frame_header, encode_frame,
    };

    let frames = vec![
        WireFrame::Hello {
            cluster_id: 0xDEAD_BEEF_CAFE_BABE,
            node_id: NodeId(7),
            node_epoch: NodeEpoch(42),
            source_shard: ShardId(2),
            target_shard: ShardId(3),
            num_shards: 8,
            initial_credits: 256,
            max_frame_bytes: 4 * 1024 * 1024,
        },
        WireFrame::HelloAck {
            status: HelloStatus::Ok,
            node_id: NodeId(9),
            node_epoch: NodeEpoch(100),
            shard: ShardId(3),
            num_shards: 4,
            initial_credits: 128,
            max_frame_bytes: 2 * 1024 * 1024,
        },
        WireFrame::CreditGrant { credits: 64 },
        WireFrame::Ping {
            seq: 11,
            sent_ns: 999_888_777,
        },
        WireFrame::Pong {
            seq: 11,
            echoed_ns: 999_888_777,
        },
        WireFrame::ReplyOk {
            corr_id: CorrelationId(55),
            payload: b"hello-reply".to_vec(),
        },
        WireFrame::ReplyClosed {
            corr_id: CorrelationId(56),
        },
        WireFrame::ReplyError {
            corr_id: CorrelationId(57),
            code: RemoteErrorCode::DecodeFailed,
            detail: String::from("bad utf8 payload: café 🚀"),
        },
        WireFrame::CancelReply {
            corr_id: CorrelationId(58),
        },
        WireFrame::DeliveryAck {
            delivery_id: CorrelationId(59),
            outcome: DeliveryOutcome::Accepted,
        },
        WireFrame::DeliveryAck {
            delivery_id: CorrelationId(60),
            outcome: DeliveryOutcome::NotOwner {
                current_epoch: RouteEpoch(19),
                owner_node: Some(NodeId(4)),
                owner_shard: Some(ShardId(1)),
            },
        },
        WireFrame::DeliveryAck {
            delivery_id: CorrelationId(61),
            outcome: DeliveryOutcome::NotOwner {
                current_epoch: RouteEpoch(20),
                owner_node: None,
                owner_shard: None,
            },
        },
        WireFrame::DeliveryAck {
            delivery_id: CorrelationId(62),
            outcome: DeliveryOutcome::DecodeError(String::from("bad key 日本語")),
        },
        WireFrame::EntityTell {
            delivery_id: CorrelationId(63),
            mode: TellMode::Tell,
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(17),
            route_epoch: RouteEpoch(5),
            entity_key: 42u64.to_le_bytes().to_vec(),
            payload: b"credit-100".to_vec(),
        },
        WireFrame::ActorTell {
            delivery_id: CorrelationId::NONE,
            mode: TellMode::TryTell,
            target: ActorId::new(NodeId(3), ShardId(1), actor_core::LocalId(99)),
            region_id: RegionId::from_name("audit"),
            payload: b"event".to_vec(),
        },
        WireFrame::EntityPassivate {
            delivery_id: CorrelationId(64),
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(17),
            route_epoch: RouteEpoch(5),
            entity_key: 42u64.to_le_bytes().to_vec(),
        },
        WireFrame::TabletEntityCount {
            corr_id: CorrelationId(65),
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(17),
            route_epoch: RouteEpoch(5),
        },
        WireFrame::TabletShutdown {
            corr_id: CorrelationId(66),
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(17),
            route_epoch: RouteEpoch(5),
        },
    ];

    for with_crc in [false, true] {
        let mut stream_bytes = Vec::new();
        for frame in &frames {
            encode_frame(
                frame,
                with_crc,
                DEFAULT_REMOTE_MAX_FRAME_BYTES,
                &mut stream_bytes,
            )
            .unwrap();
        }

        let mut offset = 0usize;
        for expected in &frames {
            let (decoded, consumed) =
                decode_frame(&stream_bytes[offset..], DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
            assert_eq!(&decoded, expected);
            assert_eq!(
                decoded.is_control_priority(),
                !decoded.consumes_credit(),
                "control lane and credit-gated data lane must partition all frames"
            );
            offset += consumed;
        }
        assert_eq!(offset, stream_bytes.len());

        if with_crc {
            let mut corrupted = Vec::new();
            encode_frame(
                &frames[13],
                true,
                DEFAULT_REMOTE_MAX_FRAME_BYTES,
                &mut corrupted,
            )
            .unwrap();
            let mid = corrupted.len() / 2;
            corrupted[mid] ^= 0x55;
            assert!(matches!(
                decode_frame(&corrupted, DEFAULT_REMOTE_MAX_FRAME_BYTES),
                Err(WireError::CrcMismatch { .. })
            ));
        }
    }

    let oversized_header = [20u8, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF];
    assert_eq!(
        decode_frame_header(&oversized_header, 1024),
        Err(WireError::FrameTooLarge {
            len: u32::MAX as usize,
            max: 1024,
        })
    );
}

#[test]
fn remote_wire_hostile_input_fuzz_is_panic_free() {
    use actor_core::{
        CorrelationId, RegionId, RouteEpoch, TabletId, TellMode, WireFrame, decode_frame,
        encode_frame,
    };

    let mut seed = 0x51A7_E012_3456_789Au64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };

    let mut valid_seed_frame = Vec::new();
    encode_frame(
        &WireFrame::EntityTell {
            delivery_id: CorrelationId(7),
            mode: TellMode::Tell,
            region_id: RegionId(1),
            tablet_id: TabletId(2),
            route_epoch: RouteEpoch(3),
            entity_key: b"key".to_vec(),
            payload: b"payload".to_vec(),
        },
        true,
        4096,
        &mut valid_seed_frame,
    )
    .unwrap();

    for iter in 0..25_000usize {
        if iter % 3 == 0 {
            let mut mutated = valid_seed_frame.clone();
            let flips = (next_u64() % 4) as usize + 1;
            for _ in 0..flips {
                let idx = (next_u64() as usize) % mutated.len();
                mutated[idx] ^= (next_u64() & 0xFF) as u8;
            }
            let cut = (next_u64() as usize) % (mutated.len() + 1);
            let _ = decode_frame(&mutated[..cut], 4096);
        } else {
            let len = (next_u64() % 96) as usize;
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                buf.push((next_u64() & 0xFF) as u8);
            }
            let _ = decode_frame(&buf, 4096);
        }
    }
}

#[test]
fn remote_tablet_table_round_robin_fencing_and_monotonic_updates() {
    use actor_core::{RouteEpoch, RouteRejection, TabletId, TabletOwner, TabletTable};

    let t1 = TabletTable::round_robin(
        16,
        &[(NodeId(2), 2), (NodeId(1), 2)],
        RouteEpoch(1),
    );
    let t2 = TabletTable::round_robin(
        16,
        &[(NodeId(1), 2), (NodeId(2), 2)],
        RouteEpoch(1),
    );
    assert_eq!(t1, t2, "round_robin must be independent of node input order");
    assert_eq!(t1.local_tablets(NodeId(1)).len(), 8);
    assert_eq!(t1.local_tablets(NodeId(2)).len(), 8);

    let mut table = t1;
    let tab0 = TabletId(0);
    let owner0 = table.owner(tab0).unwrap();
    assert_eq!(
        table.validate_ownership(tab0, RouteEpoch(1), owner0.node, Some(owner0.shard)),
        Ok(owner0)
    );
    assert_eq!(
        table.validate_ownership(tab0, RouteEpoch(0), owner0.node, Some(owner0.shard)),
        Err(RouteRejection::NotOwner {
            current_epoch: RouteEpoch(1),
            owner_hint: Some(owner0),
        })
    );
    let other_node = if owner0.node == NodeId(1) {
        NodeId(2)
    } else {
        NodeId(1)
    };
    assert_eq!(
        table.validate_ownership(tab0, RouteEpoch(1), other_node, None),
        Err(RouteRejection::NotOwner {
            current_epoch: RouteEpoch(1),
            owner_hint: Some(owner0),
        })
    );

    let stale_update = TabletOwner {
        node: other_node,
        shard: ShardId(0),
        epoch: RouteEpoch(1),
    };
    assert!(!table.apply_owner_update(tab0, stale_update));
    assert_eq!(table.owner(tab0), Some(owner0));

    let fresh_update = TabletOwner {
        node: other_node,
        shard: ShardId(1),
        epoch: RouteEpoch(2),
    };
    assert!(table.apply_owner_update(tab0, fresh_update));
    assert_eq!(table.owner(tab0), Some(fresh_update));
    assert_eq!(table.topology_epoch(), RouteEpoch(2));
}

#[test]
fn remote_credit_window_woken_waiter_drop_handoff_and_no_starvation() {
    use actor_core::{CreditError, CreditProtocolViolation, CreditWindow, InboundCreditTracker};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let mut win = CreditWindow::new(1, 4);
    assert_eq!(win.try_acquire(), Ok(()));
    assert_eq!(win.try_acquire(), Err(CreditError::Exhausted));

    let w1_count = Arc::new(AtomicUsize::new(0));
    let w2_count = Arc::new(AtomicUsize::new(0));
    let w1 = make_flag_waker({
        let c = Arc::clone(&w1_count);
        move || {
            c.fetch_add(1, Ordering::SeqCst);
        }
    });
    let w2 = make_flag_waker({
        let c = Arc::clone(&w2_count);
        move || {
            c.fetch_add(1, Ordering::SeqCst);
        }
    });

    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);
    let mut slot1 = None;
    let mut slot2 = None;
    assert_eq!(win.poll_acquire(&mut cx1, &mut slot1), Poll::Pending);
    assert_eq!(win.poll_acquire(&mut cx2, &mut slot2), Poll::Pending);

    for w in win.grant(1) {
        w.wake();
    }
    assert_eq!(w1_count.load(Ordering::SeqCst), 1);
    assert_eq!(w2_count.load(Ordering::SeqCst), 0);

    if let Some(handoff) = win.cancel_waiter(slot1.take().unwrap()) {
        handoff.wake();
    }
    assert_eq!(
        w2_count.load(Ordering::SeqCst),
        1,
        "cancelling an already-woken credit waiter must hand off wakeup to next waiter"
    );
    assert_eq!(win.poll_acquire(&mut cx2, &mut slot2), Poll::Ready(Ok(())));
    assert_eq!(slot2, None);

    for w in win.close() {
        w.wake();
    }
    assert_eq!(win.try_acquire(), Err(CreditError::Closed));

    let mut inbound = InboundCreditTracker::new(16);
    for _ in 0..16 {
        inbound.on_receive().unwrap();
    }
    assert_eq!(
        inbound.on_receive(),
        Err(CreditProtocolViolation {
            in_flight: 16,
            max_credits: 16,
        })
    );
    assert_eq!(
        inbound.on_complete(),
        Some(1),
        "when sender remaining window is exhausted, receiver must flush credit immediately to prevent stall"
    );

    let mut single = InboundCreditTracker::new(1);
    single.on_receive().unwrap();
    assert_eq!(single.on_complete(), Some(1));
}

#[test]
fn remote_codec_transparent_reply_to_roundtrip_and_cancellation() {
    use actor_core::{
        Codec, CodecError, CorrelationId, I64Codec, PendingReply, RawReplySender, RemoteCodec,
        RemoteDecodeContext, RemoteEncodeContext, ReplyCorrelationTable, ReplyTo, decode_reply,
        encode_reply,
    };
    use std::sync::{Arc, Mutex};

    enum RemoteWalletMsg {
        Credit { amount: i64, reply: ReplyTo<i64> },
    }

    struct WalletRemoteCodec;

    impl RemoteCodec<RemoteWalletMsg> for WalletRemoteCodec {
        fn encode(
            &self,
            msg: RemoteWalletMsg,
            ctx: &mut dyn RemoteEncodeContext,
            out: &mut Vec<u8>,
        ) -> Result<(), CodecError> {
            match msg {
                RemoteWalletMsg::Credit { amount, reply } => {
                    let corr = encode_reply(ctx, reply, I64Codec)?;
                    out.push(1);
                    I64Codec.encode(&amount, out)?;
                    out.extend_from_slice(&corr.as_u64().to_le_bytes());
                    Ok(())
                }
            }
        }

        fn decode(
            &self,
            bytes: &[u8],
            ctx: &dyn RemoteDecodeContext,
        ) -> Result<RemoteWalletMsg, CodecError> {
            if bytes.len() != 17 || bytes[0] != 1 {
                return Err(CodecError::new("invalid wallet frame"));
            }
            let amount = I64Codec.decode(&bytes[1..9])?;
            let corr = CorrelationId(u64::from_le_bytes(bytes[9..17].try_into().unwrap()));
            let reply = decode_reply(ctx, corr, I64Codec);
            Ok(RemoteWalletMsg::Credit { amount, reply })
        }
    }

    struct LocalEncCtx<'a> {
        table: &'a mut ReplyCorrelationTable,
        cancelled: Vec<CorrelationId>,
    }

    impl RemoteEncodeContext for LocalEncCtx<'_> {
        fn register_reply(
            &mut self,
            pending: Box<dyn PendingReply>,
        ) -> Result<CorrelationId, CodecError> {
            self.table.insert(pending, &mut self.cancelled)
        }
    }

    struct LoopbackReplySender {
        table: Arc<Mutex<ReplyCorrelationTable>>,
    }

    impl RawReplySender for LoopbackReplySender {
        fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
            let entry = self.table.lock().unwrap().take(corr_id);
            if let Some(pending) = entry {
                pending.complete(Ok(payload));
                Ok(())
            } else {
                Err(payload)
            }
        }

        fn send_closed(&self, corr_id: CorrelationId) {
            let entry = self.table.lock().unwrap().take(corr_id);
            if let Some(pending) = entry {
                pending.complete(Err(AskError::Closed));
            }
        }

        fn is_closed(&self, corr_id: CorrelationId) -> bool {
            let guard = self.table.lock().unwrap();
            guard.is_empty() && !corr_id.is_none()
        }
    }

    struct LoopbackDecCtx {
        sender: Arc<dyn RawReplySender>,
    }

    impl RemoteDecodeContext for LoopbackDecCtx {
        fn reply_sender(&self) -> Arc<dyn RawReplySender> {
            Arc::clone(&self.sender)
        }
    }

    let sim = SimRuntime::new();
    let table = Arc::new(Mutex::new(ReplyCorrelationTable::new(4)));
    let dec_ctx = LoopbackDecCtx {
        sender: Arc::new(LoopbackReplySender {
            table: Arc::clone(&table),
        }),
    };

    sim.block_on(async move {
        let (reply, rx) = ReplyTo::<i64>::channel();
        let mut encoded = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            WalletRemoteCodec
                .encode(
                    RemoteWalletMsg::Credit { amount: 250, reply },
                    &mut enc_ctx,
                    &mut encoded,
                )
                .unwrap();
        }

        let RemoteWalletMsg::Credit { amount, reply } =
            WalletRemoteCodec.decode(&encoded, &dec_ctx).unwrap();
        assert_eq!(amount, 250);
        reply.send(amount + 50).unwrap();
        assert_eq!(rx.await, Ok(300));

        let (reply_drop, rx_drop) = ReplyTo::<i64>::channel();
        let mut encoded_drop = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            WalletRemoteCodec
                .encode(
                    RemoteWalletMsg::Credit {
                        amount: 10,
                        reply: reply_drop,
                    },
                    &mut enc_ctx,
                    &mut encoded_drop,
                )
                .unwrap();
        }
        let decoded_drop = WalletRemoteCodec.decode(&encoded_drop, &dec_ctx).unwrap();
        drop(decoded_drop);
        assert_eq!(rx_drop.await, Err(AskError::Closed));

        let (reply_cancel, rx_cancel) = ReplyTo::<i64>::channel();
        let mut encoded_cancel = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            WalletRemoteCodec
                .encode(
                    RemoteWalletMsg::Credit {
                        amount: 5,
                        reply: reply_cancel,
                    },
                    &mut enc_ctx,
                    &mut encoded_cancel,
                )
                .unwrap();
        }
        drop(rx_cancel);
        let swept = table.lock().unwrap().sweep_closed();
        assert_eq!(swept.len(), 1);
        assert!(table.lock().unwrap().is_empty());

        let (reply_disconnect, rx_disconnect) = ReplyTo::<i64>::channel();
        let mut encoded_dc = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            WalletRemoteCodec
                .encode(
                    RemoteWalletMsg::Credit {
                        amount: 1,
                        reply: reply_disconnect,
                    },
                    &mut enc_ctx,
                    &mut encoded_dc,
                )
                .unwrap();
        }
        let drained = table.lock().unwrap().drain_all();
        assert_eq!(drained.len(), 1);
        for pending in drained {
            pending.complete(Err(AskError::Closed));
        }
        assert_eq!(rx_disconnect.await, Err(AskError::Closed));
    });
}

/// Regression test verifying `encode_frame` restores `out` cleanly on length
/// overflow without leaving partial bytes, and `insert_defer_drop` never drops
/// swept or rejected `PendingReply` objects while a table mutex is held.
#[test]
fn remote_encode_error_atomic_buffer_and_deferred_correlation_drop() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    use actor_core::{
        CorrelationId, PendingReply, RegionId, ReplyCorrelationTable, RouteEpoch, TabletId,
        TellMode, WireError, WireFrame, encode_frame,
    };

    let mut buf = vec![0xAA, 0xBB, 0xCC];
    let oversized_key = WireFrame::EntityTell {
        delivery_id: CorrelationId(1),
        mode: TellMode::Tell,
        region_id: RegionId(1),
        tablet_id: TabletId(0),
        route_epoch: RouteEpoch(1),
        entity_key: vec![7u8; 256],
        payload: vec![1u8; 16],
    };
    assert!(matches!(
        encode_frame(&oversized_key, true, 128, &mut buf),
        Err(WireError::FrameTooLarge { .. })
    ));
    assert_eq!(
        buf,
        vec![0xAA, 0xBB, 0xCC],
        "encode_frame must truncate output buffer back to start on early error"
    );

    let lock_held = Arc::new(AtomicBool::new(false));
    let dropped_outside_lock = Arc::new(AtomicBool::new(false));

    struct DropCheckPending {
        closed: bool,
        lock_held: Arc<AtomicBool>,
        dropped_outside_lock: Arc<AtomicBool>,
    }

    impl PendingReply for DropCheckPending {
        fn complete(self: Box<Self>, _result: Result<Vec<u8>, AskError>) {}

        fn is_closed(&self) -> bool {
            self.closed
        }
    }

    impl Drop for DropCheckPending {
        fn drop(&mut self) {
            assert!(
                !self.lock_held.load(Ordering::SeqCst),
                "PendingReply must never be dropped while table mutex is held"
            );
            self.dropped_outside_lock.store(true, Ordering::SeqCst);
        }
    }

    let table = Mutex::new(ReplyCorrelationTable::new(1));
    let mut swept = Vec::new();
    let mut deferred = Vec::new();
    let first_id = {
        let mut guard = table.lock().unwrap();
        lock_held.store(true, Ordering::SeqCst);
        let id = guard
            .insert_defer_drop(
                Box::new(DropCheckPending {
                    closed: true,
                    lock_held: Arc::clone(&lock_held),
                    dropped_outside_lock: Arc::clone(&dropped_outside_lock),
                }),
                &mut swept,
                &mut deferred,
            )
            .ok()
            .unwrap();
        assert!(guard.is_closed(id));
        lock_held.store(false, Ordering::SeqCst);
        id
    };
    assert!(!dropped_outside_lock.load(Ordering::SeqCst));

    let second_id = {
        let mut guard = table.lock().unwrap();
        lock_held.store(true, Ordering::SeqCst);
        let id = guard
            .insert_defer_drop(
                Box::new(DropCheckPending {
                    closed: false,
                    lock_held: Arc::clone(&lock_held),
                    dropped_outside_lock: Arc::new(AtomicBool::new(false)),
                }),
                &mut swept,
                &mut deferred,
            )
            .ok()
            .unwrap();
        assert!(!guard.is_closed(id));
        lock_held.store(false, Ordering::SeqCst);
        id
    };
    assert_eq!(swept, vec![first_id]);
    assert_eq!(deferred.len(), 1);
    drop(deferred);
    assert!(dropped_outside_lock.load(Ordering::SeqCst));
    assert!(!table.lock().unwrap().is_closed(second_id));
}

#[test]
fn phi_accrual_detector_adapts_and_detects_silence_monotonically() {
    use actor_core::{Instant, PhiAccrualConfig, PhiAccrualDetector};

    let cfg = PhiAccrualConfig {
        threshold: 8.0,
        max_sample_size: 32,
        min_std_deviation: Duration::from_millis(20),
        acceptable_heartbeat_pause: Duration::from_millis(50),
        first_heartbeat_estimate: Duration::from_millis(100),
    };
    let mut det = PhiAccrualDetector::new(cfg);

    let mut t = Instant::from_nanos(0);
    assert_eq!(det.phi(t), 0.0);
    assert!(det.is_available(t));

    for _ in 0..20 {
        t = t.saturating_add(Duration::from_millis(100));
        det.heartbeat(t);
        assert!(
            det.is_available(t),
            "healthy 100ms heartbeats must stay available (phi={})",
            det.phi(t)
        );
    }

    let slightly_late = t.saturating_add(Duration::from_millis(140));
    assert!(
        det.is_available(slightly_late),
        "brief jitter inside acceptable pause must stay available (phi={})",
        det.phi(slightly_late)
    );

    let silent_1s = t.saturating_add(Duration::from_millis(1000));
    assert!(
        !det.is_available(silent_1s),
        "1s silence after steady 100ms heartbeats must exceed threshold (phi={})",
        det.phi(silent_1s)
    );
    assert!(det.phi(t.saturating_add(Duration::from_millis(2000))) >= det.phi(silent_1s));

    let recovered = t.saturating_add(Duration::from_millis(1200));
    det.heartbeat(recovered);
    assert!(det.is_available(recovered));
}

#[test]
fn swim_membership_discovery_indirect_probe_refutation_and_monotonic_quarantine() {
    use core::net::SocketAddr;
    use actor_core::{
        ClusterEvent, DowningPolicy, Instant, MemberRecord, MemberStatus, NodeEpoch,
        PhiAccrualConfig, QuarantineTable, SwimAction, SwimConfig, SwimMembership,
    };

    let mut qt = QuarantineTable::new(4);
    assert!(qt.quarantine(NodeId(2), NodeEpoch(5)));
    assert!(qt.is_quarantined(NodeId(2), NodeEpoch(5)));
    assert!(qt.is_quarantined(NodeId(2), NodeEpoch(3)));
    assert!(!qt.is_quarantined(NodeId(2), NodeEpoch(6)));
    assert!(!qt.quarantine(NodeId(2), NodeEpoch(4)));

    let addr1: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    let addr2: SocketAddr = "127.0.0.1:7002".parse().unwrap();
    let addr3: SocketAddr = "127.0.0.1:7003".parse().unwrap();
    let addr2_new: SocketAddr = "127.0.0.1:7102".parse().unwrap();

    let cfg = SwimConfig {
        probe_interval: Duration::from_millis(200),
        direct_probe_timeout: Duration::from_millis(80),
        indirect_probe_count: 2,
        max_digest_members: 16,
        phi: PhiAccrualConfig {
            threshold: 6.0,
            max_sample_size: 16,
            min_std_deviation: Duration::from_millis(25),
            acceptable_heartbeat_pause: Duration::from_millis(40),
            first_heartbeat_estimate: Duration::from_millis(100),
        },
        downing_policy: DowningPolicy::UnreachableTimeout(Duration::from_millis(300)),
    };

    let mut n1 = SwimMembership::new(NodeId(1), NodeEpoch(1), addr1, 2, cfg);
    let t0 = Instant::from_nanos(0);

    let join_actions = n1.observe_peer(NodeId(2), NodeEpoch(1), addr2, 2, t0);
    assert!(join_actions.iter().any(|a| matches!(
        a,
        SwimAction::UpsertPeer {
            node_id: NodeId(2),
            addr
        } if *addr == addr2
    )));
    let _ = n1.observe_peer(NodeId(3), NodeEpoch(1), addr3, 2, t0);

    let suspect_me = MemberRecord {
        node_id: NodeId(1),
        node_epoch: NodeEpoch(1),
        addr: addr1,
        num_shards: 2,
        status: MemberStatus::Suspect,
        incarnation: 1,
    };
    let sender_2 = MemberRecord {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(1),
        addr: addr2,
        num_shards: 2,
        status: MemberStatus::Alive,
        incarnation: 1,
    };
    let (_, reply_digest) = n1.on_gossip_ping(
        sender_2,
        &[suspect_me],
        t0.saturating_add(Duration::from_millis(10)),
    );
    assert_eq!(
        n1.local_record().incarnation,
        2,
        "local node must refute Suspect gossip by bumping incarnation"
    );
    assert!(reply_digest.iter().any(|m| m.node_id == NodeId(1) && m.incarnation == 2));

    let a_ping = n1.tick(t0.saturating_add(Duration::from_millis(20)));
    let (probed_target, probe_seq) = a_ping
        .iter()
        .find_map(|a| match a {
            SwimAction::SendPing { target, seq, .. } => Some((*target, *seq)),
            _ => None,
        })
        .expect("tick must issue a direct SendPing");

    let a_indirect = n1.tick(t0.saturating_add(Duration::from_millis(110)));
    assert!(
        a_indirect.iter().any(|a| matches!(
            a,
            SwimAction::SendPingReq {
                target,
                seq,
                ..
            } if *target == probed_target && *seq == probe_seq
        )),
        "missed direct probe must escalate to indirect SendPingReq via sibling proxy"
    );

    let recovered_actions = n1.on_indirect_ack(
        probe_seq,
        probed_target,
        NodeEpoch(1),
        true,
        t0.saturating_add(Duration::from_millis(130)),
    );
    assert_eq!(n1.member(probed_target).unwrap().status, MemberStatus::Alive);
    assert!(recovered_actions.is_empty());

    let _ = n1.tick(t0.saturating_add(Duration::from_millis(2000)));
    assert_eq!(
        n1.member(NodeId(2)).unwrap().status,
        MemberStatus::Unreachable,
        "prolonged silence must mark peer Unreachable"
    );

    let q_actions = n1.tick(t0.saturating_add(Duration::from_millis(2400)));
    assert!(q_actions.iter().any(|a| matches!(
        a,
        SwimAction::QuarantinePeer {
            node_id: NodeId(2),
            node_epoch: NodeEpoch(1),
        }
    )));
    assert!(q_actions.iter().any(|a| matches!(
        a,
        SwimAction::EmitEvent(ClusterEvent::MemberQuarantined {
            node_id: NodeId(2),
            node_epoch: NodeEpoch(1),
        })
    )));
    assert!(n1.is_quarantined(NodeId(2), NodeEpoch(1)));

    let stale_revive = MemberRecord {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(1),
        addr: addr2,
        num_shards: 2,
        status: MemberStatus::Alive,
        incarnation: 99,
    };
    let _ = n1.on_gossip_ping(
        stale_revive,
        &[],
        t0.saturating_add(Duration::from_millis(2500)),
    );
    assert_eq!(
        n1.member(NodeId(2)).unwrap().status,
        MemberStatus::Quarantined,
        "H2-4: quarantined (NodeId, NodeEpoch) must never be resurrected"
    );

    let fresh_restart = MemberRecord {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(2),
        addr: addr2_new,
        num_shards: 2,
        status: MemberStatus::Alive,
        incarnation: 1,
    };
    let (rejoin_actions, _) = n1.on_gossip_ping(
        fresh_restart,
        &[],
        t0.saturating_add(Duration::from_millis(2600)),
    );
    assert_eq!(n1.member(NodeId(2)).unwrap().status, MemberStatus::Alive);
    assert_eq!(n1.member(NodeId(2)).unwrap().node_epoch, NodeEpoch(2));
    assert_eq!(n1.member(NodeId(2)).unwrap().addr, addr2_new);
    assert!(rejoin_actions.iter().any(|a| matches!(
        a,
        SwimAction::UpsertPeer {
            node_id: NodeId(2),
            addr
        } if *addr == addr2_new
    )));
}

#[test]
fn remote_wire_roundtrip_milestone_2_2_gossip_and_watch_frames() {
    use actor_core::{
        DEFAULT_REMOTE_MAX_FRAME_BYTES, HelloStatus, Incarnation, MAX_GOSSIP_DIGEST_MEMBERS,
        MemberRecord, MemberStatus, NodeEpoch, RegionId, RouteEpoch, TabletId, WireError,
        WireFrame, decode_frame, encode_frame,
    };

    let m_v4 = MemberRecord {
        node_id: NodeId(1),
        node_epoch: NodeEpoch(10),
        addr: "127.0.0.1:9001".parse().unwrap(),
        num_shards: 4,
        status: MemberStatus::Alive,
        incarnation: 3,
    };
    let m_v6 = MemberRecord {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(20),
        addr: "[::1]:9002".parse().unwrap(),
        num_shards: 2,
        status: MemberStatus::Quarantined,
        incarnation: 7,
    };

    let frames = vec![
        WireFrame::HelloAck {
            status: HelloStatus::Quarantined,
            node_id: NodeId(1),
            node_epoch: NodeEpoch(10),
            shard: ShardId(0),
            num_shards: 2,
            initial_credits: 0,
            max_frame_bytes: 1024,
        },
        WireFrame::GossipPing {
            seq: 42,
            sender: m_v4,
            digest: vec![m_v4, m_v6],
        },
        WireFrame::GossipAck {
            seq: 42,
            sender: m_v6,
            digest: vec![m_v4],
        },
        WireFrame::GossipPingReq {
            seq: 99,
            target_node: NodeId(3),
            target_addr: "127.0.0.1:9003".parse().unwrap(),
            requester_node: NodeId(1),
            requester_addr: "[::1]:9001".parse().unwrap(),
        },
        WireFrame::GossipPingReqAck {
            seq: 99,
            target_node: NodeId(3),
            target_epoch: NodeEpoch(5),
            ok: true,
        },
        WireFrame::WatchEntity {
            watch_id: actor_core::CorrelationId(7),
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(3),
            route_epoch: RouteEpoch(2),
            entity_key: vec![1, 2, 3, 4],
        },
        WireFrame::UnwatchEntity {
            watch_id: actor_core::CorrelationId(7),
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(3),
        },
        WireFrame::RemoteDown {
            watch_id: actor_core::CorrelationId(7),
            actor_id: ActorId::new(NodeId(2), ShardId(1), actor_core::LocalId(88)),
            incarnation: Incarnation(4),
            reason: ExitReason::NodeDown {
                node: NodeId(2),
                node_epoch: 20,
            },
        },
        WireFrame::RemoteDown {
            watch_id: actor_core::CorrelationId(8),
            actor_id: ActorId::new(NodeId(2), ShardId(1), actor_core::LocalId(89)),
            incarnation: Incarnation(1),
            reason: ExitReason::LinkedExit {
                source: ActorId::new(NodeId(2), ShardId(0), actor_core::LocalId(12)),
                reason: Box::new(ExitReason::Panicked(String::from("boom"))),
            },
        },
    ];

    for with_crc in [false, true] {
        for frame in &frames {
            assert!(frame.is_control_priority());
            assert!(!frame.consumes_credit());
            let mut buf = Vec::new();
            encode_frame(frame, with_crc, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut buf).unwrap();
            let (decoded, consumed) = decode_frame(&buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
            assert_eq!(consumed, buf.len());
            assert_eq!(&decoded, frame);
        }
    }

    let oversized_digest = WireFrame::GossipPing {
        seq: 1,
        sender: m_v4,
        digest: vec![m_v4; MAX_GOSSIP_DIGEST_MEMBERS + 1],
    };
    let mut out = Vec::new();
    assert!(matches!(
        encode_frame(&oversized_digest, true, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut out),
        Err(WireError::FrameTooLarge { .. })
    ));
    assert!(out.is_empty());

    let mut deep_reason = ExitReason::Normal;
    for _ in 0..8 {
        deep_reason = ExitReason::LinkedExit {
            source: ActorId::new(NodeId(1), ShardId(0), actor_core::LocalId(1)),
            reason: Box::new(deep_reason),
        };
    }
    let deep_down = WireFrame::RemoteDown {
        watch_id: actor_core::CorrelationId(9),
        actor_id: ActorId::new(NodeId(1), ShardId(0), actor_core::LocalId(2)),
        incarnation: Incarnation(1),
        reason: deep_reason,
    };
    let mut deep_buf = Vec::new();
    encode_frame(&deep_down, false, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut deep_buf).unwrap();
    let (decoded_deep, _) =
        decode_frame(&deep_buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
    assert!(matches!(decoded_deep, WireFrame::RemoteDown { .. }));

    let mut hostile_deep_body = Vec::new();
    hostile_deep_body.extend_from_slice(&9u64.to_le_bytes());
    hostile_deep_body.extend_from_slice(&1u32.to_le_bytes());
    hostile_deep_body.extend_from_slice(&0u16.to_le_bytes());
    hostile_deep_body.extend_from_slice(&2u64.to_le_bytes());
    hostile_deep_body.extend_from_slice(&1u32.to_le_bytes());
    hostile_deep_body.extend(std::iter::repeat_n(5u8, 6));
    hostile_deep_body.push(0);
    let mut hostile_frame = Vec::new();
    hostile_frame.push(46);
    hostile_frame.push(actor_core::WIRE_FLAG_CONTROL_PRIORITY);
    hostile_frame.extend_from_slice(&0u16.to_le_bytes());
    hostile_frame.extend_from_slice(&(hostile_deep_body.len() as u32).to_le_bytes());
    hostile_frame.extend_from_slice(&hostile_deep_body);
    assert!(matches!(
        decode_frame(&hostile_frame, DEFAULT_REMOTE_MAX_FRAME_BYTES),
        Err(WireError::InvalidEnumTag {
            field: "exit_reason_depth",
            ..
        })
    ));

    let mut seed = 0x22_CAFE_BABE_1234u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let valid_encoded: Vec<Vec<u8>> = frames
        .iter()
        .map(|f| {
            let mut b = Vec::new();
            encode_frame(f, false, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut b).unwrap();
            b
        })
        .collect();
    for iter in 0..10_000usize {
        let base = &valid_encoded[iter % valid_encoded.len()];
        let mut mutated = base.clone();
        let flips = (next_u64() % 4) as usize + 1;
        for _ in 0..flips {
            let idx = (next_u64() as usize) % mutated.len();
            mutated[idx] ^= (next_u64() & 0xFF) as u8;
        }
        let cut = (next_u64() as usize) % (mutated.len() + 1);
        let _ = decode_frame(&mutated[..cut], DEFAULT_REMOTE_MAX_FRAME_BYTES);
    }

    let manual_cfg = actor_core::SwimConfig {
        downing_policy: actor_core::DowningPolicy::Manual,
        ..Default::default()
    };
    let mut manual_swim = actor_core::SwimMembership::new(
        NodeId(1),
        NodeEpoch(1),
        "127.0.0.1:9001".parse().unwrap(),
        2,
        manual_cfg,
    );
    let t0 = actor_core::Instant::from_nanos(0);
    let _ = manual_swim.observe_peer(
        NodeId(2),
        NodeEpoch(1),
        "127.0.0.1:9002".parse().unwrap(),
        2,
        t0,
    );
    let _ = manual_swim.tick(t0.saturating_add(Duration::from_secs(300)));
    assert_eq!(
        manual_swim.member(NodeId(2)).unwrap().status,
        MemberStatus::Unreachable
    );
    assert!(!manual_swim.is_quarantined(NodeId(2), NodeEpoch(1)));
}

#[test]
fn raft_topology_election_leader_failover_partition_fencing_and_two_phase_rebalance() {
    use actor_core::{
        Instant, NodeEpoch, RaftAction, RaftConfig, RaftRole, RaftTopologyNode, RouteEpoch,
        RouteRejection, TabletId, TabletTable, TopologyCommand,
    };
    use std::collections::{BTreeMap, VecDeque};

    let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
    let initial_nodes = [(NodeId(1), 1u16), (NodeId(2), 1u16), (NodeId(3), 1u16)];
    let table = TabletTable::round_robin(6, &initial_nodes, RouteEpoch(1));
    let cfg = RaftConfig {
        election_timeout_min: Duration::from_millis(120),
        election_timeout_max: Duration::from_millis(240),
        heartbeat_interval: Duration::from_millis(30),
        max_entries_per_rpc: 16,
        snapshot_threshold: 0,
    };

    let mut t = Instant::from_nanos(0);
    let mut nodes: BTreeMap<NodeId, RaftTopologyNode> = voters
        .iter()
        .map(|&nid| {
            (
                nid,
                RaftTopologyNode::new(nid, voters.clone(), cfg, table.clone(), &initial_nodes, t),
            )
        })
        .collect();
    let mut isolated: Option<NodeId> = None;
    let mut inbox: VecDeque<(NodeId, NodeId, RaftAction)> = VecDeque::new();

    let pump = |nodes: &mut BTreeMap<NodeId, RaftTopologyNode>,
                inbox: &mut VecDeque<(NodeId, NodeId, RaftAction)>,
                isolated: Option<NodeId>,
                now: Instant| {
        let mut leaders_by_term: BTreeMap<u64, NodeId> = BTreeMap::new();
        while let Some((from, to, action)) = inbox.pop_front() {
            if isolated.is_some_and(|iso| from == iso || to == iso) {
                continue;
            }
            let target = nodes.get_mut(&to).unwrap();
            let reply = match action {
                RaftAction::SendRequestVote {
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                    ..
                } => target.on_request_vote(term, candidate_id, last_log_index, last_log_term, now),
                RaftAction::SendRequestVoteResp {
                    term, vote_granted, ..
                } => target.on_request_vote_resp(from, term, vote_granted, now),
                RaftAction::SendAppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    ..
                } => target.on_append_entries(
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    &entries,
                    leader_commit,
                    now,
                ),
                RaftAction::SendAppendEntriesResp {
                    term,
                    success,
                    match_index,
                    ..
                } => target.on_append_entries_resp(from, term, success, match_index, now),
                _ => Vec::new(),
            };
            for act in reply {
                match act {
                    RaftAction::SendRequestVote { to: dst, .. }
                    | RaftAction::SendRequestVoteResp { to: dst, .. }
                    | RaftAction::SendAppendEntries { to: dst, .. }
                    | RaftAction::SendAppendEntriesResp { to: dst, .. } => {
                        inbox.push_back((to, dst, act));
                    }
                    _ => {}
                }
            }
            for (&nid, node) in nodes.iter() {
                if node.role() == RaftRole::Leader {
                    if let Some(&prev) = leaders_by_term.get(&node.current_term()) {
                        assert_eq!(prev, nid, "at most one Raft leader per term");
                    } else {
                        leaders_by_term.insert(node.current_term(), nid);
                    }
                }
            }
        }
    };

    let step = |nodes: &mut BTreeMap<NodeId, RaftTopologyNode>,
                inbox: &mut VecDeque<(NodeId, NodeId, RaftAction)>,
                isolated: Option<NodeId>,
                now: &mut Instant,
                ticks: usize| {
        for _ in 0..ticks {
            *now = now.saturating_add(Duration::from_millis(20));
            let ids: Vec<NodeId> = nodes.keys().copied().collect();
            for nid in ids {
                let acts = nodes.get_mut(&nid).unwrap().tick(*now);
                for act in acts {
                    match act {
                        RaftAction::SendRequestVote { to: dst, .. }
                        | RaftAction::SendRequestVoteResp { to: dst, .. }
                        | RaftAction::SendAppendEntries { to: dst, .. }
                        | RaftAction::SendAppendEntriesResp { to: dst, .. } => {
                            inbox.push_back((nid, dst, act));
                        }
                        _ => {}
                    }
                }
            }
            pump(nodes, inbox, isolated, *now);
        }
    };

    step(&mut nodes, &mut inbox, isolated, &mut t, 30);
    let leader_1 = nodes
        .values()
        .find(|n| n.is_leader())
        .map(|n| n.local_node())
        .expect("3-node Raft cluster must elect a leader");

    let tab0 = TabletId(0);
    let old_owner = nodes[&leader_1].state_machine().owner(tab0).unwrap();
    let dst_node = if old_owner.node == NodeId(1) {
        NodeId(2)
    } else {
        NodeId(1)
    };

    let (begin_idx, begin_acts) = nodes
        .get_mut(&leader_1)
        .unwrap()
        .propose(
            TopologyCommand::BeginMigration {
                tablet: tab0,
                to_node: dst_node,
                to_shard: ShardId::LOCAL,
            },
            t,
        )
        .unwrap();
    assert!(
        matches!(begin_acts.first(), Some(RaftAction::PersistState)),
        "Raft leader must emit PersistState BEFORE sending outbound RPCs"
    );
    for act in begin_acts {
        if let RaftAction::SendAppendEntries { to, .. } = act {
            inbox.push_back((leader_1, to, act));
        }
    }
    pump(&mut nodes, &mut inbox, isolated, t);
    step(&mut nodes, &mut inbox, isolated, &mut t, 5);

    for node in nodes.values() {
        assert!(node.commit_index() >= begin_idx);
        let mig = node
            .state_machine()
            .migration(tab0)
            .expect("all voters must observe tablet 0 in Phase 1 draining");
        assert_eq!(mig.to_node, dst_node);
        assert_eq!(
            node.state_machine().validate_ownership(
                tab0,
                mig.drain_epoch,
                old_owner.node,
                Some(old_owner.shard)
            ),
            Err(RouteRejection::NotOwner {
                current_epoch: mig.drain_epoch,
                owner_hint: None,
            }),
            "H2-1: outgoing owner must be fenced during Phase 1 drain"
        );
        assert_eq!(
            node.state_machine()
                .validate_ownership(tab0, mig.drain_epoch, dst_node, Some(ShardId::LOCAL)),
            Err(RouteRejection::NotOwner {
                current_epoch: mig.drain_epoch,
                owner_hint: None,
            }),
            "H2-1: incoming owner must NOT activate before Phase 2 CommitMigration"
        );
    }

    let drain_epoch = nodes[&leader_1]
        .state_machine()
        .migration(tab0)
        .unwrap()
        .drain_epoch;
    let (commit_idx, commit_acts) = nodes
        .get_mut(&leader_1)
        .unwrap()
        .propose(
            TopologyCommand::CommitMigration {
                tablet: tab0,
                drain_epoch,
            },
            t,
        )
        .unwrap();
    for act in commit_acts {
        if let RaftAction::SendAppendEntries { to, .. } = act {
            inbox.push_back((leader_1, to, act));
        }
    }
    pump(&mut nodes, &mut inbox, isolated, t);
    step(&mut nodes, &mut inbox, isolated, &mut t, 5);

    for node in nodes.values() {
        assert!(node.commit_index() >= commit_idx);
        assert!(node.state_machine().migration(tab0).is_none());
        let new_owner = node.state_machine().owner(tab0).unwrap();
        assert_eq!(new_owner.node, dst_node);
        assert_eq!(new_owner.epoch, RouteEpoch(drain_epoch.as_u64() + 1));
    }

    isolated = Some(leader_1);
    let (minority_idx, minority_acts) = nodes
        .get_mut(&leader_1)
        .unwrap()
        .propose(
            TopologyCommand::RegisterNode {
                node_id: NodeId(99),
                num_shards: 1,
            },
            t,
        )
        .unwrap();
    for act in minority_acts {
        if let RaftAction::SendAppendEntries { to, .. } = act {
            inbox.push_back((leader_1, to, act));
        }
    }
    pump(&mut nodes, &mut inbox, isolated, t);
    step(&mut nodes, &mut inbox, isolated, &mut t, 35);

    assert!(
        nodes[&leader_1].commit_index() < minority_idx,
        "isolated minority leader must NEVER commit entries without quorum"
    );
    let leader_2 = nodes
        .values()
        .find(|n| n.local_node() != leader_1 && n.is_leader())
        .map(|n| n.local_node())
        .expect("majority partition must elect a new leader");

    let (_, q_acts) = nodes
        .get_mut(&leader_2)
        .unwrap()
        .propose(
            TopologyCommand::QuarantineNode {
                node_id: leader_1,
                node_epoch: NodeEpoch(1),
            },
            t,
        )
        .unwrap();
    for act in q_acts {
        if let RaftAction::SendAppendEntries { to, .. } = act {
            inbox.push_back((leader_2, to, act));
        }
    }
    pump(&mut nodes, &mut inbox, isolated, t);
    step(&mut nodes, &mut inbox, isolated, &mut t, 5);

    let plan = nodes[&leader_2].state_machine().plan_rebalance();
    assert!(
        !plan.is_empty(),
        "rebalance planner must evacuate tablets from quarantined leader"
    );
    assert!(plan.iter().all(|&(_, dst, _)| dst != leader_1));

    isolated = None;
    step(&mut nodes, &mut inbox, isolated, &mut t, 20);
    assert_eq!(
        nodes[&leader_1].role(),
        RaftRole::Follower,
        "healed former leader must step down to Follower"
    );
    assert!(
        !nodes[&leader_1]
            .state_machine()
            .nodes()
            .contains_key(&NodeId(99)),
        "uncommitted minority log entry must be overwritten by majority log"
    );
    assert_eq!(
        nodes[&leader_1].state_machine().table().topology_epoch(),
        nodes[&leader_2].state_machine().table().topology_epoch()
    );

    let mut follower = RaftTopologyNode::from_persistent(
        NodeId(2),
        voters.clone(),
        cfg,
        table,
        &initial_nodes,
        actor_core::RaftPersistentState {
            current_term: 1,
            voted_for: Some(NodeId(1)),
            snapshot: None,
            log: vec![
                actor_core::RaftLogEntry {
                    term: 1,
                    index: 1,
                    command: TopologyCommand::Noop,
                },
                actor_core::RaftLogEntry {
                    term: 1,
                    index: 2,
                    command: TopologyCommand::RegisterNode {
                        node_id: NodeId(77),
                        num_shards: 1,
                    },
                },
            ],
        },
        t,
    );
    let _ = follower.on_append_entries(2, NodeId(1), 1, 1, &[], 5, t);
    assert_eq!(
        follower.commit_index(),
        1,
        "Raft 5.3 rule 5: follower must cap commit_index at verified match_index, never committing an unverified stale suffix"
    );
    assert!(
        !follower.state_machine().nodes().contains_key(&NodeId(77)),
        "stale uncommitted suffix entry must never be applied by an earlier-prefix heartbeat"
    );
}

#[test]
fn raft_state_persistence_wire_frames_hostile_fuzz_and_gossip_ring_ap_mode() {
    use actor_core::{
        ClusterEvent, CorrelationId, DEFAULT_REMOTE_MAX_FRAME_BYTES, GossipRingTopology,
        MAX_RAFT_ENTRIES_PER_FRAME, MemberRecord, MemberStatus, NodeEpoch, RaftLogEntry,
        RaftPersistentState, RouteEpoch, TabletId, TopologyCommand, WireError, WireFrame,
        decode_frame, decode_raft_state, encode_frame, encode_raft_state,
    };

    let entries = vec![
        RaftLogEntry {
            term: 1,
            index: 1,
            command: TopologyCommand::Noop,
        },
        RaftLogEntry {
            term: 1,
            index: 2,
            command: TopologyCommand::RegisterNode {
                node_id: NodeId(3),
                num_shards: 2,
            },
        },
        RaftLogEntry {
            term: 2,
            index: 3,
            command: TopologyCommand::QuarantineNode {
                node_id: NodeId(2),
                node_epoch: NodeEpoch(5),
            },
        },
        RaftLogEntry {
            term: 2,
            index: 4,
            command: TopologyCommand::BeginMigration {
                tablet: TabletId(3),
                to_node: NodeId(3),
                to_shard: ShardId(1),
            },
        },
        RaftLogEntry {
            term: 2,
            index: 5,
            command: TopologyCommand::CommitMigration {
                tablet: TabletId(3),
                drain_epoch: RouteEpoch(4),
            },
        },
        RaftLogEntry {
            term: 2,
            index: 6,
            command: TopologyCommand::AbortMigration {
                tablet: TabletId(4),
                drain_epoch: RouteEpoch(6),
            },
        },
    ];

    let persisted = RaftPersistentState {
        current_term: 2,
        voted_for: Some(NodeId(1)),
        snapshot: None,
        log: entries.clone(),
    };
    let mut state_bytes = Vec::new();
    encode_raft_state(&persisted, &mut state_bytes).unwrap();
    assert_eq!(decode_raft_state(&state_bytes).unwrap(), persisted);

    let mut corrupted_state = state_bytes.clone();
    corrupted_state[15] ^= 0xAA;
    assert!(matches!(
        decode_raft_state(&corrupted_state),
        Err(WireError::CrcMismatch { .. })
    ));

    let frames = vec![
        WireFrame::RaftRequestVote {
            term: 3,
            candidate_id: NodeId(1),
            last_log_index: 6,
            last_log_term: 2,
        },
        WireFrame::RaftRequestVoteResp {
            term: 3,
            voter_id: NodeId(2),
            vote_granted: true,
        },
        WireFrame::RaftAppendEntries {
            term: 3,
            leader_id: NodeId(1),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: entries.clone(),
            leader_commit: 6,
        },
        WireFrame::RaftAppendEntriesResp {
            term: 3,
            follower_id: NodeId(2),
            success: true,
            match_index: 6,
        },
        WireFrame::RaftPropose {
            corr_id: CorrelationId(42),
            command: TopologyCommand::BeginMigration {
                tablet: TabletId(1),
                to_node: NodeId(2),
                to_shard: ShardId(0),
            },
        },
        WireFrame::RaftProposeResp {
            corr_id: CorrelationId(42),
            accepted: true,
            leader_hint: Some(NodeId(1)),
            committed_index: 7,
        },
    ];

    for with_crc in [false, true] {
        for frame in &frames {
            assert!(frame.is_control_priority());
            assert!(!frame.consumes_credit());
            let mut buf = Vec::new();
            encode_frame(frame, with_crc, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut buf).unwrap();
            let (decoded, consumed) = decode_frame(&buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
            assert_eq!(consumed, buf.len());
            assert_eq!(&decoded, frame);
        }
    }

    let oversized = WireFrame::RaftAppendEntries {
        term: 1,
        leader_id: NodeId(1),
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![entries[0]; MAX_RAFT_ENTRIES_PER_FRAME + 1],
        leader_commit: 0,
    };
    let mut out = Vec::new();
    assert!(matches!(
        encode_frame(&oversized, true, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut out),
        Err(WireError::FrameTooLarge { .. })
    ));
    assert!(out.is_empty());

    let mut seed = 0x23_BEEF_CAFE_0001u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let valid_encoded: Vec<Vec<u8>> = frames
        .iter()
        .map(|f| {
            let mut b = Vec::new();
            encode_frame(f, false, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut b).unwrap();
            b
        })
        .collect();
    for iter in 0..10_000usize {
        if iter % 4 == 0 {
            let mut mutated = state_bytes.clone();
            let idx = (next_u64() as usize) % mutated.len();
            mutated[idx] ^= (next_u64() & 0xFF) as u8;
            let cut = (next_u64() as usize) % (mutated.len() + 1);
            let _ = decode_raft_state(&mutated[..cut]);
        } else {
            let base = &valid_encoded[iter % valid_encoded.len()];
            let mut mutated = base.clone();
            let idx = (next_u64() as usize) % mutated.len();
            mutated[idx] ^= (next_u64() & 0xFF) as u8;
            let cut = (next_u64() as usize) % (mutated.len() + 1);
            let _ = decode_frame(&mutated[..cut], DEFAULT_REMOTE_MAX_FRAME_BYTES);
        }
    }

    let mut ring = GossipRingTopology::new(NodeId(1), 2, 8, &[]);
    assert_eq!(ring.table().topology_epoch(), RouteEpoch(1));
    assert_eq!(ring.table().local_tablets(NodeId(1)).len(), 8);

    let rec2 = MemberRecord {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(1),
        addr: "127.0.0.1:9002".parse().unwrap(),
        num_shards: 2,
        status: MemberStatus::Alive,
        incarnation: 1,
    };
    assert!(ring.on_cluster_event(&ClusterEvent::MemberJoined(rec2)));
    assert_eq!(ring.table().topology_epoch(), RouteEpoch(2));
    assert_eq!(ring.table().local_tablets(NodeId(1)).len(), 4);
    assert_eq!(ring.table().local_tablets(NodeId(2)).len(), 4);

    assert!(ring.on_cluster_event(&ClusterEvent::MemberUnreachable {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(1),
    }));
    assert_eq!(ring.table().topology_epoch(), RouteEpoch(3));
    assert_eq!(ring.table().local_tablets(NodeId(1)).len(), 8);

    assert!(ring.on_cluster_event(&ClusterEvent::MemberReachable {
        node_id: NodeId(2),
        node_epoch: NodeEpoch(1),
    }));
    assert_eq!(ring.table().topology_epoch(), RouteEpoch(4));
    assert_eq!(ring.active_nodes().get(&NodeId(2)), Some(&2));
    assert_eq!(ring.table().local_tablets(NodeId(2)).len(), 4);
}

#[test]
fn raft_log_compaction_install_snapshot_and_dynamic_voter_reconfiguration() {
    use actor_core::{
        DEFAULT_REMOTE_MAX_FRAME_BYTES, Instant, RaftAction, RaftConfig, RaftPersistentState,
        RaftRole, RaftTopologyNode, RouteEpoch, TabletId, TabletTable, TopologyCommand, WireFrame,
        decode_frame, decode_raft_state, encode_frame, encode_raft_state,
    };
    use std::collections::{BTreeMap, VecDeque};

    let initial_voters = vec![NodeId(1), NodeId(2), NodeId(3)];
    let initial_nodes = [(NodeId(1), 1u16), (NodeId(2), 1u16), (NodeId(3), 1u16)];
    let table = TabletTable::round_robin(6, &initial_nodes, RouteEpoch(1));
    let cfg = RaftConfig {
        election_timeout_min: Duration::from_millis(100),
        election_timeout_max: Duration::from_millis(200),
        heartbeat_interval: Duration::from_millis(25),
        max_entries_per_rpc: 8,
        snapshot_threshold: 4,
    };

    let mut t = Instant::from_nanos(0);
    let mut nodes: BTreeMap<NodeId, RaftTopologyNode> = initial_voters
        .iter()
        .map(|&nid| {
            (
                nid,
                RaftTopologyNode::new(
                    nid,
                    initial_voters.clone(),
                    cfg,
                    table.clone(),
                    &initial_nodes,
                    t,
                ),
            )
        })
        .collect();
    let mut inbox: VecDeque<(NodeId, NodeId, RaftAction)> = VecDeque::new();

    let pump = |nodes: &mut BTreeMap<NodeId, RaftTopologyNode>,
                inbox: &mut VecDeque<(NodeId, NodeId, RaftAction)>,
                now: Instant| {
        while let Some((from, to, action)) = inbox.pop_front() {
            let Some(target) = nodes.get_mut(&to) else {
                continue;
            };
            let reply = match action {
                RaftAction::SendRequestVote {
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                    ..
                } => target.on_request_vote(term, candidate_id, last_log_index, last_log_term, now),
                RaftAction::SendRequestVoteResp {
                    term, vote_granted, ..
                } => target.on_request_vote_resp(from, term, vote_granted, now),
                RaftAction::SendAppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    ..
                } => target.on_append_entries(
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    &entries,
                    leader_commit,
                    now,
                ),
                RaftAction::SendAppendEntriesResp {
                    term,
                    success,
                    match_index,
                    ..
                } => target.on_append_entries_resp(from, term, success, match_index, now),
                RaftAction::SendInstallSnapshot {
                    term,
                    leader_id,
                    snapshot,
                    ..
                } => target.on_install_snapshot(term, leader_id, snapshot, now),
                RaftAction::SendInstallSnapshotResp {
                    term,
                    success,
                    match_index,
                    ..
                } => target.on_install_snapshot_resp(from, term, success, match_index, now),
                _ => Vec::new(),
            };
            for act in reply {
                match act {
                    RaftAction::SendRequestVote { to: dst, .. }
                    | RaftAction::SendRequestVoteResp { to: dst, .. }
                    | RaftAction::SendAppendEntries { to: dst, .. }
                    | RaftAction::SendAppendEntriesResp { to: dst, .. }
                    | RaftAction::SendInstallSnapshot { to: dst, .. }
                    | RaftAction::SendInstallSnapshotResp { to: dst, .. } => {
                        inbox.push_back((to, dst, act));
                    }
                    _ => {}
                }
            }
        }
    };

    let step = |nodes: &mut BTreeMap<NodeId, RaftTopologyNode>,
                inbox: &mut VecDeque<(NodeId, NodeId, RaftAction)>,
                now: &mut Instant,
                ticks: usize| {
        for _ in 0..ticks {
            *now = now.saturating_add(Duration::from_millis(20));
            let ids: Vec<NodeId> = nodes.keys().copied().collect();
            for nid in ids {
                let acts = nodes.get_mut(&nid).unwrap().tick(*now);
                for act in acts {
                    match act {
                        RaftAction::SendRequestVote { to: dst, .. }
                        | RaftAction::SendRequestVoteResp { to: dst, .. }
                        | RaftAction::SendAppendEntries { to: dst, .. }
                        | RaftAction::SendAppendEntriesResp { to: dst, .. }
                        | RaftAction::SendInstallSnapshot { to: dst, .. }
                        | RaftAction::SendInstallSnapshotResp { to: dst, .. } => {
                            inbox.push_back((nid, dst, act));
                        }
                        _ => {}
                    }
                }
            }
            pump(nodes, inbox, *now);
        }
    };

    step(&mut nodes, &mut inbox, &mut t, 25);
    let leader = nodes
        .values()
        .find(|n| n.is_leader())
        .map(|n| n.local_node())
        .expect("leader elected");

    for extra_id in 10u32..16 {
        let (_, acts) = nodes
            .get_mut(&leader)
            .unwrap()
            .propose(
                TopologyCommand::RegisterNode {
                    node_id: NodeId(extra_id),
                    num_shards: 1,
                },
                t,
            )
            .unwrap();
        for act in acts {
            if let RaftAction::SendAppendEntries { to, .. }
            | RaftAction::SendInstallSnapshot { to, .. } = act
            {
                inbox.push_back((leader, to, act));
            }
        }
        pump(&mut nodes, &mut inbox, t);
    }
    step(&mut nodes, &mut inbox, &mut t, 4);

    assert!(
        nodes[&leader].snapshot_index() >= 4,
        "snapshot_threshold=4 must automatically compact applied log prefix"
    );
    assert!(
        nodes[&leader].log_len() < 4,
        "compacted log tail must stay bounded below snapshot_threshold"
    );

    let persisted_with_snap: RaftPersistentState = nodes[&leader].persistent_state();
    assert!(persisted_with_snap.snapshot.is_some());
    let mut snap_bytes = Vec::new();
    encode_raft_state(&persisted_with_snap, &mut snap_bytes).unwrap();
    assert_eq!(decode_raft_state(&snap_bytes).unwrap(), persisted_with_snap);

    let snap_frame = WireFrame::RaftInstallSnapshot {
        term: nodes[&leader].current_term(),
        leader_id: leader,
        snapshot: persisted_with_snap.snapshot.clone().unwrap(),
    };
    let snap_resp = WireFrame::RaftInstallSnapshotResp {
        term: nodes[&leader].current_term(),
        follower_id: NodeId(4),
        success: true,
        match_index: nodes[&leader].snapshot_index(),
    };
    for frame in [&snap_frame, &snap_resp] {
        assert!(frame.is_control_priority());
        assert!(!frame.consumes_credit());
        let mut buf = Vec::new();
        encode_frame(frame, true, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut buf).unwrap();
        let (dec, consumed) = decode_frame(&buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
        assert_eq!(consumed, buf.len());
        assert_eq!(&dec, frame);
    }

    let mut fuzz_seed = 0x24_FACE_B00C_9999u64;
    let mut next_fuzz = || {
        fuzz_seed ^= fuzz_seed << 13;
        fuzz_seed ^= fuzz_seed >> 7;
        fuzz_seed ^= fuzz_seed << 17;
        fuzz_seed
    };
    let mut snap_frame_bytes = Vec::new();
    encode_frame(
        &snap_frame,
        false,
        DEFAULT_REMOTE_MAX_FRAME_BYTES,
        &mut snap_frame_bytes,
    )
    .unwrap();
    for iter in 0..4_000usize {
        if iter % 2 == 0 {
            let mut mutated = snap_bytes.clone();
            let idx = (next_fuzz() as usize) % mutated.len();
            mutated[idx] ^= (next_fuzz() & 0xFF) as u8;
            let cut = (next_fuzz() as usize) % (mutated.len() + 1);
            let _ = decode_raft_state(&mutated[..cut]);
        } else {
            let mut mutated = snap_frame_bytes.clone();
            let idx = (next_fuzz() as usize) % mutated.len();
            mutated[idx] ^= (next_fuzz() & 0xFF) as u8;
            let cut = (next_fuzz() as usize) % (mutated.len() + 1);
            let _ = decode_frame(&mutated[..cut], DEFAULT_REMOTE_MAX_FRAME_BYTES);
        }
    }

    nodes.insert(
        NodeId(4),
        RaftTopologyNode::new(
            NodeId(4),
            initial_voters.clone(),
            cfg,
            table.clone(),
            &initial_nodes,
            t,
        ),
    );

    let (_, add_acts) = nodes
        .get_mut(&leader)
        .unwrap()
        .propose(TopologyCommand::AddVoter { node_id: NodeId(4) }, t)
        .unwrap();
    assert!(
        nodes
            .get_mut(&leader)
            .unwrap()
            .propose(TopologyCommand::AddVoter { node_id: NodeId(5) }, t)
            .is_err(),
        "Ongaro 4.1: leader must reject a second concurrent voter config change while first is uncommitted"
    );
    for act in add_acts {
        if let RaftAction::SendAppendEntries { to, .. }
        | RaftAction::SendInstallSnapshot { to, .. } = act
        {
            inbox.push_back((leader, to, act));
        }
    }
    pump(&mut nodes, &mut inbox, t);
    step(&mut nodes, &mut inbox, &mut t, 8);

    assert_eq!(
        nodes[&NodeId(4)].voters(),
        &[NodeId(1), NodeId(2), NodeId(3), NodeId(4)],
        "newly added Node 4 must catch up via InstallSnapshot + AddVoter"
    );
    assert!(
        nodes[&NodeId(4)]
            .state_machine()
            .nodes()
            .contains_key(&NodeId(15)),
        "Node 4 must receive compacted state via InstallSnapshot"
    );
    assert_eq!(
        nodes[&NodeId(4)].state_machine().owner(TabletId(0)),
        nodes[&leader].state_machine().owner(TabletId(0))
    );

    let (_, rm_acts) = nodes
        .get_mut(&leader)
        .unwrap()
        .propose(TopologyCommand::RemoveVoter { node_id: leader }, t)
        .unwrap();
    for act in rm_acts {
        if let RaftAction::SendAppendEntries { to, .. }
        | RaftAction::SendInstallSnapshot { to, .. } = act
        {
            inbox.push_back((leader, to, act));
        }
    }
    pump(&mut nodes, &mut inbox, t);
    step(&mut nodes, &mut inbox, &mut t, 20);

    assert_eq!(
        nodes[&leader].role(),
        RaftRole::Follower,
        "Raft 4.2.2: leader removed via RemoveVoter must step down after commit"
    );
    let new_leader = nodes
        .values()
        .find(|n| n.local_node() != leader && n.is_leader())
        .map(|n| n.local_node())
        .expect("remaining 3 voters must elect a new leader");
    assert_eq!(nodes[&new_leader].voters().len(), 3);
    assert!(!nodes[&new_leader].voters().contains(&leader));
}

#[test]
fn tablet_state_batch_chunk_packing_wire_frames_and_hostile_fuzz() {
    use actor_core::{
        CorrelationId, DEFAULT_REMOTE_MAX_FRAME_BYTES, RegionId, RouteEpoch, TabletId,
        TabletSnapshotTransfer, TabletWalEntityTransfer, TabletWalEventTransfer, WireError,
        WireFrame, decode_frame, decode_tablet_state_batch, encode_frame,
        pack_tablet_state_batches,
    };

    assert!(pack_tablet_state_batches(Vec::new(), Vec::new(), 256).unwrap().is_empty());

    let snapshots = vec![
        TabletSnapshotTransfer {
            persistence_id: String::from("wallet-1"),
            seq_nr: 5,
            timestamp_ns: 1_000,
            payload: vec![0xAA; 24],
        },
        TabletSnapshotTransfer {
            persistence_id: String::from("wallet-2"),
            seq_nr: 9,
            timestamp_ns: 2_000,
            payload: vec![0xBB; 32],
        },
    ];
    let wal_entities = vec![
        TabletWalEntityTransfer {
            persistence_id: String::from("wallet-1"),
            deleted_to: 5,
            events: (6u64..=15)
                .map(|seq| TabletWalEventTransfer {
                    seq_nr: seq,
                    timestamp_ns: seq * 100,
                    payload: vec![seq as u8; 16],
                })
                .collect(),
        },
        TabletWalEntityTransfer {
            persistence_id: String::from("wallet-2"),
            deleted_to: 9,
            events: Vec::new(),
        },
    ];

    let chunks = pack_tablet_state_batches(snapshots.clone(), wal_entities.clone(), 128).unwrap();
    assert!(
        chunks.len() >= 3,
        "tight max_chunk_bytes=128 must split multi-event entity across multiple bounded chunks"
    );
    let mut recovered_snaps = Vec::new();
    let mut recovered_w1_deleted = 0u64;
    let mut recovered_w1_events = Vec::new();
    let mut recovered_w2_deleted = 0u64;
    for (idx, chunk) in chunks.iter().enumerate() {
        assert!(chunk.len() <= 128);
        let frame = WireFrame::TabletStateChunk {
            transfer_id: CorrelationId(77),
            region_id: RegionId::from_name("wallets"),
            tablet_id: TabletId(3),
            target_shard: ShardId(1),
            drain_epoch: RouteEpoch(12),
            chunk_seq: idx as u32,
            is_last: idx + 1 == chunks.len(),
            payload: chunk.clone(),
        };
        let mut wire_buf = Vec::new();
        encode_frame(&frame, true, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut wire_buf).unwrap();
        let (decoded_frame, consumed) =
            decode_frame(&wire_buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
        assert_eq!(consumed, wire_buf.len());
        assert_eq!(decoded_frame, frame);

        let batch = decode_tablet_state_batch(chunk).unwrap();
        recovered_snaps.extend(batch.snapshots);
        for ent in batch.wal_entities {
            if ent.persistence_id == "wallet-1" {
                recovered_w1_deleted = recovered_w1_deleted.max(ent.deleted_to);
                recovered_w1_events.extend(ent.events);
            } else if ent.persistence_id == "wallet-2" {
                recovered_w2_deleted = recovered_w2_deleted.max(ent.deleted_to);
            }
        }
    }
    assert_eq!(recovered_snaps, snapshots);
    assert_eq!(recovered_w1_deleted, 5);
    assert_eq!(recovered_w1_events, wal_entities[0].events);
    assert_eq!(recovered_w2_deleted, 9);

    let ack = WireFrame::TabletStateAck {
        transfer_id: CorrelationId(77),
        chunk_seq: 2,
        ok: true,
    };
    let mut ack_buf = Vec::new();
    encode_frame(&ack, true, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut ack_buf).unwrap();
    let (dec_ack, _) = decode_frame(&ack_buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
    assert_eq!(dec_ack, ack);

    assert!(matches!(
        pack_tablet_state_batches(snapshots, Vec::new(), 32),
        Err(WireError::FrameTooLarge { .. })
    ));

    let mut seed = 0x25_DEAD_BEEF_4242u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for iter in 0..5_000usize {
        let base = &chunks[iter % chunks.len()];
        let mut mutated = base.clone();
        let idx = (next_u64() as usize) % mutated.len();
        mutated[idx] ^= (next_u64() & 0xFF) as u8;
        let cut = (next_u64() as usize) % (mutated.len() + 1);
        let _ = decode_tablet_state_batch(&mutated[..cut]);
    }
}

#[test]
fn remote_wire_roundtrip_milestone_2_6_direct_link_service_and_pubsub_frames() {
    use actor_core::{
        CorrelationId, DEFAULT_REMOTE_MAX_FRAME_BYTES, LocalId, MAX_SERVICE_SYNC_ENTRIES,
        NodeEpoch, WireError, WireFrame, decode_frame, encode_frame,
    };

    let a1 = ActorId::new(NodeId(1), ShardId(0), LocalId(11));
    let a2 = ActorId::new(NodeId(2), ShardId(1), LocalId(22));
    let frames = vec![
        WireFrame::LinkActor {
            link_id: CorrelationId(101),
            initiator: a1,
            target: a2,
        },
        WireFrame::UnlinkActor {
            link_id: CorrelationId(101),
            initiator: a1,
            target: a2,
        },
        WireFrame::RemoteExit {
            link_id: CorrelationId(101),
            source: a2,
            target: a1,
            reason: ExitReason::NodeDown {
                node: NodeId(2),
                node_epoch: 7,
            },
        },
        WireFrame::WatchActor {
            watch_id: CorrelationId(202),
            target: a2,
        },
        WireFrame::UnwatchActor {
            watch_id: CorrelationId(202),
            target: a2,
        },
        WireFrame::ServiceSync {
            node_id: NodeId(2),
            node_epoch: NodeEpoch(7),
            revision: 42,
            entries: vec![(String::from("auth"), a2), (String::from("billing"), a1)],
        },
        WireFrame::TopicPublish {
            topic: String::from("orders.created"),
            payload: vec![1, 2, 3, 4, 5],
        },
    ];

    for with_crc in [false, true] {
        for frame in &frames {
            assert!(frame.is_control_priority());
            assert!(!frame.consumes_credit());
            let mut buf = Vec::new();
            encode_frame(frame, with_crc, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut buf).unwrap();
            let (decoded, consumed) = decode_frame(&buf, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
            assert_eq!(consumed, buf.len());
            assert_eq!(&decoded, frame);
        }
    }

    let oversized_sync = WireFrame::ServiceSync {
        node_id: NodeId(1),
        node_epoch: NodeEpoch(1),
        revision: 1,
        entries: (0..=MAX_SERVICE_SYNC_ENTRIES)
            .map(|i| (format!("svc-{i}"), a1))
            .collect(),
    };
    let mut out = Vec::new();
    assert!(matches!(
        encode_frame(
            &oversized_sync,
            true,
            DEFAULT_REMOTE_MAX_FRAME_BYTES,
            &mut out
        ),
        Err(WireError::FrameTooLarge { .. })
    ));
    assert!(out.is_empty());

    let mut seed = 0x26_CAFE_1234_5678u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let encoded: Vec<Vec<u8>> = frames
        .iter()
        .map(|f| {
            let mut b = Vec::new();
            encode_frame(f, false, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut b).unwrap();
            b
        })
        .collect();
    for iter in 0..8_000usize {
        let base = &encoded[iter % encoded.len()];
        let mut mutated = base.clone();
        let idx = (next_u64() as usize) % mutated.len();
        mutated[idx] ^= (next_u64() & 0xFF) as u8;
        let cut = (next_u64() as usize) % (mutated.len() + 1);
        let _ = decode_frame(&mutated[..cut], DEFAULT_REMOTE_MAX_FRAME_BYTES);
    }
}

#[test]
fn fsm_gen_statem_transitions_state_timeouts_auto_unstash_and_on_enter() {
    use actor_core::{
        FsmAdapter, FsmConfig, FsmContext, FsmEffect, FsmEnterEffect, StateMachineActor,
    };

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ConnState {
        Idle,
        Connecting,
        Active,
        TimedOut,
    }

    #[derive(Debug)]
    enum ConnMsg {
        Connect,
        Connected,
        SendData(u32),
        ConnectTimeout,
        IdleTimeout,
        Heartbeat,
        Crash,
        StopNow,
        Snapshot(LocalReplyTo<(ConnState, Vec<u32>, u32)>),
    }

    #[derive(Default)]
    struct Trace {
        enters: Vec<(Option<ConnState>, ConnState)>,
        overflowed: Vec<u32>,
        stopped: Vec<ExitReason>,
        then_fired: u32,
    }

    struct ConnFsm {
        trace: Rc<RefCell<Trace>>,
    }

    struct ConnData {
        delivered: Vec<u32>,
        reenters: u32,
    }

    impl StateMachineActor for ConnFsm {
        type State = ConnState;
        type Data = ConnData;
        type Msg = ConnMsg;
        type Error = &'static str;

        fn initial(&mut self) -> (ConnState, ConnData) {
            (
                ConnState::Idle,
                ConnData {
                    delivered: Vec::new(),
                    reenters: 0,
                },
            )
        }

        fn on_enter(
            &mut self,
            previous: Option<&ConnState>,
            current: &ConnState,
            data: &mut ConnData,
            _ctx: &mut FsmContext<'_, Self>,
        ) -> FsmEnterEffect<Self> {
            self.trace.borrow_mut().enters.push((previous.copied(), *current));
            match current {
                ConnState::Connecting => {
                    FsmEnterEffect::with_state_timeout(Duration::from_millis(50), ConnMsg::ConnectTimeout)
                }
                ConnState::Active => {
                    if previous == Some(&ConnState::Active) {
                        data.reenters += 1;
                    }
                    FsmEnterEffect::with_state_timeout(Duration::from_millis(80), ConnMsg::IdleTimeout)
                }
                ConnState::Idle | ConnState::TimedOut => FsmEnterEffect::none(),
            }
        }

        fn handle(
            &mut self,
            state: &ConnState,
            data: &mut ConnData,
            msg: ConnMsg,
            _ctx: &mut FsmContext<'_, Self>,
        ) -> FsmEffect<Self> {
            match (state, msg) {
                (ConnState::Idle, ConnMsg::Connect) => {
                    let trace = Rc::clone(&self.trace);
                    FsmEffect::transition(ConnState::Connecting).then(move |s, _| {
                        assert_eq!(*s, ConnState::Connecting);
                        trace.borrow_mut().then_fired += 1;
                    })
                }
                (ConnState::Connecting, ConnMsg::SendData(v)) => FsmEffect::stash(ConnMsg::SendData(v)),
                (ConnState::Connecting, ConnMsg::Connected) => FsmEffect::transition(ConnState::Active),
                (ConnState::Connecting, ConnMsg::ConnectTimeout) => {
                    FsmEffect::transition(ConnState::TimedOut)
                }
                (ConnState::Active, ConnMsg::SendData(v)) => {
                    data.delivered.push(v);
                    FsmEffect::stay()
                }
                (ConnState::Active, ConnMsg::Heartbeat) => FsmEffect::repeat_state(),
                (ConnState::Active, ConnMsg::IdleTimeout) => {
                    FsmEffect::transition(ConnState::TimedOut)
                }
                (_, ConnMsg::Crash) => FsmEffect::fail("simulated fsm crash"),
                (_, ConnMsg::StopNow) => FsmEffect::stop(),
                (_, ConnMsg::Snapshot(reply)) => {
                    let _ = reply.send((*state, data.delivered.clone(), data.reenters));
                    FsmEffect::stay()
                }
                (_, _) => FsmEffect::stay(),
            }
        }

        fn on_stash_overflow(
            &mut self,
            _state: &ConnState,
            _data: &mut ConnData,
            msg: ConnMsg,
            _ctx: &mut FsmContext<'_, Self>,
        ) -> Result<(), &'static str> {
            if let ConnMsg::SendData(v) = msg {
                self.trace.borrow_mut().overflowed.push(v);
            }
            Ok(())
        }

        fn on_stop(
            &mut self,
            _state: &ConnState,
            _data: &mut ConnData,
            reason: &ExitReason,
            _ctx: &mut FsmContext<'_, Self>,
        ) {
            self.trace.borrow_mut().stopped.push(reason.clone());
        }
    }

    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let trace = Rc::new(RefCell::new(Trace::default()));

    let config = ActorConfig::default()
        .with_mailbox(MailboxConfig::default().with_stash_capacity(2))
        .with_supervision(SupervisionStrategy::Restart(RestartPolicy::new(
            2,
            Duration::from_secs(10),
        )));

    let trace_clone = Rc::clone(&trace);
    let fsm_ref = spawn_local_actor(&sim, &id_gen, config, move || {
        FsmAdapter::with_config(
            ConnFsm {
                trace: Rc::clone(&trace_clone),
            },
            FsmConfig::default(),
        )
    });

    sim.run_until_idle();
    assert_eq!(trace.borrow().enters, vec![(None, ConnState::Idle)]);

    fsm_ref.try_tell(ConnMsg::Connect).unwrap();
    fsm_ref.try_tell(ConnMsg::SendData(1)).unwrap();
    fsm_ref.try_tell(ConnMsg::SendData(2)).unwrap();
    fsm_ref.try_tell(ConnMsg::SendData(3)).unwrap();
    sim.run_until_idle();
    assert_eq!(trace.borrow().overflowed, vec![3]);
    assert_eq!(trace.borrow().then_fired, 1);

    sim.advance(Duration::from_millis(30));
    fsm_ref.try_tell(ConnMsg::Connected).unwrap();
    fsm_ref.try_tell(ConnMsg::SendData(4)).unwrap();
    sim.run_until_idle();

    sim.advance(Duration::from_millis(40));
    sim.run_until_idle();
    let snap_box = Rc::new(RefCell::new(None));
    let snap_out = Rc::clone(&snap_box);
    let f = fsm_ref.clone();
    sim.spawn_local(async move {
        *snap_out.borrow_mut() = Some(f.ask(ConnMsg::Snapshot).await.unwrap());
    });
    sim.run_until_idle();
    assert_eq!(
        snap_box.borrow().as_ref().unwrap(),
        &(ConnState::Active, vec![1, 2, 4], 0),
        "ConnectTimeout must have been auto-cancelled on transition to Active and stashed msgs replayed FIFO"
    );

    sim.advance(Duration::from_millis(20));
    sim.run_until_idle();
    fsm_ref.try_tell(ConnMsg::Heartbeat).unwrap();
    sim.run_until_idle();

    sim.advance(Duration::from_millis(50));
    sim.run_until_idle();
    let snap_box2 = Rc::new(RefCell::new(None));
    let snap_out2 = Rc::clone(&snap_box2);
    let f2 = fsm_ref.clone();
    sim.spawn_local(async move {
        *snap_out2.borrow_mut() = Some(f2.ask(ConnMsg::Snapshot).await.unwrap());
    });
    sim.run_until_idle();
    assert_eq!(
        snap_box2.borrow().as_ref().unwrap(),
        &(ConnState::Active, vec![1, 2, 4], 1),
        "repeat_state must reset IdleTimeout and re-invoke on_enter"
    );

    sim.advance(Duration::from_millis(40));
    sim.run_until_idle();
    let snap_box3 = Rc::new(RefCell::new(None));
    let snap_out3 = Rc::clone(&snap_box3);
    let f3 = fsm_ref.clone();
    sim.spawn_local(async move {
        *snap_out3.borrow_mut() = Some(f3.ask(ConnMsg::Snapshot).await.unwrap());
    });
    sim.run_until_idle();
    assert_eq!(
        snap_box3.borrow().as_ref().unwrap().0,
        ConnState::TimedOut,
        "IdleTimeout must fire after full 80ms elapsed since repeat_state"
    );

    fsm_ref.try_tell(ConnMsg::Crash).unwrap();
    sim.run_until_idle();
    let snap_box4 = Rc::new(RefCell::new(None));
    let snap_out4 = Rc::clone(&snap_box4);
    let f4 = fsm_ref.clone();
    sim.spawn_local(async move {
        *snap_out4.borrow_mut() = Some(f4.ask(ConnMsg::Snapshot).await.unwrap());
    });
    sim.run_until_idle();
    assert_eq!(
        snap_box4.borrow().as_ref().unwrap(),
        &(ConnState::Idle, Vec::new(), 0),
        "supervised restart must reset FSM back to initial() and invoke on_enter(None, Idle)"
    );

    fsm_ref.try_tell(ConnMsg::StopNow).unwrap();
    sim.run_until_idle();
    assert_eq!(
        trace.borrow().stopped.last(),
        Some(&ExitReason::Normal),
        "FsmEffect::stop must trigger on_stop(ExitReason::Normal)"
    );
}

#[test]
fn wal_tagged_events_offset_file_fuzz_and_projection_crash_recovery() {
    use actor_core::{
        InMemoryOffsetStore, ProjectionConfig, ProjectionError, ProjectionHandler,
        ProjectionOffset, ProjectionRunner, TaggedEventEnvelope, WalRecordKind, decode_offset_file,
        encode_offset_file, encode_tagged_event_frame, offset_filename_stem,
    };

    let mut seg = encode_segment_header().to_vec();
    let tags = ["orders", "billing", "orders"];
    let frame_len = encode_tagged_event_frame(
        "order:42",
        1,
        123_456,
        &tags,
        b"payload-bytes",
        DEFAULT_MAX_FRAME_BYTES,
        &mut seg,
    )
    .unwrap();
    assert!(frame_len > 0);
    let scan = scan_segment(&seg, DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict).unwrap();
    assert_eq!(scan.frames.len(), 1);
    let f = scan.frames[0];
    assert_eq!(f.kind, WalRecordKind::TaggedEvent);
    assert_eq!(f.persistence_id, "order:42");
    assert_eq!(f.seq_nr, 1);
    assert_eq!(f.payload, b"payload-bytes");
    let decoded_tags: Vec<&str> = f.tags().collect();
    assert_eq!(
        decoded_tags,
        vec!["orders", "billing"],
        "duplicate tags must be deduplicated in first-seen order"
    );

    assert!(matches!(
        encode_tagged_event_frame(
            "order:42",
            2,
            1,
            &[""],
            b"x",
            DEFAULT_MAX_FRAME_BYTES,
            &mut Vec::new()
        ),
        Err(WalFormatError::InvalidTag { .. })
    ));

    let off_bytes = encode_offset_file(7, 4096);
    assert_eq!(decode_offset_file(&off_bytes).unwrap(), (7, 4096));
    let mut bad_off = off_bytes;
    bad_off[15] ^= 0xFF;
    assert!(matches!(
        decode_offset_file(&bad_off),
        Err(WalFormatError::BadChecksum { .. })
    ));
    assert!(offset_filename_stem("../../evil/name").starts_with("off-"));
    assert!(!offset_filename_stem("../../evil/name").contains('/'));

    let mut seed = 0x7A66_1234_ABCD_EF01u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..8_000usize {
        let mut mutated = seg.clone();
        let idx = (next_u64() as usize) % mutated.len();
        mutated[idx] ^= (next_u64() & 0xFF) as u8;
        let cut = (next_u64() as usize) % (mutated.len() + 1);
        let _ = scan_segment(&mutated[..cut], DEFAULT_MAX_FRAME_BYTES, RecoveryMode::Strict);
        let _ = decode_offset_file(&mutated[..cut.min(mutated.len())]);
    }

    struct TaggedWallet {
        id: u64,
    }

    impl PersistentActor for TaggedWallet {
        type Command = i64;
        type Event = i64;
        type State = i64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            PersistenceId::of("wallet", self.id)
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

        fn tags_for_event(&self, event: &i64) -> Vec<String> {
            let mut tags = vec![String::from("wallet-all")];
            if *event >= 100 {
                tags.push(String::from("whale"));
            }
            tags
        }
    }

    struct ReadSideHandler {
        seen: Rc<RefCell<Vec<(String, i64)>>>,
        fail_on_value: Option<i64>,
    }

    impl ProjectionHandler<i64> for ReadSideHandler {
        type Error = &'static str;

        async fn handle(&mut self, env: TaggedEventEnvelope<i64>) -> Result<(), &'static str> {
            if self.fail_on_value == Some(env.event) {
                self.fail_on_value = None;
                return Err("transient downstream outage");
            }
            self.seen
                .borrow_mut()
                .push((env.persistence_id.as_str().to_owned(), env.event));
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let journal = InMemoryJournal::<i64, i64>::new();
    let offsets = InMemoryOffsetStore::new();

    let j1 = journal.clone();
    let w1 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        PersistentActorAdapter::without_snapshots(
            TaggedWallet { id: 1 },
            j1.clone(),
            PersistenceConfig::default(),
        )
    });
    let j2 = journal.clone();
    let w2 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        PersistentActorAdapter::without_snapshots(
            TaggedWallet { id: 2 },
            j2.clone(),
            PersistenceConfig::default(),
        )
    });

    w1.try_tell(10).unwrap();
    sim.run_until_idle();
    w2.try_tell(150).unwrap();
    sim.run_until_idle();
    w1.try_tell(200).unwrap();
    sim.run_until_idle();
    w2.try_tell(25).unwrap();
    sim.run_until_idle();

    let seen = Rc::new(RefCell::new(Vec::new()));
    let result_box = Rc::new(RefCell::new(None));
    let r_out = Rc::clone(&result_box);
    let s1 = Rc::clone(&seen);
    let j_proj = journal.clone();
    let o_proj = offsets.clone();

    sim.spawn_local(async move {
        let mut runner = ProjectionRunner::new(
            "ledger-view",
            "wallet-all",
            j_proj.clone(),
            o_proj.clone(),
            ReadSideHandler {
                seen: Rc::clone(&s1),
                fail_on_value: Some(200),
            },
            ProjectionConfig::default().with_batch_size(2),
        );
        let err = runner.run_until_idle().await.unwrap_err();
        assert!(matches!(err, ProjectionError::Handler { error: "transient downstream outage", .. }));

        let mut recovered = ProjectionRunner::new(
            "ledger-view",
            "wallet-all",
            j_proj.clone(),
            o_proj.clone(),
            ReadSideHandler {
                seen: Rc::clone(&s1),
                fail_on_value: None,
            },
            ProjectionConfig::default().with_batch_size(2),
        );
        let n = recovered.run_until_idle().await.unwrap();
        assert_eq!(n, 2, "must resume cleanly at failed event without replaying committed events");
        assert!(recovered.last_offset().unwrap() > ProjectionOffset::ZERO);

        let whale_seen = Rc::new(RefCell::new(Vec::new()));
        let mut whale = ProjectionRunner::new(
            "whale-alerts",
            "whale",
            j_proj,
            o_proj,
            ReadSideHandler {
                seen: Rc::clone(&whale_seen),
                fail_on_value: None,
            },
            ProjectionConfig::default(),
        );
        assert_eq!(whale.run_until_idle().await.unwrap(), 2);
        *r_out.borrow_mut() = Some(whale_seen.borrow().clone());
    });
    sim.run_until_idle();

    assert_eq!(
        *seen.borrow(),
        vec![
            (String::from("wallet:1"), 10),
            (String::from("wallet:2"), 150),
            (String::from("wallet:1"), 200),
            (String::from("wallet:2"), 25),
        ]
    );
    assert_eq!(
        result_box.borrow().as_ref().unwrap(),
        &vec![
            (String::from("wallet:2"), 150),
            (String::from("wallet:1"), 200),
        ]
    );
}

#[test]
fn reliable_delivery_survives_loss_duplicates_reordering_and_crash_recovery() {
    use actor_core::{
        Codec, ConsumerDecision, DeliveryAck, DeliveryAckCodec, DeliveryEnvelope, ProducerEvent,
        ReliableConsumerState, ReliableDeliveryError, ReliableProducerConfig,
        ReliableProducerState,
    };

    let pid = PersistenceId::of("producer", "wallet-a");
    let mut producer = ReliableProducerState::<i64>::new(
        pid.clone(),
        ReliableProducerConfig::default().with_max_in_flight(2),
    );
    let mut consumer = ReliableConsumerState::new();
    let mut applied_sum = 0i64;
    let mut producer_log: Vec<ProducerEvent<i64>> = Vec::new();

    let ev1 = producer.prepare_enqueue(100).unwrap();
    producer.apply_event(&ev1);
    producer_log.push(ev1);

    let ev2 = producer.prepare_enqueue(250).unwrap();
    producer.apply_event(&ev2);
    producer_log.push(ev2);

    assert!(matches!(
        producer.prepare_enqueue(999),
        Err(ReliableDeliveryError::WindowFull {
            in_flight: 2,
            max_in_flight: 2
        })
    ));

    let envs = producer.unconfirmed_envelopes();
    assert_eq!(envs.len(), 2);

    assert!(matches!(
        consumer.evaluate(&DeliveryEnvelope {
            producer_id: pid.clone(),
            seq_nr: 0,
            payload: 999,
        }),
        ConsumerDecision::OutOfOrder {
            expected: 1,
            received: 0,
            last_confirmed: None,
        }
    ));

    assert!(matches!(
        consumer.evaluate(&envs[1]),
        ConsumerDecision::OutOfOrder {
            expected: 1,
            received: 2,
            last_confirmed: None,
        }
    ));

    let ack1 = match consumer.evaluate(&envs[0]) {
        ConsumerDecision::Process { confirm, ack } => {
            applied_sum += envs[0].payload;
            consumer.apply_confirm(&confirm);
            ack
        }
        other => panic!("expected Process for seq 1, got {other:?}"),
    };
    let mut ack_bytes = Vec::new();
    DeliveryAckCodec.encode(&ack1, &mut ack_bytes).unwrap();
    assert_eq!(DeliveryAckCodec.decode(&ack_bytes).unwrap(), ack1);

    let dup_ack = match consumer.evaluate(&envs[0]) {
        ConsumerDecision::Duplicate { ack } => ack,
        other => panic!("expected Duplicate for re-delivered seq 1, got {other:?}"),
    };
    assert_eq!(dup_ack, ack1);
    assert_eq!(
        applied_sum, 100,
        "duplicate delivery must NOT re-execute domain logic"
    );

    let mut recovered_producer = ReliableProducerState::<i64>::new(
        pid.clone(),
        ReliableProducerConfig::default().with_max_in_flight(2),
    );
    for ev in &producer_log {
        recovered_producer.apply_event(ev);
    }
    assert_eq!(recovered_producer.unconfirmed_count(), 2);

    for env in recovered_producer.unconfirmed_envelopes() {
        let ack = match consumer.evaluate(&env) {
            ConsumerDecision::Process { confirm, ack } => {
                applied_sum += env.payload;
                consumer.apply_confirm(&confirm);
                ack
            }
            ConsumerDecision::Duplicate { ack } => ack,
            ConsumerDecision::OutOfOrder { .. } => panic!("unexpected out-of-order"),
        };
        if let Some(conf_ev) = recovered_producer.prepare_confirm(&ack) {
            recovered_producer.apply_event(&conf_ev);
        }
    }

    assert_eq!(applied_sum, 350, "exact-once conservation across crash & redelivery");
    assert_eq!(recovered_producer.unconfirmed_count(), 0);
    assert_eq!(recovered_producer.confirmed_seq_nr(), 2);
    assert!(recovered_producer
        .prepare_confirm(&DeliveryAck {
            producer_id: PersistenceId::of("producer", "other"),
            confirmed_seq_nr: 2,
        })
        .is_none());
}

#[test]
fn durable_reminders_snapshot_fuzz_passivated_entity_wakeup_and_periodic_reschedule() {
    use actor_core::{
        InMemoryReminderStore, ReminderRecord, ReminderScheduler, ReminderTick,
        advance_periodic_due, decode_reminders_snapshot, encode_reminders_snapshot,
    };

    let sample = vec![
        ReminderRecord {
            entity_key: 42u64.to_le_bytes().to_vec(),
            name: String::from("billing"),
            due_at_ms: 1_000,
            period_ms: Some(500),
            payload: b"invoice".to_vec(),
        },
        ReminderRecord {
            entity_key: 99u64.to_le_bytes().to_vec(),
            name: String::from("expire"),
            due_at_ms: 2_500,
            period_ms: None,
            payload: Vec::new(),
        },
    ];
    let mut encoded = Vec::new();
    encode_reminders_snapshot(&sample, &mut encoded).unwrap();
    assert_eq!(decode_reminders_snapshot(&encoded).unwrap(), sample);

    let mut bad_zero_period = sample[0].clone();
    bad_zero_period.period_ms = Some(0);
    assert!(bad_zero_period.validate().is_err());

    assert_eq!(advance_periodic_due(1_000, 500, 1_000), 1_500);
    assert_eq!(advance_periodic_due(1_000, 500, 6_250), 6_500);

    let mut seed = 0x5EED_CAFE_BEEF_9901u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..8_000usize {
        let mut mutated = encoded.clone();
        let idx = (next_u64() as usize) % mutated.len();
        mutated[idx] ^= (next_u64() & 0xFF) as u8;
        let cut = (next_u64() as usize) % (mutated.len() + 1);
        let _ = decode_reminders_snapshot(&mutated[..cut]);
    }

    struct WakeLog {
        activations: u32,
        ticks: Vec<(u64, String, Vec<u8>)>,
    }

    struct PassivatingEntity {
        id: u64,
        log: Rc<RefCell<WakeLog>>,
    }

    impl Actor for PassivatingEntity {
        type Msg = ReminderTick;
        type Error = Infallible;

        async fn on_start(&mut self, _ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            self.log.borrow_mut().activations += 1;
            Ok(())
        }

        async fn handle(
            &mut self,
            tick: ReminderTick,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.log
                .borrow_mut()
                .ticks
                .push((self.id, tick.name, tick.payload));
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let wake_log = Rc::new(RefCell::new(WakeLog {
        activations: 0,
        ticks: Vec::new(),
    }));
    let region = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        EntityConfig::default().with_idle_passivation(Some(Duration::from_millis(20))),
        {
            let log = Rc::clone(&wake_log);
            move |&id: &u64| PassivatingEntity {
                id,
                log: Rc::clone(&log),
            }
        },
        sim.clone(),
        NoCatchBoundary,
    );

    let store = InMemoryReminderStore::new();
    let store_for_task = store.clone();
    let region_for_task = region.clone();
    let sim_for_task = sim.clone();

    sim.spawn_local(async move {
        let mut sched = ReminderScheduler::open(store_for_task.clone()).await.unwrap();
        let key = 7u64.to_le_bytes().to_vec();
        sched
            .register_once(key.clone(), "one-shot", 100, b"wake1".to_vec())
            .await
            .unwrap();
        sched
            .register_periodic(key.clone(), "heartbeat", 100, 50, b"hb".to_vec())
            .await
            .unwrap();

        let delivered = sched
            .poll_due(100, |ek, tick| {
                let reg = region_for_task.clone();
                let uid = u64::from_le_bytes(ek.try_into().unwrap());
                async move { reg.tell(uid, tick).await }
            })
            .await
            .unwrap();
        assert_eq!(delivered, 2);
        assert_eq!(sched.len(), 1, "one-shot must be removed while periodic remains");
        assert_eq!(sched.next_due_ms(), Some(150));

        sim_for_task.sleep(Duration::from_millis(40)).await;
        assert_eq!(
            region_for_task.active_entity_count(),
            0,
            "entity must passivate while idle"
        );

        let mut restarted = ReminderScheduler::open(store_for_task).await.unwrap();
        assert_eq!(restarted.len(), 1);
        let delivered2 = restarted
            .poll_due(150, |ek, tick| {
                let reg = region_for_task.clone();
                let uid = u64::from_le_bytes(ek.try_into().unwrap());
                async move { reg.tell(uid, tick).await }
            })
            .await
            .unwrap();
        assert_eq!(delivered2, 1);
        assert!(restarted.cancel(&key, "heartbeat").await.unwrap());
        assert!(restarted.is_empty());
    });

    sim.run_until_idle();
    sim.advance(Duration::from_millis(25));
    sim.run_until_idle();
    sim.advance(Duration::from_millis(25));
    sim.run_until_idle();

    let log = wake_log.borrow();
    assert_eq!(
        log.activations, 2,
        "durable reminder must reactivate passivated entity after restart"
    );
    assert_eq!(log.ticks.len(), 3);
    assert_eq!(log.ticks[2], (7, String::from("heartbeat"), b"hb".to_vec()));
}

#[test]
fn consistent_hash_ring_stability_minimal_remapping_and_local_group_router_keyed() {
    use actor_core::{ConsistentHashRing, DEFAULT_VIRTUAL_NODES, LocalId};

    let ids4: Vec<ActorId> = (1..=4)
        .map(|i| ActorId::new(NodeId(1), ShardId(0), LocalId(i)))
        .collect();
    let ids5: Vec<ActorId> = (1..=5)
        .map(|i| ActorId::new(NodeId(1), ShardId(0), LocalId(i)))
        .collect();

    let ring4 = ConsistentHashRing::from_actor_ids(&ids4, DEFAULT_VIRTUAL_NODES);
    let ring5 = ConsistentHashRing::from_actor_ids(&ids5, DEFAULT_VIRTUAL_NODES);
    let empty = ConsistentHashRing::from_actor_ids(&[], DEFAULT_VIRTUAL_NODES);
    assert!(empty.is_empty());
    assert_eq!(empty.pick_index(&"k"), None);

    let mut counts = [0usize; 4];
    let mut remapped = 0usize;
    for k in 0u64..1_000 {
        let idx4 = ring4.pick_index(&k).unwrap();
        let idx4_again = ring4.pick_index(&k).unwrap();
        assert_eq!(idx4, idx4_again);
        counts[idx4] += 1;

        let idx5 = ring5.pick_index(&k).unwrap();
        if ids4[idx4] != ids5[idx5] {
            remapped += 1;
        }
    }
    for c in counts {
        assert!(c >= 120, "virtual-node ring should distribute reasonably evenly, got {counts:?}");
    }
    assert!(
        remapped < 350,
        "adding 5th node should remap ~20% of keys, got {remapped}/1000"
    );

    enum CacheMsg {
        WhoAmI(LocalReplyTo<ActorId>),
    }

    struct CacheNode;

    impl Actor for CacheNode {
        type Msg = CacheMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: CacheMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            let CacheMsg::WhoAmI(reply) = msg;
            let _ = reply.send(ctx.id());
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let receptionist = LocalReceptionist::new();
    let key = ServiceKey::<CacheMsg>::new("cache-nodes");

    let n1 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || CacheNode);
    let n2 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || CacheNode);
    let n3 = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), || CacheNode);
    receptionist.register(&key, n1.clone()).unwrap();
    receptionist.register(&key, n2.clone()).unwrap();
    receptionist.register(&key, n3.clone()).unwrap();

    let router = receptionist
        .group_router(&key, RoutingStrategy::ConsistentHash)
        .unwrap();
    assert_eq!(router.strategy(), RoutingStrategy::ConsistentHash);

    let out = Rc::new(RefCell::new(Vec::new()));
    let out_c = Rc::clone(&out);
    let sim_task = sim.clone();
    sim.spawn_local(async move {
        let a = router.ask_keyed(&"tenant-alpha", CacheMsg::WhoAmI).await.unwrap();
        let b = router.ask_keyed(&"tenant-alpha", CacheMsg::WhoAmI).await.unwrap();
        assert_eq!(a, b, "same key must stick to the same routee");
        out_c.borrow_mut().push(a);

        if a == n1.id() {
            n1.stop().unwrap();
        } else if a == n2.id() {
            n2.stop().unwrap();
        } else {
            n3.stop().unwrap();
        }
        sim_task.sleep(Duration::from_millis(5)).await;
        let after = router.ask_keyed(&"tenant-alpha", CacheMsg::WhoAmI).await.unwrap();
        assert_ne!(after, a, "stopping owning routee must cleanly reroute key to a live survivor");
        out_c.borrow_mut().push(after);
    });

    sim.run_until_idle();
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();
    assert_eq!(out.borrow().len(), 2);
}

#[test]
fn crdt_delta_semilattice_laws_add_wins_orset_wire_and_hostile_fuzz() {
    use actor_core::{
        Crdt, CrdtData, DEFAULT_REMOTE_MAX_FRAME_BYTES, GCounter, LWWMap, LWWRegister, ORSet,
        PNCounter, WireFrame, decode_crdt_data, decode_frame, encode_crdt_data, encode_frame,
    };

    fn assert_semilattice<T: Crdt + Clone + PartialEq + std::fmt::Debug>(a: &T, b: &T, c: &T) {
        let mut ab = a.clone();
        ab.merge(b);
        let mut ba = b.clone();
        ba.merge(a);
        assert_eq!(ab, ba, "CRDT merge must be commutative");

        let mut ab_c = ab.clone();
        ab_c.merge(c);
        let mut bc = b.clone();
        bc.merge(c);
        let mut a_bc = a.clone();
        a_bc.merge(&bc);
        assert_eq!(ab_c, a_bc, "CRDT merge must be associative");

        let mut idem = ab_c.clone();
        assert!(!idem.merge(&ab_c), "CRDT merge must be idempotent and report unchanged");
        assert_eq!(idem, ab_c);
    }

    let mut gc1 = GCounter::new();
    let d1 = gc1.increment(NodeId(1), 5);
    let mut gc2 = GCounter::new();
    let d2 = gc2.increment(NodeId(2), 7);
    let mut gc3 = GCounter::new();
    let _ = gc3.increment(NodeId(3), 11);
    assert_semilattice(&gc1, &gc2, &gc3);
    assert!(gc1.merge(&d2));
    assert!(!gc1.merge(&d2));
    assert!(gc2.merge(&d1));
    assert_eq!(gc1.value(), 12);
    assert_eq!(gc2.value(), 12);

    let mut pn1 = PNCounter::new();
    let p_d1 = pn1.increment(NodeId(1), 10);
    let mut pn2 = PNCounter::new();
    let p_d2 = pn2.decrement(NodeId(2), 14);
    let mut pn3 = PNCounter::new();
    let _ = pn3.increment(NodeId(3), 2);
    assert_semilattice(&pn1, &pn2, &pn3);
    pn1.merge(&p_d2);
    pn2.merge(&p_d1);
    assert_eq!(pn1.value(), -4);
    assert_eq!(pn2.value(), -4);

    let mut r1 = LWWRegister::<Vec<u8>>::new();
    r1.set_at(NodeId(1), 10, b"alpha".to_vec());
    let mut r2 = LWWRegister::<Vec<u8>>::new();
    r2.set_at(NodeId(2), 10, b"beta".to_vec());
    let mut r3 = LWWRegister::<Vec<u8>>::new();
    r3.set_at(NodeId(1), 12, b"gamma".to_vec());
    assert_semilattice(&r1, &r2, &r3);
    let mut tie = r1.clone();
    assert!(tie.merge(&r2), "higher NodeId breaks equal-timestamp ties deterministically");
    assert_eq!(tie.get().map(Vec::as_slice), Some(&b"beta"[..]));

    let mut s1 = ORSet::<Vec<u8>>::new();
    let add_a = s1.add(NodeId(1), b"alice".to_vec());
    let mut s2 = ORSet::<Vec<u8>>::new();
    assert!(s2.merge(&add_a));
    let rem_a = s2.remove(&b"alice".to_vec());
    let add_a_concurrent = s1.add(NodeId(1), b"alice".to_vec());
    assert!(s1.merge(&rem_a));
    assert!(s2.merge(&add_a_concurrent));
    assert!(
        s1.contains(&b"alice".to_vec()) && s2.contains(&b"alice".to_vec()),
        "concurrent add vs remove on ORSet must preserve add-wins semantics"
    );
    let mut s3 = ORSet::<Vec<u8>>::new();
    let _ = s3.add(NodeId(3), b"bob".to_vec());
    assert_semilattice(&s1, &s2, &s3);

    let mut m1 = LWWMap::<Vec<u8>, Vec<u8>>::new();
    let md1 = m1.put(NodeId(1), b"flag".to_vec(), b"on".to_vec());
    let mut m2 = LWWMap::<Vec<u8>, Vec<u8>>::new();
    m2.merge(&md1);
    let md_rm = m2.remove(NodeId(2), b"flag".to_vec());
    let mut m3 = LWWMap::<Vec<u8>, Vec<u8>>::new();
    let _ = m3.put(NodeId(3), b"other".to_vec(), b"1".to_vec());
    assert_semilattice(&m1, &m2, &m3);
    assert!(m1.merge(&md_rm));
    assert_eq!(m1.get(&b"flag".to_vec()), None, "tombstone deletion must propagate");

    let samples = vec![
        CrdtData::GCounter(gc1),
        CrdtData::PNCounter(pn1),
        CrdtData::LWWRegister(r3),
        CrdtData::ORSet(s1),
        CrdtData::LWWMap(m1),
    ];
    let mut encoded_payloads = Vec::new();
    for data in &samples {
        let mut payload = Vec::new();
        encode_crdt_data(data, &mut payload).unwrap();
        assert_eq!(&decode_crdt_data(&payload).unwrap(), data);
        encoded_payloads.push(payload.clone());

        let frame = WireFrame::CrdtSync {
            key: String::from("metrics.global"),
            payload,
        };
        assert!(frame.is_control_priority());
        assert!(!frame.consumes_credit());
        let mut wire = Vec::new();
        encode_frame(&frame, true, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut wire).unwrap();
        let (decoded_frame, consumed) =
            decode_frame(&wire, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
        assert_eq!(consumed, wire.len());
        assert_eq!(decoded_frame, frame);
    }

    let mut seed = 0xC4D7_CAFE_1234_9988u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for iter in 0..8_000usize {
        let base = &encoded_payloads[iter % encoded_payloads.len()];
        let mut mutated = base.clone();
        let idx = (next_u64() as usize) % mutated.len();
        mutated[idx] ^= (next_u64() & 0xFF) as u8;
        let cut = (next_u64() as usize) % (mutated.len() + 1);
        let _ = decode_crdt_data(&mutated[..cut]);
    }
}

#[test]
fn heir_slot_and_local_persistent_term_survive_actor_restart_and_reject_double_claim() {
    use std::collections::BTreeMap;

    use actor_core::{HeirError, HeirGuard, HeirSlot, LocalPersistentTerm};

    let term = LocalPersistentTerm::new(String::from("v1"));
    assert_eq!(term.generation(), 1);
    let old_snap = term.get();
    assert_eq!(&*old_snap, "v1");

    let seen_during_reentrant_put = term.with(|val| {
        assert_eq!(val, "v1");
        let g = term.put(String::from("v2"));
        assert_eq!(g, 2);
        val.clone()
    });
    assert_eq!(seen_during_reentrant_put, "v1");
    assert_eq!(&*old_snap, "v1", "old Rc snapshot must stay immutable");
    assert_eq!(&*term.get(), "v2");
    assert_eq!(term.generation(), 2);

    let slot = HeirSlot::<BTreeMap<String, u64>>::new();
    assert!(!slot.has_value());
    assert!(!slot.is_claimed());
    assert_eq!(slot.handovers(), 0);
    assert!(slot.try_claim().unwrap().is_none());

    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = slot.try_claim_or_init(|| -> BTreeMap<String, u64> {
            assert!(slot.is_claimed());
            assert_eq!(slot.try_claim().unwrap_err(), HeirError::AlreadyClaimed);
            panic!("init failure");
        });
    }));
    assert!(panic_res.is_err());
    assert!(
        !slot.is_claimed(),
        "InitReservation Drop must release checked_out when init panics"
    );

    {
        let mut g = slot.try_claim_or_default().unwrap();
        assert!(slot.is_claimed());
        assert_eq!(slot.try_claim().unwrap_err(), HeirError::AlreadyClaimed);
        assert_eq!(
            slot.try_claim_or_default().unwrap_err(),
            HeirError::AlreadyClaimed
        );
        assert_eq!(slot.put(BTreeMap::new()).unwrap_err(), HeirError::AlreadyClaimed);
        assert_eq!(slot.take().unwrap_err(), HeirError::AlreadyClaimed);
        g.insert(String::from("pre-seeded"), 99);
    }
    assert!(!slot.is_claimed());
    assert!(slot.has_value());
    assert_eq!(slot.handovers(), 1);

    let detached = slot.try_claim().unwrap().unwrap().into_inner();
    assert_eq!(detached.get("pre-seeded"), Some(&99));
    assert!(!slot.has_value());
    assert!(!slot.is_claimed());
    assert_eq!(slot.handovers(), 1);

    enum CacheMsg {
        Insert(String, u64),
        Crash,
        Dump(LocalReplyTo<(Incarnation, BTreeMap<String, u64>)>),
    }

    struct HeirCacheActor {
        table: HeirGuard<BTreeMap<String, u64>>,
    }

    impl Actor for HeirCacheActor {
        type Msg = CacheMsg;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: Self::Msg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            match msg {
                CacheMsg::Insert(k, v) => {
                    self.table.insert(k, v);
                    Ok(())
                }
                CacheMsg::Crash => Err("transient worker bug"),
                CacheMsg::Dump(reply) => {
                    let _ = reply.send((ctx.incarnation(), self.table.clone()));
                    Ok(())
                }
            }
        }
    }

    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let actor_slot = HeirSlot::<BTreeMap<String, u64>>::new();
    let actor_slot_for_factory = actor_slot.clone();
    let cfg = ActorConfig::default().with_supervision(SupervisionStrategy::Restart(
        RestartPolicy::new(3, Duration::from_secs(10)).with_backoff(Duration::from_millis(10)),
    ));
    let addr = spawn_local_actor(&sim, &id_gen, cfg, move || HeirCacheActor {
        table: actor_slot_for_factory
            .try_claim_or_default()
            .expect("heir slot must be released before restart factory runs"),
    });

    let addr_send = addr.clone();
    sim.spawn_local(async move {
        addr_send.tell(CacheMsg::Insert(String::from("k1"), 10)).await.unwrap();
        addr_send.tell(CacheMsg::Insert(String::from("k2"), 20)).await.unwrap();
        addr_send.tell(CacheMsg::Crash).await.unwrap();
    });
    sim.run_until_idle();
    sim.advance(Duration::from_millis(20));
    sim.run_until_idle();

    let result = Rc::new(RefCell::new(None));
    let result_out = Rc::clone(&result);
    let addr_ask = addr.clone();
    sim.spawn_local(async move {
        addr_ask.tell(CacheMsg::Insert(String::from("k3"), 30)).await.unwrap();
        let snap = addr_ask.ask(CacheMsg::Dump).await.unwrap();
        *result_out.borrow_mut() = Some(snap);
    });
    sim.run_until_idle();

    let (inc, map) = result.borrow_mut().take().expect("dump reply received");
    assert_eq!(inc, Incarnation(1));
    assert_eq!(actor_slot.handovers(), 1);
    assert_eq!(map.get("k1"), Some(&10));
    assert_eq!(map.get("k2"), Some(&20));
    assert_eq!(map.get("k3"), Some(&30));

    addr.stop().unwrap();
    sim.run_until_idle();
    assert_eq!(actor_slot.handovers(), 2);
    assert!(actor_slot.has_value());
}

#[cfg(feature = "stream")]
#[test]
fn stream_demand_backpressure_filter_expand_timeout_flush_ack_on_commit_and_fail_policy() {
    use std::collections::VecDeque;

    use actor_core::{
        AckStatus, BatchAcknowledger, BatchConfig, BatchErrorPolicy, EventJournal, InMemoryJournal,
        InMemoryOffsetStore, NoCatchBoundary, OffsetStoreAcknowledger, PersistenceId,
        ProcessOutput, ProduceOutput, StageBatchSink, StageConfig, StageProcessor, StageProducer,
        StreamEnvelope, TaggedEventEnvelope, TaggedStreamProducer, spawn_local_pipeline_2,
        spawn_local_pipeline_3,
    };

    struct OverProducingSource {
        next: u64,
        limit: u64,
        max_demand_seen: Rc<Cell<usize>>,
    }

    impl StageProducer for OverProducingSource {
        type Item = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn produce(
            &mut self,
            demand: usize,
        ) -> Result<ProduceOutput<u64, u64>, Self::Error> {
            self.max_demand_seen
                .set(self.max_demand_seen.get().max(demand));
            if self.next > self.limit {
                return Ok(ProduceOutput::Complete);
            }
            let emit_count = demand.saturating_add(3);
            let mut batch = Vec::new();
            for _ in 0..emit_count {
                if self.next > self.limit {
                    break;
                }
                let n = self.next;
                self.next += 1;
                batch.push(StreamEnvelope::with_ack(n, n));
            }
            Ok(ProduceOutput::Items(batch))
        }
    }

    struct FilterExpandProcessor;

    impl StageProcessor for FilterExpandProcessor {
        type In = u64;
        type Out = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn process(
            &mut self,
            item: StreamEnvelope<u64, u64>,
        ) -> Result<ProcessOutput<u64, u64>, Self::Error> {
            let n = item.payload;
            if n == 7 {
                return Ok(ProcessOutput::Fail {
                    ack: item.ack,
                    reason: String::from("poison item 7"),
                });
            }
            if n.is_multiple_of(3) {
                return Ok(ProcessOutput::Filter(item.ack));
            }
            if n.is_multiple_of(5) {
                return Ok(ProcessOutput::EmitMany(vec![
                    StreamEnvelope::with_ack(n * 10, item.ack).with_batch_key(n % 2),
                    StreamEnvelope::with_ack(n * 10 + 1, item.ack).with_batch_key(n % 2),
                ]));
            }
            Ok(ProcessOutput::Emit(
                StreamEnvelope::with_ack(n, item.ack).with_batch_key(n % 2),
            ))
        }
    }

    type BatchLog = Rc<RefCell<Vec<(u64, Vec<u64>)>>>;

    struct RecordingSink {
        sim: SimRuntime,
        batches: BatchLog,
        max_batch_seen: Rc<Cell<usize>>,
    }

    impl StageBatchSink for RecordingSink {
        type Item = u64;
        type Error = &'static str;

        async fn flush_batch(&mut self, batch_key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
            self.max_batch_seen
                .set(self.max_batch_seen.get().max(items.len()));
            self.sim.sleep(Duration::from_millis(5)).await;
            self.batches.borrow_mut().push((batch_key, items));
            Ok(())
        }
    }

    struct RecordingAck {
        committed: Rc<RefCell<Vec<u64>>>,
        filtered: Rc<RefCell<Vec<u64>>>,
        nacked: Rc<RefCell<Vec<(u64, String)>>>,
    }

    impl BatchAcknowledger<u64> for RecordingAck {
        async fn on_ack(&mut self, acked: Vec<(u64, AckStatus)>) {
            for (ack, status) in acked {
                match status {
                    AckStatus::Committed => self.committed.borrow_mut().push(ack),
                    AckStatus::Filtered => self.filtered.borrow_mut().push(ack),
                }
            }
        }

        async fn on_nack(&mut self, failed: Vec<(u64, String)>) {
            self.nacked.borrow_mut().extend(failed);
        }
    }

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let max_demand_seen = Rc::new(Cell::new(0));
    let batches = Rc::new(RefCell::new(Vec::new()));
    let max_batch_seen = Rc::new(Cell::new(0));
    let committed = Rc::new(RefCell::new(Vec::new()));
    let filtered = Rc::new(RefCell::new(Vec::new()));
    let nacked = Rc::new(RefCell::new(Vec::new()));

    let mut pipe = spawn_local_pipeline_3(
        sim.clone(),
        NoCatchBoundary,
        Rc::clone(&id_gen),
        OverProducingSource {
            next: 1,
            limit: 20,
            max_demand_seen: Rc::clone(&max_demand_seen),
        },
        FilterExpandProcessor,
        RecordingSink {
            sim: sim.clone(),
            batches: Rc::clone(&batches),
            max_batch_seen: Rc::clone(&max_batch_seen),
        },
        RecordingAck {
            committed: Rc::clone(&committed),
            filtered: Rc::clone(&filtered),
            nacked: Rc::clone(&nacked),
        },
        StageConfig::default().with_demand(6, 3),
        StageConfig::default().with_demand(6, 3),
        BatchConfig::default()
            .with_demand(6, 3)
            .with_max_batch_size(4)
            .with_max_batch_timeout(Duration::from_millis(20)),
    );

    let done_slot = Rc::new(RefCell::new(None));
    let done_out = Rc::clone(&done_slot);
    sim.spawn_local(async move {
        *done_out.borrow_mut() = Some(pipe.wait_complete().await);
    });

    for _ in 0..40 {
        sim.run_until_idle();
        if done_slot.borrow().is_some() {
            break;
        }
        sim.advance(Duration::from_millis(10));
    }

    let final_metrics = done_slot
        .borrow_mut()
        .take()
        .expect("pipeline must complete")
        .unwrap()
        .unwrap();
    assert!(final_metrics.completed);
    assert!(
        max_demand_seen.get() <= 6,
        "producer demand must stay bounded by max_demand (6), saw {}",
        max_demand_seen.get()
    );
    assert!(
        max_batch_seen.get() <= 4,
        "sink batch size must stay <= 4, saw {}",
        max_batch_seen.get()
    );

    let mut emitted_all: Vec<u64> = batches
        .borrow()
        .iter()
        .flat_map(|(_, b)| b.iter().copied())
        .collect();
    emitted_all.sort_unstable();
    let mut expected_emitted = Vec::new();
    let mut expected_filtered = Vec::new();
    for n in 1..=20u64 {
        if n == 7 {
            continue;
        }
        if n % 3 == 0 {
            expected_filtered.push(n);
        } else if n % 5 == 0 {
            expected_emitted.push(n * 10);
            expected_emitted.push(n * 10 + 1);
        } else {
            expected_emitted.push(n);
        }
    }
    expected_emitted.sort_unstable();
    assert_eq!(emitted_all, expected_emitted);
    assert_eq!(*filtered.borrow(), expected_filtered);
    assert_eq!(
        *nacked.borrow(),
        vec![(7, String::from("poison item 7"))]
    );
    assert_eq!(committed.borrow().len(), expected_emitted.len());

    struct PendingQueueSource {
        queue: Rc<RefCell<VecDeque<u64>>>,
    }

    impl StageProducer for PendingQueueSource {
        type Item = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn produce(
            &mut self,
            demand: usize,
        ) -> Result<ProduceOutput<u64, u64>, Self::Error> {
            let mut q = self.queue.borrow_mut();
            if q.is_empty() {
                return Ok(ProduceOutput::Pending);
            }
            let mut out = Vec::new();
            for _ in 0..demand {
                if let Some(v) = q.pop_front() {
                    out.push(StreamEnvelope::with_ack(v, v));
                } else {
                    break;
                }
            }
            Ok(ProduceOutput::Items(out))
        }
    }

    struct ImmediateSink {
        flushed: Rc<RefCell<Vec<Vec<u64>>>>,
    }

    impl StageBatchSink for ImmediateSink {
        type Item = u64;
        type Error = &'static str;

        async fn flush_batch(&mut self, _batch_key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
            self.flushed.borrow_mut().push(items);
            Ok(())
        }
    }

    let q = Rc::new(RefCell::new(VecDeque::from([101u64, 102])));
    let flushed2 = Rc::new(RefCell::new(Vec::new()));
    let mut pipe2 = spawn_local_pipeline_2(
        sim.clone(),
        NoCatchBoundary,
        Rc::clone(&id_gen),
        PendingQueueSource {
            queue: Rc::clone(&q),
        },
        ImmediateSink {
            flushed: Rc::clone(&flushed2),
        },
        actor_core::NoopAcknowledger,
        StageConfig::default()
            .with_demand(8, 4)
            .with_poll_interval(Duration::from_secs(60)),
        BatchConfig::default()
            .with_demand(8, 4)
            .with_max_batch_size(8)
            .with_max_batch_timeout(Duration::from_millis(20)),
    );

    sim.run_until_idle();
    assert!(
        flushed2.borrow().is_empty(),
        "partial batch (2 < 8) must wait for max_batch_timeout"
    );
    sim.advance(Duration::from_millis(25));
    sim.run_until_idle();
    assert_eq!(*flushed2.borrow(), vec![vec![101, 102]]);

    q.borrow_mut().push_back(103);
    pipe2.notify_available();
    sim.run_until_idle();
    sim.advance(Duration::from_millis(25));
    sim.run_until_idle();
    assert_eq!(*flushed2.borrow(), vec![vec![101, 102], vec![103]]);

    let cancel_res = Rc::new(RefCell::new(None));
    let cancel_out = Rc::clone(&cancel_res);
    pipe2.cancel();
    sim.spawn_local(async move {
        *cancel_out.borrow_mut() = Some(pipe2.wait_complete().await);
    });
    sim.run_until_idle();
    assert!(
        matches!(cancel_res.borrow().as_ref(), Some(Ok(Err(_)))),
        "cancel must resolve wait_complete with cancellation error"
    );

    let journal = InMemoryJournal::<u64>::new();
    let offset_store = InMemoryOffsetStore::new();
    let pid = PersistenceId::of("order", 1);
    sim.spawn_local({
        let journal = journal.clone();
        async move {
            for seq in 1..=6u64 {
                journal
                    .append_tagged_events(&pid, seq - 1, &[seq * 10], &[vec![String::from("orders")]])
                    .await
                    .unwrap();
            }
        }
    });
    sim.run_until_idle();

    struct EvenFilterProc;
    impl StageProcessor for EvenFilterProc {
        type In = TaggedEventEnvelope<u64>;
        type Out = u64;
        type Ack = actor_core::ProjectionOffset;
        type Error = &'static str;

        async fn process(
            &mut self,
            item: StreamEnvelope<TaggedEventEnvelope<u64>, actor_core::ProjectionOffset>,
        ) -> Result<ProcessOutput<u64, actor_core::ProjectionOffset>, Self::Error> {
            if item.payload.seq_nr == 2 {
                Ok(ProcessOutput::Filter(item.ack))
            } else {
                Ok(ProcessOutput::Emit(StreamEnvelope::with_ack(
                    item.payload.event,
                    item.ack,
                )))
            }
        }
    }

    struct FailingOnSecondBatchSink {
        committed: Rc<RefCell<Vec<u64>>>,
        fail_on_batch: Option<usize>,
        calls: usize,
    }

    impl StageBatchSink for FailingOnSecondBatchSink {
        type Item = u64;
        type Error = &'static str;

        async fn flush_batch(&mut self, _key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
            self.calls += 1;
            if self.fail_on_batch == Some(self.calls) {
                return Err("simulated disk full");
            }
            self.committed.borrow_mut().extend(items);
            Ok(())
        }
    }

    let wal_committed = Rc::new(RefCell::new(Vec::new()));
    let mut wal_pipe_fail = spawn_local_pipeline_3(
        sim.clone(),
        NoCatchBoundary,
        Rc::clone(&id_gen),
        TaggedStreamProducer::new(journal.clone(), "orders", None).complete_when_caught_up(true),
        EvenFilterProc,
        FailingOnSecondBatchSink {
            committed: Rc::clone(&wal_committed),
            fail_on_batch: Some(2),
            calls: 0,
        },
        OffsetStoreAcknowledger::new(offset_store.clone(), "orders-pipe"),
        StageConfig::default().with_demand(4, 2),
        StageConfig::default().with_demand(4, 2),
        BatchConfig::default()
            .with_demand(4, 2)
            .with_max_batch_size(2)
            .with_max_batch_timeout(Duration::ZERO)
            .with_error_policy(BatchErrorPolicy::FailStage),
    );
    let fail_res = Rc::new(RefCell::new(None));
    let fail_out = Rc::clone(&fail_res);
    sim.spawn_local(async move {
        *fail_out.borrow_mut() = Some(wal_pipe_fail.wait_complete().await);
    });
    sim.run_until_idle();
    assert_eq!(
        fail_res.borrow().as_ref().unwrap().as_ref().unwrap(),
        &Err(String::from("simulated disk full"))
    );
    assert_eq!(*wal_committed.borrow(), vec![10, 30]);
    let saved_after_fail = offset_store
        .get("orders-pipe")
        .expect("batch 1 must have checkpointed offset 3");
    assert_eq!(
        saved_after_fail.position, 3,
        "offset must stop strictly at batch 1 (seq 3) and never advance past failed batch 2"
    );

    let mut wal_pipe_resume = spawn_local_pipeline_3(
        sim.clone(),
        NoCatchBoundary,
        Rc::clone(&id_gen),
        TaggedStreamProducer::new(journal, "orders", Some(saved_after_fail))
            .complete_when_caught_up(true),
        EvenFilterProc,
        FailingOnSecondBatchSink {
            committed: Rc::clone(&wal_committed),
            fail_on_batch: None,
            calls: 0,
        },
        OffsetStoreAcknowledger::new(offset_store.clone(), "orders-pipe"),
        StageConfig::default().with_demand(4, 2),
        StageConfig::default().with_demand(4, 2),
        BatchConfig::default()
            .with_demand(4, 2)
            .with_max_batch_size(2)
            .with_max_batch_timeout(Duration::ZERO)
            .with_error_policy(BatchErrorPolicy::FailStage),
    );
    let resume_res = Rc::new(RefCell::new(None));
    let resume_out = Rc::clone(&resume_res);
    sim.spawn_local(async move {
        *resume_out.borrow_mut() = Some(wal_pipe_resume.wait_complete().await);
    });
    sim.run_until_idle();
    assert!(resume_res.borrow().as_ref().unwrap().as_ref().unwrap().is_ok());
    assert_eq!(*wal_committed.borrow(), vec![10, 30, 40, 50, 60]);
    assert_eq!(offset_store.get("orders-pipe").unwrap().position, 6);

    struct ExplodingProducer;
    impl StageProducer for ExplodingProducer {
        type Item = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn produce(
            &mut self,
            _demand: usize,
        ) -> Result<ProduceOutput<u64, u64>, Self::Error> {
            Err("upstream source failure")
        }
    }

    let mut failing_src_pipe = spawn_local_pipeline_3(
        sim.clone(),
        NoCatchBoundary,
        id_gen,
        ExplodingProducer,
        FilterExpandProcessor,
        ImmediateSink {
            flushed: Rc::new(RefCell::new(Vec::new())),
        },
        actor_core::NoopAcknowledger,
        StageConfig::default().with_demand(4, 2),
        StageConfig::default().with_demand(4, 2),
        BatchConfig::default().with_demand(4, 2),
    );
    let src_fail_res = Rc::new(RefCell::new(None));
    let src_fail_out = Rc::clone(&src_fail_res);
    sim.spawn_local(async move {
        *src_fail_out.borrow_mut() = Some(failing_src_pipe.wait_complete().await);
    });
    sim.run_until_idle();
    assert!(
        matches!(src_fail_res.borrow().as_ref(), Some(Ok(Err(_)))),
        "upstream producer failure must cascade downstream so wait_complete never hangs"
    );
}

#[cfg(feature = "stream")]
#[test]
fn stream_graph_map_async_throttle_balance_broadcast_partition_merge_and_kill_switch() {
    use actor_core::{
        AsyncOrder, BalanceActor, BatchConfig, BatchSinkActor, BroadcastActor, FanOutInputChannel,
        FanOutMsg, FnAsyncMapper, IndexedUpstream, LocalKillSwitch, LocalReplyTo, MapAsyncActor,
        MapAsyncInputChannel, MapAsyncMsg, MapAsyncUpstream, MergeActor, MergeBranchChannel,
        MergeMsg, MergeUpstream, NoCatchBoundary, NoopAcknowledger, PartitionActor, ProcessOutput,
        ProcessorActor, ProduceOutput, ProducerActor, ProducerMsg, ProducerUpstream,
        StageBatchSink, StageConfig, StageMsg, StageProcessor, StageProducer,
        StageUpstream, StreamEnvelope, ThrottleActor, ThrottleConfig, local_mailbox, run_actor,
        spawn_local_pipeline_2,
    };

    fn spawn_stage<A: Actor>(
        sim: &SimRuntime,
        id_gen: &Rc<ActorIdGenerator>,
        tx: actor_core::LocalMailboxTx<A::Msg>,
        rx: actor_core::LocalMailboxRx<A::Msg>,
        actor: A,
    ) {
        let id = tx.actor_id();
        let addr = LocalRef::new(tx.clone());
        let sig: actor_core::SignalSender = Rc::new(move |s| {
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

    struct RangeProducer {
        next: u64,
        end: u64,
    }
    impl StageProducer for RangeProducer {
        type Item = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn produce(
            &mut self,
            demand: usize,
        ) -> Result<ProduceOutput<u64, u64>, Self::Error> {
            if self.next > self.end {
                return Ok(ProduceOutput::Complete);
            }
            let take = demand.min(4);
            let mut out = Vec::with_capacity(take);
            for _ in 0..take {
                if self.next > self.end {
                    break;
                }
                let v = self.next;
                self.next += 1;
                out.push(StreamEnvelope::with_ack(v, v));
            }
            Ok(ProduceOutput::Items(out))
        }
    }

    struct VecSink {
        out: Rc<RefCell<Vec<u64>>>,
    }
    impl StageBatchSink for VecSink {
        type Item = u64;
        type Error = &'static str;

        async fn flush_batch(&mut self, _key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
            self.out.borrow_mut().extend(items);
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let mb = MailboxConfig::bounded(64);

    for order in [AsyncOrder::Ordered, AsyncOrder::Unordered] {
        let active = Rc::new(Cell::new(0usize));
        let max_active = Rc::new(Cell::new(0usize));
        let results = Rc::new(RefCell::new(Vec::new()));

        let (p_tx, p_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
        let (m_tx, m_rx) = local_mailbox::<MapAsyncMsg<u64, u64, u64, &'static str>>(
            id_gen.next_id(),
            mb,
        );
        let (s_tx, s_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);

        let p_ref = LocalRef::new(p_tx.clone());
        let m_ref = LocalRef::new(m_tx.clone());
        let s_ref = LocalRef::new(s_tx.clone());

        let (done_tx, done_rx) = LocalReplyTo::channel();
        let sim_m = sim.clone();
        let active_m = Rc::clone(&active);
        let max_m = Rc::clone(&max_active);

        let mapper = FnAsyncMapper::new(move |env: StreamEnvelope<u64, u64>| {
            let sim_f = sim_m.clone();
            let active_f = Rc::clone(&active_m);
            let max_f = Rc::clone(&max_m);
            async move {
                let cur = active_f.get() + 1;
                active_f.set(cur);
                max_f.set(max_f.get().max(cur));
                let delay_ms = (9u64.saturating_sub(env.payload)) * 5;
                sim_f.sleep(Duration::from_millis(delay_ms)).await;
                active_f.set(active_f.get() - 1);
                Ok::<_, &'static str>(ProcessOutput::Emit(env))
            }
        });

        spawn_stage(
            &sim,
            &id_gen,
            p_tx,
            p_rx,
            ProducerActor::new(
                RangeProducer { next: 1, end: 8 },
                MapAsyncInputChannel::new(m_ref.clone()),
                StageConfig::default().with_demand(8, 4),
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
                4,
                order,
                StageConfig::default().with_demand(8, 4),
            ),
        );
        spawn_stage(
            &sim,
            &id_gen,
            s_tx,
            s_rx,
            BatchSinkActor::new(
                VecSink {
                    out: Rc::clone(&results),
                },
                NoopAcknowledger,
                MapAsyncUpstream::new(m_ref),
                BatchConfig::default()
                    .with_demand(8, 4)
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

        for _ in 0..40 {
            sim.run_until_idle();
            if done_slot.borrow().is_some() {
                break;
            }
            sim.advance(Duration::from_millis(5));
        }

        assert!(done_slot.borrow().as_ref().unwrap().as_ref().unwrap().is_ok());
        assert_eq!(
            max_active.get(),
            4,
            "mapAsync(4) must run 4 concurrent futures without exceeding parallelism"
        );
        match order {
            AsyncOrder::Ordered => {
                assert_eq!(
                    *results.borrow(),
                    vec![1, 2, 3, 4, 5, 6, 7, 8],
                    "Ordered mapAsync must emit strictly in input sequence order"
                );
            }
            AsyncOrder::Unordered => {
                assert_ne!(
                    *results.borrow(),
                    vec![1, 2, 3, 4, 5, 6, 7, 8],
                    "Unordered mapAsync must emit faster later items ahead of slower earlier ones"
                );
                let mut sorted = results.borrow().clone();
                sorted.sort_unstable();
                assert_eq!(sorted, vec![1, 2, 3, 4, 5, 6, 7, 8]);
            }
        }
    }

    let throttled_out = Rc::new(RefCell::new(Vec::new()));
    let (tp_tx, tp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (tt_tx, tt_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let (ts_tx, ts_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let tp_ref = LocalRef::new(tp_tx.clone());
    let tt_ref = LocalRef::new(tt_tx.clone());
    let ts_ref = LocalRef::new(ts_tx.clone());
    let (t_done_tx, t_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        tp_tx,
        tp_rx,
        ProducerActor::new(
            RangeProducer { next: 1, end: 6 },
            tt_ref.clone(),
            StageConfig::default().with_demand(6, 3),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        tt_tx,
        tt_rx,
        ThrottleActor::new(
            ProducerUpstream::new(tp_ref),
            ts_ref,
            ThrottleConfig::new(2, Duration::from_millis(20), 2).with_demand(6, 3),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ts_tx,
        ts_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&throttled_out),
            },
            NoopAcknowledger,
            StageUpstream::new(tt_ref),
            BatchConfig::default()
                .with_demand(6, 3)
                .with_max_batch_size(1)
                .with_max_batch_timeout(Duration::ZERO),
            None,
        )
        .with_local_complete(t_done_tx),
    );
    let t_done_slot = Rc::new(RefCell::new(None));
    let t_done_out = Rc::clone(&t_done_slot);
    sim.spawn_local(async move {
        *t_done_out.borrow_mut() = Some(t_done_rx.await);
    });
    sim.run_until_idle();
    assert_eq!(
        throttled_out.borrow().len(),
        2,
        "throttle(2 per 20ms, burst 2) must only emit initial burst of 2 at t=0"
    );
    sim.advance(Duration::from_millis(20));
    sim.run_until_idle();
    assert_eq!(throttled_out.borrow().len(), 4);
    sim.advance(Duration::from_millis(20));
    sim.run_until_idle();
    assert_eq!(*throttled_out.borrow(), vec![1, 2, 3, 4, 5, 6]);
    assert!(t_done_slot.borrow().as_ref().unwrap().as_ref().unwrap().is_ok());

    struct SleepyWorker {
        sim: SimRuntime,
        delay: Duration,
        handled: Rc<Cell<usize>>,
    }
    impl StageProcessor for SleepyWorker {
        type In = u64;
        type Out = u64;
        type Ack = u64;
        type Error = &'static str;

        async fn process(
            &mut self,
            item: StreamEnvelope<u64, u64>,
        ) -> Result<ProcessOutput<u64, u64>, Self::Error> {
            self.sim.sleep(self.delay).await;
            self.handled.set(self.handled.get() + 1);
            Ok(ProcessOutput::Emit(item))
        }
    }

    let w0_count = Rc::new(Cell::new(0usize));
    let w1_count = Rc::new(Cell::new(0usize));
    let diamond_out = Rc::new(RefCell::new(Vec::new()));

    let (dp_tx, dp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (bal_tx, bal_rx) = local_mailbox::<FanOutMsg<u64, u64>>(id_gen.next_id(), mb);
    let (w0_tx, w0_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let (w1_tx, w1_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let (mg_tx, mg_rx) = local_mailbox::<MergeMsg<u64, u64>>(id_gen.next_id(), mb);
    let (ds_tx, ds_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);

    let dp_ref = LocalRef::new(dp_tx.clone());
    let bal_ref = LocalRef::new(bal_tx.clone());
    let w0_ref = LocalRef::new(w0_tx.clone());
    let w1_ref = LocalRef::new(w1_tx.clone());
    let mg_ref = LocalRef::new(mg_tx.clone());
    let ds_ref = LocalRef::new(ds_tx.clone());
    let (d_done_tx, d_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        dp_tx,
        dp_rx,
        ProducerActor::new(
            RangeProducer { next: 1, end: 20 },
            FanOutInputChannel::new(bal_ref.clone()),
            StageConfig::default().with_demand(8, 4),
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
            StageConfig::default().with_demand(8, 4),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        w0_tx,
        w0_rx,
        ProcessorActor::new(
            SleepyWorker {
                sim: sim.clone(),
                delay: Duration::from_millis(12),
                handled: Rc::clone(&w0_count),
            },
            IndexedUpstream::new(bal_ref.clone(), 0),
            MergeBranchChannel::new(mg_ref.clone(), 0),
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        w1_tx,
        w1_rx,
        ProcessorActor::new(
            SleepyWorker {
                sim: sim.clone(),
                delay: Duration::from_millis(1),
                handled: Rc::clone(&w1_count),
            },
            IndexedUpstream::new(bal_ref, 1),
            MergeBranchChannel::new(mg_ref.clone(), 1),
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        mg_tx,
        mg_rx,
        MergeActor::new(
            vec![StageUpstream::new(w0_ref), StageUpstream::new(w1_ref)],
            ds_ref,
            StageConfig::default().with_demand(8, 4),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ds_tx,
        ds_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&diamond_out),
            },
            NoopAcknowledger,
            MergeUpstream::new(mg_ref),
            BatchConfig::default()
                .with_demand(8, 4)
                .with_max_batch_size(4)
                .with_max_batch_timeout(Duration::ZERO),
            None,
        )
        .with_local_complete(d_done_tx),
    );
    let d_done_slot = Rc::new(RefCell::new(None));
    let d_done_out = Rc::clone(&d_done_slot);
    sim.spawn_local(async move {
        *d_done_out.borrow_mut() = Some(d_done_rx.await);
    });
    for _ in 0..80 {
        sim.run_until_idle();
        if d_done_slot.borrow().is_some() {
            break;
        }
        sim.advance(Duration::from_millis(2));
    }
    assert!(d_done_slot.borrow().as_ref().unwrap().as_ref().unwrap().is_ok());
    assert!(
        w1_count.get() > w0_count.get(),
        "fast worker ({}) must steal more work than slow worker ({})",
        w1_count.get(),
        w0_count.get()
    );
    let mut diamond_sorted = diamond_out.borrow().clone();
    diamond_sorted.sort_unstable();
    assert_eq!(diamond_sorted, (1..=20).collect::<Vec<_>>());

    let b0_out = Rc::new(RefCell::new(Vec::new()));
    let b1_out = Rc::new(RefCell::new(Vec::new()));
    let (bp_tx, bp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (bc_tx, bc_rx) = local_mailbox::<FanOutMsg<u64, u64>>(id_gen.next_id(), mb);
    let (bs0_tx, bs0_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let (bs1_tx, bs1_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let bp_ref = LocalRef::new(bp_tx.clone());
    let bc_ref = LocalRef::new(bc_tx.clone());
    let bs0_ref = LocalRef::new(bs0_tx.clone());
    let bs1_ref = LocalRef::new(bs1_tx.clone());
    let (b0_tx_c, b0_rx_c) = LocalReplyTo::channel();
    let (b1_tx_c, b1_rx_c) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        bp_tx,
        bp_rx,
        ProducerActor::new(
            RangeProducer { next: 1, end: 6 },
            FanOutInputChannel::new(bc_ref.clone()),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        bc_tx,
        bc_rx,
        BroadcastActor::new(
            ProducerUpstream::new(bp_ref),
            vec![bs0_ref, bs1_ref],
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        bs0_tx,
        bs0_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&b0_out),
            },
            NoopAcknowledger,
            IndexedUpstream::new(bc_ref.clone(), 0),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(2),
            None,
        )
        .with_local_complete(b0_tx_c),
    );
    spawn_stage(
        &sim,
        &id_gen,
        bs1_tx,
        bs1_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&b1_out),
            },
            NoopAcknowledger,
            IndexedUpstream::new(bc_ref, 1),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(2),
            None,
        )
        .with_local_complete(b1_tx_c),
    );
    let bc_done = Rc::new(Cell::new(0usize));
    let bc_done_c = Rc::clone(&bc_done);
    sim.spawn_local(async move {
        assert!(b0_rx_c.await.unwrap().is_ok());
        assert!(b1_rx_c.await.unwrap().is_ok());
        bc_done_c.set(2);
    });
    sim.run_until_idle();
    assert_eq!(bc_done.get(), 2);
    assert_eq!(*b0_out.borrow(), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(*b1_out.borrow(), vec![1, 2, 3, 4, 5, 6]);

    let even_out = Rc::new(RefCell::new(Vec::new()));
    let odd_out = Rc::new(RefCell::new(Vec::new()));
    let (pp_tx, pp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (pt_tx, pt_rx) = local_mailbox::<FanOutMsg<u64, u64>>(id_gen.next_id(), mb);
    let (ps0_tx, ps0_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let (ps1_tx, ps1_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let pp_ref = LocalRef::new(pp_tx.clone());
    let pt_ref = LocalRef::new(pt_tx.clone());
    let ps0_ref = LocalRef::new(ps0_tx.clone());
    let ps1_ref = LocalRef::new(ps1_tx.clone());
    let (p0_done_tx, p0_done_rx) = LocalReplyTo::channel();
    let (p1_done_tx, p1_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        pp_tx,
        pp_rx,
        ProducerActor::new(
            RangeProducer { next: 1, end: 10 },
            FanOutInputChannel::new(pt_ref.clone()),
            StageConfig::default().with_demand(6, 3),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        pt_tx,
        pt_rx,
        PartitionActor::new(
            ProducerUpstream::new(pp_ref),
            vec![ps0_ref, ps1_ref],
            |v: &u64| (*v % 2) as usize,
            StageConfig::default().with_demand(6, 3).with_max_buffer(8),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ps0_tx,
        ps0_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&even_out),
            },
            NoopAcknowledger,
            IndexedUpstream::new(pt_ref.clone(), 0),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(2),
            None,
        )
        .with_local_complete(p0_done_tx),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ps1_tx,
        ps1_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&odd_out),
            },
            NoopAcknowledger,
            IndexedUpstream::new(pt_ref, 1),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(2),
            None,
        )
        .with_local_complete(p1_done_tx),
    );
    let pt_done = Rc::new(Cell::new(0usize));
    let pt_done_c = Rc::clone(&pt_done);
    sim.spawn_local(async move {
        assert!(p0_done_rx.await.unwrap().is_ok());
        assert!(p1_done_rx.await.unwrap().is_ok());
        pt_done_c.set(2);
    });
    sim.run_until_idle();
    assert_eq!(pt_done.get(), 2);
    assert_eq!(*even_out.borrow(), vec![2, 4, 6, 8, 10]);
    assert_eq!(*odd_out.borrow(), vec![1, 3, 5, 7, 9]);

    let reclaim_out = Rc::new(RefCell::new(Vec::new()));
    let (mp0_tx, mp0_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (mp1_tx, mp1_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (mm_tx, mm_rx) = local_mailbox::<MergeMsg<u64, u64>>(id_gen.next_id(), mb);
    let (ms_tx, ms_rx) = local_mailbox::<StageMsg<u64, u64>>(id_gen.next_id(), mb);
    let mp0_ref = LocalRef::new(mp0_tx.clone());
    let mp1_ref = LocalRef::new(mp1_tx.clone());
    let mm_ref = LocalRef::new(mm_tx.clone());
    let ms_ref = LocalRef::new(ms_tx.clone());
    let (m_done_tx, m_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        mp0_tx,
        mp0_rx,
        ProducerActor::new(
            RangeProducer { next: 1, end: 0 },
            MergeBranchChannel::new(mm_ref.clone(), 0),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        mp1_tx,
        mp1_rx,
        ProducerActor::new(
            RangeProducer { next: 1, end: 12 },
            MergeBranchChannel::new(mm_ref.clone(), 1),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        mm_tx,
        mm_rx,
        MergeActor::new(
            vec![ProducerUpstream::new(mp0_ref), ProducerUpstream::new(mp1_ref)],
            ms_ref,
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ms_tx,
        ms_rx,
        BatchSinkActor::new(
            VecSink {
                out: Rc::clone(&reclaim_out),
            },
            NoopAcknowledger,
            MergeUpstream::new(mm_ref),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(3),
            None,
        )
        .with_local_complete(m_done_tx),
    );
    let m_done_ok = Rc::new(Cell::new(false));
    let m_done_c = Rc::clone(&m_done_ok);
    sim.spawn_local(async move {
        assert!(m_done_rx.await.unwrap().is_ok());
        m_done_c.set(true);
    });
    sim.run_until_idle();
    assert!(m_done_ok.get());
    assert_eq!(*reclaim_out.borrow(), (1..=12).collect::<Vec<_>>());

    struct InfinitePendingSource;
    impl StageProducer for InfinitePendingSource {
        type Item = u64;
        type Ack = ();
        type Error = &'static str;

        async fn produce(&mut self, _d: usize) -> Result<ProduceOutput<u64, ()>, Self::Error> {
            Ok(ProduceOutput::Pending)
        }
    }

    let ks = LocalKillSwitch::new();
    let mut k1 = spawn_local_pipeline_2(
        sim.clone(),
        NoCatchBoundary,
        Rc::clone(&id_gen),
        InfinitePendingSource,
        VecSink {
            out: Rc::new(RefCell::new(Vec::new())),
        },
        NoopAcknowledger,
        StageConfig::default().with_poll_interval(Duration::from_secs(60)),
        BatchConfig::default(),
    );
    let mut k2 = spawn_local_pipeline_2(
        sim.clone(),
        NoCatchBoundary,
        Rc::clone(&id_gen),
        InfinitePendingSource,
        VecSink {
            out: Rc::new(RefCell::new(Vec::new())),
        },
        NoopAcknowledger,
        StageConfig::default().with_poll_interval(Duration::from_secs(60)),
        BatchConfig::default(),
    );
    ks.attach(&k1);
    ks.attach(&k2);
    assert_eq!(ks.attached_count(), 2);
    ks.shutdown();
    assert!(ks.is_triggered());

    let mut k3 = spawn_local_pipeline_2(
        sim.clone(),
        NoCatchBoundary,
        id_gen,
        InfinitePendingSource,
        VecSink {
            out: Rc::new(RefCell::new(Vec::new())),
        },
        NoopAcknowledger,
        StageConfig::default().with_poll_interval(Duration::from_secs(60)),
        BatchConfig::default(),
    );
    ks.attach(&k3);

    let cancelled_count = Rc::new(Cell::new(0usize));
    let cc = Rc::clone(&cancelled_count);
    sim.spawn_local(async move {
        if matches!(k1.wait_complete().await, Ok(Err(_))) {
            cc.set(cc.get() + 1);
        }
        if matches!(k2.wait_complete().await, Ok(Err(_))) {
            cc.set(cc.get() + 1);
        }
        if matches!(k3.wait_complete().await, Ok(Err(_))) {
            cc.set(cc.get() + 1);
        }
    });
    sim.run_until_idle();
    assert_eq!(
        cancelled_count.get(),
        3,
        "LocalKillSwitch must cancel all attached and late-attached pipelines"
    );
}

#[cfg(feature = "stream")]
#[test]
fn event_time_watermarks_tumbling_sliding_session_allowed_lateness_side_output_and_merge_alignment() {
    use std::collections::VecDeque;

    use actor_core::{
        BatchConfig, BatchSinkActor, EventTimeWindowActor, LocalReplyTo,
        MAX_SLIDING_WINDOWS_PER_ITEM, MergeActor, MergeBranchChannel, MergeMsg, MergeUpstream,
        NoCatchBoundary, NoopAcknowledger, ProduceOutput, ProducerActor, ProducerMsg,
        ProducerUpstream, StageBatchSink, StageConfig, StageMsg, StageProducer, StageUpstream,
        StreamEnvelope, WatermarkStrategy, WindowAggregator, WindowAssigner, WindowBounds,
        WindowConfig, WindowedOutput, local_mailbox, run_actor,
    };

    assert_eq!(
        WindowAssigner::Sliding {
            size_ms: 10_000_000,
            slide_ms: 1,
        }
        .assign(5_000_000)
        .len(),
        MAX_SLIDING_WINDOWS_PER_ITEM,
        "hostile sliding window ratio must stay strictly bounded"
    );

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct MetricEv {
        key: String,
        val: u64,
    }

    struct SumAgg;
    impl WindowAggregator for SumAgg {
        type Item = MetricEv;
        type Key = String;
        type Acc = u64;
        type Out = u64;

        fn key_of(&self, item: &MetricEv) -> String {
            item.key.clone()
        }

        fn create_accumulator(&self) -> u64 {
            0
        }

        fn add(&self, acc: &mut u64, item: &MetricEv) {
            *acc = acc.saturating_add(item.val);
        }

        fn merge(&self, acc: &mut u64, other: u64) {
            *acc = acc.saturating_add(other);
        }

        fn result(&self, _key: &String, _window: WindowBounds, acc: &u64) -> u64 {
            *acc
        }
    }

    struct ScriptedProducer {
        steps: VecDeque<ProduceOutput<MetricEv, ()>>,
    }
    impl StageProducer for ScriptedProducer {
        type Item = MetricEv;
        type Ack = ();
        type Error = &'static str;

        async fn produce(
            &mut self,
            _demand: usize,
        ) -> Result<ProduceOutput<MetricEv, ()>, Self::Error> {
            Ok(self.steps.pop_front().unwrap_or(ProduceOutput::Complete))
        }
    }

    struct WindowSink {
        out: Rc<RefCell<Vec<WindowedOutput<String, u64>>>>,
    }
    impl StageBatchSink for WindowSink {
        type Item = WindowedOutput<String, u64>;
        type Error = &'static str;

        async fn flush_batch(
            &mut self,
            _key: u64,
            items: Vec<WindowedOutput<String, u64>>,
        ) -> Result<(), Self::Error> {
            self.out.borrow_mut().extend(items);
            Ok(())
        }
    }

    struct LateCollector {
        items: Rc<RefCell<Vec<(u64, u64)>>>,
    }
    impl Actor for LateCollector {
        type Msg = StageMsg<MetricEv, ()>;
        type Error = &'static str;

        async fn handle(
            &mut self,
            msg: Self::Msg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            match msg {
                StageMsg::Batch(evs) => {
                    for e in evs {
                        self.items
                            .borrow_mut()
                            .push((e.event_time_ms.unwrap_or(0), e.payload.val));
                    }
                }
                StageMsg::Complete | StageMsg::Cancel => ctx.stop(),
                _ => {}
            }
            Ok(())
        }
    }

    fn spawn_stage<A: Actor>(
        sim: &SimRuntime,
        id_gen: &Rc<ActorIdGenerator>,
        tx: actor_core::LocalMailboxTx<A::Msg>,
        rx: actor_core::LocalMailboxRx<A::Msg>,
        actor: A,
    ) {
        let id = tx.actor_id();
        let addr = LocalRef::new(tx.clone());
        let sig: actor_core::SignalSender = Rc::new(move |s| {
            let _ = tx.send_system(s);
        });
        let mut opt = Some(actor);
        let sim_run = sim.clone();
        let gen_clone = Rc::clone(id_gen);
        sim.spawn_local(async move {
            let _ = run_actor(
                id,
                move || opt.take().expect("window test stage spawns once"),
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

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let mb = MailboxConfig::bounded(64);
    let ev = |k: &str, ts: u64, v: u64| {
        StreamEnvelope::new(MetricEv {
            key: String::from(k),
            val: v,
        })
        .with_event_time_ms(ts)
    };

    let tumbling_out = Rc::new(RefCell::new(Vec::new()));
    let late_out = Rc::new(RefCell::new(Vec::new()));
    let (p_tx, p_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (w_tx, w_rx) = local_mailbox::<StageMsg<MetricEv, ()>>(id_gen.next_id(), mb);
    let (s_tx, s_rx) = local_mailbox::<StageMsg<WindowedOutput<String, u64>, ()>>(id_gen.next_id(), mb);
    let (l_tx, l_rx) = local_mailbox::<StageMsg<MetricEv, ()>>(id_gen.next_id(), mb);
    let p_ref = LocalRef::new(p_tx.clone());
    let w_ref = LocalRef::new(w_tx.clone());
    let s_ref = LocalRef::new(s_tx.clone());
    let l_ref = LocalRef::new(l_tx.clone());
    let (t_done_tx, t_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        p_tx,
        p_rx,
        ProducerActor::new(
            ScriptedProducer {
                steps: VecDeque::from([
                    ProduceOutput::Items(vec![ev("a", 100, 10)]),
                    ProduceOutput::Items(vec![ev("a", 1200, 20)]),
                    ProduceOutput::Items(vec![ev("a", 500, 5)]),
                    ProduceOutput::Items(vec![ev("a", 1800, 30)]),
                    ProduceOutput::Items(vec![ev("a", 200, 99)]),
                    ProduceOutput::Complete,
                ]),
            },
            w_ref.clone(),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        l_tx,
        l_rx,
        LateCollector {
            items: Rc::clone(&late_out),
        },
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
            WindowConfig::new(WindowAssigner::Tumbling { size_ms: 1_000 })
                .with_watermark(WatermarkStrategy::BoundedOutOfOrderness {
                    max_out_of_orderness_ms: 200,
                })
                .with_allowed_lateness_ms(500)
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
            WindowSink {
                out: Rc::clone(&tumbling_out),
            },
            NoopAcknowledger,
            StageUpstream::new(w_ref),
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(1)
                .with_max_batch_timeout(Duration::ZERO),
            None,
        )
        .with_local_complete(t_done_tx),
    );
    let t_done = Rc::new(Cell::new(false));
    let t_done_c = Rc::clone(&t_done);
    sim.spawn_local(async move {
        assert!(t_done_rx.await.unwrap().is_ok());
        t_done_c.set(true);
    });
    sim.run_until_idle();
    assert!(t_done.get());
    assert_eq!(
        *tumbling_out.borrow(),
        vec![
            WindowedOutput {
                key: String::from("a"),
                window: WindowBounds::new(0, 1_000),
                value: 10,
                is_late_firing: false,
            },
            WindowedOutput {
                key: String::from("a"),
                window: WindowBounds::new(0, 1_000),
                value: 15,
                is_late_firing: true,
            },
            WindowedOutput {
                key: String::from("a"),
                window: WindowBounds::new(1_000, 2_000),
                value: 50,
                is_late_firing: false,
            },
        ]
    );
    assert_eq!(
        *late_out.borrow(),
        vec![(200, 99)],
        "truly late event past allowed_lateness_ms must route to side output"
    );

    let sliding_out = Rc::new(RefCell::new(Vec::new()));
    let (sp_tx, sp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (sw_tx, sw_rx) = local_mailbox::<StageMsg<MetricEv, ()>>(id_gen.next_id(), mb);
    let (ss_tx, ss_rx) = local_mailbox::<StageMsg<WindowedOutput<String, u64>, ()>>(id_gen.next_id(), mb);
    let sp_ref = LocalRef::new(sp_tx.clone());
    let sw_ref = LocalRef::new(sw_tx.clone());
    let ss_ref = LocalRef::new(ss_tx.clone());
    let (s_done_tx, s_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        sp_tx,
        sp_rx,
        ProducerActor::new(
            ScriptedProducer {
                steps: VecDeque::from([
                    ProduceOutput::Items(vec![
                        ev("k", 25, 1),
                        ev("k", 75, 2),
                        ev("k", 125, 4),
                    ]),
                    ProduceOutput::Complete,
                ]),
            },
            sw_ref.clone(),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        sw_tx,
        sw_rx,
        EventTimeWindowActor::new(
            SumAgg,
            ProducerUpstream::new(sp_ref),
            ss_ref,
            WindowConfig::new(WindowAssigner::Sliding {
                size_ms: 100,
                slide_ms: 50,
            })
            .with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ss_tx,
        ss_rx,
        BatchSinkActor::new(
            WindowSink {
                out: Rc::clone(&sliding_out),
            },
            NoopAcknowledger,
            StageUpstream::new(sw_ref),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(2),
            None,
        )
        .with_local_complete(s_done_tx),
    );
    let s_done = Rc::new(Cell::new(false));
    let s_done_c = Rc::clone(&s_done);
    sim.spawn_local(async move {
        assert!(s_done_rx.await.unwrap().is_ok());
        s_done_c.set(true);
    });
    sim.run_until_idle();
    assert!(s_done.get());
    assert_eq!(
        *sliding_out.borrow(),
        vec![
            WindowedOutput {
                key: String::from("k"),
                window: WindowBounds::new(0, 100),
                value: 3,
                is_late_firing: false,
            },
            WindowedOutput {
                key: String::from("k"),
                window: WindowBounds::new(50, 150),
                value: 6,
                is_late_firing: false,
            },
            WindowedOutput {
                key: String::from("k"),
                window: WindowBounds::new(100, 200),
                value: 4,
                is_late_firing: false,
            },
        ]
    );

    let session_out = Rc::new(RefCell::new(Vec::new()));
    let (ep_tx, ep_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (ew_tx, ew_rx) = local_mailbox::<StageMsg<MetricEv, ()>>(id_gen.next_id(), mb);
    let (es_tx, es_rx) = local_mailbox::<StageMsg<WindowedOutput<String, u64>, ()>>(id_gen.next_id(), mb);
    let ep_ref = LocalRef::new(ep_tx.clone());
    let ew_ref = LocalRef::new(ew_tx.clone());
    let es_ref = LocalRef::new(es_tx.clone());
    let (e_done_tx, e_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        ep_tx,
        ep_rx,
        ProducerActor::new(
            ScriptedProducer {
                steps: VecDeque::from([
                    ProduceOutput::Items(vec![
                        ev("u1", 100, 1),
                        ev("u1", 250, 4),
                        ev("u1", 180, 2),
                        ev("u1", 600, 10),
                    ]),
                    ProduceOutput::Complete,
                ]),
            },
            ew_ref.clone(),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ew_tx,
        ew_rx,
        EventTimeWindowActor::new(
            SumAgg,
            ProducerUpstream::new(ep_ref),
            es_ref,
            WindowConfig::new(WindowAssigner::Session { gap_ms: 100 })
                .with_watermark(WatermarkStrategy::BoundedOutOfOrderness {
                    max_out_of_orderness_ms: 150,
                })
                .with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        es_tx,
        es_rx,
        BatchSinkActor::new(
            WindowSink {
                out: Rc::clone(&session_out),
            },
            NoopAcknowledger,
            StageUpstream::new(ew_ref),
            BatchConfig::default().with_demand(4, 2).with_max_batch_size(2),
            None,
        )
        .with_local_complete(e_done_tx),
    );
    let e_done = Rc::new(Cell::new(false));
    let e_done_c = Rc::clone(&e_done);
    sim.spawn_local(async move {
        assert!(e_done_rx.await.unwrap().is_ok());
        e_done_c.set(true);
    });
    sim.run_until_idle();
    assert!(e_done.get());
    assert_eq!(
        *session_out.borrow(),
        vec![
            WindowedOutput {
                key: String::from("u1"),
                window: WindowBounds::new(100, 350),
                value: 7,
                is_late_firing: false,
            },
            WindowedOutput {
                key: String::from("u1"),
                window: WindowBounds::new(600, 700),
                value: 10,
                is_late_firing: false,
            },
        ],
        "out-of-order bridge event must merge two disjoint sessions into [100, 350) with sum=7"
    );

    let merged_out = Rc::new(RefCell::new(Vec::new()));
    let b1_steps = Rc::new(RefCell::new(VecDeque::from([
        ProduceOutput::ItemsWithWatermark {
            items: vec![ev("m", 100, 1)],
            watermark_ms: 500,
        },
        ProduceOutput::Pending,
    ])));

    struct DynamicQueueProd {
        steps: Rc<RefCell<VecDeque<ProduceOutput<MetricEv, ()>>>>,
    }
    impl StageProducer for DynamicQueueProd {
        type Item = MetricEv;
        type Ack = ();
        type Error = &'static str;

        async fn produce(
            &mut self,
            _demand: usize,
        ) -> Result<ProduceOutput<MetricEv, ()>, Self::Error> {
            Ok(self
                .steps
                .borrow_mut()
                .pop_front()
                .unwrap_or(ProduceOutput::Pending))
        }
    }

    let (m0_tx, m0_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (m1_tx, m1_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (mg_tx, mg_rx) = local_mailbox::<MergeMsg<MetricEv, ()>>(id_gen.next_id(), mb);
    let (mw_tx, mw_rx) = local_mailbox::<StageMsg<MetricEv, ()>>(id_gen.next_id(), mb);
    let (ms_tx, ms_rx) = local_mailbox::<StageMsg<WindowedOutput<String, u64>, ()>>(id_gen.next_id(), mb);
    let m0_ref = LocalRef::new(m0_tx.clone());
    let m1_ref = LocalRef::new(m1_tx.clone());
    let mg_ref = LocalRef::new(mg_tx.clone());
    let mw_ref = LocalRef::new(mw_tx.clone());
    let ms_ref = LocalRef::new(ms_tx.clone());
    let (m_done_tx, m_done_rx) = LocalReplyTo::channel();

    let b0_steps = Rc::new(RefCell::new(VecDeque::from([
        ProduceOutput::ItemsWithWatermark {
            items: vec![ev("m", 2_500, 100)],
            watermark_ms: 3_000,
        },
        ProduceOutput::Pending,
    ])));

    spawn_stage(
        &sim,
        &id_gen,
        m0_tx,
        m0_rx,
        ProducerActor::new(
            DynamicQueueProd {
                steps: Rc::clone(&b0_steps),
            },
            MergeBranchChannel::new(mg_ref.clone(), 0),
            StageConfig::default()
                .with_demand(4, 2)
                .with_poll_interval(Duration::from_secs(60)),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        m1_tx,
        m1_rx,
        ProducerActor::new(
            DynamicQueueProd {
                steps: Rc::clone(&b1_steps),
            },
            MergeBranchChannel::new(mg_ref.clone(), 1),
            StageConfig::default()
                .with_demand(4, 2)
                .with_poll_interval(Duration::from_secs(60)),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        mg_tx,
        mg_rx,
        MergeActor::new(
            vec![
                ProducerUpstream::new(m0_ref.clone()),
                ProducerUpstream::new(m1_ref.clone()),
            ],
            mw_ref.clone(),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        mw_tx,
        mw_rx,
        EventTimeWindowActor::new(
            SumAgg,
            MergeUpstream::new(mg_ref),
            ms_ref,
            WindowConfig::new(WindowAssigner::Tumbling { size_ms: 1_000 })
                .with_watermark(WatermarkStrategy::UpstreamOnly)
                .with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ms_tx,
        ms_rx,
        BatchSinkActor::new(
            WindowSink {
                out: Rc::clone(&merged_out),
            },
            NoopAcknowledger,
            StageUpstream::new(mw_ref),
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(1)
                .with_max_batch_timeout(Duration::ZERO),
            None,
        )
        .with_local_complete(m_done_tx),
    );

    sim.run_until_idle();
    assert!(
        merged_out.borrow().is_empty(),
        "merged watermark min(3000, 500) = 500 must NOT prematurely fire [0, 1000)"
    );

    b1_steps
        .borrow_mut()
        .push_back(ProduceOutput::ItemsWithWatermark {
            items: vec![ev("m", 900, 2)],
            watermark_ms: 1_100,
        });
    b1_steps.borrow_mut().push_back(ProduceOutput::Complete);
    m1_ref.try_tell(ProducerMsg::NotifyAvailable).unwrap();
    sim.run_until_idle();

    assert_eq!(
        *merged_out.borrow(),
        vec![
            WindowedOutput {
                key: String::from("m"),
                window: WindowBounds::new(0, 1_000),
                value: 3,
                is_late_firing: false,
            },
            WindowedOutput {
                key: String::from("m"),
                window: WindowBounds::new(2_000, 3_000),
                value: 100,
                is_late_firing: false,
            },
        ],
        "branch 1 advancing + completing must fire [0, 1000) with sum=3 and advance merged watermark to 3000 to fire [2000, 3000)"
    );

    b0_steps.borrow_mut().push_back(ProduceOutput::Complete);
    m0_ref.try_tell(ProducerMsg::NotifyAvailable).unwrap();
    let m_done = Rc::new(Cell::new(false));
    let m_done_c = Rc::clone(&m_done);
    sim.spawn_local(async move {
        assert!(m_done_rx.await.unwrap().is_ok());
        m_done_c.set(true);
    });
    sim.run_until_idle();
    assert!(m_done.get());
}

#[cfg(feature = "stream")]
#[test]
fn stream_dsl_fused_combinators_take_sliding_scan_dedup_and_infinite_cancel() {
    use actor_core::{
        AckStatus, BatchAcknowledger, BatchConfig, FlowBuilder, NoopAcknowledger, ProduceOutput,
        StageBatchSink, StageConfig, StageProducer, StreamEnvelope, StreamSource,
    };

    struct VecSink<T> {
        items: Rc<RefCell<Vec<(u64, T)>>>,
    }
    impl<T: 'static> StageBatchSink for VecSink<T> {
        type Item = T;
        type Error = Infallible;

        async fn flush_batch(&mut self, batch_key: u64, items: Vec<T>) -> Result<(), Infallible> {
            let mut out = self.items.borrow_mut();
            for item in items {
                out.push((batch_key, item));
            }
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    let out_a = Rc::new(RefCell::new(Vec::new()));
    let mut handle_a = StreamSource::from_iter(1u64..)
        .filter(|x| x % 2 == 0)
        .skip(1)
        .map(|x| x * 10)
        .scan(0u64, |acc, v| {
            *acc += v;
            *acc
        })
        .take(4)
        .with_producer_config(StageConfig::default().with_demand(4, 2))
        .with_processor_config(StageConfig::default().with_demand(4, 2))
        .run_on(
            sim.clone(),
            NoCatchBoundary,
            Rc::clone(&id_gen),
            VecSink {
                items: Rc::clone(&out_a),
            },
            NoopAcknowledger,
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(2)
                .with_max_batch_timeout(Duration::ZERO),
        );

    let done_a = Rc::new(Cell::new(false));
    let done_a_c = Rc::clone(&done_a);
    sim.spawn_local(async move {
        assert!(handle_a.wait_complete().await.unwrap().is_ok());
        done_a_c.set(true);
    });
    sim.run_until_idle();
    assert!(done_a.get(), "infinite source with .take(4) must cancel upstream and complete");
    let vals_a: Vec<u64> = out_a.borrow().iter().map(|(_, v)| *v).collect();
    assert_eq!(vals_a, vec![40, 100, 180, 280]);

    let reusable_flow = FlowBuilder::<actor_core::IdentityFlow<u64, ()>>::identity()
        .dedup_consecutive()
        .sliding(3, 2);
    let out_b = Rc::new(RefCell::new(Vec::new()));
    let mut handle_b = StreamSource::from_iter([1u64, 1, 2, 3, 3, 4])
        .via(reusable_flow)
        .run_on(
            sim.clone(),
            NoCatchBoundary,
            Rc::clone(&id_gen),
            VecSink {
                items: Rc::clone(&out_b),
            },
            NoopAcknowledger,
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(2)
                .with_max_batch_timeout(Duration::ZERO),
        );
    let done_b = Rc::new(Cell::new(false));
    let done_b_c = Rc::clone(&done_b);
    sim.spawn_local(async move {
        assert!(handle_b.wait_complete().await.unwrap().is_ok());
        done_b_c.set(true);
    });
    sim.run_until_idle();
    assert!(done_b.get());
    let vals_b: Vec<Vec<u64>> = out_b.borrow().iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(
        vals_b,
        vec![vec![1, 2, 3], vec![3, 4]],
        "sliding(3, 2) must flush trailing unemitted items on EOF"
    );

    let out_grouped = Rc::new(RefCell::new(Vec::new()));
    let mut handle_grouped = StreamSource::from_iter(1u64..)
        .take(5)
        .grouped(2)
        .run_on(
            sim.clone(),
            NoCatchBoundary,
            Rc::clone(&id_gen),
            VecSink {
                items: Rc::clone(&out_grouped),
            },
            NoopAcknowledger,
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(2)
                .with_max_batch_timeout(Duration::ZERO),
        );
    let done_g = Rc::new(Cell::new(false));
    let done_g_c = Rc::clone(&done_g);
    sim.spawn_local(async move {
        assert!(handle_grouped.wait_complete().await.unwrap().is_ok());
        done_g_c.set(true);
    });
    sim.run_until_idle();
    assert!(done_g.get());
    let vals_g: Vec<Vec<u64>> = out_grouped.borrow().iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(
        vals_g,
        vec![vec![1, 2], vec![3, 4], vec![5]],
        "take(5).grouped(2) must flush trailing partial chunk [5] on early completion"
    );

    let out_exact = Rc::new(RefCell::new(Vec::new()));
    let mut handle_exact = StreamSource::from_iter(1u64..=4)
        .sliding(3, 1)
        .run_on(
            sim.clone(),
            NoCatchBoundary,
            Rc::clone(&id_gen),
            VecSink {
                items: Rc::clone(&out_exact),
            },
            NoopAcknowledger,
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(2)
                .with_max_batch_timeout(Duration::ZERO),
        );
    let done_e = Rc::new(Cell::new(false));
    let done_e_c = Rc::clone(&done_e);
    sim.spawn_local(async move {
        assert!(handle_exact.wait_complete().await.unwrap().is_ok());
        done_e_c.set(true);
    });
    sim.run_until_idle();
    assert!(done_e.get());
    let vals_e: Vec<Vec<u64>> = out_exact.borrow().iter().map(|(_, v)| v.clone()).collect();
    assert_eq!(
        vals_e,
        vec![vec![1, 2, 3], vec![2, 3, 4]],
        "sliding(3, 1) must NOT emit duplicate trailing slice when all items were already emitted"
    );

    struct AckedProducer {
        next: u64,
        end: u64,
    }
    impl StageProducer for AckedProducer {
        type Item = u64;
        type Ack = u64;
        type Error = Infallible;

        async fn produce(&mut self, demand: usize) -> Result<ProduceOutput<u64, u64>, Infallible> {
            if self.next > self.end {
                return Ok(ProduceOutput::Complete);
            }
            let mut batch = Vec::new();
            for _ in 0..demand.max(1) {
                if self.next > self.end {
                    break;
                }
                let v = self.next;
                self.next += 1;
                batch.push(StreamEnvelope::with_ack(v, v));
            }
            Ok(ProduceOutput::Items(batch))
        }
    }

    struct RecordingAck {
        events: Rc<RefCell<Vec<(u64, bool)>>>,
    }
    impl BatchAcknowledger<u64> for RecordingAck {
        async fn on_ack(&mut self, acks: Vec<(u64, AckStatus)>) {
            let mut out = self.events.borrow_mut();
            for (id, status) in acks {
                out.push((id, matches!(status, AckStatus::Filtered)));
            }
        }

        async fn on_nack(&mut self, _nacks: Vec<(u64, String)>) {}
    }

    let ack_log = Rc::new(RefCell::new(Vec::new()));
    let out_c = Rc::new(RefCell::new(Vec::new()));
    let mut handle_c = StreamSource::from_producer(AckedProducer { next: 1, end: 6 })
        .filter(|x| *x != 2)
        .filter_map(|x| if x == 4 { None } else { Some(x) })
        .flat_map(|x| [x, x * 10])
        .take_while(|x| *x < 50)
        .batch_by(|x| x % 2)
        .with_event_time(|x| x * 100)
        .run_on(
            sim.clone(),
            NoCatchBoundary,
            Rc::clone(&id_gen),
            VecSink {
                items: Rc::clone(&out_c),
            },
            RecordingAck {
                events: Rc::clone(&ack_log),
            },
            BatchConfig::default()
                .with_demand(8, 4)
                .with_max_batch_size(4)
                .with_max_batch_timeout(Duration::ZERO),
        );
    let done_c = Rc::new(Cell::new(false));
    let done_c_c = Rc::clone(&done_c);
    sim.spawn_local(async move {
        assert!(handle_c.wait_complete().await.unwrap().is_ok());
        done_c_c.set(true);
    });
    sim.run_until_idle();
    assert!(done_c.get());

    let pairs_c = out_c.borrow().clone();
    let evens: Vec<u64> = pairs_c.iter().filter(|(k, _)| *k == 0).map(|(_, v)| *v).collect();
    let odds: Vec<u64> = pairs_c.iter().filter(|(k, _)| *k == 1).map(|(_, v)| *v).collect();
    assert_eq!(evens, vec![10, 30]);
    assert_eq!(odds, vec![1, 3, 5]);
    let filtered_ids: Vec<u64> = ack_log
        .borrow()
        .iter()
        .filter(|(_, is_filtered)| *is_filtered)
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(filtered_ids, vec![2, 4], "filter and filter_map must preserve Broadway acks");
}

#[cfg(feature = "stream")]
#[test]
fn stream_ops_zip_concat_conflate_extrapolate_source_queue_and_restart_producer() {
    use std::collections::VecDeque;
    use std::pin::Pin;
    use actor_core::{
        BatchConfig, BatchSinkActor, ConcatActor, ConflateActor, ExtrapolateActor, IterProducer,
        LocalMailboxRx, LocalMailboxTx, MergeBranchChannel, MergeMsg, MergeUpstream,
        NoopAcknowledger, ProduceOutput, ProducerActor, ProducerMsg, ProducerUpstream,
        QueueOfferError, QueueOverflowPolicy, RestartProducer, RestartSourceConfig, RunnerHooks,
        StageBatchSink, StageConfig, StageMsg, StageProducer, StageUpstream, StreamEnvelope,
        SystemSignal, UpstreamControl, ZipActor, ZipLeftChannel, ZipMsg, ZipRightChannel,
        ZipUpstream, local_source_queue,
    };

    fn spawn_stage<A: Actor>(
        sim: &SimRuntime,
        id_gen: &Rc<ActorIdGenerator>,
        tx: LocalMailboxTx<A::Msg>,
        rx: LocalMailboxRx<A::Msg>,
        actor: A,
    ) {
        let id = tx.actor_id();
        let addr = LocalRef::new(tx.clone());
        let sig: Rc<dyn Fn(SystemSignal)> = Rc::new(move |s| {
            let _ = tx.send_system(s);
        });
        let mut opt = Some(actor);
        let sim_run = sim.clone();
        let gen_clone = Rc::clone(id_gen);
        sim.spawn_local(async move {
            let _ = run_actor(
                id,
                move || opt.take().expect("ops test stage spawns once"),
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

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let mb = MailboxConfig::bounded(64);

    struct RecordingDown<T, A, Up> {
        up: Up,
        items: Rc<RefCell<Vec<T>>>,
        watermarks: Rc<RefCell<Vec<u64>>>,
        completed: Rc<Cell<bool>>,
        demand_step: usize,
        _ack: std::marker::PhantomData<A>,
    }
    impl<T: 'static, A: 'static, Up: UpstreamControl> Actor for RecordingDown<T, A, Up> {
        type Msg = StageMsg<T, A>;
        type Error = Infallible;

        async fn on_start(&mut self, _ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            let _ = self.up.try_send_demand(self.demand_step);
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: StageMsg<T, A>,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                StageMsg::Batch(batch) => {
                    let n = batch.len();
                    let mut out = self.items.borrow_mut();
                    for env in batch {
                        out.push(env.payload);
                    }
                    let _ = self.up.try_send_demand(n);
                }
                StageMsg::Watermark(wm) => {
                    self.watermarks.borrow_mut().push(wm);
                }
                StageMsg::Complete => {
                    self.completed.set(true);
                    ctx.stop();
                }
                StageMsg::Cancel => ctx.stop(),
                _ => {}
            }
            Ok(())
        }
    }

    struct WmProd {
        steps: VecDeque<ProduceOutput<u64, ()>>,
    }
    impl StageProducer for WmProd {
        type Item = u64;
        type Ack = ();
        type Error = Infallible;

        async fn produce(&mut self, _demand: usize) -> Result<ProduceOutput<u64, ()>, Infallible> {
            Ok(self.steps.pop_front().unwrap_or(ProduceOutput::Complete))
        }
    }

    let (zl_tx, zl_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (zr_tx, zr_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (zp_tx, zp_rx) = local_mailbox::<ZipMsg<u64, u64, (), ()>>(id_gen.next_id(), mb);
    let (zd_tx, zd_rx) = local_mailbox::<StageMsg<(u64, u64), ((), ())>>(id_gen.next_id(), mb);
    let zl_ref = LocalRef::new(zl_tx.clone());
    let zr_ref = LocalRef::new(zr_tx.clone());
    let zp_ref = LocalRef::new(zp_tx.clone());
    let zd_ref = LocalRef::new(zd_tx.clone());
    let zip_items = Rc::new(RefCell::new(Vec::new()));
    let zip_wms = Rc::new(RefCell::new(Vec::new()));
    let zip_done = Rc::new(Cell::new(false));

    spawn_stage(
        &sim,
        &id_gen,
        zl_tx,
        zl_rx,
        ProducerActor::new(
            WmProd {
                steps: VecDeque::from([
                    ProduceOutput::ItemsWithWatermark {
                        items: vec![StreamEnvelope::new(1), StreamEnvelope::new(2)],
                        watermark_ms: 150,
                    },
                    ProduceOutput::ItemsWithWatermark {
                        items: vec![StreamEnvelope::new(3)],
                        watermark_ms: 300,
                    },
                    ProduceOutput::Complete,
                ]),
            },
            ZipLeftChannel::new(zp_ref.clone()),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        zr_tx,
        zr_rx,
        ProducerActor::new(
            WmProd {
                steps: VecDeque::from([
                    ProduceOutput::ItemsWithWatermark {
                        items: vec![
                            StreamEnvelope::new(10),
                            StreamEnvelope::new(11),
                            StreamEnvelope::new(12),
                            StreamEnvelope::new(13),
                        ],
                        watermark_ms: 200,
                    },
                    ProduceOutput::Items(vec![StreamEnvelope::new(14)]),
                ]),
            },
            ZipRightChannel::new(zp_ref.clone()),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        zp_tx,
        zp_rx,
        ZipActor::new(
            ProducerUpstream::new(zl_ref),
            ProducerUpstream::new(zr_ref.clone()),
            zd_ref,
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        zd_tx,
        zd_rx,
        RecordingDown {
            up: ZipUpstream::new(zp_ref),
            items: Rc::clone(&zip_items),
            watermarks: Rc::clone(&zip_wms),
            completed: Rc::clone(&zip_done),
            demand_step: 4,
            _ack: std::marker::PhantomData,
        },
    );
    sim.run_until_idle();
    assert!(zip_done.get(), "ZipActor must complete when shorter upstream finishes");
    assert_eq!(*zip_items.borrow(), vec![(1, 10), (2, 11), (3, 12)]);
    assert_eq!(
        *zip_wms.borrow(),
        vec![150, 200],
        "ZipActor must align watermark to min(left_wm, right_wm)"
    );
    assert!(
        zr_ref.try_tell(ProducerMsg::NotifyAvailable).is_err(),
        "ZipActor must cancel remaining longer upstream on completion"
    );

    struct CountingIterProd {
        items: VecDeque<u64>,
        pulls: Rc<Cell<usize>>,
        gate_done: Rc<Cell<bool>>,
        saw_early_pull: Rc<Cell<bool>>,
    }
    impl StageProducer for CountingIterProd {
        type Item = u64;
        type Ack = ();
        type Error = Infallible;

        async fn produce(&mut self, demand: usize) -> Result<ProduceOutput<u64, ()>, Infallible> {
            self.pulls.set(self.pulls.get() + 1);
            if !self.gate_done.get() {
                self.saw_early_pull.set(true);
            }
            if self.items.is_empty() {
                return Ok(ProduceOutput::Complete);
            }
            let mut out = Vec::new();
            for _ in 0..demand.max(1) {
                if let Some(v) = self.items.pop_front() {
                    out.push(StreamEnvelope::new(v));
                } else {
                    break;
                }
            }
            Ok(ProduceOutput::Items(out))
        }
    }

    struct FlagOnCompleteProd {
        items: VecDeque<u64>,
        done_flag: Rc<Cell<bool>>,
    }
    impl StageProducer for FlagOnCompleteProd {
        type Item = u64;
        type Ack = ();
        type Error = Infallible;

        async fn produce(&mut self, demand: usize) -> Result<ProduceOutput<u64, ()>, Infallible> {
            if self.items.is_empty() {
                self.done_flag.set(true);
                return Ok(ProduceOutput::Complete);
            }
            let mut out = Vec::new();
            for _ in 0..demand.max(1) {
                if let Some(v) = self.items.pop_front() {
                    out.push(StreamEnvelope::new(v));
                } else {
                    break;
                }
            }
            Ok(ProduceOutput::Items(out))
        }
    }

    let b0_done = Rc::new(Cell::new(false));
    let b2_pulls = Rc::new(Cell::new(0usize));
    let b2_early = Rc::new(Cell::new(false));
    let (c0_tx, c0_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (c1_tx, c1_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (c2_tx, c2_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (cc_tx, cc_rx) = local_mailbox::<MergeMsg<u64, ()>>(id_gen.next_id(), mb);
    let (cd_tx, cd_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let c0_ref = LocalRef::new(c0_tx.clone());
    let c1_ref = LocalRef::new(c1_tx.clone());
    let c2_ref = LocalRef::new(c2_tx.clone());
    let cc_ref = LocalRef::new(cc_tx.clone());
    let cd_ref = LocalRef::new(cd_tx.clone());
    let concat_items = Rc::new(RefCell::new(Vec::new()));
    let concat_wms = Rc::new(RefCell::new(Vec::new()));
    let concat_done = Rc::new(Cell::new(false));

    spawn_stage(
        &sim,
        &id_gen,
        c0_tx,
        c0_rx,
        ProducerActor::new(
            FlagOnCompleteProd {
                items: VecDeque::from([1, 2, 3]),
                done_flag: Rc::clone(&b0_done),
            },
            MergeBranchChannel::new(cc_ref.clone(), 0),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        c1_tx,
        c1_rx,
        ProducerActor::new(
            IterProducer::new(core::iter::empty::<u64>()),
            MergeBranchChannel::new(cc_ref.clone(), 1),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        c2_tx,
        c2_rx,
        ProducerActor::new(
            CountingIterProd {
                items: VecDeque::from([4, 5]),
                pulls: Rc::clone(&b2_pulls),
                gate_done: Rc::clone(&b0_done),
                saw_early_pull: Rc::clone(&b2_early),
            },
            MergeBranchChannel::new(cc_ref.clone(), 2),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        cc_tx,
        cc_rx,
        ConcatActor::new(
            vec![
                ProducerUpstream::new(c0_ref),
                ProducerUpstream::new(c1_ref),
                ProducerUpstream::new(c2_ref),
            ],
            cd_ref,
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        cd_tx,
        cd_rx,
        RecordingDown {
            up: MergeUpstream::new(cc_ref),
            items: Rc::clone(&concat_items),
            watermarks: Rc::clone(&concat_wms),
            completed: Rc::clone(&concat_done),
            demand_step: 4,
            _ack: std::marker::PhantomData,
        },
    );
    sim.run_until_idle();
    assert!(concat_done.get());
    assert_eq!(*concat_items.borrow(), vec![1, 2, 3, 4, 5]);
    assert!(
        !b2_early.get() && b2_pulls.get() > 0,
        "ConcatActor must NOT pull later branch before earlier branch completes"
    );

    struct SlowPullDown<Up> {
        up: Up,
        events: Rc<RefCell<Vec<(bool, u64)>>>,
        completed: Rc<Cell<bool>>,
    }
    impl<Up: UpstreamControl> Actor for SlowPullDown<Up> {
        type Msg = StageMsg<u64, ()>;
        type Error = Infallible;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            ctx.schedule_once_keyed(
                "pull",
                Duration::from_millis(20),
                StageMsg::FlushTimeout {
                    batch_key: 0,
                    epoch: 0,
                },
            );
            Ok(())
        }

        async fn handle(
            &mut self,
            msg: StageMsg<u64, ()>,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                StageMsg::FlushTimeout { .. } => {
                    let _ = self.up.try_send_demand(1);
                }
                StageMsg::Batch(items) => {
                    let mut log = self.events.borrow_mut();
                    for env in items {
                        log.push((false, env.payload));
                    }
                    ctx.schedule_once_keyed(
                        "pull",
                        Duration::from_millis(20),
                        StageMsg::FlushTimeout {
                            batch_key: 0,
                            epoch: 0,
                        },
                    );
                }
                StageMsg::Watermark(wm) => {
                    self.events.borrow_mut().push((true, wm));
                }
                StageMsg::Complete => {
                    self.completed.set(true);
                    ctx.stop();
                }
                StageMsg::Cancel => ctx.stop(),
                _ => {}
            }
            Ok(())
        }
    }

    let (fp_tx, fp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (cf_tx, cf_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let (sd_tx, sd_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let fp_ref = LocalRef::new(fp_tx.clone());
    let cf_ref = LocalRef::new(cf_tx.clone());
    let sd_ref = LocalRef::new(sd_tx.clone());
    let conflate_log = Rc::new(RefCell::new(Vec::new()));
    let conflate_done = Rc::new(Cell::new(false));

    spawn_stage(
        &sim,
        &id_gen,
        fp_tx,
        fp_rx,
        ProducerActor::new(
            WmProd {
                steps: VecDeque::from([
                    ProduceOutput::ItemsWithWatermark {
                        items: (1u64..=10).map(StreamEnvelope::new).collect(),
                        watermark_ms: 999,
                    },
                    ProduceOutput::Complete,
                ]),
            },
            cf_ref.clone(),
            StageConfig::default().with_demand(16, 4),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        cf_tx,
        cf_rx,
        ConflateActor::new(
            |x: u64| x,
            |acc: u64, x: u64| acc + x,
            ProducerUpstream::new(fp_ref),
            sd_ref,
            StageConfig::default().with_demand(16, 4),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        sd_tx,
        sd_rx,
        SlowPullDown {
            up: StageUpstream::new(cf_ref),
            events: Rc::clone(&conflate_log),
            completed: Rc::clone(&conflate_done),
        },
    );
    sim.run_until_idle();
    assert!(!conflate_done.get(), "summary must wait until slow consumer asks");
    assert!(
        conflate_log.borrow().is_empty(),
        "watermark must NOT overtake buffered conflated summary"
    );
    sim.advance(Duration::from_millis(25));
    sim.run_until_idle();
    assert!(conflate_done.get());
    assert_eq!(
        *conflate_log.borrow(),
        vec![(false, 55), (true, 999)],
        "ConflateActor must fold 1..=10 into single summary 55 followed by watermark 999"
    );

    let ext_steps = Rc::new(RefCell::new(VecDeque::from([
        ProduceOutput::Items(vec![StreamEnvelope::new(10u64)]),
        ProduceOutput::Pending,
    ])));
    struct DynProd {
        steps: Rc<RefCell<VecDeque<ProduceOutput<u64, ()>>>>,
    }
    impl StageProducer for DynProd {
        type Item = u64;
        type Ack = ();
        type Error = Infallible;

        async fn produce(&mut self, _demand: usize) -> Result<ProduceOutput<u64, ()>, Infallible> {
            Ok(self
                .steps
                .borrow_mut()
                .pop_front()
                .unwrap_or(ProduceOutput::Pending))
        }
    }

    let (ep_tx, ep_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (ex_tx, ex_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let (ed_tx, ed_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let ep_ref = LocalRef::new(ep_tx.clone());
    let ex_ref = LocalRef::new(ex_tx.clone());
    let ed_ref = LocalRef::new(ed_tx.clone());
    let ext_items = Rc::new(RefCell::new(Vec::new()));
    let ext_wms = Rc::new(RefCell::new(Vec::new()));
    let ext_done = Rc::new(Cell::new(false));

    spawn_stage(
        &sim,
        &id_gen,
        ep_tx,
        ep_rx,
        ProducerActor::new(
            DynProd {
                steps: Rc::clone(&ext_steps),
            },
            ex_ref.clone(),
            StageConfig::default()
                .with_demand(4, 2)
                .with_poll_interval(Duration::from_secs(60)),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ex_tx,
        ex_rx,
        ExtrapolateActor::new(
            None,
            |prev: &u64| prev + 1,
            ProducerUpstream::new(ep_ref.clone()),
            ed_ref,
            Duration::from_millis(10),
            StageConfig::default().with_demand(4, 2),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        ed_tx,
        ed_rx,
        RecordingDown {
            up: StageUpstream::new(ex_ref),
            items: Rc::clone(&ext_items),
            watermarks: Rc::clone(&ext_wms),
            completed: Rc::clone(&ext_done),
            demand_step: 8,
            _ack: std::marker::PhantomData,
        },
    );
    sim.run_until_idle();
    assert_eq!(*ext_items.borrow(), vec![10]);
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();
    assert_eq!(*ext_items.borrow(), vec![10, 11, 12, 13]);

    ext_steps.borrow_mut().push_back(ProduceOutput::Complete);
    ep_ref.try_tell(ProducerMsg::NotifyAvailable).unwrap();
    sim.run_until_idle();
    assert!(ext_done.get());
    let count_at_eof = ext_items.borrow().len();
    sim.advance(Duration::from_millis(50));
    sim.run_until_idle();
    assert_eq!(
        ext_items.borrow().len(),
        count_at_eof,
        "ExtrapolateActor must stop synthesizing after upstream Complete"
    );

    let (queue, mut q_prod) = local_source_queue::<u64, ()>(2, QueueOverflowPolicy::Backpressure);
    queue.try_offer(StreamEnvelope::new(1)).unwrap();
    queue.try_offer(StreamEnvelope::new(2)).unwrap();
    assert!(matches!(
        queue.try_offer(StreamEnvelope::new(3)),
        Err(QueueOfferError::Full(_))
    ));

    let wake_a = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let wake_b = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let wa = {
        let f = std::sync::Arc::clone(&wake_a);
        make_flag_waker(move || {
            f.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        })
    };
    let wb = {
        let f = std::sync::Arc::clone(&wake_b);
        make_flag_waker(move || {
            f.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        })
    };
    let mut cx_a = Context::from_waker(&wa);
    let mut cx_b = Context::from_waker(&wb);
    let mut fut_a = queue.offer(StreamEnvelope::new(100));
    let mut fut_b = queue.offer(StreamEnvelope::new(200));
    assert!(Pin::new(&mut fut_a).poll(&mut cx_a).is_pending());
    assert!(Pin::new(&mut fut_b).poll(&mut cx_b).is_pending());

    let pulled = Rc::new(RefCell::new(Vec::new()));
    let pulled_c = Rc::clone(&pulled);
    sim.spawn_local(async move {
        if let Ok(ProduceOutput::Items(items)) = q_prod.produce(1).await {
            pulled_c.borrow_mut().extend(items.into_iter().map(|e| e.payload));
        }
        drop(q_prod);
    });
    sim.run_until_idle();
    assert_eq!(*pulled.borrow(), vec![1]);
    assert!(wake_a.load(std::sync::atomic::Ordering::SeqCst) >= 1);

    let (queue2, mut q_prod2) = local_source_queue::<u64, ()>(2, QueueOverflowPolicy::Backpressure);
    queue2.try_offer(StreamEnvelope::new(10)).unwrap();
    queue2.try_offer(StreamEnvelope::new(20)).unwrap();
    let w1_flag = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let w2_flag = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let w1 = {
        let f = std::sync::Arc::clone(&w1_flag);
        make_flag_waker(move || {
            f.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        })
    };
    let w2 = {
        let f = std::sync::Arc::clone(&w2_flag);
        make_flag_waker(move || {
            f.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        })
    };
    let mut cx1 = Context::from_waker(&w1);
    let mut cx2 = Context::from_waker(&w2);
    let mut offer1 = queue2.offer(StreamEnvelope::new(30));
    let mut offer2 = queue2.offer(StreamEnvelope::new(40));
    assert!(Pin::new(&mut offer1).poll(&mut cx1).is_pending());
    assert!(Pin::new(&mut offer2).poll(&mut cx2).is_pending());
    let mut pull_fut = core::pin::pin!(q_prod2.produce(1));
    assert!(pull_fut.as_mut().poll(&mut cx1).is_ready());
    assert_eq!(w1_flag.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(w2_flag.load(std::sync::atomic::Ordering::SeqCst), 0);
    drop(offer1);
    assert_eq!(
        w2_flag.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "dropping woken offer1 must hand off wakeup to parked offer2"
    );
    assert!(matches!(Pin::new(&mut offer2).poll(&mut cx2), Poll::Ready(Ok(()))));
    queue2.complete();
    assert!(matches!(
        queue2.try_offer(StreamEnvelope::new(99)),
        Err(QueueOfferError::Closed(_))
    ));

    let (q_old, mut p_old) = local_source_queue::<u64, ()>(2, QueueOverflowPolicy::DropOldest);
    q_old.try_offer(StreamEnvelope::new(1)).unwrap();
    q_old.try_offer(StreamEnvelope::new(2)).unwrap();
    q_old.try_offer(StreamEnvelope::new(3)).unwrap();
    let old_out = Rc::new(RefCell::new(Vec::new()));
    let old_out_c = Rc::clone(&old_out);
    sim.spawn_local(async move {
        if let Ok(ProduceOutput::Items(items)) = p_old.produce(4).await {
            old_out_c.borrow_mut().extend(items.into_iter().map(|e| e.payload));
        }
    });
    sim.run_until_idle();
    assert_eq!(*old_out.borrow(), vec![2, 3], "DropOldest must evict oldest item 1");

    let (q_new, mut p_new) = local_source_queue::<u64, ()>(2, QueueOverflowPolicy::DropNewest);
    q_new.try_offer(StreamEnvelope::new(1)).unwrap();
    q_new.try_offer(StreamEnvelope::new(2)).unwrap();
    q_new.try_offer(StreamEnvelope::new(3)).unwrap();
    let new_out = Rc::new(RefCell::new(Vec::new()));
    let new_out_c = Rc::clone(&new_out);
    sim.spawn_local(async move {
        if let Ok(ProduceOutput::Items(items)) = p_new.produce(4).await {
            new_out_c.borrow_mut().extend(items.into_iter().map(|e| e.payload));
        }
    });
    sim.run_until_idle();
    assert_eq!(*new_out.borrow(), vec![1, 2], "DropNewest must discard item 3");

    let (q_fail, mut p_fail) = local_source_queue::<u64, ()>(2, QueueOverflowPolicy::Backpressure);
    q_fail.fail("queue-failed");
    let new_res = Rc::new(RefCell::new(None));
    let new_res_c = Rc::clone(&new_res);
    sim.spawn_local(async move {
        *new_res_c.borrow_mut() = Some(p_fail.produce(4).await);
    });
    sim.run_until_idle();
    assert!(
        matches!(&*new_res.borrow(), Some(Err(r)) if r == "queue-failed"),
        "fail() must propagate error to producer"
    );

    let attempts = Rc::new(Cell::new(0usize));
    let attempts_c = Rc::clone(&attempts);
    struct FlakyInner {
        attempt: usize,
        emitted: bool,
    }
    impl StageProducer for FlakyInner {
        type Item = u64;
        type Ack = ();
        type Error = &'static str;

        async fn produce(&mut self, _demand: usize) -> Result<ProduceOutput<u64, ()>, &'static str> {
            if self.attempt <= 2 {
                return Err("transient");
            }
            if !self.emitted {
                self.emitted = true;
                return Ok(ProduceOutput::Items(vec![
                    StreamEnvelope::new(42),
                    StreamEnvelope::new(43),
                ]));
            }
            Ok(ProduceOutput::Complete)
        }
    }

    struct VecSinkSimple {
        out: Rc<RefCell<Vec<u64>>>,
    }
    impl StageBatchSink for VecSinkSimple {
        type Item = u64;
        type Error = Infallible;

        async fn flush_batch(&mut self, _key: u64, items: Vec<u64>) -> Result<(), Infallible> {
            self.out.borrow_mut().extend(items);
            Ok(())
        }
    }

    let restart_prod = RestartProducer::new(
        move || {
            let n = attempts_c.get() + 1;
            attempts_c.set(n);
            FlakyInner {
                attempt: n,
                emitted: false,
            }
        },
        sim.clone(),
        RestartSourceConfig::new(Duration::from_millis(10), Duration::from_millis(100), Some(3)),
    );
    let restart_out = Rc::new(RefCell::new(Vec::new()));
    let (rp_tx, rp_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (rs_tx, rs_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let rp_ref = LocalRef::new(rp_tx.clone());
    let rs_ref = LocalRef::new(rs_tx.clone());
    let (r_done_tx, r_done_rx) = LocalReplyTo::channel();

    spawn_stage(
        &sim,
        &id_gen,
        rp_tx,
        rp_rx,
        ProducerActor::new(restart_prod, rs_ref, StageConfig::default().with_demand(4, 2)),
    );
    spawn_stage(
        &sim,
        &id_gen,
        rs_tx,
        rs_rx,
        BatchSinkActor::new(
            VecSinkSimple {
                out: Rc::clone(&restart_out),
            },
            NoopAcknowledger,
            ProducerUpstream::new(rp_ref),
            BatchConfig::default()
                .with_demand(4, 2)
                .with_max_batch_size(2)
                .with_max_batch_timeout(Duration::ZERO),
            None,
        )
        .with_local_complete(r_done_tx),
    );

    let r_done = Rc::new(Cell::new(false));
    let r_done_c = Rc::clone(&r_done);
    sim.spawn_local(async move {
        assert!(r_done_rx.await.unwrap().is_ok());
        r_done_c.set(true);
    });
    sim.run_until_idle();
    assert_eq!(attempts.get(), 1, "first failure enters 10ms backoff");
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();
    assert_eq!(attempts.get(), 2, "second failure enters 20ms exponential backoff");
    sim.advance(Duration::from_millis(15));
    sim.run_until_idle();
    assert_eq!(attempts.get(), 2, "must still be waiting during 20ms backoff");
    sim.advance(Duration::from_millis(5));
    sim.run_until_idle();
    assert_eq!(attempts.get(), 3);
    assert!(r_done.get());
    assert_eq!(*restart_out.borrow(), vec![42, 43]);

    let fail_count = Rc::new(Cell::new(0usize));
    let fail_count_c = Rc::clone(&fail_count);
    let mut cap_prod = RestartProducer::new(
        move || {
            fail_count_c.set(fail_count_c.get() + 1);
            FlakyInner {
                attempt: 1,
                emitted: false,
            }
        },
        sim.clone(),
        RestartSourceConfig::new(Duration::from_millis(10), Duration::from_millis(100), Some(1)),
    );
    let cap_err = Rc::new(RefCell::new(None));
    let cap_err_c = Rc::clone(&cap_err);
    sim.spawn_local(async move {
        *cap_err_c.borrow_mut() = Some(cap_prod.produce(1).await);
    });
    sim.run_until_idle();
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();
    assert_eq!(fail_count.get(), 2, "1 initial attempt + 1 allowed restart");
    assert!(matches!(*cap_err.borrow(), Some(Err("transient"))));
}

/// Verifies strict W3C Trace Context Level 1 (`traceparent`) parsing, formatting,
/// 25-byte binary codec, wire header `WIRE_FLAG_TRACE_CONTEXT` round-trips, zero
/// overhead when trace is absent, and 20,000-iteration hostile UTF-8 & wire fuzzing.
#[test]
fn w3c_traceparent_parse_format_wire_roundtrip_and_hostile_utf8_fuzz() {
    use actor_core::{
        CorrelationId, DEFAULT_REMOTE_MAX_FRAME_BYTES, RegionId, RouteEpoch, SpanId,
        TRACE_CONTEXT_WIRE_LEN, TabletId, TellMode, TraceContext, TraceError, TraceFlags, TraceId,
        WIRE_FLAG_TRACE_CONTEXT, WireError, WireFrame, decode_frame_header,
        decode_frame_with_trace, encode_frame, encode_frame_with_trace,
    };

    let sample = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let tc = TraceContext::parse_traceparent(sample).expect("valid W3C traceparent");
    assert_eq!(tc.trace_id.to_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(tc.parent_id.to_hex(), "00f067aa0ba902b7");
    assert_eq!(tc.trace_flags, TraceFlags::SAMPLED);
    assert!(tc.trace_flags.is_sampled());
    assert_eq!(tc.to_traceparent(), sample);
    assert_eq!(format!("{tc}"), sample);
    assert_eq!(sample.parse::<TraceContext>(), Ok(tc));

    let raw = tc.to_bytes();
    assert_eq!(raw.len(), TRACE_CONTEXT_WIRE_LEN);
    assert_eq!(TraceContext::from_bytes(&raw), Ok(tc));

    let child = tc.child(0xdead_beef_cafe_babe);
    assert_eq!(child.trace_id, tc.trace_id);
    assert_ne!(child.parent_id, tc.parent_id);
    assert_eq!(child.trace_flags, tc.trace_flags);

    let future = "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-future-ext-123";
    let parsed_future = TraceContext::parse_traceparent(future).expect("forward-compat version 01");
    assert_eq!(parsed_future.trace_id, tc.trace_id);
    assert_eq!(parsed_future.parent_id, tc.parent_id);
    assert!(!parsed_future.trace_flags.is_sampled());

    assert_eq!(
        TraceContext::parse_traceparent(
            "00-4BF92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        ),
        Err(TraceError::InvalidHex)
    );
    assert_eq!(
        TraceContext::parse_traceparent(
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        ),
        Err(TraceError::InvalidVersion(0xff))
    );
    assert_eq!(
        TraceContext::parse_traceparent(
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01"
        ),
        Err(TraceError::InvalidTraceId)
    );
    assert_eq!(
        TraceContext::parse_traceparent(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"
        ),
        Err(TraceError::InvalidSpanId)
    );
    assert_eq!(
        TraceContext::parse_traceparent(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"
        ),
        Err(TraceError::InvalidLength)
    );
    assert!(TraceContext::parse_traceparent("00-🦀-00f067aa0ba902b7-01").is_err());
    assert!(TraceId::from_u128(0).is_none());
    assert!(SpanId::from_u64(0).is_none());

    let mut zero_trace_bytes = raw;
    zero_trace_bytes[..16].fill(0);
    assert_eq!(
        TraceContext::from_bytes(&zero_trace_bytes),
        Err(TraceError::InvalidTraceId)
    );
    let mut zero_span_bytes = raw;
    zero_span_bytes[16..24].fill(0);
    assert_eq!(
        TraceContext::from_bytes(&zero_span_bytes),
        Err(TraceError::InvalidSpanId)
    );

    let frame = WireFrame::EntityTell {
        delivery_id: CorrelationId(7),
        mode: TellMode::Tell,
        region_id: RegionId::from_name("orders"),
        tablet_id: TabletId(2),
        route_epoch: RouteEpoch(9),
        entity_key: b"order-42".to_vec(),
        payload: b"hello-trace".to_vec(),
    };
    for crc in [false, true] {
        let mut plain = Vec::new();
        let mut none_traced = Vec::new();
        encode_frame(&frame, crc, DEFAULT_REMOTE_MAX_FRAME_BYTES, &mut plain).unwrap();
        encode_frame_with_trace(
            &frame,
            None,
            crc,
            DEFAULT_REMOTE_MAX_FRAME_BYTES,
            &mut none_traced,
        )
        .unwrap();
        assert_eq!(
            plain, none_traced,
            "None trace must produce bit-for-bit identical wire frame with zero overhead"
        );
        let hdr_none = decode_frame_header(
            none_traced[..8].try_into().unwrap(),
            DEFAULT_REMOTE_MAX_FRAME_BYTES,
        )
        .unwrap();
        assert!(!hdr_none.has_trace_context());
        let (dec_f, dec_tc, consumed) =
            decode_frame_with_trace(&none_traced, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
        assert_eq!(consumed, none_traced.len());
        assert_eq!(dec_f, frame);
        assert_eq!(dec_tc, None);

        let mut with_tc = Vec::new();
        encode_frame_with_trace(
            &frame,
            Some(tc),
            crc,
            DEFAULT_REMOTE_MAX_FRAME_BYTES,
            &mut with_tc,
        )
        .unwrap();
        assert_eq!(
            with_tc.len(),
            plain.len() + TRACE_CONTEXT_WIRE_LEN,
            "trace context adds exactly 25 wire bytes when present"
        );
        let hdr_tc = decode_frame_header(
            with_tc[..8].try_into().unwrap(),
            DEFAULT_REMOTE_MAX_FRAME_BYTES,
        )
        .unwrap();
        assert!(hdr_tc.has_trace_context());
        assert_ne!(hdr_tc.flags & WIRE_FLAG_TRACE_CONTEXT, 0);
        let (dec_f2, dec_tc2, consumed2) =
            decode_frame_with_trace(&with_tc, DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap();
        assert_eq!(consumed2, with_tc.len());
        assert_eq!(dec_f2, frame);
        assert_eq!(dec_tc2, Some(tc));
    }

    let mut bad_wire = Vec::new();
    encode_frame_with_trace(
        &frame,
        Some(tc),
        false,
        DEFAULT_REMOTE_MAX_FRAME_BYTES,
        &mut bad_wire,
    )
    .unwrap();
    bad_wire[8..24].fill(0);
    assert!(matches!(
        decode_frame_with_trace(&bad_wire, DEFAULT_REMOTE_MAX_FRAME_BYTES),
        Err(WireError::InvalidTraceContext(TraceError::InvalidTraceId))
    ));

    let alphabet: &[char] = &[
        '0', '1', '9', 'a', 'f', 'A', 'F', 'g', '-', ' ', '\0', '\n', 'é', '中', '🦀',
    ];
    let mut seed = 0x573c_72ac_e001_beefu64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut valid_wire = Vec::new();
    encode_frame_with_trace(
        &frame,
        Some(tc),
        false,
        DEFAULT_REMOTE_MAX_FRAME_BYTES,
        &mut valid_wire,
    )
    .unwrap();
    for iter in 0..20_000usize {
        if iter % 2 == 0 {
            let len = (next_u64() as usize) % 96;
            let mut s = String::with_capacity(len * 2);
            for _ in 0..len {
                s.push(alphabet[(next_u64() as usize) % alphabet.len()]);
            }
            if let Ok(parsed) = TraceContext::parse_traceparent(&s) {
                assert_eq!(
                    TraceContext::parse_traceparent(&parsed.to_traceparent()),
                    Ok(parsed)
                );
            }
        } else {
            let mut mutated = valid_wire.clone();
            let idx = (next_u64() as usize) % mutated.len();
            mutated[idx] ^= (next_u64() & 0xff) as u8;
            let cut = (next_u64() as usize) % (mutated.len() + 1);
            let _ = decode_frame_with_trace(&mutated[..cut], DEFAULT_REMOTE_MAX_FRAME_BYTES);
        }
    }
}

/// Verifies priority-lane Erlang `sys:get_status` preemption on a 100%-full mailbox,
/// `MAX_PENDING_SYS_QUERIES` cap, end-to-end W3C `TraceContext` propagation through
/// `with_trace_context`, `StashBuffer`, `pipe_to_self`, child spans, and `LocalShardRegion`
/// (including across async `Passivating` buffers) plus `LocalShardRegion::observer_snapshot`.
#[test]
fn sys_status_priority_preemption_trace_propagation_stash_pipe_and_region_observer() {
    use actor_core::{
        ActorSysStatus, EntityLifecycleState, MAX_PENDING_SYS_QUERIES, ReplyTo, TraceContext,
        current_trace_context, with_trace_context,
    };

    struct ChildPing;

    struct ChildActor {
        seen: Rc<RefCell<Vec<Option<TraceContext>>>>,
    }

    impl Actor for ChildActor {
        type Msg = ChildPing;
        type Error = Infallible;

        async fn handle(
            &mut self,
            _msg: ChildPing,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.seen.borrow_mut().push(ctx.trace_context());
            Ok(())
        }
    }

    #[derive(Debug)]
    enum InspectableMsg {
        Setup,
        Hold(Duration),
        BeginBuffer,
        FlushBuffer,
        Record(u32),
        StartPipe,
        PipedDone(Option<TraceContext>),
        PingChild,
        Noop,
    }

    type TraceLog = Rc<RefCell<Vec<(u32, Option<TraceContext>)>>>;
    type PipeLog = Rc<RefCell<Vec<(Option<TraceContext>, Option<TraceContext>)>>>;
    type EntityTraceLog = Rc<RefCell<Vec<(String, u32, Option<TraceContext>)>>>;

    struct InspectableActor {
        processed: u32,
        buffering: bool,
        child: Option<LocalRef<ChildPing>>,
        child_seen: Rc<RefCell<Vec<Option<TraceContext>>>>,
        log: TraceLog,
        pipe_log: PipeLog,
        sim: SimRuntime,
    }

    impl Actor for InspectableActor {
        type Msg = InspectableMsg;
        type Error = Infallible;

        fn sys_status(&self, _ctx: &ActorContext<Self>) -> Option<String> {
            Some(format!(
                "processed={} buffering={}",
                self.processed, self.buffering
            ))
        }

        async fn handle(
            &mut self,
            msg: InspectableMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                InspectableMsg::Setup => {
                    ctx.set_trap_exit(true);
                    let _ = ctx.schedule_once(Duration::from_secs(60), InspectableMsg::Noop);
                    let seen = Rc::clone(&self.child_seen);
                    let child = ctx.spawn_child(move || ChildActor {
                        seen: Rc::clone(&seen),
                    });
                    self.child = Some(child);
                    self.processed += 1;
                }
                InspectableMsg::Hold(d) => {
                    self.processed += 1;
                    self.sim.sleep(d).await;
                }
                InspectableMsg::BeginBuffer => {
                    self.buffering = true;
                }
                InspectableMsg::FlushBuffer => {
                    self.buffering = false;
                    ctx.unstash_all();
                }
                InspectableMsg::Record(tag) => {
                    if self.buffering {
                        ctx.stash(InspectableMsg::Record(tag)).unwrap();
                    } else {
                        self.processed += 1;
                        self.log.borrow_mut().push((tag, ctx.trace_context()));
                    }
                }
                InspectableMsg::StartPipe => {
                    let sim_c = self.sim.clone();
                    ctx.pipe_to_self(
                        async move {
                            sim_c.sleep(Duration::from_millis(5)).await;
                            current_trace_context()
                        },
                        InspectableMsg::PipedDone,
                    );
                }
                InspectableMsg::PipedDone(observed_in_future) => {
                    self.pipe_log
                        .borrow_mut()
                        .push((observed_in_future, ctx.trace_context()));
                }
                InspectableMsg::PingChild => {
                    let child_tc = ctx.child_trace_context();
                    if let Some(child) = &self.child {
                        child.try_tell_traced(ChildPing, child_tc).unwrap();
                    }
                }
                InspectableMsg::Noop => {
                    self.processed += 1;
                }
            }
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let log = Rc::new(RefCell::new(Vec::new()));
    let pipe_log = Rc::new(RefCell::new(Vec::new()));
    let child_seen = Rc::new(RefCell::new(Vec::new()));

    let actor = spawn_local_actor(
        &sim,
        &id_gen,
        ActorConfig::default().with_mailbox(MailboxConfig::bounded(2).with_stash_capacity(8)),
        {
            let log = Rc::clone(&log);
            let pipe_log = Rc::clone(&pipe_log);
            let child_seen = Rc::clone(&child_seen);
            let sim_c = sim.clone();
            move || InspectableActor {
                processed: 0,
                buffering: false,
                child: None,
                child_seen: Rc::clone(&child_seen),
                log: Rc::clone(&log),
                pipe_log: Rc::clone(&pipe_log),
                sim: sim_c.clone(),
            }
        },
    );

    actor.try_tell(InspectableMsg::Setup).unwrap();
    sim.run_until_idle();

    actor
        .try_tell(InspectableMsg::Hold(Duration::from_millis(50)))
        .unwrap();
    sim.run_until_idle();

    actor
        .try_tell(InspectableMsg::Hold(Duration::from_millis(50)))
        .unwrap();
    actor.try_tell(InspectableMsg::Noop).unwrap();
    assert!(
        matches!(actor.try_tell(InspectableMsg::Noop), Err(TrySendError::Full(_))),
        "mailbox must be 100% full before priority sys_status probe"
    );

    let status_out: Rc<RefCell<Option<ActorSysStatus>>> = Rc::new(RefCell::new(None));
    let status_out_c = Rc::clone(&status_out);
    let actor_c = actor.clone();
    sim.spawn_local(async move {
        *status_out_c.borrow_mut() = Some(actor_c.sys_status().await.unwrap());
    });

    sim.advance(Duration::from_millis(50));
    sim.run_until_idle();

    let st = status_out
        .borrow()
        .clone()
        .expect("sys_status must preempt full user mailbox immediately after current handle ends");
    assert_eq!(st.actor_id, actor.id());
    assert_eq!(st.mailbox.user_len, 2);
    assert_eq!(st.mailbox.capacity, 2);
    assert_eq!(st.child_ids.len(), 1);
    assert_eq!(st.active_timers, 1);
    assert!(st.traps_exit);
    assert_eq!(
        st.custom_state.as_deref(),
        Some("processed=2 buffering=false"),
        "sys_status must run before the 2 queued user messages are processed"
    );
    let rendered = format!("{st}");
    assert!(rendered.contains("mailbox=2/2"));
    assert!(rendered.contains("timers=1"));
    assert!(rendered.contains("children=1"));
    assert!(rendered.contains("trap_exit=true"));
    assert!(rendered.contains("state=processed=2 buffering=false"));

    sim.advance(Duration::from_millis(50));
    sim.run_until_idle();

    let (cap_tx, _cap_rx) =
        local_mailbox::<u32>(id_gen.next_id(), MailboxConfig::bounded(1));
    let mut cap_rxs = Vec::new();
    for _ in 0..MAX_PENDING_SYS_QUERIES {
        let (rtx, rrx) = ReplyTo::channel();
        assert!(cap_tx.request_sys_status(rtx));
        cap_rxs.push(rrx);
    }
    let (overflow_tx, _overflow_rx) = ReplyTo::channel();
    assert!(
        !cap_tx.request_sys_status(overflow_tx),
        "request_sys_status must reject queries beyond MAX_PENDING_SYS_QUERIES"
    );
    drop(cap_rxs);

    let tc1 = TraceContext::parse_traceparent(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )
    .unwrap();

    let actor_t = actor.clone();
    sim.spawn_local(async move {
        actor_t.tell(InspectableMsg::BeginBuffer).await.unwrap();
        with_trace_context(Some(tc1), actor_t.tell(InspectableMsg::Record(1)))
            .await
            .unwrap();
        actor_t.tell(InspectableMsg::Record(2)).await.unwrap();
        actor_t.tell(InspectableMsg::FlushBuffer).await.unwrap();
        with_trace_context(Some(tc1), async {
            actor_t.tell(InspectableMsg::StartPipe).await.unwrap();
            actor_t.tell(InspectableMsg::PingChild).await.unwrap();
        })
        .await;
    });
    sim.run_until_idle();
    sim.advance(Duration::from_millis(10));
    sim.run_until_idle();

    assert_eq!(
        *log.borrow(),
        vec![(1, Some(tc1)), (2, None)],
        "stashed traced message must keep tc1 across unstash while untrace-tagged sibling stays None"
    );
    assert_eq!(
        *pipe_log.borrow(),
        vec![(Some(tc1), Some(tc1))],
        "pipe_to_self must preserve TraceContext inside spawned future and on piped delivery"
    );
    let child_got = child_seen.borrow()[0].expect("child must receive derived child TraceContext");
    assert_eq!(
        child_got.trace_id, tc1.trace_id,
        "child_trace_context must preserve trace_id"
    );
    assert_ne!(
        child_got.parent_id, tc1.parent_id,
        "child_trace_context must mint a fresh non-zero child span_id"
    );
    assert_eq!(child_got.trace_flags, tc1.trace_flags);

    struct EntityMsg {
        seq: u32,
    }

    struct PassivatingEntity {
        id: String,
        seen: EntityTraceLog,
        sim: SimRuntime,
    }

    impl Actor for PassivatingEntity {
        type Msg = EntityMsg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: EntityMsg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            self.seen
                .borrow_mut()
                .push((self.id.clone(), msg.seq, ctx.trace_context()));
            Ok(())
        }

        async fn on_stop(&mut self, _reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
            self.sim.sleep(Duration::from_millis(40)).await;
        }
    }

    let entity_seen = Rc::new(RefCell::new(Vec::new()));
    let entity_seen_c = Rc::clone(&entity_seen);
    let sim_e = sim.clone();
    let region = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        EntityConfig::default().with_max_passivating_buffer(4),
        move |id: &String| PassivatingEntity {
            id: id.clone(),
            seen: Rc::clone(&entity_seen_c),
            sim: sim_e.clone(),
        },
        sim.clone(),
        NoCatchBoundary,
    );

    let tc2 = TraceContext::parse_traceparent(
        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
    )
    .unwrap();
    region
        .try_tell_traced(String::from("ent-1"), EntityMsg { seq: 1 }, Some(tc1))
        .unwrap();
    sim.run_until_idle();

    region.passivate_entity(&String::from("ent-1"));
    region
        .try_tell_traced(String::from("ent-1"), EntityMsg { seq: 2 }, Some(tc2))
        .unwrap();
    let pass_snap = region.observer_snapshot(10);
    assert_eq!(pass_snap.active_entities, 0);
    assert_eq!(pass_snap.passivating_entities, 1);
    assert_eq!(pass_snap.top_entities.len(), 1);
    assert_eq!(
        pass_snap.top_entities[0].state,
        EntityLifecycleState::Passivating
    );
    assert_eq!(pass_snap.top_entities[0].passivating_buffered, 1);

    sim.run_until_idle();
    sim.advance(Duration::from_millis(40));
    sim.run_until_idle();

    assert_eq!(
        *entity_seen.borrow(),
        vec![
            (String::from("ent-1"), 1, Some(tc1)),
            (String::from("ent-1"), 2, Some(tc2)),
        ],
        "LocalShardRegion must preserve TraceContext across Passivating buffer and reactivation"
    );

    let active_snap = region.observer_snapshot(10);
    assert_eq!(active_snap.active_entities, 1);
    assert_eq!(active_snap.passivating_entities, 0);
    assert_eq!(active_snap.top_entities[0].state, EntityLifecycleState::Active);
    assert!(active_snap.top_entities[0].actor_id.is_some());
}

#[test]
fn permanent_child_ctx_stop_clears_stop_request_across_restart() {
    enum Msg {
        SelfStop,
        Ping(LocalReplyTo<u32>),
    }

    struct SelfStoppingWorker;

    impl Actor for SelfStoppingWorker {
        type Msg = Msg;
        type Error = Infallible;

        async fn handle(
            &mut self,
            msg: Msg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            match msg {
                Msg::SelfStop => ctx.stop(),
                Msg::Ping(reply) => {
                    let _ = reply.send(ctx.incarnation().as_u32());
                }
            }
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let mut builder = SupervisorBuilder::new(
        SupervisorConfig::new(
            TreeStrategy::OneForOne,
            RestartPolicy::new(3, Duration::from_secs(10)),
        ),
        Rc::clone(&id_gen),
    );
    let worker = builder.child(
        "worker",
        ChildRestart::Permanent,
        ActorConfig::default(),
        || SelfStoppingWorker,
    );
    let mut sup_opt = Some(builder.build(sim.clone(), NoCatchBoundary));
    let sup_ref = spawn_local_actor(&sim, &id_gen, ActorConfig::default(), move || {
        sup_opt.take().expect("root supervisor starts once")
    });

    sim.run_until_idle();
    worker.try_tell(Msg::SelfStop).unwrap();
    sim.run_until_idle();

    let sim_c = sim.clone();
    let w_c = worker.clone();
    let (inc1, inc2) = sim.block_on(async move {
        let first = w_c
            .ask_timeout(&sim_c, Duration::from_millis(50), Msg::Ping)
            .await
            .expect("restarted Permanent child must accept Ping after ctx.stop()");
        let second = w_c
            .ask_timeout(&sim_c, Duration::from_millis(50), Msg::Ping)
            .await
            .expect("cleared stop_request must not re-trigger stop on next message");
        (first, second)
    });
    assert_eq!(inc1, 1);
    assert_eq!(inc2, 1);

    sup_ref.stop().unwrap();
    sim.run_until_idle();
    assert!(sup_ref.is_closed());
}

#[cfg(feature = "stream")]
#[test]
fn dst_batch_sink_zero_min_demand_replenishes_when_buffered_nonempty() {
    use actor_core::{
        BatchConfig, BatchSinkActor, IterProducer, LocalReplyTo, NoopAcknowledger, ProducerActor,
        ProducerMsg, ProducerUpstream, StageBatchSink, StageConfig, StageMsg,
    };

    fn spawn_stage<A: Actor>(
        sim: &SimRuntime,
        id_gen: &Rc<ActorIdGenerator>,
        tx: actor_core::LocalMailboxTx<A::Msg>,
        rx: actor_core::LocalMailboxRx<A::Msg>,
        actor: A,
    ) {
        let id = tx.actor_id();
        let addr = LocalRef::new(tx.clone());
        let sig: actor_core::SignalSender = Rc::new(move |s| {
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

    struct CollectSink(Rc<RefCell<Vec<u64>>>);
    impl StageBatchSink for CollectSink {
        type Item = u64;
        type Error = Infallible;
        async fn flush_batch(&mut self, _key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
            self.0.borrow_mut().extend(items);
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let mb = MailboxConfig::bounded(64);
    let out = Rc::new(RefCell::new(Vec::new()));
    let (done_tx, done_rx) = LocalReplyTo::channel();

    let (p_tx, p_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (s_tx, s_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let p_ref = LocalRef::new(p_tx.clone());
    let s_ref = LocalRef::new(s_tx.clone());

    spawn_stage(
        &sim,
        &id_gen,
        p_tx,
        p_rx,
        ProducerActor::new(
            IterProducer::new(1u64..=10),
            s_ref,
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        s_tx,
        s_rx,
        BatchSinkActor::new(
            CollectSink(Rc::clone(&out)),
            NoopAcknowledger,
            ProducerUpstream::new(p_ref),
            BatchConfig::default()
                .with_demand(4, 0)
                .with_max_batch_size(3)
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

    sim.run_until_idle();
    assert!(
        matches!(done_slot.borrow().as_ref(), Some(Ok(Ok(_)))),
        "BatchSinkActor with min_demand=0 and buffered items must replenish without deadlock"
    );
    assert_eq!(*out.borrow(), (1u64..=10).collect::<Vec<_>>());
}

#[cfg(feature = "stream")]
#[test]
fn dst_merge_balance_diamond_replenishes_starved_fast_branch() {
    use actor_core::{
        BalanceActor, BatchConfig, BatchSinkActor, FanOutInputChannel, FanOutMsg, IndexedUpstream,
        IterProducer, LocalReplyTo, MergeActor, MergeBranchChannel, MergeMsg, MergeUpstream,
        NoopAcknowledger, ProcessOutput, ProcessorActor, ProducerActor, ProducerMsg,
        ProducerUpstream, StageBatchSink, StageConfig, StageMsg, StageProcessor, StageUpstream,
        StreamEnvelope,
    };

    fn spawn_stage<A: Actor>(
        sim: &SimRuntime,
        id_gen: &Rc<ActorIdGenerator>,
        tx: actor_core::LocalMailboxTx<A::Msg>,
        rx: actor_core::LocalMailboxRx<A::Msg>,
        actor: A,
    ) {
        let id = tx.actor_id();
        let addr = LocalRef::new(tx.clone());
        let sig: actor_core::SignalSender = Rc::new(move |s| {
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

    struct PassWorker;
    impl StageProcessor for PassWorker {
        type In = u64;
        type Out = u64;
        type Ack = ();
        type Error = Infallible;
        async fn process(
            &mut self,
            env: StreamEnvelope<u64, ()>,
        ) -> Result<ProcessOutput<u64, ()>, Self::Error> {
            Ok(ProcessOutput::Emit(env))
        }
    }

    struct CollectSink(Rc<RefCell<Vec<u64>>>);
    impl StageBatchSink for CollectSink {
        type Item = u64;
        type Error = Infallible;
        async fn flush_batch(&mut self, _key: u64, items: Vec<u64>) -> Result<(), Self::Error> {
            self.0.borrow_mut().extend(items);
            Ok(())
        }
    }

    let sim = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));
    let mb = MailboxConfig::bounded(64);
    let out = Rc::new(RefCell::new(Vec::new()));
    let (done_tx, done_rx) = LocalReplyTo::channel();

    let (p_tx, p_rx) = local_mailbox::<ProducerMsg>(id_gen.next_id(), mb);
    let (b_tx, b_rx) = local_mailbox::<FanOutMsg<u64, ()>>(id_gen.next_id(), mb);
    let (w0_tx, w0_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let (w1_tx, w1_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);
    let (m_tx, m_rx) = local_mailbox::<MergeMsg<u64, ()>>(id_gen.next_id(), mb);
    let (s_tx, s_rx) = local_mailbox::<StageMsg<u64, ()>>(id_gen.next_id(), mb);

    let p_ref = LocalRef::new(p_tx.clone());
    let b_ref = LocalRef::new(b_tx.clone());
    let w0_ref = LocalRef::new(w0_tx.clone());
    let w1_ref = LocalRef::new(w1_tx.clone());
    let m_ref = LocalRef::new(m_tx.clone());
    let s_ref = LocalRef::new(s_tx.clone());

    spawn_stage(
        &sim,
        &id_gen,
        p_tx,
        p_rx,
        ProducerActor::new(
            IterProducer::new(1u64..=24),
            FanOutInputChannel::new(b_ref.clone()),
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        b_tx,
        b_rx,
        BalanceActor::new(
            ProducerUpstream::new(p_ref),
            vec![w0_ref.clone(), w1_ref.clone()],
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        w0_tx,
        w0_rx,
        ProcessorActor::new(
            PassWorker,
            IndexedUpstream::new(b_ref.clone(), 0),
            MergeBranchChannel::new(m_ref.clone(), 0),
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        w1_tx,
        w1_rx,
        ProcessorActor::new(
            PassWorker,
            IndexedUpstream::new(b_ref, 1),
            MergeBranchChannel::new(m_ref.clone(), 1),
            StageConfig::default().with_demand(2, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        m_tx,
        m_rx,
        MergeActor::new(
            vec![StageUpstream::new(w0_ref), StageUpstream::new(w1_ref)],
            s_ref,
            StageConfig::default().with_demand(4, 1),
        ),
    );
    spawn_stage(
        &sim,
        &id_gen,
        s_tx,
        s_rx,
        BatchSinkActor::new(
            CollectSink(Rc::clone(&out)),
            NoopAcknowledger,
            MergeUpstream::new(m_ref),
            BatchConfig::default()
                .with_demand(4, 1)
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

    sim.run_until_idle();
    assert!(
        matches!(done_slot.borrow().as_ref(), Some(Ok(Ok(_)))),
        "MergeActor in Balance->Merge diamond must replenish 0-credit live branches without deadlock"
    );
    let mut got = out.borrow().clone();
    got.sort_unstable();
    assert_eq!(got, (1u64..=24).collect::<Vec<_>>());
}

#[test]
fn raft_learner_join_existing_awaits_snapshot_never_votes_and_promotes_cleanly() {
    use actor_core::{
        Instant, RaftAction, RaftConfig, RaftRole, RaftTopologyNode, RouteEpoch, TabletTable,
        TopologyCommand, decode_raft_state, encode_raft_state,
    };
    use std::collections::{BTreeMap, BTreeSet, VecDeque};

    let initial_voters = vec![NodeId(1), NodeId(2), NodeId(3)];
    let initial_nodes = [(NodeId(1), 2u16), (NodeId(2), 2u16), (NodeId(3), 2u16)];
    let table = TabletTable::round_robin(8, &initial_nodes, RouteEpoch(1));
    let cfg = RaftConfig {
        election_timeout_min: Duration::from_millis(100),
        election_timeout_max: Duration::from_millis(200),
        heartbeat_interval: Duration::from_millis(25),
        max_entries_per_rpc: 8,
        snapshot_threshold: 0,
    };

    let mut t = Instant::from_nanos(0);
    let mut nodes: BTreeMap<NodeId, RaftTopologyNode> = initial_voters
        .iter()
        .map(|&nid| {
            (
                nid,
                RaftTopologyNode::new(
                    nid,
                    initial_voters.clone(),
                    cfg,
                    table.clone(),
                    &initial_nodes,
                    t,
                ),
            )
        })
        .collect();
    let mut blocked: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();
    let mut inbox: VecDeque<(NodeId, NodeId, RaftAction)> = VecDeque::new();

    let pump = |nodes: &mut BTreeMap<NodeId, RaftTopologyNode>,
                blocked: &BTreeSet<(NodeId, NodeId)>,
                inbox: &mut VecDeque<(NodeId, NodeId, RaftAction)>,
                now: Instant| {
        while let Some((from, to, action)) = inbox.pop_front() {
            if blocked.contains(&(from, to)) {
                continue;
            }
            let Some(target) = nodes.get_mut(&to) else {
                continue;
            };
            let reply = match action {
                RaftAction::SendRequestVote {
                    term,
                    candidate_id,
                    last_log_index,
                    last_log_term,
                    ..
                } => target.on_request_vote(term, candidate_id, last_log_index, last_log_term, now),
                RaftAction::SendRequestVoteResp {
                    term, vote_granted, ..
                } => target.on_request_vote_resp(from, term, vote_granted, now),
                RaftAction::SendAppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                    ..
                } => target.on_append_entries(
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    &entries,
                    leader_commit,
                    now,
                ),
                RaftAction::SendAppendEntriesResp {
                    term,
                    success,
                    match_index,
                    ..
                } => target.on_append_entries_resp(from, term, success, match_index, now),
                RaftAction::SendInstallSnapshot {
                    term,
                    leader_id,
                    snapshot,
                    ..
                } => target.on_install_snapshot(term, leader_id, snapshot, now),
                RaftAction::SendInstallSnapshotResp {
                    term,
                    success,
                    match_index,
                    ..
                } => target.on_install_snapshot_resp(from, term, success, match_index, now),
                _ => Vec::new(),
            };
            for act in reply {
                match act {
                    RaftAction::SendRequestVote { to: dst, .. }
                    | RaftAction::SendRequestVoteResp { to: dst, .. }
                    | RaftAction::SendAppendEntries { to: dst, .. }
                    | RaftAction::SendAppendEntriesResp { to: dst, .. }
                    | RaftAction::SendInstallSnapshot { to: dst, .. }
                    | RaftAction::SendInstallSnapshotResp { to: dst, .. } => {
                        inbox.push_back((to, dst, act));
                    }
                    _ => {}
                }
            }
        }
    };

    let step = |nodes: &mut BTreeMap<NodeId, RaftTopologyNode>,
                blocked: &BTreeSet<(NodeId, NodeId)>,
                inbox: &mut VecDeque<(NodeId, NodeId, RaftAction)>,
                now: &mut Instant,
                ticks: usize| {
        for _ in 0..ticks {
            *now = now.saturating_add(Duration::from_millis(20));
            let ids: Vec<NodeId> = nodes.keys().copied().collect();
            for nid in ids {
                let acts = nodes.get_mut(&nid).unwrap().tick(*now);
                for act in acts {
                    match act {
                        RaftAction::SendRequestVote { to: dst, .. }
                        | RaftAction::SendRequestVoteResp { to: dst, .. }
                        | RaftAction::SendAppendEntries { to: dst, .. }
                        | RaftAction::SendAppendEntriesResp { to: dst, .. }
                        | RaftAction::SendInstallSnapshot { to: dst, .. }
                        | RaftAction::SendInstallSnapshotResp { to: dst, .. } => {
                            inbox.push_back((nid, dst, act));
                        }
                        _ => {}
                    }
                }
            }
            pump(nodes, blocked, inbox, *now);
        }
    };

    step(&mut nodes, &blocked, &mut inbox, &mut t, 25);
    let leader = nodes
        .values()
        .find(|n| n.is_leader())
        .map(|n| n.local_node())
        .expect("leader must be elected");
    assert_eq!(
        nodes[&leader].snapshot_index(),
        0,
        "snapshot_threshold=0 keeps leader base_index at 0 before learner joins"
    );

    let mut learner = RaftTopologyNode::new_learner(NodeId(4), cfg, t);
    assert!(!learner.is_voter());
    assert!(learner.is_awaiting_snapshot());
    for _ in 0..50 {
        t = t.saturating_add(Duration::from_millis(20));
        let acts = learner.tick(t);
        assert!(
            acts.is_empty(),
            "non-voting learner must never start elections or emit RequestVote"
        );
        assert_eq!(learner.role(), RaftRole::Follower);
    }

    let vote_term = nodes[&leader].current_term() + 1;
    let vote_acts = learner.on_request_vote(vote_term, NodeId(99), 100, vote_term, t);
    assert!(vote_acts.iter().any(|a| matches!(
        a,
        RaftAction::SendRequestVoteResp {
            to,
            vote_granted: false,
            ..
        } if *to == NodeId(99)
    )));
    assert_eq!(learner.persistent_state().voted_for, None);
    assert_eq!(learner.current_term(), vote_term);

    let mut encoded = Vec::new();
    encode_raft_state(&learner.persistent_state(), &mut encoded).unwrap();
    let decoded = decode_raft_state(&encoded).unwrap();
    assert!(decoded.snapshot.is_none());
    let mut recovered = RaftTopologyNode::from_persistent_learner(NodeId(4), cfg, decoded, t);
    assert!(
        recovered.is_awaiting_snapshot(),
        "learner crashing before first InstallSnapshot must remain awaiting_snapshot across restart"
    );
    assert_eq!(recovered.current_term(), vote_term);
    assert!(!recovered.is_voter());

    let leader_term = nodes[&leader].current_term();
    let fresh_learner = RaftTopologyNode::new_learner(NodeId(4), cfg, t);
    let _ = recovered.tick(t);
    nodes.insert(NodeId(4), fresh_learner);

    let (reg_idx, reg_acts) = nodes
        .get_mut(&leader)
        .unwrap()
        .propose(
            TopologyCommand::RegisterNode {
                node_id: NodeId(4),
                num_shards: 2,
            },
            t,
        )
        .expect("leader accepts RegisterNode(4)");
    for act in reg_acts {
        if let RaftAction::SendAppendEntries { to, .. }
        | RaftAction::SendInstallSnapshot { to, .. } = act
        {
            inbox.push_back((leader, to, act));
        }
    }
    pump(&mut nodes, &blocked, &mut inbox, t);
    step(&mut nodes, &blocked, &mut inbox, &mut t, 20);

    assert!(nodes[&leader].commit_index() >= reg_idx);
    assert!(
        nodes[&leader].snapshot_index() > 0,
        "leader at base_index==0 must auto-compact to ship InstallSnapshot to fresh learner"
    );
    assert!(
        !nodes[&NodeId(4)].is_awaiting_snapshot(),
        "learner must clear awaiting_snapshot upon receiving InstallSnapshot"
    );
    assert!(!nodes[&NodeId(4)].is_voter());
    assert_eq!(
        nodes[&NodeId(4)].state_machine().table(),
        nodes[&leader].state_machine().table(),
        "learner table must match leader bit-for-bit after InstallSnapshot"
    );
    assert!(nodes[&leader].peer_match_index(NodeId(4)) >= reg_idx);
    assert!(nodes[&NodeId(4)].current_term() >= leader_term);

    let other_voters: Vec<NodeId> = initial_voters
        .iter()
        .copied()
        .filter(|&n| n != leader)
        .collect();
    for &ov in &other_voters {
        blocked.insert((leader, ov));
        blocked.insert((ov, leader));
        blocked.insert((NodeId(4), ov));
        blocked.insert((ov, NodeId(4)));
    }
    let commit_before = nodes[&leader].commit_index();
    let (uncommitted_idx, acts) = nodes
        .get_mut(&leader)
        .unwrap()
        .propose(
            TopologyCommand::RegisterNode {
                node_id: NodeId(99),
                num_shards: 1,
            },
            t,
        )
        .expect("leader appends while isolated with learner");
    for act in acts {
        if let RaftAction::SendAppendEntries { to, .. }
        | RaftAction::SendInstallSnapshot { to, .. } = act
        {
            inbox.push_back((leader, to, act));
        }
    }
    pump(&mut nodes, &blocked, &mut inbox, t);
    assert!(
        nodes[&leader].peer_match_index(NodeId(4)) >= uncommitted_idx,
        "non-voting learner still receives and ACKs leader replication"
    );
    assert_eq!(
        nodes[&leader].commit_index(),
        commit_before,
        "non-voting learner ACK must NEVER advance voter quorum commit_index"
    );

    blocked.clear();
    step(&mut nodes, &blocked, &mut inbox, &mut t, 25);
    let active_leader = nodes
        .values()
        .find(|n| n.is_leader())
        .map(|n| n.local_node())
        .expect("leader active after heal");
    let (add_idx, acts) = nodes
        .get_mut(&active_leader)
        .unwrap()
        .propose(TopologyCommand::AddVoter { node_id: NodeId(4) }, t)
        .expect("leader proposes AddVoter(4)");
    for act in acts {
        if let RaftAction::SendAppendEntries { to, .. }
        | RaftAction::SendInstallSnapshot { to, .. } = act
        {
            inbox.push_back((active_leader, to, act));
        }
    }
    pump(&mut nodes, &blocked, &mut inbox, t);
    step(&mut nodes, &blocked, &mut inbox, &mut t, 20);

    assert!(nodes[&active_leader].commit_index() >= add_idx);
    assert!(nodes[&NodeId(4)].is_voter());
    assert_eq!(
        nodes[&NodeId(4)].voters(),
        &[NodeId(1), NodeId(2), NodeId(3), NodeId(4)]
    );
}

fn make_flag_waker(on_wake: impl Fn() + Send + Sync + 'static) -> Waker {
    struct FlagWaker<F>(F);
    impl<F: Fn() + Send + Sync + 'static> std::task::Wake for FlagWaker<F> {
        fn wake(self: std::sync::Arc<Self>) {
            (self.0)();
        }
        fn wake_by_ref(self: &std::sync::Arc<Self>) {
            (self.0)();
        }
    }
    Waker::from(std::sync::Arc::new(FlagWaker(on_wake)))
}

#[test]
fn ask_and_envelope_remote_codecs_roundtrip_rollback_and_malformed_rejection() {
    use actor_core::{
        AskError, AskRemoteCodec, Codec, CodecError, CorrelationId, EnvelopeRemoteCodec, I64Codec,
        PendingReply, RawReplySender, RemoteAsk, RemoteCodec, RemoteDecodeContext,
        RemoteEncodeContext, RemoteMessage, ReplyCorrelationTable, ReplyTo,
    };
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Copy)]
    struct FailOnNegativeI64Codec;

    impl Codec<i64> for FailOnNegativeI64Codec {
        fn encode(&self, value: &i64, out: &mut Vec<u8>) -> Result<(), CodecError> {
            out.push(0xAA);
            if *value < 0 {
                return Err(CodecError::new("negative value rejected"));
            }
            I64Codec.encode(value, out)
        }

        fn decode(&self, bytes: &[u8]) -> Result<i64, CodecError> {
            let Some((&0xAA, rest)) = bytes.split_first() else {
                return Err(CodecError::new("missing prefix"));
            };
            I64Codec.decode(rest)
        }
    }

    struct LocalEncCtx<'a> {
        table: &'a mut ReplyCorrelationTable,
        cancelled: Vec<CorrelationId>,
    }

    impl RemoteEncodeContext for LocalEncCtx<'_> {
        fn register_reply(
            &mut self,
            pending: Box<dyn PendingReply>,
        ) -> Result<CorrelationId, CodecError> {
            self.table.insert(pending, &mut self.cancelled)
        }
    }

    struct LoopbackReplySender {
        table: Arc<Mutex<ReplyCorrelationTable>>,
    }

    impl RawReplySender for LoopbackReplySender {
        fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
            let entry = self.table.lock().unwrap().take(corr_id);
            if let Some(pending) = entry {
                pending.complete(Ok(payload));
                Ok(())
            } else {
                Err(payload)
            }
        }

        fn send_closed(&self, corr_id: CorrelationId) {
            let entry = self.table.lock().unwrap().take(corr_id);
            if let Some(pending) = entry {
                pending.complete(Err(AskError::Closed));
            }
        }

        fn is_closed(&self, corr_id: CorrelationId) -> bool {
            let guard = self.table.lock().unwrap();
            guard.is_empty() && !corr_id.is_none()
        }
    }

    struct LoopbackDecCtx {
        sender: Arc<dyn RawReplySender>,
    }

    impl RemoteDecodeContext for LoopbackDecCtx {
        fn reply_sender(&self) -> Arc<dyn RawReplySender> {
            Arc::clone(&self.sender)
        }
    }

    let sim = SimRuntime::new();
    let table = Arc::new(Mutex::new(ReplyCorrelationTable::new(2)));
    let dec_ctx = LoopbackDecCtx {
        sender: Arc::new(LoopbackReplySender {
            table: Arc::clone(&table),
        }),
    };

    sim.block_on(async move {
        let ask_codec = AskRemoteCodec::new(I64Codec);
        let (reply, rx) = ReplyTo::<i64>::channel();
        let mut buf = vec![0xDE, 0xAD];
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            ask_codec
                .encode(RemoteAsk::new(42_i64, reply), &mut enc_ctx, &mut buf)
                .unwrap();
        }
        assert_eq!(&buf[..2], &[0xDE, 0xAD]);
        let decoded = ask_codec.decode(&buf[2..], &dec_ctx).unwrap();
        assert_eq!(decoded.request, 42);
        decoded.reply.send(84).unwrap();
        assert_eq!(rx.await, Ok(84));
        assert!(table.lock().unwrap().is_empty());

        let (reply_drop, rx_drop) = ReplyTo::<i64>::channel();
        let mut buf_drop = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            ask_codec
                .encode(
                    RemoteAsk::new(7_i64, reply_drop),
                    &mut enc_ctx,
                    &mut buf_drop,
                )
                .unwrap();
        }
        let decoded_drop = ask_codec.decode(&buf_drop, &dec_ctx).unwrap();
        drop(decoded_drop);
        assert_eq!(rx_drop.await, Err(AskError::Closed));
        assert!(table.lock().unwrap().is_empty());

        let failing_ask = AskRemoteCodec::new(FailOnNegativeI64Codec);
        let (reply_fail, _rx_fail) = ReplyTo::<i64>::channel();
        let mut rollback_buf = vec![0x11, 0x22, 0x33];
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            let err = failing_ask
                .encode(
                    RemoteAsk::new(-5_i64, reply_fail),
                    &mut enc_ctx,
                    &mut rollback_buf,
                )
                .unwrap_err();
            assert!(err.0.contains("negative"));
            assert!(
                guard.is_empty(),
                "encode error must not leak a ReplyCorrelationTable entry"
            );
        }
        assert_eq!(
            rollback_buf,
            vec![0x11, 0x22, 0x33],
            "AskRemoteCodec must restore buffer length atomically on encode error"
        );
        assert!(ask_codec.decode(&[0u8; 7], &dec_ctx).is_err());

        let env_codec = EnvelopeRemoteCodec::new(I64Codec);
        let mut tell_buf = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            env_codec
                .encode(RemoteMessage::<i64, i64, i64>::Tell(99), &mut enc_ctx, &mut tell_buf)
                .unwrap();
            assert!(guard.is_empty());
        }
        match env_codec.decode(&tell_buf, &dec_ctx).unwrap() {
            RemoteMessage::Tell(v) => assert_eq!(v, 99),
            RemoteMessage::Ask { .. } => panic!("expected Tell"),
        }

        let (env_reply, env_rx) = ReplyTo::<i64>::channel();
        let mut env_ask_buf = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            env_codec
                .encode(
                    RemoteMessage::<i64, i64, i64>::ask(123, env_reply),
                    &mut enc_ctx,
                    &mut env_ask_buf,
                )
                .unwrap();
        }
        match env_codec.decode(&env_ask_buf, &dec_ctx).unwrap() {
            RemoteMessage::Ask { request, reply } => {
                assert_eq!(request, 123);
                reply.send(456).unwrap();
            }
            RemoteMessage::Tell(_) => panic!("expected Ask"),
        }
        assert_eq!(env_rx.await, Ok(456));
        assert!(table.lock().unwrap().is_empty());

        let failing_env = EnvelopeRemoteCodec::new(FailOnNegativeI64Codec);
        let mut env_rb = vec![0x99];
        {
            let mut guard = table.lock().unwrap();
            let mut enc_ctx = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            assert!(
                failing_env
                    .encode(
                        RemoteMessage::<i64, i64, i64>::Tell(-1),
                        &mut enc_ctx,
                        &mut env_rb
                    )
                    .is_err()
            );
            assert_eq!(env_rb, vec![0x99]);
            let (r_neg, _rx_neg) = ReplyTo::<i64>::channel();
            assert!(
                failing_env
                    .encode(
                        RemoteMessage::<i64, i64, i64>::ask(-2, r_neg),
                        &mut enc_ctx,
                        &mut env_rb
                    )
                    .is_err()
            );
            assert_eq!(env_rb, vec![0x99]);
            assert!(guard.is_empty());
        }

        assert!(env_codec.decode(&[], &dec_ctx).is_err());
        assert!(env_codec.decode(&[0x02, 0x00], &dec_ctx).is_err());
        assert!(env_codec.decode(&[0xFF, 0x00], &dec_ctx).is_err());
        assert!(env_codec.decode(&[0x01, 0, 0, 0, 0, 0, 0, 0], &dec_ctx).is_err());
    });
}

#[cfg(feature = "postcard")]
#[test]
fn postcard_codec_roundtrip_limits_trailing_bytes_and_hostile_fuzz() {
    use actor_core::{
        AskError, AskRemoteCodec, Codec, CodecError, CorrelationId, EnvelopeRemoteCodec,
        PendingReply, PostcardCodec, RawReplySender, RemoteAsk, RemoteCodec, RemoteDecodeContext,
        RemoteEncodeContext, RemoteMessage, ReplyCorrelationTable, ReplyTo, decode_reply_postcard,
        encode_reply_postcard,
    };
    use serde::{Deserialize, Serialize};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    enum SampleCmd {
        Ping(u64),
        Update { key: String, tags: Vec<String> },
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct SampleResp {
        ok: bool,
        version: u32,
        note: Option<String>,
    }

    let codec = PostcardCodec::new();
    let sample = SampleCmd::Update {
        key: String::from("arena-global"),
        tags: vec![String::from("eu"), String::from("ranked")],
    };
    let mut encoded = Vec::new();
    codec.encode(&sample, &mut encoded).unwrap();
    let decoded: SampleCmd = codec.decode(&encoded).unwrap();
    assert_eq!(decoded, sample);

    let mut with_trailing = encoded.clone();
    with_trailing.push(0x00);
    let trailing_err =
        <PostcardCodec as Codec<SampleCmd>>::decode(&codec, &with_trailing).unwrap_err();
    assert!(
        trailing_err.0.contains("trailing"),
        "expected trailing-byte error, got: {trailing_err}"
    );

    let capped = PostcardCodec::with_max_bytes(4);
    assert_eq!(capped.max_bytes(), 4);
    let mut prefix = vec![0xFE, 0xED];
    let limit_err = capped.encode(&sample, &mut prefix).unwrap_err();
    assert!(limit_err.0.contains("max_bytes"));
    assert_eq!(prefix, vec![0xFE, 0xED]);
    assert!(
        <PostcardCodec as Codec<SampleCmd>>::decode(&capped, &encoded)
            .unwrap_err()
            .0
            .contains("max_bytes")
    );

    let mut rng_state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next_u64 = || {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };
    for _ in 0..2_000 {
        let len = (next_u64() as usize) % 64;
        let bytes: Vec<u8> = (0..len).map(|_| (next_u64() & 0xFF) as u8).collect();
        let _ = codec.decode(&bytes) as Result<SampleCmd, CodecError>;
    }

    struct LocalEncCtx<'a> {
        table: &'a mut ReplyCorrelationTable,
        cancelled: Vec<CorrelationId>,
    }
    impl RemoteEncodeContext for LocalEncCtx<'_> {
        fn register_reply(
            &mut self,
            pending: Box<dyn PendingReply>,
        ) -> Result<CorrelationId, CodecError> {
            self.table.insert(pending, &mut self.cancelled)
        }
    }
    struct LoopbackReplySender {
        table: Arc<Mutex<ReplyCorrelationTable>>,
    }
    impl RawReplySender for LoopbackReplySender {
        fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
            match self.table.lock().unwrap().take(corr_id) {
                Some(pending) => {
                    pending.complete(Ok(payload));
                    Ok(())
                }
                None => Err(payload),
            }
        }
        fn send_closed(&self, corr_id: CorrelationId) {
            if let Some(pending) = self.table.lock().unwrap().take(corr_id) {
                pending.complete(Err(AskError::Closed));
            }
        }
        fn is_closed(&self, corr_id: CorrelationId) -> bool {
            self.table.lock().unwrap().is_empty() && !corr_id.is_none()
        }
    }
    struct LoopbackDecCtx {
        sender: Arc<dyn RawReplySender>,
    }
    impl RemoteDecodeContext for LoopbackDecCtx {
        fn reply_sender(&self) -> Arc<dyn RawReplySender> {
            Arc::clone(&self.sender)
        }
    }

    let sim = SimRuntime::new();
    let table = Arc::new(Mutex::new(ReplyCorrelationTable::new(8)));
    let dec_ctx = LoopbackDecCtx {
        sender: Arc::new(LoopbackReplySender {
            table: Arc::clone(&table),
        }),
    };
    sim.block_on(async move {
        let ask_codec = AskRemoteCodec::new(PostcardCodec::new());
        let (reply, rx) = ReplyTo::<SampleResp>::channel();
        let mut wire = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            ask_codec
                .encode(RemoteAsk::new(sample.clone(), reply), &mut enc, &mut wire)
                .unwrap();
        }
        let decoded: RemoteAsk<SampleCmd, SampleResp> = ask_codec.decode(&wire, &dec_ctx).unwrap();
        assert_eq!(decoded.request, sample);
        let expected_resp = SampleResp {
            ok: true,
            version: 7,
            note: Some(String::from("persisted")),
        };
        decoded.reply.send(expected_resp.clone()).unwrap();
        assert_eq!(rx.await, Ok(expected_resp.clone()));

        let env_codec = EnvelopeRemoteCodec::new(PostcardCodec::new());
        let (reply2, rx2) = ReplyTo::<SampleResp>::channel();
        let mut wire2 = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            env_codec
                .encode(
                    RemoteMessage::<SampleCmd, SampleCmd, SampleResp>::ask(
                        SampleCmd::Ping(99),
                        reply2,
                    ),
                    &mut enc,
                    &mut wire2,
                )
                .unwrap();
        }
        match <EnvelopeRemoteCodec<PostcardCodec> as RemoteCodec<
            RemoteMessage<SampleCmd, SampleCmd, SampleResp>,
        >>::decode(&env_codec, &wire2, &dec_ctx)
        .unwrap()
        {
            RemoteMessage::Ask { request, reply } => {
                assert_eq!(request, SampleCmd::Ping(99));
                reply.send(expected_resp.clone()).unwrap();
            }
            RemoteMessage::Tell(_) => panic!("expected Ask"),
        }
        assert_eq!(rx2.await, Ok(expected_resp.clone()));

        let (reply3, rx3) = ReplyTo::<SampleResp>::channel();
        let corr = {
            let mut guard = table.lock().unwrap();
            let mut enc = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            encode_reply_postcard(&mut enc, reply3).unwrap()
        };
        let remote_r3: ReplyTo<SampleResp> = decode_reply_postcard(&dec_ctx, corr);
        remote_r3.send(expected_resp.clone()).unwrap();
        assert_eq!(rx3.await, Ok(expected_resp));
    });
}

#[cfg(feature = "serde-json")]
#[test]
fn json_codec_roundtrip_limits_rollback_and_hostile_fuzz() {
    use actor_core::{
        AskError, Codec, CodecError, CorrelationId, EnvelopeRemoteCodec, JsonCodec, PendingReply,
        RawReplySender, RemoteCodec, RemoteDecodeContext, RemoteEncodeContext, RemoteMessage,
        ReplyCorrelationTable, ReplyTo, decode_reply_json, encode_reply_json,
    };
    use serde::{Deserialize, Serialize};
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct JsonPayload {
        user: String,
        score: i64,
    }

    let codec = JsonCodec::new();
    let val = JsonPayload {
        user: String::from("alice"),
        score: 150,
    };
    let mut encoded = Vec::new();
    codec.encode(&val, &mut encoded).unwrap();
    let decoded: JsonPayload = codec.decode(&encoded).unwrap();
    assert_eq!(decoded, val);

    let mut trailing = encoded.clone();
    trailing.extend_from_slice(b" 123");
    assert!(<JsonCodec as Codec<JsonPayload>>::decode(&codec, &trailing).is_err());

    let capped = JsonCodec::with_max_bytes(8);
    assert_eq!(capped.max_bytes(), 8);
    let mut prefix = b"HDR:".to_vec();
    assert!(capped.encode(&val, &mut prefix).unwrap_err().0.contains("max_bytes"));
    assert_eq!(prefix, b"HDR:");
    assert!(
        <JsonCodec as Codec<JsonPayload>>::decode(&capped, &encoded)
            .unwrap_err()
            .0
            .contains("max_bytes")
    );

    let mut bad_map: BTreeMap<(u32, u32), u32> = BTreeMap::new();
    bad_map.insert((1, 2), 3);
    let mut rb = b"KEEP".to_vec();
    assert!(codec.encode(&bad_map, &mut rb).is_err());
    assert_eq!(rb, b"KEEP", "serde_json encode error must roll back buffer");

    let mut rng_state = 0xD1B5_4A32_D192_ED03_u64;
    let mut next_u64 = || {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        rng_state
    };
    for _ in 0..2_000 {
        let len = (next_u64() as usize) % 64;
        let bytes: Vec<u8> = (0..len).map(|_| (next_u64() & 0xFF) as u8).collect();
        let _ = codec.decode(&bytes) as Result<JsonPayload, CodecError>;
    }

    struct LocalEncCtx<'a> {
        table: &'a mut ReplyCorrelationTable,
        cancelled: Vec<CorrelationId>,
    }
    impl RemoteEncodeContext for LocalEncCtx<'_> {
        fn register_reply(
            &mut self,
            pending: Box<dyn PendingReply>,
        ) -> Result<CorrelationId, CodecError> {
            self.table.insert(pending, &mut self.cancelled)
        }
    }
    struct LoopbackReplySender {
        table: Arc<Mutex<ReplyCorrelationTable>>,
    }
    impl RawReplySender for LoopbackReplySender {
        fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
            match self.table.lock().unwrap().take(corr_id) {
                Some(pending) => {
                    pending.complete(Ok(payload));
                    Ok(())
                }
                None => Err(payload),
            }
        }
        fn send_closed(&self, corr_id: CorrelationId) {
            if let Some(pending) = self.table.lock().unwrap().take(corr_id) {
                pending.complete(Err(AskError::Closed));
            }
        }
        fn is_closed(&self, corr_id: CorrelationId) -> bool {
            self.table.lock().unwrap().is_empty() && !corr_id.is_none()
        }
    }
    struct LoopbackDecCtx {
        sender: Arc<dyn RawReplySender>,
    }
    impl RemoteDecodeContext for LoopbackDecCtx {
        fn reply_sender(&self) -> Arc<dyn RawReplySender> {
            Arc::clone(&self.sender)
        }
    }

    let sim = SimRuntime::new();
    let table = Arc::new(Mutex::new(ReplyCorrelationTable::new(4)));
    let dec_ctx = LoopbackDecCtx {
        sender: Arc::new(LoopbackReplySender {
            table: Arc::clone(&table),
        }),
    };
    sim.block_on(async move {
        let env = EnvelopeRemoteCodec::new(JsonCodec::new());
        let (reply, rx) = ReplyTo::<JsonPayload>::channel();
        let mut wire = Vec::new();
        {
            let mut guard = table.lock().unwrap();
            let mut enc = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            env.encode(
                RemoteMessage::<JsonPayload, JsonPayload, JsonPayload>::ask(val.clone(), reply),
                &mut enc,
                &mut wire,
            )
            .unwrap();
        }
        match <EnvelopeRemoteCodec<JsonCodec> as RemoteCodec<
            RemoteMessage<JsonPayload, JsonPayload, JsonPayload>,
        >>::decode(&env, &wire, &dec_ctx)
        .unwrap()
        {
            RemoteMessage::Ask { request, reply } => {
                assert_eq!(request, val);
                reply
                    .send(JsonPayload {
                        user: String::from("bob"),
                        score: 220,
                    })
                    .unwrap();
            }
            RemoteMessage::Tell(_) => panic!("expected Ask"),
        }
        assert_eq!(
            rx.await,
            Ok(JsonPayload {
                user: String::from("bob"),
                score: 220,
            })
        );

        let (reply2, rx2) = ReplyTo::<JsonPayload>::channel();
        let corr = {
            let mut guard = table.lock().unwrap();
            let mut enc = LocalEncCtx {
                table: &mut guard,
                cancelled: Vec::new(),
            };
            encode_reply_json(&mut enc, reply2).unwrap()
        };
        let remote_r2: ReplyTo<JsonPayload> = decode_reply_json(&dec_ctx, corr);
        remote_r2.send(val.clone()).unwrap();
        assert_eq!(rx2.await, Ok(val));
    });
}

#[test]
fn shard_services_propagate_to_actors_children_supervisors_fsm_and_persistent() {
    use core::cell::Cell;
    use actor_core::{
        Actor, ActorConfig, ActorContext, ActorId, ActorIdGenerator, ChildRestart, FsmAdapter,
        FsmContext, FsmEffect, InMemoryJournal, LocalId, LocalRef, LocalReplyTo, NoCatchBoundary,
        NodeId, NoopSnapshotStore, PersistContext, PersistEffect, PersistenceConfig, PersistenceId,
        PersistentActor, PersistentActorAdapter, RestartPolicy, RunnerHooks, ShardId,
        ShardServices, SignalSender, StateMachineActor, SupervisorBuilder, SupervisorConfig,
        TreeStrategy, local_mailbox, run_actor,
    };

    struct LocalCounter(Cell<u64>);

    let services = ShardServices::new();
    assert!(services.is_empty());
    let rc = services.provide(LocalCounter(Cell::new(10)));
    assert_eq!(services.len(), 1);
    assert!(services.contains::<LocalCounter>());
    assert_eq!(services.get::<LocalCounter>().unwrap().0.get(), 10);
    rc.0.set(42);
    assert_eq!(services.get::<LocalCounter>().unwrap().0.get(), 42);

    struct ChildProbe;
    impl Actor for ChildProbe {
        type Msg = LocalReplyTo<(NodeId, ShardId, u64)>;
        type Error = Infallible;

        async fn handle(
            &mut self,
            reply: Self::Msg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            let val = ctx.service::<LocalCounter>().unwrap().0.get();
            let _ = reply.send((ctx.node_id(), ctx.shard_id(), val));
            Ok(())
        }
    }

    struct ParentProbe {
        child: Option<LocalRef<LocalReplyTo<(NodeId, ShardId, u64)>>>,
    }
    impl Actor for ParentProbe {
        type Msg = LocalReplyTo<(NodeId, ShardId, u64, u64)>;
        type Error = Infallible;

        async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
            self.child = Some(ctx.spawn_child(|| ChildProbe));
            Ok(())
        }

        async fn handle(
            &mut self,
            reply: Self::Msg,
            ctx: &mut ActorContext<Self>,
        ) -> Result<(), Infallible> {
            let parent_val = ctx.service::<LocalCounter>().unwrap().0.get();
            let (cn, cs, cv) = self.child.as_ref().unwrap().ask(|r| r).await.unwrap();
            assert_eq!(cn, ctx.node_id());
            assert_eq!(cs, ctx.shard_id());
            let _ = reply.send((ctx.node_id(), ctx.shard_id(), parent_val, cv));
            Ok(())
        }
    }

    struct PersistentProbe;
    impl PersistentActor for PersistentProbe {
        type Command = LocalReplyTo<(NodeId, ShardId, u64)>;
        type Event = u64;
        type State = u64;
        type Error = Infallible;

        fn persistence_id(&self) -> PersistenceId {
            PersistenceId::new("svc-probe")
        }

        fn initial_state(&self) -> u64 {
            0
        }

        fn handle_command(
            &mut self,
            _state: &u64,
            reply: Self::Command,
            ctx: &mut PersistContext<'_, Self>,
        ) -> PersistEffect<Self> {
            let val = ctx.service::<LocalCounter>().unwrap().0.get();
            let _ = reply.send((ctx.node_id(), ctx.shard_id(), val));
            PersistEffect::none()
        }

        fn apply_event(&self, state: &mut u64, event: &u64) {
            *state += *event;
        }
    }

    struct FsmProbe;
    impl StateMachineActor for FsmProbe {
        type State = ();
        type Data = ();
        type Msg = LocalReplyTo<(NodeId, ShardId, u64)>;
        type Error = Infallible;

        fn initial(&mut self) -> ((), ()) {
            ((), ())
        }

        fn handle(
            &mut self,
            _state: &(),
            _data: &mut (),
            reply: Self::Msg,
            ctx: &mut FsmContext<'_, Self>,
        ) -> FsmEffect<Self> {
            let val = ctx.service::<LocalCounter>().unwrap().0.get();
            let _ = reply.send((ctx.node_id(), ctx.shard_id(), val));
            FsmEffect::stay()
        }
    }

    let sim = SimRuntime::new();
    let rt = sim.clone();
    sim.block_on(async move {
        let node = NodeId(7);
        let shard = ShardId(3);
        let id_gen = Rc::new(ActorIdGenerator::new(node, shard));

        let parent_id = ActorId::new(node, shard, LocalId(1));
        let (ptx, prx) = local_mailbox(parent_id, MailboxConfig::default());
        let parent_ref = LocalRef::new(ptx.clone());
        let sig_tx: SignalSender = Rc::new(move |s| {
            let _ = ptx.send_system(s);
        });
        let rt_p = rt.clone();
        let parent_ref_spawn = parent_ref.clone();
        let id_gen_p = Rc::clone(&id_gen);
        let services_p = services.clone();
        rt.spawn_local(async move {
            let _ = run_actor(
                parent_id,
                || ParentProbe { child: None },
                prx,
                sig_tx,
                Some(parent_ref_spawn),
                ActorConfig::default(),
                rt_p,
                NoCatchBoundary,
                RunnerHooks {
                    on_passivate: None,
                    on_exit: None,
                    id_gen: Some(id_gen_p),
                    services: Some(services_p),
                },
            )
            .await;
        });
        let (pn, ps, pv, cv) = parent_ref.ask(|r| r).await.unwrap();
        assert_eq!((pn, ps, pv, cv), (node, shard, 42, 42));

        let mut sup = SupervisorBuilder::new(
            SupervisorConfig::new(
                TreeStrategy::OneForOne,
                RestartPolicy::new(1, Duration::from_secs(1)),
            ),
            Rc::clone(&id_gen),
        );
        let sup_child = sup.child("worker", ChildRestart::Permanent, ActorConfig::default(), || {
            ChildProbe
        });
        let sup_persist = sup.child(
            "persist",
            ChildRestart::Permanent,
            ActorConfig::default(),
            || {
                PersistentActorAdapter::new(
                    PersistentProbe,
                    InMemoryJournal::<u64, u64>::new(),
                    NoopSnapshotStore,
                    PersistenceConfig::default(),
                )
            },
        );
        let sup_fsm = sup.child("fsm", ChildRestart::Permanent, ActorConfig::default(), || {
            FsmAdapter::new(FsmProbe)
        });
        let sup_actor = sup.build(rt.clone(), NoCatchBoundary);
        let sup_id = id_gen.next_id();
        let (stx, srx) = local_mailbox(sup_id, MailboxConfig::default());
        let sup_ref = LocalRef::new(stx.clone());
        let sup_sig: SignalSender = Rc::new(move |s| {
            let _ = stx.send_system(s);
        });
        let mut sup_opt = Some(sup_actor);
        let rt_s = rt.clone();
        let sup_ref_spawn = sup_ref.clone();
        let id_gen_s = Rc::clone(&id_gen);
        let services_s = services.clone();
        rt.spawn_local(async move {
            let _ = run_actor(
                sup_id,
                move || sup_opt.take().unwrap(),
                srx,
                sup_sig,
                Some(sup_ref_spawn),
                ActorConfig::default(),
                rt_s,
                NoCatchBoundary,
                RunnerHooks {
                    on_passivate: None,
                    on_exit: None,
                    id_gen: Some(id_gen_s),
                    services: Some(services_s),
                },
            )
            .await;
        });

        assert_eq!(sup_child.ask(|r| r).await.unwrap(), (node, shard, 42));
        assert_eq!(sup_persist.ask(|r| r).await.unwrap(), (node, shard, 42));
        assert_eq!(sup_fsm.ask(|r| r).await.unwrap(), (node, shard, 42));

        let _ = parent_ref.stop();
        let _ = sup_ref.stop();
        let removed = services.remove::<LocalCounter>().unwrap();
        assert_eq!(removed.0.get(), 42);
        assert!(services.is_empty());
    });
}

#[test]
fn durable_state_write_through_write_behind_conflicts_and_kill_safety_dst() {
    use core::convert::Infallible;
    use actor_core::{
        ConflictAction, DurableStateActor, DurableStateAdapter, DurableStateConfig,
        InMemoryStateStore, LocalReplyTo, SignalSender, StateContext, StateEffect,
        SupervisionStrategy,
    };

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    struct AccountState {
        balance: i64,
        hydrated_from_store: bool,
    }

    enum AccountCmd {
        Credit {
            amount: i64,
            force_flush: bool,
            reply: LocalReplyTo<(i64, Option<u64>)>,
        },
        Get {
            reply: LocalReplyTo<(i64, Option<u64>, bool)>,
        },
        Delete {
            reply: LocalReplyTo<()>,
        },
        FlushNow {
            reply: LocalReplyTo<Option<u64>>,
        },
    }

    struct AccountActor {
        id: String,
        conflict_action: ConflictAction,
    }

    impl DurableStateActor for AccountActor {
        type Id = String;
        type State = AccountState;
        type Msg = AccountCmd;
        type Error = Infallible;

        fn entity_id(&self) -> String {
            self.id.clone()
        }

        fn default_state(&self) -> AccountState {
            AccountState::default()
        }

        fn on_hydrated(
            &mut self,
            state: &mut AccountState,
            existed_in_store: bool,
            _ctx: &mut StateContext<'_, Self>,
        ) {
            state.hydrated_from_store = existed_in_store;
        }

        fn handle(
            &mut self,
            state: &mut AccountState,
            msg: AccountCmd,
            ctx: &mut StateContext<'_, Self>,
        ) -> StateEffect<Self> {
            match msg {
                AccountCmd::Credit {
                    amount,
                    force_flush,
                    reply,
                } => {
                    state.balance += amount;
                    let version_before = ctx.version();
                    let eff = if force_flush {
                        StateEffect::save_and_flush()
                    } else {
                        StateEffect::save()
                    };
                    eff.then(move |s: &AccountState| {
                        let _ = reply.send((s.balance, version_before));
                    })
                }
                AccountCmd::Get { reply } => {
                    let _ = reply.send((state.balance, ctx.version(), ctx.is_dirty()));
                    StateEffect::none()
                }
                AccountCmd::Delete { reply } => StateEffect::delete().then(move |_| {
                    let _ = reply.send(());
                }),
                AccountCmd::FlushNow { reply } => {
                    let ver = ctx.version();
                    StateEffect::flush_now().then(move |_| {
                        let _ = reply.send(ver);
                    })
                }
            }
        }

        fn on_conflict(
            &mut self,
            _state: &mut AccountState,
            _expected: Option<u64>,
            _actual: Option<u64>,
            _ctx: &mut StateContext<'_, Self>,
        ) -> ConflictAction {
            self.conflict_action
        }
    }

    let sim = SimRuntime::new();
    let rt = sim.clone();
    sim.block_on(async move {
        let store: InMemoryStateStore<String, AccountState> = InMemoryStateStore::new();
        store.seed(
            "acct-1".to_owned(),
            AccountState {
                balance: 500,
                hydrated_from_store: false,
            },
            1,
        );

        let id_gen = Rc::new(ActorIdGenerator::new(NodeId(1), ShardId(0)));
        let spawn_account = |id: &str,
                             cfg: DurableStateConfig,
                             conflict_action: ConflictAction,
                             sup: SupervisionStrategy,
                             store_ref: InMemoryStateStore<String, AccountState>| {
            let actor_id = id_gen.next_id();
            let (tx, rx) = local_mailbox(actor_id, MailboxConfig::default());
            let aref = LocalRef::new(tx.clone());
            let sig: SignalSender = Rc::new(move |s| {
                let _ = tx.send_system(s);
            });
            let id_owned = id.to_owned();
            let rt_c = rt.clone();
            let aref_c = aref.clone();
            let exit_slot = Rc::new(RefCell::new(None));
            let exit_out = Rc::clone(&exit_slot);
            rt.spawn_local(async move {
                let reason = run_actor(
                    actor_id,
                    move || {
                        DurableStateAdapter::new(
                            AccountActor {
                                id: id_owned.clone(),
                                conflict_action,
                            },
                            store_ref.clone(),
                            cfg,
                        )
                    },
                    rx,
                    sig,
                    Some(aref_c),
                    ActorConfig::default().with_supervision(sup),
                    rt_c,
                    NoCatchBoundary,
                    RunnerHooks::default(),
                )
                .await;
                *exit_slot.borrow_mut() = Some(reason);
            });
            (aref, exit_out)
        };

        let (wt_ref, wt_exit) = spawn_account(
            "acct-1",
            DurableStateConfig::write_through(),
            ConflictAction::Fail,
            SupervisionStrategy::Stop,
            store.clone(),
        );
        let (bal, ver, dirty) = wt_ref.ask(|reply| AccountCmd::Get { reply }).await.unwrap();
        assert_eq!((bal, ver, dirty), (500, Some(1), false));
        assert_eq!(store.load_count(), 1);

        let (new_bal, _) = wt_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 250,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        assert_eq!(new_bal, 750);
        let stored = store.get(&"acct-1".to_owned()).unwrap();
        assert_eq!(stored.state.balance, 750);
        assert_eq!(stored.version, 2);

        wt_ref
            .ask(|reply| AccountCmd::Delete { reply })
            .await
            .unwrap();
        assert!(store.get(&"acct-1".to_owned()).is_none());
        let (bal_after_del, ver_after_del, _) =
            wt_ref.ask(|reply| AccountCmd::Get { reply }).await.unwrap();
        assert_eq!((bal_after_del, ver_after_del), (0, None));
        let _ = wt_ref.stop();
        rt.sleep(Duration::from_millis(1)).await;
        assert_eq!(*wt_exit.borrow(), Some(ExitReason::Normal));

        let wb_store: InMemoryStateStore<String, AccountState> = InMemoryStateStore::new();
        let (wb_ref, wb_exit) = spawn_account(
            "acct-wb",
            DurableStateConfig::write_behind(Duration::from_millis(100)),
            ConflictAction::Fail,
            SupervisionStrategy::Stop,
            wb_store.clone(),
        );

        for _ in 0..25 {
            let _ = wb_ref
                .ask(|reply| AccountCmd::Credit {
                    amount: 10,
                    force_flush: false,
                    reply,
                })
                .await
                .unwrap();
            rt.sleep(Duration::from_millis(10)).await;
        }
        rt.sleep(Duration::from_millis(120)).await;
        let wb_row = wb_store.get(&"acct-wb".to_owned()).unwrap();
        assert_eq!(wb_row.state.balance, 250);
        assert!(
            wb_store.save_count() >= 2 && wb_store.save_count() <= 5,
            "write-behind must coalesce steady writes without timer starvation, saves={}",
            wb_store.save_count()
        );

        let _ = wb_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 11,
                force_flush: true,
                reply,
            })
            .await
            .unwrap();
        assert_eq!(
            wb_store.get(&"acct-wb".to_owned()).unwrap().state.balance,
            261,
            "save_and_flush must flush immediately in WriteBehind mode"
        );

        let _ = wb_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 14,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        assert_eq!(wb_store.get(&"acct-wb".to_owned()).unwrap().state.balance, 261);
        let _ = wb_ref
            .ask(|reply| AccountCmd::FlushNow { reply })
            .await
            .unwrap();
        assert_eq!(
            wb_store.get(&"acct-wb".to_owned()).unwrap().state.balance,
            275,
            "FlushNow must flush dirty write-behind state immediately"
        );

        let _ = wb_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 74,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        assert_eq!(wb_store.get(&"acct-wb".to_owned()).unwrap().state.balance, 275);
        let _ = wb_ref.passivate();
        rt.sleep(Duration::from_millis(5)).await;
        assert_eq!(*wb_exit.borrow(), Some(ExitReason::Passivated));
        assert_eq!(
            wb_store.get(&"acct-wb".to_owned()).unwrap().state.balance,
            349,
            "passivation must flush dirty write-behind state"
        );

        let (kill_ref, kill_exit) = spawn_account(
            "acct-wb",
            DurableStateConfig::write_behind(Duration::from_millis(500)),
            ConflictAction::Fail,
            SupervisionStrategy::Stop,
            wb_store.clone(),
        );
        let _ = kill_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 777,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        let _ = kill_ref.kill();
        rt.sleep(Duration::from_millis(5)).await;
        assert_eq!(*kill_exit.borrow(), Some(ExitReason::Killed));
        assert_eq!(
            wb_store.get(&"acct-wb".to_owned()).unwrap().state.balance,
            349,
            "Kill must abort without flushing dirty write-behind state"
        );

        let (reload_ref, _) = spawn_account(
            "acct-conflict",
            DurableStateConfig::write_through(),
            ConflictAction::Reload,
            SupervisionStrategy::Stop,
            wb_store.clone(),
        );
        let _ = reload_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 10,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        wb_store.seed(
            "acct-conflict".to_owned(),
            AccountState {
                balance: 999,
                hydrated_from_store: true,
            },
            42,
        );
        let _ = reload_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 5,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        let (reloaded_bal, reloaded_ver, _) = reload_ref
            .ask(|reply| AccountCmd::Get { reply })
            .await
            .unwrap();
        assert_eq!((reloaded_bal, reloaded_ver), (999, Some(42)));
        let _ = reload_ref.stop();

        let (ow_ref, _) = spawn_account(
            "acct-conflict",
            DurableStateConfig::write_through(),
            ConflictAction::Overwrite,
            SupervisionStrategy::Stop,
            wb_store.clone(),
        );
        let _ = ow_ref.ask(|reply| AccountCmd::Get { reply }).await.unwrap();
        wb_store.seed(
            "acct-conflict".to_owned(),
            AccountState {
                balance: 1_111,
                hydrated_from_store: true,
            },
            50,
        );
        let _ = ow_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 1,
                force_flush: false,
                reply,
            })
            .await
            .unwrap();
        let ow_row = wb_store.get(&"acct-conflict".to_owned()).unwrap();
        assert_eq!(ow_row.state.balance, 1_000);
        assert_eq!(ow_row.version, 51);
        let _ = ow_ref.stop();

        let (fail_ref, _) = spawn_account(
            "acct-conflict",
            DurableStateConfig::write_through(),
            ConflictAction::Fail,
            SupervisionStrategy::Restart(RestartPolicy::new(3, Duration::from_secs(10))),
            wb_store.clone(),
        );
        let _ = fail_ref.ask(|reply| AccountCmd::Get { reply }).await.unwrap();
        wb_store.seed(
            "acct-conflict".to_owned(),
            AccountState {
                balance: 2_222,
                hydrated_from_store: true,
            },
            70,
        );
        let _ = fail_ref
            .ask(|reply| AccountCmd::Credit {
                amount: 1,
                force_flush: false,
                reply,
            })
            .await;
        rt.sleep(Duration::from_millis(5)).await;
        let (restarted_bal, restarted_ver, _) = fail_ref
            .ask(|reply| AccountCmd::Get { reply })
            .await
            .unwrap();
        assert_eq!((restarted_bal, restarted_ver), (2_222, Some(70)));
        let _ = fail_ref.stop();
    });
}

#[test]
fn fn_actor_async_fn_actor_and_stream_lambda_adapters_dst() {
    use core::convert::Infallible;
    use actor_core::{AsyncFnActor, FnActor, LocalReplyTo, SignalSender};

    let sim = SimRuntime::new();
    let rt = sim.clone();
    sim.block_on(async move {
        let id_gen = Rc::new(ActorIdGenerator::new(NodeId(1), ShardId(0)));

        let fn_id = id_gen.next_id();
        let (ftx, frx) = local_mailbox(fn_id, MailboxConfig::default());
        let fref = LocalRef::new(ftx.clone());
        let fsig: SignalSender = Rc::new(move |s| {
            let _ = ftx.send_system(s);
        });
        let mut sum = 0u64;
        let mut fn_opt = Some(FnActor::new(
            move |(add, reply): (u64, LocalReplyTo<u64>), _ctx| -> Result<(), Infallible> {
                sum += add;
                let _ = reply.send(sum);
                Ok(())
            },
        ));
        let rt_f = rt.clone();
        let fref_c = fref.clone();
        rt.spawn_local(async move {
            let _ = run_actor(
                fn_id,
                move || fn_opt.take().unwrap(),
                frx,
                fsig,
                Some(fref_c),
                ActorConfig::default(),
                rt_f,
                NoCatchBoundary,
                RunnerHooks::default(),
            )
            .await;
        });

        assert_eq!(fref.ask(|r| (10, r)).await.unwrap(), 10);
        assert_eq!(fref.ask(|r| (32, r)).await.unwrap(), 42);
        let _ = fref.stop();

        let shared_vec = Rc::new(RefCell::new(Vec::<u64>::new()));
        let sink_vec = Rc::clone(&shared_vec);
        let async_id = id_gen.next_id();
        let (atx, arx) = local_mailbox(async_id, MailboxConfig::default());
        let aref = LocalRef::new(atx.clone());
        let asig: SignalSender = Rc::new(move |s| {
            let _ = atx.send_system(s);
        });
        let rt_sleep = rt.clone();
        let mut async_opt = Some(AsyncFnActor::new(
            move |(val, reply): (u64, LocalReplyTo<usize>)| {
                let v = Rc::clone(&sink_vec);
                let rt_inner = rt_sleep.clone();
                async move {
                    rt_inner.sleep(Duration::from_millis(2)).await;
                    v.borrow_mut().push(val);
                    let len = v.borrow().len();
                    let _ = reply.send(len);
                    Ok::<(), Infallible>(())
                }
            },
        ));
        let rt_a = rt.clone();
        let aref_c = aref.clone();
        rt.spawn_local(async move {
            let _ = run_actor(
                async_id,
                move || async_opt.take().unwrap(),
                arx,
                asig,
                Some(aref_c),
                ActorConfig::default(),
                rt_a,
                NoCatchBoundary,
                RunnerHooks::default(),
            )
            .await;
        });

        assert_eq!(aref.ask(|r| (100, r)).await.unwrap(), 1);
        assert_eq!(aref.ask(|r| (200, r)).await.unwrap(), 2);
        assert_eq!(*shared_vec.borrow(), vec![100, 200]);
        let _ = aref.stop();

        #[cfg(feature = "stream")]
        {
            use actor_core::{
                AsyncFnBatchSink, AsyncFnProducer, BatchConfig, NoopAcknowledger, ProduceOutput,
                StageConfig, StreamEnvelope, spawn_local_pipeline_2,
            };

            let cursor = Rc::new(RefCell::new(0u64));
            let prod_cursor = Rc::clone(&cursor);
            let producer = AsyncFnProducer::new(move |demand: usize| {
                let c = Rc::clone(&prod_cursor);
                async move {
                    let mut cur = c.borrow_mut();
                    if *cur >= 10 {
                        return Ok::<_, Infallible>(ProduceOutput::Complete);
                    }
                    let take = demand.min((10 - *cur) as usize);
                    let mut out = Vec::with_capacity(take);
                    for _ in 0..take {
                        *cur += 1;
                        out.push(StreamEnvelope::new(*cur));
                    }
                    Ok(ProduceOutput::Items(out))
                }
            });

            let flushed = Rc::new(RefCell::new(Vec::<Vec<u64>>::new()));
            let sink_flushed = Rc::clone(&flushed);
            let sink = AsyncFnBatchSink::new(move |_key: u64, batch: Vec<u64>| {
                let f = Rc::clone(&sink_flushed);
                async move {
                    f.borrow_mut().push(batch);
                    Ok::<(), Infallible>(())
                }
            });

            let mut pipe = spawn_local_pipeline_2(
                rt.clone(),
                NoCatchBoundary,
                Rc::clone(&id_gen),
                producer,
                sink,
                NoopAcknowledger,
                StageConfig::default().with_demand(4, 2),
                BatchConfig::default().with_max_batch_size(3),
            );
            pipe.wait_complete().await.unwrap().unwrap();
            let flat: Vec<u64> = flushed.borrow().iter().flatten().copied().collect();
            assert_eq!(flat, (1..=10).collect::<Vec<_>>());
        }
    });
}

#[test]
fn hot_path_edge_cases_lru_slab_drain_idle_cancel_order_and_leaked_trace_guard() {
    let rt = SimRuntime::new();
    let id_gen = Rc::new(ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL));

    // 1. O(1) LruList edge cases: max_entities = Some(1), MRU touch no-op, middle/head/tail removal,
    //    and accurate active_entity_count under both bounded and unlimited configs.
    {
        struct Ping;
        struct PingActor;
        impl Actor for PingActor {
            type Msg = Ping;
            type Error = Infallible;
            async fn handle(&mut self, _: Ping, _: &mut ActorContext<Self>) -> Result<(), Infallible> {
                Ok(())
            }
        }

        // max_entities = Some(1): touching sole active entity and evicting on second entity.
        let region_1 = LocalShardRegion::new(
            NodeId::LOCAL,
            ShardId::LOCAL,
            EntityConfig::default().with_max_entities(Some(1)),
            |_: &u64| PingActor,
            rt.clone(),
            NoCatchBoundary,
        );
        region_1.try_tell(1, Ping).unwrap();
        region_1.try_tell(1, Ping).unwrap(); // MRU tail no-op
        rt.run_until_idle();
        assert_eq!(region_1.active_entity_count(), 1);
        region_1.try_tell(2, Ping).unwrap();
        rt.run_until_idle();
        assert_eq!(region_1.active_entity_count(), 1);
        assert_eq!(region_1.lru_evictions_total(), 1);
        assert!(!region_1.contains_entity(&1));
        assert!(region_1.contains_entity(&2));
        let r1 = region_1.clone();
        rt.block_on(async move { r1.shutdown().await });
        assert_eq!(region_1.active_entity_count(), 0);

        // max_entities = Some(3): touch head, touch middle, passivate middle, evict LRU.
        let region_3 = LocalShardRegion::new(
            NodeId::LOCAL,
            ShardId::LOCAL,
            EntityConfig::default().with_max_entities(Some(3)),
            |_: &u64| PingActor,
            rt.clone(),
            NoCatchBoundary,
        );
        for id in [10u64, 20, 30] {
            region_3.try_tell(id, Ping).unwrap();
        }
        rt.run_until_idle();
        assert_eq!(region_3.active_entity_count(), 3);
        // Touch head (10) -> order becomes [20, 30, 10]
        region_3.try_tell(10, Ping).unwrap();
        // Touch middle (30) -> order becomes [20, 10, 30]
        region_3.try_tell(30, Ping).unwrap();
        // Explicitly passivate middle (10) -> order becomes [20, 30]
        assert!(region_3.passivate_entity(&10));
        rt.run_until_idle();
        assert_eq!(region_3.active_entity_count(), 2);
        // Activate 40 and 50 -> cap 3 evicts 20 (the true LRU), keeping [30, 40, 50]
        region_3.try_tell(40, Ping).unwrap();
        region_3.try_tell(50, Ping).unwrap();
        rt.run_until_idle();
        assert_eq!(region_3.active_entity_count(), 3);
        assert!(!region_3.contains_entity(&20));
        assert!(region_3.contains_entity(&30));
        assert!(region_3.contains_entity(&40));
        assert!(region_3.contains_entity(&50));
        let r3 = region_3.clone();
        rt.block_on(async move { r3.shutdown().await });
        assert_eq!(region_3.active_entity_count(), 0);

        // Unlimited region still tracks active_entity_count accurately without LRU overhead.
        let region_unlim = LocalShardRegion::new(
            NodeId::LOCAL,
            ShardId::LOCAL,
            EntityConfig::default().with_max_entities(None),
            |_: &u64| PingActor,
            rt.clone(),
            NoCatchBoundary,
        );
        for id in 0..5u64 {
            region_unlim.try_tell(id, Ping).unwrap();
        }
        rt.run_until_idle();
        assert_eq!(region_unlim.active_entity_count(), 5);
        assert!(region_unlim.passivate_entity(&2));
        rt.run_until_idle();
        assert_eq!(region_unlim.active_entity_count(), 4);
        let ru = region_unlim.clone();
        rt.block_on(async move { ru.shutdown().await });
        assert_eq!(region_unlim.active_entity_count(), 0);
    }

    // 2. Direct rx.mark_draining() stops actors cleanly both with and without idle_timeout.
    for idle_timeout in [None, Some(Duration::from_secs(10))] {
        struct NoopActor(Rc<RefCell<u32>>);
        impl Actor for NoopActor {
            type Msg = u32;
            type Error = Infallible;
            async fn handle(&mut self, v: u32, _: &mut ActorContext<Self>) -> Result<(), Infallible> {
                *self.0.borrow_mut() += v;
                Ok(())
            }
        }
        let sum = Rc::new(RefCell::new(0u32));
        let sum_c = Rc::clone(&sum);
        let aid = id_gen.next_id();
        let (tx, rx) = local_mailbox::<u32>(aid, MailboxConfig::bounded(8));
        tx.try_send(3).unwrap();
        tx.try_send(4).unwrap();
        rx.mark_draining();
        let sig_tx = Rc::new(move |s| {
            let _ = tx.send_system(s);
        });
        let cfg = ActorConfig {
            idle_timeout,
            ..ActorConfig::default()
        };
        let reason = rt.block_on(run_actor(
            aid,
            move || NoopActor(Rc::clone(&sum_c)),
            rx,
            sig_tx,
            None,
            cfg,
            rt.clone(),
            NoCatchBoundary,
            RunnerHooks::default(),
        ));
        assert_eq!(reason, ExitReason::Normal);
        assert_eq!(*sum.borrow(), 7);
    }

    // 3. Abnormal future drop preserves exact cleanup order: lazy timers/children/links BEFORE on_exit.
    {
        let events = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let ev_link = Rc::clone(&events);
        let ev_exit = Rc::clone(&events);

        struct LinkedActor {
            events: Rc<RefCell<Vec<&'static str>>>,
        }
        impl Actor for LinkedActor {
            type Msg = ();
            type Error = Infallible;
            async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Infallible> {
                let ev = Rc::clone(&self.events);
                ctx.register_peer_link(
                    Box::new(move |_| ev.borrow_mut().push("link_notified")),
                    Box::new(|| {}),
                );
                Ok(())
            }
            async fn handle(&mut self, _: (), _: &mut ActorContext<Self>) -> Result<(), Infallible> {
                Ok(())
            }
        }

        let aid = id_gen.next_id();
        let (tx, rx) = local_mailbox::<()>(aid, MailboxConfig::bounded(4));
        let sig_tx = Rc::new(move |s| {
            let _ = tx.send_system(s);
        });
        let hooks = RunnerHooks {
            on_exit: Some(Box::new(move |_| {
                ev_exit.borrow_mut().push("on_exit");
            })),
            ..RunnerHooks::default()
        };
        let mut fut = Box::pin(run_actor(
            aid,
            move || LinkedActor {
                events: Rc::clone(&ev_link),
            },
            rx,
            sig_tx,
            None,
            ActorConfig::default(),
            rt.clone(),
            NoCatchBoundary,
            hooks,
        ));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        drop(fut);
        assert_eq!(*events.borrow(), vec!["link_notified", "on_exit"]);
    }

    // 4. Defensive trace guard restore even if user code leaks an inner TraceScopeGuard via mem::forget.
    #[cfg(feature = "std")]
    {
        use actor_core::{TraceContext, current_trace_context, enter_trace_context};
        assert!(current_trace_context().is_none());
        {
            let _outer = enter_trace_context(None);
            let tc = TraceContext::new_root(99, 100);
            core::mem::forget(enter_trace_context(Some(tc)));
            assert_eq!(current_trace_context(), Some(tc));
        }
        assert!(
            current_trace_context().is_none(),
            "outer TraceScopeGuard must restore None even if an inner guard was forgotten"
        );
    }
}

#[test]
fn inline_control_signals_preserve_strict_fifo_order_local_and_shared() {
    let id_gen = ActorIdGenerator::new(NodeId::LOCAL, ShardId::LOCAL);
    let peer = id_gen.next_id();
    let down = DownEvent {
        actor_id: peer,
        incarnation: Incarnation::INITIAL,
        reason: ExitReason::Normal,
    };

    // LocalMailbox: single simple signals (zero-alloc inline), consecutive simple signals,
    // and mixed simple + payload signals must preserve exact FIFO order and system_len.
    {
        let aid = id_gen.next_id();
        let (tx, mut rx) = local_mailbox::<u32>(aid, MailboxConfig::bounded(8));
        tx.try_send(1).unwrap();
        tx.send_system(SystemSignal::Inspect).unwrap();
        assert_eq!(tx.metrics().system_len, 1);
        assert!(matches!(
            rx.try_recv_batch_item(),
            Some(actor_core::MailboxRecvItem::System(sig)) if *sig == SystemSignal::Inspect
        ));
        assert_eq!(tx.metrics().system_len, 0);

        // Two simple signals then payload signal -> transitions from inline to queued preserving FIFO.
        tx.send_system(SystemSignal::Stop).unwrap();
        tx.send_system(SystemSignal::Timer(42)).unwrap();
        tx.send_system(SystemSignal::Down(down.clone())).unwrap();
        tx.send_system(SystemSignal::DrainAndStop).unwrap();
        assert_eq!(tx.metrics().system_len, 4);

        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Stop));
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Timer(42)));
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Down(down.clone())));
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::DrainAndStop));
        assert_eq!(tx.metrics().system_len, 0);
        assert_eq!(rx.try_recv_system(), None);

        // After draining queue back to empty, a fresh simple signal uses inline slot again.
        tx.send_system(SystemSignal::Kill).unwrap();
        assert_eq!(tx.metrics().system_len, 1);
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Kill));
        assert_eq!(tx.metrics().system_len, 0);
    }

    #[cfg(feature = "std")]
    {
        let aid = id_gen.next_id();
        let (tx, mut rx) = actor_core::shared_mailbox::<u32>(aid, MailboxConfig::bounded(8));
        tx.try_send(1).unwrap();
        tx.send_system(SystemSignal::Inspect).unwrap();
        assert_eq!(tx.metrics().system_len, 1);
        assert!(matches!(
            rx.try_recv_batch_item(),
            Some(actor_core::MailboxRecvItem::System(sig)) if *sig == SystemSignal::Inspect
        ));
        assert_eq!(tx.metrics().system_len, 0);

        tx.send_system(SystemSignal::Stop).unwrap();
        tx.send_system(SystemSignal::Timer(7)).unwrap();
        tx.send_system(SystemSignal::Exit(down.clone())).unwrap();
        tx.send_system(SystemSignal::Passivate).unwrap();
        assert_eq!(tx.metrics().system_len, 4);

        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Stop));
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Timer(7)));
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Exit(down)));
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Passivate));
        assert_eq!(tx.metrics().system_len, 0);
        assert_eq!(rx.try_recv_system(), None);

        tx.send_system(SystemSignal::Kill).unwrap();
        assert_eq!(tx.metrics().system_len, 1);
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Kill));
        assert_eq!(tx.metrics().system_len, 0);
    }
}
