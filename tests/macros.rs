//! Integration tests for `#[actor_protocol]` (via `actor-core-macros`)
//! covering `LocalRef`, `LocalRecipient`, `LocalShardRegion`, lifecycle hooks,
//! fallible supervision handlers, `!Send` `local` protocols, generic actors,
//! `RemoteCodec` round-trips, atomic rollback, and trailing-byte rejection.

#![forbid(unsafe_code)]

use std::{cell::Cell, fmt, rc::Rc, sync::Arc, time::Duration};

use actor_core::{
    ActorConfig, ActorContext, ActorId, ActorRuntime, CodecError, CorrelationId, EntityConfig,
    ExitReason, LocalId, LocalRef, LocalShardRegion, NoCatchBoundary, NodeId, PendingReply,
    PostcardCodec, RawReplySender, RemoteCodec, RemoteDecodeContext, RemoteEncodeContext,
    ReplyCorrelationTable, RestartPolicy, ShardId, Signal, SupervisionStrategy, actor_protocol,
    local_mailbox, run_actor, sim::SimRuntime,
};

// ============================================================================
// 1. Standard protocol with sync + async #[ask], #[tell], ctx, lifecycle hooks,
//    and #[actor_protocol(remote)] codec
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq)]
struct BankError(&'static str);

impl fmt::Display for BankError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

struct WalletActor {
    balance: i64,
    started: bool,
    restarts: usize,
    stopped_flag: Rc<Cell<bool>>,
}

#[actor_protocol(
    pub,
    msg = WalletMsg,
    client = WalletClient,
    region = WalletRegion,
    error = BankError,
    remote = WalletCodec,
    derive(Debug)
)]
impl WalletActor {
    /// Initializes wallet state on startup.
    #[on_start]
    fn init(&mut self) {
        self.started = true;
    }

    #[on_restart]
    fn restarted(&mut self, _reason: &ExitReason) {
        self.restarts += 1;
    }

    #[on_stop]
    fn stopped(&mut self, _reason: &ExitReason) {
        self.stopped_flag.set(true);
    }

    #[sys_status]
    fn inspect(&self) -> Option<String> {
        Some(format!("balance={}", self.balance))
    }

    /// Credits `amount` to the wallet and returns the updated balance.
    #[ask]
    async fn credit(&mut self, amount: i64) -> i64 {
        self.balance += amount;
        self.balance
    }

    /// Transfers `amount` with an optional memo and returns `(new_balance, started)`.
    #[ask]
    fn credit_labeled(&mut self, amount: i64, memo: String, _ctx: &ActorContext<Self>) -> (i64, String) {
        self.balance += amount;
        (self.balance, memo)
    }

    /// Reads the current balance.
    #[ask]
    fn get_balance(&self) -> i64 {
        self.balance
    }

    /// Withdraws or fails the actor to trigger supervisor restart.
    #[ask(fail)]
    fn strict_debit(&mut self, amount: i64) -> Result<i64, BankError> {
        if amount > self.balance {
            return Err(BankError("overdraft"));
        }
        self.balance -= amount;
        Ok(self.balance)
    }

    /// Resets balance to zero.
    #[tell]
    fn reset(&mut self) {
        self.balance = 0;
    }

    /// Plain helper method preserved untouched on `impl WalletActor`.
    fn current_restarts(&self) -> usize {
        self.restarts
    }
}

#[test]
fn protocol_works_on_local_ref_recipient_and_local_shard_region() {
    let rt = SimRuntime::new();
    let stopped = Rc::new(Cell::new(false));
    let stopped_clone = Rc::clone(&stopped);

    let id = ActorId::new(NodeId::LOCAL, ShardId::LOCAL, LocalId(1));
    let (tx, rx) = local_mailbox::<WalletMsg>(id, Default::default());
    let addr = LocalRef::new(tx.clone());
    let sig_tx: actor_core::SignalSender = Rc::new(move |sig| {
        let _ = tx.send_system(sig);
    });
    let cfg = ActorConfig::default()
        .with_supervision(SupervisionStrategy::Restart(RestartPolicy::new(
            3,
            Duration::from_secs(10),
        )));

    let rt_spawn = rt.clone();
    let addr_spawn = addr.clone();
    rt.spawn_local(async move {
        let _ = run_actor(
            id,
            move || WalletActor {
                balance: 0,
                started: false,
                restarts: 0,
                stopped_flag: Rc::clone(&stopped_clone),
            },
            rx,
            sig_tx,
            Some(addr_spawn),
            cfg,
            rt_spawn,
            NoCatchBoundary,
            Default::default(),
        )
        .await;
    });

    let done = Rc::new(Cell::new(false));
    let done_clone = Rc::clone(&done);
    let addr_client = addr.clone();
    rt.spawn_local(async move {
        assert_eq!(addr_client.credit(100).await.unwrap(), 100);
        assert_eq!(
            addr_client
                .credit_labeled(25, String::from("bonus"))
                .await
                .unwrap(),
            (125, String::from("bonus"))
        );
        assert_eq!(addr_client.try_get_balance().await.unwrap(), 125);
        assert_eq!(addr_client.strict_debit(25).await.unwrap(), 100);

        // Via LocalRecipient too!
        let recipient = addr_client.recipient(|m| m);
        assert_eq!(recipient.get_balance().await.unwrap(), 100);
        recipient.reset().await.unwrap();
        assert_eq!(recipient.get_balance().await.unwrap(), 0);

        // #[sys_status] hook works
        let status = addr_client.sys_status().await.unwrap();
        assert_eq!(status.custom_state.as_deref(), Some("balance=0"));

        // #[ask(fail)] triggers actor restart (reply closes, actor restarts fresh!)
        let err = addr_client.strict_debit(999).await;
        assert!(err.is_err());
        assert_eq!(addr_client.credit(7).await.unwrap(), 7);

        let _ = addr_client.drain_and_stop();
        done_clone.set(true);
    });

    rt.run_until_idle();
    assert!(done.get());
    assert!(stopped.get());

    // LocalShardRegion with generated WalletRegion + WalletRegionTimeout
    let region: LocalShardRegion<u64, WalletActor, _, _, _> = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        EntityConfig::default(),
        |_id: &u64| WalletActor {
            balance: 0,
            started: false,
            restarts: 0,
            stopped_flag: Rc::new(Cell::new(false)),
        },
        rt.clone(),
        NoCatchBoundary,
    );
    let reg_done = Rc::new(Cell::new(false));
    let reg_done_clone = Rc::clone(&reg_done);
    rt.spawn_local(async move {
        assert_eq!(region.credit(42u64, 50).await.unwrap(), 50);
        assert_eq!(
            region
                .get_balance_timeout(42u64, Duration::from_secs(1))
                .await
                .unwrap(),
            50
        );
        region.reset(42u64).await.unwrap();
        assert_eq!(region.get_balance(42u64).await.unwrap(), 0);
        region.shutdown().await;
        reg_done_clone.set(true);
    });
    rt.run_until_idle();
    assert!(reg_done.get());

    // Verify helper method preserved
    let sample = WalletActor {
        balance: 0,
        started: false,
        restarts: 2,
        stopped_flag: Rc::new(Cell::new(false)),
    };
    assert_eq!(sample.current_restarts(), 2);
}

// ============================================================================
// 2. Strictly !Send `local` protocol (`LocalReplyTo`) + generic actor struct
// ============================================================================

struct LocalHolder<S> {
    _state: S,
    signals: usize,
}

#[actor_protocol(local)]
impl<S: 'static> LocalHolder<S> {
    #[on_signal]
    fn handle_signal(&mut self, _sig: Signal) {
        self.signals += 1;
    }

    #[ask]
    fn bump_rc(&mut self, counter: Rc<Cell<u32>>, ctx: &mut ActorContext<Self>) -> Rc<Cell<u32>> {
        let _ = ctx.id();
        counter.set(counter.get() + 1);
        counter
    }
}

#[test]
fn local_not_send_and_generic_actor_protocol_works() {
    let rt = SimRuntime::new();
    let region: LocalShardRegion<u32, LocalHolder<Rc<Cell<u32>>>, _, _, _> =
        LocalShardRegion::new(
            NodeId::LOCAL,
            ShardId::LOCAL,
            EntityConfig::default(),
            |_id: &u32| LocalHolder {
                _state: Rc::new(Cell::new(0)),
                signals: 0,
            },
            rt.clone(),
            NoCatchBoundary,
        );

    let shared = Rc::new(Cell::new(10u32));
    let shared_clone = Rc::clone(&shared);
    let done = Rc::new(Cell::new(false));
    let done_clone = Rc::clone(&done);

    rt.spawn_local(async move {
        let returned = region.bump_rc(1u32, shared_clone).await.unwrap();
        assert_eq!(returned.get(), 11);
        region.shutdown().await;
        done_clone.set(true);
    });
    rt.run_until_idle();
    assert!(done.get());
    assert_eq!(shared.get(), 11);
}

// ============================================================================
// 3. Generated `RemoteCodec` round-trip, trailing-byte check & atomic rollback
// ============================================================================

struct TestEncodeCtx {
    table: ReplyCorrelationTable,
}

impl RemoteEncodeContext for TestEncodeCtx {
    fn register_reply(&mut self, pending: Box<dyn PendingReply>) -> Result<CorrelationId, CodecError> {
        let mut cancelled = Vec::new();
        self.table.insert(pending, &mut cancelled)
    }
}

struct TestReplySink {
    last: std::sync::Mutex<Option<(CorrelationId, Vec<u8>)>>,
}

impl RawReplySender for TestReplySink {
    fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
        *self.last.lock().unwrap() = Some((corr_id, payload));
        Ok(())
    }
    fn send_closed(&self, _corr_id: CorrelationId) {}
    fn is_closed(&self, _corr_id: CorrelationId) -> bool {
        false
    }
}

struct TestDecodeCtx {
    sender: Arc<TestReplySink>,
}

impl RemoteDecodeContext for TestDecodeCtx {
    fn reply_sender(&self) -> Arc<dyn RawReplySender> {
        self.sender.clone()
    }
}

#[test]
fn generated_remote_codec_roundtrip_and_atomic_rollback() {
    let codec = WalletCodec::new(PostcardCodec::new());
    let mut enc_ctx = TestEncodeCtx {
        table: ReplyCorrelationTable::new(4),
    };
    let sink = Arc::new(TestReplySink {
        last: std::sync::Mutex::new(None),
    });
    let dec_ctx = TestDecodeCtx {
        sender: Arc::clone(&sink),
    };

    // 1. Multi-arg ask round-trip (CreditLabeled)
    let (reply, rx) = actor_core::ReplyTo::channel();
    let mut buf = Vec::new();
    codec
        .encode(
            WalletMsg::CreditLabeled {
                amount: 77,
                memo: String::from("wire"),
                reply,
            },
            &mut enc_ctx,
            &mut buf,
        )
        .unwrap();
    assert_eq!(enc_ctx.table.len(), 1);

    let decoded = codec.decode(&buf, &dec_ctx).unwrap();
    match decoded {
        WalletMsg::CreditLabeled {
            amount,
            memo,
            reply,
        } => {
            assert_eq!(amount, 77);
            assert_eq!(memo, "wire");
            let _ = reply.send((77, String::from("ok")));
        }
        other => panic!("unexpected variant: {other:?}"),
    }
    let (corr_id, reply_bytes) = sink.last.lock().unwrap().take().unwrap();
    enc_ctx.table.take(corr_id).unwrap().complete(Ok(reply_bytes));
    let rt = SimRuntime::new();
    let res = Rc::new(Cell::new(None));
    let res_clone = Rc::clone(&res);
    rt.spawn_local(async move {
        res_clone.set(Some(rx.await.unwrap()));
    });
    rt.run_until_idle();
    assert_eq!(res.take(), Some((77, String::from("ok"))));

    // 2. Unit tell round-trip + trailing byte rejection
    let mut tell_buf = Vec::new();
    codec
        .encode(WalletMsg::Reset, &mut enc_ctx, &mut tell_buf)
        .unwrap();
    assert_eq!(tell_buf.len(), 2);
    assert!(matches!(
        codec.decode(&tell_buf, &dec_ctx).unwrap(),
        WalletMsg::Reset
    ));
    tell_buf.push(0xff);
    assert!(codec.decode(&tell_buf, &dec_ctx).is_err());

    // 3. Atomic rollback on encode failure (tiny max_bytes cap -> zero correlation leak, buffer unchanged)
    let tiny = WalletCodec::new(PostcardCodec::with_max_bytes(2));
    let mut prefix = vec![0xaa, 0xbb];
    let (reply2, _rx2) = actor_core::ReplyTo::channel();
    let err = tiny.encode(
        WalletMsg::CreditLabeled {
            amount: 1,
            memo: String::from("too-long-for-two-bytes"),
            reply: reply2,
        },
        &mut enc_ctx,
        &mut prefix,
    );
    assert!(err.is_err());
    assert_eq!(prefix, vec![0xaa, 0xbb]);
    assert_eq!(enc_ctx.table.len(), 0);
}

// ============================================================================
// 4. `pipe_to_self_keyed_opt` + `TimerFinishGuard` drop cleanup
// ============================================================================

struct KeyedOptActor {
    values: Vec<u32>,
}

#[actor_protocol]
impl KeyedOptActor {
    #[tell]
    fn schedule_opt(&mut self, key: String, val: Option<u32>, ctx: &mut ActorContext<Self>) {
        let _ = ctx.pipe_to_self_keyed_opt(
            key,
            async move { val },
            |opt| opt.map(|v| KeyedOptActorMsg::Record { v }),
        );
    }

    #[tell]
    fn record(&mut self, v: u32) {
        self.values.push(v);
    }

    #[ask]
    fn snapshot(&self, ctx: &ActorContext<Self>) -> (Vec<u32>, usize) {
        (self.values.clone(), ctx.active_timer_count())
    }
}

#[test]
fn pipe_to_self_keyed_opt_drops_none_and_clears_active_timers() {
    let rt = SimRuntime::new();
    let region: LocalShardRegion<u32, KeyedOptActor, _, _, _> = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        EntityConfig::default(),
        |_id: &u32| KeyedOptActor { values: Vec::new() },
        rt.clone(),
        NoCatchBoundary,
    );

    let result = Rc::new(Cell::new(None));
    let result_clone = Rc::clone(&result);
    let rt_task = rt.clone();
    rt.spawn_local(async move {
        region.schedule_opt(1, "k".into(), None).await.unwrap();
        region.schedule_opt(1, "k".into(), Some(42)).await.unwrap();
        // Let piped task complete
        rt_task.yield_if_needed().await;
        rt_task.yield_if_needed().await;
        result_clone.set(Some(region.snapshot(1).await.unwrap()));
        region.shutdown().await;
    });
    rt.run_until_idle();
    assert_eq!(result.take(), Some((vec![42], 0)));
}
