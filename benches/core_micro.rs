//! Isolated Criterion microbenchmarks for `actor-core` hot paths.
//!
//! Run baseline:
//! ```bash
//! cargo bench --features sim,std --bench core_micro -- --save-baseline before
//! ```
//! Compare after tuning:
//! ```bash
//! cargo bench --features sim,std --bench core_micro -- --baseline before
//! ```

#![forbid(unsafe_code)]

use std::{
    cell::RefCell,
    collections::VecDeque,
    convert::Infallible,
    future::{Future, Pending, pending},
    hint::black_box,
    pin::{Pin, pin},
    rc::Rc,
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, JoinHandle},
    time::Duration,
};

use actor_core::{
    Actor, ActorConfig, ActorContext, ActorId, ActorRuntime, DEFAULT_REMOTE_MAX_FRAME_BYTES,
    EntityConfig, Instant, LocalId, LocalRef, LocalReplyTo, LocalShardRegion, MailboxConfig,
    MailboxItem, MailboxReceiver, MessagePriority, NoCatchBoundary, NodeId, PanicPolicy, RegionId,
    ReplyTo, RouteEpoch, RunnerHooks, ShardId, SharedMailboxRx, SharedMailboxTx, StdPanicBoundary,
    SystemSignal, TabletId, TellMode, TraceContext, WireFrame, decode_frame, encode_frame,
    encode_frame_with_trace, enter_trace_context, local_mailbox, local_priority_mailbox, run_actor,
    shared_mailbox, wal_format,
};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};

// ---------------------------------------------------------------------------
// Minimal zero-noise wakers and O(1) local runtime for isolating actor-core
// ---------------------------------------------------------------------------

fn noop_waker() -> Waker {
    Waker::noop().clone()
}

struct ParkWake {
    notified: Mutex<bool>,
    cv: Condvar,
}

impl ParkWake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            notified: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn wait(&self) {
        let mut guard = self.notified.lock().unwrap_or_else(|e| e.into_inner());
        while !*guard {
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        *guard = false;
    }
}

impl Wake for ParkWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut guard = self.notified.lock().unwrap_or_else(|e| e.into_inner());
        if !*guard {
            *guard = true;
            self.cv.notify_one();
        }
    }
}

fn block_on_fut<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let parker = ParkWake::new();
    let waker = Waker::from(Arc::clone(&parker));
    let mut cx = Context::from_waker(&waker);
    loop {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(out) => return out,
            Poll::Pending => parker.wait(),
        }
    }
}

/// O(1) single-threaded local runtime used strictly inside benchmarks so that
/// 10k-entity sharding benchmarks measure `LocalShardRegion` and `run_actor`
/// instead of `SimRuntime`'s deterministic O(N) `BTreeMap` task scan.
struct BenchTaskWake {
    slot: usize,
    queued: AtomicBool,
    ready: Arc<Mutex<VecDeque<usize>>>,
}

impl Wake for BenchTaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.ready
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_back(self.slot);
        }
    }
}

struct BenchTask {
    fut: Pin<Box<dyn Future<Output = ()>>>,
    wake: Arc<BenchTaskWake>,
    waker: Waker,
}

struct BenchRuntimeInner {
    tasks: Vec<Option<BenchTask>>,
    free: Vec<usize>,
    ready: Arc<Mutex<VecDeque<usize>>>,
}

#[derive(Clone)]
struct BenchRuntime {
    inner: Rc<RefCell<BenchRuntimeInner>>,
}

impl BenchRuntime {
    fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(BenchRuntimeInner {
                tasks: Vec::new(),
                free: Vec::new(),
                ready: Arc::new(Mutex::new(VecDeque::new())),
            })),
        }
    }

    fn run_until_idle(&self) {
        let mut local_ready = VecDeque::new();
        loop {
            {
                let inner = self.inner.borrow();
                let mut q = inner.ready.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::swap(&mut *q, &mut local_ready);
            }
            if local_ready.is_empty() {
                break;
            }
            while let Some(slot) = local_ready.pop_front() {
                let task_opt = {
                    let mut inner = self.inner.borrow_mut();
                    inner.tasks.get_mut(slot).and_then(Option::take)
                };
                let Some(mut task) = task_opt else {
                    continue;
                };
                task.wake.queued.store(false, Ordering::Release);
                let mut cx = Context::from_waker(&task.waker);
                match task.fut.as_mut().poll(&mut cx) {
                    Poll::Ready(()) => {
                        self.inner.borrow_mut().free.push(slot);
                    }
                    Poll::Pending => {
                        self.inner.borrow_mut().tasks[slot] = Some(task);
                    }
                }
            }
        }
    }

    fn block_on<F: Future + 'static>(&self, fut: F) -> F::Output {
        let out: Rc<RefCell<Option<F::Output>>> = Rc::new(RefCell::new(None));
        let slot = Rc::clone(&out);
        self.spawn_local(async move {
            *slot.borrow_mut() = Some(fut.await);
        });
        self.run_until_idle();
        let mut slot = out.borrow_mut();
        slot.take()
            .expect("BenchRuntime::block_on future did not complete")
    }
}

struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

impl ActorRuntime for BenchRuntime {
    type SleepFuture = Pending<()>;

    fn spawn_local<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        let mut inner = self.inner.borrow_mut();
        let slot = inner.free.pop().unwrap_or_else(|| {
            let idx = inner.tasks.len();
            inner.tasks.push(None);
            idx
        });
        let wake = Arc::new(BenchTaskWake {
            slot,
            queued: AtomicBool::new(true),
            ready: Arc::clone(&inner.ready),
        });
        let waker = Waker::from(Arc::clone(&wake));
        inner.tasks[slot] = Some(BenchTask {
            fut: Box::pin(future),
            wake,
            waker,
        });
        inner
            .ready
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(slot);
    }

    #[inline]
    fn need_preempt(&self) -> bool {
        false
    }

    fn yield_if_needed(&self) -> impl Future<Output = ()> {
        YieldOnce(false)
    }

    #[inline]
    fn now(&self) -> Instant {
        Instant::ZERO
    }

    fn sleep(&self, _duration: Duration) -> Self::SleepFuture {
        pending()
    }
}

fn actor_id(local: u64) -> ActorId {
    ActorId::new(NodeId::LOCAL, ShardId::LOCAL, LocalId(local))
}

// ---------------------------------------------------------------------------
// Benchmark actors
// ---------------------------------------------------------------------------

enum CounterMsg {
    Inc(u64),
    GetLocal(LocalReplyTo<u64>),
    GetShared(ReplyTo<u64>),
}

struct CounterActor {
    sum: u64,
}

impl Actor for CounterActor {
    type Msg = CounterMsg;
    type Error = Infallible;

    fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        match msg {
            CounterMsg::Inc(v) => {
                self.sum = self.sum.wrapping_add(v);
            }
            CounterMsg::GetLocal(reply) => {
                let _ = reply.send(self.sum);
            }
            CounterMsg::GetShared(reply) => {
                let _ = reply.send(self.sum);
            }
        }
        core::future::ready(Ok(()))
    }
}

fn spawn_local_counter<B: actor_core::PollBoundary + Clone>(
    rt: &BenchRuntime,
    id: u64,
    cfg: ActorConfig,
    boundary: B,
) -> LocalRef<CounterMsg> {
    let aid = actor_id(id);
    let (tx, rx) = local_mailbox::<CounterMsg>(aid, cfg.mailbox);
    let addr = LocalRef::new(tx.clone());
    let sig_tx = Rc::new(move |sig| {
        let _ = tx.send_system(sig);
    });
    let rt_clone = rt.clone();
    let self_local = Some(addr.clone());
    rt.spawn_local(async move {
        let _ = run_actor(
            aid,
            || CounterActor { sum: 0 },
            rx,
            sig_tx,
            self_local,
            cfg,
            rt_clone,
            boundary,
            RunnerHooks::default(),
        )
        .await;
    });
    rt.run_until_idle();
    addr
}

enum SharedCounterMsg {
    Inc(u64),
}

struct SharedCounterActor {
    sum: u64,
}

impl Actor for SharedCounterActor {
    type Msg = SharedCounterMsg;
    type Error = Infallible;

    fn handle(
        &mut self,
        msg: Self::Msg,
        _ctx: &mut ActorContext<Self>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        match msg {
            SharedCounterMsg::Inc(v) => {
                self.sum = self.sum.wrapping_add(v);
            }
        }
        core::future::ready(Ok(()))
    }
}

fn spawn_shared_counter<B: actor_core::PollBoundary + Clone>(
    rt: &BenchRuntime,
    id: u64,
    cfg: ActorConfig,
    boundary: B,
) -> SharedMailboxTx<SharedCounterMsg> {
    let aid = actor_id(id);
    let (tx, rx) = shared_mailbox::<SharedCounterMsg>(aid, cfg.mailbox);
    let tx_sig = tx.clone();
    let sig_tx = Rc::new(move |sig| {
        let _ = tx_sig.send_system(sig);
    });
    let rt_clone = rt.clone();
    rt.spawn_local(async move {
        let _ = run_actor(
            aid,
            || SharedCounterActor { sum: 0 },
            rx,
            sig_tx,
            None,
            cfg,
            rt_clone,
            boundary,
            RunnerHooks::default(),
        )
        .await;
    });
    rt.run_until_idle();
    tx
}

// ---------------------------------------------------------------------------
// 1. Reply Channels
// ---------------------------------------------------------------------------

fn bench_reply_channels(c: &mut Criterion) {
    let mut group = c.benchmark_group("reply_channels");
    let waker = noop_waker();

    group.bench_function("local_reply_sync_roundtrip", |b| {
        b.iter(|| {
            let (tx, mut rx) = LocalReplyTo::<u64>::channel();
            tx.send(black_box(42)).unwrap();
            let mut cx = Context::from_waker(&waker);
            let res = Pin::new(&mut rx).poll(&mut cx);
            black_box(res)
        });
    });

    group.bench_function("local_reply_park_wake_roundtrip", |b| {
        b.iter(|| {
            let (tx, mut rx) = LocalReplyTo::<u64>::channel();
            let mut cx = Context::from_waker(&waker);
            assert!(Pin::new(&mut rx).poll(&mut cx).is_pending());
            tx.send(black_box(42)).unwrap();
            let res = Pin::new(&mut rx).poll(&mut cx);
            black_box(res)
        });
    });

    group.bench_function("shared_reply_sync_roundtrip", |b| {
        b.iter(|| {
            let (tx, mut rx) = ReplyTo::<u64>::channel();
            tx.send(black_box(42)).unwrap();
            let mut cx = Context::from_waker(&waker);
            let res = Pin::new(&mut rx).poll(&mut cx);
            black_box(res)
        });
    });

    group.bench_function("shared_reply_park_wake_roundtrip", |b| {
        b.iter(|| {
            let (tx, mut rx) = ReplyTo::<u64>::channel();
            let mut cx = Context::from_waker(&waker);
            assert!(Pin::new(&mut rx).poll(&mut cx).is_pending());
            tx.send(black_box(42)).unwrap();
            let res = Pin::new(&mut rx).poll(&mut cx);
            black_box(res)
        });
    });

    // Cross-thread ReplyTo ping-pong via persistent responder thread
    {
        let (req_tx, req_rx) =
            shared_mailbox::<ReplyTo<u64>>(actor_id(99), MailboxConfig::bounded(64));
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut count = 0u64;
            while !stop_bg.load(Ordering::Relaxed) {
                match block_on_fut(req_rx.recv()) {
                    Some(MailboxItem::User(reply)) => {
                        count = count.wrapping_add(1);
                        let _ = reply.send(count);
                    }
                    Some(MailboxItem::System(SystemSignal::Stop)) | None => break,
                    Some(MailboxItem::System(_)) => {}
                }
            }
        });

        group.bench_function("shared_reply_cross_thread_ping_pong", |b| {
            b.iter(|| {
                let (reply, rx) = ReplyTo::<u64>::channel();
                req_tx.try_send(reply).unwrap();
                black_box(block_on_fut(rx).unwrap())
            });
        });

        stop.store(true, Ordering::Release);
        let _ = req_tx.send_system(SystemSignal::Stop);
        handle.join().unwrap();
    }

    group.finish();
}

// ---------------------------------------------------------------------------
// 2. Mailboxes (Local + Shared SPSC & MPSC Fan-In)
// ---------------------------------------------------------------------------

struct MpscPool {
    start: Arc<Barrier>,
    done: Arc<Barrier>,
    stop: Arc<AtomicBool>,
    handles: Vec<JoinHandle<()>>,
}

impl MpscPool {
    fn spawn(
        producers: usize,
        per_producer: usize,
        tx: SharedMailboxTx<u64>,
        blocking: bool,
    ) -> Self {
        let start = Arc::new(Barrier::new(producers + 1));
        let done = Arc::new(Barrier::new(producers + 1));
        let stop = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(producers);

        for p in 0..producers {
            let start_c = Arc::clone(&start);
            let done_c = Arc::clone(&done);
            let stop_c = Arc::clone(&stop);
            let tx_c = tx.clone();
            handles.push(thread::spawn(move || {
                loop {
                    start_c.wait();
                    if stop_c.load(Ordering::Acquire) {
                        break;
                    }
                    let base = (p as u64) << 32;
                    if blocking {
                        for i in 0..per_producer {
                            block_on_fut(tx_c.send(base | i as u64)).unwrap();
                        }
                    } else {
                        for i in 0..per_producer {
                            let mut val = base | i as u64;
                            loop {
                                match tx_c.try_send(val) {
                                    Ok(()) => break,
                                    Err(actor_core::TrySendError::Full(v)) => {
                                        val = v;
                                        thread::yield_now();
                                    }
                                    Err(err) => panic!("unexpected send error: {err:?}"),
                                }
                            }
                        }
                    }
                    done_c.wait();
                }
            }));
        }

        Self {
            start,
            done,
            stop,
            handles,
        }
    }

    fn run_round(&self, rx: &SharedMailboxRx<u64>, total: usize, blocking: bool) -> u64 {
        self.start.wait();
        let mut received = 0usize;
        let mut acc = 0u64;
        if blocking {
            while received < total {
                match block_on_fut(rx.recv()) {
                    Some(MailboxItem::User(v)) => {
                        acc = acc.wrapping_add(v);
                        received += 1;
                    }
                    _ => panic!("unexpected mailbox close"),
                }
            }
        } else {
            while received < total {
                if let Some(MailboxItem::User(v)) = rx.try_recv() {
                    acc = acc.wrapping_add(v);
                    received += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
        }
        self.done.wait();
        acc
    }
}

impl Drop for MpscPool {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.start.wait();
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

fn bench_mailboxes(c: &mut Criterion) {
    let mut group = c.benchmark_group("mailboxes");
    let waker = noop_waker();

    // LocalMailbox single item
    {
        let (tx, rx) = local_mailbox::<u64>(actor_id(1), MailboxConfig::bounded(256));
        group.throughput(Throughput::Elements(1));
        group.bench_function("local_try_send_recv_1", |b| {
            b.iter(|| {
                tx.try_send(black_box(7)).unwrap();
                black_box(rx.try_recv())
            });
        });
    }

    // LocalMailbox 64-burst plain
    {
        let (tx, rx) = local_mailbox::<u64>(actor_id(2), MailboxConfig::bounded(256));
        group.throughput(Throughput::Elements(64));
        group.bench_function("local_try_send_recv_burst_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(black_box(i)).unwrap();
                }
                let mut sum = 0u64;
                for _ in 0..64 {
                    if let Some(MailboxItem::User(v)) = rx.try_recv() {
                        sum = sum.wrapping_add(v);
                    }
                }
                black_box(sum)
            });
        });
    }

    // LocalMailbox 64-burst with ambient TraceContext
    {
        let (tx, rx) = local_mailbox::<u64>(actor_id(3), MailboxConfig::bounded(256));
        let tc = TraceContext::new_root(11, 22);
        group.throughput(Throughput::Elements(64));
        group.bench_function("local_try_send_recv_burst_64_traced", |b| {
            let _guard = enter_trace_context(Some(tc));
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(black_box(i)).unwrap();
                }
                let mut sum = 0u64;
                for _ in 0..64 {
                    if let Some((MailboxItem::User(v), trace)) = rx.try_recv_traced() {
                        sum = sum.wrapping_add(v);
                        black_box(trace);
                    }
                }
                black_box(sum)
            });
        });
    }

    // LocalMailbox priority 64-burst (mixed High/Normal/Low)
    {
        let (tx, rx) =
            local_priority_mailbox::<u64>(actor_id(4), MailboxConfig::bounded(256), None, |&v| {
                match v % 3 {
                    0 => MessagePriority::High,
                    1 => MessagePriority::Normal,
                    _ => MessagePriority::Low,
                }
            });
        group.throughput(Throughput::Elements(64));
        group.bench_function("local_priority_burst_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(black_box(i)).unwrap();
                }
                let mut sum = 0u64;
                for _ in 0..64 {
                    if let Some(MailboxItem::User(v)) = rx.try_recv() {
                        sum = sum.wrapping_add(v);
                    }
                }
                black_box(sum)
            });
        });
    }

    // LocalMailbox async send/recv futures (immediate ready path)
    {
        let (tx, rx) = local_mailbox::<u64>(actor_id(5), MailboxConfig::bounded(256));
        group.throughput(Throughput::Elements(64));
        group.bench_function("local_async_send_recv_burst_64", |b| {
            let mut cx = Context::from_waker(&waker);
            b.iter(|| {
                for i in 0..64u64 {
                    let mut f = tx.send(black_box(i));
                    assert!(matches!(
                        Pin::new(&mut f).poll(&mut cx),
                        Poll::Ready(Ok(()))
                    ));
                }
                let mut sum = 0u64;
                for _ in 0..64 {
                    let mut f = pin!(rx.recv());
                    if let Poll::Ready(Some(MailboxItem::User(v))) = f.as_mut().poll(&mut cx) {
                        sum = sum.wrapping_add(v);
                    }
                }
                black_box(sum)
            });
        });
    }

    // SharedMailbox uncontended SPSC single item
    {
        let (tx, rx) = shared_mailbox::<u64>(actor_id(10), MailboxConfig::bounded(256));
        group.throughput(Throughput::Elements(1));
        group.bench_function("shared_uncontended_spsc_1", |b| {
            b.iter(|| {
                tx.try_send(black_box(7)).unwrap();
                black_box(rx.try_recv())
            });
        });
    }

    // SharedMailbox uncontended SPSC 64-burst
    {
        let (tx, rx) = shared_mailbox::<u64>(actor_id(11), MailboxConfig::bounded(256));
        group.throughput(Throughput::Elements(64));
        group.bench_function("shared_uncontended_spsc_burst_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(black_box(i)).unwrap();
                }
                let mut sum = 0u64;
                for _ in 0..64 {
                    if let Some(MailboxItem::User(v)) = rx.try_recv() {
                        sum = sum.wrapping_add(v);
                    }
                }
                black_box(sum)
            });
        });
    }

    // SharedMailbox uncontended SPSC 64-burst traced
    {
        let (tx, rx) = shared_mailbox::<u64>(actor_id(12), MailboxConfig::bounded(256));
        let tc = TraceContext::new_root(33, 44);
        group.throughput(Throughput::Elements(64));
        group.bench_function("shared_uncontended_spsc_burst_64_traced", |b| {
            let _guard = enter_trace_context(Some(tc));
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(black_box(i)).unwrap();
                }
                let mut sum = 0u64;
                for _ in 0..64 {
                    if let Some((MailboxItem::User(v), trace)) = rx.try_recv_traced() {
                        sum = sum.wrapping_add(v);
                        black_box(trace);
                    }
                }
                black_box(sum)
            });
        });
    }

    // SharedMailbox 4:1 MPSC fan-in (unblocked try_send contention)
    {
        const PRODUCERS: usize = 4;
        const PER_PROD: usize = 1024;
        const TOTAL: usize = PRODUCERS * PER_PROD;
        let (tx, rx) = shared_mailbox::<u64>(actor_id(20), MailboxConfig::bounded(TOTAL));
        let pool = MpscPool::spawn(PRODUCERS, PER_PROD, tx, false);
        group.throughput(Throughput::Elements(TOTAL as u64));
        group.bench_function("shared_mpsc_4to1_unblocked_4096", |b| {
            b.iter(|| black_box(pool.run_round(&rx, TOTAL, false)));
        });
    }

    // SharedMailbox 4:1 MPSC fan-in with tight bounded backpressure (cap = 64)
    {
        const PRODUCERS: usize = 4;
        const PER_PROD: usize = 256;
        const TOTAL: usize = PRODUCERS * PER_PROD;
        let (tx, rx) = shared_mailbox::<u64>(actor_id(21), MailboxConfig::bounded(64));
        let pool = MpscPool::spawn(PRODUCERS, PER_PROD, tx, true);
        group.throughput(Throughput::Elements(TOTAL as u64));
        group.bench_function("shared_mpsc_4to1_backpressure_1024", |b| {
            b.iter(|| black_box(pool.run_round(&rx, TOTAL, true)));
        });
    }

    // SharedMailbox 8:1 MPSC fan-in (unblocked try_send contention)
    {
        const PRODUCERS: usize = 8;
        const PER_PROD: usize = 1024;
        const TOTAL: usize = PRODUCERS * PER_PROD;
        let (tx, rx) = shared_mailbox::<u64>(actor_id(22), MailboxConfig::bounded(TOTAL));
        let pool = MpscPool::spawn(PRODUCERS, PER_PROD, tx, false);
        group.throughput(Throughput::Elements(TOTAL as u64));
        group.bench_function("shared_mpsc_8to1_unblocked_8192", |b| {
            b.iter(|| black_box(pool.run_round(&rx, TOTAL, false)));
        });
    }

    group.finish();
}

// ---------------------------------------------------------------------------
// 3. Actor Loop Overhead (raw mailbox vs run_actor NoCatch vs StdPanic)
// ---------------------------------------------------------------------------

fn bench_actor_loop(c: &mut Criterion) {
    let mut group = c.benchmark_group("actor_loop");

    // Reference floor: raw LocalMailbox task drain on BenchRuntime
    {
        let rt = BenchRuntime::new();
        let (tx, rx) = local_mailbox::<u64>(actor_id(100), MailboxConfig::bounded(256));
        rt.spawn_local(async move {
            let mut sum = 0u64;
            loop {
                let mut processed = 0usize;
                while processed < 64 {
                    match rx.try_recv() {
                        Some(MailboxItem::User(v)) => {
                            sum = sum.wrapping_add(v);
                            processed += 1;
                        }
                        Some(MailboxItem::System(_)) => return,
                        None => break,
                    }
                }
                if processed == 0 {
                    match rx.recv().await {
                        Some(MailboxItem::User(v)) => sum = sum.wrapping_add(v),
                        _ => break,
                    }
                }
            }
            black_box(sum);
        });
        rt.run_until_idle();

        group.throughput(Throughput::Elements(64));
        group.bench_function("raw_local_mailbox_drain_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(black_box(i)).unwrap();
                }
                rt.run_until_idle();
            });
        });
        let _ = tx.send_system(SystemSignal::Stop);
        rt.run_until_idle();
    }

    // run_actor + NoCatchBoundary (LocalMailbox, batch_size = 64)
    {
        let rt = BenchRuntime::new();
        let cfg = ActorConfig {
            mailbox: MailboxConfig::bounded(256).with_batch_size(64),
            ..ActorConfig::default()
        };
        let addr = spawn_local_counter(&rt, 101, cfg, NoCatchBoundary);
        group.throughput(Throughput::Elements(64));
        group.bench_function("run_actor_no_catch_tell_burst_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    addr.try_tell(CounterMsg::Inc(black_box(i))).unwrap();
                }
                rt.run_until_idle();
            });
        });
        let _ = addr.stop();
        rt.run_until_idle();
    }

    // run_actor + StdPanicBoundary::Isolate (LocalMailbox, batch_size = 64)
    {
        let rt = BenchRuntime::new();
        let cfg = ActorConfig {
            mailbox: MailboxConfig::bounded(256).with_batch_size(64),
            ..ActorConfig::default()
        };
        let addr = spawn_local_counter(&rt, 102, cfg, StdPanicBoundary::new(PanicPolicy::Isolate));
        group.throughput(Throughput::Elements(64));
        group.bench_function("run_actor_std_panic_tell_burst_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    addr.try_tell(CounterMsg::Inc(black_box(i))).unwrap();
                }
                rt.run_until_idle();
            });
        });

        let tc = TraceContext::new_root(55, 66);
        group.bench_function("run_actor_std_panic_tell_burst_64_traced", |b| {
            let _guard = enter_trace_context(Some(tc));
            b.iter(|| {
                for i in 0..64u64 {
                    addr.try_tell(CounterMsg::Inc(black_box(i))).unwrap();
                }
                rt.run_until_idle();
            });
        });

        let _ = addr.stop();
        rt.run_until_idle();
    }

    // run_actor + StdPanicBoundary over SharedMailboxRx (batch_size = 64)
    {
        let rt = BenchRuntime::new();
        let cfg = ActorConfig {
            mailbox: MailboxConfig::bounded(256).with_batch_size(64),
            ..ActorConfig::default()
        };
        let tx = spawn_shared_counter(&rt, 103, cfg, StdPanicBoundary::new(PanicPolicy::Isolate));
        group.throughput(Throughput::Elements(64));
        group.bench_function("run_actor_shared_mb_std_panic_tell_burst_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    tx.try_send(SharedCounterMsg::Inc(black_box(i))).unwrap();
                }
                rt.run_until_idle();
            });
        });
        let _ = tx.send_system(SystemSignal::Stop);
        rt.run_until_idle();
    }

    // Ask round-trips
    group.throughput(Throughput::Elements(1));
    {
        let rt = BenchRuntime::new();
        let addr = spawn_local_counter(&rt, 104, ActorConfig::default(), NoCatchBoundary);
        group.bench_function("run_actor_no_catch_local_ask", |b| {
            b.iter(|| {
                let a = addr.clone();
                black_box(rt.block_on(async move {
                    a.ask::<LocalReplyTo<u64>>(CounterMsg::GetLocal)
                        .await
                        .unwrap()
                }))
            });
        });
        let _ = addr.stop();
        rt.run_until_idle();
    }

    {
        let rt = BenchRuntime::new();
        let addr = spawn_local_counter(
            &rt,
            105,
            ActorConfig::default(),
            StdPanicBoundary::new(PanicPolicy::Isolate),
        );
        group.bench_function("run_actor_std_panic_local_ask", |b| {
            b.iter(|| {
                let a = addr.clone();
                black_box(rt.block_on(async move {
                    a.ask::<LocalReplyTo<u64>>(CounterMsg::GetLocal)
                        .await
                        .unwrap()
                }))
            });
        });

        group.bench_function("run_actor_std_panic_shared_reply_ask", |b| {
            b.iter(|| {
                let a = addr.clone();
                black_box(rt.block_on(async move {
                    a.ask::<ReplyTo<u64>>(CounterMsg::GetShared).await.unwrap()
                }))
            });
        });

        let _ = addr.stop();
        rt.run_until_idle();
    }

    group.finish();
}

// ---------------------------------------------------------------------------
// 4. Per-Entity Sharding (`LocalShardRegion`)
// ---------------------------------------------------------------------------

type CounterRegion =
    LocalShardRegion<u64, CounterActor, fn(&u64) -> CounterActor, BenchRuntime, NoCatchBoundary>;

fn make_warm_region(
    rt: &BenchRuntime,
    num_entities: u64,
    max_entities: Option<usize>,
) -> CounterRegion {
    fn factory(_id: &u64) -> CounterActor {
        CounterActor { sum: 0 }
    }
    let cfg = EntityConfig::default().with_max_entities(max_entities);
    let region = LocalShardRegion::new(
        NodeId::LOCAL,
        ShardId::LOCAL,
        cfg,
        factory as fn(&u64) -> CounterActor,
        rt.clone(),
        NoCatchBoundary,
    );
    for id in 0..num_entities {
        region.try_tell(id, CounterMsg::Inc(1)).unwrap();
    }
    rt.run_until_idle();
    region
}

fn bench_sharding(c: &mut Criterion) {
    let mut group = c.benchmark_group("sharding");

    // Reference floor: cached LocalRef tell burst
    {
        let rt = BenchRuntime::new();
        let addr = spawn_local_counter(&rt, 200, ActorConfig::default(), NoCatchBoundary);
        group.throughput(Throughput::Elements(64));
        group.bench_function("cached_local_ref_tell_64", |b| {
            b.iter(|| {
                for i in 0..64u64 {
                    addr.try_tell(CounterMsg::Inc(black_box(i))).unwrap();
                }
                rt.run_until_idle();
            });
        });
        let _ = addr.stop();
        rt.run_until_idle();
    }

    // Warm try_tell across 1,000 active entities (max_entities = None)
    {
        let rt = BenchRuntime::new();
        let region = make_warm_region(&rt, 1_000, None);
        group.throughput(Throughput::Elements(64));
        group.bench_function("region_warm_try_tell_unlimited_1k", |b| {
            let mut cursor = 0u64;
            b.iter(|| {
                for i in 0..64u64 {
                    let id = (cursor.wrapping_add(i * 17)) % 1_000;
                    region.try_tell(black_box(id), CounterMsg::Inc(1)).unwrap();
                }
                cursor = cursor.wrapping_add(64);
                rt.run_until_idle();
            });
        });
        let r = region.clone();
        rt.block_on(async move { r.shutdown().await });
    }

    // Warm try_tell across 10,000 active entities (max_entities = None)
    {
        let rt = BenchRuntime::new();
        let region = make_warm_region(&rt, 10_000, None);
        group.throughput(Throughput::Elements(64));
        group.bench_function("region_warm_try_tell_unlimited_10k", |b| {
            let mut cursor = 0u64;
            b.iter(|| {
                for i in 0..64u64 {
                    let id = (cursor.wrapping_add(i * 131)) % 10_000;
                    region.try_tell(black_box(id), CounterMsg::Inc(1)).unwrap();
                }
                cursor = cursor.wrapping_add(64);
                rt.run_until_idle();
            });
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("region_warm_ask_unlimited_10k", |b| {
            let mut cursor = 0u64;
            b.iter(|| {
                let id = cursor % 10_000;
                cursor = cursor.wrapping_add(131);
                let r = region.clone();
                black_box(rt.block_on(async move {
                    r.ask::<LocalReplyTo<u64>>(id, CounterMsg::GetLocal)
                        .await
                        .unwrap()
                }))
            });
        });

        let r = region.clone();
        rt.block_on(async move { r.shutdown().await });
    }

    // Warm try_tell + ask across 10,000 active entities with LRU cap active
    {
        let rt = BenchRuntime::new();
        let region = make_warm_region(&rt, 10_000, Some(10_000));
        group.throughput(Throughput::Elements(64));
        group.bench_function("region_warm_try_tell_bounded_lru_10k", |b| {
            let mut cursor = 0u64;
            b.iter(|| {
                for i in 0..64u64 {
                    let id = (cursor.wrapping_add(i * 131)) % 10_000;
                    region.try_tell(black_box(id), CounterMsg::Inc(1)).unwrap();
                }
                cursor = cursor.wrapping_add(64);
                rt.run_until_idle();
            });
        });

        group.throughput(Throughput::Elements(1));
        group.bench_function("region_warm_ask_bounded_lru_10k", |b| {
            let mut cursor = 0u64;
            b.iter(|| {
                let id = cursor % 10_000;
                cursor = cursor.wrapping_add(131);
                let r = region.clone();
                black_box(rt.block_on(async move {
                    r.ask::<LocalReplyTo<u64>>(id, CounterMsg::GetLocal)
                        .await
                        .unwrap()
                }))
            });
        });

        let r = region.clone();
        rt.block_on(async move { r.shutdown().await });
    }

    // Cold activation of 100 fresh entities
    group.throughput(Throughput::Elements(100));
    group.bench_function("region_cold_activate_100", |b| {
        b.iter_batched(
            || {
                let rt = BenchRuntime::new();
                fn factory(_id: &u64) -> CounterActor {
                    CounterActor { sum: 0 }
                }
                let region = LocalShardRegion::new(
                    NodeId::LOCAL,
                    ShardId::LOCAL,
                    EntityConfig::default(),
                    factory as fn(&u64) -> CounterActor,
                    rt.clone(),
                    NoCatchBoundary,
                );
                (rt, region)
            },
            |(rt, region)| {
                for id in 0..100u64 {
                    region.try_tell(id, CounterMsg::Inc(1)).unwrap();
                }
                rt.run_until_idle();
                black_box(region.active_entity_count());
                let r = region.clone();
                rt.block_on(async move { r.shutdown().await });
            },
            BatchSize::SmallInput,
        );
    });

    // Bounded LRU eviction + passivation churn (cap = 256, 64 cold accesses)
    {
        let rt = BenchRuntime::new();
        let region = make_warm_region(&rt, 256, Some(256));
        let mut next_id = 256u64;
        group.throughput(Throughput::Elements(64));
        group.bench_function("region_lru_eviction_churn_64", |b| {
            b.iter(|| {
                for _ in 0..64 {
                    region.try_tell(next_id, CounterMsg::Inc(1)).unwrap();
                    next_id = next_id.wrapping_add(1);
                }
                rt.run_until_idle();
                black_box(region.lru_evictions_total())
            });
        });
        let r = region.clone();
        rt.block_on(async move { r.shutdown().await });
    }

    group.finish();
}

// ---------------------------------------------------------------------------
// 5. Wire & WAL Framing + CRC32C
// ---------------------------------------------------------------------------

fn bench_framing(c: &mut Criterion) {
    let mut group = c.benchmark_group("framing");

    let payload_64 = vec![0xABu8; 64];
    let payload_4k = vec![0xCDu8; 4096];
    let entity_key = b"wallet-user-000042".to_vec();
    let tc = TraceContext::new_root(101, 202);

    let frame_64 = WireFrame::EntityTell {
        delivery_id: actor_core::CorrelationId(1),
        mode: TellMode::Tell,
        region_id: RegionId(7),
        tablet_id: TabletId(3),
        route_epoch: RouteEpoch(12),
        entity_key: entity_key.clone(),
        payload: payload_64.clone(),
    };
    let frame_4k = WireFrame::EntityTell {
        delivery_id: actor_core::CorrelationId(2),
        mode: TellMode::Tell,
        region_id: RegionId(7),
        tablet_id: TabletId(3),
        route_epoch: RouteEpoch(12),
        entity_key,
        payload: payload_4k.clone(),
    };

    let mut scratch = Vec::with_capacity(8192);

    group.throughput(Throughput::Bytes(64));
    group.bench_function("wire_encode_entity_tell_64b_nocrc", |b| {
        b.iter(|| {
            scratch.clear();
            encode_frame(
                black_box(&frame_64),
                false,
                DEFAULT_REMOTE_MAX_FRAME_BYTES,
                &mut scratch,
            )
            .unwrap();
            black_box(scratch.len())
        });
    });

    group.bench_function("wire_encode_entity_tell_64b_crc", |b| {
        b.iter(|| {
            scratch.clear();
            encode_frame(
                black_box(&frame_64),
                true,
                DEFAULT_REMOTE_MAX_FRAME_BYTES,
                &mut scratch,
            )
            .unwrap();
            black_box(scratch.len())
        });
    });

    group.bench_function("wire_encode_entity_tell_64b_crc_traced", |b| {
        b.iter(|| {
            scratch.clear();
            encode_frame_with_trace(
                black_box(&frame_64),
                Some(tc),
                true,
                DEFAULT_REMOTE_MAX_FRAME_BYTES,
                &mut scratch,
            )
            .unwrap();
            black_box(scratch.len())
        });
    });

    let mut encoded_64 = Vec::new();
    encode_frame(
        &frame_64,
        true,
        DEFAULT_REMOTE_MAX_FRAME_BYTES,
        &mut encoded_64,
    )
    .unwrap();
    group.bench_function("wire_decode_entity_tell_64b_crc", |b| {
        b.iter(|| {
            black_box(decode_frame(black_box(&encoded_64), DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap())
        });
    });

    group.throughput(Throughput::Bytes(4096));
    group.bench_function("wire_encode_entity_tell_4k_crc", |b| {
        b.iter(|| {
            scratch.clear();
            encode_frame(
                black_box(&frame_4k),
                true,
                DEFAULT_REMOTE_MAX_FRAME_BYTES,
                &mut scratch,
            )
            .unwrap();
            black_box(scratch.len())
        });
    });

    let mut encoded_4k = Vec::new();
    encode_frame(
        &frame_4k,
        true,
        DEFAULT_REMOTE_MAX_FRAME_BYTES,
        &mut encoded_4k,
    )
    .unwrap();
    group.bench_function("wire_decode_entity_tell_4k_crc", |b| {
        b.iter(|| {
            black_box(decode_frame(black_box(&encoded_4k), DEFAULT_REMOTE_MAX_FRAME_BYTES).unwrap())
        });
    });

    // WAL framing + CRC32C
    group.throughput(Throughput::Bytes(64));
    group.bench_function("wal_encode_event_64b", |b| {
        b.iter(|| {
            scratch.clear();
            black_box(
                wal_format::encode_event_frame(
                    "wallet-user-000042",
                    1,
                    1_700_000_000_000,
                    black_box(&payload_64),
                    wal_format::DEFAULT_MAX_FRAME_BYTES,
                    &mut scratch,
                )
                .unwrap(),
            )
        });
    });

    let mut wal_64 = Vec::new();
    wal_format::encode_event_frame(
        "wallet-user-000042",
        1,
        1_700_000_000_000,
        &payload_64,
        wal_format::DEFAULT_MAX_FRAME_BYTES,
        &mut wal_64,
    )
    .unwrap();
    group.bench_function("wal_decode_event_64b", |b| {
        b.iter(|| {
            black_box(
                wal_format::decode_single_frame(
                    black_box(&wal_64),
                    0,
                    wal_format::DEFAULT_MAX_FRAME_BYTES,
                )
                .unwrap(),
            )
        });
    });

    group.throughput(Throughput::Bytes(4096));
    group.bench_function("wal_encode_event_4k", |b| {
        b.iter(|| {
            scratch.clear();
            black_box(
                wal_format::encode_event_frame(
                    "wallet-user-000042",
                    1,
                    1_700_000_000_000,
                    black_box(&payload_4k),
                    wal_format::DEFAULT_MAX_FRAME_BYTES,
                    &mut scratch,
                )
                .unwrap(),
            )
        });
    });

    let mut wal_4k = Vec::new();
    wal_format::encode_event_frame(
        "wallet-user-000042",
        1,
        1_700_000_000_000,
        &payload_4k,
        wal_format::DEFAULT_MAX_FRAME_BYTES,
        &mut wal_4k,
    )
    .unwrap();
    group.bench_function("wal_decode_event_4k", |b| {
        b.iter(|| {
            black_box(
                wal_format::decode_single_frame(
                    black_box(&wal_4k),
                    0,
                    wal_format::DEFAULT_MAX_FRAME_BYTES,
                )
                .unwrap(),
            )
        });
    });

    group.bench_function("crc32c_4k", |b| {
        b.iter(|| black_box(wal_format::crc32c(black_box(&payload_4k))));
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_reply_channels,
    bench_mailboxes,
    bench_actor_loop,
    bench_sharding,
    bench_framing
);
criterion_main!(benches);
