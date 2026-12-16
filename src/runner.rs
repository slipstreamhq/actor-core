//! Cooperative actor execution loop with priority control plane, batch yielding,
//! stash replay, idle passivation, and Akka-style mailbox-preserving supervision.

use alloc::{boxed::Box, format, rc::Rc, string::String};
use core::{
    future::{Future, poll_fn},
    pin::{Pin, pin},
    task::{Context, Poll},
    time::Duration,
};

use crate::{
    actor::{Actor, ActorContext, ShardServices, Signal, SignalSender, StopRequest},
    error::ExitReason,
    id::{ActorId, ActorIdGenerator, Incarnation},
    mailbox::{DownEvent, MailboxReceiver, MailboxRecvItem, SystemSignal},
    observer::ActorSysStatus,
    refs::LocalRef,
    runtime::{ActorRuntime, RuntimeHandle},
    supervision::{ActorConfig, RestartTracker, SupervisionStrategy},
    supervisor::{ChildControlRx, ChildDirective, ChildExitReporter},
    trace::TraceContext,
};

/// Optional panic-isolation boundary around actor handler polls.
///
/// `actor-core` is `#![no_std]` and provides [`NoCatchBoundary`];
/// `glommio-actors` implements a `std::panic::catch_unwind` boundary honoring
/// [`PanicPolicy::Isolate`](crate::error::PanicPolicy::Isolate).
///
/// Implementing [`Self::catch`] makes the trait object-safe (`Rc<dyn PollBoundary>`),
/// allowing child actors spawned via [`ActorContext::spawn_child`] to inherit the
/// parent's panic isolation boundary without extra generic parameters.
pub trait PollBoundary: 'static {
    /// Invokes `f` inside this panic boundary, returning `Err(message)` if a panic was caught.
    fn catch(&self, f: &mut dyn FnMut()) -> Result<(), String>;

    /// Polls `future` once inside this panic boundary, returning `Err(message)` if a panic was caught.
    #[inline]
    fn poll_once<F: Future>(
        &self,
        future: Pin<&mut F>,
        cx: &mut Context<'_>,
    ) -> Result<Poll<F::Output>, String>
    where
        Self: Sized,
    {
        let mut fut = Some(future);
        let mut poll_res = Poll::Pending;
        self.catch(&mut || {
            if let Some(f) = fut.take() {
                poll_res = f.poll(cx);
            }
        })?;
        Ok(poll_res)
    }

    /// Executes `future`, returning `Ok(output)` on normal completion or
    /// `Err(message)` if a panic was caught and isolated.
    fn run<F: Future>(&self, future: F) -> impl Future<Output = Result<F::Output, String>>
    where
        Self: Sized,
    {
        async move {
            let mut fut = pin!(future);
            poll_fn(|cx| match self.poll_once(fut.as_mut(), cx) {
                Ok(Poll::Ready(val)) => Poll::Ready(Ok(val)),
                Ok(Poll::Pending) => Poll::Pending,
                Err(msg) => Poll::Ready(Err(msg)),
            })
            .await
        }
    }
}

impl PollBoundary for Rc<dyn PollBoundary> {
    #[inline]
    fn catch(&self, f: &mut dyn FnMut()) -> Result<(), String> {
        (**self).catch(f)
    }
}

/// Zero-overhead boundary that polls futures directly without catching panics.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoCatchBoundary;

impl PollBoundary for NoCatchBoundary {
    #[inline]
    fn catch(&self, f: &mut dyn FnMut()) -> Result<(), String> {
        f();
        Ok(())
    }

    #[inline]
    fn poll_once<F: Future>(
        &self,
        future: Pin<&mut F>,
        cx: &mut Context<'_>,
    ) -> Result<Poll<F::Output>, String> {
        Ok(future.poll(cx))
    }

    #[inline]
    async fn run<F: Future>(&self, future: F) -> Result<F::Output, String> {
        Ok(future.await)
    }
}

/// Optional hooks invoked by [`run_actor`] for entity passivation, child IDs, shard services, and exit cleanup.
#[derive(Default)]
pub struct RunnerHooks {
    /// Invoked when the actor's idle timer fires (or `ctx.passivate()` is called).
    pub on_passivate: Option<Rc<dyn Fn()>>,
    /// Invoked unconditionally once when the actor task exits (even if cancelled).
    pub on_exit: Option<Box<dyn FnOnce(ExitReason)>>,
    /// Optional shard-wide ID generator used when this actor spawns children via `ctx.spawn_child`.
    pub id_gen: Option<Rc<ActorIdGenerator>>,
    /// Optional shard-local [`ShardServices`] registry exposed via `ctx.service::<T>()`.
    pub services: Option<ShardServices>,
}

impl core::fmt::Debug for RunnerHooks {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("RunnerHooks")
            .field("has_passivate", &self.on_passivate.is_some())
            .field("has_exit", &self.on_exit.is_some())
            .field("has_id_gen", &self.id_gen.is_some())
            .field("has_services", &self.services.is_some())
            .finish()
    }
}

/// Drop guard guaranteeing `on_exit` runs even if the actor task is externally cancelled.
///
/// Always declared BEFORE `ActorContext` so `ActorContext::drop` cancels timers, kills
/// children, and notifies links first, and `ExitGuard::drop` fires `on_exit` last.
struct ExitGuard {
    hook: Option<Box<dyn FnOnce(ExitReason)>>,
    armed: bool,
}

impl ExitGuard {
    #[inline]
    fn new(hook: Option<Box<dyn FnOnce(ExitReason)>>) -> Self {
        Self { hook, armed: true }
    }

    #[inline]
    fn new_unarmed(hook: Option<Box<dyn FnOnce(ExitReason)>>) -> Self {
        Self { hook, armed: false }
    }

    #[inline]
    fn arm(&mut self) {
        self.armed = true;
    }

    #[inline]
    fn finish(mut self, reason: ExitReason) {
        self.armed = false;
        if let Some(hook) = self.hook.take() {
            hook(reason);
        }
    }
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if self.armed
            && let Some(hook) = self.hook.take()
        {
            hook(ExitReason::Killed);
        }
    }
}

async fn run_cancellable_by_kill<M, Rx, B, F>(
    rx: &Rx,
    boundary: &B,
    future: F,
) -> Option<Result<F::Output, String>>
where
    Rx: MailboxReceiver<M>,
    B: PollBoundary,
    F: Future,
{
    let mut fut = pin!(future);
    let mut kill = pin!(rx.wait_for_kill());
    poll_fn(|cx| match boundary.poll_once(fut.as_mut(), cx) {
        Ok(Poll::Ready(res)) => Poll::Ready(Some(Ok(res))),
        Err(panic_msg) => Poll::Ready(Some(Err(panic_msg))),
        Ok(Poll::Pending) => {
            if kill.as_mut().poll(cx).is_ready() {
                Poll::Ready(None)
            } else {
                Poll::Pending
            }
        }
    })
    .await
}

enum StepAction {
    Continue,
    Stop(ExitReason),
    Fail { reason: ExitReason, panicked: bool },
}

enum ControlEvent {
    Stop,
    DrainAndStop,
    Passivate,
    Kill,
    Down(DownEvent),
    Exit(DownEvent),
    Inspect,
    Timer(u64),
}

impl From<SystemSignal> for ControlEvent {
    fn from(sig: SystemSignal) -> Self {
        match sig {
            SystemSignal::Stop => Self::Stop,
            SystemSignal::DrainAndStop => Self::DrainAndStop,
            SystemSignal::Passivate => Self::Passivate,
            SystemSignal::Kill => Self::Kill,
            SystemSignal::Down(ev) => Self::Down(ev),
            SystemSignal::Exit(ev) => Self::Exit(ev),
            SystemSignal::Inspect => Self::Inspect,
            SystemSignal::Timer(token) => Self::Timer(token),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainExit {
    None,
    Normal,
    Passivated,
}

impl DrainExit {
    #[inline]
    const fn is_some(self) -> bool {
        !matches!(self, Self::None)
    }

    #[inline]
    fn take_reason(&mut self) -> Option<ExitReason> {
        let cur = *self;
        *self = Self::None;
        match cur {
            Self::None => None,
            Self::Normal => Some(ExitReason::Normal),
            Self::Passivated => Some(ExitReason::Passivated),
        }
    }

    #[inline]
    fn get_or_insert_normal(&mut self) {
        if matches!(self, Self::None) {
            *self = Self::Normal;
        }
    }

    #[inline]
    fn set_passivated(&mut self) {
        *self = Self::Passivated;
    }

    #[inline]
    fn get_or_insert_passivated(&mut self) {
        if matches!(self, Self::None) {
            *self = Self::Passivated;
        }
    }

    #[inline]
    fn unwrap_or_normal(self) -> ExitReason {
        match self {
            Self::None | Self::Normal => ExitReason::Normal,
            Self::Passivated => ExitReason::Passivated,
        }
    }
}

enum NextEvent<M> {
    Item(MailboxRecvItem<M>),
    IdleTimeout,
}

#[cold]
#[inline(never)]
fn recv_with_idle_timeout_boxed<'a, M, Rx, R>(
    rx: &'a mut Rx,
    runtime: &'a R,
    dur: Duration,
) -> Pin<Box<dyn Future<Output = (NextEvent<M>, bool)> + 'a>>
where
    Rx: MailboxReceiver<M>,
    R: ActorRuntime,
{
    Box::pin(async move {
        let mut recv_fut = pin!(rx.recv_into_mut());
        let mut sleep_fut = pin!(runtime.sleep(dur));
        let mut parked = false;
        let ev = poll_fn(|cx| {
            if let Poll::Ready(item) = recv_fut.as_mut().poll(cx) {
                return Poll::Ready(NextEvent::Item(item));
            }
            if sleep_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(NextEvent::IdleTimeout);
            }
            parked = true;
            Poll::Pending
        })
        .await;
        (ev, parked)
    })
}

async fn recv_with_optional_idle_mut<M, Rx, R>(
    rx: &mut Rx,
    runtime: &R,
    idle_timeout: Option<Duration>,
    draining: bool,
) -> (NextEvent<M>, bool)
where
    Rx: MailboxReceiver<M>,
    R: ActorRuntime,
{
    if let Some(dur) = idle_timeout
        && !draining
    {
        return recv_with_idle_timeout_boxed(rx, runtime, dur).await;
    }

    let mut recv_fut = pin!(rx.recv_into_mut());
    let mut parked = false;
    let ev = poll_fn(|cx| match recv_fut.as_mut().poll(cx) {
        Poll::Ready(item) => Poll::Ready(NextEvent::Item(item)),
        Poll::Pending => {
            parked = true;
            Poll::Pending
        }
    })
    .await;
    (ev, parked)
}

async fn wait_backoff_or_stop<M, Rx, R>(
    rx: &Rx,
    runtime: &R,
    backoff: Duration,
) -> Option<ExitReason>
where
    Rx: MailboxReceiver<M>,
    R: ActorRuntime,
{
    while let Some(sig) = rx.try_recv_system() {
        match sig {
            SystemSignal::Kill => return Some(ExitReason::Killed),
            SystemSignal::Stop | SystemSignal::DrainAndStop => return Some(ExitReason::Normal),
            SystemSignal::Passivate => return Some(ExitReason::Passivated),
            SystemSignal::Down(_)
            | SystemSignal::Exit(_)
            | SystemSignal::Inspect
            | SystemSignal::Timer(_) => {}
        }
    }
    if backoff.is_zero() {
        return None;
    }

    let mut sleep_fut = pin!(runtime.sleep(backoff));
    loop {
        let mut sig_fut = pin!(rx.recv_system());
        let outcome = poll_fn(|cx| {
            if let Poll::Ready(opt) = sig_fut.as_mut().poll(cx) {
                return Poll::Ready(Some(opt));
            }
            if sleep_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await;

        match outcome {
            None => return None,
            Some(None) => return Some(ExitReason::Normal),
            Some(Some(SystemSignal::Kill)) => return Some(ExitReason::Killed),
            Some(Some(SystemSignal::Stop | SystemSignal::DrainAndStop)) => {
                return Some(ExitReason::Normal);
            }
            Some(Some(SystemSignal::Passivate)) => return Some(ExitReason::Passivated),
            Some(Some(
                SystemSignal::Down(_)
                | SystemSignal::Exit(_)
                | SystemSignal::Inspect
                | SystemSignal::Timer(_),
            )) => continue,
        }
    }
}

/// Drop-order-enforcing container: `ctx` drops FIRST (cancelling timers, killing children,
/// notifying links), `exit_guard` drops SECOND (`hooks.on_exit`), and caller `guard` drops LAST
/// (clearing actor tables and decrementing shutdown gates).
struct RunnerDropOrder<A: Actor, G> {
    ctx: ActorContext<A>,
    exit_guard: ExitGuard,
    guard: Option<G>,
}

/// Runs an actor lifecycle loop on `runtime` over `rx`, applying supervision restarts
/// while preserving the actor's [`ActorId`] and mailbox.
#[allow(clippy::too_many_arguments)]
pub fn run_actor<A, F, Rx, R, B>(
    actor_id: ActorId,
    factory: F,
    rx: Rx,
    signal_tx: SignalSender,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    hooks: RunnerHooks,
) -> impl Future<Output = ExitReason>
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let id_gen = hooks
        .id_gen
        .clone()
        .unwrap_or_else(|| Rc::new(ActorIdGenerator::new(actor_id.node(), actor_id.shard())));
    let runtime_handle = RuntimeHandle::new(runtime.clone(), id_gen);
    let dyn_boundary: Rc<dyn PollBoundary> = Rc::new(boundary.clone());
    run_actor_with_handles(
        actor_id,
        factory,
        rx,
        Some(signal_tx),
        self_local,
        config,
        runtime,
        boundary,
        runtime_handle,
        dyn_boundary,
        hooks,
    )
}

/// Runs an actor lifecycle loop reusing pre-built shard-level [`RuntimeHandle`] and
/// `Rc<dyn PollBoundary>` handles to avoid per-actor heap allocations.
///
/// Passing `signal_tx: None` derives the actor's control-lane [`SignalSender`] lazily from
/// `self_local` or `SharedMailboxRx` only when needed.
#[allow(clippy::too_many_arguments)]
pub fn run_actor_with_handles<A, F, Rx, R, B>(
    actor_id: ActorId,
    factory: F,
    rx: Rx,
    signal_tx: Option<SignalSender>,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    runtime_handle: RuntimeHandle,
    dyn_boundary: Rc<dyn PollBoundary>,
    hooks: RunnerHooks,
) -> impl Future<Output = ExitReason>
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    run_actor_core(
        actor_id,
        factory,
        rx,
        signal_tx,
        self_local,
        config,
        runtime,
        boundary,
        runtime_handle,
        dyn_boundary,
        hooks,
        (),
        |_, reason| reason,
    )
}

/// Runs an actor lifecycle loop attaching a caller-owned RAII `guard` directly inside the
/// runner's single coroutine (avoiding outer `async move` wrapper duplication).
///
/// On normal exit, `on_done(guard, reason)` runs after `ctx` cleanup, `rx.close()`, and
/// `hooks.on_exit`. On cancellation/drop, `guard` is dropped strictly after `ctx` and
/// `hooks.on_exit`.
#[allow(clippy::too_many_arguments)]
pub fn run_actor_with_guard<A, F, Rx, R, B, G, OnDone>(
    actor_id: ActorId,
    factory: F,
    rx: Rx,
    signal_tx: Option<SignalSender>,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    runtime_handle: RuntimeHandle,
    dyn_boundary: Rc<dyn PollBoundary>,
    hooks: RunnerHooks,
    guard: G,
    on_done: OnDone,
) -> impl Future<Output = ()>
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
    OnDone: FnOnce(G, ExitReason),
{
    run_actor_core(
        actor_id,
        factory,
        rx,
        signal_tx,
        self_local,
        config,
        runtime,
        boundary,
        runtime_handle,
        dyn_boundary,
        hooks,
        guard,
        on_done,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_actor_core<A, F, Rx, R, B, G, Out, OnDone>(
    actor_id: ActorId,
    mut factory: F,
    mut rx: Rx,
    signal_tx: Option<SignalSender>,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    runtime_handle: RuntimeHandle,
    dyn_boundary: Rc<dyn PollBoundary>,
    hooks: RunnerHooks,
    guard: G,
    on_done: OnDone,
) -> impl Future<Output = Out>
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
    OnDone: FnOnce(G, ExitReason) -> Out,
{
    // Destructure config/hooks and construct ActorContext synchronously BEFORE entering
    // `async move` so dead arguments (`ActorConfig`, `RunnerHooks`, `signal_tx`, etc.) are
    // never stored inside the coroutine state machine.
    let ActorConfig {
        mailbox,
        supervision,
        idle_timeout,
        ..
    } = config;
    let RunnerHooks {
        on_passivate,
        on_exit,
        services,
        ..
    } = hooks;

    let mut incarnation = Incarnation::INITIAL;
    let mut restart_tracker: Option<Box<RestartTracker>> = match supervision {
        SupervisionStrategy::Stop => None,
        SupervisionStrategy::Restart(policy) => Some(Box::new(RestartTracker::new(policy))),
    };

    let ctx = ActorContext::<A>::from_mailbox(
        actor_id,
        incarnation,
        mailbox.stash_capacity,
        &rx,
        signal_tx,
        self_local,
        runtime_handle,
        dyn_boundary,
        on_passivate,
        services.unwrap_or_default(),
    );
    let mut drops = RunnerDropOrder {
        ctx,
        exit_guard: ExitGuard::new_unarmed(on_exit),
        guard: Some(guard),
    };
    let batch_size = mailbox.effective_batch_size();

    async move {
        drops.exit_guard.arm();
        let mut last_failure: Option<Box<ExitReason>> = None;

        let final_reason = loop {
            drops.ctx.clear_stop_request();
            let mut actor_opt: Option<A> = None;
            let factory_res = boundary.catch(&mut || {
                actor_opt = Some(factory());
            });
            if let Err(panic_msg) = factory_res {
                let reason = ExitReason::Panicked(panic_msg);
                match Box::pin(handle_failure(
                    &rx,
                    &runtime,
                    &mut restart_tracker,
                    reason,
                    &mut incarnation,
                    &mut drops.ctx,
                    &mut last_failure,
                ))
                .await
                {
                    Some(terminal) => break terminal,
                    None => continue,
                }
            }

            let start_outcome = {
                let actor = actor_opt.as_mut().expect("actor just created");
                if let Some(prev_reason) = last_failure.as_deref() {
                    Box::pin(run_cancellable_by_kill(
                        &rx,
                        &boundary,
                        actor.on_restart(prev_reason, &mut drops.ctx),
                    ))
                    .await
                } else {
                    run_cancellable_by_kill(&rx, &boundary, actor.on_start(&mut drops.ctx)).await
                }
            };

            let start_action = match start_outcome {
                None => StepAction::Stop(ExitReason::Killed),
                Some(Ok(Ok(()))) => match drops.ctx.stop_request() {
                    StopRequest::None => StepAction::Continue,
                    StopRequest::Stop => StepAction::Stop(ExitReason::Normal),
                    StopRequest::Passivate => StepAction::Stop(ExitReason::Passivated),
                },
                Some(Ok(Err(err))) => StepAction::Fail {
                    reason: ExitReason::Failed(format!("{err}")),
                    panicked: false,
                },
                Some(Err(panic_msg)) => StepAction::Fail {
                    reason: ExitReason::Panicked(panic_msg),
                    panicked: true,
                },
            };

            let run_action = match start_action {
                StepAction::Continue => {
                    drive_actor_loop(
                        actor_opt.as_mut().expect("actor live"),
                        &mut drops.ctx,
                        &mut rx,
                        &runtime,
                        &boundary,
                        batch_size,
                        idle_timeout,
                    )
                    .await
                }
                other => other,
            };

            match run_action {
                StepAction::Continue => unreachable!("drive_actor_loop exits with Stop or Fail"),
                StepAction::Stop(reason) => {
                    drops.ctx.cancel_all_timers();
                    if drops.ctx.child_count() > 0 {
                        Box::pin(stop_children(&drops.ctx, &rx, reason == ExitReason::Killed))
                            .await;
                    }
                    if reason != ExitReason::Killed
                        && let Some(mut actor) = actor_opt.take()
                    {
                        let _ = run_cancellable_by_kill(
                            &rx,
                            &boundary,
                            actor.on_stop(&reason, &mut drops.ctx),
                        )
                        .await;
                    }
                    drop(actor_opt.take());
                    drops.ctx.drain_stash_all();
                    drops.ctx.notify_links_and_clear(reason.clone());
                    break reason;
                }
                StepAction::Fail { reason, panicked } => {
                    drops.ctx.cancel_all_timers();
                    if drops.ctx.child_count() > 0 {
                        Box::pin(stop_children(&drops.ctx, &rx, panicked)).await;
                    }
                    if panicked {
                        drop(actor_opt.take());
                    } else if let Some(mut actor) = actor_opt.take() {
                        let _ = Box::pin(boundary.run(actor.on_stop(&reason, &mut drops.ctx)))
                            .await;
                    }
                    drops.ctx.drain_stash_all();
                    drops.ctx.notify_links_and_clear(reason.clone());

                    match Box::pin(handle_failure(
                        &rx,
                        &runtime,
                        &mut restart_tracker,
                        reason,
                        &mut incarnation,
                        &mut drops.ctx,
                        &mut last_failure,
                    ))
                    .await
                    {
                        Some(terminal) => break terminal,
                        None => continue,
                    }
                }
            }
        };

        drops.ctx.cancel_all_timers();
        drops.ctx.disarm_drop_cleanup();
        rx.close(incarnation, final_reason.clone());
        let RunnerDropOrder {
            ctx,
            exit_guard,
            mut guard,
        } = drops;
        drop(ctx);
        drop(rx);
        exit_guard.finish(final_reason.clone());
        on_done(guard.take().expect("runner guard present"), final_reason)
    }
}

/// Runs a child actor under the coordinated lifecycle control of a [`SupervisorActor`](crate::supervisor::SupervisorActor).
///
/// Unlike [`run_actor`], failures and `Suspend` directives drop the actor instance,
/// cancel timers, tear down child subtrees, and pause **without closing `rx`**, so
/// `OneForOne`, `OneForAll`, and `RestForOne` restarts preserve the child's mailbox
/// and actor references.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_supervised_actor<A, F, Rx, R, B>(
    actor_id: ActorId,
    mut factory: F,
    mut rx: Rx,
    signal_tx: SignalSender,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    hooks: RunnerHooks,
    ctrl_rx: ChildControlRx,
    report_exit: ChildExitReporter,
) -> ExitReason
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let mut incarnation = Incarnation::INITIAL;
    let mut first_start = true;

    let id_gen = hooks
        .id_gen
        .unwrap_or_else(|| Rc::new(ActorIdGenerator::new(actor_id.node(), actor_id.shard())));
    let runtime_handle = RuntimeHandle::new(runtime.clone(), id_gen);
    let dyn_boundary: Rc<dyn PollBoundary> = Rc::new(boundary.clone());

    let services = hooks.services.unwrap_or_default();
    // Declare ExitGuard BEFORE ctx so abnormal drops clean up ctx's timers/children/links first.
    let exit_guard = ExitGuard::new(hooks.on_exit);
    let mut ctx = ActorContext::<A>::from_mailbox(
        actor_id,
        incarnation,
        config.mailbox.stash_capacity,
        &rx,
        Some(signal_tx),
        self_local,
        runtime_handle,
        dyn_boundary,
        hooks.on_passivate.clone(),
        services,
    );

    let batch_size = config.mailbox.effective_batch_size();

    let final_reason = loop {
        let directive = {
            let mut recv_dir = pin!(ctrl_rx.recv());
            let mut kill_fut = pin!(rx.wait_for_kill());
            poll_fn(|cx| {
                if let Poll::Ready(opt) = recv_dir.as_mut().poll(cx) {
                    return Poll::Ready(Some(opt));
                }
                if kill_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                Poll::Pending
            })
            .await
        };

        let Some(Some(directive)) = directive else {
            break ExitReason::Killed;
        };

        match directive {
            ChildDirective::Terminate { reason, ack, .. } => {
                ctx.cancel_all_timers();
                ctx.disarm_drop_cleanup();
                rx.close(incarnation, reason.clone());
                let _ = ack.send(());
                exit_guard.finish(reason.clone());
                return reason;
            }
            ChildDirective::Suspend { ack, .. } => {
                ctrl_rx.clear_force_interrupt();
                let _ = ack.send(());
                continue;
            }
            ChildDirective::Restart { reason, ready } => {
                ctrl_rx.clear_force_interrupt();
                ctx.clear_stop_request();
                if !first_start {
                    incarnation = incarnation.next();
                    ctx.set_incarnation(incarnation);
                }
                first_start = false;

                let mut actor_opt = match boundary.run(async { factory() }).await {
                    Ok(actor) => Some(actor),
                    Err(panic_msg) => {
                        let _ = ready.send(Err(ExitReason::Panicked(panic_msg)));
                        continue;
                    }
                };

                let start_outcome = {
                    let actor = actor_opt.as_mut().expect("actor created");
                    if let Some(prev_reason) = &reason {
                        run_supervised_future(
                            &rx,
                            &ctrl_rx,
                            &boundary,
                            actor.on_restart(prev_reason, &mut ctx),
                        )
                        .await
                    } else {
                        run_supervised_future(&rx, &ctrl_rx, &boundary, actor.on_start(&mut ctx))
                            .await
                    }
                };

                match start_outcome {
                    SupervisedFutureOutcome::Completed(Ok(Ok(()))) => {
                        let _ = ready.send(Ok(incarnation));
                    }
                    SupervisedFutureOutcome::Completed(Ok(Err(err))) => {
                        let fail_reason = ExitReason::Failed(format!("{err}"));
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, false).await;
                        if let Some(mut actor) = actor_opt.take() {
                            let _ = boundary.run(actor.on_stop(&fail_reason, &mut ctx)).await;
                        }
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(fail_reason.clone());
                        let _ = ready.send(Err(fail_reason));
                        continue;
                    }
                    SupervisedFutureOutcome::Completed(Err(panic_msg)) => {
                        let fail_reason = ExitReason::Panicked(panic_msg);
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(fail_reason.clone());
                        let _ = ready.send(Err(fail_reason));
                        continue;
                    }
                    SupervisedFutureOutcome::Killed => {
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(ExitReason::Killed);
                        let _ = ready.send(Err(ExitReason::Killed));
                        break ExitReason::Killed;
                    }
                    SupervisedFutureOutcome::ForceSuspended => {
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(ExitReason::Normal);
                        let _ = ready.send(Err(ExitReason::Normal));
                        continue;
                    }
                }

                let outcome = drive_supervised_loop(
                    actor_opt.as_mut().expect("actor live"),
                    &mut ctx,
                    &mut rx,
                    &ctrl_rx,
                    &runtime,
                    &boundary,
                    batch_size,
                    config.idle_timeout,
                )
                .await;

                match outcome {
                    SupervisedLoopExit::Action(StepAction::Stop(stop_reason)) => {
                        ctx.cancel_all_timers();
                        stop_children_supervised(
                            &ctx,
                            &rx,
                            &ctrl_rx,
                            stop_reason == ExitReason::Killed,
                        )
                        .await;
                        let mut killed_during_stop = stop_reason == ExitReason::Killed;
                        if stop_reason != ExitReason::Killed
                            && let Some(mut actor) = actor_opt.take()
                        {
                            let stop_out = run_supervised_future(
                                &rx,
                                &ctrl_rx,
                                &boundary,
                                actor.on_stop(&stop_reason, &mut ctx),
                            )
                            .await;
                            if matches!(stop_out, SupervisedFutureOutcome::Killed) {
                                killed_during_stop = true;
                            }
                        }
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        let effective_reason = if killed_during_stop {
                            ExitReason::Killed
                        } else {
                            stop_reason
                        };
                        ctx.notify_links_and_clear(effective_reason.clone());
                        report_exit(actor_id, incarnation, effective_reason);
                        if killed_during_stop {
                            break ExitReason::Killed;
                        }
                    }
                    SupervisedLoopExit::Action(StepAction::Fail {
                        reason: fail_reason,
                        panicked,
                    }) => {
                        ctx.cancel_all_timers();
                        stop_children_supervised(&ctx, &rx, &ctrl_rx, panicked).await;
                        let mut killed_during_stop = false;
                        if panicked {
                            drop(actor_opt.take());
                        } else if let Some(mut actor) = actor_opt.take() {
                            let stop_out = run_supervised_future(
                                &rx,
                                &ctrl_rx,
                                &boundary,
                                actor.on_stop(&fail_reason, &mut ctx),
                            )
                            .await;
                            if matches!(stop_out, SupervisedFutureOutcome::Killed) {
                                killed_during_stop = true;
                            }
                        }
                        ctx.drain_stash_all();
                        let effective_reason = if killed_during_stop {
                            ExitReason::Killed
                        } else {
                            fail_reason
                        };
                        ctx.notify_links_and_clear(effective_reason.clone());
                        report_exit(actor_id, incarnation, effective_reason);
                        if killed_during_stop {
                            break ExitReason::Killed;
                        }
                    }
                    SupervisedLoopExit::Action(StepAction::Continue) => {
                        unreachable!("supervised loop does not exit with Continue");
                    }
                    SupervisedLoopExit::Directive(ChildDirective::Suspend { force, ack }) => {
                        ctx.cancel_all_timers();
                        stop_children_supervised(&ctx, &rx, &ctrl_rx, force).await;
                        if !force
                            && let Some(mut actor) = actor_opt.take()
                        {
                            let _ = run_supervised_future(
                                &rx,
                                &ctrl_rx,
                                &boundary,
                                actor.on_stop(&ExitReason::Normal, &mut ctx),
                            )
                            .await;
                        }
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(ExitReason::Normal);
                        ctrl_rx.clear_force_interrupt();
                        let _ = ack.send(());
                    }
                    SupervisedLoopExit::Directive(ChildDirective::Terminate {
                        force,
                        reason: term_reason,
                        ack,
                    }) => {
                        ctx.cancel_all_timers();
                        stop_children_supervised(&ctx, &rx, &ctrl_rx, force).await;
                        if !force
                            && let Some(mut actor) = actor_opt.take()
                        {
                            let _ = run_supervised_future(
                                &rx,
                                &ctrl_rx,
                                &boundary,
                                actor.on_stop(&term_reason, &mut ctx),
                            )
                            .await;
                        }
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(term_reason.clone());
                        ctx.cancel_all_timers();
                        ctx.disarm_drop_cleanup();
                        rx.close(incarnation, term_reason.clone());
                        let _ = ack.send(());
                        exit_guard.finish(term_reason.clone());
                        return term_reason;
                    }
                    SupervisedLoopExit::Directive(ChildDirective::Restart { ready, .. }) => {
                        let _ = ready.send(Ok(incarnation));
                    }
                    SupervisedLoopExit::SupervisorGone => {
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        ctx.drain_stash_all();
                        ctx.notify_links_and_clear(ExitReason::Killed);
                        break ExitReason::Killed;
                    }
                }
            }
        }
    };

    ctx.cancel_all_timers();
    ctx.disarm_drop_cleanup();
    rx.close(incarnation, final_reason.clone());
    exit_guard.finish(final_reason.clone());
    final_reason
}

enum SupervisedFutureOutcome<T> {
    Completed(Result<T, String>),
    Killed,
    ForceSuspended,
}

async fn run_supervised_future<M, Rx, B, F>(
    rx: &Rx,
    ctrl_rx: &ChildControlRx,
    boundary: &B,
    future: F,
) -> SupervisedFutureOutcome<F::Output>
where
    Rx: MailboxReceiver<M>,
    B: PollBoundary + Clone,
    F: Future,
{
    let mut fut = pin!(future);
    let mut kill = pin!(rx.wait_for_kill());
    let mut force = pin!(ctrl_rx.wait_force_interrupt());
    poll_fn(|cx| match boundary.poll_once(fut.as_mut(), cx) {
        Ok(Poll::Ready(res)) => Poll::Ready(SupervisedFutureOutcome::Completed(Ok(res))),
        Err(panic_msg) => Poll::Ready(SupervisedFutureOutcome::Completed(Err(panic_msg))),
        Ok(Poll::Pending) => {
            if kill.as_mut().poll(cx).is_ready() {
                return Poll::Ready(SupervisedFutureOutcome::Killed);
            }
            if force.as_mut().poll(cx).is_ready() {
                return Poll::Ready(SupervisedFutureOutcome::ForceSuspended);
            }
            Poll::Pending
        }
    })
    .await
}

enum SupervisedLoopExit {
    Action(StepAction),
    Directive(ChildDirective),
    SupervisorGone,
}

#[allow(clippy::too_many_arguments)]
async fn drive_supervised_loop<A, Rx, R, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &mut Rx,
    ctrl_rx: &ChildControlRx,
    runtime: &R,
    boundary: &B,
    batch_size: usize,
    idle_timeout: Option<Duration>,
) -> SupervisedLoopExit
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let mut drain_exit = DrainExit::None;

    loop {
        if let Some(dir) = ctrl_rx.try_recv() {
            return SupervisedLoopExit::Directive(dir);
        }
        if ctrl_rx.is_supervisor_dropped() {
            return SupervisedLoopExit::SupervisorGone;
        }

        let mut processed = 0usize;
        while processed < batch_size {
            if let Some(dir) = ctrl_rx.try_recv() {
                rx.flush_local_credit();
                return SupervisedLoopExit::Directive(dir);
            }

            let next_item = if ctx.has_replay() {
                if let Some(sig) = rx.try_recv_system() {
                    Some(MailboxRecvItem::System(Box::new(sig)))
                } else {
                    match ctx.pop_replay_traced() {
                        Some((replayed, None)) => Some(MailboxRecvItem::User(replayed)),
                        Some((replayed, Some(tc))) => {
                            Some(MailboxRecvItem::UserTraced(Box::new((replayed, tc))))
                        }
                        None => None,
                    }
                }
            } else {
                rx.try_recv_batch_item()
            };

            let (msg, trace) = match next_item {
                Some(MailboxRecvItem::User(msg)) => (msg, None),
                Some(MailboxRecvItem::UserTraced(boxed)) => {
                    let (msg, tc) = *boxed;
                    (msg, Some(tc))
                }
                Some(MailboxRecvItem::System(sig)) => {
                    rx.flush_local_credit();
                    if let Some(action) = Box::pin(handle_control_event(
                        actor,
                        ctx,
                        &*rx,
                        boundary,
                        (*sig).into(),
                        &mut drain_exit,
                    ))
                    .await
                    {
                        return SupervisedLoopExit::Action(action);
                    }
                    continue;
                }
                Some(MailboxRecvItem::Closed) | None => {
                    rx.flush_local_credit();
                    if let Some(reason) = drain_exit.take_reason() {
                        return SupervisedLoopExit::Action(StepAction::Stop(reason));
                    }
                    if idle_timeout.is_some() && rx.is_draining() {
                        return SupervisedLoopExit::Action(StepAction::Stop(ExitReason::Normal));
                    }
                    break;
                }
            };

            rx.flush_local_credit();
            if let Some(exit) =
                dispatch_supervised_msg(actor, ctx, &*rx, ctrl_rx, boundary, msg, trace).await
            {
                return *exit;
            }
            processed += 1;

            if runtime.need_preempt() {
                break;
            }
        }

        rx.flush_local_credit();
        if processed > 0 && (processed >= batch_size || runtime.need_preempt()) {
            runtime.yield_if_needed().await;
            continue;
        }

        if ctx.has_replay() {
            continue;
        }

        let draining = drain_exit.is_some();
        let event = {
            let mut recv_fut = pin!(recv_with_optional_idle_mut(
                rx,
                runtime,
                idle_timeout,
                draining,
            ));
            let mut dir_fut = pin!(ctrl_rx.wait_directive());
            poll_fn(|cx| {
                if dir_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                if let Poll::Ready((ev, _)) = recv_fut.as_mut().poll(cx) {
                    return Poll::Ready(Some(ev));
                }
                Poll::Pending
            })
            .await
        };

        let Some(event) = event else {
            if let Some(dir) = ctrl_rx.try_recv() {
                return SupervisedLoopExit::Directive(dir);
            }
            if ctrl_rx.is_supervisor_dropped() {
                return SupervisedLoopExit::SupervisorGone;
            }
            continue;
        };

        match event {
            NextEvent::Item(MailboxRecvItem::System(sig)) => {
                if let Some(action) = Box::pin(handle_control_event(
                    actor,
                    ctx,
                    &*rx,
                    boundary,
                    (*sig).into(),
                    &mut drain_exit,
                ))
                .await
                {
                    return SupervisedLoopExit::Action(action);
                }
            }
            NextEvent::Item(MailboxRecvItem::User(msg)) => {
                if let Some(exit) =
                    dispatch_supervised_msg(actor, ctx, &*rx, ctrl_rx, boundary, msg, None).await
                {
                    return *exit;
                }
                if runtime.need_preempt() || batch_size <= 1 {
                    runtime.yield_if_needed().await;
                }
            }
            NextEvent::Item(MailboxRecvItem::UserTraced(boxed)) => {
                let (msg, tc) = *boxed;
                if let Some(exit) =
                    dispatch_supervised_msg(actor, ctx, &*rx, ctrl_rx, boundary, msg, Some(tc))
                        .await
                {
                    return *exit;
                }
                if runtime.need_preempt() || batch_size <= 1 {
                    runtime.yield_if_needed().await;
                }
            }
            NextEvent::Item(MailboxRecvItem::Closed) => {
                return SupervisedLoopExit::Action(StepAction::Stop(drain_exit.unwrap_or_normal()));
            }
            NextEvent::IdleTimeout => {
                if !ctx.try_fire_passivate_hook() {
                    rx.mark_draining();
                    drain_exit.get_or_insert_passivated();
                }
            }
        }
    }
}

#[inline]
async fn dispatch_supervised_msg<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    ctrl_rx: &ChildControlRx,
    boundary: &B,
    msg: A::Msg,
    msg_trace: Option<TraceContext>,
) -> Option<Box<SupervisedLoopExit>>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary + Clone,
{
    if msg_trace.is_some() {
        ctx.set_trace_context(msg_trace);
    }
    let outcome = {
        let mut fut = pin!(actor.handle(msg, ctx));
        let mut kill = pin!(rx.wait_for_kill());
        let mut force = pin!(ctrl_rx.wait_force_interrupt());
        poll_fn(|cx| {
            let polled = {
                #[cfg(feature = "std")]
                let _trace_guard = crate::trace::enter_trace_context(msg_trace);
                boundary.poll_once(fut.as_mut(), cx)
            };
            match polled {
                Ok(Poll::Ready(res)) => Poll::Ready(SupervisedFutureOutcome::Completed(Ok(res))),
                Err(panic_msg) => Poll::Ready(SupervisedFutureOutcome::Completed(Err(panic_msg))),
                Ok(Poll::Pending) => {
                    if kill.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(SupervisedFutureOutcome::Killed);
                    }
                    if force.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(SupervisedFutureOutcome::ForceSuspended);
                    }
                    Poll::Pending
                }
            }
        })
        .await
    };
    if msg_trace.is_some() || ctx.trace_context().is_some() {
        ctx.set_trace_context(None);
    }

    match outcome {
        SupervisedFutureOutcome::Completed(Ok(Ok(()))) => match ctx.stop_request() {
            StopRequest::None => None,
            StopRequest::Stop => Some(Box::new(SupervisedLoopExit::Action(StepAction::Stop(
                ExitReason::Normal,
            )))),
            StopRequest::Passivate => Some(Box::new(SupervisedLoopExit::Action(StepAction::Stop(
                ExitReason::Passivated,
            )))),
        },
        SupervisedFutureOutcome::Killed => Some(Box::new(SupervisedLoopExit::Action(
            StepAction::Stop(ExitReason::Killed),
        ))),
        SupervisedFutureOutcome::ForceSuspended => {
            if let Some(dir) = ctrl_rx.try_recv() {
                Some(Box::new(SupervisedLoopExit::Directive(dir)))
            } else {
                Some(Box::new(SupervisedLoopExit::SupervisorGone))
            }
        }
        SupervisedFutureOutcome::Completed(Ok(Err(err))) => {
            Some(Box::new(SupervisedLoopExit::Action(StepAction::Fail {
                reason: ExitReason::Failed(format!("{err}")),
                panicked: false,
            })))
        }
        SupervisedFutureOutcome::Completed(Err(panic_msg)) => {
            Some(Box::new(SupervisedLoopExit::Action(StepAction::Fail {
                reason: ExitReason::Panicked(panic_msg),
                panicked: true,
            })))
        }
    }
}

async fn stop_children<A, Rx>(ctx: &ActorContext<A>, rx: &Rx, force_kill: bool)
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
{
    if ctx.child_count() == 0 {
        return;
    }
    if force_kill {
        ctx.kill_all_children();
        ctx.wait_all_children_stopped().await;
        return;
    }
    ctx.drain_stop_all_children();
    let killed = {
        let mut wait_fut = pin!(ctx.wait_all_children_stopped());
        let mut kill_fut = pin!(rx.wait_for_kill());
        poll_fn(|cx| {
            if wait_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(false);
            }
            if kill_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(true);
            }
            Poll::Pending
        })
        .await
    };
    if killed {
        ctx.kill_all_children();
        ctx.wait_all_children_stopped().await;
    }
}

async fn stop_children_supervised<A, Rx>(
    ctx: &ActorContext<A>,
    rx: &Rx,
    ctrl_rx: &ChildControlRx,
    force_kill: bool,
) where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
{
    if ctx.child_count() == 0 {
        return;
    }
    if force_kill {
        ctx.kill_all_children();
        ctx.wait_all_children_stopped().await;
        return;
    }
    ctx.drain_stop_all_children();
    let forced = {
        let mut wait_fut = pin!(ctx.wait_all_children_stopped());
        let mut kill_fut = pin!(rx.wait_for_kill());
        let mut force_fut = pin!(ctrl_rx.wait_force_interrupt());
        poll_fn(|cx| {
            if wait_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(false);
            }
            if kill_fut.as_mut().poll(cx).is_ready() || force_fut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(true);
            }
            Poll::Pending
        })
        .await
    };
    if forced {
        ctx.kill_all_children();
        ctx.wait_all_children_stopped().await;
    }
}

async fn handle_failure<A, M, Rx, R>(
    rx: &Rx,
    runtime: &R,
    restart_tracker: &mut Option<Box<RestartTracker>>,
    reason: ExitReason,
    incarnation: &mut Incarnation,
    ctx: &mut ActorContext<A>,
    last_failure: &mut Option<Box<ExitReason>>,
) -> Option<ExitReason>
where
    A: Actor,
    Rx: MailboxReceiver<M>,
    R: ActorRuntime,
{
    let Some(tracker) = restart_tracker.as_deref_mut() else {
        return Some(reason);
    };
    if !tracker.allow_restart(runtime.now()) {
        return Some(ExitReason::RestartLimitExceeded {
            last_reason: Box::new(reason),
        });
    }
    let backoff = tracker.backoff();
    if let Some(stop_reason) = wait_backoff_or_stop(rx, runtime, backoff).await {
        return Some(stop_reason);
    }
    *incarnation = incarnation.next();
    ctx.set_incarnation(*incarnation);
    *last_failure = Some(Box::new(reason));
    None
}

#[allow(clippy::too_many_arguments)]
async fn drive_actor_loop<A, Rx, R, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &mut Rx,
    runtime: &R,
    boundary: &B,
    batch_size: usize,
    idle_timeout: Option<Duration>,
) -> StepAction
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary,
{
    let mut drain_exit = DrainExit::None;
    let mut processed = 0usize;
    let mut skip_try_recv = false;

    loop {
        let next_item = if !skip_try_recv {
            if ctx.has_replay() {
                if let Some(sig) = rx.try_recv_system() {
                    Some(MailboxRecvItem::System(Box::new(sig)))
                } else {
                    match ctx.pop_replay_traced() {
                        Some((replayed, None)) => Some(MailboxRecvItem::User(replayed)),
                        Some((replayed, Some(tc))) => {
                            Some(MailboxRecvItem::UserTraced(Box::new((replayed, tc))))
                        }
                        None => None,
                    }
                }
            } else {
                rx.try_recv_batch_item()
            }
        } else {
            skip_try_recv = false;
            None
        };

        let item = match next_item {
            Some(item) => item,
            None => {
                rx.flush_local_credit();
                if let Some(reason) = drain_exit.take_reason() {
                    return StepAction::Stop(reason);
                }
                if idle_timeout.is_some() && rx.is_draining() {
                    return StepAction::Stop(ExitReason::Normal);
                }

                let draining = drain_exit.is_some();
                let (ev, parked) =
                    recv_with_optional_idle_mut(rx, runtime, idle_timeout, draining).await;
                if parked {
                    processed = 0;
                }
                match ev {
                    NextEvent::Item(item) => {
                        if matches!(
                            item,
                            MailboxRecvItem::User(_) | MailboxRecvItem::UserTraced(_)
                        ) && rx.was_empty_after_recv()
                            && !drain_exit.is_some()
                            && idle_timeout.is_none()
                        {
                            skip_try_recv = true;
                        }
                        item
                    }
                    NextEvent::IdleTimeout => {
                        if !ctx.try_fire_passivate_hook() {
                            rx.mark_draining();
                            drain_exit.get_or_insert_passivated();
                        }
                        continue;
                    }
                }
            }
        };

        let msg = match item {
            MailboxRecvItem::User(msg) => msg,
            MailboxRecvItem::UserTraced(boxed) => {
                if let Some(terminal) =
                    Box::pin(dispatch_user_msg_traced(actor, ctx, rx, boundary, boxed)).await
                {
                    return *terminal;
                }
                processed += 1;
                if ctx.has_replay() {
                    skip_try_recv = false;
                }
                if processed >= batch_size || runtime.need_preempt() {
                    rx.flush_local_credit();
                    runtime.yield_if_needed().await;
                    processed = 0;
                    skip_try_recv = false;
                }
                continue;
            }
            MailboxRecvItem::System(sig) => {
                rx.flush_local_credit();
                if let Some(action) = Box::pin(handle_control_event(
                    actor,
                    ctx,
                    &*rx,
                    boundary,
                    (*sig).into(),
                    &mut drain_exit,
                ))
                .await
                {
                    return action;
                }
                continue;
            }
            MailboxRecvItem::Closed => {
                rx.flush_local_credit();
                return StepAction::Stop(drain_exit.unwrap_or_normal());
            }
        };

        if let Some(terminal) = dispatch_user_msg_untraced(actor, ctx, rx, boundary, msg).await {
            rx.flush_local_credit();
            return *terminal;
        }
        processed += 1;
        if ctx.has_replay() {
            skip_try_recv = false;
        }
        if processed >= batch_size || runtime.need_preempt() {
            rx.flush_local_credit();
            runtime.yield_if_needed().await;
            processed = 0;
            skip_try_recv = false;
        }
    }
}

#[cold]
async fn handle_control_event<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    boundary: &B,
    event: ControlEvent,
    drain_exit: &mut DrainExit,
) -> Option<StepAction>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    match event {
        ControlEvent::Kill => Some(StepAction::Stop(ExitReason::Killed)),
        ControlEvent::Stop => Some(StepAction::Stop(ExitReason::Normal)),
        ControlEvent::DrainAndStop => {
            rx.mark_draining();
            drain_exit.get_or_insert_normal();
            None
        }
        ControlEvent::Passivate => {
            rx.mark_draining();
            drain_exit.set_passivated();
            None
        }
        ControlEvent::Down(down_event) => {
            dispatch_signal(actor, ctx, rx, boundary, Signal::Down(down_event)).await
        }
        ControlEvent::Exit(down_event) => {
            if ctx.traps_exit() {
                dispatch_signal(actor, ctx, rx, boundary, Signal::Exit(down_event)).await
            } else if down_event.reason.is_failure() || down_event.reason == ExitReason::Killed {
                Some(StepAction::Fail {
                    reason: ExitReason::LinkedExit {
                        source: down_event.actor_id,
                        reason: Box::new(down_event.reason),
                    },
                    panicked: false,
                })
            } else {
                None
            }
        }
        ControlEvent::Timer(token) => {
            dispatch_signal(actor, ctx, rx, boundary, Signal::Timer(token)).await
        }
        ControlEvent::Inspect => {
            let queries = rx.take_sys_status_queries();
            if !queries.is_empty() {
                let status = ActorSysStatus {
                    actor_id: ctx.id(),
                    incarnation: ctx.incarnation(),
                    type_name: core::any::type_name::<A>(),
                    mailbox: rx.metrics(),
                    stash_len: ctx.stash_len(),
                    replay_len: ctx.replay_len(),
                    active_timers: ctx.active_timer_count(),
                    child_ids: ctx.child_ids(),
                    link_count: ctx.link_count(),
                    traps_exit: ctx.traps_exit(),
                    current_trace: ctx.trace_context(),
                    custom_state: actor.sys_status(ctx),
                };
                for reply in queries {
                    let _ = reply.send(status.clone());
                }
            }
            None
        }
    }
}

async fn dispatch_signal<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    boundary: &B,
    signal: Signal,
) -> Option<StepAction>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    match run_cancellable_by_kill(rx, boundary, actor.on_signal(signal, ctx)).await {
        None => Some(StepAction::Stop(ExitReason::Killed)),
        Some(Ok(Ok(()))) => match ctx.stop_request() {
            StopRequest::None => None,
            StopRequest::Stop => Some(StepAction::Stop(ExitReason::Normal)),
            StopRequest::Passivate => Some(StepAction::Stop(ExitReason::Passivated)),
        },
        Some(Ok(Err(err))) => Some(StepAction::Fail {
            reason: ExitReason::Failed(format!("{err}")),
            panicked: false,
        }),
        Some(Err(panic_msg)) => Some(StepAction::Fail {
            reason: ExitReason::Panicked(panic_msg),
            panicked: true,
        }),
    }
}

#[cold]
#[inline(never)]
fn make_stop_action(req: StopRequest) -> Option<Box<StepAction>> {
    match req {
        StopRequest::None => None,
        StopRequest::Stop => Some(Box::new(StepAction::Stop(ExitReason::Normal))),
        StopRequest::Passivate => Some(Box::new(StepAction::Stop(ExitReason::Passivated))),
    }
}

#[cold]
#[inline(never)]
fn make_killed_action() -> Option<Box<StepAction>> {
    Some(Box::new(StepAction::Stop(ExitReason::Killed)))
}

#[cold]
#[inline(never)]
fn make_fail_action<E: core::fmt::Display>(err: E) -> Option<Box<StepAction>> {
    Some(Box::new(StepAction::Fail {
        reason: ExitReason::Failed(format!("{err}")),
        panicked: false,
    }))
}

#[cold]
#[inline(never)]
fn make_panic_action(panic_msg: String) -> Option<Box<StepAction>> {
    Some(Box::new(StepAction::Fail {
        reason: ExitReason::Panicked(panic_msg),
        panicked: true,
    }))
}

#[cfg(feature = "std")]
struct ClearAmbientOnDrop;

#[cfg(feature = "std")]
impl Drop for ClearAmbientOnDrop {
    #[inline]
    fn drop(&mut self) {
        if crate::trace::has_ambient_trace() {
            crate::trace::clear_ambient_trace();
        }
    }
}

#[cfg(feature = "std")]
#[cold]
#[inline(never)]
fn poll_untraced_with_outer_trace<F: Future, B: PollBoundary>(
    boundary: &B,
    fut: Pin<&mut F>,
    cx: &mut Context<'_>,
) -> Result<Poll<F::Output>, String> {
    let _trace_guard = crate::trace::enter_trace_context(None);
    boundary.poll_once(fut, cx)
}

#[inline]
fn poll_untraced<F: Future, B: PollBoundary>(
    boundary: &B,
    fut: Pin<&mut F>,
    cx: &mut Context<'_>,
) -> Result<Poll<F::Output>, String> {
    #[cfg(feature = "std")]
    {
        if !crate::trace::has_ambient_trace() {
            let _clear = ClearAmbientOnDrop;
            return boundary.poll_once(fut, cx);
        }
        poll_untraced_with_outer_trace(boundary, fut, cx)
    }
    #[cfg(not(feature = "std"))]
    {
        boundary.poll_once(fut, cx)
    }
}

#[inline]
async fn dispatch_user_msg_untraced<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &mut Rx,
    boundary: &B,
    msg: A::Msg,
) -> Option<Box<StepAction>>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    let outcome = {
        let mut fut = pin!(actor.handle(msg, ctx));
        let first = poll_fn(|cx| match poll_untraced(boundary, fut.as_mut(), cx) {
            Ok(Poll::Ready(res)) => Poll::Ready(Some(Ok(res))),
            Err(panic_msg) => Poll::Ready(Some(Err(panic_msg))),
            Ok(Poll::Pending) => Poll::Ready(None),
        })
        .await;
        match first {
            Some(done) => Some(done),
            None => {
                rx.flush_local_credit();
                let mut kill = pin!(rx.wait_for_kill());
                let mut first_pending = true;
                poll_fn(|cx| {
                    if first_pending {
                        first_pending = false;
                        return if kill.as_mut().poll(cx).is_ready() {
                            Poll::Ready(None)
                        } else {
                            Poll::Pending
                        };
                    }
                    match poll_untraced(boundary, fut.as_mut(), cx) {
                        Ok(Poll::Ready(res)) => Poll::Ready(Some(Ok(res))),
                        Err(panic_msg) => Poll::Ready(Some(Err(panic_msg))),
                        Ok(Poll::Pending) => {
                            if kill.as_mut().poll(cx).is_ready() {
                                Poll::Ready(None)
                            } else {
                                Poll::Pending
                            }
                        }
                    }
                })
                .await
            }
        }
    };
    if ctx.trace_context().is_some() {
        ctx.set_trace_context(None);
    }

    match outcome {
        Some(Ok(Ok(()))) => match ctx.stop_request() {
            StopRequest::None => None,
            req => make_stop_action(req),
        },
        None => make_killed_action(),
        Some(Ok(Err(err))) => make_fail_action(err),
        Some(Err(panic_msg)) => make_panic_action(panic_msg),
    }
}

#[cold]
async fn dispatch_user_msg_traced<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &mut Rx,
    boundary: &B,
    boxed: Box<(A::Msg, TraceContext)>,
) -> Option<Box<StepAction>>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    rx.flush_local_credit();
    let (msg, tc) = *boxed;
    let msg_trace = Some(tc);
    ctx.set_trace_context(msg_trace);
    let outcome = {
        let mut fut = pin!(actor.handle(msg, ctx));
        let mut kill_opt = pin!(None);
        poll_fn(|cx| {
            let polled = {
                #[cfg(feature = "std")]
                let _trace_guard = crate::trace::enter_trace_context(msg_trace);
                boundary.poll_once(fut.as_mut(), cx)
            };
            match polled {
                Ok(Poll::Ready(res)) => Poll::Ready(Some(Ok(res))),
                Err(panic_msg) => Poll::Ready(Some(Err(panic_msg))),
                Ok(Poll::Pending) => {
                    if kill_opt.as_ref().is_none() {
                        kill_opt.set(Some(rx.wait_for_kill()));
                    }
                    if kill_opt
                        .as_mut()
                        .as_pin_mut()
                        .expect("kill future initialized")
                        .poll(cx)
                        .is_ready()
                    {
                        Poll::Ready(None)
                    } else {
                        Poll::Pending
                    }
                }
            }
        })
        .await
    };
    ctx.set_trace_context(None);

    match outcome {
        Some(Ok(Ok(()))) => match ctx.stop_request() {
            StopRequest::None => None,
            req => make_stop_action(req),
        },
        None => make_killed_action(),
        Some(Ok(Err(err))) => make_fail_action(err),
        Some(Err(panic_msg)) => make_panic_action(panic_msg),
    }
}
