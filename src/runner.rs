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
    mailbox::{DownEvent, MailboxItem, MailboxReceiver, SystemSignal},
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
}

impl ExitGuard {
    #[inline]
    fn new(hook: Option<Box<dyn FnOnce(ExitReason)>>) -> Self {
        Self { hook }
    }

    #[inline]
    fn finish(mut self, reason: ExitReason) {
        if let Some(hook) = self.hook.take() {
            hook(reason);
        }
    }
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if let Some(hook) = self.hook.take() {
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

enum NextEvent<M> {
    Item(MailboxItem<M>, Option<TraceContext>),
    Closed,
    IdleTimeout,
}

async fn recv_with_optional_idle<M, Rx, R>(
    rx: &Rx,
    runtime: &R,
    idle_timeout: Option<Duration>,
    draining: bool,
) -> NextEvent<M>
where
    Rx: MailboxReceiver<M>,
    R: ActorRuntime,
{
    let Some(dur) = idle_timeout else {
        return match rx.recv_traced().await {
            Some((item, trace)) => NextEvent::Item(item, trace),
            None => NextEvent::Closed,
        };
    };
    if draining {
        return match rx.recv_traced().await {
            Some((item, trace)) => NextEvent::Item(item, trace),
            None => NextEvent::Closed,
        };
    }

    let mut recv_fut = pin!(rx.recv_traced());
    let mut sleep_fut = pin!(runtime.sleep(dur));
    poll_fn(|cx| {
        if let Poll::Ready(opt) = recv_fut.as_mut().poll(cx) {
            return Poll::Ready(match opt {
                Some((item, trace)) => NextEvent::Item(item, trace),
                None => NextEvent::Closed,
            });
        }
        if sleep_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(NextEvent::IdleTimeout);
        }
        Poll::Pending
    })
    .await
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

/// Runs an actor lifecycle loop on `runtime` over `rx`, applying supervision restarts
/// while preserving the actor's [`ActorId`] and mailbox.
#[allow(clippy::too_many_arguments)]
pub async fn run_actor<A, F, Rx, R, B>(
    actor_id: ActorId,
    factory: F,
    rx: Rx,
    signal_tx: SignalSender,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    hooks: RunnerHooks,
) -> ExitReason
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
        signal_tx,
        self_local,
        config,
        runtime,
        boundary,
        runtime_handle,
        dyn_boundary,
        hooks,
    )
    .await
}

/// Internal entry point sharing pre-built `RuntimeHandle` and `Rc<dyn PollBoundary>`
/// across entities in a [`crate::LocalShardRegion`] to avoid per-entity heap allocations.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_actor_with_handles<A, F, Rx, R, B>(
    actor_id: ActorId,
    mut factory: F,
    rx: Rx,
    signal_tx: SignalSender,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
    runtime: R,
    boundary: B,
    runtime_handle: RuntimeHandle,
    dyn_boundary: Rc<dyn PollBoundary>,
    hooks: RunnerHooks,
) -> ExitReason
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let mut incarnation = Incarnation::INITIAL;
    let mut restart_tracker = match config.supervision {
        SupervisionStrategy::Stop => None,
        SupervisionStrategy::Restart(policy) => Some(RestartTracker::new(policy)),
    };

    let self_msg_tx = rx.self_sender();
    let send_signal_tx = rx.send_signal_sender();
    let self_any_ref = rx.self_any_ref();

    let services = hooks.services.unwrap_or_default();
    // Declare ExitGuard BEFORE ctx so abnormal drops clean up ctx's timers/children/links first.
    let exit_guard = ExitGuard::new(hooks.on_exit);
    let mut ctx = ActorContext::<A>::new(
        actor_id,
        incarnation,
        config.mailbox.stash_capacity,
        signal_tx,
        send_signal_tx,
        self_local,
        self_any_ref,
        self_msg_tx,
        runtime_handle,
        dyn_boundary,
        hooks.on_passivate.clone(),
        services,
    );

    let batch_size = config.mailbox.effective_batch_size();
    let mut last_failure: Option<ExitReason> = None;

    let final_reason = loop {
        ctx.clear_stop_request();
        let mut actor_opt = match boundary.run(async { factory() }).await {
            Ok(actor) => Some(actor),
            Err(panic_msg) => {
                let reason = ExitReason::Panicked(panic_msg);
                match handle_failure(
                    &rx,
                    &runtime,
                    &mut restart_tracker,
                    reason,
                    &mut incarnation,
                    &mut ctx,
                    &mut last_failure,
                )
                .await
                {
                    Some(terminal) => break terminal,
                    None => continue,
                }
            }
        };

        let start_outcome = {
            let actor = actor_opt.as_mut().expect("actor just created");
            if let Some(prev_reason) = &last_failure {
                run_cancellable_by_kill(&rx, &boundary, actor.on_restart(prev_reason, &mut ctx))
                    .await
            } else {
                run_cancellable_by_kill(&rx, &boundary, actor.on_start(&mut ctx)).await
            }
        };

        let start_action = match start_outcome {
            None => StepAction::Stop(ExitReason::Killed),
            Some(Ok(Ok(()))) => match ctx.stop_request() {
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
                    &mut ctx,
                    &rx,
                    &runtime,
                    &boundary,
                    batch_size,
                    config.idle_timeout,
                    hooks.on_passivate.as_ref(),
                )
                .await
            }
            other => other,
        };

        match run_action {
            StepAction::Continue => unreachable!("drive_actor_loop exits with Stop or Fail"),
            StepAction::Stop(reason) => {
                ctx.cancel_all_timers();
                stop_children(&ctx, &rx, reason == ExitReason::Killed).await;
                if reason != ExitReason::Killed
                    && let Some(mut actor) = actor_opt.take()
                {
                    let _ = run_cancellable_by_kill(&rx, &boundary, actor.on_stop(&reason, &mut ctx))
                        .await;
                }
                drop(actor_opt.take());
                let dropped_stash = ctx.stash_mut().drain_all();
                drop(dropped_stash);
                ctx.notify_links_and_clear(reason.clone());
                break reason;
            }
            StepAction::Fail { reason, panicked } => {
                ctx.cancel_all_timers();
                stop_children(&ctx, &rx, panicked).await;
                if panicked {
                    drop(actor_opt.take());
                } else if let Some(mut actor) = actor_opt.take() {
                    let _ = boundary.run(actor.on_stop(&reason, &mut ctx)).await;
                }
                let dropped_stash = ctx.stash_mut().drain_all();
                drop(dropped_stash);
                ctx.notify_links_and_clear(reason.clone());

                match handle_failure(
                    &rx,
                    &runtime,
                    &mut restart_tracker,
                    reason,
                    &mut incarnation,
                    &mut ctx,
                    &mut last_failure,
                )
                .await
                {
                    Some(terminal) => break terminal,
                    None => continue,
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
    rx: Rx,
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
    let self_msg_tx = rx.self_sender();
    let send_signal_tx = rx.send_signal_sender();
    let self_any_ref = rx.self_any_ref();

    let services = hooks.services.unwrap_or_default();
    // Declare ExitGuard BEFORE ctx so abnormal drops clean up ctx's timers/children/links first.
    let exit_guard = ExitGuard::new(hooks.on_exit);
    let mut ctx = ActorContext::<A>::new(
        actor_id,
        incarnation,
        config.mailbox.stash_capacity,
        signal_tx,
        send_signal_tx,
        self_local,
        self_any_ref,
        self_msg_tx,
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
                        drop(ctx.stash_mut().drain_all());
                        ctx.notify_links_and_clear(fail_reason.clone());
                        let _ = ready.send(Err(fail_reason));
                        continue;
                    }
                    SupervisedFutureOutcome::Completed(Err(panic_msg)) => {
                        let fail_reason = ExitReason::Panicked(panic_msg);
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        drop(ctx.stash_mut().drain_all());
                        ctx.notify_links_and_clear(fail_reason.clone());
                        let _ = ready.send(Err(fail_reason));
                        continue;
                    }
                    SupervisedFutureOutcome::Killed => {
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        drop(ctx.stash_mut().drain_all());
                        ctx.notify_links_and_clear(ExitReason::Killed);
                        let _ = ready.send(Err(ExitReason::Killed));
                        break ExitReason::Killed;
                    }
                    SupervisedFutureOutcome::ForceSuspended => {
                        ctx.cancel_all_timers();
                        stop_children(&ctx, &rx, true).await;
                        drop(actor_opt.take());
                        drop(ctx.stash_mut().drain_all());
                        ctx.notify_links_and_clear(ExitReason::Normal);
                        let _ = ready.send(Err(ExitReason::Normal));
                        continue;
                    }
                }

                let outcome = drive_supervised_loop(
                    actor_opt.as_mut().expect("actor live"),
                    &mut ctx,
                    &rx,
                    &ctrl_rx,
                    &runtime,
                    &boundary,
                    batch_size,
                    config.idle_timeout,
                    hooks.on_passivate.as_ref(),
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
                        drop(ctx.stash_mut().drain_all());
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
                        drop(ctx.stash_mut().drain_all());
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
                        drop(ctx.stash_mut().drain_all());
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
                        drop(ctx.stash_mut().drain_all());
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
                        drop(ctx.stash_mut().drain_all());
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
    rx: &Rx,
    ctrl_rx: &ChildControlRx,
    runtime: &R,
    boundary: &B,
    batch_size: usize,
    idle_timeout: Option<Duration>,
    on_passivate: Option<&Rc<dyn Fn()>>,
) -> SupervisedLoopExit
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let mut drain_exit_reason: Option<ExitReason> = None;

    loop {
        if let Some(dir) = ctrl_rx.try_recv() {
            return SupervisedLoopExit::Directive(dir);
        }
        if ctrl_rx.is_supervisor_dropped() {
            return SupervisedLoopExit::SupervisorGone;
        }

        let mut processed = 0usize;
        let mut msg_trace: Option<TraceContext> = None;
        while processed < batch_size {
            if let Some(dir) = ctrl_rx.try_recv() {
                return SupervisedLoopExit::Directive(dir);
            }

            let next_msg = if ctx.stash_mut().replay_len() > 0 {
                if let Some(sig) = rx.try_recv_system() {
                    if let Some(action) = Box::pin(handle_control_event(
                        actor,
                        ctx,
                        rx,
                        boundary,
                        sig.into(),
                        &mut drain_exit_reason,
                    ))
                    .await
                    {
                        return SupervisedLoopExit::Action(action);
                    }
                    continue;
                }
                if let Some((replayed, tr)) = ctx.stash_mut().pop_replay_traced() {
                    if tr.is_some() {
                        msg_trace = tr;
                    }
                    Some(replayed)
                } else {
                    None
                }
            } else {
                match rx.try_recv_into(&mut msg_trace) {
                    Ok(Some(msg)) => Some(msg),
                    Ok(None) => None,
                    Err(sig) => {
                        if let Some(action) = Box::pin(handle_control_event(
                            actor,
                            ctx,
                            rx,
                            boundary,
                            (*sig).into(),
                            &mut drain_exit_reason,
                        ))
                        .await
                        {
                            return SupervisedLoopExit::Action(action);
                        }
                        continue;
                    }
                }
            };

            let Some(msg) = next_msg else {
                if let Some(reason) = drain_exit_reason.take() {
                    return SupervisedLoopExit::Action(StepAction::Stop(reason));
                }
                if idle_timeout.is_some() && rx.is_draining() {
                    return SupervisedLoopExit::Action(StepAction::Stop(ExitReason::Normal));
                }
                break;
            };

            let trace = if msg_trace.is_some() {
                msg_trace.take()
            } else {
                None
            };
            if let Some(exit) =
                dispatch_supervised_msg(actor, ctx, rx, ctrl_rx, boundary, msg, trace).await
            {
                return *exit;
            }
            processed += 1;

            if runtime.need_preempt() {
                break;
            }
        }

        if processed > 0 && (processed >= batch_size || runtime.need_preempt()) {
            runtime.yield_if_needed().await;
            continue;
        }

        if ctx.stash_mut().replay_len() > 0 {
            continue;
        }

        let draining = drain_exit_reason.is_some();
        let event = {
            let mut recv_fut = pin!(recv_with_optional_idle(rx, runtime, idle_timeout, draining));
            let mut dir_fut = pin!(ctrl_rx.wait_directive());
            poll_fn(|cx| {
                if dir_fut.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                if let Poll::Ready(ev) = recv_fut.as_mut().poll(cx) {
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
            NextEvent::Item(MailboxItem::System(sig), _) => {
                if let Some(action) = Box::pin(handle_control_event(
                    actor,
                    ctx,
                    rx,
                    boundary,
                    sig.into(),
                    &mut drain_exit_reason,
                ))
                .await
                {
                    return SupervisedLoopExit::Action(action);
                }
            }
            NextEvent::Item(MailboxItem::User(msg), msg_trace) => {
                if let Some(exit) =
                    dispatch_supervised_msg(actor, ctx, rx, ctrl_rx, boundary, msg, msg_trace).await
                {
                    return *exit;
                }
                if runtime.need_preempt() || batch_size <= 1 {
                    runtime.yield_if_needed().await;
                }
            }
            NextEvent::Closed => {
                return SupervisedLoopExit::Action(StepAction::Stop(
                    drain_exit_reason.unwrap_or(ExitReason::Normal),
                ));
            }
            NextEvent::IdleTimeout => {
                if let Some(hook) = on_passivate {
                    hook();
                } else {
                    rx.mark_draining();
                    drain_exit_reason.get_or_insert(ExitReason::Passivated);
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
    restart_tracker: &mut Option<RestartTracker>,
    reason: ExitReason,
    incarnation: &mut Incarnation,
    ctx: &mut ActorContext<A>,
    last_failure: &mut Option<ExitReason>,
) -> Option<ExitReason>
where
    A: Actor,
    Rx: MailboxReceiver<M>,
    R: ActorRuntime,
{
    let Some(tracker) = restart_tracker.as_mut() else {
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
    *last_failure = Some(reason);
    None
}

#[allow(clippy::too_many_arguments)]
async fn drive_actor_loop<A, Rx, R, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    runtime: &R,
    boundary: &B,
    batch_size: usize,
    idle_timeout: Option<Duration>,
    on_passivate: Option<&Rc<dyn Fn()>>,
) -> StepAction
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    R: ActorRuntime,
    B: PollBoundary,
{
    let mut drain_exit_reason: Option<ExitReason> = None;

    loop {
        let mut processed = 0usize;
        let mut msg_trace: Option<TraceContext> = None;
        while processed < batch_size {
            let next_msg = if ctx.stash_mut().replay_len() > 0 {
                if let Some(sig) = rx.try_recv_system() {
                    if let Some(action) = Box::pin(handle_control_event(
                        actor,
                        ctx,
                        rx,
                        boundary,
                        sig.into(),
                        &mut drain_exit_reason,
                    ))
                    .await
                    {
                        return action;
                    }
                    continue;
                }
                if let Some((replayed, tr)) = ctx.stash_mut().pop_replay_traced() {
                    if tr.is_some() {
                        msg_trace = tr;
                    }
                    Some(replayed)
                } else {
                    None
                }
            } else {
                match rx.try_recv_into(&mut msg_trace) {
                    Ok(Some(msg)) => Some(msg),
                    Ok(None) => None,
                    Err(sig) => {
                        if let Some(action) = Box::pin(handle_control_event(
                            actor,
                            ctx,
                            rx,
                            boundary,
                            (*sig).into(),
                            &mut drain_exit_reason,
                        ))
                        .await
                        {
                            return action;
                        }
                        continue;
                    }
                }
            };

            let Some(msg) = next_msg else {
                if let Some(reason) = drain_exit_reason.take() {
                    return StepAction::Stop(reason);
                }
                if idle_timeout.is_some() && rx.is_draining() {
                    return StepAction::Stop(ExitReason::Normal);
                }
                break;
            };

            let trace = if msg_trace.is_some() {
                msg_trace.take()
            } else {
                None
            };
            if let Some(terminal) = dispatch_user_msg(actor, ctx, rx, boundary, msg, trace).await {
                return *terminal;
            }
            processed += 1;

            if runtime.need_preempt() {
                break;
            }
        }

        if processed > 0 && (processed >= batch_size || runtime.need_preempt()) {
            runtime.yield_if_needed().await;
            continue;
        }

        if ctx.stash_mut().replay_len() > 0 {
            continue;
        }

        let draining = drain_exit_reason.is_some();
        match recv_with_optional_idle(rx, runtime, idle_timeout, draining).await {
            NextEvent::Item(MailboxItem::System(sig), _) => {
                if let Some(action) = Box::pin(handle_control_event(
                    actor,
                    ctx,
                    rx,
                    boundary,
                    sig.into(),
                    &mut drain_exit_reason,
                ))
                .await
                {
                    return action;
                }
            }
            NextEvent::Item(MailboxItem::User(msg), msg_trace) => {
                if let Some(terminal) =
                    dispatch_user_msg(actor, ctx, rx, boundary, msg, msg_trace).await
                {
                    return *terminal;
                }
                if runtime.need_preempt() || batch_size <= 1 {
                    runtime.yield_if_needed().await;
                }
            }
            NextEvent::Closed => {
                return StepAction::Stop(drain_exit_reason.unwrap_or(ExitReason::Normal));
            }
            NextEvent::IdleTimeout => {
                if let Some(hook) = on_passivate {
                    hook();
                } else {
                    rx.mark_draining();
                    drain_exit_reason.get_or_insert(ExitReason::Passivated);
                }
            }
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
    drain_exit_reason: &mut Option<ExitReason>,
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
            drain_exit_reason.get_or_insert(ExitReason::Normal);
            None
        }
        ControlEvent::Passivate => {
            rx.mark_draining();
            *drain_exit_reason = Some(ExitReason::Passivated);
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
                    replay_len: ctx.stash_mut().replay_len(),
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

#[inline]
async fn dispatch_user_msg<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    boundary: &B,
    msg: A::Msg,
    msg_trace: Option<TraceContext>,
) -> Option<Box<StepAction>>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    if msg_trace.is_some() {
        ctx.set_trace_context(msg_trace);
    }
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
    if msg_trace.is_some() || ctx.trace_context().is_some() {
        ctx.set_trace_context(None);
    }

    match outcome {
        Some(Ok(Ok(()))) => match ctx.stop_request() {
            StopRequest::None => None,
            StopRequest::Stop => Some(Box::new(StepAction::Stop(ExitReason::Normal))),
            StopRequest::Passivate => Some(Box::new(StepAction::Stop(ExitReason::Passivated))),
        },
        None => Some(Box::new(StepAction::Stop(ExitReason::Killed))),
        Some(Ok(Err(err))) => Some(Box::new(StepAction::Fail {
            reason: ExitReason::Failed(format!("{err}")),
            panicked: false,
        })),
        Some(Err(panic_msg)) => Some(Box::new(StepAction::Fail {
            reason: ExitReason::Panicked(panic_msg),
            panicked: true,
        })),
    }
}
