//! Cooperative actor execution loop with priority control plane, batch yielding,
//! stash replay, idle passivation, and Akka-style mailbox-preserving supervision.

use alloc::{boxed::Box, format, rc::Rc, string::String};
use core::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};

use crate::{
    actor::{
        Actor, ActorContext, ChildRegistry, LinkRegistry, ShardServices, Signal, SignalSender,
        StopRequest, fire_links_and_clear,
    },
    error::ExitReason,
    id::{ActorId, ActorIdGenerator, Incarnation},
    mailbox::{DownEvent, MailboxItem, MailboxReceiver, SystemSignal},
    observer::ActorSysStatus,
    refs::LocalRef,
    runtime::{ActorRuntime, RuntimeHandle},
    supervision::{ActorConfig, RestartTracker, SupervisionStrategy},
    supervisor::{ChildControlRx, ChildDirective, ChildExitReporter},
    timer::{TimerRegistry, cancel_all_timers},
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

    /// Executes `future`, returning `Ok(output)` on normal completion or
    /// `Err(message)` if a panic was caught and isolated.
    fn run<F: Future>(&self, future: F) -> impl Future<Output = Result<F::Output, String>>
    where
        Self: Sized,
    {
        async move {
            let mut fut = pin!(future);
            let mut output: Option<F::Output> = None;
            poll_fn(|cx| {
                let mut ready = false;
                let res = self.catch(&mut || {
                    if let Poll::Ready(val) = fut.as_mut().poll(cx) {
                        output = Some(val);
                        ready = true;
                    }
                });
                match res {
                    Ok(()) if ready => Poll::Ready(Ok(output.take().expect("output populated"))),
                    Ok(()) => Poll::Pending,
                    Err(msg) => Poll::Ready(Err(msg)),
                }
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

/// Drop guard guaranteeing `on_exit`, timer cancellation, and child cleanup run
/// even if the actor task is externally cancelled.
struct ExitGuard {
    actor_id: ActorId,
    hook: Option<Box<dyn FnOnce(ExitReason)>>,
    timers: Option<Rc<core::cell::RefCell<TimerRegistry>>>,
    children: Option<Rc<core::cell::RefCell<ChildRegistry>>>,
    links: Option<Rc<core::cell::RefCell<LinkRegistry>>>,
}

impl ExitGuard {
    fn new(
        actor_id: ActorId,
        hook: Option<Box<dyn FnOnce(ExitReason)>>,
        timers: Rc<core::cell::RefCell<TimerRegistry>>,
        children: Rc<core::cell::RefCell<ChildRegistry>>,
        links: Rc<core::cell::RefCell<LinkRegistry>>,
    ) -> Self {
        Self {
            actor_id,
            hook,
            timers: Some(timers),
            children: Some(children),
            links: Some(links),
        }
    }

    fn finish(mut self, reason: ExitReason) {
        if let Some(timers) = self.timers.take() {
            cancel_all_timers(&timers);
        }
        self.children = None;
        self.links = None;
        if let Some(hook) = self.hook.take() {
            hook(reason);
        }
    }
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if let Some(timers) = self.timers.take() {
            cancel_all_timers(&timers);
        }
        if let Some(children) = self.children.take() {
            children.borrow().kill_all();
        }
        if let Some(links) = self.links.take() {
            fire_links_and_clear(
                &links,
                DownEvent {
                    actor_id: self.actor_id,
                    incarnation: Incarnation::INITIAL,
                    reason: ExitReason::Killed,
                },
            );
        }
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
    let mut fut = pin!(boundary.run(future));
    let mut kill = pin!(rx.wait_for_kill());
    poll_fn(|cx| {
        if let Poll::Ready(res) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(res));
        }
        if kill.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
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
    mut factory: F,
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
    let mut incarnation = Incarnation::INITIAL;
    let mut restart_tracker = match config.supervision {
        SupervisionStrategy::Stop => None,
        SupervisionStrategy::Restart(policy) => Some(RestartTracker::new(policy)),
    };

    let id_gen = hooks
        .id_gen
        .unwrap_or_else(|| Rc::new(ActorIdGenerator::new(actor_id.node(), actor_id.shard())));
    let runtime_handle = RuntimeHandle::new(runtime.clone(), id_gen);
    let dyn_boundary: Rc<dyn PollBoundary> = Rc::new(boundary.clone());
    let self_msg_tx = rx.self_sender();
    let send_signal_tx = rx.send_signal_sender();
    let self_any_ref = rx.self_any_ref();

    let services = hooks.services.unwrap_or_default();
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

    let exit_guard = ExitGuard::new(
        actor_id,
        hooks.on_exit,
        ctx.timers_handle(),
        ctx.children_handle(),
        ctx.links_handle(),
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

    let exit_guard = ExitGuard::new(
        actor_id,
        hooks.on_exit,
        ctx.timers_handle(),
        ctx.children_handle(),
        ctx.links_handle(),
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
    let mut fut = pin!(boundary.run(future));
    let mut kill = pin!(rx.wait_for_kill());
    let mut force = pin!(ctrl_rx.wait_force_interrupt());
    poll_fn(|cx| {
        if let Poll::Ready(res) = fut.as_mut().poll(cx) {
            return Poll::Ready(SupervisedFutureOutcome::Completed(res));
        }
        if kill.as_mut().poll(cx).is_ready() {
            return Poll::Ready(SupervisedFutureOutcome::Killed);
        }
        if force.as_mut().poll(cx).is_ready() {
            return Poll::Ready(SupervisedFutureOutcome::ForceSuspended);
        }
        Poll::Pending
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

        if let Some(action) =
            drain_system_signals(actor, ctx, rx, boundary, &mut drain_exit_reason).await
        {
            return SupervisedLoopExit::Action(action);
        }

        let mut processed = 0usize;
        while processed < batch_size {
            if let Some(dir) = ctrl_rx.try_recv() {
                return SupervisedLoopExit::Directive(dir);
            }
            if let Some(action) =
                drain_system_signals(actor, ctx, rx, boundary, &mut drain_exit_reason).await
            {
                return SupervisedLoopExit::Action(action);
            }

            let next_msg = if let Some((replayed, trace)) = ctx.stash_mut().pop_replay_traced() {
                Some((replayed, trace))
            } else {
                match rx.try_recv_traced() {
                    Some((MailboxItem::System(sig), _)) => {
                        if let Some(action) = handle_control_event(
                            actor,
                            ctx,
                            rx,
                            boundary,
                            sig.into(),
                            &mut drain_exit_reason,
                        )
                        .await
                        {
                            return SupervisedLoopExit::Action(action);
                        }
                        continue;
                    }
                    Some((MailboxItem::User(msg), trace)) => Some((msg, trace)),
                    None => None,
                }
            };

            let Some((msg, msg_trace)) = next_msg else {
                if let Some(reason) = drain_exit_reason.take() {
                    return SupervisedLoopExit::Action(StepAction::Stop(reason));
                }
                if rx.is_draining() {
                    return SupervisedLoopExit::Action(StepAction::Stop(ExitReason::Normal));
                }
                break;
            };

            match dispatch_supervised_msg(actor, ctx, rx, ctrl_rx, boundary, msg, msg_trace).await {
                SupervisedMsgOutcome::Continue => {}
                SupervisedMsgOutcome::Exit(exit) => return exit,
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

        let draining = drain_exit_reason.is_some() || rx.is_draining();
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
                if let Some(action) = handle_control_event(
                    actor,
                    ctx,
                    rx,
                    boundary,
                    sig.into(),
                    &mut drain_exit_reason,
                )
                .await
                {
                    return SupervisedLoopExit::Action(action);
                }
            }
            NextEvent::Item(MailboxItem::User(msg), msg_trace) => {
                match dispatch_supervised_msg(actor, ctx, rx, ctrl_rx, boundary, msg, msg_trace)
                    .await
                {
                    SupervisedMsgOutcome::Continue => {}
                    SupervisedMsgOutcome::Exit(exit) => return exit,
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

enum SupervisedMsgOutcome {
    Continue,
    Exit(SupervisedLoopExit),
}

async fn dispatch_supervised_msg<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    ctrl_rx: &ChildControlRx,
    boundary: &B,
    msg: A::Msg,
    msg_trace: Option<TraceContext>,
) -> SupervisedMsgOutcome
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary + Clone,
{
    ctx.set_trace_context(msg_trace);
    #[cfg(feature = "std")]
    let outcome = run_supervised_future(
        rx,
        ctrl_rx,
        boundary,
        crate::trace::with_trace_context(msg_trace, actor.handle(msg, ctx)),
    )
    .await;
    #[cfg(not(feature = "std"))]
    let outcome = run_supervised_future(rx, ctrl_rx, boundary, actor.handle(msg, ctx)).await;
    ctx.set_trace_context(None);

    match outcome {
        SupervisedFutureOutcome::Killed => {
            SupervisedMsgOutcome::Exit(SupervisedLoopExit::Action(StepAction::Stop(
                ExitReason::Killed,
            )))
        }
        SupervisedFutureOutcome::ForceSuspended => {
            if let Some(dir) = ctrl_rx.try_recv() {
                SupervisedMsgOutcome::Exit(SupervisedLoopExit::Directive(dir))
            } else {
                SupervisedMsgOutcome::Exit(SupervisedLoopExit::SupervisorGone)
            }
        }
        SupervisedFutureOutcome::Completed(Ok(Ok(()))) => match ctx.stop_request() {
            StopRequest::None => SupervisedMsgOutcome::Continue,
            StopRequest::Stop => {
                SupervisedMsgOutcome::Exit(SupervisedLoopExit::Action(StepAction::Stop(
                    ExitReason::Normal,
                )))
            }
            StopRequest::Passivate => {
                SupervisedMsgOutcome::Exit(SupervisedLoopExit::Action(StepAction::Stop(
                    ExitReason::Passivated,
                )))
            }
        },
        SupervisedFutureOutcome::Completed(Ok(Err(err))) => {
            SupervisedMsgOutcome::Exit(SupervisedLoopExit::Action(StepAction::Fail {
                reason: ExitReason::Failed(format!("{err}")),
                panicked: false,
            }))
        }
        SupervisedFutureOutcome::Completed(Err(panic_msg)) => {
            SupervisedMsgOutcome::Exit(SupervisedLoopExit::Action(StepAction::Fail {
                reason: ExitReason::Panicked(panic_msg),
                panicked: true,
            }))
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
        if let Some(action) = drain_system_signals(
            actor,
            ctx,
            rx,
            boundary,
            &mut drain_exit_reason,
        )
        .await
        {
            return action;
        }

        let mut processed = 0usize;
        while processed < batch_size {
            if let Some(action) = drain_system_signals(
                actor,
                ctx,
                rx,
                boundary,
                &mut drain_exit_reason,
            )
            .await
            {
                return action;
            }

            let next_msg = if let Some((replayed, trace)) = ctx.stash_mut().pop_replay_traced() {
                Some((replayed, trace))
            } else {
                match rx.try_recv_traced() {
                    Some((MailboxItem::System(sig), _)) => {
                        if let Some(action) = handle_control_event(
                            actor,
                            ctx,
                            rx,
                            boundary,
                            sig.into(),
                            &mut drain_exit_reason,
                        )
                        .await
                        {
                            return action;
                        }
                        continue;
                    }
                    Some((MailboxItem::User(msg), trace)) => Some((msg, trace)),
                    None => None,
                }
            };

            let Some((msg, msg_trace)) = next_msg else {
                if let Some(reason) = drain_exit_reason.take() {
                    return StepAction::Stop(reason);
                }
                if rx.is_draining() {
                    return StepAction::Stop(ExitReason::Normal);
                }
                break;
            };

            match dispatch_user_msg(actor, ctx, rx, boundary, msg, msg_trace).await {
                StepAction::Continue => {}
                terminal => return terminal,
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

        let draining = drain_exit_reason.is_some() || rx.is_draining();
        match recv_with_optional_idle(rx, runtime, idle_timeout, draining).await {
            NextEvent::Item(MailboxItem::System(sig), _) => {
                if let Some(action) = handle_control_event(
                    actor,
                    ctx,
                    rx,
                    boundary,
                    sig.into(),
                    &mut drain_exit_reason,
                )
                .await
                {
                    return action;
                }
            }
            NextEvent::Item(MailboxItem::User(msg), msg_trace) => {
                match dispatch_user_msg(actor, ctx, rx, boundary, msg, msg_trace).await {
                    StepAction::Continue => {}
                    terminal => return terminal,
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

async fn drain_system_signals<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    boundary: &B,
    drain_exit_reason: &mut Option<ExitReason>,
) -> Option<StepAction>
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    while let Some(sig) = rx.try_recv_system() {
        if let Some(action) =
            handle_control_event(actor, ctx, rx, boundary, sig.into(), drain_exit_reason).await
        {
            return Some(action);
        }
    }
    None
}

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

async fn dispatch_user_msg<A, Rx, B>(
    actor: &mut A,
    ctx: &mut ActorContext<A>,
    rx: &Rx,
    boundary: &B,
    msg: A::Msg,
    msg_trace: Option<TraceContext>,
) -> StepAction
where
    A: Actor,
    Rx: MailboxReceiver<A::Msg>,
    B: PollBoundary,
{
    ctx.set_trace_context(msg_trace);
    #[cfg(feature = "std")]
    let outcome = run_cancellable_by_kill(
        rx,
        boundary,
        crate::trace::with_trace_context(msg_trace, actor.handle(msg, ctx)),
    )
    .await;
    #[cfg(not(feature = "std"))]
    let outcome = run_cancellable_by_kill(rx, boundary, actor.handle(msg, ctx)).await;
    ctx.set_trace_context(None);

    match outcome {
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
    }
}
