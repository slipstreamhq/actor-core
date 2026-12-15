//! Erlang `gen_statem` / Akka Typed finite state-machine adapter (`#![no_std]`).
//!
//! Provides zero-boxing typed state machines ([`StateMachineActor`]) via [`FsmAdapter`],
//! separating discrete [`StateMachineActor::State`] values from mutable
//! [`StateMachineActor::Data`] while adding:
//!
//! - **`on_enter` hooks (`state_enter`):** Invoked on start (configurable) and on every
//!   state transition (or explicit `repeat_state`).
//! - **State-scoped timeouts:** Armed via [`FsmEffect::with_state_timeout`] or
//!   [`FsmEnterEffect::with_state_timeout`] and automatically cancelled whenever the FSM
//!   transitions to a new state.
//! - **Automatic stash replay (`postpone`):** Messages stashed via [`FsmEffect::stash`]
//!   automatically replay in strict FIFO order upon transitioning to a new state.

use alloc::{boxed::Box, rc::Rc, string::String, sync::Arc};
use core::{any::Any, cell::RefCell, fmt, future::Future, time::Duration};

use crate::{
    actor::{
        Actor, ActorContext, ShardServices, Signal, cancel_timer_key_on, pipe_to_self_opt_on,
        schedule_interval_on, schedule_once_on, spawn_linked_on,
    },
    error::ExitReason,
    id::{ActorId, Incarnation, NodeId, ShardId},
    mailbox::SelfMsgSender,
    refs::LocalRef,
    runtime::{ActorRuntime, Instant, RuntimeHandle},
    timer::{TimerHandle, TimerRegistry},
    trace::TraceContext,
};

/// Configuration flags controlling [`FsmAdapter`] transition semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FsmConfig {
    /// Automatically replay all stashed messages in FIFO order whenever the FSM
    /// transitions to a different state (Erlang `gen_statem` `postpone` semantics, default `true`).
    pub auto_unstash_on_transition: bool,
    /// Invoke [`StateMachineActor::on_enter`] with `previous = None` during `on_start`
    /// (Erlang `gen_statem` `state_enter` semantics, default `true`).
    pub invoke_on_enter_on_start: bool,
}

impl Default for FsmConfig {
    fn default() -> Self {
        Self {
            auto_unstash_on_transition: true,
            invoke_on_enter_on_start: true,
        }
    }
}

impl FsmConfig {
    /// Configures whether stashed messages automatically replay upon state transition.
    #[must_use]
    pub const fn with_auto_unstash_on_transition(mut self, enabled: bool) -> Self {
        self.auto_unstash_on_transition = enabled;
        self
    }

    /// Configures whether [`StateMachineActor::on_enter`] fires for the initial state on start.
    #[must_use]
    pub const fn with_invoke_on_enter_on_start(mut self, enabled: bool) -> Self {
        self.invoke_on_enter_on_start = enabled;
        self
    }
}

/// Execution context passed to [`StateMachineActor`] callbacks, exposing actor identity,
/// monotonic time, keyed timers, `pipe_to_self`, and self-references.
pub struct FsmContext<'a, F: StateMachineActor> {
    id: ActorId,
    incarnation: Incarnation,
    stash_len: usize,
    self_local: Option<&'a LocalRef<F::Msg>>,
    self_any_ref: Option<&'a Arc<dyn Any + Send + Sync>>,
    self_msg_tx: &'a Rc<dyn SelfMsgSender<F::Msg>>,
    runtime: &'a RuntimeHandle,
    services: &'a ShardServices,
    timers: Rc<RefCell<TimerRegistry>>,
    trace_context: Option<TraceContext>,
}

impl<F: StateMachineActor> fmt::Debug for FsmContext<'_, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsmContext")
            .field("id", &self.id)
            .field("incarnation", &self.incarnation)
            .field("stash_len", &self.stash_len)
            .finish()
    }
}

impl<'a, F: StateMachineActor> FsmContext<'a, F> {
    fn from_actor_ctx(ctx: &'a ActorContext<FsmAdapter<F>>) -> Self {
        Self {
            id: ctx.id(),
            incarnation: ctx.incarnation(),
            stash_len: ctx.stash_len(),
            self_local: ctx.self_local_ref(),
            self_any_ref: ctx.self_any_ref(),
            self_msg_tx: ctx.self_msg_sender(),
            runtime: ctx.runtime_handle(),
            services: ctx.services(),
            timers: ctx.timers_handle(),
            trace_context: ctx.trace_context(),
        }
    }

    /// Returns the active W3C [`TraceContext`] attached to the message being handled, if any.
    #[inline]
    pub const fn trace_context(&self) -> Option<TraceContext> {
        self.trace_context
    }

    /// Returns this actor's persistent logical [`ActorId`].
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.id
    }

    /// Returns the cluster [`NodeId`] hosting this FSM actor.
    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.id.node()
    }

    /// Returns the [`ShardId`] hosting this FSM actor.
    #[inline]
    pub const fn shard_id(&self) -> ShardId {
        self.id.shard()
    }

    /// Looks up a shard-local service of type `T` registered on this shard's [`ShardServices`].
    #[inline]
    #[must_use]
    pub fn service<T: 'static>(&self) -> Option<Rc<T>> {
        self.services.get::<T>()
    }

    /// Returns a handle to this shard's [`ShardServices`] registry.
    #[inline]
    pub const fn services(&self) -> &ShardServices {
        self.services
    }

    /// Returns this actor's current [`Incarnation`] (increments on supervised restart).
    #[inline]
    pub const fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Returns the current monotonic runtime [`Instant`].
    #[inline]
    pub fn now(&self) -> Instant {
        self.runtime.now()
    }

    /// Returns the number of messages currently buffered in the actor's stash.
    #[inline]
    pub const fn stash_len(&self) -> usize {
        self.stash_len
    }

    /// Returns this actor's [`LocalRef`] if backed by a local mailbox.
    #[inline]
    pub const fn self_local_ref(&self) -> Option<&LocalRef<F::Msg>> {
        self.self_local
    }

    /// Returns the type-erased cross-core self handle if backed by a cross-shard mailbox.
    #[inline]
    pub const fn self_any_ref(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
        self.self_any_ref
    }

    /// Returns this actor's cross-shard [`SharedMailboxTx`](crate::mailbox::SharedMailboxTx)
    /// if it is backed by a `SharedMailbox`.
    #[cfg(feature = "std")]
    #[inline]
    pub fn self_shared_tx(&self) -> Option<crate::mailbox::SharedMailboxTx<F::Msg>>
    where
        F::Msg: Send,
    {
        self.self_any_ref()?
            .downcast_ref::<crate::mailbox::SharedMailboxTx<F::Msg>>()
            .cloned()
    }

    /// Spawns a linked background future automatically cancelled on actor stop or restart.
    pub fn spawn_linked<Fut>(&mut self, future: Fut) -> TimerHandle
    where
        Fut: Future<Output = ()> + 'static,
    {
        spawn_linked_on(self.runtime, &self.timers, future)
    }

    /// Runs `future` concurrently and pipes its mapped result back as a message to self.
    pub fn pipe_to_self<Fut, T, Map>(&mut self, future: Fut, map: Map) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> F::Msg + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            self.trace_context,
            future,
            move |v| Some(map(v)),
        )
    }

    /// Runs `future` concurrently and pipes `Some(msg)` back to self.
    pub fn pipe_to_self_opt<Fut, T, Map>(&mut self, future: Fut, map: Map) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<F::Msg> + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            self.trace_context,
            future,
            map,
        )
    }

    /// Keyed variant of [`Self::pipe_to_self`], cancelling any in-flight task under `key`.
    pub fn pipe_to_self_keyed<Fut, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: Fut,
        map: Map,
    ) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> F::Msg + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            self.trace_context,
            future,
            move |v| Some(map(v)),
        )
    }

    /// Keyed variant of [`Self::pipe_to_self_opt`], cancelling any in-flight task under `key`.
    pub fn pipe_to_self_keyed_opt<Fut, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: Fut,
        map: Map,
    ) -> TimerHandle
    where
        Fut: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<F::Msg> + 'static,
    {
        pipe_to_self_opt_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            self.trace_context,
            future,
            map,
        )
    }

    /// Schedules a single delayed message delivered to self after `delay`.
    pub fn schedule_once(&mut self, delay: Duration, msg: F::Msg) -> TimerHandle {
        schedule_once_on(self.runtime, self.self_msg_tx, &self.timers, None, delay, msg)
    }

    /// Schedules a keyed single delayed message, cancelling any previous timer under `key`.
    pub fn schedule_once_keyed(
        &mut self,
        key: impl Into<String>,
        delay: Duration,
        msg: F::Msg,
    ) -> TimerHandle {
        schedule_once_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            delay,
            msg,
        )
    }

    /// Schedules a repeating interval timer delivering `make_msg()` to self.
    pub fn schedule_interval<G>(&mut self, period: Duration, make_msg: G) -> TimerHandle
    where
        G: FnMut() -> F::Msg + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            period,
            make_msg,
        )
    }

    /// Schedules a keyed repeating interval timer, cancelling any prior timer under `key`.
    pub fn schedule_interval_keyed<G>(
        &mut self,
        key: impl Into<String>,
        period: Duration,
        make_msg: G,
    ) -> TimerHandle
    where
        G: FnMut() -> F::Msg + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            period,
            make_msg,
        )
    }

    /// Cancels an active keyed timer or keyed `pipe_to_self` task, returning `true` if found.
    pub fn cancel_timer_key(&mut self, key: &str) -> bool {
        cancel_timer_key_on(&self.timers, key)
    }
}

enum StateTimeoutOp<M> {
    Keep,
    Clear,
    Set(Duration, M),
}

enum FsmTransition<S, M, E> {
    Stay,
    RepeatState,
    Transition(S),
    Stash(M),
    Passivate,
    Stop,
    Fail(E),
}

type PostFsmHook<F> = Box<dyn FnOnce(&<F as StateMachineActor>::State, &mut <F as StateMachineActor>::Data)>;

/// Declarative transition effect returned by [`StateMachineActor::handle`] and
/// [`StateMachineActor::on_signal`].
pub struct FsmEffect<F: StateMachineActor> {
    transition: FsmTransition<F::State, F::Msg, F::Error>,
    state_timeout: StateTimeoutOp<F::Msg>,
    force_unstash: bool,
    then_hook: Option<PostFsmHook<F>>,
}

impl<F: StateMachineActor> fmt::Debug for FsmEffect<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsmEffect")
            .field("force_unstash", &self.force_unstash)
            .finish()
    }
}

impl<F: StateMachineActor> FsmEffect<F> {
    /// Remains in the current state without firing `on_enter` or cancelling the state timeout.
    pub fn stay() -> Self {
        Self {
            transition: FsmTransition::Stay,
            state_timeout: StateTimeoutOp::Keep,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Explicitly re-enters the current state: cancels any existing state timeout and
    /// invokes [`StateMachineActor::on_enter`] with `previous = Some(&state)`.
    pub fn repeat_state() -> Self {
        Self {
            transition: FsmTransition::RepeatState,
            state_timeout: StateTimeoutOp::Keep,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Transitions to `next`.
    ///
    /// When `next != current`, cancels any active state timeout, invokes
    /// [`StateMachineActor::on_enter`], and replays stashed messages in FIFO order
    /// when [`FsmConfig::auto_unstash_on_transition`] is enabled.
    pub fn transition(next: F::State) -> Self {
        Self {
            transition: FsmTransition::Transition(next),
            state_timeout: StateTimeoutOp::Keep,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Stashes `msg` (`postpone`) for automatic FIFO replay upon a future state transition.
    pub fn stash(msg: F::Msg) -> Self {
        Self {
            transition: FsmTransition::Stash(msg),
            state_timeout: StateTimeoutOp::Keep,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Requests entity passivation (`ctx.passivate()`), integrating cleanly with
    /// [`crate::LocalShardRegion`] and clustered shard regions.
    pub fn passivate() -> Self {
        Self {
            transition: FsmTransition::Passivate,
            state_timeout: StateTimeoutOp::Clear,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Requests graceful actor termination (`ctx.stop()`).
    pub fn stop() -> Self {
        Self {
            transition: FsmTransition::Stop,
            state_timeout: StateTimeoutOp::Clear,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Fails the actor with `err`, propagating into supervision/restart handling.
    pub fn fail(err: F::Error) -> Self {
        Self {
            transition: FsmTransition::Fail(err),
            state_timeout: StateTimeoutOp::Clear,
            force_unstash: false,
            then_hook: None,
        }
    }

    /// Arms a state-scoped timeout delivering `msg` after `delay`, automatically cancelled
    /// if the FSM transitions before `delay` elapses.
    ///
    /// Overrides any state timeout set by [`StateMachineActor::on_enter`] during this transition.
    /// Note that cancellation prevents an unfired timer from enqueuing `msg`; if the timer
    /// fired concurrently before a transition message was processed, the already-queued
    /// timeout message is delivered to the new state's `handle` and should be matched only
    /// in the expected state.
    #[must_use]
    pub fn with_state_timeout(mut self, delay: Duration, msg: F::Msg) -> Self {
        self.state_timeout = StateTimeoutOp::Set(delay, msg);
        self
    }

    /// Explicitly cancels any active state-scoped timeout.
    #[must_use]
    pub fn clear_state_timeout(mut self) -> Self {
        self.state_timeout = StateTimeoutOp::Clear;
        self
    }

    /// Explicitly replays all stashed messages in FIFO order even when staying in the same state.
    #[must_use]
    pub const fn unstash_all(mut self) -> Self {
        self.force_unstash = true;
        self
    }

    /// Registers a callback executed after the transition and `on_enter` complete.
    #[must_use]
    pub fn then<G>(mut self, f: G) -> Self
    where
        G: FnOnce(&F::State, &mut F::Data) + 'static,
    {
        self.then_hook = Some(Box::new(f));
        self
    }
}

/// Effect returned by [`StateMachineActor::on_enter`].
pub struct FsmEnterEffect<F: StateMachineActor> {
    state_timeout: StateTimeoutOp<F::Msg>,
    stop: bool,
    fail: Option<F::Error>,
}

impl<F: StateMachineActor> fmt::Debug for FsmEnterEffect<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsmEnterEffect")
            .field("stop", &self.stop)
            .finish()
    }
}

impl<F: StateMachineActor> FsmEnterEffect<F> {
    /// Performs no extra action upon entering the state.
    pub fn none() -> Self {
        Self {
            state_timeout: StateTimeoutOp::Keep,
            stop: false,
            fail: None,
        }
    }

    /// Arms a state-scoped timeout for the entered state, automatically cancelled on exit.
    pub fn with_state_timeout(delay: Duration, msg: F::Msg) -> Self {
        Self {
            state_timeout: StateTimeoutOp::Set(delay, msg),
            stop: false,
            fail: None,
        }
    }

    /// Requests graceful actor termination immediately upon entering this state.
    pub fn stop() -> Self {
        Self {
            state_timeout: StateTimeoutOp::Clear,
            stop: true,
            fail: None,
        }
    }

    /// Fails the actor immediately upon entering this state.
    pub fn fail(err: F::Error) -> Self {
        Self {
            state_timeout: StateTimeoutOp::Clear,
            stop: false,
            fail: Some(err),
        }
    }
}

/// Erlang `gen_statem`-style finite state-machine actor trait (zero-boxing, `#![no_std]`).
///
/// Wrap implementations in [`FsmAdapter`] to run them anywhere an [`Actor`] is accepted
/// (`LocalActorSystem`, `ShardedSystem`, `SupervisorBuilder`, `ShardRegion`, or
/// `ClusteredShardRegion`).
pub trait StateMachineActor: Sized + 'static {
    /// Discrete state enum (e.g., `Idle`, `Connecting`, `Active`).
    type State: Eq + 'static;
    /// Mutable data carried across state transitions.
    type Data: 'static;
    /// Incoming message protocol.
    type Msg: 'static;
    /// Recoverable error type propagated to supervision.
    type Error: fmt::Display + 'static;

    /// Produces the initial `(State, Data)` pair on actor start and supervised restart.
    fn initial(&mut self) -> (Self::State, Self::Data);

    /// Handles one incoming message in `state`, returning an [`FsmEffect<Self>`].
    fn handle(
        &mut self,
        state: &Self::State,
        data: &mut Self::Data,
        msg: Self::Msg,
        ctx: &mut FsmContext<'_, Self>,
    ) -> FsmEffect<Self>;

    /// Optional `state_enter` callback invoked on start (when
    /// [`FsmConfig::invoke_on_enter_on_start`] is enabled) and on every state transition.
    fn on_enter(
        &mut self,
        _previous: Option<&Self::State>,
        _current: &Self::State,
        _data: &mut Self::Data,
        _ctx: &mut FsmContext<'_, Self>,
    ) -> FsmEnterEffect<Self> {
        FsmEnterEffect::none()
    }

    /// Optional signal handler (`Down`, `Exit`, `StopRequested`, `PassivateRequested`).
    fn on_signal(
        &mut self,
        _state: &Self::State,
        _data: &mut Self::Data,
        _signal: Signal,
        _ctx: &mut FsmContext<'_, Self>,
    ) -> FsmEffect<Self> {
        FsmEffect::stay()
    }

    /// Optional callback invoked when [`FsmEffect::stash`] fails because the actor's
    /// bounded stash reached [`crate::MailboxConfig::stash_capacity`].
    ///
    /// Defaults to dropping the overflowed message cleanly; override to reply with
    /// backpressure or fail the actor.
    fn on_stash_overflow(
        &mut self,
        _state: &Self::State,
        _data: &mut Self::Data,
        _msg: Self::Msg,
        _ctx: &mut FsmContext<'_, Self>,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Optional graceful teardown hook.
    fn on_stop(
        &mut self,
        _state: &Self::State,
        _data: &mut Self::Data,
        _reason: &ExitReason,
        _ctx: &mut FsmContext<'_, Self>,
    ) {
    }
}

/// [`Actor`] adapter hosting a [`StateMachineActor`] with automatic state-timeout
/// cancellation, `on_enter` hooks, and FIFO stash replay on transition.
pub struct FsmAdapter<F: StateMachineActor> {
    inner: F,
    config: FsmConfig,
    state: Option<F::State>,
    data: Option<F::Data>,
    state_timeout: Option<TimerHandle>,
}

impl<F: StateMachineActor> fmt::Debug for FsmAdapter<F>
where
    F::State: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsmAdapter")
            .field("config", &self.config)
            .field("state", &self.state)
            .finish()
    }
}

impl<F: StateMachineActor> FsmAdapter<F> {
    /// Wraps `fsm` using [`FsmConfig::default`].
    pub const fn new(fsm: F) -> Self {
        Self::with_config(fsm, FsmConfig {
            auto_unstash_on_transition: true,
            invoke_on_enter_on_start: true,
        })
    }

    /// Wraps `fsm` with explicit [`FsmConfig`].
    pub const fn with_config(fsm: F, config: FsmConfig) -> Self {
        Self {
            inner: fsm,
            config,
            state: None,
            data: None,
            state_timeout: None,
        }
    }

    fn cancel_state_timeout(&mut self) {
        if let Some(handle) = self.state_timeout.take() {
            handle.cancel();
        }
    }

    fn apply_timeout_op(&mut self, op: StateTimeoutOp<F::Msg>, ctx: &mut ActorContext<Self>) {
        match op {
            StateTimeoutOp::Keep => {}
            StateTimeoutOp::Clear => self.cancel_state_timeout(),
            StateTimeoutOp::Set(delay, msg) => {
                self.cancel_state_timeout();
                self.state_timeout = Some(ctx.schedule_once(delay, msg));
            }
        }
    }

    fn apply_enter_effect(
        &mut self,
        enter: FsmEnterEffect<F>,
        ctx: &mut ActorContext<Self>,
    ) -> Result<bool, F::Error> {
        if let Some(err) = enter.fail {
            self.cancel_state_timeout();
            return Err(err);
        }
        if enter.stop {
            self.cancel_state_timeout();
            ctx.stop();
            return Ok(true);
        }
        self.apply_timeout_op(enter.state_timeout, ctx);
        Ok(false)
    }

    fn apply_effect(
        &mut self,
        effect: FsmEffect<F>,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), F::Error> {
        let mut transitioned = false;
        let mut stopping = false;

        match effect.transition {
            FsmTransition::Stay => {}
            FsmTransition::RepeatState => {
                self.cancel_state_timeout();
                let state_ref = self.state.as_ref().expect("FSM initialized");
                let data_ref = self.data.as_mut().expect("FSM initialized");
                let enter = {
                    let mut fctx = FsmContext::from_actor_ctx(ctx);
                    self.inner
                        .on_enter(Some(state_ref), state_ref, data_ref, &mut fctx)
                };
                stopping = self.apply_enter_effect(enter, ctx)?;
            }
            FsmTransition::Transition(next) => {
                let current_differs = self.state.as_ref().is_some_and(|cur| cur != &next);
                if current_differs {
                    transitioned = true;
                    self.cancel_state_timeout();
                    let prev = self.state.replace(next).expect("FSM initialized");
                    let cur_ref = self.state.as_ref().expect("FSM state set");
                    let data_ref = self.data.as_mut().expect("FSM initialized");
                    let enter = {
                        let mut fctx = FsmContext::from_actor_ctx(ctx);
                        self.inner
                            .on_enter(Some(&prev), cur_ref, data_ref, &mut fctx)
                    };
                    stopping = self.apply_enter_effect(enter, ctx)?;
                }
            }
            FsmTransition::Stash(msg) => {
                if let Err(dropped) = ctx.stash(msg) {
                    let state_ref = self.state.as_ref().expect("FSM initialized");
                    let data_ref = self.data.as_mut().expect("FSM initialized");
                    let mut fctx = FsmContext::from_actor_ctx(ctx);
                    self.inner
                        .on_stash_overflow(state_ref, data_ref, dropped, &mut fctx)?;
                }
            }
            FsmTransition::Passivate => {
                self.cancel_state_timeout();
                ctx.passivate();
                stopping = true;
            }
            FsmTransition::Stop => {
                self.cancel_state_timeout();
                ctx.stop();
                stopping = true;
            }
            FsmTransition::Fail(err) => {
                self.cancel_state_timeout();
                return Err(err);
            }
        }

        if !stopping {
            self.apply_timeout_op(effect.state_timeout, ctx);

            if effect.force_unstash || (transitioned && self.config.auto_unstash_on_transition) {
                ctx.unstash_all();
            }
        }

        if let Some(hook) = effect.then_hook {
            let state_ref = self.state.as_ref().expect("FSM initialized");
            let data_ref = self.data.as_mut().expect("FSM initialized");
            hook(state_ref, data_ref);
        }

        Ok(())
    }
}

impl<F: StateMachineActor> Actor for FsmAdapter<F> {
    type Msg = F::Msg;
    type Error = F::Error;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
        self.cancel_state_timeout();
        let (init_state, init_data) = self.inner.initial();
        self.state = Some(init_state);
        self.data = Some(init_data);
        if self.config.invoke_on_enter_on_start {
            let state_ref = self.state.as_ref().expect("FSM initialized");
            let data_ref = self.data.as_mut().expect("FSM initialized");
            let enter = {
                let mut fctx = FsmContext::from_actor_ctx(ctx);
                self.inner.on_enter(None, state_ref, data_ref, &mut fctx)
            };
            let _ = self.apply_enter_effect(enter, ctx)?;
        }
        Ok(())
    }

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        let effect = {
            let state_ref = self.state.as_ref().expect("FSM initialized");
            let data_ref = self.data.as_mut().expect("FSM initialized");
            let mut fctx = FsmContext::from_actor_ctx(ctx);
            self.inner.handle(state_ref, data_ref, msg, &mut fctx)
        };
        self.apply_effect(effect, ctx)
    }

    async fn on_signal(
        &mut self,
        signal: Signal,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        let effect = {
            let state_ref = self.state.as_ref().expect("FSM initialized");
            let data_ref = self.data.as_mut().expect("FSM initialized");
            let mut fctx = FsmContext::from_actor_ctx(ctx);
            self.inner.on_signal(state_ref, data_ref, signal, &mut fctx)
        };
        self.apply_effect(effect, ctx)
    }

    async fn on_stop(&mut self, reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        self.cancel_state_timeout();
        if let (Some(state_ref), Some(data_ref)) = (self.state.as_ref(), self.data.as_mut()) {
            let mut fctx = FsmContext::from_actor_ctx(ctx);
            self.inner.on_stop(state_ref, data_ref, reason, &mut fctx);
        }
    }
}
