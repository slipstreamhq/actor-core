//! Erlang/OTP-style multi-child supervision trees (`OneForOne`, `OneForAll`, `RestForOne`)
//! with Akka-style mailbox-preserving restarts and hierarchical escalation.
//!
//! Because [`SupervisorActor`] implements [`Actor`], supervisors can be nested inside
//! parent supervisors to form arbitrary multi-level supervision trees: when a sub-supervisor
//! exhausts its restart budget, it returns `Err(SupervisorError::RestartLimitExceeded)`
//! and escalates directly to its parent supervisor.

use alloc::{
    boxed::Box,
    collections::VecDeque,
    rc::Rc,
    string::String,
    vec::Vec,
};
use core::{
    cell::RefCell,
    fmt,
    future::poll_fn,
    task::{Poll, Waker},
    time::Duration,
};

use crate::{
    actor::{Actor, ActorContext, ShardServices, SignalSender},
    error::{AskError, ExitReason, SendError},
    id::{ActorId, ActorIdGenerator, Incarnation},
    mailbox::{MailboxReceiver, local_mailbox},
    refs::LocalRef,
    reply::LocalReplyTo,
    runner::{PollBoundary, RunnerHooks, run_supervised_actor},
    runtime::{ActorRuntime, RuntimeHandle, timeout},
    supervision::{ActorConfig, RestartPolicy, RestartTracker},
};

/// Multi-child supervision recovery strategy (Erlang/OTP semantics).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TreeStrategy {
    /// Restart only the child that terminated/failed.
    #[default]
    OneForOne,
    /// Stop all other live children in reverse startup order, then restart all children
    /// in startup order.
    OneForAll,
    /// Stop all children started after the failed child in reverse order, then restart
    /// the failed child and all subsequent children in startup order.
    RestForOne,
}

/// Per-child restart policy within a [`SupervisorActor`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChildRestart {
    /// Always restart when the child exits on its own (normal or abnormal).
    #[default]
    Permanent,
    /// Restart only on abnormal failure (`Failed`, `Panicked`, `LinkedExit`, `RestartLimitExceeded`);
    /// graceful `Normal` / `Passivated` exits stop without restarting.
    Transient,
    /// Never restart; once the child stops, it remains stopped.
    Temporary,
}

impl ChildRestart {
    #[inline]
    pub(crate) const fn should_restart(self, reason: &ExitReason) -> bool {
        match self {
            Self::Permanent => !matches!(reason, ExitReason::Killed),
            Self::Transient => reason.is_failure(),
            Self::Temporary => false,
        }
    }
}

/// Configuration for a [`SupervisorActor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SupervisorConfig {
    /// Multi-child recovery strategy (`OneForOne`, `OneForAll`, `RestForOne`).
    pub strategy: TreeStrategy,
    /// Tree-wide sliding restart budget and backoff.
    pub restart: RestartPolicy,
    /// Maximum grace period to wait for a sibling child to stop gracefully during
    /// `OneForAll`/`RestForOne` or supervisor shutdown before force-cancelling it.
    pub child_stop_timeout: Duration,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            strategy: TreeStrategy::OneForOne,
            restart: RestartPolicy::default(),
            child_stop_timeout: Duration::from_secs(5),
        }
    }
}

impl SupervisorConfig {
    /// Creates a new supervisor configuration with the given strategy and restart budget.
    #[inline]
    pub const fn new(strategy: TreeStrategy, restart: RestartPolicy) -> Self {
        Self {
            strategy,
            restart,
            child_stop_timeout: Duration::from_secs(5),
        }
    }

    /// Sets the grace timeout before force-cancelling a stuck child during restart/shutdown.
    #[inline]
    pub const fn with_child_stop_timeout(mut self, timeout: Duration) -> Self {
        self.child_stop_timeout = timeout;
        self
    }
}

/// Error returned by [`SupervisorActor`] when escalating to a parent supervisor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SupervisorError {
    /// A child failed during initial supervisor startup (`on_start`).
    ChildStartFailed {
        /// Registered name of the child that failed to start.
        child: String,
        /// Failure reason from `on_start`.
        reason: ExitReason,
    },
    /// Tree-wide restart budget was exhausted; escalates to parent supervisor.
    RestartLimitExceeded {
        /// Registered name of the child whose failure exhausted the budget.
        child: String,
        /// Final failure reason.
        last_reason: ExitReason,
    },
}

impl fmt::Display for SupervisorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildStartFailed { child, reason } => {
                write!(f, "supervised child `{child}` failed to start: {reason}")
            }
            Self::RestartLimitExceeded { child, last_reason } => write!(
                f,
                "supervisor restart limit exceeded on child `{child}` (last: {last_reason})"
            ),
        }
    }
}

/// Command sent from a [`SupervisorActor`] to one of its managed child runners.
pub(crate) enum ChildDirective {
    /// Pause the child for a coordinated `OneForAll`/`RestForOne` restart without
    /// closing its mailbox so existing actor references remain valid.
    Suspend {
        force: bool,
        ack: LocalReplyTo<()>,
    },
    /// Start or restart the child's actor instance on its existing mailbox.
    Restart {
        reason: Option<ExitReason>,
        ready: LocalReplyTo<Result<Incarnation, ExitReason>>,
    },
    /// Permanently terminate the child and close its mailbox.
    Terminate {
        force: bool,
        reason: ExitReason,
        ack: LocalReplyTo<()>,
    },
}

struct ChildControlState {
    directives: VecDeque<ChildDirective>,
    waker: Option<Waker>,
    force_interrupt: bool,
    force_waker: Option<Waker>,
    supervisor_dropped: bool,
    child_dropped: bool,
}

/// Supervisor-side handle controlling a single managed child runner.
#[derive(Clone)]
pub(crate) struct ChildControlTx {
    state: Rc<RefCell<ChildControlState>>,
}

impl ChildControlTx {
    fn send(&self, directive: ChildDirective) {
        let (waker, force_waker, dropped) = {
            let mut s = self.state.borrow_mut();
            if s.child_dropped {
                (None, None, alloc::vec![directive])
            } else {
                let force = matches!(
                    directive,
                    ChildDirective::Suspend { force: true, .. }
                        | ChildDirective::Terminate { force: true, .. }
                );
                let mut superseded = Vec::new();
                if force {
                    s.force_interrupt = true;
                    superseded.extend(s.directives.drain(..));
                }
                s.directives.push_back(directive);
                let w = s.waker.take();
                let fw = if force { s.force_waker.take() } else { None };
                (w, fw, superseded)
            }
        };
        drop(dropped);
        if let Some(w) = waker {
            w.wake();
        }
        if let Some(fw) = force_waker {
            fw.wake();
        }
    }

    fn mark_supervisor_dropped(&self) {
        let (waker, force_waker) = {
            let mut s = self.state.borrow_mut();
            s.supervisor_dropped = true;
            s.force_interrupt = true;
            (s.waker.take(), s.force_waker.take())
        };
        if let Some(w) = waker {
            w.wake();
        }
        if let Some(fw) = force_waker {
            fw.wake();
        }
    }
}

/// Child-runner side of the supervisor control channel.
pub(crate) struct ChildControlRx {
    state: Rc<RefCell<ChildControlState>>,
}

impl ChildControlRx {
    pub(crate) fn clear_force_interrupt(&self) {
        self.state.borrow_mut().force_interrupt = false;
    }

    pub(crate) fn try_recv(&self) -> Option<ChildDirective> {
        self.state.borrow_mut().directives.pop_front()
    }

    pub(crate) fn is_supervisor_dropped(&self) -> bool {
        self.state.borrow().supervisor_dropped
    }

    pub(crate) async fn recv(&self) -> Option<ChildDirective> {
        poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if let Some(d) = s.directives.pop_front() {
                return Poll::Ready(Some(d));
            }
            if s.supervisor_dropped {
                return Poll::Ready(None);
            }
            if s.waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                s.waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await
    }

    pub(crate) async fn wait_directive(&self) {
        poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if !s.directives.is_empty() || s.supervisor_dropped {
                return Poll::Ready(());
            }
            if s.waker.as_ref().is_none_or(|w| !w.will_wake(cx.waker())) {
                s.waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }

    pub(crate) async fn wait_force_interrupt(&self) {
        poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if s.force_interrupt || s.supervisor_dropped {
                return Poll::Ready(());
            }
            if s.force_waker
                .as_ref()
                .is_none_or(|w| !w.will_wake(cx.waker()))
            {
                s.force_waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }
}

impl Drop for ChildControlRx {
    fn drop(&mut self) {
        let dropped: Vec<ChildDirective> = {
            let mut s = self.state.borrow_mut();
            s.child_dropped = true;
            s.waker = None;
            s.force_waker = None;
            s.directives.drain(..).collect()
        };
        drop(dropped);
    }
}

fn child_control_channel() -> (ChildControlTx, ChildControlRx) {
    let state = Rc::new(RefCell::new(ChildControlState {
        directives: VecDeque::new(),
        waker: None,
        force_interrupt: false,
        force_waker: None,
        supervisor_dropped: false,
        child_dropped: false,
    }));
    (
        ChildControlTx {
            state: Rc::clone(&state),
        },
        ChildControlRx { state },
    )
}

/// Notification sent by a managed child runner to its owning [`SupervisorActor`].
pub(crate) type ChildExitReporter = Box<dyn Fn(ActorId, Incarnation, ExitReason)>;

/// Object-safe child spawner registered with [`SupervisorBuilder`] or [`DynamicChildSpec`].
pub(crate) trait SupervisedChildStarter {
    /// Spawns the child runner task onto `runtime` wired to `ctrl_rx` and `report_exit`.
    #[doc(hidden)]
    fn start(
        self: Box<Self>,
        runtime: RuntimeHandle,
        boundary: Rc<dyn PollBoundary>,
        id_gen: Rc<ActorIdGenerator>,
        services: ShardServices,
        ctrl_rx: ChildControlRx,
        report_exit: ChildExitReporter,
    );
}

struct TypedChildStarter<A: Actor, F, Rx> {
    actor_id: ActorId,
    factory: F,
    rx: Rx,
    signal_tx: SignalSender,
    self_local: Option<LocalRef<A::Msg>>,
    config: ActorConfig,
}

impl<A, F, Rx> SupervisedChildStarter for TypedChildStarter<A, F, Rx>
where
    A: Actor,
    F: FnMut() -> A + 'static,
    Rx: MailboxReceiver<A::Msg> + 'static,
{
    fn start(
        self: Box<Self>,
        runtime: RuntimeHandle,
        boundary: Rc<dyn PollBoundary>,
        id_gen: Rc<ActorIdGenerator>,
        services: ShardServices,
        ctrl_rx: ChildControlRx,
        report_exit: ChildExitReporter,
    ) {
        let spawn_rt = runtime.clone();
        spawn_rt.spawn_local(async move {
            run_supervised_actor(
                self.actor_id,
                self.factory,
                self.rx,
                self.signal_tx,
                self.self_local,
                self.config,
                runtime,
                boundary,
                RunnerHooks {
                    on_passivate: None,
                    on_exit: None,
                    id_gen: Some(id_gen),
                    services: Some(services),
                },
                ctrl_rx,
                report_exit,
            )
            .await;
        });
    }
}

/// Errors returned when dynamically starting a child on a running [`SupervisorActor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DynamicChildError {
    /// A live child with the same registered name already exists under this supervisor.
    DuplicateName(String),
    /// The dynamically added child failed during `on_start`; the supervisor remains healthy.
    StartFailed(ExitReason),
    /// The supervisor stopped or closed before the dynamic child could be started.
    SupervisorClosed,
}

impl fmt::Display for DynamicChildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateName(name) => {
                write!(f, "supervisor already has a live child named `{name}`")
            }
            Self::StartFailed(reason) => write!(f, "dynamic child failed to start: {reason}"),
            Self::SupervisorClosed => f.write_str("supervisor is closed"),
        }
    }
}

/// Type-erased specification for dynamically adding a child to a running [`SupervisorActor`].
pub struct DynamicChildSpec {
    name: String,
    actor_id: ActorId,
    restart: ChildRestart,
    starter: Box<dyn SupervisedChildStarter>,
}

impl fmt::Debug for DynamicChildSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicChildSpec")
            .field("name", &self.name)
            .field("actor_id", &self.actor_id)
            .field("restart", &self.restart)
            .finish()
    }
}

impl DynamicChildSpec {
    /// Constructs a dynamic child spec backed by a shard-local [`LocalRef<A::Msg>`].
    pub fn local<A, F>(
        id_gen: &ActorIdGenerator,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> (Self, LocalRef<A::Msg>)
    where
        A: Actor,
        F: FnMut() -> A + 'static,
    {
        let actor_id = id_gen.next_id();
        let (tx, rx) = local_mailbox::<A::Msg>(actor_id, config.mailbox);
        let addr = LocalRef::new(tx.clone());
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        let spec = Self::with_mailbox(
            name,
            actor_id,
            restart,
            config,
            rx,
            signal_tx,
            Some(addr.clone()),
            factory,
        );
        (spec, addr)
    }

    /// Low-level constructor building a [`DynamicChildSpec`] with a custom [`MailboxReceiver`]
    /// (used by `glommio-actors` for cross-shard `ActorRef` dynamic children).
    #[allow(clippy::too_many_arguments)]
    pub fn with_mailbox<A, F, Rx>(
        name: impl Into<String>,
        actor_id: ActorId,
        restart: ChildRestart,
        config: ActorConfig,
        rx: Rx,
        signal_tx: SignalSender,
        self_local: Option<LocalRef<A::Msg>>,
        factory: F,
    ) -> Self
    where
        A: Actor,
        F: FnMut() -> A + 'static,
        Rx: MailboxReceiver<A::Msg> + 'static,
    {
        Self {
            name: name.into(),
            actor_id,
            restart,
            starter: Box::new(TypedChildStarter {
                actor_id,
                factory,
                rx,
                signal_tx,
                self_local,
                config,
            }),
        }
    }

    /// Returns the registered child name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the child's pre-allocated logical [`ActorId`].
    #[inline]
    pub const fn actor_id(&self) -> ActorId {
        self.actor_id
    }
}

/// Ergonomic handle to a running [`SupervisorActor`] supporting runtime dynamic child
/// management (`start_child`, `stop_child`, `remove_child`, `list_children`).
#[derive(Clone)]
pub struct SupervisorHandle {
    addr: LocalRef<SupervisorMsg>,
    id_gen: Rc<ActorIdGenerator>,
}

impl fmt::Debug for SupervisorHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupervisorHandle")
            .field("id", &self.addr.id())
            .finish()
    }
}

impl SupervisorHandle {
    /// Wraps a running supervisor's [`LocalRef`] and shard [`ActorIdGenerator`].
    pub fn new(addr: LocalRef<SupervisorMsg>, id_gen: Rc<ActorIdGenerator>) -> Self {
        Self { addr, id_gen }
    }

    /// Returns the underlying supervisor [`LocalRef<SupervisorMsg>`].
    #[inline]
    pub fn supervisor_ref(&self) -> &LocalRef<SupervisorMsg> {
        &self.addr
    }

    /// Returns the shared [`ActorIdGenerator`] used for dynamic child IDs.
    #[inline]
    pub fn id_gen(&self) -> &Rc<ActorIdGenerator> {
        &self.id_gen
    }

    /// Returns this supervisor's [`ActorId`].
    #[inline]
    pub fn id(&self) -> ActorId {
        self.addr.id()
    }

    /// Returns `true` if the supervisor has terminated or begun draining.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.addr.is_closed()
    }

    /// Dynamically starts a new intra-core child actor under this supervisor, returning
    /// its persistent [`LocalRef<A::Msg>`] once `on_start` succeeds.
    pub async fn start_child<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> Result<LocalRef<A::Msg>, DynamicChildError>
    where
        A: Actor,
        F: FnMut() -> A + 'static,
    {
        let (spec, addr) = DynamicChildSpec::local(&self.id_gen, name, restart, config, factory);
        self.start_custom_child(spec).await?;
        Ok(addr)
    }

    /// Dynamically starts a pre-constructed [`DynamicChildSpec`] under this supervisor.
    pub async fn start_custom_child(
        &self,
        spec: DynamicChildSpec,
    ) -> Result<ActorId, DynamicChildError> {
        match self
            .addr
            .ask(|reply| SupervisorMsg::StartChild { spec, reply })
            .await
        {
            Ok(res) => res,
            Err(_) => Err(DynamicChildError::SupervisorClosed),
        }
    }

    /// Gracefully stops the named child without removing its snapshot slot.
    pub async fn stop_child(&self, name: impl Into<String>) -> Result<bool, AskError> {
        let name = name.into();
        self.addr
            .ask(|reply| SupervisorMsg::StopChild { name, reply })
            .await
    }

    /// Stops (if still running) and removes the named child's slot from the supervisor.
    pub async fn remove_child(&self, name: impl Into<String>) -> Result<bool, AskError> {
        let name = name.into();
        self.addr
            .ask(|reply| SupervisorMsg::RemoveChild { name, reply })
            .await
    }

    /// Queries a point-in-time snapshot of all children managed by this supervisor.
    pub async fn list_children(&self) -> Result<Vec<ChildSnapshot>, AskError> {
        self.addr.ask(SupervisorMsg::ListChildren).await
    }

    /// Gracefully stops this supervisor and all of its children in reverse startup order.
    pub fn stop(&self) -> Result<(), SendError<()>> {
        self.addr.stop()
    }

    /// Immediately kills this supervisor and all of its children.
    pub fn kill(&self) -> Result<(), SendError<()>> {
        self.addr.kill()
    }
}

struct RegisteredChild {
    name: String,
    actor_id: ActorId,
    restart: ChildRestart,
    starter: Option<Box<dyn SupervisedChildStarter>>,
}

/// Builder for constructing a strongly-typed multi-child OTP supervision tree.
///
/// Children are added in startup order; each `.child(...)` call immediately returns
/// that child's [`LocalRef<M>`] (preserving references across restarts) so later
/// children's factories can capture earlier children's handles with full compile-time
/// type safety.
pub struct SupervisorBuilder {
    config: SupervisorConfig,
    id_gen: Rc<ActorIdGenerator>,
    children: Vec<RegisteredChild>,
}

impl fmt::Debug for SupervisorBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupervisorBuilder")
            .field("config", &self.config)
            .field("children", &self.children.len())
            .finish()
    }
}

impl SupervisorBuilder {
    /// Creates a new supervisor builder sharing `id_gen` for child [`ActorId`] allocation.
    pub fn new(config: SupervisorConfig, id_gen: Rc<ActorIdGenerator>) -> Self {
        Self {
            config,
            id_gen,
            children: Vec::new(),
        }
    }

    /// Returns the shared [`ActorIdGenerator`] used by this builder.
    #[inline]
    pub fn id_gen(&self) -> &Rc<ActorIdGenerator> {
        &self.id_gen
    }

    /// Registers an intra-core child actor (`LocalRef<A::Msg>`) in startup order.
    ///
    /// The returned [`LocalRef`] stays valid across all `OneForOne`, `OneForAll`,
    /// and `RestForOne` restarts performed by this supervisor.
    pub fn child<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> LocalRef<A::Msg>
    where
        A: Actor,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.id_gen.next_id();
        let (tx, rx) = local_mailbox::<A::Msg>(actor_id, config.mailbox);
        let addr = LocalRef::new(tx.clone());
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        let starter = TypedChildStarter {
            actor_id,
            factory,
            rx,
            signal_tx,
            self_local: Some(addr.clone()),
            config,
        };
        self.register_custom_child(name, actor_id, restart, Box::new(starter));
        addr
    }

    /// Low-level hook for registering a child backed by a custom [`MailboxReceiver`]
    /// (used by `glommio-actors` to add `.child_shared(...) -> ActorRef<M>`).
    #[allow(clippy::too_many_arguments)]
    pub fn register_child_with_mailbox<A, F, Rx>(
        &mut self,
        name: impl Into<String>,
        actor_id: ActorId,
        restart: ChildRestart,
        config: ActorConfig,
        rx: Rx,
        signal_tx: SignalSender,
        self_local: Option<LocalRef<A::Msg>>,
        factory: F,
    ) where
        A: Actor,
        F: FnMut() -> A + 'static,
        Rx: MailboxReceiver<A::Msg> + 'static,
    {
        let starter = TypedChildStarter {
            actor_id,
            factory,
            rx,
            signal_tx,
            self_local,
            config,
        };
        self.register_custom_child(name, actor_id, restart, Box::new(starter));
    }

    fn register_custom_child(
        &mut self,
        name: impl Into<String>,
        actor_id: ActorId,
        restart: ChildRestart,
        starter: Box<dyn SupervisedChildStarter>,
    ) {
        self.children.push(RegisteredChild {
            name: name.into(),
            actor_id,
            restart,
            starter: Some(starter),
        });
    }

    /// Finalizes this builder into a [`SupervisorActor`] ready to be spawned onto `runtime`
    /// (or nested inside a parent supervisor!).
    pub fn build<R, B>(self, runtime: R, boundary: B) -> SupervisorActor
    where
        R: ActorRuntime,
        B: PollBoundary,
    {
        let runtime_handle = RuntimeHandle::new(runtime, Rc::clone(&self.id_gen));
        let dyn_boundary: Rc<dyn PollBoundary> = Rc::new(boundary);
        SupervisorActor {
            config: self.config,
            id_gen: self.id_gen,
            runtime: runtime_handle,
            boundary: dyn_boundary,
            services: ShardServices::new(),
            tracker: RestartTracker::new(self.config.restart),
            self_ref: None,
            children: self
                .children
                .into_iter()
                .map(|c| ManagedChild {
                    name: c.name,
                    actor_id: c.actor_id,
                    restart: c.restart,
                    starter: c.starter,
                    ctrl: None,
                    state: ChildState::PendingStart,
                    incarnation: Incarnation::INITIAL,
                    restarts: 0,
                })
                .collect(),
        }
    }
}

/// Summary of one managed child's current state inside a [`SupervisorActor`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildSnapshot {
    /// Registered child name.
    pub name: String,
    /// Persistent logical [`ActorId`].
    pub actor_id: ActorId,
    /// Whether the child is currently running.
    pub running: bool,
    /// Number of times this child has been restarted by this supervisor.
    pub restarts: u32,
}

/// Protocol messages accepted by [`SupervisorActor`].
#[derive(Debug)]
pub enum SupervisorMsg {
    /// Internal failure/exit notification sent by a managed child runner.
    #[doc(hidden)]
    ChildExited {
        /// Logical [`ActorId`] of the exited child.
        child_id: ActorId,
        /// Incarnation that exited.
        incarnation: Incarnation,
        /// Termination reason.
        reason: ExitReason,
    },
    /// Dynamically starts a new child under this supervisor (OTP `DynamicSupervisor` / `start_child`).
    StartChild {
        /// Type-erased child specification created via [`DynamicChildSpec`].
        spec: DynamicChildSpec,
        /// Reply carrying the new child's [`ActorId`] or [`DynamicChildError`].
        reply: LocalReplyTo<Result<ActorId, DynamicChildError>>,
    },
    /// Queries a point-in-time snapshot of all children managed by this supervisor.
    ListChildren(LocalReplyTo<Vec<ChildSnapshot>>),
    /// Gracefully stops the named child without restarting it.
    StopChild {
        /// Registered name of the child to stop.
        name: String,
        /// Reply confirming whether the child existed and was stopped.
        reply: LocalReplyTo<bool>,
    },
    /// Stops (if still running) and removes the named child's slot from the supervisor.
    RemoveChild {
        /// Registered name of the child to remove.
        name: String,
        /// Reply confirming whether the child existed and was removed.
        reply: LocalReplyTo<bool>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChildState {
    PendingStart,
    Running,
    Suspended,
    Terminated,
}

struct ManagedChild {
    name: String,
    actor_id: ActorId,
    restart: ChildRestart,
    starter: Option<Box<dyn SupervisedChildStarter>>,
    ctrl: Option<ChildControlTx>,
    state: ChildState,
    incarnation: Incarnation,
    restarts: u32,
}

/// Erlang/OTP multi-child supervisor implemented as a first-class [`Actor`].
pub struct SupervisorActor {
    config: SupervisorConfig,
    id_gen: Rc<ActorIdGenerator>,
    runtime: RuntimeHandle,
    boundary: Rc<dyn PollBoundary>,
    services: ShardServices,
    tracker: RestartTracker,
    self_ref: Option<LocalRef<SupervisorMsg>>,
    children: Vec<ManagedChild>,
}

impl fmt::Debug for SupervisorActor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupervisorActor")
            .field("config", &self.config)
            .field("children", &self.children.len())
            .finish()
    }
}

impl Drop for SupervisorActor {
    fn drop(&mut self) {
        for child in &self.children {
            if let Some(ctrl) = &child.ctrl {
                ctrl.mark_supervisor_dropped();
            }
        }
    }
}

impl SupervisorActor {
    async fn suspend_child(&mut self, idx: usize) {
        let Some(ctrl) = self.children[idx].ctrl.clone() else {
            return;
        };
        if self.children[idx].state != ChildState::Running {
            return;
        }
        let (ack, rx) = LocalReplyTo::channel();
        ctrl.send(ChildDirective::Suspend { force: false, ack });
        if timeout(&self.runtime, self.config.child_stop_timeout, rx)
            .await
            .is_err()
        {
            let (force_ack, force_rx) = LocalReplyTo::channel();
            ctrl.send(ChildDirective::Suspend {
                force: true,
                ack: force_ack,
            });
            let _ = force_rx.await;
        }
        self.children[idx].state = ChildState::Suspended;
    }

    async fn terminate_child(&mut self, idx: usize, force: bool, reason: ExitReason) {
        let Some(ctrl) = self.children[idx].ctrl.clone() else {
            self.children[idx].state = ChildState::Terminated;
            return;
        };
        if self.children[idx].state == ChildState::Terminated {
            return;
        }
        let (ack, rx) = LocalReplyTo::channel();
        ctrl.send(ChildDirective::Terminate {
            force,
            reason: reason.clone(),
            ack,
        });
        if !force
            && timeout(&self.runtime, self.config.child_stop_timeout, rx)
                .await
                .is_err()
        {
            let (force_ack, force_rx) = LocalReplyTo::channel();
            ctrl.send(ChildDirective::Terminate {
                force: true,
                reason,
                ack: force_ack,
            });
            let _ = force_rx.await;
        }
        self.children[idx].state = ChildState::Terminated;
        self.children[idx].ctrl = None;
    }

    async fn terminate_all_reverse(&mut self, force: bool, reason: ExitReason) {
        for idx in (0..self.children.len()).rev() {
            self.terminate_child(idx, force, reason.clone()).await;
        }
    }

    async fn start_or_restart_child(
        &mut self,
        idx: usize,
        reason: Option<ExitReason>,
    ) -> Result<(), ExitReason> {
        let Some(ctrl) = self.children[idx].ctrl.clone() else {
            return Err(ExitReason::Killed);
        };
        let (ready, rx) = LocalReplyTo::channel();
        ctrl.send(ChildDirective::Restart { reason, ready });
        match rx.await {
            Ok(Ok(inc)) => {
                self.children[idx].incarnation = inc;
                self.children[idx].state = ChildState::Running;
                Ok(())
            }
            Ok(Err(err)) => {
                self.children[idx].state = ChildState::Suspended;
                Err(err)
            }
            Err(_) => {
                self.children[idx].state = ChildState::Terminated;
                Err(ExitReason::Killed)
            }
        }
    }

    async fn recover_failure(
        &mut self,
        mut failed_idx: usize,
        mut last_reason: ExitReason,
    ) -> Result<(), SupervisorError> {
        loop {
            if !self.tracker.allow_restart(self.runtime.now()) {
                let child_name = self.children[failed_idx].name.clone();
                let limit_reason = ExitReason::RestartLimitExceeded {
                    last_reason: Box::new(last_reason.clone()),
                };
                self.terminate_all_reverse(false, limit_reason).await;
                return Err(SupervisorError::RestartLimitExceeded {
                    child: child_name,
                    last_reason,
                });
            }

            let start_idx = match self.config.strategy {
                TreeStrategy::OneForOne => failed_idx,
                TreeStrategy::RestForOne => failed_idx,
                TreeStrategy::OneForAll => 0,
            };
            let end_idx = match self.config.strategy {
                TreeStrategy::OneForOne => failed_idx + 1,
                TreeStrategy::RestForOne | TreeStrategy::OneForAll => self.children.len(),
            };

            for idx in (start_idx..end_idx).rev() {
                if idx != failed_idx && self.children[idx].state == ChildState::Running {
                    self.suspend_child(idx).await;
                }
            }

            let backoff = self.tracker.backoff();
            if !backoff.is_zero() {
                self.runtime.sleep(backoff).await;
            }

            let mut restart_failure: Option<(usize, ExitReason)> = None;
            for idx in start_idx..end_idx {
                if self.children[idx].state == ChildState::Terminated {
                    continue;
                }
                let restart_reason = if idx == failed_idx {
                    Some(last_reason.clone())
                } else {
                    Some(ExitReason::Normal)
                };
                match self.start_or_restart_child(idx, restart_reason).await {
                    Ok(()) => {
                        self.children[idx].restarts = self.children[idx].restarts.saturating_add(1);
                    }
                    Err(err) => {
                        restart_failure = Some((idx, err));
                        break;
                    }
                }
            }

            match restart_failure {
                None => return Ok(()),
                Some((idx, err)) => {
                    failed_idx = idx;
                    last_reason = err;
                }
            }
        }
    }
    fn spawn_managed_child(&mut self, idx: usize, sup_ref: LocalRef<SupervisorMsg>) {
        let (ctrl_tx, ctrl_rx) = child_control_channel();
        self.children[idx].ctrl = Some(ctrl_tx);
        let starter = self.children[idx]
            .starter
            .take()
            .expect("child starter present when spawning managed child");

        let reporter: ChildExitReporter = Box::new(move |child_id, incarnation, reason| {
            let _ = sup_ref.try_tell(SupervisorMsg::ChildExited {
                child_id,
                incarnation,
                reason,
            });
        });

        starter.start(
            self.runtime.clone(),
            Rc::clone(&self.boundary),
            Rc::clone(&self.id_gen),
            self.services.clone(),
            ctrl_rx,
            reporter,
        );
    }
}

impl Actor for SupervisorActor {
    type Msg = SupervisorMsg;
    type Error = SupervisorError;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), SupervisorError> {
        let Some(self_ref) = ctx.self_local_ref().cloned() else {
            return Err(SupervisorError::ChildStartFailed {
                child: String::from("<supervisor>"),
                reason: ExitReason::Failed(String::from(
                    "SupervisorActor requires a local mailbox handle for child reporting",
                )),
            });
        };
        self.services = ctx.services().clone();
        self.self_ref = Some(self_ref.clone());

        for idx in 0..self.children.len() {
            self.spawn_managed_child(idx, self_ref.clone());
            if let Err(reason) = self.start_or_restart_child(idx, None).await {
                let failed_name = self.children[idx].name.clone();
                self.terminate_all_reverse(false, ExitReason::Normal).await;
                return Err(SupervisorError::ChildStartFailed {
                    child: failed_name,
                    reason,
                });
            }
        }
        Ok(())
    }

    async fn handle(
        &mut self,
        msg: SupervisorMsg,
        _ctx: &mut ActorContext<Self>,
    ) -> Result<(), SupervisorError> {
        match msg {
            SupervisorMsg::ChildExited {
                child_id,
                incarnation,
                reason,
            } => {
                let Some(child_idx) = self.children.iter().position(|c| c.actor_id == child_id)
                else {
                    return Ok(());
                };
                let child = &mut self.children[child_idx];
                if child.state != ChildState::Running || incarnation != child.incarnation {
                    return Ok(());
                }
                child.state = ChildState::Suspended;
                let policy = child.restart;
                if !policy.should_restart(&reason) {
                    self.terminate_child(child_idx, false, reason).await;
                    return Ok(());
                }
                self.recover_failure(child_idx, reason).await?;
            }
            SupervisorMsg::StartChild { spec, reply } => {
                let Some(sup_ref) = self.self_ref.clone() else {
                    let _ = reply.send(Err(DynamicChildError::SupervisorClosed));
                    return Ok(());
                };

                if let Some(existing_idx) =
                    self.children.iter().position(|c| c.name == spec.name)
                {
                    if self.children[existing_idx].state != ChildState::Terminated {
                        let _ = reply.send(Err(DynamicChildError::DuplicateName(spec.name)));
                        return Ok(());
                    }
                    self.children.remove(existing_idx);
                }

                let actor_id = spec.actor_id;
                let idx = self.children.len();
                self.children.push(ManagedChild {
                    name: spec.name,
                    actor_id,
                    restart: spec.restart,
                    starter: Some(spec.starter),
                    ctrl: None,
                    state: ChildState::PendingStart,
                    incarnation: Incarnation::INITIAL,
                    restarts: 0,
                });

                self.spawn_managed_child(idx, sup_ref);
                match self.start_or_restart_child(idx, None).await {
                    Ok(()) => {
                        let _ = reply.send(Ok(actor_id));
                    }
                    Err(reason) => {
                        self.terminate_child(idx, false, reason.clone()).await;
                        self.children.remove(idx);
                        let _ = reply.send(Err(DynamicChildError::StartFailed(reason)));
                    }
                }
            }
            SupervisorMsg::ListChildren(reply) => {
                let list = self
                    .children
                    .iter()
                    .map(|c| ChildSnapshot {
                        name: c.name.clone(),
                        actor_id: c.actor_id,
                        running: c.state == ChildState::Running,
                        restarts: c.restarts,
                    })
                    .collect();
                let _ = reply.send(list);
            }
            SupervisorMsg::StopChild { name, reply } => {
                if let Some(idx) = self.children.iter().position(|c| c.name == name) {
                    self.terminate_child(idx, false, ExitReason::Normal).await;
                    let _ = reply.send(true);
                } else {
                    let _ = reply.send(false);
                }
            }
            SupervisorMsg::RemoveChild { name, reply } => {
                if let Some(idx) = self.children.iter().position(|c| c.name == name) {
                    self.terminate_child(idx, false, ExitReason::Normal).await;
                    self.children.remove(idx);
                    let _ = reply.send(true);
                } else {
                    let _ = reply.send(false);
                }
            }
        }
        Ok(())
    }

    async fn on_stop(&mut self, reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
        let force = *reason == ExitReason::Killed;
        self.terminate_all_reverse(force, reason.clone()).await;
    }
}
