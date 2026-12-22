//! Runtime-agnostic `#![no_std]` cross-shard helpers extending
//! [`SupervisorBuilder`], [`SupervisorHandle`], [`ActorContext`],
//! [`PersistContext`], [`FsmContext`], [`StateContext`], and [`FnContext`]
//! with [`ActorRef`] child spawning, watching, and bidirectional linking.

use alloc::{boxed::Box, rc::Rc, string::String};
use core::future::Future;

use crate::{
    actor::{Actor, ActorContext, LinkHandle, SignalSender},
    actor_ref::ActorRef,
    fsm::{FsmContext, StateMachineActor},
    id::WatcherId,
    lambda::FnContext,
    mailbox::{
        SendDeadLetterHook, SystemSignal, shared_mailbox, shared_mailbox_with_dead_letters,
    },
    persistence::{PersistContext, PersistentActor},
    reply::ReplyTo,
    runtime::NoAmbientTimer,
    state_store::{DurableStateActor, StateContext},
    supervision::ActorConfig,
    supervisor::{
        ChildRestart, DynamicChildError, DynamicChildSpec, SupervisorBuilder, SupervisorHandle,
    },
    sync_loom::Arc,
};

struct UnwatchOnDrop<M: Send + 'static, T: 'static> {
    target: ActorRef<M, T>,
    watcher_id: WatcherId,
    active: bool,
}

impl<M: Send + 'static, T: 'static> UnwatchOnDrop<M, T> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl<M: Send + 'static, T: 'static> Drop for UnwatchOnDrop<M, T> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.target.unwatch(self.watcher_id);
        }
    }
}

/// Runtime-agnostic extension adding cross-shard supervised children onto [`SupervisorBuilder`].
pub trait SharedSupervisorExt<T: 'static = NoAmbientTimer> {
    /// Registers a cross-shard child actor (`ActorRef<A::Msg, T>`) in startup order.
    fn child_shared<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<A::Msg, T>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;

    /// Registers a cross-shard child actor with an explicit dead-letter hook.
    fn child_shared_with_dead_letters<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> ActorRef<A::Msg, T>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;
}

impl<T: 'static> SharedSupervisorExt<T> for SupervisorBuilder {
    fn child_shared<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<A::Msg, T>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.child_shared_with_dead_letters(name, restart, config, None, factory)
    }

    fn child_shared_with_dead_letters<A, F>(
        &mut self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> ActorRef<A::Msg, T>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.id_gen().next_id();
        let (tx, rx) =
            shared_mailbox_with_dead_letters::<A::Msg>(actor_id, config.mailbox, dead_letter);
        let addr = ActorRef::new(tx.clone());
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        self.register_child_with_mailbox(
            name, actor_id, restart, config, rx, signal_tx, None, factory,
        );
        addr
    }
}

/// Runtime-agnostic extension adding dynamic cross-shard child spawning onto [`SupervisorHandle`].
pub trait SharedSupervisorHandleExt<T: 'static = NoAmbientTimer> {
    /// Dynamically starts a cross-shard child actor (`ActorRef<A::Msg, T>`) on a running
    /// supervisor, returning its persistent [`ActorRef`] once `on_start` succeeds.
    fn start_child_shared<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> impl Future<Output = Result<ActorRef<A::Msg, T>, DynamicChildError>>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;

    /// Dynamically starts a cross-shard child actor with an explicit dead-letter hook.
    fn start_child_shared_with_dead_letters<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> impl Future<Output = Result<ActorRef<A::Msg, T>, DynamicChildError>>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static;
}

impl<T: 'static> SharedSupervisorHandleExt<T> for SupervisorHandle {
    async fn start_child_shared<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        factory: F,
    ) -> Result<ActorRef<A::Msg, T>, DynamicChildError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        self.start_child_shared_with_dead_letters(name, restart, config, None, factory)
            .await
    }

    async fn start_child_shared_with_dead_letters<A, F>(
        &self,
        name: impl Into<String>,
        restart: ChildRestart,
        config: ActorConfig,
        dead_letter: Option<SendDeadLetterHook>,
        factory: F,
    ) -> Result<ActorRef<A::Msg, T>, DynamicChildError>
    where
        A: Actor,
        A::Msg: Send,
        F: FnMut() -> A + 'static,
    {
        let actor_id = self.id_gen().next_id();
        let (tx, rx) =
            shared_mailbox_with_dead_letters::<A::Msg>(actor_id, config.mailbox, dead_letter);
        let addr = ActorRef::new(tx.clone());
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        let spec = DynamicChildSpec::with_mailbox(
            name, actor_id, restart, config, rx, signal_tx, None, factory,
        );
        self.start_custom_child(spec).await?;
        Ok(addr)
    }
}

/// Runtime-agnostic extension adding cross-shard [`ActorRef`] self-addressing,
/// monitoring, bidirectional linking, and shared child spawning onto [`ActorContext`].
pub trait SharedContextExt<A: Actor, T: 'static = NoAmbientTimer> {
    /// Returns this actor's cross-shard [`ActorRef<A::Msg, T>`] if backed by a `SharedMailbox`.
    fn self_ref_shared(&self) -> Option<ActorRef<A::Msg, T>>
    where
        A::Msg: Send;

    /// Monitors a cross-shard `target` actor, delivering [`crate::Signal::Down`]
    /// to this actor's [`Actor::on_signal`] when `target` terminates (or immediately if dead).
    fn watch_shared<M: Send + 'static>(&mut self, target: &ActorRef<M, T>) -> WatcherId;

    /// Stops monitoring `target` using the [`WatcherId`] returned by [`Self::watch_shared`].
    fn unwatch_shared<M: Send + 'static>(
        &self,
        target: &ActorRef<M, T>,
        watcher_id: WatcherId,
    ) -> bool;

    /// Establishes a bidirectional Erlang/OTP link with a cross-shard `target` actor.
    fn link_shared<M: Send + 'static>(&mut self, target: &ActorRef<M, T>) -> LinkHandle;

    /// Spawns a cross-shard-reachable child actor (`ActorRef<C::Msg, T>`) owned by this parent.
    fn spawn_child_shared_actor<C, F>(&mut self, factory: F) -> ActorRef<C::Msg, T>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static;

    /// Spawns a cross-shard-reachable child actor (`ActorRef<C::Msg, T>`) with explicit [`ActorConfig`].
    fn spawn_child_shared_actor_with<C, F>(
        &mut self,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<C::Msg, T>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static;
}

impl<A: Actor, T: 'static> SharedContextExt<A, T> for ActorContext<A> {
    #[inline]
    fn self_ref_shared(&self) -> Option<ActorRef<A::Msg, T>>
    where
        A::Msg: Send,
    {
        self.self_shared_tx().map(ActorRef::new)
    }

    fn watch_shared<M: Send + 'static>(&mut self, target: &ActorRef<M, T>) -> WatcherId {
        if let Some(send_tx) = self.send_signal_sender() {
            let tx = Arc::clone(send_tx);
            return target.watch_with(Box::new(move |event| {
                tx(SystemSignal::Down(event));
            }));
        }

        let (tx, rx) = ReplyTo::channel();
        let watcher_id = target.watch_with(Box::new(move |event| {
            let _ = tx.send(event);
        }));
        let local_sig = Rc::clone(self.signal_sender());
        let mut guard = UnwatchOnDrop {
            target: target.clone(),
            watcher_id,
            active: true,
        };
        self.spawn_linked(async move {
            if let Ok(event) = rx.await {
                guard.disarm();
                local_sig(SystemSignal::Down(event));
            }
        });
        watcher_id
    }

    #[inline]
    fn unwatch_shared<M: Send + 'static>(
        &self,
        target: &ActorRef<M, T>,
        watcher_id: WatcherId,
    ) -> bool {
        target.unwatch(watcher_id)
    }

    fn link_shared<M: Send + 'static>(&mut self, target: &ActorRef<M, T>) -> LinkHandle {
        let watcher_id = if let Some(send_tx) = self.send_signal_sender() {
            let tx = Arc::clone(send_tx);
            target.watch_with(Box::new(move |event| {
                tx(SystemSignal::Exit(event));
            }))
        } else {
            let (tx, rx) = ReplyTo::channel();
            let id = target.watch_with(Box::new(move |event| {
                let _ = tx.send(event);
            }));
            let local_sig = Rc::clone(self.signal_sender());
            let mut guard = UnwatchOnDrop {
                target: target.clone(),
                watcher_id: id,
                active: true,
            };
            self.spawn_linked(async move {
                if let Ok(event) = rx.await {
                    guard.disarm();
                    local_sig(SystemSignal::Exit(event));
                }
            });
            id
        };

        let target_notify = target.clone();
        let target_unwatch = target.clone();
        self.register_peer_link(
            Box::new(move |event| {
                let _ = target_notify.send_system(SystemSignal::Exit(event));
            }),
            Box::new(move || {
                let _ = target_unwatch.unwatch(watcher_id);
            }),
        )
    }

    fn spawn_child_shared_actor<C, F>(&mut self, factory: F) -> ActorRef<C::Msg, T>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static,
    {
        self.spawn_child_shared_actor_with(ActorConfig::default(), factory)
    }

    fn spawn_child_shared_actor_with<C, F>(
        &mut self,
        config: ActorConfig,
        factory: F,
    ) -> ActorRef<C::Msg, T>
    where
        C: Actor,
        C::Msg: Send,
        F: FnMut() -> C + 'static,
    {
        let child_id = self.next_child_id();
        let (tx, rx) = shared_mailbox::<C::Msg>(child_id, config.mailbox);
        let child_ref = ActorRef::new(tx.clone());
        let stop_ref = child_ref.clone();
        let kill_ref = child_ref.clone();
        let signal_tx: SignalSender = Rc::new(move |sig| {
            let _ = tx.send_system(sig);
        });
        self.spawn_child_with_mailbox(
            child_id,
            config,
            rx,
            signal_tx,
            None,
            Box::new(move || {
                let _ = stop_ref.drain_and_stop();
            }),
            Box::new(move || {
                let _ = kill_ref.kill();
            }),
            factory,
        );
        child_ref
    }
}

/// Extension adding cross-shard [`ActorRef`] self-addressing onto [`PersistContext`].
pub trait SharedPersistContextExt<P: PersistentActor, T: 'static = NoAmbientTimer> {
    /// Returns this persistent actor's cross-shard [`ActorRef<P::Command, T>`] if backed by a `SharedMailbox`.
    fn self_ref_shared(&self) -> Option<ActorRef<P::Command, T>>
    where
        P::Command: Send;
}

impl<P: PersistentActor, T: 'static> SharedPersistContextExt<P, T> for PersistContext<'_, P> {
    #[inline]
    fn self_ref_shared(&self) -> Option<ActorRef<P::Command, T>>
    where
        P::Command: Send,
    {
        self.self_shared_tx().map(ActorRef::new)
    }
}

/// Extension adding cross-shard [`ActorRef`] self-addressing onto [`FsmContext`].
pub trait SharedFsmContextExt<F: StateMachineActor, T: 'static = NoAmbientTimer> {
    /// Returns this FSM actor's cross-shard [`ActorRef<F::Msg, T>`] if backed by a `SharedMailbox`.
    fn self_ref_shared(&self) -> Option<ActorRef<F::Msg, T>>
    where
        F::Msg: Send;
}

impl<F: StateMachineActor, T: 'static> SharedFsmContextExt<F, T> for FsmContext<'_, F> {
    #[inline]
    fn self_ref_shared(&self) -> Option<ActorRef<F::Msg, T>>
    where
        F::Msg: Send,
    {
        self.self_shared_tx().map(ActorRef::new)
    }
}

/// Extension adding cross-shard [`ActorRef`] self-addressing onto [`StateContext`].
pub trait SharedStateContextExt<D: DurableStateActor, T: 'static = NoAmbientTimer> {
    /// Returns this durable-state actor's cross-shard [`ActorRef<D::Msg, T>`] if backed by a `SharedMailbox`.
    fn self_ref_shared(&self) -> Option<ActorRef<D::Msg, T>>
    where
        D::Msg: Send;
}

impl<D: DurableStateActor, T: 'static> SharedStateContextExt<D, T> for StateContext<'_, D> {
    #[inline]
    fn self_ref_shared(&self) -> Option<ActorRef<D::Msg, T>>
    where
        D::Msg: Send,
    {
        self.self_shared_tx().map(ActorRef::new)
    }
}

/// Extension adding cross-shard [`ActorRef`] self-addressing onto [`FnContext`].
pub trait SharedFnContextExt<M: 'static, T: 'static = NoAmbientTimer> {
    /// Returns this closure actor's cross-shard [`ActorRef<M, T>`] if backed by a `SharedMailbox`.
    fn self_ref_shared(&self) -> Option<ActorRef<M, T>>
    where
        M: Send;
}

impl<M: 'static, T: 'static> SharedFnContextExt<M, T> for FnContext<'_, M> {
    #[inline]
    fn self_ref_shared(&self) -> Option<ActorRef<M, T>>
    where
        M: Send,
    {
        self.self_shared_tx().map(ActorRef::new)
    }
}
