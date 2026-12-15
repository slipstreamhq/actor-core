//! Storage-agnostic external durable state (`#![no_std]`) for non-event-sourced actors.
//!
//! Provides the CRUD / key-value counterpart to [`crate::PersistentActor`]:
//! - [`StateStore<Id, State>`]: 3-method `!Send` async seam (`load`, `save` with optimistic
//!   `expected_version` CAS, `delete`) fitting Postgres, Redis, DynamoDB, S3/object blobs,
//!   BigQuery, or REST/gRPC backends without imposing event sourcing.
//! - [`DurableStateActor`] & [`DurableStateAdapter`]: Orleans / Akka DurableState-style
//!   active-object caching over any [`StateStore`], with automatic hydration on start/restart,
//!   [`FlushMode::WriteThrough`] and bounded-staleness [`FlushMode::WriteBehind`], optimistic
//!   conflict policies ([`ConflictAction`]), and automatic dirty flush on passivation & stop.
//! - [`InMemoryStateStore`]: zero-atomic `#![no_std]` reference & test implementation with
//!   strict optimistic version CAS.

use alloc::{
    boxed::Box,
    collections::BTreeMap,
    rc::Rc,
    string::String,
    sync::Arc,
};
use core::{
    any::Any,
    cell::RefCell,
    fmt,
    future::Future,
    time::Duration,
};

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

const KEY_WRITE_BEHIND_FLUSH: &str = "durable_state.write_behind_flush";

/// Stored state payload paired with its optimistic concurrency version token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredState<S> {
    /// Persisted entity state value.
    pub state: S,
    /// Monotonic optimistic-concurrency version assigned by the backing [`StateStore`]
    /// (for example a SQL `version` integer, Redis counter, or mapped object ETag/generation).
    pub version: u64,
}

impl<S> StoredState<S> {
    /// Constructs a [`StoredState`] with `state` and `version`.
    #[inline]
    pub const fn new(state: S, version: u64) -> Self {
        Self { state, version }
    }
}

/// Errors returned by a [`StateStore`] implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StateStoreError<E> {
    /// Optimistic concurrency check failed because another writer modified the row/key/object.
    VersionConflict {
        /// Version the actor expected the store to hold (`None` when creating a new entry).
        expected: Option<u64>,
        /// Authoritative version currently observed by the store, if known.
        actual: Option<u64>,
    },
    /// Underlying backend error (I/O, SQL, network, serialization, timeout, etc.).
    Backend(E),
}

impl<E: fmt::Display> fmt::Display for StateStoreError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::VersionConflict { expected, actual } => write!(
                f,
                "state store version conflict (expected {expected:?}, actual {actual:?})"
            ),
            Self::Backend(err) => write!(f, "state store backend error: {err}"),
        }
    }
}

/// Storage-agnostic `!Send` 3-method durable state seam for external databases, KV stores,
/// blob stores, or service APIs.
///
/// Placing no `Send` bound allows shard-local Glommio `io_uring` clients (such as a per-core
/// Postgres pool, `glommio-http-client`, or `glommio-object-store`) to implement [`StateStore`]
/// directly with zero cross-thread locks.
pub trait StateStore<Id, State>: 'static {
    /// Backend-specific error type wrapped inside [`StateStoreError::Backend`].
    type Error: fmt::Display + 'static;

    /// Loads the authoritative [`StoredState`] for `id`, or `Ok(None)` if not yet persisted.
    fn load(
        &self,
        id: &Id,
    ) -> impl Future<Output = Result<Option<StoredState<State>>, StateStoreError<Self::Error>>>;

    /// Persists `state` for `id`, validating `expected_version` when optimistic concurrency
    /// is enforced, and returning the newly committed monotonic version number.
    fn save(
        &self,
        id: &Id,
        state: &State,
        expected_version: Option<u64>,
    ) -> impl Future<Output = Result<u64, StateStoreError<Self::Error>>>;

    /// Deletes the entry for `id`, validating `expected_version` when provided.
    fn delete(
        &self,
        id: &Id,
        expected_version: Option<u64>,
    ) -> impl Future<Output = Result<(), StateStoreError<Self::Error>>>;
}

struct InMemoryStateInner<Id, State> {
    entries: BTreeMap<Id, StoredState<State>>,
    loads: u64,
    saves: u64,
    deletes: u64,
}

/// Zero-atomic `#![no_std]` in-memory [`StateStore`] enforcing strict optimistic version CAS.
///
/// Cloning shares the same shard-local backing map via [`Rc`], making it ideal for
/// `SimRuntime` deterministic tests, unit tests, and local prototypes.
pub struct InMemoryStateStore<Id, State> {
    inner: Rc<RefCell<InMemoryStateInner<Id, State>>>,
}

impl<Id, State> Clone for InMemoryStateStore<Id, State> {
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<Id: fmt::Debug, State: fmt::Debug> fmt::Debug for InMemoryStateStore<Id, State> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.borrow();
        f.debug_struct("InMemoryStateStore")
            .field("len", &inner.entries.len())
            .field("loads", &inner.loads)
            .field("saves", &inner.saves)
            .field("deletes", &inner.deletes)
            .finish()
    }
}

impl<Id: Ord, State> Default for InMemoryStateStore<Id, State> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Id: Ord, State> InMemoryStateStore<Id, State> {
    /// Creates an empty [`InMemoryStateStore`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(InMemoryStateInner {
                entries: BTreeMap::new(),
                loads: 0,
                saves: 0,
                deletes: 0,
            })),
        }
    }

    /// Inserts or replaces an entry directly (useful for pre-seeding existing rows or
    /// simulating an out-of-band external writer).
    pub fn seed(&self, id: Id, state: State, version: u64) {
        self.inner
            .borrow_mut()
            .entries
            .insert(id, StoredState::new(state, version));
    }

    /// Reads a cloned snapshot of the currently stored entry for `id`, if present.
    #[must_use]
    pub fn get(&self, id: &Id) -> Option<StoredState<State>>
    where
        State: Clone,
    {
        self.inner.borrow().entries.get(id).cloned()
    }

    /// Returns the number of stored entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.borrow().entries.len()
    }

    /// Returns `true` if no entries are currently stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.borrow().entries.is_empty()
    }

    /// Total number of `load` calls served by this store.
    #[must_use]
    pub fn load_count(&self) -> u64 {
        self.inner.borrow().loads
    }

    /// Total number of successful `save` calls served by this store.
    #[must_use]
    pub fn save_count(&self) -> u64 {
        self.inner.borrow().saves
    }

    /// Total number of successful `delete` calls served by this store.
    #[must_use]
    pub fn delete_count(&self) -> u64 {
        self.inner.borrow().deletes
    }
}

impl<Id, State> StateStore<Id, State> for InMemoryStateStore<Id, State>
where
    Id: Ord + Clone + 'static,
    State: Clone + 'static,
{
    type Error = core::convert::Infallible;

    async fn load(
        &self,
        id: &Id,
    ) -> Result<Option<StoredState<State>>, StateStoreError<Self::Error>> {
        let mut inner = self.inner.borrow_mut();
        inner.loads = inner.loads.saturating_add(1);
        Ok(inner.entries.get(id).cloned())
    }

    async fn save(
        &self,
        id: &Id,
        state: &State,
        expected_version: Option<u64>,
    ) -> Result<u64, StateStoreError<Self::Error>> {
        let mut inner = self.inner.borrow_mut();
        let current = inner.entries.get(id).map(|row| row.version);
        if current != expected_version {
            return Err(StateStoreError::VersionConflict {
                expected: expected_version,
                actual: current,
            });
        }
        let next_version = current.unwrap_or(0).saturating_add(1);
        inner
            .entries
            .insert(id.clone(), StoredState::new(state.clone(), next_version));
        inner.saves = inner.saves.saturating_add(1);
        Ok(next_version)
    }

    async fn delete(
        &self,
        id: &Id,
        expected_version: Option<u64>,
    ) -> Result<(), StateStoreError<Self::Error>> {
        let mut inner = self.inner.borrow_mut();
        let current = inner.entries.get(id).map(|row| row.version);
        if let Some(exp) = expected_version
            && current != Some(exp)
        {
            return Err(StateStoreError::VersionConflict {
                expected: Some(exp),
                actual: current,
            });
        }
        inner.entries.remove(id);
        inner.deletes = inner.deletes.saturating_add(1);
        Ok(())
    }
}

/// Persistence flush timing strategy for [`DurableStateAdapter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushMode {
    /// Persists immediately inside `handle` before running `.then(...)` post-commit hooks.
    WriteThrough,
    /// Applies mutations in RAM immediately and flushes dirty state once per `flush_interval`
    /// (bounded staleness — never starved by steady write bursts), as well as on passivation
    /// and graceful stop.
    WriteBehind {
        /// Maximum delay between the first dirty mutation and its automatic store flush.
        flush_interval: Duration,
    },
}

/// Configuration governing hydration, flushing, and lifecycle durability for [`DurableStateAdapter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableStateConfig {
    /// Whether saves/deletes flush immediately ([`FlushMode::WriteThrough`]) or are coalesced
    /// asynchronously ([`FlushMode::WriteBehind`]).
    pub flush_mode: FlushMode,
    /// Flush dirty write-behind state during graceful stop (`ExitReason::Normal`).
    pub flush_on_stop: bool,
    /// Flush dirty write-behind state during entity passivation (`ExitReason::Passivated`).
    pub flush_on_passivate: bool,
}

impl Default for DurableStateConfig {
    fn default() -> Self {
        Self::write_through()
    }
}

impl DurableStateConfig {
    /// Creates a strict [`FlushMode::WriteThrough`] configuration.
    #[must_use]
    pub const fn write_through() -> Self {
        Self {
            flush_mode: FlushMode::WriteThrough,
            flush_on_stop: true,
            flush_on_passivate: true,
        }
    }

    /// Creates a coalescing [`FlushMode::WriteBehind`] configuration with bounded staleness
    /// `flush_interval` and automatic flush on passivation & graceful stop.
    #[must_use]
    pub fn write_behind(flush_interval: Duration) -> Self {
        let interval = if flush_interval.is_zero() {
            Duration::from_millis(1)
        } else {
            flush_interval
        };
        Self {
            flush_mode: FlushMode::WriteBehind {
                flush_interval: interval,
            },
            flush_on_stop: true,
            flush_on_passivate: true,
        }
    }

    /// Enables or disables automatic flushing of dirty state on graceful stop.
    #[must_use]
    pub const fn with_flush_on_stop(mut self, enabled: bool) -> Self {
        self.flush_on_stop = enabled;
        self
    }

    /// Enables or disables automatic flushing of dirty state on entity passivation.
    #[must_use]
    pub const fn with_flush_on_passivate(mut self, enabled: bool) -> Self {
        self.flush_on_passivate = enabled;
        self
    }
}

/// Resolution policy returned by [`DurableStateActor::on_conflict`] when the backing
/// [`StateStore`] reports [`StateStoreError::VersionConflict`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictAction {
    /// Fail the actor with [`DurableStateError::VersionConflict`] so supervision restarts
    /// and re-hydrates cleanly.
    Fail,
    /// Discard uncommitted local mutations and immediately reload the authoritative state
    /// from the backing [`StateStore`].
    Reload,
    /// Force last-writer-wins by re-saving the actor's current state against `actual` version.
    Overwrite,
}

/// Actor execution error produced by [`DurableStateAdapter`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DurableStateError<E, SE> {
    /// Underlying [`StateStore`] backend error.
    Store(SE),
    /// Unresolved optimistic concurrency version conflict.
    VersionConflict {
        /// Version expected by the actor.
        expected: Option<u64>,
        /// Version reported by the store, if known.
        actual: Option<u64>,
    },
    /// Domain error returned via [`StateEffect::fail`].
    Actor(E),
    /// Stashing a message exceeded `MailboxConfig::stash_capacity`.
    StashFull,
}

impl<E: fmt::Display, SE: fmt::Display> fmt::Display for DurableStateError<E, SE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(err) => write!(f, "state store error: {err}"),
            Self::VersionConflict { expected, actual } => write!(
                f,
                "state store version conflict (expected {expected:?}, actual {actual:?})"
            ),
            Self::Actor(err) => write!(f, "{err}"),
            Self::StashFull => f.write_str("actor stash buffer is full"),
        }
    }
}

/// Execution context passed to [`DurableStateActor`] handlers without leaking the adapter wrapper.
pub struct StateContext<'a, D: DurableStateActor> {
    actor_id: ActorId,
    incarnation: Incarnation,
    entity_id: &'a D::Id,
    version: Option<u64>,
    dirty: bool,
    runtime: &'a RuntimeHandle,
    self_msg_tx: &'a Rc<dyn SelfMsgSender<D::Msg>>,
    self_local: Option<&'a LocalRef<D::Msg>>,
    self_any: Option<&'a Arc<dyn Any + Send + Sync>>,
    timers: Rc<RefCell<TimerRegistry>>,
    trace_context: Option<TraceContext>,
    node_id: NodeId,
    shard_id: ShardId,
    services: &'a ShardServices,
}

impl<D: DurableStateActor> fmt::Debug for StateContext<'_, D>
where
    D::Id: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateContext")
            .field("actor_id", &self.actor_id)
            .field("incarnation", &self.incarnation)
            .field("entity_id", self.entity_id)
            .field("version", &self.version)
            .field("dirty", &self.dirty)
            .field("node_id", &self.node_id)
            .field("shard_id", &self.shard_id)
            .finish()
    }
}

impl<'a, D: DurableStateActor> StateContext<'a, D> {
    fn from_actor_ctx<S>(
        entity_id: &'a D::Id,
        version: Option<u64>,
        dirty: bool,
        ctx: &'a ActorContext<DurableStateAdapter<D, S>>,
    ) -> Self
    where
        S: StateStore<D::Id, D::State>,
    {
        Self {
            actor_id: ctx.id(),
            incarnation: ctx.incarnation(),
            entity_id,
            version,
            dirty,
            runtime: ctx.runtime_handle(),
            self_msg_tx: ctx.self_msg_sender(),
            self_local: ctx.self_local_ref(),
            self_any: ctx.self_any_ref(),
            timers: ctx.timers_handle(),
            trace_context: ctx.trace_context(),
            node_id: ctx.node_id(),
            shard_id: ctx.shard_id(),
            services: ctx.services(),
        }
    }

    /// Unique [`ActorId`] of this durable-state actor.
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.actor_id
    }

    /// Restart incarnation counter (`0` on first start).
    #[inline]
    pub const fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Logical entity identifier managed by this actor.
    #[inline]
    pub const fn entity_id(&self) -> &D::Id {
        self.entity_id
    }

    /// Currently known committed version in the backing [`StateStore`] (`None` if not yet stored).
    #[inline]
    pub const fn version(&self) -> Option<u64> {
        self.version
    }

    /// Returns `true` if uncommitted write-behind mutations are currently pending flush.
    #[inline]
    pub const fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Current runtime clock instant (real time on Glommio, virtual time under `SimRuntime`).
    #[inline]
    pub fn now(&self) -> Instant {
        self.runtime.now()
    }

    /// Returns the W3C [`TraceContext`] associated with the currently executing message.
    #[inline]
    pub const fn trace_context(&self) -> Option<TraceContext> {
        self.trace_context
    }

    /// Cluster [`NodeId`] hosting this shard (`NodeId(0)` for standalone local systems).
    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Local [`ShardId`] executing this actor (`ShardId(0)` for single-shard systems).
    #[inline]
    pub const fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    /// Looks up a shard-local `!Send` service registered on this shard's [`ShardServices`].
    #[inline]
    pub fn service<T: 'static>(&self) -> Option<Rc<T>> {
        self.services.get::<T>()
    }

    /// Returns this actor's shard-local [`LocalRef<D::Msg>`] when backed by a `LocalMailbox`.
    #[inline]
    pub fn self_local_ref(&self) -> Option<&LocalRef<D::Msg>> {
        self.self_local
    }

    /// Type-erased self-handle hook used by runtime extensions (e.g., cross-shard `self_ref()`).
    #[inline]
    pub fn self_any_ref(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
        self.self_any
    }

    /// Returns this actor's cross-shard [`SharedMailboxTx`](crate::mailbox::SharedMailboxTx)
    /// if it is backed by a `SharedMailbox`.
    #[cfg(feature = "std")]
    #[inline]
    pub fn self_shared_tx(&self) -> Option<crate::mailbox::SharedMailboxTx<D::Msg>>
    where
        D::Msg: Send,
    {
        self.self_any_ref()?
            .downcast_ref::<crate::mailbox::SharedMailboxTx<D::Msg>>()
            .cloned()
    }

    /// Spawns a shard-local background task linked to this actor's lifecycle.
    pub fn spawn_linked<F>(&mut self, future: F) -> TimerHandle
    where
        F: Future<Output = ()> + 'static,
    {
        spawn_linked_on(self.runtime, &self.timers, future)
    }

    /// Runs `future` concurrently on this shard and pipes its mapped result back as a message.
    pub fn pipe_to_self<F, T, Map>(&mut self, future: F, map: Map) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> D::Msg + 'static,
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

    /// Runs `future` concurrently on this shard and optionally pipes its mapped result back.
    pub fn pipe_to_self_opt<F, T, Map>(&mut self, future: F, map: Map) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<D::Msg> + 'static,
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

    /// Keyed latest-wins variant of [`Self::pipe_to_self`].
    pub fn pipe_to_self_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: F,
        map: Map,
    ) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> D::Msg + 'static,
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

    /// Keyed latest-wins variant of [`Self::pipe_to_self_opt`].
    pub fn pipe_to_self_keyed_opt<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: F,
        map: Map,
    ) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<D::Msg> + 'static,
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

    /// Schedules a one-shot delayed message to this actor.
    pub fn schedule_once(&mut self, delay: Duration, msg: D::Msg) -> TimerHandle {
        schedule_once_on(self.runtime, self.self_msg_tx, &self.timers, None, delay, msg)
    }

    /// Schedules a keyed one-shot delayed message, replacing any prior timer under `key`.
    pub fn schedule_once_keyed(
        &mut self,
        key: impl Into<String>,
        delay: Duration,
        msg: D::Msg,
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

    /// Schedules a repeating fixed-delay message to this actor.
    pub fn schedule_interval<F>(&mut self, interval: Duration, make_msg: F) -> TimerHandle
    where
        F: FnMut() -> D::Msg + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            interval,
            make_msg,
        )
    }

    /// Schedules a keyed repeating fixed-delay message, replacing any prior timer under `key`.
    pub fn schedule_interval_keyed<F>(
        &mut self,
        key: impl Into<String>,
        interval: Duration,
        make_msg: F,
    ) -> TimerHandle
    where
        F: FnMut() -> D::Msg + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            interval,
            make_msg,
        )
    }

    /// Cancels any keyed timer or keyed piped task registered under `key`.
    pub fn cancel_timer_key(&mut self, key: &str) -> bool {
        cancel_timer_key_on(&self.timers, key)
    }
}

enum StateAction<D: DurableStateActor> {
    None,
    Save { force_flush: bool },
    Delete { force_flush: bool },
    FlushNow,
    Reload,
    Stash(D::Msg),
    Fail(D::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StateLifecycle {
    Continue,
    Stop,
    Passivate,
}

type PostStateHook<D> = Box<dyn FnOnce(&<D as DurableStateActor>::State)>;

/// Declarative persistence and lifecycle effect returned by [`DurableStateActor::handle`].
pub struct StateEffect<D: DurableStateActor> {
    action: StateAction<D>,
    then_cb: Option<PostStateHook<D>>,
    unstash_all: bool,
    lifecycle: StateLifecycle,
}

impl<D: DurableStateActor> fmt::Debug for StateEffect<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateEffect")
            .field("has_then", &self.then_cb.is_some())
            .field("unstash_all", &self.unstash_all)
            .field("lifecycle", &self.lifecycle)
            .finish()
    }
}

impl<D: DurableStateActor> StateEffect<D> {
    /// Performs no persistence write (ideal for read-only queries).
    #[must_use]
    pub fn none() -> Self {
        Self {
            action: StateAction::None,
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Marks the mutated state for persistence according to [`DurableStateConfig::flush_mode`]
    /// (immediate in `WriteThrough`, coalesced in `WriteBehind`).
    #[must_use]
    pub fn save() -> Self {
        Self {
            action: StateAction::Save { force_flush: false },
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Persists the mutated state immediately even when configured for [`FlushMode::WriteBehind`].
    #[must_use]
    pub fn save_and_flush() -> Self {
        Self {
            action: StateAction::Save { force_flush: true },
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Marks the entity entry for deletion according to [`DurableStateConfig::flush_mode`].
    #[must_use]
    pub fn delete() -> Self {
        Self {
            action: StateAction::Delete { force_flush: false },
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Deletes the entity entry immediately even in [`FlushMode::WriteBehind`] mode.
    #[must_use]
    pub fn delete_and_flush() -> Self {
        Self {
            action: StateAction::Delete { force_flush: true },
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Forces an immediate flush of any previously dirty write-behind state.
    #[must_use]
    pub fn flush_now() -> Self {
        Self {
            action: StateAction::FlushNow,
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Discards uncommitted local changes and re-hydrates from the backing [`StateStore`].
    #[must_use]
    pub fn reload() -> Self {
        Self {
            action: StateAction::Reload,
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Stashes `msg` for later FIFO replay via [`Self::unstash_all`].
    #[must_use]
    pub fn stash(msg: D::Msg) -> Self {
        Self {
            action: StateAction::Stash(msg),
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Requests graceful actor termination (flushing dirty state if `flush_on_stop` is enabled).
    #[must_use]
    pub fn stop() -> Self {
        Self {
            action: StateAction::None,
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Stop,
        }
    }

    /// Requests entity passivation (flushing dirty state if `flush_on_passivate` is enabled).
    #[must_use]
    pub fn passivate() -> Self {
        Self {
            action: StateAction::None,
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Passivate,
        }
    }

    /// Fails this actor with domain error `err`, propagating into supervision/restart handling.
    #[must_use]
    pub fn fail(err: D::Error) -> Self {
        Self {
            action: StateAction::Fail(err),
            then_cb: None,
            unstash_all: false,
            lifecycle: StateLifecycle::Continue,
        }
    }

    /// Attaches a post-action callback executed after any immediate persistence flush succeeds.
    #[must_use]
    pub fn then(mut self, f: impl FnOnce(&D::State) + 'static) -> Self {
        self.then_cb = Some(Box::new(f));
        self
    }

    /// Replays all stashed messages in FIFO order after this effect completes.
    #[must_use]
    pub const fn unstash_all(mut self) -> Self {
        self.unstash_all = true;
        self
    }

    /// Stops this actor gracefully after completing the effect.
    #[must_use]
    pub const fn and_stop(mut self) -> Self {
        self.lifecycle = StateLifecycle::Stop;
        self
    }

    /// Passivates this entity after completing the effect.
    #[must_use]
    pub const fn and_passivate(mut self) -> Self {
        self.lifecycle = StateLifecycle::Passivate;
        self
    }
}

/// Non-event-sourced stateful actor trait backed by any [`StateStore<Self::Id, Self::State>`].
///
/// Focuses strictly on business logic over in-memory `State`; hydration, optimistic version
/// checks, write-behind coalescing, and passivation/shutdown flushing are handled transparently
/// by [`DurableStateAdapter`].
pub trait DurableStateActor: Sized + 'static {
    /// Entity identifier type (e.g., `String`, `u64`, `Uuid`).
    type Id: Clone + 'static;
    /// Durable state stored in and hydrated from [`StateStore`].
    type State: 'static;
    /// Inbound command/message protocol type.
    type Msg: 'static;
    /// Domain error type returned via [`StateEffect::fail`].
    type Error: fmt::Display + 'static;

    /// Returns the logical entity identifier for this actor instance.
    fn entity_id(&self) -> Self::Id;

    /// Produces the default initial state when no row/key/blob exists yet in [`StateStore`].
    fn default_state(&self) -> Self::State;

    /// Optional lifecycle hook invoked immediately after initial hydration (or restart reload).
    fn on_hydrated(
        &mut self,
        _state: &mut Self::State,
        _existed_in_store: bool,
        _ctx: &mut StateContext<'_, Self>,
    ) {
    }

    /// Handles one message against the hydrated `state` and returns a declarative [`StateEffect`].
    fn handle(
        &mut self,
        state: &mut Self::State,
        msg: Self::Msg,
        ctx: &mut StateContext<'_, Self>,
    ) -> StateEffect<Self>;

    /// Policy hook invoked when [`StateStore::save`] or [`StateStore::delete`] detects an
    /// optimistic concurrency [`StateStoreError::VersionConflict`].
    ///
    /// Defaults to [`ConflictAction::Fail`].
    fn on_conflict(
        &mut self,
        _state: &mut Self::State,
        _expected: Option<u64>,
        _actual: Option<u64>,
        _ctx: &mut StateContext<'_, Self>,
    ) -> ConflictAction {
        ConflictAction::Fail
    }

    /// Handles external lifecycle signals (`Signal::Down` / `Signal::Exit`).
    fn on_signal(
        &mut self,
        _state: &mut Self::State,
        _signal: Signal,
        _ctx: &mut StateContext<'_, Self>,
    ) -> StateEffect<Self> {
        StateEffect::none()
    }

    /// Optional teardown hook invoked after any configured `on_stop` flush finishes.
    fn on_stop(
        &mut self,
        _state: &Self::State,
        _reason: &ExitReason,
        _ctx: &mut StateContext<'_, Self>,
    ) {
    }
}

/// Bridges a [`DurableStateActor`] onto any [`StateStore`] as a standard [`Actor`].
pub struct DurableStateAdapter<D, S>
where
    D: DurableStateActor,
{
    inner: D,
    entity_id: D::Id,
    store: S,
    config: DurableStateConfig,
    state: D::State,
    version: Option<u64>,
    dirty: bool,
    pending_delete: bool,
    flush_armed: bool,
    flush_epoch: u64,
}

impl<D, S> fmt::Debug for DurableStateAdapter<D, S>
where
    D: DurableStateActor,
    D::Id: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableStateAdapter")
            .field("entity_id", &self.entity_id)
            .field("version", &self.version)
            .field("dirty", &self.dirty)
            .field("pending_delete", &self.pending_delete)
            .field("flush_armed", &self.flush_armed)
            .finish()
    }
}

impl<D, S> DurableStateAdapter<D, S>
where
    D: DurableStateActor,
    S: StateStore<D::Id, D::State>,
{
    /// Wraps `actor` with `store` and `config`.
    pub fn new(actor: D, store: S, config: DurableStateConfig) -> Self {
        let entity_id = actor.entity_id();
        let state = actor.default_state();
        Self {
            inner: actor,
            entity_id,
            store,
            config,
            state,
            version: None,
            dirty: false,
            pending_delete: false,
            flush_armed: false,
            flush_epoch: 0,
        }
    }

    /// Returns the currently committed store version, if present in the backing store.
    #[inline]
    pub const fn version(&self) -> Option<u64> {
        self.version
    }

    /// Returns `true` if uncommitted write-behind mutations are pending flush.
    #[inline]
    pub const fn is_dirty(&self) -> bool {
        self.dirty
    }

    fn cancel_flush_timer(&mut self, ctx: &mut ActorContext<Self>) {
        if self.flush_armed {
            ctx.cancel_timer_key(KEY_WRITE_BEHIND_FLUSH);
            self.flush_armed = false;
            self.flush_epoch = self.flush_epoch.wrapping_add(1);
        }
    }

    fn arm_write_behind_if_needed(&mut self, ctx: &mut ActorContext<Self>) {
        if let FlushMode::WriteBehind { flush_interval } = self.config.flush_mode
            && self.dirty
            && !self.flush_armed
        {
            self.flush_epoch = self.flush_epoch.wrapping_add(1);
            let epoch = self.flush_epoch;
            ctx.schedule_signal_timer_keyed(KEY_WRITE_BEHIND_FLUSH, flush_interval, epoch);
            self.flush_armed = true;
        }
    }

    async fn hydrate(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), DurableStateError<D::Error, S::Error>> {
        self.cancel_flush_timer(ctx);
        self.dirty = false;
        self.pending_delete = false;

        let loaded = self.store.load(&self.entity_id).await.map_err(|err| match err {
            StateStoreError::VersionConflict { expected, actual } => {
                DurableStateError::VersionConflict { expected, actual }
            }
            StateStoreError::Backend(e) => DurableStateError::Store(e),
        })?;

        let existed = match loaded {
            Some(row) => {
                self.state = row.state;
                self.version = Some(row.version);
                true
            }
            None => {
                self.state = self.inner.default_state();
                self.version = None;
                false
            }
        };

        let mut sctx = StateContext::from_actor_ctx(&self.entity_id, self.version, self.dirty, ctx);
        self.inner.on_hydrated(&mut self.state, existed, &mut sctx);
        Ok(())
    }

    async fn flush_dirty(
        &mut self,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), DurableStateError<D::Error, S::Error>> {
        self.cancel_flush_timer(ctx);
        if !self.dirty {
            return Ok(());
        }

        let res = if self.pending_delete {
            self.store
                .delete(&self.entity_id, self.version)
                .await
                .map(|()| None)
        } else {
            self.store
                .save(&self.entity_id, &self.state, self.version)
                .await
                .map(Some)
        };

        match res {
            Ok(new_ver) => {
                self.version = new_ver;
                if self.pending_delete {
                    self.state = self.inner.default_state();
                }
                self.dirty = false;
                self.pending_delete = false;
                Ok(())
            }
            Err(StateStoreError::Backend(e)) => Err(DurableStateError::Store(e)),
            Err(StateStoreError::VersionConflict { expected, actual }) => {
                let action = {
                    let mut sctx = StateContext::from_actor_ctx(
                        &self.entity_id,
                        self.version,
                        self.dirty,
                        ctx,
                    );
                    self.inner
                        .on_conflict(&mut self.state, expected, actual, &mut sctx)
                };
                match action {
                    ConflictAction::Fail => {
                        Err(DurableStateError::VersionConflict { expected, actual })
                    }
                    ConflictAction::Reload => self.hydrate(ctx).await,
                    ConflictAction::Overwrite => {
                        let retry = if self.pending_delete {
                            self.store
                                .delete(&self.entity_id, actual)
                                .await
                                .map(|()| None)
                        } else {
                            self.store
                                .save(&self.entity_id, &self.state, actual)
                                .await
                                .map(Some)
                        };
                        match retry {
                            Ok(new_ver) => {
                                self.version = new_ver;
                                if self.pending_delete {
                                    self.state = self.inner.default_state();
                                }
                                self.dirty = false;
                                self.pending_delete = false;
                                Ok(())
                            }
                            Err(StateStoreError::VersionConflict { expected, actual }) => {
                                Err(DurableStateError::VersionConflict { expected, actual })
                            }
                            Err(StateStoreError::Backend(e)) => Err(DurableStateError::Store(e)),
                        }
                    }
                }
            }
        }
    }

    async fn apply_effect(
        &mut self,
        effect: StateEffect<D>,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), DurableStateError<D::Error, S::Error>> {
        let StateEffect {
            action,
            then_cb,
            unstash_all,
            lifecycle,
        } = effect;

        match action {
            StateAction::None => {}
            StateAction::Save { force_flush } => {
                self.dirty = true;
                self.pending_delete = false;
                let immediate =
                    force_flush || matches!(self.config.flush_mode, FlushMode::WriteThrough);
                if immediate {
                    self.flush_dirty(ctx).await?;
                } else {
                    self.arm_write_behind_if_needed(ctx);
                }
            }
            StateAction::Delete { force_flush } => {
                self.dirty = true;
                self.pending_delete = true;
                let immediate =
                    force_flush || matches!(self.config.flush_mode, FlushMode::WriteThrough);
                if immediate {
                    self.flush_dirty(ctx).await?;
                } else {
                    self.arm_write_behind_if_needed(ctx);
                }
            }
            StateAction::FlushNow => {
                self.flush_dirty(ctx).await?;
            }
            StateAction::Reload => {
                self.hydrate(ctx).await?;
            }
            StateAction::Stash(msg) => {
                if ctx.stash(msg).is_err() {
                    return Err(DurableStateError::StashFull);
                }
            }
            StateAction::Fail(err) => {
                return Err(DurableStateError::Actor(err));
            }
        }

        if let Some(cb) = then_cb {
            cb(&self.state);
        }

        if unstash_all {
            ctx.unstash_all();
        }

        match lifecycle {
            StateLifecycle::Continue => {}
            StateLifecycle::Stop => ctx.stop(),
            StateLifecycle::Passivate => ctx.passivate(),
        }

        Ok(())
    }
}

impl<D, S> Actor for DurableStateAdapter<D, S>
where
    D: DurableStateActor,
    S: StateStore<D::Id, D::State>,
{
    type Msg = D::Msg;
    type Error = DurableStateError<D::Error, S::Error>;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
        self.hydrate(ctx).await
    }

    async fn on_restart(
        &mut self,
        _reason: &ExitReason,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        self.hydrate(ctx).await
    }

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        let effect = {
            let mut sctx =
                StateContext::from_actor_ctx(&self.entity_id, self.version, self.dirty, ctx);
            self.inner.handle(&mut self.state, msg, &mut sctx)
        };
        self.apply_effect(effect, ctx).await
    }

    async fn on_signal(
        &mut self,
        signal: Signal,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        if let Signal::Timer(epoch) = signal {
            if self.flush_armed && epoch == self.flush_epoch {
                self.flush_armed = false;
                self.flush_dirty(ctx).await?;
            }
            return Ok(());
        }
        let effect = {
            let mut sctx =
                StateContext::from_actor_ctx(&self.entity_id, self.version, self.dirty, ctx);
            self.inner.on_signal(&mut self.state, signal, &mut sctx)
        };
        self.apply_effect(effect, ctx).await
    }

    async fn on_stop(&mut self, reason: &ExitReason, ctx: &mut ActorContext<Self>) {
        self.cancel_flush_timer(ctx);
        let should_flush = match reason {
            ExitReason::Normal => self.config.flush_on_stop && self.dirty,
            ExitReason::Passivated => self.config.flush_on_passivate && self.dirty,
            ExitReason::Killed
            | ExitReason::Failed(_)
            | ExitReason::Panicked(_)
            | ExitReason::LinkedExit { .. }
            | ExitReason::RestartLimitExceeded { .. }
            | ExitReason::NodeDown { .. } => false,
        };
        if should_flush {
            let _ = self.flush_dirty(ctx).await;
        }
        let mut sctx = StateContext::from_actor_ctx(&self.entity_id, self.version, self.dirty, ctx);
        self.inner.on_stop(&self.state, reason, &mut sctx);
    }
}
