//! Event-sourcing and snapshot persistence primitives (`#![no_std]` + `alloc`).
//!
//! Separates strongly-typed domain command/event actors ([`PersistentActor`])
//! from pluggable storage backends ([`EventJournal`], [`SnapshotStore`]) and
//! serialization ([`Codec`]). Wrapping any [`PersistentActor`] in
//! [`PersistentActorAdapter`] produces a standard [`Actor`] that plugs straight
//! into `LocalActorSystem`, `SupervisorActor`, and `ShardRegion`.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    format,
    rc::Rc,
    string::String,
    sync::Arc,
    vec,
    vec::Vec,
};
use core::{any::Any, cell::RefCell, fmt, future::Future, time::Duration};

use crate::{
    actor::{
        Actor, ActorContext, ShardServices, cancel_timer_key_on, pipe_to_self_opt_on,
        schedule_interval_on, schedule_once_on, spawn_linked_on,
    },
    error::ExitReason,
    id::{ActorId, Incarnation, NodeId, ShardId},
    mailbox::SelfMsgSender,
    projection::{ProjectionOffset, TaggedEventEnvelope, TaggedEventStream},
    refs::LocalRef,
    runtime::{ActorRuntime, Instant, RuntimeHandle},
    timer::{TimerHandle, TimerRegistry},
    trace::TraceContext,
    wal_format::WalFormatError,
};

/// Maximum UTF-8 byte length of a [`PersistenceId`] (`u16::MAX`).
pub const MAX_PERSISTENCE_ID_BYTES: usize = u16::MAX as usize;

/// Validated, non-empty logical identity for a persistent entity (e.g. `"wallet:42"`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistenceId(String);

impl PersistenceId {
    /// Validates and constructs a [`PersistenceId`].
    ///
    /// Returns `Err` if `id` is empty or exceeds [`MAX_PERSISTENCE_ID_BYTES`].
    pub fn try_new(id: impl Into<String>) -> Result<Self, PersistenceIdError> {
        let s = id.into();
        if s.is_empty() {
            return Err(PersistenceIdError::Empty);
        }
        if s.len() > MAX_PERSISTENCE_ID_BYTES {
            return Err(PersistenceIdError::TooLong {
                len: s.len(),
                max: MAX_PERSISTENCE_ID_BYTES,
            });
        }
        Ok(Self(s))
    }

    /// Constructs a [`PersistenceId`], panicking if empty or longer than `u16::MAX` bytes.
    pub fn new(id: impl Into<String>) -> Self {
        Self::try_new(id).expect("valid PersistenceId")
    }

    /// Formats a composite entity persistence ID as `"{entity_type}:{entity_id}"`.
    pub fn of(entity_type: &str, entity_id: impl fmt::Display) -> Self {
        Self::new(format!("{entity_type}:{entity_id}"))
    }

    /// Returns the underlying UTF-8 identifier string.
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PersistenceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validation errors returned by [`PersistenceId::try_new`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistenceIdError {
    /// Persistence ID cannot be empty.
    Empty,
    /// Persistence ID exceeded `u16::MAX` bytes.
    TooLong {
        /// Provided UTF-8 byte length.
        len: usize,
        /// Maximum supported byte length.
        max: usize,
    },
}

impl fmt::Display for PersistenceIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("persistence id cannot be empty"),
            Self::TooLong { len, max } => {
                write!(f, "persistence id length {len} exceeds maximum {max}")
            }
        }
    }
}

/// Errors returned by a [`Codec`] implementation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodecError(pub String);

impl CodecError {
    /// Creates a new codec error with a diagnostic message.
    pub fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Zero-dependency byte serialization boundary for persisted events and snapshots.
///
/// Users can implement this for `postcard`, `bincode`, `rkyv`, `prost`, `serde_json`,
/// or compact hand-written binary encodings without forcing dependencies on the core crate.
pub trait Codec<T> {
    /// Appends the encoded bytes of `value` into `out`.
    fn encode(&self, value: &T, out: &mut Vec<u8>) -> Result<(), CodecError>;

    /// Decodes a value of type `T` from `bytes`.
    fn decode(&self, bytes: &[u8]) -> Result<T, CodecError>;
}

/// Passthrough [`Codec`] for raw `Vec<u8>` payloads.
#[derive(Clone, Copy, Debug, Default)]
pub struct RawBytesCodec;

impl Codec<Vec<u8>> for RawBytesCodec {
    fn encode(&self, value: &Vec<u8>, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(value);
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(bytes.to_vec())
    }
}

/// Errors returned by [`EventJournal`] and [`SnapshotStore`] implementations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalError {
    /// Optimistic concurrency sequence check failed on append.
    SequenceConflict {
        /// Entity whose sequence conflicted.
        persistence_id: PersistenceId,
        /// Sequence number expected by the caller.
        expected: u64,
        /// Actual highest sequence number in the journal.
        actual: u64,
    },
    /// Journal or snapshot bytes were corrupt or sequence numbers were non-contiguous.
    CorruptData(String),
    /// Event or snapshot serialization/deserialization failed.
    Codec(CodecError),
    /// Underlying I/O or backend storage failure.
    Io(String),
    /// Journal backend has been closed and no longer accepts writes.
    Closed,
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SequenceConflict {
                persistence_id,
                expected,
                actual,
            } => write!(
                f,
                "sequence conflict for `{persistence_id}`: expected {expected}, actual {actual}"
            ),
            Self::CorruptData(msg) => write!(f, "corrupt persistence data: {msg}"),
            Self::Codec(err) => write!(f, "persistence codec error: {err}"),
            Self::Io(msg) => write!(f, "persistence I/O error: {msg}"),
            Self::Closed => f.write_str("persistence journal is closed"),
        }
    }
}

impl From<CodecError> for JournalError {
    fn from(err: CodecError) -> Self {
        Self::Codec(err)
    }
}

impl From<WalFormatError> for JournalError {
    fn from(err: WalFormatError) -> Self {
        Self::CorruptData(format!("{err}"))
    }
}

/// One persisted event record stored in an [`EventJournal`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventEnvelope<E> {
    /// Logical entity identifier.
    pub persistence_id: PersistenceId,
    /// Monotonic 1-based sequence number within this entity's stream.
    pub seq_nr: u64,
    /// Persistence timestamp in nanoseconds.
    pub timestamp_ns: u64,
    /// Domain event payload.
    pub event: E,
}

/// Point-in-time state snapshot stored in a [`SnapshotStore`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotRecord<S> {
    /// Logical entity identifier.
    pub persistence_id: PersistenceId,
    /// Highest event sequence number reflected in `state`.
    pub seq_nr: u64,
    /// Snapshot timestamp in nanoseconds.
    pub timestamp_ns: u64,
    /// Domain state snapshot.
    pub state: S,
}

/// Pluggable async event journal storing append-only entity event streams.
pub trait EventJournal<E>: 'static {
    /// Loads all persisted events for `id` with `seq_nr >= from_seq_nr` in strict ascending order.
    fn load_events(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> impl Future<Output = Result<Vec<EventEnvelope<E>>, JournalError>>;

    /// Atomically appends `events` for `id`, verifying the journal's current highest
    /// sequence number equals `expected_seq_nr`, and returns the new highest sequence number.
    fn append_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
    ) -> impl Future<Output = Result<u64, JournalError>>;

    /// Atomically appends `events` with per-event `tags` for sequential `eventsByTag` projections.
    ///
    /// Defaults to delegating to [`Self::append_events`] (ignoring tags) for custom journals
    /// that do not implement event tagging.
    fn append_tagged_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
        _tags: &[Vec<String>],
    ) -> impl Future<Output = Result<u64, JournalError>> {
        self.append_events(id, expected_seq_nr, events)
    }

    /// Hints that events up to and including `to_seq_nr` for `id` are superseded by a
    /// snapshot and may be reclaimed during compaction.
    fn delete_events_to(
        &self,
        _id: &PersistenceId,
        _to_seq_nr: u64,
    ) -> impl Future<Output = Result<(), JournalError>> {
        async { Ok(()) }
    }
}

/// Pluggable async snapshot store accelerating entity recovery.
pub trait SnapshotStore<S>: 'static {
    /// Loads the newest snapshot for `id`, or `Ok(None)` if none exists.
    fn load_latest(
        &self,
        id: &PersistenceId,
    ) -> impl Future<Output = Result<Option<SnapshotRecord<S>>, JournalError>>;

    /// Persists a snapshot of `state` at `seq_nr` for `id`.
    fn save_snapshot(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        state: &S,
    ) -> impl Future<Output = Result<(), JournalError>>;
}

/// Zero-overhead no-op [`SnapshotStore`] for actors that rely solely on event replay.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopSnapshotStore;

impl<S: 'static> SnapshotStore<S> for NoopSnapshotStore {
    async fn load_latest(
        &self,
        _id: &PersistenceId,
    ) -> Result<Option<SnapshotRecord<S>>, JournalError> {
        Ok(None)
    }

    async fn save_snapshot(
        &self,
        _id: &PersistenceId,
        _seq_nr: u64,
        _state: &S,
    ) -> Result<(), JournalError> {
        Ok(())
    }
}

/// Snapshot and retention tuning for [`PersistentActorAdapter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistenceConfig {
    /// Automatically take a snapshot every `N` newly persisted events (`None` disables periodic snapshots).
    pub snapshot_every: Option<u64>,
    /// Automatically save a snapshot if dirty when the actor receives `Passivate`.
    pub snapshot_on_passivate: bool,
    /// Automatically call [`EventJournal::delete_events_to`] after saving a snapshot.
    pub delete_events_on_snapshot: bool,
}

impl Default for PersistenceConfig {
    fn default() -> Self {
        Self {
            snapshot_every: Some(100),
            snapshot_on_passivate: true,
            delete_events_on_snapshot: false,
        }
    }
}

impl PersistenceConfig {
    /// Configures periodic snapshot cadence (every `n` events).
    pub const fn with_snapshot_every(mut self, n: Option<u64>) -> Self {
        self.snapshot_every = n;
        self
    }

    /// Configures whether a dirty actor snapshots before idle passivation.
    pub const fn with_snapshot_on_passivate(mut self, enabled: bool) -> Self {
        self.snapshot_on_passivate = enabled;
        self
    }

    /// Configures whether older events are marked eligible for deletion after each snapshot.
    pub const fn with_delete_events_on_snapshot(mut self, enabled: bool) -> Self {
        self.delete_events_on_snapshot = enabled;
        self
    }
}

/// Execution context passed to [`PersistentActor::handle_command`] and
/// [`PersistentActor::on_recovery_complete`], decoupled from the underlying journal
/// and snapshot backend types.
pub struct PersistContext<'a, P: PersistentActor> {
    persistence_id: &'a PersistenceId,
    last_seq_nr: u64,
    id: ActorId,
    incarnation: Incarnation,
    stash_len: usize,
    self_local: Option<&'a LocalRef<P::Command>>,
    self_any_ref: Option<&'a Arc<dyn Any + Send + Sync>>,
    self_msg_tx: &'a Rc<dyn SelfMsgSender<P::Command>>,
    runtime: &'a RuntimeHandle,
    services: &'a ShardServices,
    timers: Rc<RefCell<TimerRegistry>>,
    trace_context: Option<TraceContext>,
}

impl<P: PersistentActor> fmt::Debug for PersistContext<'_, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PersistContext")
            .field("persistence_id", &self.persistence_id)
            .field("last_seq_nr", &self.last_seq_nr)
            .field("id", &self.id)
            .field("incarnation", &self.incarnation)
            .field("stash_len", &self.stash_len)
            .finish()
    }
}

impl<'a, P: PersistentActor> PersistContext<'a, P> {
    fn from_actor_ctx<J, S>(
        persistence_id: &'a PersistenceId,
        last_seq_nr: u64,
        ctx: &'a ActorContext<PersistentActorAdapter<P, J, S>>,
    ) -> Self
    where
        J: EventJournal<P::Event>,
        S: SnapshotStore<P::State>,
    {
        Self {
            persistence_id,
            last_seq_nr,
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

    /// Returns the active W3C [`TraceContext`] attached to the command being handled, if any.
    #[inline]
    pub const fn trace_context(&self) -> Option<TraceContext> {
        self.trace_context
    }

    /// Returns this entity's durable [`PersistenceId`].
    #[inline]
    pub const fn persistence_id(&self) -> &PersistenceId {
        self.persistence_id
    }

    /// Returns the entity's highest committed sequence number (`0` before any events).
    #[inline]
    pub const fn last_seq_nr(&self) -> u64 {
        self.last_seq_nr
    }

    /// Returns this actor's persistent logical [`ActorId`].
    #[inline]
    pub const fn id(&self) -> ActorId {
        self.id
    }

    /// Returns the cluster [`NodeId`] hosting this persistent actor.
    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.id.node()
    }

    /// Returns the [`ShardId`] hosting this persistent actor.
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

    /// Returns the number of commands currently buffered in this actor's stash.
    #[inline]
    pub const fn stash_len(&self) -> usize {
        self.stash_len
    }

    /// Returns this actor's [`LocalRef`] if backed by a local mailbox.
    #[inline]
    pub const fn self_local_ref(&self) -> Option<&LocalRef<P::Command>> {
        self.self_local
    }

    /// Returns the opaque type-erased cross-core self handle if backed by a cross-shard mailbox.
    #[inline]
    pub const fn self_any_ref(&self) -> Option<&Arc<dyn Any + Send + Sync>> {
        self.self_any_ref
    }

    /// Returns this actor's cross-shard [`SharedMailboxTx`](crate::mailbox::SharedMailboxTx)
    /// if it is backed by a `SharedMailbox`.
    #[cfg(feature = "std")]
    #[inline]
    pub fn self_shared_tx(&self) -> Option<crate::mailbox::SharedMailboxTx<P::Command>>
    where
        P::Command: Send,
    {
        self.self_any_ref()?
            .downcast_ref::<crate::mailbox::SharedMailboxTx<P::Command>>()
            .cloned()
    }

    /// Spawns a linked background future automatically cancelled on actor stop or restart.
    pub fn spawn_linked<F>(&mut self, future: F) -> TimerHandle
    where
        F: Future<Output = ()> + 'static,
    {
        spawn_linked_on(self.runtime, &self.timers, future)
    }

    /// Runs `future` concurrently and pipes its mapped result back as a command to self.
    pub fn pipe_to_self<F, T, Map>(&mut self, future: F, map: Map) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> P::Command + 'static,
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

    /// Runs `future` concurrently and pipes `Some(cmd)` back to self.
    pub fn pipe_to_self_opt<F, T, Map>(&mut self, future: F, map: Map) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<P::Command> + 'static,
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
    pub fn pipe_to_self_keyed<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: F,
        map: Map,
    ) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> P::Command + 'static,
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
    pub fn pipe_to_self_keyed_opt<F, T, Map>(
        &mut self,
        key: impl Into<String>,
        future: F,
        map: Map,
    ) -> TimerHandle
    where
        F: Future<Output = T> + 'static,
        Map: FnOnce(T) -> Option<P::Command> + 'static,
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

    /// Schedules a single delayed command delivered to self after `delay`.
    pub fn schedule_once(&mut self, delay: Duration, cmd: P::Command) -> TimerHandle {
        schedule_once_on(self.runtime, self.self_msg_tx, &self.timers, None, delay, cmd)
    }

    /// Schedules a keyed single delayed command, cancelling any previous timer under `key`.
    pub fn schedule_once_keyed(
        &mut self,
        key: impl Into<String>,
        delay: Duration,
        cmd: P::Command,
    ) -> TimerHandle {
        schedule_once_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            delay,
            cmd,
        )
    }

    /// Schedules a repeating fixed-delay command delivered to self every `interval`.
    pub fn schedule_interval<F>(&mut self, interval: Duration, make_cmd: F) -> TimerHandle
    where
        F: FnMut() -> P::Command + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            None,
            interval,
            make_cmd,
        )
    }

    /// Schedules a keyed repeating command, cancelling any previous timer under `key`.
    pub fn schedule_interval_keyed<F>(
        &mut self,
        key: impl Into<String>,
        interval: Duration,
        make_cmd: F,
    ) -> TimerHandle
    where
        F: FnMut() -> P::Command + 'static,
    {
        schedule_interval_on(
            self.runtime,
            self.self_msg_tx,
            &self.timers,
            Some(key.into()),
            interval,
            make_cmd,
        )
    }

    /// Cancels the keyed timer or keyed piped task under `key`.
    pub fn cancel_timer_key(&mut self, key: &str) -> bool {
        cancel_timer_key_on(&self.timers, key)
    }

    /// Returns `true` if a keyed timer or keyed piped task under `key` is currently active.
    #[inline]
    pub fn is_timer_key_active(&self, key: &str) -> bool {
        self.timers.borrow().is_key_active(key)
    }

    /// Returns the number of currently active timers and piped tasks owned by this actor.
    #[inline]
    pub fn active_timer_count(&self) -> usize {
        self.timers.borrow().active_count()
    }
}

/// Strongly-typed event-sourced actor separating command validation from deterministic state folding.
///
/// Wrap in [`PersistentActorAdapter`] to run inside any `LocalActorSystem`, `SupervisorActor`,
/// or `ShardRegion`.
pub trait PersistentActor: Sized + 'static {
    /// Incoming command protocol (`Actor::Msg`).
    type Command: 'static;
    /// Immutable domain event persisted to the journal.
    type Event: 'static;
    /// In-memory aggregate state rebuilt from snapshot + event replay.
    type State: 'static;
    /// Domain failure error type.
    type Error: fmt::Display + 'static;

    /// Returns the durable [`PersistenceId`] identifying this entity's stream.
    fn persistence_id(&self) -> PersistenceId;

    /// Constructs the empty initial state used before any snapshot or events exist.
    fn initial_state(&self) -> Self::State;

    /// Validates `cmd` against the current `state` and returns a [`PersistEffect`] describing
    /// what events to persist and what post-commit actions to perform.
    ///
    /// Replies should be sent inside [`PersistEffect::then`] so callers only observe success
    /// after events have been durably committed and folded into `state`.
    fn handle_command(
        &mut self,
        state: &Self::State,
        cmd: Self::Command,
        ctx: &mut PersistContext<'_, Self>,
    ) -> PersistEffect<Self>;

    /// Deterministically folds one persisted `event` into `state`.
    ///
    /// Used identically during live command processing (after durable append) and during
    /// startup / restart / reactivation recovery.
    fn apply_event(&self, state: &mut Self::State, event: &Self::Event);

    /// Optional hook returning zero or more UTF-8 tags persisted alongside `event` for
    /// sequential CQRS projections (`eventsByTag`).
    ///
    /// Defaults to empty (untagged WAL event frame with zero overhead).
    fn tags_for_event(&self, _event: &Self::Event) -> Vec<String> {
        Vec::new()
    }

    /// Optional hook called once recovery completes (after snapshot load and event replay).
    fn on_recovery_complete(
        &mut self,
        _state: &Self::State,
        _ctx: &mut PersistContext<'_, Self>,
    ) {
    }
}

enum EffectAction<P: PersistentActor> {
    None,
    Persist(Vec<P::Event>),
    Stash(P::Command),
    Fail(P::Error),
}

enum PostLifecycle {
    Continue,
    Stop,
    Passivate,
}

type PostCommitHook<S> = Box<dyn FnOnce(&S)>;

/// Declarative outcome returned by [`PersistentActor::handle_command`].
pub struct PersistEffect<P: PersistentActor> {
    action: EffectAction<P>,
    then_cb: Option<PostCommitHook<P::State>>,
    unstash_all: bool,
    force_snapshot: bool,
    lifecycle: PostLifecycle,
}

impl<P: PersistentActor> fmt::Debug for PersistEffect<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.action {
            EffectAction::None => "None",
            EffectAction::Persist(evs) => {
                return f
                    .debug_struct("PersistEffect")
                    .field("action", &"Persist")
                    .field("event_count", &evs.len())
                    .field("has_then", &self.then_cb.is_some())
                    .field("unstash_all", &self.unstash_all)
                    .field("force_snapshot", &self.force_snapshot)
                    .finish();
            }
            EffectAction::Stash(_) => "Stash",
            EffectAction::Fail(_) => "Fail",
        };
        f.debug_struct("PersistEffect")
            .field("action", &kind)
            .field("has_then", &self.then_cb.is_some())
            .field("unstash_all", &self.unstash_all)
            .field("force_snapshot", &self.force_snapshot)
            .finish()
    }
}

impl<P: PersistentActor> PersistEffect<P> {
    /// Performs no persistence write (ideal for read-only queries or rejected commands).
    #[inline]
    pub fn none() -> Self {
        Self {
            action: EffectAction::None,
            then_cb: None,
            unstash_all: false,
            force_snapshot: false,
            lifecycle: PostLifecycle::Continue,
        }
    }

    /// Durably persists a single domain `event` and folds it into state.
    #[inline]
    pub fn persist(event: P::Event) -> Self {
        Self::persist_all(vec![event])
    }

    /// Atomically persists a batch of domain `events` and folds them into state in order.
    #[inline]
    pub fn persist_all(events: Vec<P::Event>) -> Self {
        Self {
            action: EffectAction::Persist(events),
            then_cb: None,
            unstash_all: false,
            force_snapshot: false,
            lifecycle: PostLifecycle::Continue,
        }
    }

    /// Defers `cmd` onto the actor's [`StashBuffer`](crate::StashBuffer) for later FIFO replay.
    #[inline]
    pub fn stash(cmd: P::Command) -> Self {
        Self {
            action: EffectAction::Stash(cmd),
            then_cb: None,
            unstash_all: false,
            force_snapshot: false,
            lifecycle: PostLifecycle::Continue,
        }
    }

    /// Stops the actor gracefully after this command.
    #[inline]
    pub fn stop() -> Self {
        Self::none().and_stop()
    }

    /// Triggers idle passivation after this command.
    #[inline]
    pub fn passivate() -> Self {
        Self::none().and_passivate()
    }

    /// Fails the actor with a domain error `err` (handing control to supervision).
    #[inline]
    pub fn fail(err: P::Error) -> Self {
        Self {
            action: EffectAction::Fail(err),
            then_cb: None,
            unstash_all: false,
            force_snapshot: false,
            lifecycle: PostLifecycle::Continue,
        }
    }

    /// Registers a post-commit callback invoked with the updated `&P::State` only after
    /// persistence succeeds (or immediately for [`Self::none`]).
    ///
    /// If persistence fails, this callback is dropped without running—automatically closing
    /// any captured reply tokens so callers never hang.
    #[inline]
    pub fn then(mut self, callback: impl FnOnce(&P::State) + 'static) -> Self {
        self.then_cb = Some(Box::new(callback));
        self
    }

    /// Replays all stashed commands in strict FIFO order after this effect completes.
    #[inline]
    pub const fn and_unstash_all(mut self) -> Self {
        self.unstash_all = true;
        self
    }

    /// Immediately saves a snapshot after committing events.
    #[inline]
    pub const fn and_snapshot(mut self) -> Self {
        self.force_snapshot = true;
        self
    }

    /// Stops the actor gracefully after this effect completes.
    #[inline]
    pub const fn and_stop(mut self) -> Self {
        self.lifecycle = PostLifecycle::Stop;
        self
    }

    /// Requests passivation after this effect completes.
    #[inline]
    pub const fn and_passivate(mut self) -> Self {
        self.lifecycle = PostLifecycle::Passivate;
        self
    }
}

/// Failure error surfaced by [`PersistentActorAdapter`] to its supervisor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PersistActorError<E> {
    /// Underlying journal or snapshot store error.
    Journal(JournalError),
    /// Domain actor error returned via [`PersistEffect::fail`].
    Actor(E),
    /// Stashing a command exceeded `MailboxConfig::stash_capacity`.
    StashFull,
}

impl<E: fmt::Display> fmt::Display for PersistActorError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Journal(err) => write!(f, "journal error: {err}"),
            Self::Actor(err) => write!(f, "{err}"),
            Self::StashFull => f.write_str("actor stash buffer is full"),
        }
    }
}

/// Bridges a [`PersistentActor`] onto any [`EventJournal`] and [`SnapshotStore`] as a standard [`Actor`].
pub struct PersistentActorAdapter<P, J, S = NoopSnapshotStore>
where
    P: PersistentActor,
{
    inner: P,
    persistence_id: PersistenceId,
    journal: J,
    snapshots: S,
    config: PersistenceConfig,
    state: P::State,
    last_seq_nr: u64,
    events_since_snapshot: u64,
}

impl<P, J, S> fmt::Debug for PersistentActorAdapter<P, J, S>
where
    P: PersistentActor,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PersistentActorAdapter")
            .field("persistence_id", &self.persistence_id)
            .field("last_seq_nr", &self.last_seq_nr)
            .field("events_since_snapshot", &self.events_since_snapshot)
            .finish()
    }
}

impl<P, J> PersistentActorAdapter<P, J, NoopSnapshotStore>
where
    P: PersistentActor,
    J: EventJournal<P::Event>,
{
    /// Wraps `actor` with `journal` and no snapshot store.
    pub fn without_snapshots(actor: P, journal: J, config: PersistenceConfig) -> Self {
        Self::new(actor, journal, NoopSnapshotStore, config)
    }
}

impl<P, J, S> PersistentActorAdapter<P, J, S>
where
    P: PersistentActor,
    J: EventJournal<P::Event>,
    S: SnapshotStore<P::State>,
{
    /// Wraps `actor` with `journal`, `snapshots`, and `config`.
    pub fn new(actor: P, journal: J, snapshots: S, config: PersistenceConfig) -> Self {
        let persistence_id = actor.persistence_id();
        let state = actor.initial_state();
        Self {
            inner: actor,
            persistence_id,
            journal,
            snapshots,
            config,
            state,
            last_seq_nr: 0,
            events_since_snapshot: 0,
        }
    }

    /// Returns the entity's current highest committed sequence number.
    #[inline]
    pub const fn last_seq_nr(&self) -> u64 {
        self.last_seq_nr
    }

    async fn recover(
        &mut self,
        ctx: &ActorContext<Self>,
    ) -> Result<(), PersistActorError<P::Error>> {
        self.state = self.inner.initial_state();
        self.last_seq_nr = 0;
        self.events_since_snapshot = 0;

        if let Some(snap) = self
            .snapshots
            .load_latest(&self.persistence_id)
            .await
            .map_err(PersistActorError::Journal)?
        {
            self.state = snap.state;
            self.last_seq_nr = snap.seq_nr;
        }

        let from_seq = self.last_seq_nr.saturating_add(1);
        let events = self
            .journal
            .load_events(&self.persistence_id, from_seq)
            .await
            .map_err(PersistActorError::Journal)?;

        for env in events {
            let expected = self.last_seq_nr.saturating_add(1);
            if env.seq_nr != expected {
                return Err(PersistActorError::Journal(JournalError::CorruptData(
                    format!(
                        "non-contiguous sequence for `{}`: expected {expected}, found {}",
                        self.persistence_id, env.seq_nr
                    ),
                )));
            }
            self.inner.apply_event(&mut self.state, &env.event);
            self.last_seq_nr = env.seq_nr;
            self.events_since_snapshot = self.events_since_snapshot.saturating_add(1);
        }

        let mut pctx = PersistContext::from_actor_ctx(&self.persistence_id, self.last_seq_nr, ctx);
        self.inner.on_recovery_complete(&self.state, &mut pctx);
        Ok(())
    }

    async fn save_snapshot_now(&mut self) -> Result<(), JournalError> {
        self.snapshots
            .save_snapshot(&self.persistence_id, self.last_seq_nr, &self.state)
            .await?;
        self.events_since_snapshot = 0;
        if self.config.delete_events_on_snapshot && self.last_seq_nr > 0 {
            self.journal
                .delete_events_to(&self.persistence_id, self.last_seq_nr)
                .await?;
        }
        Ok(())
    }
}

impl<P, J, S> Actor for PersistentActorAdapter<P, J, S>
where
    P: PersistentActor,
    J: EventJournal<P::Event>,
    S: SnapshotStore<P::State>,
{
    type Msg = P::Command;
    type Error = PersistActorError<P::Error>;

    async fn on_start(&mut self, ctx: &mut ActorContext<Self>) -> Result<(), Self::Error> {
        self.recover(ctx).await
    }

    async fn on_restart(
        &mut self,
        _reason: &ExitReason,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        self.recover(ctx).await
    }

    async fn handle(
        &mut self,
        msg: Self::Msg,
        ctx: &mut ActorContext<Self>,
    ) -> Result<(), Self::Error> {
        let effect = {
            let mut pctx =
                PersistContext::from_actor_ctx(&self.persistence_id, self.last_seq_nr, ctx);
            self.inner.handle_command(&self.state, msg, &mut pctx)
        };
        let PersistEffect {
            action,
            then_cb,
            unstash_all,
            force_snapshot,
            lifecycle,
        } = effect;

        match action {
            EffectAction::None => {
                if let Some(cb) = then_cb {
                    cb(&self.state);
                }
            }
            EffectAction::Persist(events) => {
                if !events.is_empty() {
                    let tags_per_event: Vec<Vec<String>> = events
                        .iter()
                        .map(|ev| self.inner.tags_for_event(ev))
                        .collect();
                    let has_tags = tags_per_event.iter().any(|t| !t.is_empty());
                    let new_seq = if has_tags {
                        self.journal
                            .append_tagged_events(
                                &self.persistence_id,
                                self.last_seq_nr,
                                &events,
                                &tags_per_event,
                            )
                            .await
                            .map_err(PersistActorError::Journal)?
                    } else {
                        self.journal
                            .append_events(&self.persistence_id, self.last_seq_nr, &events)
                            .await
                            .map_err(PersistActorError::Journal)?
                    };
                    for ev in &events {
                        self.inner.apply_event(&mut self.state, ev);
                    }
                    self.last_seq_nr = new_seq;
                    self.events_since_snapshot = self
                        .events_since_snapshot
                        .saturating_add(events.len() as u64);
                }
                if let Some(cb) = then_cb {
                    cb(&self.state);
                }
                let periodic_due = self
                    .config
                    .snapshot_every
                    .is_some_and(|n| n > 0 && self.events_since_snapshot >= n);
                if force_snapshot || periodic_due {
                    self.save_snapshot_now()
                        .await
                        .map_err(PersistActorError::Journal)?;
                }
            }
            EffectAction::Stash(cmd) => {
                ctx.stash(cmd).map_err(|_| PersistActorError::StashFull)?;
            }
            EffectAction::Fail(err) => {
                return Err(PersistActorError::Actor(err));
            }
        }

        if unstash_all {
            ctx.unstash_all();
        }
        match lifecycle {
            PostLifecycle::Continue => {}
            PostLifecycle::Stop => ctx.stop(),
            PostLifecycle::Passivate => ctx.passivate(),
        }
        Ok(())
    }

    async fn on_stop(&mut self, reason: &ExitReason, _ctx: &mut ActorContext<Self>) {
        if *reason == ExitReason::Passivated
            && self.config.snapshot_on_passivate
            && self.events_since_snapshot > 0
        {
            let _ = self.save_snapshot_now().await;
        }
    }
}

enum InjectedAppendFault {
    FailBeforeWrite(JournalError),
    FailAfterWrite(JournalError),
}

struct InMemoryState<E, S> {
    events: BTreeMap<PersistenceId, Vec<EventEnvelope<E>>>,
    tagged: BTreeMap<String, Vec<TaggedEventEnvelope<E>>>,
    next_global_pos: u64,
    deleted_to: BTreeMap<PersistenceId, u64>,
    snapshots: BTreeMap<PersistenceId, SnapshotRecord<S>>,
    next_ts: u64,
    append_faults: VecDeque<InjectedAppendFault>,
    load_faults: VecDeque<JournalError>,
    snapshot_faults: VecDeque<JournalError>,
}

/// Deterministic in-memory [`EventJournal`] and [`SnapshotStore`] with fault injection
/// for unit tests and `SimRuntime` DST simulations.
pub struct InMemoryJournal<E, S = ()> {
    inner: Rc<RefCell<InMemoryState<E, S>>>,
}

impl<E, S> Clone for InMemoryJournal<E, S> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<E, S> Default for InMemoryJournal<E, S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E, S> fmt::Debug for InMemoryJournal<E, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.inner.borrow();
        f.debug_struct("InMemoryJournal")
            .field("entities", &s.events.len())
            .field("snapshots", &s.snapshots.len())
            .finish()
    }
}

impl<E, S> InMemoryJournal<E, S> {
    /// Creates an empty in-memory journal and snapshot store.
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(InMemoryState {
                events: BTreeMap::new(),
                tagged: BTreeMap::new(),
                next_global_pos: 0,
                deleted_to: BTreeMap::new(),
                snapshots: BTreeMap::new(),
                next_ts: 1,
                append_faults: VecDeque::new(),
                load_faults: VecDeque::new(),
                snapshot_faults: VecDeque::new(),
            })),
        }
    }

    /// Injects a fault causing the next `append_events` call to fail without committing.
    pub fn fail_next_append(&self, err: JournalError) {
        self.inner
            .borrow_mut()
            .append_faults
            .push_back(InjectedAppendFault::FailBeforeWrite(err));
    }

    /// Injects a crash fault where the next `append_events` durably writes events AND THEN
    /// returns `Err(err)` (simulating a crash/timeout between disk commit and ack).
    pub fn fail_next_append_after_write(&self, err: JournalError) {
        self.inner
            .borrow_mut()
            .append_faults
            .push_back(InjectedAppendFault::FailAfterWrite(err));
    }

    /// Injects a fault causing the next `load_events` call to fail.
    pub fn fail_next_load(&self, err: JournalError) {
        self.inner.borrow_mut().load_faults.push_back(err);
    }

    /// Injects a fault causing the next `save_snapshot` call to fail.
    pub fn fail_next_snapshot(&self, err: JournalError) {
        self.inner.borrow_mut().snapshot_faults.push_back(err);
    }

    /// Returns the number of currently retained events for `id`.
    pub fn retained_event_count(&self, id: &PersistenceId) -> usize {
        self.inner
            .borrow()
            .events
            .get(id)
            .map_or(0, Vec::len)
    }

    /// Returns the highest committed sequence number for `id` (`0` if none).
    pub fn last_seq_nr(&self, id: &PersistenceId) -> u64 {
        let s = self.inner.borrow();
        let from_events = s
            .events
            .get(id)
            .and_then(|v| v.last())
            .map_or(0, |e| e.seq_nr);
        let from_deleted = s.deleted_to.get(id).copied().unwrap_or(0);
        from_events.max(from_deleted)
    }

    /// Returns the latest stored snapshot sequence number for `id`, if any.
    pub fn snapshot_seq_nr(&self, id: &PersistenceId) -> Option<u64> {
        self.inner.borrow().snapshots.get(id).map(|snap| snap.seq_nr)
    }
}

impl<E: Clone + 'static, S: 'static> EventJournal<E> for InMemoryJournal<E, S> {
    async fn load_events(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> Result<Vec<EventEnvelope<E>>, JournalError> {
        let mut s = self.inner.borrow_mut();
        if let Some(err) = s.load_faults.pop_front() {
            return Err(err);
        }
        let out = s
            .events
            .get(id)
            .map(|list| {
                list.iter()
                    .filter(|e| e.seq_nr >= from_seq_nr)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        Ok(out)
    }

    async fn append_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
    ) -> Result<u64, JournalError> {
        self.append_tagged_events(id, expected_seq_nr, events, &[])
            .await
    }

    async fn append_tagged_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
        tags: &[Vec<String>],
    ) -> Result<u64, JournalError> {
        let mut s = self.inner.borrow_mut();
        let fault = s.append_faults.pop_front();
        if let Some(InjectedAppendFault::FailBeforeWrite(err)) = fault {
            return Err(err);
        }

        let current_seq = {
            let from_events = s
                .events
                .get(id)
                .and_then(|v| v.last())
                .map_or(0, |e| e.seq_nr);
            let from_deleted = s.deleted_to.get(id).copied().unwrap_or(0);
            from_events.max(from_deleted)
        };

        if current_seq != expected_seq_nr {
            return Err(JournalError::SequenceConflict {
                persistence_id: id.clone(),
                expected: expected_seq_nr,
                actual: current_seq,
            });
        }

        let mut seq = current_seq;
        let mut ts = s.next_ts;
        let mut global_pos = s.next_global_pos;
        let mut newly_tagged: Vec<(String, TaggedEventEnvelope<E>)> = Vec::new();
        {
            let stream = s.events.entry(id.clone()).or_default();
            for (idx, ev) in events.iter().enumerate() {
                seq = seq.saturating_add(1);
                ts = ts.saturating_add(1);
                global_pos = global_pos.saturating_add(1);
                stream.push(EventEnvelope {
                    persistence_id: id.clone(),
                    seq_nr: seq,
                    timestamp_ns: ts,
                    event: ev.clone(),
                });
                if let Some(ev_tags) = tags.get(idx)
                    && !ev_tags.is_empty()
                {
                    let mut unique_tags: Vec<String> = Vec::with_capacity(ev_tags.len());
                    for t in ev_tags {
                        if !t.is_empty() && !unique_tags.contains(t) {
                            unique_tags.push(t.clone());
                        }
                    }
                    if !unique_tags.is_empty() {
                        let env = TaggedEventEnvelope {
                            offset: ProjectionOffset::new(0, global_pos),
                            persistence_id: id.clone(),
                            seq_nr: seq,
                            timestamp_ns: ts,
                            tags: unique_tags.clone(),
                            event: ev.clone(),
                        };
                        for t in unique_tags {
                            newly_tagged.push((t, env.clone()));
                        }
                    }
                }
            }
        }
        for (tag, env) in newly_tagged {
            s.tagged.entry(tag).or_default().push(env);
        }
        s.next_ts = ts;
        s.next_global_pos = global_pos;

        if let Some(InjectedAppendFault::FailAfterWrite(err)) = fault {
            return Err(err);
        }
        Ok(seq)
    }

    async fn delete_events_to(
        &self,
        id: &PersistenceId,
        to_seq_nr: u64,
    ) -> Result<(), JournalError> {
        let mut s = self.inner.borrow_mut();
        let prev = s.deleted_to.entry(id.clone()).or_insert(0);
        if to_seq_nr > *prev {
            *prev = to_seq_nr;
        }
        if let Some(list) = s.events.get_mut(id) {
            list.retain(|e| e.seq_nr > to_seq_nr);
        }
        Ok(())
    }
}

impl<E: Clone + 'static, S: 'static> TaggedEventStream<E> for InMemoryJournal<E, S> {
    async fn load_events_by_tag(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> Result<Vec<TaggedEventEnvelope<E>>, JournalError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let s = self.inner.borrow();
        let Some(list) = s.tagged.get(tag) else {
            return Ok(Vec::new());
        };
        let out = list
            .iter()
            .filter(|e| after_offset.is_none_or(|off| e.offset > off))
            .take(limit)
            .cloned()
            .collect();
        Ok(out)
    }
}

impl<E: 'static, S: Clone + 'static> SnapshotStore<S> for InMemoryJournal<E, S> {
    async fn load_latest(
        &self,
        id: &PersistenceId,
    ) -> Result<Option<SnapshotRecord<S>>, JournalError> {
        Ok(self.inner.borrow().snapshots.get(id).cloned())
    }

    async fn save_snapshot(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        state: &S,
    ) -> Result<(), JournalError> {
        let mut s = self.inner.borrow_mut();
        if let Some(err) = s.snapshot_faults.pop_front() {
            return Err(err);
        }
        s.next_ts = s.next_ts.saturating_add(1);
        let ts = s.next_ts;
        s.snapshots.insert(
            id.clone(),
            SnapshotRecord {
                persistence_id: id.clone(),
                seq_nr,
                timestamp_ns: ts,
                state: state.clone(),
            },
        );
        Ok(())
    }
}

/// Wraps any [`EventJournal`] and [`SnapshotStore`] with deterministic virtual async
/// latency via [`ActorRuntime::sleep`] for DST interleaving tests.
#[derive(Clone, Debug)]
pub struct DelayedJournal<J, R> {
    inner: J,
    runtime: R,
    load_delay: Duration,
    append_delay: Duration,
}

impl<J, R> DelayedJournal<J, R> {
    /// Wraps `inner` with `load_delay` and `append_delay` driven by `runtime`.
    pub const fn new(inner: J, runtime: R, load_delay: Duration, append_delay: Duration) -> Self {
        Self {
            inner,
            runtime,
            load_delay,
            append_delay,
        }
    }

    /// Returns a reference to the wrapped journal.
    #[inline]
    pub const fn inner(&self) -> &J {
        &self.inner
    }
}

impl<E, J, R> EventJournal<E> for DelayedJournal<J, R>
where
    J: EventJournal<E>,
    R: ActorRuntime,
{
    async fn load_events(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> Result<Vec<EventEnvelope<E>>, JournalError> {
        if !self.load_delay.is_zero() {
            self.runtime.sleep(self.load_delay).await;
        }
        self.inner.load_events(id, from_seq_nr).await
    }

    async fn append_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
    ) -> Result<u64, JournalError> {
        if !self.append_delay.is_zero() {
            self.runtime.sleep(self.append_delay).await;
        }
        self.inner.append_events(id, expected_seq_nr, events).await
    }

    async fn append_tagged_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
        tags: &[Vec<String>],
    ) -> Result<u64, JournalError> {
        if !self.append_delay.is_zero() {
            self.runtime.sleep(self.append_delay).await;
        }
        self.inner
            .append_tagged_events(id, expected_seq_nr, events, tags)
            .await
    }

    async fn delete_events_to(
        &self,
        id: &PersistenceId,
        to_seq_nr: u64,
    ) -> Result<(), JournalError> {
        self.inner.delete_events_to(id, to_seq_nr).await
    }
}

impl<E, J, R> TaggedEventStream<E> for DelayedJournal<J, R>
where
    E: 'static,
    J: TaggedEventStream<E>,
    R: ActorRuntime,
{
    async fn load_events_by_tag(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> Result<Vec<TaggedEventEnvelope<E>>, JournalError> {
        if !self.load_delay.is_zero() {
            self.runtime.sleep(self.load_delay).await;
        }
        self.inner
            .load_events_by_tag(tag, after_offset, limit)
            .await
    }
}

impl<S, J, R> SnapshotStore<S> for DelayedJournal<J, R>
where
    J: SnapshotStore<S>,
    R: ActorRuntime,
{
    async fn load_latest(
        &self,
        id: &PersistenceId,
    ) -> Result<Option<SnapshotRecord<S>>, JournalError> {
        if !self.load_delay.is_zero() {
            self.runtime.sleep(self.load_delay).await;
        }
        self.inner.load_latest(id).await
    }

    async fn save_snapshot(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        state: &S,
    ) -> Result<(), JournalError> {
        if !self.append_delay.is_zero() {
            self.runtime.sleep(self.append_delay).await;
        }
        self.inner.save_snapshot(id, seq_nr, state).await
    }
}
