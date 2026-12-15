//! Sequential CQRS Projections (`eventsByTag`) and durable offset checkpointing (`#![no_std]`).
//!
//! Delegates offset ordering, tagged envelopes, checkpointing, and at-least-once
//! sequential projection execution to [`journal_core::projection`] specialized over
//! `actor-core`'s [`PersistenceId`] and [`JournalError`].

use alloc::{string::String, vec::Vec};
use core::{fmt, future::Future};

pub use journal_core::projection::{ProjectionConfig, ProjectionOffset};

use crate::persistence::{JournalError, PersistenceId};

/// One tagged domain event yielded by a [`TaggedEventStream`] (`eventsByTag`).
pub type TaggedEventEnvelope<E> = journal_core::projection::TaggedEventEnvelope<PersistenceId, E>;

/// Errors returned by [`ProjectionRunner::step_once`] and [`ProjectionRunner::run_until_idle`].
pub type ProjectionError<E> = journal_core::projection::ProjectionError<JournalError, E>;

/// Pluggable read-side stream querying tagged persisted events in strict offset order.
pub trait TaggedEventStream<E>: 'static {
    /// Loads up to `limit` events tagged with `tag` having `offset > after_offset`
    /// (or from the beginning when `after_offset` is `None`), in strict ascending offset order.
    fn load_events_by_tag(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<TaggedEventEnvelope<E>>, JournalError>>;
}

/// Durable checkpoint store persisting each named projection's latest processed [`ProjectionOffset`].
pub trait ProjectionOffsetStore: 'static {
    /// Loads the latest saved [`ProjectionOffset`] for `projection_name`, if any.
    fn load_offset(
        &self,
        projection_name: &str,
    ) -> impl Future<Output = Result<Option<ProjectionOffset>, JournalError>>;

    /// Durably persists `offset` as the checkpoint for `projection_name`.
    fn save_offset(
        &self,
        projection_name: &str,
        offset: ProjectionOffset,
    ) -> impl Future<Output = Result<(), JournalError>>;
}

/// Deterministic `#![no_std]` in-memory [`ProjectionOffsetStore`] for unit tests and DST.
#[derive(Clone, Debug, Default)]
pub struct InMemoryOffsetStore {
    inner: journal_core::projection::InMemoryOffsetStore,
}

impl InMemoryOffsetStore {
    /// Creates an empty in-memory offset store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Synchronously inspects the stored offset for `projection_name`.
    pub fn get(&self, projection_name: &str) -> Option<ProjectionOffset> {
        self.inner.get(projection_name)
    }
}

impl ProjectionOffsetStore for InMemoryOffsetStore {
    async fn load_offset(
        &self,
        projection_name: &str,
    ) -> Result<Option<ProjectionOffset>, JournalError> {
        Ok(self.inner.get(projection_name))
    }

    async fn save_offset(
        &self,
        projection_name: &str,
        offset: ProjectionOffset,
    ) -> Result<(), JournalError> {
        let _ = journal_core::projection::ProjectionOffsetStore::save_offset(
            &self.inner,
            projection_name,
            offset,
        )
        .await;
        Ok(())
    }
}

/// Async read-side handler invoked sequentially for each [`TaggedEventEnvelope<E>`].
pub trait ProjectionHandler<E>: 'static {
    /// Domain/downstream error type surfaced when processing an event fails.
    type Error: fmt::Display + 'static;

    /// Processes one tagged event. Returning `Err` aborts the current batch BEFORE
    /// advancing the durable offset so the failed event will be retried on the next run.
    fn handle(
        &mut self,
        envelope: TaggedEventEnvelope<E>,
    ) -> impl Future<Output = Result<(), Self::Error>>;
}

struct StreamAdapter<S>(S);

impl<E: 'static, S: TaggedEventStream<E>> journal_core::projection::TaggedEventStream<PersistenceId, E>
    for StreamAdapter<S>
{
    type Error = JournalError;

    fn load_events_by_tag(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<TaggedEventEnvelope<E>>, JournalError>> {
        self.0.load_events_by_tag(tag, after_offset, limit)
    }
}

struct OffsetStoreAdapter<O>(O);

impl<O: ProjectionOffsetStore> journal_core::projection::ProjectionOffsetStore
    for OffsetStoreAdapter<O>
{
    type Error = JournalError;

    fn load_offset(
        &self,
        projection_name: &str,
    ) -> impl Future<Output = Result<Option<ProjectionOffset>, JournalError>> {
        self.0.load_offset(projection_name)
    }

    fn save_offset(
        &self,
        projection_name: &str,
        offset: ProjectionOffset,
    ) -> impl Future<Output = Result<(), JournalError>> {
        self.0.save_offset(projection_name, offset)
    }
}

struct HandlerAdapter<H>(H);

impl<E: 'static, H: ProjectionHandler<E>>
    journal_core::projection::ProjectionHandler<PersistenceId, E> for HandlerAdapter<H>
{
    type Error = H::Error;

    fn handle(
        &mut self,
        envelope: TaggedEventEnvelope<E>,
    ) -> impl Future<Output = Result<(), Self::Error>> {
        self.0.handle(envelope)
    }
}

/// Sequential at-least-once projection driver tailing a [`TaggedEventStream<E>`] with
/// durable [`ProjectionOffsetStore`] checkpoints.
pub struct ProjectionRunner<S, O, H, E> {
    inner: journal_core::projection::ProjectionRunner<
        StreamAdapter<S>,
        OffsetStoreAdapter<O>,
        HandlerAdapter<H>,
        PersistenceId,
        E,
    >,
}

impl<S, O, H, E> fmt::Debug for ProjectionRunner<S, O, H, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProjectionRunner")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<S, O, H, E> ProjectionRunner<S, O, H, E>
where
    E: 'static,
    S: TaggedEventStream<E>,
    O: ProjectionOffsetStore,
    H: ProjectionHandler<E>,
{
    /// Constructs a new [`ProjectionRunner`] for `name` tailing events tagged with `tag`.
    pub fn new(
        name: impl Into<String>,
        tag: impl Into<String>,
        stream: S,
        offsets: O,
        handler: H,
        config: ProjectionConfig,
    ) -> Self {
        Self {
            inner: journal_core::projection::ProjectionRunner::new(
                name,
                tag,
                StreamAdapter(stream),
                OffsetStoreAdapter(offsets),
                HandlerAdapter(handler),
                config,
            ),
        }
    }

    /// Returns this projection's logical checkpoint name.
    #[inline]
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Returns the event tag tailed by this projection.
    #[inline]
    pub fn tag(&self) -> &str {
        self.inner.tag()
    }

    /// Returns the latest committed [`ProjectionOffset`] observed by this runner.
    #[inline]
    pub const fn last_offset(&self) -> Option<ProjectionOffset> {
        self.inner.last_offset()
    }

    /// Borrows the underlying [`ProjectionHandler`].
    #[inline]
    pub const fn handler(&self) -> &H {
        &self.inner.handler().0
    }

    /// Mutably borrows the underlying [`ProjectionHandler`].
    #[inline]
    pub fn handler_mut(&mut self) -> &mut H {
        &mut self.inner.handler_mut().0
    }

    /// Fetches and processes up to `config.batch_size` tagged events, checkpointing
    /// progress durably via `offsets` and returning the number of events processed.
    pub async fn step_once(&mut self) -> Result<usize, ProjectionError<H::Error>> {
        self.inner.step_once().await
    }

    /// Repeatedly invokes [`Self::step_once`] until no more tagged events are available,
    /// returning the total number of events processed.
    pub async fn run_until_idle(&mut self) -> Result<usize, ProjectionError<H::Error>> {
        self.inner.run_until_idle().await
    }
}
