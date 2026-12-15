//! Orleans-style Durable Reminders (`#![no_std]`).
//!
//! Delegates reminder records, CRC32C snapshot encoding/decoding, periodic cadence
//! advancement, and scheduling logic to [`journal_core::reminders`] while preserving
//! `actor-core`'s [`JournalError`]-based [`ReminderStore`] surface.

use alloc::{string::String, vec::Vec};
use core::{fmt, future::Future};

pub use journal_core::reminders::{
    MAX_REMINDER_KEY_BYTES, MAX_REMINDER_NAME_BYTES, MAX_REMINDER_PAYLOAD_BYTES,
    MAX_REMINDERS_PER_STORE, REMINDER_FILE_MAGIC, REMINDER_FILE_VERSION, REMINDER_HEADER_LEN,
    ReminderRecord, ReminderTick, advance_periodic_due, decode_reminders_snapshot,
    encode_reminders_snapshot,
};

use crate::persistence::JournalError;

/// Pluggable durable storage backend for [`ReminderScheduler`].
pub trait ReminderStore: 'static {
    /// Loads all persisted [`ReminderRecord`]s on startup or recovery.
    fn load_all(&self) -> impl Future<Output = Result<Vec<ReminderRecord>, JournalError>>;

    /// Durably inserts or updates a reminder keyed by `(record.entity_key, record.name)`.
    fn upsert(&self, record: ReminderRecord) -> impl Future<Output = Result<(), JournalError>>;

    /// Durably removes the reminder keyed by `(entity_key, name)`, returning `true` if present.
    fn remove(
        &self,
        entity_key: &[u8],
        name: &str,
    ) -> impl Future<Output = Result<bool, JournalError>>;
}

fn map_mem_err(err: journal_core::reminders::ReminderStoreError) -> JournalError {
    match err {
        journal_core::reminders::ReminderStoreError::Format(e) => JournalError::from(e),
        journal_core::reminders::ReminderStoreError::CapacityExceeded => {
            JournalError::CorruptData(String::from("reminder store capacity exceeded"))
        }
    }
}

/// Deterministic `#![no_std]` in-memory [`ReminderStore`] for unit tests and DST.
#[derive(Clone, Debug, Default)]
pub struct InMemoryReminderStore {
    inner: journal_core::reminders::InMemoryReminderStore,
}

impl InMemoryReminderStore {
    /// Creates an empty in-memory reminder store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the current number of stored reminders.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns `true` if no reminders are stored.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl ReminderStore for InMemoryReminderStore {
    async fn load_all(&self) -> Result<Vec<ReminderRecord>, JournalError> {
        journal_core::reminders::ReminderStore::load_all(&self.inner)
            .await
            .map_err(map_mem_err)
    }

    async fn upsert(&self, record: ReminderRecord) -> Result<(), JournalError> {
        journal_core::reminders::ReminderStore::upsert(&self.inner, record)
            .await
            .map_err(map_mem_err)
    }

    async fn remove(&self, entity_key: &[u8], name: &str) -> Result<bool, JournalError> {
        journal_core::reminders::ReminderStore::remove(&self.inner, entity_key, name)
            .await
            .map_err(map_mem_err)
    }
}

struct ReminderStoreAdapter<S>(S);

impl<S: ReminderStore> journal_core::reminders::ReminderStore for ReminderStoreAdapter<S> {
    type Error = JournalError;

    fn load_all(&self) -> impl Future<Output = Result<Vec<ReminderRecord>, JournalError>> {
        self.0.load_all()
    }

    fn upsert(&self, record: ReminderRecord) -> impl Future<Output = Result<(), JournalError>> {
        self.0.upsert(record)
    }

    fn remove(
        &self,
        entity_key: &[u8],
        name: &str,
    ) -> impl Future<Output = Result<bool, JournalError>> {
        self.0.remove(entity_key, name)
    }
}

/// Durable reminder scheduler that persists registrations via `S: ReminderStore` and
/// fires due reminders into entities (automatically reactivating passivated entities).
pub struct ReminderScheduler<S> {
    inner: journal_core::reminders::ReminderScheduler<ReminderStoreAdapter<S>>,
}

impl<S> fmt::Debug for ReminderScheduler<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReminderScheduler")
            .field("active_reminders", &self.inner.len())
            .field("next_due_ms", &self.inner.next_due_ms())
            .finish()
    }
}

impl<S> ReminderScheduler<S> {
    /// Returns the number of currently registered reminders.
    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Returns `true` if no reminders are registered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Returns the earliest scheduled `due_at_ms` across all reminders, if any.
    #[inline]
    pub fn next_due_ms(&self) -> Option<u64> {
        self.inner.next_due_ms()
    }

    /// Lists all active reminders registered for `entity_key`.
    #[inline]
    pub fn list_for_entity(&self, entity_key: &[u8]) -> Vec<ReminderRecord> {
        self.inner.list_for_entity(entity_key)
    }
}

impl<S: ReminderStore> ReminderScheduler<S> {
    /// Opens the scheduler and reloads all persisted reminders from `store`.
    pub async fn open(store: S) -> Result<Self, JournalError> {
        let inner =
            journal_core::reminders::ReminderScheduler::open(ReminderStoreAdapter(store)).await?;
        Ok(Self { inner })
    }

    /// Durably registers (or replaces) a one-shot reminder firing at `due_at_ms`.
    pub async fn register_once(
        &mut self,
        entity_key: Vec<u8>,
        name: impl Into<String>,
        due_at_ms: u64,
        payload: Vec<u8>,
    ) -> Result<(), JournalError> {
        self.inner
            .register_once(entity_key, name, due_at_ms, payload)
            .await
    }

    /// Durably registers (or replaces) a periodic reminder starting at `due_at_ms`
    /// and recurring every `period_ms` (`>= 1`).
    pub async fn register_periodic(
        &mut self,
        entity_key: Vec<u8>,
        name: impl Into<String>,
        due_at_ms: u64,
        period_ms: u64,
        payload: Vec<u8>,
    ) -> Result<(), JournalError> {
        self.inner
            .register_periodic(entity_key, name, due_at_ms, period_ms, payload)
            .await
    }

    /// Durably cancels and deletes the reminder `(entity_key, name)`, returning `true` if existed.
    pub async fn cancel(&mut self, entity_key: &[u8], name: &str) -> Result<bool, JournalError> {
        self.inner.cancel(entity_key, name).await
    }

    /// Fires all reminders with `due_at_ms <= now_ms` in deterministic
    /// `(due_at_ms, entity_key, name)` order.
    pub async fn poll_due<F, Fut, E>(
        &mut self,
        now_ms: u64,
        deliver: F,
    ) -> Result<usize, JournalError>
    where
        F: FnMut(&[u8], ReminderTick) -> Fut,
        Fut: Future<Output = Result<(), E>>,
    {
        self.inner.poll_due(now_ms, deliver).await
    }
}
