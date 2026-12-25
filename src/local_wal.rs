//! Runtime-agnostic per-shard group-commit Write-Ahead Log ([`LocalWal`]),
//! atomic [`LocalSnapshotStore`], [`LocalOffsetStore`], [`LocalReminderStore`],
//! and [`LocalWalBundle`] parameterized over [`LocalWalBackend`].
//!
//! Each shard owns its own `!Send` [`LocalWal<B>`] with zero cross-thread lock
//! contention, a single active file descriptor per shard, automatic group-commit
//! coalescing across concurrent entity actors, segment rotation, CRC32C torn-tail
//! crash recovery, and obsolete-segment pruning. Concrete runtimes supply a small
//! [`LocalWalBackend`] implementation (e.g., Glommio `io_uring` `BufferedFile` or
//! Tokio `spawn_blocking` `std::fs::File`).

use alloc::{
    borrow::ToOwned,
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    format,
    rc::Rc,
    string::{String, ToString},
    vec,
    vec::Vec,
};
use core::{
    cell::RefCell,
    fmt,
    future::{Future, poll_fn},
    marker::PhantomData,
    pin::Pin,
    task::{Poll, Waker},
    time::Duration,
};
use std::{
    path::{Path, PathBuf},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use crate::{
    persistence::{
        Codec, EventEnvelope, EventJournal, JournalError, MAX_PERSISTENCE_ID_BYTES, PersistenceId,
        SnapshotRecord, SnapshotStore,
    },
    projection::{
        ProjectionOffset, ProjectionOffsetStore, TaggedEventEnvelope, TaggedEventStream,
    },
    reminders::{
        MAX_REMINDERS_PER_STORE, ReminderRecord, ReminderStore, decode_reminders_snapshot,
        encode_reminders_snapshot,
    },
    remote::{TabletSnapshotTransfer, TabletWalEntityTransfer, TabletWalEventTransfer},
    reply::LocalReplyTo,
    wal_format::{
        DEFAULT_MAX_FRAME_BYTES, RecoveryMode, WAL_SEGMENT_HEADER_LEN, WalRecordKind,
        decode_offset_file, decode_single_frame, decode_snapshot, encode_delete_marker_frame,
        encode_event_frame, encode_offset_file, encode_segment_header, encode_snapshot,
        encode_tagged_event_frame, offset_filename_stem, scan_segment, snapshot_filename_stem,
    },
};

/// Boxed `!Send` future returned by [`LocalWalBackend`] filesystem operations.
pub type LocalWalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Runtime-specific asynchronous filesystem & task-spawning backend driving
/// [`LocalWal`], [`LocalSnapshotStore`], [`LocalOffsetStore`], and [`LocalReminderStore`].
pub trait LocalWalBackend: Clone + fmt::Debug + 'static {
    /// Open file handle owned by the shard-local WAL flusher or reader.
    type File: 'static;

    /// Spawns a shard-local `!Send` background task (the WAL group-commit flusher).
    fn spawn_local(&self, fut: Pin<Box<dyn Future<Output = ()>>>);

    /// Creates `dir` and all missing parent directories.
    fn create_dir_all<'a>(&'a self, dir: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Lists file names (basename strings) directly inside `dir`.
    fn list_dir_names<'a>(
        &'a self,
        dir: &'a Path,
    ) -> LocalWalFuture<'a, Result<Vec<String>, JournalError>>;

    /// Opens `path` for read/write (optionally creating and/or truncating it).
    fn open_rw<'a>(
        &'a self,
        path: &'a Path,
        create: bool,
        truncate: bool,
    ) -> LocalWalFuture<'a, Result<Self::File, JournalError>>;

    /// Opens an existing file read-only.
    fn open_ro<'a>(&'a self, path: &'a Path) -> LocalWalFuture<'a, Result<Self::File, JournalError>>;

    /// Returns the current byte length of `file`.
    fn file_size<'a>(
        &'a self,
        file: &'a Self::File,
    ) -> LocalWalFuture<'a, Result<u64, JournalError>>;

    /// Reads `len` bytes starting at `offset` from `file`, failing with
    /// [`JournalError::CorruptData`] on unexpected EOF.
    fn read_exact_at<'a>(
        &'a self,
        file: &'a Self::File,
        offset: u64,
        len: usize,
    ) -> LocalWalFuture<'a, Result<Vec<u8>, JournalError>>;

    /// Writes the entire `buf` starting at `offset` into `file`.
    fn write_all_at<'a>(
        &'a self,
        file: &'a Self::File,
        offset: u64,
        buf: Vec<u8>,
    ) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Issues an `fdatasync` / `sync_data` durability barrier on `file`.
    fn sync_data<'a>(&'a self, file: &'a Self::File) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Truncates `file` to `len` bytes.
    fn truncate<'a>(
        &'a self,
        file: &'a Self::File,
        len: u64,
    ) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Closes an open file handle cleanly.
    fn close_file<'a>(&'a self, file: Self::File) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Syncs directory metadata for `dir` after segment creation or atomic rename.
    fn sync_dir<'a>(&'a self, dir: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Removes the file at `path`.
    fn remove_file<'a>(&'a self, path: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>>;

    /// Reads the full contents of `path`, returning `Ok(None)` if the file does not exist.
    fn read_optional_file<'a>(
        &'a self,
        path: &'a Path,
    ) -> LocalWalFuture<'a, Result<Option<Vec<u8>>, JournalError>>;

    /// Atomically persists `bytes` via `write(tmp_path) -> sync_data -> rename(final_path)`
    /// followed by optional `sync_dir(dir)`.
    fn atomic_write_file<'a>(
        &'a self,
        dir: &'a Path,
        tmp_path: &'a Path,
        final_path: &'a Path,
        bytes: Vec<u8>,
        sync_dir: bool,
    ) -> LocalWalFuture<'a, Result<(), JournalError>>;
}

/// Controls when [`LocalWal`] issues `sync_data` / `fdatasync` durability barriers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncPolicy {
    /// Syncs once per coalesced group-commit batch before acknowledging callers.
    #[default]
    EveryBatch,
    /// Syncs at most once per interval (plus on segment rotation and `close`).
    Periodic(Duration),
    /// Relies on the OS page cache; only syncs on explicit [`LocalWal::flush`] / `close`.
    None,
}

/// Configuration for a per-shard [`LocalWal`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalConfig {
    /// Target byte threshold at which the active segment rotates to a new file (default 64 MiB).
    pub segment_size_bytes: u64,
    /// Maximum encoded payload + metadata bytes allowed per frame (default 16 MiB).
    pub max_frame_bytes: usize,
    /// Durability barrier policy (default [`SyncPolicy::EveryBatch`]).
    pub sync_policy: SyncPolicy,
    /// Whether to sync the parent directory when creating a new segment file.
    pub sync_dir_on_rotate: bool,
    /// Maximum number of queued append commands coalesced into one group-commit batch.
    pub max_batch_ops: usize,
    /// Recovery behavior when scanning the last (active) segment during [`LocalWal::open`].
    pub active_recovery_mode: RecoveryMode,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            segment_size_bytes: 64 * 1024 * 1024,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            sync_policy: SyncPolicy::EveryBatch,
            sync_dir_on_rotate: true,
            max_batch_ops: 256,
            active_recovery_mode: RecoveryMode::TruncateTail,
        }
    }
}

impl WalConfig {
    /// Sets the target segment rotation size in bytes.
    #[must_use]
    pub const fn with_segment_size_bytes(mut self, bytes: u64) -> Self {
        self.segment_size_bytes = bytes;
        self
    }

    /// Sets the maximum frame size in bytes.
    #[must_use]
    pub const fn with_max_frame_bytes(mut self, bytes: usize) -> Self {
        self.max_frame_bytes = bytes;
        self
    }

    /// Sets the [`SyncPolicy`].
    #[must_use]
    pub const fn with_sync_policy(mut self, policy: SyncPolicy) -> Self {
        self.sync_policy = policy;
        self
    }

    /// Sets whether directory metadata is synced upon segment creation.
    #[must_use]
    pub const fn with_sync_dir_on_rotate(mut self, enabled: bool) -> Self {
        self.sync_dir_on_rotate = enabled;
        self
    }

    /// Sets the maximum number of queued commands coalesced per group-commit batch.
    #[must_use]
    pub const fn with_max_batch_ops(mut self, max_ops: usize) -> Self {
        self.max_batch_ops = if max_ops == 0 { 1 } else { max_ops };
        self
    }

    /// Sets the active-segment crash recovery mode.
    #[must_use]
    pub const fn with_active_recovery_mode(mut self, mode: RecoveryMode) -> Self {
        self.active_recovery_mode = mode;
        self
    }
}

/// Summary statistics produced when opening and recovering a [`LocalWal`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalRecoveryStats {
    /// Number of existing WAL segment files scanned during open.
    pub segments_loaded: usize,
    /// Total valid frames recovered across all segments.
    pub frames_recovered: usize,
    /// Trailing torn bytes truncated from the active segment (0 if clean).
    pub truncated_tail_bytes: usize,
}

/// Point-in-time throughput and group-commit metrics for a shard's [`LocalWal`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalMetrics {
    /// Total committed entity append requests.
    pub append_requests: u64,
    /// Total individual event frames written across all segments.
    pub frames_written: u64,
    /// Total encoded bytes written to WAL segments.
    pub bytes_written: u64,
    /// Total coalesced group-commit disk writes (`append_requests / flushes` = avg batching).
    pub flushes: u64,
    /// Total `sync_data` / `fdatasync` calls issued.
    pub fdatasyncs: u64,
    /// Number of segment rotations performed.
    pub rotations: u64,
    /// Number of obsolete sealed segments deleted by pruning.
    pub segments_pruned: u64,
}

#[derive(Clone, Copy, Debug)]
struct WalFrameLoc {
    segment_id: u64,
    offset: u64,
    len: usize,
    seq_nr: u64,
}

#[derive(Clone, Debug)]
struct TaggedWalLoc {
    segment_id: u64,
    offset: u64,
    len: usize,
    seq_nr: u64,
    persistence_id: PersistenceId,
}

#[derive(Default)]
struct EntityWalIndex {
    last_seq_nr: u64,
    deleted_to: u64,
    latest_segment_id: u64,
    records: Vec<WalFrameLoc>,
}

struct WalIndex {
    entities: BTreeMap<String, EntityWalIndex>,
    segment_max_seq: BTreeMap<u64, BTreeMap<String, u64>>,
    tag_index: BTreeMap<String, Vec<TaggedWalLoc>>,
}

impl WalIndex {
    fn new() -> Self {
        Self {
            entities: BTreeMap::new(),
            segment_max_seq: BTreeMap::new(),
            tag_index: BTreeMap::new(),
        }
    }

    #[inline]
    fn last_seq_nr(&self, id: &PersistenceId) -> u64 {
        self.entities.get(id.as_str()).map_or(0, |e| e.last_seq_nr)
    }

    #[inline]
    fn deleted_to(&self, id: &PersistenceId) -> u64 {
        self.entities.get(id.as_str()).map_or(0, |e| e.deleted_to)
    }

    fn record_frame_str(&mut self, id: &str, loc: WalFrameLoc) {
        let ent = if let Some(ent) = self.entities.get_mut(id) {
            ent
        } else {
            self.entities.entry(String::from(id)).or_default()
        };
        if loc.seq_nr > ent.last_seq_nr {
            ent.last_seq_nr = loc.seq_nr;
        }
        if loc.segment_id > ent.latest_segment_id {
            ent.latest_segment_id = loc.segment_id;
        }
        if loc.seq_nr > ent.deleted_to {
            ent.records.push(loc);
        }

        let seg_map = self.segment_max_seq.entry(loc.segment_id).or_default();
        if let Some(seg_entry) = seg_map.get_mut(id) {
            if loc.seq_nr > *seg_entry {
                *seg_entry = loc.seq_nr;
            }
        } else {
            seg_map.insert(String::from(id), loc.seq_nr);
        }
    }

    fn record_tagged_frame<I, S>(&mut self, tags: I, loc: TaggedWalLoc)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut seen: Vec<String> = Vec::new();
        for tag in tags {
            let s = tag.as_ref();
            if s.is_empty() || seen.iter().any(|existing| existing == s) {
                continue;
            }
            seen.push(String::from(s));
            if let Some(entries) = self.tag_index.get_mut(s) {
                entries.push(loc.clone());
            } else {
                self.tag_index.insert(String::from(s), vec![loc.clone()]);
            }
        }
    }

    fn record_delete_marker_str(&mut self, id: &str, to_seq_nr: u64, segment_id: u64) {
        let ent = if let Some(ent) = self.entities.get_mut(id) {
            ent
        } else {
            self.entities.entry(String::from(id)).or_default()
        };
        if to_seq_nr > ent.deleted_to {
            ent.deleted_to = to_seq_nr;
        }
        if to_seq_nr > ent.last_seq_nr {
            ent.last_seq_nr = to_seq_nr;
        }
        if segment_id > ent.latest_segment_id {
            ent.latest_segment_id = segment_id;
        }
        ent.records.retain(|r| r.seq_nr > ent.deleted_to);

        let seg_map = self.segment_max_seq.entry(segment_id).or_default();
        if let Some(seg_entry) = seg_map.get_mut(id) {
            if to_seq_nr > *seg_entry {
                *seg_entry = to_seq_nr;
            }
        } else {
            seg_map.insert(String::from(id), to_seq_nr);
        }
    }

    fn collect_prunable_segments(&self, active_segment_id: u64) -> Vec<u64> {
        let mut prunable = Vec::new();
        for (&seg_id, entity_maxes) in &self.segment_max_seq {
            if seg_id >= active_segment_id {
                continue;
            }
            let all_obsolete = entity_maxes.iter().all(|(id, &max_seq)| {
                self.entities
                    .get(id.as_str())
                    .is_some_and(|e| e.deleted_to >= max_seq && e.latest_segment_id > seg_id)
            });
            if all_obsolete {
                prunable.push(seg_id);
            }
        }
        prunable
    }

    fn remove_pruned_segment(&mut self, seg_id: u64) {
        self.segment_max_seq.remove(&seg_id);
        for ent in self.entities.values_mut() {
            ent.records.retain(|r| r.segment_id != seg_id);
        }
        self.tag_index.retain(|_, locs| {
            locs.retain(|loc| loc.segment_id != seg_id);
            !locs.is_empty()
        });
    }
}

enum WalCmd {
    AppendUntagged {
        id: PersistenceId,
        expected_seq_nr: u64,
        payloads: Vec<Vec<u8>>,
        reply: LocalReplyTo<Result<u64, JournalError>>,
    },
    Append {
        id: PersistenceId,
        expected_seq_nr: u64,
        entries: Vec<(Vec<String>, Vec<u8>)>,
        reply: LocalReplyTo<Result<u64, JournalError>>,
    },
    DeleteTo {
        id: PersistenceId,
        to_seq_nr: u64,
        reply: LocalReplyTo<Result<(), JournalError>>,
    },
    ImportEntity {
        id: PersistenceId,
        deleted_to: u64,
        events: Vec<TabletWalEventTransfer>,
        reply: LocalReplyTo<Result<u64, JournalError>>,
    },
    Flush {
        reply: LocalReplyTo<Result<(), JournalError>>,
    },
    Prune {
        reply: LocalReplyTo<Result<usize, JournalError>>,
    },
    Close {
        reply: LocalReplyTo<Result<(), JournalError>>,
    },
}

struct WalSharedState {
    dir_path: PathBuf,
    config: WalConfig,
    index: WalIndex,
    recovery: WalRecoveryStats,
    metrics: WalMetrics,
    queue: VecDeque<WalCmd>,
    flusher_waker: Option<Waker>,
    closed: bool,
    flusher_exited: bool,
}

impl WalSharedState {
    fn push_cmd(&mut self, cmd: WalCmd) -> Option<Waker> {
        self.queue.push_back(cmd);
        self.flusher_waker.take()
    }
}

struct LocalWalInner<B: LocalWalBackend> {
    backend: B,
    state: Rc<RefCell<WalSharedState>>,
}

impl<B: LocalWalBackend> Drop for LocalWalInner<B> {
    fn drop(&mut self) {
        let waker = {
            let mut s = self.state.borrow_mut();
            s.closed = true;
            s.flusher_waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

/// Per-shard, zero-lock group-commit Write-Ahead Log (`!Send + Clone`) backed by `B`.
pub struct LocalWal<B: LocalWalBackend> {
    inner: Rc<LocalWalInner<B>>,
}

impl<B: LocalWalBackend> Clone for LocalWal<B> {
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<B: LocalWalBackend> fmt::Debug for LocalWal<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.inner.state.borrow();
        f.debug_struct("LocalWal")
            .field("dir", &s.dir_path)
            .field("closed", &s.closed)
            .field("metrics", &s.metrics)
            .finish()
    }
}

impl<B: LocalWalBackend + Default> LocalWal<B> {
    /// Opens (or creates) a per-shard WAL rooted at `dir` using `B::default()`.
    pub async fn open(dir: impl AsRef<Path>, config: WalConfig) -> Result<Self, JournalError> {
        Self::open_with(B::default(), dir, config).await
    }
}

impl<B: LocalWalBackend> LocalWal<B> {
    /// Opens (or creates) a per-shard WAL rooted at `dir` using `backend`, recovering
    /// existing segments and spawning the shard-local group-commit flusher task.
    pub async fn open_with(
        backend: B,
        dir: impl AsRef<Path>,
        config: WalConfig,
    ) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        backend.create_dir_all(&dir_path).await?;

        let names = backend.list_dir_names(&dir_path).await?;
        let mut segment_ids: Vec<u64> = names
            .iter()
            .filter_map(|name| parse_segment_id(name))
            .collect();
        segment_ids.sort_unstable();

        let mut index = WalIndex::new();
        let mut recovery = WalRecoveryStats::default();
        let mut active_segment_id: u64 = 1;
        let mut write_offset: u64 = WAL_SEGMENT_HEADER_LEN as u64;

        let active_file: B::File = if segment_ids.is_empty() {
            let seg_path = segment_path(&dir_path, active_segment_id);
            create_segment_file(&backend, &seg_path, config.sync_dir_on_rotate, &dir_path).await?
        } else {
            let last_idx = segment_ids.len() - 1;
            let mut active_truncate_to: Option<u64> = None;
            let mut kept_active_file: Option<B::File> = None;

            for (i, &seg_id) in segment_ids.iter().enumerate() {
                let is_last = i == last_idx;
                let seg_path = segment_path(&dir_path, seg_id);
                let file = if is_last {
                    backend.open_rw(&seg_path, false, false).await?
                } else {
                    backend.open_ro(&seg_path).await?
                };
                let size = match backend.file_size(&file).await {
                    Ok(sz) => sz as usize,
                    Err(err) => {
                        let _ = backend.close_file(file).await;
                        return Err(err);
                    }
                };
                let raw = if size == 0 {
                    Vec::new()
                } else {
                    match backend.read_exact_at(&file, 0, size).await {
                        Ok(buf) => buf,
                        Err(err) => {
                            let _ = backend.close_file(file).await;
                            return Err(err);
                        }
                    }
                };

                let mode = if is_last {
                    config.active_recovery_mode
                } else {
                    RecoveryMode::Strict
                };
                let (frames_recovered, valid_end_offset, truncated_tail_bytes) =
                    match scan_and_index_segment(&raw, seg_id, config.max_frame_bytes, mode, &mut index) {
                        Ok(stats) => stats,
                        Err(err) => {
                            let _ = backend.close_file(file).await;
                            return Err(err);
                        }
                    };

                recovery.segments_loaded += 1;
                recovery.frames_recovered += frames_recovered;
                recovery.truncated_tail_bytes += truncated_tail_bytes;

                if is_last {
                    active_segment_id = seg_id;
                    write_offset = valid_end_offset as u64;
                    if truncated_tail_bytes > 0 {
                        active_truncate_to = Some(write_offset);
                    }
                    kept_active_file = Some(file);
                } else {
                    let _ = backend.close_file(file).await;
                }
            }

            let file = kept_active_file.expect("non-empty segment_ids opens active segment");
            if let Some(trunc_len) = active_truncate_to {
                if let Err(err) = backend.truncate(&file, trunc_len).await {
                    let _ = backend.close_file(file).await;
                    return Err(err);
                }
                if let Err(err) = backend.sync_data(&file).await {
                    let _ = backend.close_file(file).await;
                    return Err(err);
                }
            }
            file
        };

        let state = Rc::new(RefCell::new(WalSharedState {
            dir_path,
            config,
            index,
            recovery,
            metrics: WalMetrics::default(),
            queue: VecDeque::new(),
            flusher_waker: None,
            closed: false,
            flusher_exited: false,
        }));

        let flusher_state = Rc::clone(&state);
        let flusher_backend = backend.clone();
        backend.spawn_local(Box::pin(flusher_loop(
            flusher_backend,
            flusher_state,
            active_file,
            active_segment_id,
            write_offset,
        )));

        Ok(Self {
            inner: Rc::new(LocalWalInner { backend, state }),
        })
    }

    /// Returns recovery statistics observed when this WAL was opened.
    #[inline]
    #[must_use]
    pub fn recovery_stats(&self) -> WalRecoveryStats {
        self.inner.state.borrow().recovery
    }

    /// Returns a point-in-time snapshot of write/group-commit metrics.
    #[inline]
    #[must_use]
    pub fn metrics(&self) -> WalMetrics {
        self.inner.state.borrow().metrics
    }

    /// Returns the directory containing this shard's WAL segments.
    #[must_use]
    pub fn dir_path(&self) -> PathBuf {
        self.inner.state.borrow().dir_path.clone()
    }

    /// Wraps this shard WAL with a typed [`Codec<E>`] implementing [`EventJournal<E>`].
    pub fn typed<E, C>(&self, codec: C) -> TypedWalJournal<B, E, C>
    where
        E: 'static,
        C: Codec<E> + 'static,
    {
        TypedWalJournal {
            wal: self.clone(),
            codec,
            _marker: PhantomData,
        }
    }

    /// Forces all queued writes to be written and synced to disk.
    pub async fn flush(&self) -> Result<(), JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::Flush { reply })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Deletes sealed segments whose records have all been superseded by
    /// [`Self::delete_events_to`], returning the number of segment files removed.
    pub async fn prune_segments(&self) -> Result<usize, JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::Prune { reply })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Flushes all pending appends, syncs the active segment, closes open file
    /// descriptors, and stops the shard-local flusher task cleanly.
    pub async fn close(&self) -> Result<(), JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.flusher_exited {
                s.closed = true;
                return Ok(());
            }
            s.closed = true;
            s.push_cmd(WalCmd::Close { reply })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.unwrap_or(Ok(()))
    }

    /// Durably records a retention watermark marking events up to `to_seq_nr` for `id`
    /// as superseded by a snapshot so obsolete sealed segments can be pruned safely.
    pub async fn delete_events_to(
        &self,
        id: &PersistenceId,
        to_seq_nr: u64,
    ) -> Result<(), JournalError> {
        if to_seq_nr == 0 {
            return Ok(());
        }
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::DeleteTo {
                id: id.clone(),
                to_seq_nr,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Appends raw encoded event payloads for `id` via the shard group-commit flusher.
    pub async fn append_raw(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        payloads: Vec<Vec<u8>>,
    ) -> Result<u64, JournalError> {
        if payloads.is_empty() {
            let current = self.inner.state.borrow().index.last_seq_nr(id);
            if current != expected_seq_nr {
                return Err(JournalError::SequenceConflict {
                    persistence_id: id.clone(),
                    expected: expected_seq_nr,
                    actual: current,
                });
            }
            return Ok(current);
        }

        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::AppendUntagged {
                id: id.clone(),
                expected_seq_nr,
                payloads,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Appends raw encoded event payloads with per-event UTF-8 projection tags for `id`.
    pub async fn append_tagged_raw(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        entries: Vec<(Vec<String>, Vec<u8>)>,
    ) -> Result<u64, JournalError> {
        if entries.is_empty() {
            let current = self.inner.state.borrow().index.last_seq_nr(id);
            if current != expected_seq_nr {
                return Err(JournalError::SequenceConflict {
                    persistence_id: id.clone(),
                    expected: expected_seq_nr,
                    actual: current,
                });
            }
            return Ok(current);
        }

        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::Append {
                id: id.clone(),
                expected_seq_nr,
                entries,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Loads up to `limit` raw tagged events matching `tag` with stream offset strictly
    /// greater than `after_offset` (or from the beginning when `None`), in strict WAL order.
    pub async fn load_tagged_raw(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> Result<Vec<TaggedEventEnvelope<Vec<u8>>>, JournalError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (locs, dir_path, max_frame_bytes) = {
            let s = self.inner.state.borrow();
            let locs: Vec<TaggedWalLoc> = s
                .index
                .tag_index
                .get(tag)
                .map(|entries| {
                    let start_idx = match after_offset {
                        Some(off) => entries.partition_point(|loc| {
                            ProjectionOffset::new(loc.segment_id, loc.offset) <= off
                        }),
                        None => 0,
                    };
                    entries[start_idx..].iter().take(limit).cloned().collect()
                })
                .unwrap_or_default();
            (locs, s.dir_path.clone(), s.config.max_frame_bytes)
        };

        if locs.is_empty() {
            return Ok(Vec::new());
        }

        let backend = &self.inner.backend;
        let mut results = Vec::with_capacity(locs.len());
        let mut current_seg: Option<(u64, B::File)> = None;

        for loc in locs {
            let need_open = current_seg
                .as_ref()
                .is_none_or(|(seg_id, _)| *seg_id != loc.segment_id);
            if need_open {
                if let Some((_, old_file)) = current_seg.take() {
                    let _ = backend.close_file(old_file).await;
                }
                let path = segment_path(&dir_path, loc.segment_id);
                let file = backend.open_ro(&path).await?;
                current_seg = Some((loc.segment_id, file));
            }

            let file = &current_seg.as_ref().expect("segment opened").1;
            let raw = match backend.read_exact_at(file, loc.offset, loc.len).await {
                Ok(buf) => buf,
                Err(err) => {
                    if let Some((_, f)) = current_seg.take() {
                        let _ = backend.close_file(f).await;
                    }
                    return Err(err);
                }
            };

            let decoded = match decode_single_frame(&raw, loc.offset as usize, max_frame_bytes) {
                Ok(frame) => frame,
                Err(err) => {
                    if let Some((_, f)) = current_seg.take() {
                        let _ = backend.close_file(f).await;
                    }
                    return Err(err.into());
                }
            };
            if decoded.persistence_id != loc.persistence_id.as_str() || decoded.seq_nr != loc.seq_nr
            {
                if let Some((_, f)) = current_seg.take() {
                    let _ = backend.close_file(f).await;
                }
                return Err(JournalError::CorruptData(format!(
                    "indexed tagged WAL frame mismatch for `{}` at seq {}",
                    loc.persistence_id, loc.seq_nr
                )));
            }
            let tags: Vec<String> = decoded.tags().map(String::from).collect();
            results.push(TaggedEventEnvelope {
                offset: ProjectionOffset::new(loc.segment_id, loc.offset),
                persistence_id: loc.persistence_id,
                seq_nr: decoded.seq_nr,
                timestamp_ns: decoded.timestamp_ns,
                tags,
                event: decoded.payload.to_vec(),
            });
        }

        if let Some((_, file)) = current_seg.take() {
            let _ = backend.close_file(file).await;
        }
        Ok(results)
    }

    /// Returns all entity [`PersistenceId`]s currently indexed in this shard WAL.
    #[must_use]
    pub fn persistence_ids(&self) -> Vec<PersistenceId> {
        self.inner
            .state
            .borrow()
            .index
            .entities
            .keys()
            .map(|k| PersistenceId::new(k.clone()))
            .collect()
    }

    /// Returns `(deleted_to, last_seq_nr)` sequence watermarks for `id`.
    #[inline]
    #[must_use]
    pub fn entity_watermarks(&self, id: &PersistenceId) -> (u64, u64) {
        let s = self.inner.state.borrow();
        (s.index.deleted_to(id), s.index.last_seq_nr(id))
    }

    /// Exports all WAL entities whose [`PersistenceId`] matches `predicate` after flushing
    /// pending shard writes, preserving exact sequence numbers, timestamps, and retention
    /// watermarks for cross-node tablet state migration.
    pub async fn export_matching_entities<P>(
        &self,
        predicate: P,
    ) -> Result<Vec<TabletWalEntityTransfer>, JournalError>
    where
        P: Fn(&PersistenceId) -> bool,
    {
        self.flush().await?;
        let targets: Vec<(PersistenceId, u64)> = {
            let s = self.inner.state.borrow();
            s.index
                .entities
                .iter()
                .filter_map(|(id, ent)| {
                    let pid = PersistenceId::new(id.clone());
                    if predicate(&pid) {
                        Some((pid, ent.deleted_to))
                    } else {
                        None
                    }
                })
                .collect()
        };

        let mut exported = Vec::with_capacity(targets.len());
        for (id, deleted_to) in targets {
            let raw = self.load_raw(&id, deleted_to.saturating_add(1)).await?;
            let events = raw
                .into_iter()
                .map(|(seq_nr, timestamp_ns, payload)| TabletWalEventTransfer {
                    seq_nr,
                    timestamp_ns,
                    payload,
                })
                .collect();
            exported.push(TabletWalEntityTransfer {
                persistence_id: id.as_str().to_owned(),
                deleted_to,
                events,
            });
        }
        Ok(exported)
    }

    /// Durably imports an entity's retention watermark (`deleted_to`) and raw WAL events
    /// into this shard WAL via the group-commit flusher with mandatory `sync_data`.
    pub async fn import_entity_state(
        &self,
        id: &PersistenceId,
        deleted_to: u64,
        events: Vec<TabletWalEventTransfer>,
    ) -> Result<u64, JournalError> {
        let (reply, rx) = LocalReplyTo::channel();
        let waker = {
            let mut s = self.inner.state.borrow_mut();
            if s.closed || s.flusher_exited {
                return Err(JournalError::Closed);
            }
            s.push_cmd(WalCmd::ImportEntity {
                id: id.clone(),
                deleted_to,
                events,
                reply,
            })
        };
        if let Some(w) = waker {
            w.wake();
        }
        rx.await.map_err(|_| JournalError::Closed)?
    }

    /// Loads raw event payloads for `id` with `seq_nr >= from_seq_nr` from WAL segments.
    pub async fn load_raw(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> Result<Vec<(u64, u64, Vec<u8>)>, JournalError> {
        let (locs, dir_path, max_frame_bytes) = {
            let s = self.inner.state.borrow();
            let locs: Vec<WalFrameLoc> = s
                .index
                .entities
                .get(id.as_str())
                .map(|ent| {
                    ent.records
                        .iter()
                        .copied()
                        .filter(|r| r.seq_nr >= from_seq_nr)
                        .collect()
                })
                .unwrap_or_default();
            (locs, s.dir_path.clone(), s.config.max_frame_bytes)
        };

        if locs.is_empty() {
            return Ok(Vec::new());
        }

        let backend = &self.inner.backend;
        let mut results = Vec::with_capacity(locs.len());
        let mut current_seg: Option<(u64, B::File)> = None;

        for loc in locs {
            let need_open = current_seg
                .as_ref()
                .is_none_or(|(seg_id, _)| *seg_id != loc.segment_id);
            if need_open {
                if let Some((_, old_file)) = current_seg.take() {
                    let _ = backend.close_file(old_file).await;
                }
                let path = segment_path(&dir_path, loc.segment_id);
                let file = backend.open_ro(&path).await?;
                current_seg = Some((loc.segment_id, file));
            }

            let file = &current_seg.as_ref().expect("segment opened").1;
            let raw = match backend.read_exact_at(file, loc.offset, loc.len).await {
                Ok(buf) => buf,
                Err(err) => {
                    if let Some((_, f)) = current_seg.take() {
                        let _ = backend.close_file(f).await;
                    }
                    return Err(err);
                }
            };

            let decoded = match decode_single_frame(&raw, loc.offset as usize, max_frame_bytes) {
                Ok(frame) => frame,
                Err(err) => {
                    if let Some((_, f)) = current_seg.take() {
                        let _ = backend.close_file(f).await;
                    }
                    return Err(err.into());
                }
            };
            if decoded.persistence_id != id.as_str() || decoded.seq_nr != loc.seq_nr {
                if let Some((_, f)) = current_seg.take() {
                    let _ = backend.close_file(f).await;
                }
                return Err(JournalError::CorruptData(format!(
                    "indexed WAL frame mismatch for `{id}` at seq {}",
                    loc.seq_nr
                )));
            }
            results.push((decoded.seq_nr, decoded.timestamp_ns, decoded.payload.to_vec()));
        }

        if let Some((_, file)) = current_seg.take() {
            let _ = backend.close_file(file).await;
        }
        Ok(results)
    }
}

/// Typed [`EventJournal<E>`] and [`TaggedEventStream<E>`] view over a shared per-shard [`LocalWal<B>`].
pub struct TypedWalJournal<B: LocalWalBackend, E, C> {
    wal: LocalWal<B>,
    codec: C,
    _marker: PhantomData<fn(E)>,
}

impl<B: LocalWalBackend, E, C: Clone> Clone for TypedWalJournal<B, E, C> {
    fn clone(&self) -> Self {
        Self {
            wal: self.wal.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<B: LocalWalBackend, E, C: fmt::Debug> fmt::Debug for TypedWalJournal<B, E, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedWalJournal")
            .field("wal", &self.wal)
            .field("codec", &self.codec)
            .finish()
    }
}

impl<B: LocalWalBackend, E, C> TypedWalJournal<B, E, C> {
    /// Returns a reference to the underlying shard [`LocalWal<B>`].
    #[inline]
    #[must_use]
    pub fn wal(&self) -> &LocalWal<B> {
        &self.wal
    }
}

impl<B: LocalWalBackend, E: 'static, C: Codec<E> + 'static> EventJournal<E>
    for TypedWalJournal<B, E, C>
{
    async fn load_events(
        &self,
        id: &PersistenceId,
        from_seq_nr: u64,
    ) -> Result<Vec<EventEnvelope<E>>, JournalError> {
        let raw_list = self.wal.load_raw(id, from_seq_nr).await?;
        let mut out = Vec::with_capacity(raw_list.len());
        for (seq_nr, timestamp_ns, payload) in raw_list {
            let event = self.codec.decode(&payload)?;
            out.push(EventEnvelope {
                persistence_id: id.clone(),
                seq_nr,
                timestamp_ns,
                event,
            });
        }
        Ok(out)
    }

    async fn append_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
    ) -> Result<u64, JournalError> {
        let mut payloads = Vec::with_capacity(events.len());
        for ev in events {
            let mut buf = Vec::new();
            self.codec.encode(ev, &mut buf)?;
            payloads.push(buf);
        }
        self.wal.append_raw(id, expected_seq_nr, payloads).await
    }

    async fn append_tagged_events(
        &self,
        id: &PersistenceId,
        expected_seq_nr: u64,
        events: &[E],
        tags: &[Vec<String>],
    ) -> Result<u64, JournalError> {
        let mut entries = Vec::with_capacity(events.len());
        for (idx, ev) in events.iter().enumerate() {
            let mut buf = Vec::new();
            self.codec.encode(ev, &mut buf)?;
            let ev_tags = tags.get(idx).cloned().unwrap_or_default();
            entries.push((ev_tags, buf));
        }
        self.wal
            .append_tagged_raw(id, expected_seq_nr, entries)
            .await
    }

    async fn delete_events_to(
        &self,
        id: &PersistenceId,
        to_seq_nr: u64,
    ) -> Result<(), JournalError> {
        self.wal.delete_events_to(id, to_seq_nr).await
    }
}

impl<B: LocalWalBackend, E: 'static, C: Codec<E> + 'static> TaggedEventStream<E>
    for TypedWalJournal<B, E, C>
{
    async fn load_events_by_tag(
        &self,
        tag: &str,
        after_offset: Option<ProjectionOffset>,
        limit: usize,
    ) -> Result<Vec<TaggedEventEnvelope<E>>, JournalError> {
        let raw_list = self.wal.load_tagged_raw(tag, after_offset, limit).await?;
        let mut out = Vec::with_capacity(raw_list.len());
        for raw in raw_list {
            let event = self.codec.decode(&raw.event)?;
            out.push(TaggedEventEnvelope {
                offset: raw.offset,
                persistence_id: raw.persistence_id,
                seq_nr: raw.seq_nr,
                timestamp_ns: raw.timestamp_ns,
                tags: raw.tags,
                event,
            });
        }
        Ok(out)
    }
}

enum StagedFrames {
    SingleUntagged {
        rel_offset: usize,
        len: usize,
        seq_nr: u64,
    },
    Many(Vec<(usize, usize, u64, Vec<String>)>),
}

struct StagedAppend {
    id: PersistenceId,
    new_seq: u64,
    frames: StagedFrames,
    reply: LocalReplyTo<Result<u64, JournalError>>,
}

struct StagedDelete {
    id: PersistenceId,
    to_seq_nr: u64,
    reply: Option<LocalReplyTo<Result<(), JournalError>>>,
}

fn estimate_batch_bytes(batch: &[WalCmd]) -> usize {
    let mut total = 0usize;
    for cmd in batch {
        match cmd {
            WalCmd::AppendUntagged { id, payloads, .. } => {
                let per_header = 28 + id.as_str().len();
                for p in payloads {
                    total = total.saturating_add(per_header + p.len());
                }
            }
            WalCmd::Append { id, entries, .. } => {
                let per_header = 32 + id.as_str().len();
                for (tags, p) in entries {
                    let tag_bytes: usize = tags.iter().map(|t| 2 + t.len()).sum();
                    total = total.saturating_add(per_header + tag_bytes + p.len());
                }
            }
            WalCmd::DeleteTo { id, .. } => {
                total = total.saturating_add(28 + id.as_str().len());
            }
            WalCmd::ImportEntity { id, events, .. } => {
                let per_header = 28 + id.as_str().len();
                for ev in events {
                    total = total.saturating_add(per_header + ev.payload.len());
                }
            }
            WalCmd::Flush { .. } | WalCmd::Prune { .. } | WalCmd::Close { .. } => {}
        }
    }
    total
}

async fn flusher_loop<B: LocalWalBackend>(
    backend: B,
    state: Rc<RefCell<WalSharedState>>,
    mut active_file: B::File,
    mut active_segment_id: u64,
    mut write_offset: u64,
) {
    let mut last_sync = Instant::now();
    let mut dirty_since_sync = false;

    let mut batch: Vec<WalCmd> = Vec::new();
    let mut staged: Vec<StagedAppend> = Vec::new();
    let mut staged_deletes: Vec<StagedDelete> = Vec::new();
    let mut flush_replies: Vec<LocalReplyTo<Result<(), JournalError>>> = Vec::new();
    let mut prune_replies: Vec<LocalReplyTo<Result<usize, JournalError>>> = Vec::new();
    let mut close_replies: Vec<LocalReplyTo<Result<(), JournalError>>> = Vec::new();
    let mut immediate_errors: Vec<(LocalReplyTo<Result<u64, JournalError>>, JournalError)> =
        Vec::new();
    let mut immediate_ok_seqs: Vec<(LocalReplyTo<Result<u64, JournalError>>, u64)> = Vec::new();
    let mut immediate_delete_errors: Vec<(LocalReplyTo<Result<(), JournalError>>, JournalError)> =
        Vec::new();
    let mut tentative_seq: BTreeMap<String, u64> = BTreeMap::new();
    let mut tentative_del: BTreeMap<String, u64> = BTreeMap::new();
    let mut success_replies: Vec<(LocalReplyTo<Result<u64, JournalError>>, u64)> = Vec::new();
    let mut delete_replies: Vec<LocalReplyTo<Result<(), JournalError>>> = Vec::new();

    loop {
        batch.clear();
        let has_work = poll_fn(|cx| {
            let mut s = state.borrow_mut();
            if !s.queue.is_empty() {
                let cap = s.config.max_batch_ops;
                let want = s.queue.len().min(cap);
                batch.reserve(want);
                while batch.len() < cap {
                    if let Some(cmd) = s.queue.pop_front() {
                        let is_close = matches!(cmd, WalCmd::Close { .. });
                        batch.push(cmd);
                        if is_close {
                            break;
                        }
                    } else {
                        break;
                    }
                }
                return Poll::Ready(true);
            }
            if s.closed {
                return Poll::Ready(false);
            }
            if s.flusher_waker
                .as_ref()
                .is_none_or(|w| !w.will_wake(cx.waker()))
            {
                s.flusher_waker = Some(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;

        if !has_work {
            break;
        }

        let config = state.borrow().config;
        let track_tentative = batch.len() > 1;
        let est_bytes = estimate_batch_bytes(&batch);

        staged.clear();
        staged_deletes.clear();
        let mut batch_buf: Vec<u8> = Vec::with_capacity(est_bytes);
        flush_replies.clear();
        prune_replies.clear();
        close_replies.clear();
        immediate_errors.clear();
        immediate_ok_seqs.clear();
        immediate_delete_errors.clear();
        if track_tentative {
            tentative_seq.clear();
            tentative_del.clear();
        }
        let mut force_sync = false;

        {
            let s = state.borrow();
            let ts = now_unix_nanos();

            for cmd in batch.drain(..) {
                match cmd {
                    WalCmd::AppendUntagged {
                        id,
                        expected_seq_nr,
                        payloads,
                        reply,
                    } => {
                        let current_seq = if track_tentative {
                            tentative_seq
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.last_seq_nr(&id))
                        } else {
                            s.index.last_seq_nr(&id)
                        };
                        if current_seq != expected_seq_nr {
                            immediate_errors.push((
                                reply,
                                JournalError::SequenceConflict {
                                    persistence_id: id,
                                    expected: expected_seq_nr,
                                    actual: current_seq,
                                },
                            ));
                            continue;
                        }

                        if payloads.len() == 1 {
                            let seq = current_seq.saturating_add(1);
                            let rel_offset = batch_buf.len();
                            match encode_event_frame(
                                id.as_str(),
                                seq,
                                ts,
                                &payloads[0],
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(frame_len) => {
                                    if track_tentative {
                                        if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                            *slot = seq;
                                        } else {
                                            tentative_seq.insert(String::from(id.as_str()), seq);
                                        }
                                    }
                                    staged.push(StagedAppend {
                                        id,
                                        new_seq: seq,
                                        frames: StagedFrames::SingleUntagged {
                                            rel_offset,
                                            len: frame_len,
                                            seq_nr: seq,
                                        },
                                        reply,
                                    });
                                }
                                Err(err) => {
                                    batch_buf.truncate(rel_offset);
                                    immediate_errors.push((reply, err.into()));
                                }
                            }
                            continue;
                        }

                        let cmd_buf_start = batch_buf.len();
                        let mut frames = Vec::with_capacity(payloads.len());
                        let mut seq = current_seq;
                        let mut encode_err: Option<JournalError> = None;

                        for payload in payloads {
                            seq = seq.saturating_add(1);
                            let rel_offset = batch_buf.len();
                            match encode_event_frame(
                                id.as_str(),
                                seq,
                                ts,
                                &payload,
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(frame_len) => {
                                    frames.push((rel_offset, frame_len, seq, Vec::new()));
                                }
                                Err(err) => {
                                    batch_buf.truncate(cmd_buf_start);
                                    encode_err = Some(err.into());
                                    break;
                                }
                            }
                        }

                        if let Some(err) = encode_err {
                            immediate_errors.push((reply, err));
                        } else {
                            if track_tentative {
                                if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                    *slot = seq;
                                } else {
                                    tentative_seq.insert(String::from(id.as_str()), seq);
                                }
                            }
                            staged.push(StagedAppend {
                                id,
                                new_seq: seq,
                                frames: StagedFrames::Many(frames),
                                reply,
                            });
                        }
                    }
                    WalCmd::Append {
                        id,
                        expected_seq_nr,
                        entries,
                        reply,
                    } => {
                        let current_seq = if track_tentative {
                            tentative_seq
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.last_seq_nr(&id))
                        } else {
                            s.index.last_seq_nr(&id)
                        };
                        if current_seq != expected_seq_nr {
                            immediate_errors.push((
                                reply,
                                JournalError::SequenceConflict {
                                    persistence_id: id,
                                    expected: expected_seq_nr,
                                    actual: current_seq,
                                },
                            ));
                            continue;
                        }

                        let cmd_buf_start = batch_buf.len();
                        let mut frames = Vec::with_capacity(entries.len());
                        let mut seq = current_seq;
                        let mut encode_err: Option<JournalError> = None;

                        for (tags, payload) in entries {
                            seq = seq.saturating_add(1);
                            let rel_offset = batch_buf.len();
                            match encode_tagged_event_frame(
                                id.as_str(),
                                seq,
                                ts,
                                &tags,
                                &payload,
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(frame_len) => {
                                    frames.push((rel_offset, frame_len, seq, tags));
                                }
                                Err(err) => {
                                    batch_buf.truncate(cmd_buf_start);
                                    encode_err = Some(err.into());
                                    break;
                                }
                            }
                        }

                        if let Some(err) = encode_err {
                            immediate_errors.push((reply, err));
                        } else {
                            if track_tentative {
                                if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                    *slot = seq;
                                } else {
                                    tentative_seq.insert(String::from(id.as_str()), seq);
                                }
                            }
                            staged.push(StagedAppend {
                                id,
                                new_seq: seq,
                                frames: StagedFrames::Many(frames),
                                reply,
                            });
                        }
                    }
                    WalCmd::DeleteTo {
                        id,
                        to_seq_nr,
                        reply,
                    } => {
                        match encode_delete_marker_frame(
                            id.as_str(),
                            to_seq_nr,
                            ts,
                            config.max_frame_bytes,
                            &mut batch_buf,
                        ) {
                            Ok(_) => {
                                if track_tentative {
                                    let current_seq = tentative_seq
                                        .get(id.as_str())
                                        .copied()
                                        .unwrap_or_else(|| s.index.last_seq_nr(&id));
                                    if to_seq_nr > current_seq {
                                        if let Some(slot) = tentative_seq.get_mut(id.as_str()) {
                                            *slot = to_seq_nr;
                                        } else {
                                            tentative_seq
                                                .insert(String::from(id.as_str()), to_seq_nr);
                                        }
                                    }
                                    let current_del = tentative_del
                                        .get(id.as_str())
                                        .copied()
                                        .unwrap_or_else(|| s.index.deleted_to(&id));
                                    if to_seq_nr > current_del {
                                        if let Some(slot) = tentative_del.get_mut(id.as_str()) {
                                            *slot = to_seq_nr;
                                        } else {
                                            tentative_del
                                                .insert(String::from(id.as_str()), to_seq_nr);
                                        }
                                    }
                                }
                                staged_deletes.push(StagedDelete {
                                    id,
                                    to_seq_nr,
                                    reply: Some(reply),
                                });
                            }
                            Err(err) => {
                                immediate_delete_errors.push((reply, err.into()));
                            }
                        }
                    }
                    WalCmd::ImportEntity {
                        id,
                        deleted_to,
                        mut events,
                        reply,
                    } => {
                        events.sort_by_key(|ev| ev.seq_nr);
                        let mut cur_seq = if track_tentative {
                            tentative_seq
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.last_seq_nr(&id))
                        } else {
                            s.index.last_seq_nr(&id)
                        };
                        let mut cur_del = if track_tentative {
                            tentative_del
                                .get(id.as_str())
                                .copied()
                                .unwrap_or_else(|| s.index.deleted_to(&id))
                        } else {
                            s.index.deleted_to(&id)
                        };

                        let cmd_buf_start = batch_buf.len();
                        let mut pending_dels: Vec<u64> = Vec::new();
                        let mut frames: Vec<(usize, usize, u64, Vec<String>)> = Vec::new();
                        let mut encode_err: Option<JournalError> = None;

                        if deleted_to > cur_del {
                            match encode_delete_marker_frame(
                                id.as_str(),
                                deleted_to,
                                ts,
                                config.max_frame_bytes,
                                &mut batch_buf,
                            ) {
                                Ok(_) => {
                                    cur_del = deleted_to;
                                    if deleted_to > cur_seq {
                                        cur_seq = deleted_to;
                                    }
                                    pending_dels.push(deleted_to);
                                }
                                Err(err) => {
                                    batch_buf.truncate(cmd_buf_start);
                                    encode_err = Some(err.into());
                                }
                            }
                        }

                        if encode_err.is_none() {
                            for ev in &events {
                                if ev.seq_nr <= cur_seq {
                                    continue;
                                }
                                let expected_next = cur_seq.saturating_add(1);
                                if ev.seq_nr > expected_next {
                                    let gap_to = ev.seq_nr.saturating_sub(1);
                                    match encode_delete_marker_frame(
                                        id.as_str(),
                                        gap_to,
                                        ev.timestamp_ns,
                                        config.max_frame_bytes,
                                        &mut batch_buf,
                                    ) {
                                        Ok(_) => {
                                            if gap_to > cur_del {
                                                cur_del = gap_to;
                                            }
                                            cur_seq = gap_to;
                                            pending_dels.push(gap_to);
                                        }
                                        Err(err) => {
                                            batch_buf.truncate(cmd_buf_start);
                                            encode_err = Some(err.into());
                                            break;
                                        }
                                    }
                                }
                                let rel_offset = batch_buf.len();
                                match encode_event_frame(
                                    id.as_str(),
                                    ev.seq_nr,
                                    ev.timestamp_ns,
                                    &ev.payload,
                                    config.max_frame_bytes,
                                    &mut batch_buf,
                                ) {
                                    Ok(frame_len) => {
                                        frames.push((rel_offset, frame_len, ev.seq_nr, Vec::new()));
                                        cur_seq = ev.seq_nr;
                                    }
                                    Err(err) => {
                                        batch_buf.truncate(cmd_buf_start);
                                        encode_err = Some(err.into());
                                        break;
                                    }
                                }
                            }
                        }

                        if let Some(err) = encode_err {
                            immediate_errors.push((reply, err));
                        } else if pending_dels.is_empty() && frames.is_empty() {
                            immediate_ok_seqs.push((reply, cur_seq));
                        } else {
                            force_sync = true;
                            if track_tentative {
                                tentative_seq.insert(String::from(id.as_str()), cur_seq);
                                tentative_del.insert(String::from(id.as_str()), cur_del);
                            }
                            for del_to in pending_dels {
                                staged_deletes.push(StagedDelete {
                                    id: id.clone(),
                                    to_seq_nr: del_to,
                                    reply: None,
                                });
                            }
                            staged.push(StagedAppend {
                                id,
                                new_seq: cur_seq,
                                frames: StagedFrames::Many(frames),
                                reply,
                            });
                        }
                    }
                    WalCmd::Flush { reply } => flush_replies.push(reply),
                    WalCmd::Prune { reply } => prune_replies.push(reply),
                    WalCmd::Close { reply } => close_replies.push(reply),
                }
            }
        }

        for (reply, err) in immediate_errors.drain(..) {
            let _ = reply.send(Err(err));
        }
        for (reply, seq) in immediate_ok_seqs.drain(..) {
            let _ = reply.send(Ok(seq));
        }
        for (reply, err) in immediate_delete_errors.drain(..) {
            let _ = reply.send(Err(err));
        }

        let mut io_failure: Option<JournalError> = None;

        if !batch_buf.is_empty() {
            let need_rotate = write_offset > WAL_SEGMENT_HEADER_LEN as u64
                && write_offset.saturating_add(batch_buf.len() as u64) > config.segment_size_bytes;

            if need_rotate {
                let dir_path = state.borrow().dir_path.clone();
                let rotate_res: Result<(B::File, u64), JournalError> = async {
                    if dirty_since_sync {
                        backend.sync_data(&active_file).await?;
                        state.borrow_mut().metrics.fdatasyncs += 1;
                    }
                    let next_seg_id = active_segment_id.saturating_add(1);
                    let next_path = segment_path(&dir_path, next_seg_id);
                    let next_file = create_segment_file(
                        &backend,
                        &next_path,
                        config.sync_dir_on_rotate,
                        &dir_path,
                    )
                    .await?;
                    Ok((next_file, next_seg_id))
                }
                .await;

                match rotate_res {
                    Ok((next_file, next_seg_id)) => {
                        let old_file = core::mem::replace(&mut active_file, next_file);
                        let _ = backend.close_file(old_file).await;
                        active_segment_id = next_seg_id;
                        write_offset = WAL_SEGMENT_HEADER_LEN as u64;
                        dirty_since_sync = false;
                        last_sync = Instant::now();
                        state.borrow_mut().metrics.rotations += 1;
                    }
                    Err(err) => {
                        io_failure = Some(err);
                    }
                }
            }

            if io_failure.is_none() {
                let base_offset = write_offset;
                let total_bytes = batch_buf.len() as u64;
                if let Err(err) = backend.write_all_at(&active_file, base_offset, batch_buf).await {
                    let _ = backend.truncate(&active_file, base_offset).await;
                    io_failure = Some(err);
                } else {
                    dirty_since_sync = true;
                    let must_sync = force_sync
                        || !flush_replies.is_empty()
                        || !close_replies.is_empty()
                        || match config.sync_policy {
                            SyncPolicy::EveryBatch => true,
                            SyncPolicy::Periodic(interval) => last_sync.elapsed() >= interval,
                            SyncPolicy::None => false,
                        };

                    if must_sync {
                        match backend.sync_data(&active_file).await {
                            Ok(()) => {
                                dirty_since_sync = false;
                                last_sync = Instant::now();
                                state.borrow_mut().metrics.fdatasyncs += 1;
                            }
                            Err(err) => {
                                io_failure = Some(err);
                            }
                        }
                    }

                    if io_failure.is_none() {
                        write_offset = base_offset.saturating_add(total_bytes);
                        let mut frame_count = 0u64;
                        success_replies.clear();
                        delete_replies.clear();

                        {
                            let mut s = state.borrow_mut();
                            for item in staged.drain(..) {
                                match item.frames {
                                    StagedFrames::SingleUntagged {
                                        rel_offset,
                                        len,
                                        seq_nr,
                                    } => {
                                        frame_count += 1;
                                        let abs_offset =
                                            base_offset.saturating_add(rel_offset as u64);
                                        s.index.record_frame_str(
                                            item.id.as_str(),
                                            WalFrameLoc {
                                                segment_id: active_segment_id,
                                                offset: abs_offset,
                                                len,
                                                seq_nr,
                                            },
                                        );
                                    }
                                    StagedFrames::Many(frames) => {
                                        for (rel_off, len, seq_nr, tags) in frames {
                                            frame_count += 1;
                                            let abs_offset =
                                                base_offset.saturating_add(rel_off as u64);
                                            s.index.record_frame_str(
                                                item.id.as_str(),
                                                WalFrameLoc {
                                                    segment_id: active_segment_id,
                                                    offset: abs_offset,
                                                    len,
                                                    seq_nr,
                                                },
                                            );
                                            if !tags.is_empty() {
                                                s.index.record_tagged_frame(
                                                    &tags,
                                                    TaggedWalLoc {
                                                        segment_id: active_segment_id,
                                                        offset: abs_offset,
                                                        len,
                                                        seq_nr,
                                                        persistence_id: item.id.clone(),
                                                    },
                                                );
                                            }
                                        }
                                    }
                                }
                                success_replies.push((item.reply, item.new_seq));
                            }
                            for del in staged_deletes.drain(..) {
                                s.index.record_delete_marker_str(
                                    del.id.as_str(),
                                    del.to_seq_nr,
                                    active_segment_id,
                                );
                                if let Some(reply) = del.reply {
                                    delete_replies.push(reply);
                                }
                            }
                            s.metrics.append_requests += success_replies.len() as u64;
                            s.metrics.frames_written += frame_count;
                            s.metrics.bytes_written += total_bytes;
                            s.metrics.flushes += 1;
                        }

                        for (reply, seq) in success_replies.drain(..) {
                            let _ = reply.send(Ok(seq));
                        }
                        for reply in delete_replies.drain(..) {
                            let _ = reply.send(Ok(()));
                        }
                    }
                }
            }

            if let Some(err) = &io_failure {
                for item in staged.drain(..) {
                    let _ = item.reply.send(Err(err.clone()));
                }
                for del in staged_deletes.drain(..) {
                    if let Some(reply) = del.reply {
                        let _ = reply.send(Err(err.clone()));
                    }
                }
            }
        } else if (!flush_replies.is_empty() || !close_replies.is_empty()) && dirty_since_sync {
            match backend.sync_data(&active_file).await {
                Ok(()) => {
                    dirty_since_sync = false;
                    last_sync = Instant::now();
                    state.borrow_mut().metrics.fdatasyncs += 1;
                }
                Err(err) => {
                    io_failure = Some(err);
                }
            }
        }

        for reply in flush_replies.drain(..) {
            match &io_failure {
                Some(err) => {
                    let _ = reply.send(Err(err.clone()));
                }
                None => {
                    let _ = reply.send(Ok(()));
                }
            }
        }

        if !prune_replies.is_empty() {
            let (prunable, dir_path) = {
                let s = state.borrow();
                (
                    s.index.collect_prunable_segments(active_segment_id),
                    s.dir_path.clone(),
                )
            };
            let mut removed_count = 0usize;
            let mut prune_err: Option<JournalError> = None;

            for seg_id in prunable {
                let path = segment_path(&dir_path, seg_id);
                match backend.remove_file(&path).await {
                    Ok(()) => {
                        let mut s = state.borrow_mut();
                        s.index.remove_pruned_segment(seg_id);
                        s.metrics.segments_pruned += 1;
                        removed_count += 1;
                    }
                    Err(err) => {
                        prune_err = Some(err);
                        break;
                    }
                }
            }

            for reply in prune_replies.drain(..) {
                match &prune_err {
                    Some(err) => {
                        let _ = reply.send(Err(err.clone()));
                    }
                    None => {
                        let _ = reply.send(Ok(removed_count));
                    }
                }
            }
        }

        if !close_replies.is_empty() {
            let close_res = match io_failure {
                Some(err) => Err(err),
                None => Ok(()),
            };
            let _ = backend.close_file(active_file).await;
            let pending_after_close = {
                let mut s = state.borrow_mut();
                s.closed = true;
                s.flusher_exited = true;
                s.flusher_waker = None;
                s.queue.drain(..).collect::<Vec<_>>()
            };
            for reply in close_replies.drain(..) {
                let _ = reply.send(close_res.clone());
            }
            fail_remaining_cmds(pending_after_close);
            return;
        }
    }

    if dirty_since_sync {
        let _ = backend.sync_data(&active_file).await;
    }
    let _ = backend.close_file(active_file).await;
    let remaining = {
        let mut s = state.borrow_mut();
        s.closed = true;
        s.flusher_exited = true;
        s.flusher_waker = None;
        s.queue.drain(..).collect::<Vec<_>>()
    };
    fail_remaining_cmds(remaining);
}

fn fail_remaining_cmds(cmds: Vec<WalCmd>) {
    for cmd in cmds {
        match cmd {
            WalCmd::AppendUntagged { reply, .. } | WalCmd::Append { reply, .. } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::DeleteTo { reply, .. } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::ImportEntity { reply, .. } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::Flush { reply } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::Prune { reply } => {
                let _ = reply.send(Err(JournalError::Closed));
            }
            WalCmd::Close { reply } => {
                let _ = reply.send(Ok(()));
            }
        }
    }
}

/// Atomic local snapshot store writing checksummed snapshots via
/// `write(.tmp) -> sync_data -> rename -> sync_dir`, backed by [`LocalWalBackend`].
#[derive(Clone, Debug)]
pub struct LocalSnapshotStore<B: LocalWalBackend> {
    backend: B,
    dir_path: PathBuf,
    max_snapshot_bytes: usize,
    sync_dir: bool,
}

impl<B: LocalWalBackend + Default> LocalSnapshotStore<B> {
    /// Opens (creating if needed) a snapshot directory using `B::default()`.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        Self::open_with(B::default(), dir).await
    }
}

impl<B: LocalWalBackend> LocalSnapshotStore<B> {
    /// Opens (creating if needed) a snapshot directory using `backend`.
    pub async fn open_with(backend: B, dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        backend.create_dir_all(&dir_path).await?;
        Ok(Self {
            backend,
            dir_path,
            max_snapshot_bytes: DEFAULT_MAX_FRAME_BYTES,
            sync_dir: true,
        })
    }

    /// Configures the maximum snapshot body size in bytes.
    #[must_use]
    pub const fn with_max_snapshot_bytes(mut self, bytes: usize) -> Self {
        self.max_snapshot_bytes = bytes;
        self
    }

    /// Configures whether directory metadata is synced after atomic rename.
    #[must_use]
    pub const fn with_sync_dir(mut self, enabled: bool) -> Self {
        self.sync_dir = enabled;
        self
    }

    /// Wraps this snapshot store with a typed [`Codec<S>`] implementing [`SnapshotStore<S>`].
    pub fn typed<S, C>(&self, codec: C) -> TypedSnapshotStore<B, S, C>
    where
        S: 'static,
        C: Codec<S> + 'static,
    {
        TypedSnapshotStore {
            store: self.clone(),
            codec,
            _marker: PhantomData,
        }
    }

    /// Atomically persists a raw snapshot payload for `id` at `seq_nr`.
    pub async fn save_raw(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        payload: &[u8],
    ) -> Result<(), JournalError> {
        self.save_raw_with_timestamp(id, seq_nr, now_unix_nanos(), payload)
            .await
    }

    async fn save_raw_with_timestamp(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        timestamp_ns: u64,
        payload: &[u8],
    ) -> Result<(), JournalError> {
        let stem = snapshot_filename_stem(id.as_str());
        let tmp_path = self.dir_path.join(format!("{stem}.snap.tmp"));
        let final_path = self.dir_path.join(format!("{stem}.snap"));

        let mut encoded = Vec::new();
        encode_snapshot(
            id.as_str(),
            seq_nr,
            timestamp_ns,
            payload,
            self.max_snapshot_bytes,
            &mut encoded,
        )?;

        self.backend
            .atomic_write_file(&self.dir_path, &tmp_path, &final_path, encoded, self.sync_dir)
            .await
    }

    /// Exports all valid checksummed snapshots whose [`PersistenceId`] matches `predicate`.
    pub async fn export_matching_snapshots<P>(
        &self,
        predicate: P,
    ) -> Result<Vec<TabletSnapshotTransfer>, JournalError>
    where
        P: Fn(&PersistenceId) -> bool,
    {
        let mut names: Vec<String> = self
            .backend
            .list_dir_names(&self.dir_path)
            .await?
            .into_iter()
            .filter(|name| name.ends_with(".snap"))
            .collect();
        names.sort();

        let mut exported = Vec::new();
        for name in names {
            let path = self.dir_path.join(name);
            let Some(raw) = self.backend.read_optional_file(&path).await? else {
                continue;
            };
            let decoded = decode_snapshot(&raw, self.max_snapshot_bytes)?;
            let pid = PersistenceId::try_new(decoded.persistence_id)
                .map_err(|e| JournalError::CorruptData(e.to_string()))?;
            if predicate(&pid) {
                exported.push(TabletSnapshotTransfer {
                    persistence_id: pid.as_str().to_owned(),
                    seq_nr: decoded.seq_nr,
                    timestamp_ns: decoded.timestamp_ns,
                    payload: decoded.payload.to_vec(),
                });
            }
        }
        Ok(exported)
    }

    /// Monotonically and atomically imports a raw snapshot payload for `id`.
    pub async fn import_raw(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        timestamp_ns: u64,
        payload: &[u8],
    ) -> Result<bool, JournalError> {
        if let Some((existing_seq, _, _)) = self.load_raw(id).await?
            && existing_seq >= seq_nr
        {
            return Ok(false);
        }
        self.save_raw_with_timestamp(id, seq_nr, timestamp_ns, payload)
            .await?;
        Ok(true)
    }

    /// Loads and CRC32C-verifies the latest raw snapshot for `id`, or `Ok(None)` if absent.
    pub async fn load_raw(
        &self,
        id: &PersistenceId,
    ) -> Result<Option<(u64, u64, Vec<u8>)>, JournalError> {
        let stem = snapshot_filename_stem(id.as_str());
        let final_path = self.dir_path.join(format!("{stem}.snap"));

        let Some(raw) = self.backend.read_optional_file(&final_path).await? else {
            return Ok(None);
        };

        let decoded = decode_snapshot(&raw, self.max_snapshot_bytes)?;
        if decoded.persistence_id != id.as_str() {
            return Err(JournalError::CorruptData(format!(
                "snapshot persistence id mismatch: expected `{id}`, got `{}`",
                decoded.persistence_id
            )));
        }
        Ok(Some((
            decoded.seq_nr,
            decoded.timestamp_ns,
            decoded.payload.to_vec(),
        )))
    }
}

/// Typed [`SnapshotStore<S>`] view over a [`LocalSnapshotStore<B>`].
pub struct TypedSnapshotStore<B: LocalWalBackend, S, C> {
    store: LocalSnapshotStore<B>,
    codec: C,
    _marker: PhantomData<fn(S)>,
}

impl<B: LocalWalBackend, S, C: Clone> Clone for TypedSnapshotStore<B, S, C> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            codec: self.codec.clone(),
            _marker: PhantomData,
        }
    }
}

impl<B: LocalWalBackend, S, C: fmt::Debug> fmt::Debug for TypedSnapshotStore<B, S, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedSnapshotStore")
            .field("store", &self.store)
            .field("codec", &self.codec)
            .finish()
    }
}

impl<B: LocalWalBackend, S: 'static, C: Codec<S> + 'static> SnapshotStore<S>
    for TypedSnapshotStore<B, S, C>
{
    async fn load_latest(
        &self,
        id: &PersistenceId,
    ) -> Result<Option<SnapshotRecord<S>>, JournalError> {
        let Some((seq_nr, timestamp_ns, payload)) = self.store.load_raw(id).await? else {
            return Ok(None);
        };
        let state = self.codec.decode(&payload)?;
        Ok(Some(SnapshotRecord {
            persistence_id: id.clone(),
            seq_nr,
            timestamp_ns,
            state,
        }))
    }

    async fn save_snapshot(
        &self,
        id: &PersistenceId,
        seq_nr: u64,
        state: &S,
    ) -> Result<(), JournalError> {
        let mut payload = Vec::new();
        self.codec.encode(state, &mut payload)?;
        self.store.save_raw(id, seq_nr, &payload).await
    }
}

/// Atomic [`ProjectionOffsetStore`] writing CRC32C-verified 32-byte offset checkpoints via
/// `write(.tmp) -> sync_data -> rename -> sync_dir`, backed by [`LocalWalBackend`].
#[derive(Clone, Debug)]
pub struct LocalOffsetStore<B: LocalWalBackend> {
    backend: B,
    dir_path: PathBuf,
    sync_dir: bool,
}

impl<B: LocalWalBackend + Default> LocalOffsetStore<B> {
    /// Opens (creating if needed) an offset store directory using `B::default()`.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        Self::open_with(B::default(), dir).await
    }
}

impl<B: LocalWalBackend> LocalOffsetStore<B> {
    /// Opens (creating if needed) an offset store directory using `backend`.
    pub async fn open_with(backend: B, dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        backend.create_dir_all(&dir_path).await?;
        Ok(Self {
            backend,
            dir_path,
            sync_dir: true,
        })
    }

    /// Configures whether parent directory metadata is synced after atomic rename.
    #[must_use]
    pub const fn with_sync_dir(mut self, enabled: bool) -> Self {
        self.sync_dir = enabled;
        self
    }

    /// Returns the directory storing offset checkpoint files.
    #[must_use]
    pub fn dir_path(&self) -> &Path {
        &self.dir_path
    }
}

impl<B: LocalWalBackend> ProjectionOffsetStore for LocalOffsetStore<B> {
    async fn load_offset(
        &self,
        projection_name: &str,
    ) -> Result<Option<ProjectionOffset>, JournalError> {
        if projection_name.is_empty() {
            return Err(JournalError::CorruptData(String::from(
                "projection name must not be empty",
            )));
        }
        let stem = offset_filename_stem(projection_name);
        let final_path = self.dir_path.join(format!("{stem}.off"));
        let Some(raw) = self.backend.read_optional_file(&final_path).await? else {
            return Ok(None);
        };
        let (segment_id, position) = decode_offset_file(&raw)?;
        Ok(Some(ProjectionOffset::new(segment_id, position)))
    }

    async fn save_offset(
        &self,
        projection_name: &str,
        offset: ProjectionOffset,
    ) -> Result<(), JournalError> {
        if projection_name.is_empty() {
            return Err(JournalError::CorruptData(String::from(
                "projection name must not be empty",
            )));
        }
        let stem = offset_filename_stem(projection_name);
        let tmp_path = self.dir_path.join(format!("{stem}.off.tmp"));
        let final_path = self.dir_path.join(format!("{stem}.off"));
        let encoded = encode_offset_file(offset.segment_id, offset.position).to_vec();
        self.backend
            .atomic_write_file(&self.dir_path, &tmp_path, &final_path, encoded, self.sync_dir)
            .await
    }
}

struct ReminderLockState {
    locked: bool,
    waiters: VecDeque<Waker>,
    records: BTreeMap<(Vec<u8>, String), ReminderRecord>,
}

struct ReminderWriteGuard {
    state: Rc<RefCell<ReminderLockState>>,
}

impl Drop for ReminderWriteGuard {
    fn drop(&mut self) {
        let waiters: Vec<Waker> = {
            let mut s = self.state.borrow_mut();
            s.locked = false;
            s.waiters.drain(..).collect()
        };
        for w in waiters {
            w.wake();
        }
    }
}

/// Atomic shard-local [`ReminderStore`] persisting CRC32C-verified durable reminders via
/// `write(.tmp) -> sync_data -> rename -> sync_dir` with serialized concurrent write
/// protection, backed by [`LocalWalBackend`].
pub struct LocalReminderStore<B: LocalWalBackend> {
    backend: B,
    dir_path: PathBuf,
    sync_dir: bool,
    state: Rc<RefCell<ReminderLockState>>,
}

impl<B: LocalWalBackend> Clone for LocalReminderStore<B> {
    fn clone(&self) -> Self {
        Self {
            backend: self.backend.clone(),
            dir_path: self.dir_path.clone(),
            sync_dir: self.sync_dir,
            state: Rc::clone(&self.state),
        }
    }
}

impl<B: LocalWalBackend> fmt::Debug for LocalReminderStore<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalReminderStore")
            .field("dir_path", &self.dir_path)
            .field("count", &self.state.borrow().records.len())
            .finish()
    }
}

impl<B: LocalWalBackend + Default> LocalReminderStore<B> {
    /// Opens (creating if needed) a shard-local reminder store directory using `B::default()`.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        Self::open_with(B::default(), dir).await
    }
}

impl<B: LocalWalBackend> LocalReminderStore<B> {
    /// Opens (creating if needed) a shard-local reminder store directory using `backend`
    /// and loads any existing durable reminders from `reminders.bin`.
    pub async fn open_with(backend: B, dir: impl AsRef<Path>) -> Result<Self, JournalError> {
        let dir_path = dir.as_ref().to_path_buf();
        backend.create_dir_all(&dir_path).await?;
        let final_path = dir_path.join("reminders.bin");

        let mut records = BTreeMap::new();
        if let Some(raw) = backend.read_optional_file(&final_path).await? {
            for rec in decode_reminders_snapshot(&raw)? {
                records.insert((rec.entity_key.clone(), rec.name.clone()), rec);
            }
        }

        Ok(Self {
            backend,
            dir_path,
            sync_dir: true,
            state: Rc::new(RefCell::new(ReminderLockState {
                locked: false,
                waiters: VecDeque::new(),
                records,
            })),
        })
    }

    /// Configures whether parent directory metadata is synced after atomic rename.
    #[must_use]
    pub const fn with_sync_dir(mut self, enabled: bool) -> Self {
        self.sync_dir = enabled;
        self
    }

    /// Returns the directory containing `reminders.bin`.
    #[must_use]
    pub fn dir_path(&self) -> &Path {
        &self.dir_path
    }

    async fn acquire_write_lock(&self) -> ReminderWriteGuard {
        poll_fn(|cx| {
            let mut s = self.state.borrow_mut();
            if !s.locked {
                s.locked = true;
                Poll::Ready(())
            } else {
                if !s.waiters.iter().any(|w| w.will_wake(cx.waker())) {
                    s.waiters.push_back(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await;
        ReminderWriteGuard {
            state: Rc::clone(&self.state),
        }
    }

    async fn persist_records(&self, records: &[ReminderRecord]) -> Result<(), JournalError> {
        let tmp_path = self.dir_path.join("reminders.bin.tmp");
        let final_path = self.dir_path.join("reminders.bin");
        let mut encoded = Vec::new();
        encode_reminders_snapshot(records, &mut encoded)?;
        self.backend
            .atomic_write_file(&self.dir_path, &tmp_path, &final_path, encoded, self.sync_dir)
            .await
    }
}

impl<B: LocalWalBackend> ReminderStore for LocalReminderStore<B> {
    async fn load_all(&self) -> Result<Vec<ReminderRecord>, JournalError> {
        Ok(self.state.borrow().records.values().cloned().collect())
    }

    async fn upsert(&self, record: ReminderRecord) -> Result<(), JournalError> {
        record.validate()?;
        let _guard = self.acquire_write_lock().await;
        let key = (record.entity_key.clone(), record.name.clone());
        let proposed: Vec<ReminderRecord> = {
            let s = self.state.borrow();
            if !s.records.contains_key(&key) && s.records.len() >= MAX_REMINDERS_PER_STORE {
                return Err(JournalError::CorruptData(String::from(
                    "reminder store capacity exceeded",
                )));
            }
            let mut list: Vec<ReminderRecord> = s
                .records
                .iter()
                .filter(|(k, _)| *k != &key)
                .map(|(_, v)| v.clone())
                .collect();
            list.push(record.clone());
            list
        };
        self.persist_records(&proposed).await?;
        self.state.borrow_mut().records.insert(key, record);
        Ok(())
    }

    async fn remove(&self, entity_key: &[u8], name: &str) -> Result<bool, JournalError> {
        let _guard = self.acquire_write_lock().await;
        let key = (entity_key.to_vec(), String::from(name));
        let proposed: Option<Vec<ReminderRecord>> = {
            let s = self.state.borrow();
            if !s.records.contains_key(&key) {
                None
            } else {
                Some(
                    s.records
                        .iter()
                        .filter(|(k, _)| *k != &key)
                        .map(|(_, v)| v.clone())
                        .collect(),
                )
            }
        };
        let Some(proposed) = proposed else {
            return Ok(false);
        };
        self.persist_records(&proposed).await?;
        self.state.borrow_mut().records.remove(&key);
        Ok(true)
    }
}

/// Per-shard `!Send` persistence bundle pairing a shard's [`LocalWal<B>`] event journal with
/// its atomic [`LocalSnapshotStore<B>`].
#[derive(Clone, Debug)]
pub struct LocalWalBundle<B: LocalWalBackend> {
    wal: LocalWal<B>,
    snapshots: LocalSnapshotStore<B>,
}

impl<B: LocalWalBackend + Default> LocalWalBundle<B> {
    /// Opens a [`LocalWal<B>`] (`dir/wal`) and [`LocalSnapshotStore<B>`] (`dir/snaps`) using
    /// `B::default()`.
    pub async fn open(dir: impl AsRef<Path>, wal_config: WalConfig) -> Result<Self, JournalError> {
        Self::open_with(B::default(), dir, wal_config).await
    }
}

impl<B: LocalWalBackend> LocalWalBundle<B> {
    /// Opens a [`LocalWal<B>`] (`dir/wal`) and [`LocalSnapshotStore<B>`] (`dir/snaps`) using
    /// `backend`.
    pub async fn open_with(
        backend: B,
        dir: impl AsRef<Path>,
        wal_config: WalConfig,
    ) -> Result<Self, JournalError> {
        let base = dir.as_ref();
        let wal = LocalWal::open_with(backend.clone(), base.join("wal"), wal_config).await?;
        let snapshots = LocalSnapshotStore::open_with(backend, base.join("snaps")).await?;
        Ok(Self { wal, snapshots })
    }

    /// Wraps an already-opened [`LocalWal<B>`] and [`LocalSnapshotStore<B>`].
    #[must_use]
    pub const fn new(wal: LocalWal<B>, snapshots: LocalSnapshotStore<B>) -> Self {
        Self { wal, snapshots }
    }

    /// Returns a reference to the underlying shard-local [`LocalWal<B>`].
    #[inline]
    #[must_use]
    pub const fn wal(&self) -> &LocalWal<B> {
        &self.wal
    }

    /// Returns a reference to the underlying shard-local [`LocalSnapshotStore<B>`].
    #[inline]
    #[must_use]
    pub const fn snapshots(&self) -> &LocalSnapshotStore<B> {
        &self.snapshots
    }

    /// Creates a typed [`TypedWalJournal<B, E, C>`] sharing this bundle's WAL.
    #[inline]
    pub fn typed_journal<E: 'static, C: Codec<E> + Clone + 'static>(
        &self,
        codec: C,
    ) -> TypedWalJournal<B, E, C> {
        self.wal.typed(codec)
    }

    /// Creates a typed [`TypedSnapshotStore<B, S, C>`] sharing this bundle's snapshot store.
    #[inline]
    pub fn typed_snapshots<S: 'static, C: Codec<S> + Clone + 'static>(
        &self,
        codec: C,
    ) -> TypedSnapshotStore<B, S, C> {
        self.snapshots.typed(codec)
    }
}

fn segment_path(dir: &Path, seg_id: u64) -> PathBuf {
    dir.join(format!("wal-{seg_id:08}.log"))
}

fn parse_segment_id(file_name: &str) -> Option<u64> {
    let rest = file_name.strip_prefix("wal-")?.strip_suffix(".log")?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse::<u64>().ok()
}

async fn create_segment_file<B: LocalWalBackend>(
    backend: &B,
    path: &Path,
    sync_dir: bool,
    dir_path: &Path,
) -> Result<B::File, JournalError> {
    let file = backend.open_rw(path, true, true).await?;
    let header = encode_segment_header().to_vec();
    if let Err(err) = backend.write_all_at(&file, 0, header).await {
        let _ = backend.close_file(file).await;
        return Err(err);
    }
    if let Err(err) = backend.sync_data(&file).await {
        let _ = backend.close_file(file).await;
        return Err(err);
    }
    if sync_dir {
        backend.sync_dir(dir_path).await?;
    }
    Ok(file)
}

fn scan_and_index_segment(
    raw: &[u8],
    seg_id: u64,
    max_frame_bytes: usize,
    mode: RecoveryMode,
    index: &mut WalIndex,
) -> Result<(usize, usize, usize), JournalError> {
    let scan = scan_segment(raw, max_frame_bytes, mode)?;
    let frames_recovered = scan.frames.len();
    let valid_end_offset = scan.valid_end_offset;
    let truncated_tail_bytes = scan.truncated_tail_bytes;
    for frame in scan.frames {
        if frame.persistence_id.is_empty() || frame.persistence_id.len() > MAX_PERSISTENCE_ID_BYTES {
            return Err(JournalError::CorruptData(String::from(
                "invalid persistence id length in WAL frame",
            )));
        }
        match frame.kind {
            WalRecordKind::Event => {
                index.record_frame_str(
                    frame.persistence_id,
                    WalFrameLoc {
                        segment_id: seg_id,
                        offset: frame.frame_offset as u64,
                        len: frame.frame_len,
                        seq_nr: frame.seq_nr,
                    },
                );
            }
            WalRecordKind::TaggedEvent => {
                let pid = PersistenceId::try_new(frame.persistence_id)
                    .map_err(|e| JournalError::CorruptData(e.to_string()))?;
                index.record_frame_str(
                    pid.as_str(),
                    WalFrameLoc {
                        segment_id: seg_id,
                        offset: frame.frame_offset as u64,
                        len: frame.frame_len,
                        seq_nr: frame.seq_nr,
                    },
                );
                index.record_tagged_frame(
                    frame.tags(),
                    TaggedWalLoc {
                        segment_id: seg_id,
                        offset: frame.frame_offset as u64,
                        len: frame.frame_len,
                        seq_nr: frame.seq_nr,
                        persistence_id: pid,
                    },
                );
            }
            WalRecordKind::DeleteTo => {
                index.record_delete_marker_str(frame.persistence_id, frame.seq_nr, seg_id);
            }
        }
    }
    Ok((frames_recovered, valid_end_offset, truncated_tail_bytes))
}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().min(u128::from(u64::MAX)) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::ActorRuntime;
    use crate::sim::SimRuntime;
    use std::fs::{File, OpenOptions};
    use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_test_dir(tag: &str) -> PathBuf {
        let id = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "actor_core_local_wal_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[derive(Default)]
    struct WriteGate {
        blocked: bool,
        waker: Option<Waker>,
    }

    #[derive(Clone)]
    struct SimFsBackend {
        sim: SimRuntime,
        atomic_gate: Rc<RefCell<WriteGate>>,
    }

    impl fmt::Debug for SimFsBackend {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SimFsBackend").finish()
        }
    }

    impl SimFsBackend {
        fn new(sim: SimRuntime) -> Self {
            Self {
                sim,
                atomic_gate: Rc::new(RefCell::new(WriteGate::default())),
            }
        }

        fn block_atomic_writes(&self) {
            self.atomic_gate.borrow_mut().blocked = true;
        }

        fn unblock_atomic_writes(&self) {
            let w = {
                let mut g = self.atomic_gate.borrow_mut();
                g.blocked = false;
                g.waker.take()
            };
            if let Some(w) = w {
                w.wake();
            }
        }
    }

    fn map_io(err: std::io::Error) -> JournalError {
        JournalError::Io(err.to_string())
    }

    impl LocalWalBackend for SimFsBackend {
        type File = RefCell<File>;

        fn spawn_local(&self, fut: Pin<Box<dyn Future<Output = ()>>>) {
            self.sim.spawn_local(fut);
        }

        fn create_dir_all<'a>(
            &'a self,
            dir: &'a Path,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move { std::fs::create_dir_all(dir).map_err(map_io) })
        }

        fn list_dir_names<'a>(
            &'a self,
            dir: &'a Path,
        ) -> LocalWalFuture<'a, Result<Vec<String>, JournalError>> {
            Box::pin(async move {
                let mut names = Vec::new();
                for entry in std::fs::read_dir(dir).map_err(map_io)? {
                    let entry = entry.map_err(map_io)?;
                    if let Some(name) = entry.file_name().to_str() {
                        names.push(String::from(name));
                    }
                }
                Ok(names)
            })
        }

        fn open_rw<'a>(
            &'a self,
            path: &'a Path,
            create: bool,
            truncate: bool,
        ) -> LocalWalFuture<'a, Result<Self::File, JournalError>> {
            Box::pin(async move {
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(create)
                    .truncate(truncate)
                    .open(path)
                    .map_err(map_io)?;
                Ok(RefCell::new(f))
            })
        }

        fn open_ro<'a>(
            &'a self,
            path: &'a Path,
        ) -> LocalWalFuture<'a, Result<Self::File, JournalError>> {
            Box::pin(async move {
                let f = File::open(path).map_err(map_io)?;
                Ok(RefCell::new(f))
            })
        }

        fn file_size<'a>(
            &'a self,
            file: &'a Self::File,
        ) -> LocalWalFuture<'a, Result<u64, JournalError>> {
            Box::pin(async move { Ok(file.borrow().metadata().map_err(map_io)?.len()) })
        }

        fn read_exact_at<'a>(
            &'a self,
            file: &'a Self::File,
            offset: u64,
            len: usize,
        ) -> LocalWalFuture<'a, Result<Vec<u8>, JournalError>> {
            Box::pin(async move {
                let mut f = file.borrow_mut();
                f.seek(SeekFrom::Start(offset)).map_err(map_io)?;
                let mut buf = vec![0u8; len];
                f.read_exact(&mut buf).map_err(|err| {
                    if err.kind() == ErrorKind::UnexpectedEof {
                        JournalError::CorruptData(format!(
                            "unexpected EOF reading {len} bytes at {offset}"
                        ))
                    } else {
                        map_io(err)
                    }
                })?;
                Ok(buf)
            })
        }

        fn write_all_at<'a>(
            &'a self,
            file: &'a Self::File,
            offset: u64,
            buf: Vec<u8>,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move {
                let mut f = file.borrow_mut();
                f.seek(SeekFrom::Start(offset)).map_err(map_io)?;
                f.write_all(&buf).map_err(map_io)
            })
        }

        fn sync_data<'a>(
            &'a self,
            file: &'a Self::File,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move { file.borrow().sync_data().map_err(map_io) })
        }

        fn truncate<'a>(
            &'a self,
            file: &'a Self::File,
            len: u64,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move { file.borrow().set_len(len).map_err(map_io) })
        }

        fn close_file<'a>(
            &'a self,
            file: Self::File,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move {
                drop(file);
                Ok(())
            })
        }

        fn sync_dir<'a>(&'a self, _dir: &'a Path) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move { Ok(()) })
        }

        fn remove_file<'a>(
            &'a self,
            path: &'a Path,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            Box::pin(async move { std::fs::remove_file(path).map_err(map_io) })
        }

        fn read_optional_file<'a>(
            &'a self,
            path: &'a Path,
        ) -> LocalWalFuture<'a, Result<Option<Vec<u8>>, JournalError>> {
            Box::pin(async move {
                match std::fs::read(path) {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
                    Err(err) => Err(map_io(err)),
                }
            })
        }

        fn atomic_write_file<'a>(
            &'a self,
            _dir: &'a Path,
            tmp_path: &'a Path,
            final_path: &'a Path,
            bytes: Vec<u8>,
            _sync_dir: bool,
        ) -> LocalWalFuture<'a, Result<(), JournalError>> {
            let gate = Rc::clone(&self.atomic_gate);
            Box::pin(async move {
                poll_fn(|cx| {
                    let mut g = gate.borrow_mut();
                    if g.blocked {
                        g.waker = Some(cx.waker().clone());
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                std::fs::write(tmp_path, &bytes).map_err(map_io)?;
                std::fs::rename(tmp_path, final_path).map_err(map_io)
            })
        }
    }

    #[test]
    fn local_wal_bundle_roundtrip_rotation_torn_tail_and_transfer() {
        let dir = temp_test_dir("roundtrip");
        let sim = SimRuntime::new();
        let backend = SimFsBackend::new(sim.clone());

        let dir_a = dir.clone();
        let backend_a = backend.clone();
        sim.block_on(async move {
            let cfg = WalConfig::default()
                .with_segment_size_bytes(256)
                .with_sync_policy(SyncPolicy::EveryBatch);
            let bundle = LocalWalBundle::open_with(backend_a.clone(), &dir_a, cfg)
                .await
                .unwrap();

            let pid = PersistenceId::try_new("acct:1").unwrap();
            let seq = bundle
                .wal()
                .append_tagged_raw(
                    &pid,
                    0,
                    vec![
                        (vec![String::from("tag-a")], b"ev-1".to_vec()),
                        (vec![String::from("tag-a")], b"ev-2".to_vec()),
                    ],
                )
                .await
                .unwrap();
            assert_eq!(seq, 2);

            // Force rotation across segments with more events.
            let big = vec![0xABu8; 180];
            let seq2 = bundle
                .wal()
                .append_raw(&pid, 2, vec![big.clone(), big])
                .await
                .unwrap();
            assert_eq!(seq2, 4);
            assert!(bundle.wal().metrics().rotations >= 1);

            let loaded = bundle.wal().load_raw(&pid, 1).await.unwrap();
            assert_eq!(loaded.len(), 4);
            assert_eq!(loaded[0].2, b"ev-1");
            assert_eq!(loaded[1].2, b"ev-2");

            let tagged = bundle
                .wal()
                .load_tagged_raw("tag-a", None, 10)
                .await
                .unwrap();
            assert_eq!(tagged.len(), 2);

            bundle
                .snapshots()
                .save_raw(&pid, 2, b"snap-2")
                .await
                .unwrap();
            let snap = bundle.snapshots().load_raw(&pid).await.unwrap().unwrap();
            assert_eq!(snap.0, 2);
            assert_eq!(snap.2, b"snap-2");

            bundle.wal().delete_events_to(&pid, 2).await.unwrap();
            let _ = bundle.wal().prune_segments().await.unwrap();

            let offset_store =
                LocalOffsetStore::open_with(backend_a.clone(), dir_a.join("offsets"))
                    .await
                    .unwrap();
            offset_store
                .save_offset("proj-1", ProjectionOffset::new(1, 77))
                .await
                .unwrap();
            assert_eq!(
                offset_store.load_offset("proj-1").await.unwrap(),
                Some(ProjectionOffset::new(1, 77))
            );

            bundle.wal().close().await.unwrap();
        });

        // Append torn trailing bytes to the active WAL segment to exercise crash recovery.
        let wal_dir = dir.join("wal");
        let mut segs: Vec<PathBuf> = std::fs::read_dir(&wal_dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("log"))
            .collect();
        segs.sort();
        let active = segs.pop().unwrap();
        {
            let mut f = OpenOptions::new().append(true).open(&active).unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x42]).unwrap();
        }

        let dir_b = dir.clone();
        let backend_b = backend.clone();
        sim.block_on(async move {
            let wal = LocalWal::open_with(backend_b, dir_b.join("wal"), WalConfig::default())
                .await
                .unwrap();
            assert_eq!(wal.recovery_stats().truncated_tail_bytes, 5);
            let pid = PersistenceId::try_new("acct:1").unwrap();
            let remaining = wal.load_raw(&pid, 1).await.unwrap();
            assert_eq!(remaining.len(), 2);
            assert_eq!(remaining[0].0, 3);
            assert_eq!(remaining[1].0, 4);
            wal.close().await.unwrap();
        });

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn local_reminder_store_cancelled_middle_waiter_wakes_next_waiter() {
        use alloc::sync::Arc;
        use core::sync::atomic::{AtomicUsize, Ordering};
        use core::task::{Context, Waker};

        struct CountWake(AtomicUsize);
        impl std::task::Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let dir = temp_test_dir("reminder_cancel");
        let sim = SimRuntime::new();
        let backend = SimFsBackend::new(sim.clone());

        let dir_open = dir.clone();
        let backend_open = backend.clone();
        let store = sim
            .block_on(async move { LocalReminderStore::open_with(backend_open, dir_open).await })
            .unwrap();
        backend.block_atomic_writes();

        let mk = |name: &str| ReminderRecord {
            entity_key: b"entity-1".to_vec(),
            name: String::from(name),
            due_at_ms: 1000,
            period_ms: None,
            payload: b"tick".to_vec(),
        };

        let w1 = Arc::new(CountWake(AtomicUsize::new(0)));
        let w2 = Arc::new(CountWake(AtomicUsize::new(0)));
        let w3 = Arc::new(CountWake(AtomicUsize::new(0)));
        let wk1 = Waker::from(Arc::clone(&w1));
        let wk2 = Waker::from(Arc::clone(&w2));
        let wk3 = Waker::from(Arc::clone(&w3));
        let mut cx1 = Context::from_waker(&wk1);
        let mut cx2 = Context::from_waker(&wk2);
        let mut cx3 = Context::from_waker(&wk3);

        let mut f1 = Box::pin(store.upsert(mk("r1")));
        let mut f2 = Box::pin(store.upsert(mk("r2")));
        let mut f3 = Box::pin(store.upsert(mk("r3")));

        // f1 acquires write lock and blocks in atomic_write_file; f2 and f3 park on lock.
        assert!(matches!(f1.as_mut().poll(&mut cx1), Poll::Pending));
        assert!(matches!(f2.as_mut().poll(&mut cx2), Poll::Pending));
        assert!(matches!(f3.as_mut().poll(&mut cx3), Poll::Pending));

        // Cancel the middle waiter f2 while parked.
        drop(f2);

        // Unblock atomic_write_file: f1 finishes and MUST wake f3 even though f2 was cancelled.
        backend.unblock_atomic_writes();
        assert!(matches!(f1.as_mut().poll(&mut cx1), Poll::Ready(Ok(()))));
        assert!(w3.0.load(Ordering::Relaxed) >= 1);
        assert!(matches!(f3.as_mut().poll(&mut cx3), Poll::Ready(Ok(()))));

        let store_load = store.clone();
        let loaded = sim
            .block_on(async move { store_load.load_all().await })
            .unwrap();
        let names: Vec<String> = loaded.into_iter().map(|r| r.name).collect();
        assert_eq!(names, vec![String::from("r1"), String::from("r3")]);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
