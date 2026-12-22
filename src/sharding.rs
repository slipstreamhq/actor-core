//! Deterministic partitioning and single-shard per-entity actor regions with
//! lazy activation and race-free idle passivation.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, VecDeque},
    format,
    rc::Rc,
    string::String,
    vec::Vec,
};
use core::{
    cell::RefCell,
    fmt,
    future::poll_fn,
    hash::{Hash, Hasher},
    task::{Poll, Waker},
    time::Duration,
};

use crate::{
    actor::{Actor, ShardServices},
    error::{AskError, ExitReason, SendError, ShardError, TrySendError},
    id::{ActorIdGenerator, NodeId, ShardId},
    mailbox::{MailboxConfig, MailboxMetrics, local_mailbox},
    observer::{
        ActorSysStatus, EntityLifecycleState, EntityObserverEntry, MAX_OBSERVER_TOP_ENTRIES,
        RegionObserverSnapshot,
    },
    refs::{LocalRef, RegionTarget, TimedRegionTarget},
    reply::{ReplyChannel, ReplyTo},
    runner::{PollBoundary, RunnerHooks, run_actor_with_guard},
    runtime::{ActorRuntime, RuntimeHandle, timeout},
    supervision::{ActorConfig, SupervisionStrategy},
    trace::{TraceContext, current_trace_context},
};

/// Maps an entity identifier `Id` to its owning [`ShardId`] in `0..num_shards`.
pub trait Partitioner<Id>: Clone + 'static {
    /// Computes the owning shard for `id` given `num_shards` (`>= 1`).
    fn shard_for(&self, id: &Id, num_shards: usize) -> ShardId;

    /// Computes the owning shard alongside an optional 64-bit routing hash for `id`.
    ///
    /// Hash-based partitioners (such as [`HashPartitioner`]) override this to return
    /// `Some(hash)`, enabling O(1) hash-indexed route caches without re-hashing `id`.
    #[inline]
    fn shard_and_hash(&self, id: &Id, num_shards: usize) -> (ShardId, Option<u64>) {
        (self.shard_for(id, num_shards), None)
    }
}

/// Deterministic 64-bit FNV-1a hasher ensuring identical shard routing across
/// shards and cluster nodes (unlike randomized `std` hashers).
struct Fnv1aHasher(u64);

impl Fnv1aHasher {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;

    #[inline]
    const fn new() -> Self {
        Self(Self::OFFSET_BASIS)
    }
}

impl Hasher for Fnv1aHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 ^= u64::from(byte);
            self.0 = self.0.wrapping_mul(Self::PRIME);
        }
    }
}

/// Default deterministic hash partitioner for any `Id: Hash`.
#[derive(Clone, Copy, Debug, Default)]
pub struct HashPartitioner;

impl<Id: Hash> Partitioner<Id> for HashPartitioner {
    #[inline]
    fn shard_for(&self, id: &Id, num_shards: usize) -> ShardId {
        self.shard_and_hash(id, num_shards).0
    }

    #[inline]
    fn shard_and_hash(&self, id: &Id, num_shards: usize) -> (ShardId, Option<u64>) {
        assert!(num_shards > 0, "num_shards must be at least 1");
        let mut hasher = Fnv1aHasher::new();
        id.hash(&mut hasher);
        let h = hasher.finish();
        let idx = if num_shards.is_power_of_two() {
            (h as usize) & (num_shards - 1)
        } else {
            (h as usize) % num_shards
        };
        (ShardId(idx as u16), Some(h))
    }
}

/// Configuration for per-entity actors managed by a [`LocalShardRegion`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntityConfig {
    /// Per-entity mailbox configuration (lazy-allocating by default).
    pub mailbox: MailboxConfig,
    /// Supervision strategy applied if an individual entity actor fails.
    pub supervision: SupervisionStrategy,
    /// Optional idle timeout after which an entity passivates cleanly.
    pub idle_passivation: Option<Duration>,
    /// Optional per-shard active-entity cap triggering LRU passivation when exceeded.
    pub max_entities: Option<usize>,
    /// Maximum messages buffered per entity while it is mid-passivation.
    pub max_passivating_buffer: usize,
}

impl Default for EntityConfig {
    fn default() -> Self {
        Self {
            mailbox: MailboxConfig::default(),
            supervision: SupervisionStrategy::Stop,
            idle_passivation: None,
            max_entities: None,
            max_passivating_buffer: 64,
        }
    }
}

impl EntityConfig {
    /// Sets the per-entity mailbox configuration.
    #[inline]
    pub const fn with_mailbox(mut self, mailbox: MailboxConfig) -> Self {
        self.mailbox = mailbox;
        self
    }

    /// Sets the per-entity supervision strategy.
    #[inline]
    pub const fn with_supervision(mut self, supervision: SupervisionStrategy) -> Self {
        self.supervision = supervision;
        self
    }

    /// Enables idle passivation after `duration` of inactivity.
    #[inline]
    pub const fn with_idle_passivation(mut self, duration: Option<Duration>) -> Self {
        self.idle_passivation = duration;
        self
    }

    /// Caps the maximum number of concurrently active entities per shard,
    /// passivating least-recently-used entities when exceeded (`Some(0)` is clamped to `Some(1)`).
    #[inline]
    pub const fn with_max_entities(mut self, limit: Option<usize>) -> Self {
        self.max_entities = match limit {
            Some(0) => Some(1),
            other => other,
        };
        self
    }

    /// Returns the effective per-shard active-entity cap (`>= 1` when set).
    #[inline]
    pub const fn effective_max_entities(&self) -> Option<usize> {
        match self.max_entities {
            Some(0) => Some(1),
            other => other,
        }
    }

    /// Caps how many messages may buffer while an entity is completing async `on_stop`.
    #[inline]
    pub fn with_max_passivating_buffer(mut self, limit: usize) -> Self {
        self.max_passivating_buffer = limit.max(1);
        self
    }

    /// Effective passivating buffer cap, bounded by mailbox capacity so buffered
    /// messages always flush synchronously into a reactivated entity in strict FIFO order.
    #[inline]
    pub fn effective_passivating_buffer(&self) -> usize {
        self.max_passivating_buffer
            .max(1)
            .min(self.mailbox.effective_capacity())
    }
}

const LRU_NONE: usize = usize::MAX;

struct LruNode<Id> {
    id: Id,
    prev: usize,
    next: usize,
}

/// O(1) indexed doubly-linked LRU list (`#![forbid(unsafe_code)]`, `#![no_std]` + `alloc`).
///
/// Replaces `BTreeMap<u64, Id>` so warm entity hits update recency in O(1) with zero
/// `Id::clone()` and zero tree node allocations/rebalancing.
struct LruList<Id> {
    nodes: Vec<Option<LruNode<Id>>>,
    free: Vec<usize>,
    head: usize,
    tail: usize,
    len: usize,
}

impl<Id> LruList<Id> {
    const fn new() -> Self {
        Self {
            nodes: Vec::new(),
            free: Vec::new(),
            head: LRU_NONE,
            tail: LRU_NONE,
            len: 0,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn push_mru(&mut self, id: Id) -> usize {
        let idx = if let Some(slot) = self.free.pop() {
            slot
        } else {
            let slot = self.nodes.len();
            self.nodes.push(None);
            slot
        };
        let old_tail = self.tail;
        self.nodes[idx] = Some(LruNode {
            id,
            prev: old_tail,
            next: LRU_NONE,
        });
        if old_tail != LRU_NONE {
            if let Some(tail_node) = self.nodes[old_tail].as_mut() {
                tail_node.next = idx;
            }
        } else {
            self.head = idx;
        }
        self.tail = idx;
        self.len += 1;
        idx
    }

    #[inline]
    fn touch(&mut self, idx: usize) {
        if idx == LRU_NONE || idx == self.tail {
            return;
        }
        let (prev, next) = match self.nodes.get(idx).and_then(Option::as_ref) {
            Some(node) => (node.prev, node.next),
            None => return,
        };
        if prev != LRU_NONE {
            if let Some(p) = self.nodes[prev].as_mut() {
                p.next = next;
            }
        } else {
            self.head = next;
        }
        if next != LRU_NONE
            && let Some(n) = self.nodes[next].as_mut()
        {
            n.prev = prev;
        }
        let old_tail = self.tail;
        if let Some(node) = self.nodes[idx].as_mut() {
            node.prev = old_tail;
            node.next = LRU_NONE;
        }
        if old_tail != LRU_NONE {
            if let Some(t) = self.nodes[old_tail].as_mut() {
                t.next = idx;
            }
        } else {
            self.head = idx;
        }
        self.tail = idx;
    }

    #[inline]
    fn remove(&mut self, idx: usize) -> Option<Id> {
        if idx == LRU_NONE {
            return None;
        }
        let node = self.nodes.get_mut(idx)?.take()?;
        if node.prev != LRU_NONE {
            if let Some(p) = self.nodes[node.prev].as_mut() {
                p.next = node.next;
            }
        } else {
            self.head = node.next;
        }
        if node.next != LRU_NONE {
            if let Some(n) = self.nodes[node.next].as_mut() {
                n.prev = node.prev;
            }
        } else {
            self.tail = node.prev;
        }
        self.len -= 1;
        self.free.push(idx);
        Some(node.id)
    }

    fn pop_lru_except(&mut self, protect: &Id) -> Option<Id>
    where
        Id: PartialEq,
    {
        let mut cursor = self.head;
        while cursor != LRU_NONE {
            let (matches_protect, next) = match self.nodes[cursor].as_ref() {
                Some(node) => (node.id == *protect, node.next),
                None => break,
            };
            if !matches_protect {
                return self.remove(cursor);
            }
            cursor = next;
        }
        None
    }

    fn clear(&mut self) {
        self.nodes.clear();
        self.free.clear();
        self.head = LRU_NONE;
        self.tail = LRU_NONE;
        self.len = 0;
    }
}

enum EntitySlot<M> {
    Active {
        addr: LocalRef<M>,
        lru_idx: usize,
    },
    Passivating {
        pending: VecDeque<(M, Option<TraceContext>)>,
        waiters: Vec<Waker>,
    },
}

struct RegionInner<Id, A, F, R, B>
where
    A: Actor,
{
    id_gen: Rc<ActorIdGenerator>,
    config: EntityConfig,
    factory: F,
    runtime: R,
    boundary: B,
    runtime_handle: RuntimeHandle,
    dyn_boundary: Rc<dyn PollBoundary>,
    services: ShardServices,
    entities: BTreeMap<Id, EntitySlot<A::Msg>>,
    active_count: usize,
    lru_list: LruList<Id>,
    evictions_total: u64,
    closing: bool,
    shutdown_waiters: Vec<Waker>,
}

impl<Id, A, F, R, B> RegionInner<Id, A, F, R, B>
where
    Id: Ord + Clone + 'static,
    A: Actor,
    F: Fn(&Id) -> A + 'static,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    #[inline]
    fn lru_enabled(&self) -> bool {
        self.config.effective_max_entities().is_some()
    }

    fn collect_lru_evictions(&mut self, protect: &Id) -> Vec<LocalRef<A::Msg>> {
        let Some(cap) = self.config.effective_max_entities() else {
            return Vec::new();
        };
        let mut victims = Vec::new();
        while self.lru_list.len() > cap {
            let Some(victim_id) = self.lru_list.pop_lru_except(protect) else {
                break;
            };
            if let Some(slot @ EntitySlot::Active { .. }) = self.entities.get_mut(&victim_id) {
                let prev = core::mem::replace(
                    slot,
                    EntitySlot::Passivating {
                        pending: VecDeque::new(),
                        waiters: Vec::new(),
                    },
                );
                if let EntitySlot::Active { addr, .. } = prev {
                    self.active_count = self.active_count.saturating_sub(1);
                    self.evictions_total = self.evictions_total.saturating_add(1);
                    victims.push(addr);
                }
            }
        }
        victims
    }

    fn wake_shutdown_if_empty(&mut self) -> Vec<Waker> {
        if self.closing && self.entities.is_empty() {
            core::mem::take(&mut self.shutdown_waiters)
        } else {
            Vec::new()
        }
    }
}

type SharedRegionInner<Id, A, F, R, B> = Rc<RefCell<RegionInner<Id, A, F, R, B>>>;

enum ActiveLookup<M> {
    Active { addr: LocalRef<M>, freshly_spawned: bool },
    Passivating,
    Closing,
}

/// Manages a shard's subset of stateful per-entity actors (e.g., one `WalletActor`
/// per active `UserId`), providing lazy on-demand activation and race-free passivation.
///
/// Each entity runs as its own independent concurrent task on the shard so async I/O
/// inside entity `A` never stalls entity `B` on the same core.
pub struct LocalShardRegion<Id, A, F, R, B>
where
    A: Actor,
{
    inner: SharedRegionInner<Id, A, F, R, B>,
}

impl<Id, A, F, R, B> Clone for LocalShardRegion<Id, A, F, R, B>
where
    A: Actor,
{
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<Id, A, F, R, B> fmt::Debug for LocalShardRegion<Id, A, F, R, B>
where
    A: Actor,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.borrow();
        f.debug_struct("LocalShardRegion")
            .field("shard", &inner.id_gen.shard())
            .field("entities", &inner.entities.len())
            .field("closing", &inner.closing)
            .finish()
    }
}

impl<Id, A, F, R, B> LocalShardRegion<Id, A, F, R, B>
where
    Id: Ord + Clone + 'static,
    A: Actor,
    F: Fn(&Id) -> A + 'static,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    /// Creates a new single-shard entity region on `(node, shard)`.
    pub fn new(
        node: NodeId,
        shard: ShardId,
        config: EntityConfig,
        factory: F,
        runtime: R,
        boundary: B,
    ) -> Self {
        Self::with_services(
            node,
            shard,
            config,
            factory,
            runtime,
            boundary,
            ShardServices::new(),
        )
    }

    /// Creates a new single-shard entity region on `(node, shard)` sharing `services`
    /// with every lazily activated entity via `ctx.service::<T>()`.
    pub fn with_services(
        node: NodeId,
        shard: ShardId,
        config: EntityConfig,
        factory: F,
        runtime: R,
        boundary: B,
        services: ShardServices,
    ) -> Self {
        let id_gen = Rc::new(ActorIdGenerator::new(node, shard));
        let runtime_handle = RuntimeHandle::new(runtime.clone(), Rc::clone(&id_gen));
        let dyn_boundary: Rc<dyn PollBoundary> = Rc::new(boundary.clone());
        Self {
            inner: Rc::new(RefCell::new(RegionInner {
                id_gen,
                config,
                factory,
                runtime,
                boundary,
                runtime_handle,
                dyn_boundary,
                services,
                entities: BTreeMap::new(),
                active_count: 0,
                lru_list: LruList::new(),
                evictions_total: 0,
                closing: false,
                shutdown_waiters: Vec::new(),
            })),
        }
    }

    /// Returns the number of currently tracked entities (active + passivating).
    #[inline]
    pub fn entity_count(&self) -> usize {
        self.inner.borrow().entities.len()
    }

    /// Returns the number of currently active (non-passivating) entities.
    #[inline]
    pub fn active_entity_count(&self) -> usize {
        self.inner.borrow().active_count
    }

    /// Returns the cumulative number of LRU passivations triggered by `max_entities`.
    #[inline]
    pub fn lru_evictions_total(&self) -> u64 {
        self.inner.borrow().evictions_total
    }

    /// Returns `true` if the given `id` currently has an active or passivating slot.
    #[inline]
    pub fn contains_entity(&self, id: &Id) -> bool {
        self.inner.borrow().entities.contains_key(id)
    }

    /// Initiates passivation for a specific entity if it is currently active.
    ///
    /// Any messages arriving while the entity finishes draining and running `on_stop`
    /// are buffered and replayed onto a fresh incarnation once shutdown completes.
    pub fn passivate_entity(&self, id: &Id) -> bool {
        let addr_to_stop = {
            let mut inner = self.inner.borrow_mut();
            match inner.entities.get_mut(id) {
                Some(slot @ EntitySlot::Active { .. }) => {
                    let prev = core::mem::replace(
                        slot,
                        EntitySlot::Passivating {
                            pending: VecDeque::new(),
                            waiters: Vec::new(),
                        },
                    );
                    match prev {
                        EntitySlot::Active { addr, lru_idx } => {
                            inner.active_count = inner.active_count.saturating_sub(1);
                            if lru_idx != LRU_NONE {
                                inner.lru_list.remove(lru_idx);
                            }
                            Some(addr)
                        }
                        EntitySlot::Passivating { .. } => None,
                    }
                }
                _ => None,
            }
        };
        if let Some(addr) = addr_to_stop {
            let _ = addr.passivate();
            true
        } else {
            false
        }
    }

    /// Activates `id` if absent and returns its [`LocalRef`], or reports passivating/closing.
    fn get_or_spawn_active(&self, id: &Id) -> ActiveLookup<A::Msg> {
        let (lookup, victims, launch) = {
            let mut inner = self.inner.borrow_mut();
            if inner.closing {
                return ActiveLookup::Closing;
            }
            let lru_enabled = inner.lru_enabled();
            if lru_enabled {
                let RegionInner {
                    entities, lru_list, ..
                } = &mut *inner;
                match entities.get(id) {
                    Some(EntitySlot::Active { addr, lru_idx }) => {
                        let addr = addr.clone();
                        let idx = *lru_idx;
                        lru_list.touch(idx);
                        return ActiveLookup::Active {
                            addr,
                            freshly_spawned: false,
                        };
                    }
                    Some(EntitySlot::Passivating { .. }) => return ActiveLookup::Passivating,
                    None => {}
                }
            } else {
                match inner.entities.get(id) {
                    Some(EntitySlot::Active { addr, .. }) => {
                        return ActiveLookup::Active {
                            addr: addr.clone(),
                            freshly_spawned: false,
                        };
                    }
                    Some(EntitySlot::Passivating { .. }) => return ActiveLookup::Passivating,
                    None => {}
                }
            }

            let SpawnedEntity {
                addr,
                victims,
                launch,
            } = spawn_entity_locked(&self.inner, &mut inner, id.clone(), VecDeque::new());
            (
                ActiveLookup::Active {
                    addr,
                    freshly_spawned: true,
                },
                victims,
                launch,
            )
        };
        // Launch AFTER releasing `self.inner.borrow_mut()` so eager-polling
        // executors (such as Glommio / glommio-metal-runtime) can invoke the
        // actor factory, `on_passivate`, or `on_exit` inline without panicking.
        launch();
        for victim in victims {
            let _ = victim.passivate();
        }
        lookup
    }

    /// Non-blockingly delivers `msg` to entity `id`, activating it lazily if absent and
    /// propagating any ambient W3C [`TraceContext`].
    #[inline]
    pub fn try_tell(&self, id: Id, msg: A::Msg) -> Result<(), ShardError<A::Msg>> {
        self.try_tell_traced(id, msg, current_trace_context())
    }

    /// Non-blockingly delivers `msg` to entity `id` with an explicit W3C [`TraceContext`].
    pub fn try_tell_traced(
        &self,
        id: Id,
        mut msg: A::Msg,
        trace: Option<TraceContext>,
    ) -> Result<(), ShardError<A::Msg>> {
        let mut respawn_attempted = false;
        loop {
            enum Route<M> {
                SendActive(LocalRef<M>, bool, M, Vec<LocalRef<M>>, Option<Box<dyn FnOnce()>>),
                Full(M),
                Closed(M),
            }

            let route = {
                let mut inner = self.inner.borrow_mut();
                if inner.closing {
                    Route::Closed(msg)
                } else {
                    let buf_cap = inner.config.effective_passivating_buffer();
                    let lru_enabled = inner.lru_enabled();
                    let RegionInner {
                        entities, lru_list, ..
                    } = &mut *inner;
                    match entities.get_mut(&id) {
                        Some(EntitySlot::Active { addr, lru_idx }) => {
                            let addr = addr.clone();
                            if lru_enabled {
                                lru_list.touch(*lru_idx);
                            }
                            Route::SendActive(addr, false, msg, Vec::new(), None)
                        }
                        Some(EntitySlot::Passivating { pending, .. }) => {
                            if pending.len() < buf_cap {
                                pending.push_back((msg, trace));
                                return Ok(());
                            }
                            Route::Full(msg)
                        }
                        None => {
                            let SpawnedEntity {
                                addr,
                                victims,
                                launch,
                            } = spawn_entity_locked(
                                &self.inner,
                                &mut inner,
                                id.clone(),
                                VecDeque::new(),
                            );
                            Route::SendActive(addr, true, msg, victims, Some(launch))
                        }
                    }
                }
            };

            match route {
                Route::Full(m) => return Err(ShardError::Full(m)),
                Route::Closed(m) => return Err(ShardError::Closed(m)),
                Route::SendActive(addr, freshly_spawned, m, victims, launch) => {
                    if let Some(launch) = launch {
                        launch();
                    }
                    for victim in victims {
                        let _ = victim.passivate();
                    }
                    match addr.try_tell_traced(m, trace) {
                        Ok(()) => return Ok(()),
                        Err(TrySendError::Full(m)) => return Err(ShardError::Full(m)),
                        Err(TrySendError::Closed(m)) => {
                            if freshly_spawned || respawn_attempted {
                                return Err(ShardError::Closed(m));
                            }
                            respawn_attempted = true;
                            msg = m;
                        }
                        Err(TrySendError::Unavailable) => return Err(ShardError::Unavailable),
                    }
                }
            }
        }
    }

    /// Asynchronously delivers `msg` to entity `id` with full backpressure,
    /// lazy activation, race-free passivation buffering, and ambient W3C [`TraceContext`] propagation.
    #[inline]
    pub async fn tell(&self, id: Id, msg: A::Msg) -> Result<(), ShardError<A::Msg>> {
        self.tell_traced(id, msg, current_trace_context()).await
    }

    /// Asynchronously delivers `msg` to entity `id` carrying an explicit W3C [`TraceContext`].
    pub async fn tell_traced(
        &self,
        id: Id,
        mut msg: A::Msg,
        trace: Option<TraceContext>,
    ) -> Result<(), ShardError<A::Msg>> {
        let mut respawn_attempted = false;
        loop {
            match self.get_or_spawn_active(&id) {
                ActiveLookup::Closing => return Err(ShardError::Closed(msg)),
                ActiveLookup::Active {
                    addr,
                    freshly_spawned,
                } => match addr.tell_traced(msg, trace).await {
                    Ok(()) => return Ok(()),
                    Err(SendError::Closed(m)) => {
                        if freshly_spawned || respawn_attempted {
                            return Err(ShardError::Closed(m));
                        }
                        respawn_attempted = true;
                        msg = m;
                    }
                    Err(SendError::Unavailable) => return Err(ShardError::Unavailable),
                },
                ActiveLookup::Passivating => {
                    let retry_now = {
                        let mut inner = self.inner.borrow_mut();
                        if inner.closing {
                            return Err(ShardError::Closed(msg));
                        }
                        let buf_cap = inner.config.effective_passivating_buffer();
                        match inner.entities.get_mut(&id) {
                            Some(EntitySlot::Passivating { pending, .. })
                                if pending.len() < buf_cap =>
                            {
                                pending.push_back((msg, trace));
                                return Ok(());
                            }
                            Some(EntitySlot::Passivating { .. }) => false,
                            _ => true,
                        }
                    };
                    if retry_now {
                        continue;
                    }
                    poll_fn(|cx| {
                        let mut inner = self.inner.borrow_mut();
                        if inner.closing {
                            return Poll::Ready(());
                        }
                        let buf_cap = inner.config.effective_passivating_buffer();
                        match inner.entities.get_mut(&id) {
                            Some(EntitySlot::Passivating { pending, waiters })
                                if pending.len() >= buf_cap =>
                            {
                                if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
                                    waiters.push(cx.waker().clone());
                                }
                                Poll::Pending
                            }
                            _ => Poll::Ready(()),
                        }
                    })
                    .await;
                }
            }
        }
    }

    /// Requests an out-of-band Erlang `sys:get_status` inspection snapshot from currently active
    /// entity `id` without activating dormant entities.
    pub fn request_entity_sys_status(&self, id: &Id, reply: ReplyTo<ActorSysStatus>) -> bool {
        let addr_opt = {
            let inner = self.inner.borrow();
            match inner.entities.get(id) {
                Some(EntitySlot::Active { addr, .. }) => Some(addr.clone()),
                _ => None,
            }
        };
        match addr_opt {
            Some(addr) => addr.request_sys_status(reply),
            None => false,
        }
    }

    /// Sends a typed request to entity `id` and awaits the reply.
    pub async fn ask<C: ReplyChannel>(
        &self,
        id: Id,
        make_msg: impl FnOnce(C) -> A::Msg,
    ) -> Result<C::Output, AskError> {
        let (reply, rx) = C::channel();
        self.tell(id, make_msg(reply)).await.map_err(|err| match err {
            ShardError::Full(_) => AskError::Full,
            ShardError::Closed(_) | ShardError::Unavailable | ShardError::InvalidShard { .. } => {
                AskError::Closed
            }
        })?;
        rx.await
    }

    /// Sends a typed request to entity `id` with a whole-operation deadline.
    pub async fn ask_timeout<C: ReplyChannel>(
        &self,
        id: Id,
        duration: Duration,
        make_msg: impl FnOnce(C) -> A::Msg,
    ) -> Result<C::Output, AskError> {
        let runtime = self.inner.borrow().runtime.clone();
        match timeout(&runtime, duration, self.ask(id, make_msg)).await {
            Ok(res) => res,
            Err(dur) => Err(AskError::TimedOut(dur)),
        }
    }

    /// Gracefully shuts down every active entity on this shard and waits until all exit.
    pub async fn shutdown(&self) {
        let (addrs, passivating_waiters, dropped_pending) = {
            let mut inner = self.inner.borrow_mut();
            inner.closing = true;
            let mut addrs = Vec::new();
            let mut waiters = Vec::new();
            let mut dropped_pending = Vec::new();
            for slot in inner.entities.values_mut() {
                match slot {
                    EntitySlot::Active { addr, .. } => addrs.push(addr.clone()),
                    EntitySlot::Passivating {
                        pending,
                        waiters: w,
                    } => {
                        dropped_pending.extend(pending.drain(..));
                        waiters.append(w);
                    }
                }
            }
            inner.active_count = 0;
            inner.lru_list.clear();
            (addrs, waiters, dropped_pending)
        };
        drop(dropped_pending);
        for waker in passivating_waiters {
            waker.wake();
        }
        for addr in addrs {
            let _ = addr.drain_and_stop();
        }
        poll_fn(|cx| {
            let mut inner = self.inner.borrow_mut();
            if inner.entities.is_empty() {
                Poll::Ready(())
            } else {
                if !inner
                    .shutdown_waiters
                    .iter()
                    .any(|w| w.will_wake(cx.waker()))
                {
                    inner.shutdown_waiters.push(cx.waker().clone());
                }
                Poll::Pending
            }
        })
        .await;
    }
}

impl<Id, A, F, R, B> LocalShardRegion<Id, A, F, R, B>
where
    Id: Ord + Clone + fmt::Debug + 'static,
    A: Actor,
    F: Fn(&Id) -> A + 'static,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    /// Captures a non-blocking `:observer` snapshot of this shard region's active/passivating
    /// entities, ranking the top `top_entities` hottest entities by queue depth and traffic.
    pub fn observer_snapshot(&self, top_entities: usize) -> RegionObserverSnapshot {
        let inner = self.inner.borrow();
        let shard = inner.id_gen.shard();
        let region_name = String::from(core::any::type_name::<A>());
        let max_entities = inner.config.effective_max_entities();
        let mut active_entities = 0usize;
        let mut passivating_entities = 0usize;
        let mut entries = Vec::with_capacity(inner.entities.len());

        for (id, slot) in &inner.entities {
            match slot {
                EntitySlot::Active { addr, .. } => {
                    active_entities += 1;
                    entries.push(EntityObserverEntry {
                        shard,
                        region_name: region_name.clone(),
                        entity_key: format!("{id:?}"),
                        actor_id: Some(addr.id()),
                        state: EntityLifecycleState::Active,
                        mailbox: addr.metrics(),
                        passivating_buffered: 0,
                    });
                }
                EntitySlot::Passivating { pending, .. } => {
                    passivating_entities += 1;
                    entries.push(EntityObserverEntry {
                        shard,
                        region_name: region_name.clone(),
                        entity_key: format!("{id:?}"),
                        actor_id: None,
                        state: EntityLifecycleState::Passivating,
                        mailbox: MailboxMetrics::default(),
                        passivating_buffered: pending.len(),
                    });
                }
            }
        }

        let limit = top_entities.min(MAX_OBSERVER_TOP_ENTRIES);
        entries.sort_by(|a, b| {
            b.hotness_key()
                .cmp(&a.hotness_key())
                .then_with(|| a.entity_key.cmp(&b.entity_key))
        });
        entries.truncate(limit);

        RegionObserverSnapshot {
            shard,
            region_name,
            active_entities,
            passivating_entities,
            max_entities,
            top_entities: entries,
        }
    }
}

struct SpawnedEntity<M> {
    addr: LocalRef<M>,
    victims: Vec<LocalRef<M>>,
    launch: Box<dyn FnOnce()>,
}

fn spawn_entity_locked<Id, A, F, R, B>(
    region_rc: &SharedRegionInner<Id, A, F, R, B>,
    inner: &mut RegionInner<Id, A, F, R, B>,
    entity_id: Id,
    mut prefill: VecDeque<(A::Msg, Option<TraceContext>)>,
) -> SpawnedEntity<A::Msg>
where
    Id: Ord + Clone + 'static,
    A: Actor,
    F: Fn(&Id) -> A + 'static,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    let actor_id = inner.id_gen.next_id();
    let (tx, rx) = local_mailbox::<A::Msg>(actor_id, inner.config.mailbox);
    let addr = LocalRef::new(tx.clone());

    while let Some((msg, trace)) = prefill.pop_front() {
        let _ = addr.try_tell_traced(msg, trace);
    }

    let lru_enabled = inner.lru_enabled();
    let lru_idx = if lru_enabled {
        inner.lru_list.push_mru(entity_id.clone())
    } else {
        LRU_NONE
    };
    inner.entities.insert(
        entity_id.clone(),
        EntitySlot::Active {
            addr: addr.clone(),
            lru_idx,
        },
    );
    inner.active_count += 1;
    let victims = if lru_enabled {
        inner.collect_lru_evictions(&entity_id)
    } else {
        Vec::new()
    };

    let actor_config = ActorConfig {
        mailbox: inner.config.mailbox,
        supervision: inner.config.supervision,
        panic_policy: crate::error::PanicPolicy::Isolate,
        idle_timeout: inner.config.idle_passivation,
    };

    let runtime = inner.runtime.clone();
    let boundary = inner.boundary.clone();
    let runtime_handle = inner.runtime_handle.clone();
    let dyn_boundary = Rc::clone(&inner.dyn_boundary);

    drop(tx);

    let region_for_factory = Rc::clone(region_rc);
    let id_for_factory = entity_id.clone();
    let factory = move || {
        let inner_ref = region_for_factory.borrow();
        (inner_ref.factory)(&id_for_factory)
    };

    let region_for_passivate = Rc::clone(region_rc);
    let id_for_passivate = entity_id.clone();
    let on_passivate: Rc<dyn Fn()> = Rc::new(move || {
        let region = LocalShardRegion {
            inner: Rc::clone(&region_for_passivate),
        };
        let _ = region.passivate_entity(&id_for_passivate);
    });

    let region_for_exit = Rc::clone(region_rc);
    let id_for_exit = entity_id;
    let on_exit = Box::new(move |_reason: ExitReason| {
        let (waiters, shutdown_waiters, dropped_pending, lru_victims, respawn_launch) = {
            let mut inner = region_for_exit.borrow_mut();
            let prev = inner.entities.remove(&id_for_exit);
            match prev {
                Some(EntitySlot::Passivating { pending, waiters })
                    if !inner.closing && !pending.is_empty() =>
                {
                    let spawned = spawn_entity_locked(
                        &region_for_exit,
                        &mut inner,
                        id_for_exit.clone(),
                        pending,
                    );
                    (
                        waiters,
                        Vec::new(),
                        VecDeque::new(),
                        spawned.victims,
                        Some(spawned.launch),
                    )
                }
                Some(EntitySlot::Passivating { pending, waiters }) => {
                    let sw = inner.wake_shutdown_if_empty();
                    (waiters, sw, pending, Vec::new(), None)
                }
                Some(EntitySlot::Active { lru_idx, .. }) => {
                    inner.active_count = inner.active_count.saturating_sub(1);
                    if lru_idx != LRU_NONE {
                        inner.lru_list.remove(lru_idx);
                    }
                    let sw = inner.wake_shutdown_if_empty();
                    (Vec::new(), sw, VecDeque::new(), Vec::new(), None)
                }
                None => {
                    let sw = inner.wake_shutdown_if_empty();
                    (Vec::new(), sw, VecDeque::new(), Vec::new(), None)
                }
            }
        };

        drop(dropped_pending);
        if let Some(launch) = respawn_launch {
            launch();
        }
        for victim in lru_victims {
            let _ = victim.passivate();
        }
        for waker in waiters {
            waker.wake();
        }
        for waker in shutdown_waiters {
            waker.wake();
        }
    });

    let hooks = RunnerHooks {
        on_passivate: Some(on_passivate),
        on_exit: Some(on_exit),
        id_gen: Some(Rc::clone(&inner.id_gen)),
        services: Some(inner.services.clone()),
    };

    let self_local = Some(addr.clone());
    let rt_spawn = runtime.clone();
    let launch: Box<dyn FnOnce()> = Box::new(move || {
        rt_spawn.spawn_local(run_actor_with_guard(
            actor_id,
            factory,
            rx,
            None,
            self_local,
            actor_config,
            runtime,
            boundary,
            runtime_handle,
            dyn_boundary,
            hooks,
            (),
            |_, _| {},
        ));
    });

    SpawnedEntity {
        addr,
        victims,
        launch,
    }
}

impl<Id, A, F, R, B> RegionTarget<Id, A::Msg> for LocalShardRegion<Id, A, F, R, B>
where
    Id: Ord + Clone + 'static,
    A: Actor,
    F: Fn(&Id) -> A + 'static,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    #[inline]
    fn tell_entity(
        &self,
        id: Id,
        msg: A::Msg,
    ) -> impl Future<Output = Result<(), ShardError<A::Msg>>> {
        self.tell(id, msg)
    }

    #[inline]
    fn try_tell_entity(
        &self,
        id: Id,
        msg: A::Msg,
    ) -> impl Future<Output = Result<(), ShardError<A::Msg>>> {
        core::future::ready(self.try_tell(id, msg))
    }

    #[inline]
    fn ask_entity<C: ReplyChannel>(
        &self,
        id: Id,
        make_msg: impl FnOnce(C) -> A::Msg,
    ) -> impl Future<Output = Result<C::Output, AskError>> {
        self.ask(id, make_msg)
    }
}

impl<Id, A, F, R, B> TimedRegionTarget<Id, A::Msg> for LocalShardRegion<Id, A, F, R, B>
where
    Id: Ord + Clone + 'static,
    A: Actor,
    F: Fn(&Id) -> A + 'static,
    R: ActorRuntime,
    B: PollBoundary + Clone,
{
    #[inline]
    fn ask_entity_timeout<C: ReplyChannel>(
        &self,
        id: Id,
        duration: Duration,
        make_msg: impl FnOnce(C) -> A::Msg,
    ) -> impl Future<Output = Result<C::Output, AskError>> {
        self.ask_timeout(id, duration, make_msg)
    }
}

#[cfg(test)]
mod eager_spawn_tests {
    use super::*;
    use crate::{actor::ActorContext, runner::NoCatchBoundary, runtime::Instant};
    use alloc::{boxed::Box, rc::Rc};
    use core::{
        cell::RefCell,
        future::Future,
        pin::Pin,
        task::{Context, Poll, Waker},
        time::Duration,
    };

    /// Runtime mimicking Glommio / `glommio-core` eager-poll `spawn_local`:
    /// immediately polls every newly spawned future once synchronously before
    /// returning from `spawn_local`.
    type EagerTask = Pin<Box<dyn Future<Output = ()>>>;

    #[derive(Clone, Default)]
    struct EagerPollRuntime {
        tasks: Rc<RefCell<Vec<EagerTask>>>,
    }

    impl EagerPollRuntime {
        fn drain(&self) {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            for _ in 0..16 {
                let pending = core::mem::take(&mut *self.tasks.borrow_mut());
                if pending.is_empty() {
                    break;
                }
                let mut still = Vec::new();
                for mut fut in pending {
                    if fut.as_mut().poll(&mut cx).is_pending() {
                        still.push(fut);
                    }
                }
                self.tasks.borrow_mut().extend(still);
            }
        }
    }

    impl ActorRuntime for EagerPollRuntime {
        type SleepFuture = core::future::Ready<()>;

        fn spawn_local<F: Future<Output = ()> + 'static>(&self, future: F) {
            let mut boxed: Pin<Box<dyn Future<Output = ()>>> = Box::pin(future);
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            if boxed.as_mut().poll(&mut cx).is_pending() {
                self.tasks.borrow_mut().push(boxed);
            }
        }

        fn need_preempt(&self) -> bool {
            false
        }

        async fn yield_if_needed(&self) {}

        fn now(&self) -> Instant {
            Instant::from_nanos(0)
        }

        fn sleep(&self, _duration: Duration) -> Self::SleepFuture {
            core::future::ready(())
        }
    }

    struct PingActor;

    impl Actor for PingActor {
        type Msg = ReplyTo<u32>;
        type Error = core::convert::Infallible;

        async fn handle(
            &mut self,
            msg: Self::Msg,
            _ctx: &mut ActorContext<Self>,
        ) -> Result<(), Self::Error> {
            let _ = msg.send(42);
            Ok(())
        }
    }

    #[test]
    fn eager_poll_runtime_spawn_local_does_not_reenter_region_refcell() {
        let rt = EagerPollRuntime::default();
        let region = LocalShardRegion::new(
            NodeId(0),
            ShardId(0),
            EntityConfig::default(),
            |_id: &String| PingActor,
            rt.clone(),
            NoCatchBoundary,
        );
        let (reply, mut rx) = ReplyTo::<u32>::channel();
        region
            .try_tell(String::from("alice"), reply)
            .expect("eager spawn_local must not panic on RefCell borrow");
        rt.drain();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert_eq!(Pin::new(&mut rx).poll(&mut cx), Poll::Ready(Ok(42)));
    }
}
