//! Strongly-typed Akka/Pekko-style service discovery ([`ServiceKey`],
//! [`LocalReceptionist`], [`Listing`]) and dynamic [`LocalGroupRouter`].
//!
//! Actors register themselves (or protocol-adapted [`LocalRecipient<M>`] views)
//! under a typed [`ServiceKey<M>`]. Liveness is tracked automatically via
//! [`LocalRecipient::watch_with`] so terminated actors are deregistered and
//! subscribers receive updated [`Listing`] snapshots without stale handles.

use alloc::{
    boxed::Box,
    collections::BTreeMap,
    rc::{Rc, Weak},
    string::String,
    vec::Vec,
};
use core::{
    any::{Any, TypeId, type_name},
    cell::{Cell, RefCell},
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
    time::Duration,
};

use crate::{
    error::{AskError, SendError, TrySendError},
    id::{ActorId, WatcherId},
    refs::LocalRecipient,
    reply::ReplyChannel,
    runtime::ActorRuntime,
};

/// Strongly-typed key identifying a named service protocol `M` in a receptionist.
///
/// `ServiceKey<M>` is `Send + Sync + Clone` regardless of whether `M` is `Send`,
/// making it convenient to define as shared configuration across shards.
pub struct ServiceKey<M: 'static> {
    name: String,
    _marker: PhantomData<fn(M)>,
}

impl<M: 'static> ServiceKey<M> {
    /// Creates a new typed service key for protocol `M`.
    #[inline]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _marker: PhantomData,
        }
    }

    /// Returns the human-readable service name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the runtime [`TypeId`] of protocol `M`.
    #[inline]
    pub fn protocol_type_id(&self) -> TypeId {
        TypeId::of::<M>()
    }

    /// Returns the Rust type name of protocol `M` for diagnostics.
    #[inline]
    pub fn protocol_type_name(&self) -> &'static str {
        type_name::<M>()
    }
}

impl<M: 'static> Clone for ServiceKey<M> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            _marker: PhantomData,
        }
    }
}

impl<M: 'static> fmt::Debug for ServiceKey<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServiceKey")
            .field("name", &self.name)
            .field("protocol", &type_name::<M>())
            .finish()
    }
}

impl<M: 'static> PartialEq for ServiceKey<M> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl<M: 'static> Eq for ServiceKey<M> {}

impl<M: 'static> Hash for ServiceKey<M> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        TypeId::of::<M>().hash(state);
    }
}

/// Point-in-time snapshot of live service instances registered under a [`ServiceKey`].
#[derive(Clone, Debug)]
pub struct Listing<R> {
    service_name: String,
    instances: Vec<R>,
}

impl<R> Listing<R> {
    /// Creates a new listing snapshot.
    #[inline]
    pub fn new(service_name: String, instances: Vec<R>) -> Self {
        Self {
            service_name,
            instances,
        }
    }

    /// Name of the [`ServiceKey`] this listing belongs to.
    #[inline]
    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// Live service handles ordered deterministically by [`ActorId`].
    #[inline]
    pub fn instances(&self) -> &[R] {
        &self.instances
    }

    /// Number of currently live service instances.
    #[inline]
    pub fn len(&self) -> usize {
        self.instances.len()
    }

    /// Returns `true` if no instances are currently registered.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.instances.is_empty()
    }

    /// Iterates over the registered service handles.
    #[inline]
    pub fn iter(&self) -> core::slice::Iter<'_, R> {
        self.instances.iter()
    }

    /// Consumes this listing into its underlying handle vector.
    #[inline]
    pub fn into_instances(self) -> Vec<R> {
        self.instances
    }
}

impl<M> Listing<LocalRecipient<M>> {
    /// Returns `true` if `actor_id` is present in this listing.
    #[inline]
    pub fn contains_id(&self, actor_id: ActorId) -> bool {
        self.instances.iter().any(|r| r.id() == actor_id)
    }
}

/// Opaque handle identifying a receptionist subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubscriptionId(pub u64);

/// Errors returned by receptionist registration, lookup, or subscription operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReceptionistError {
    /// A service key with the same name is already bound to a different protocol type `M`.
    TypeMismatch {
        /// Service key name.
        key: String,
        /// Existing registered protocol type name.
        expected: &'static str,
        /// Conflicting requested protocol type name.
        actual: &'static str,
    },
    /// Attempted to register an actor whose mailbox is already closed.
    ActorClosed(ActorId),
}

impl fmt::Display for ReceptionistError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeMismatch {
                key,
                expected,
                actual,
            } => write!(
                f,
                "service key `{key}` protocol mismatch: expected `{expected}`, got `{actual}`"
            ),
            Self::ActorClosed(id) => write!(f, "cannot register closed actor {id}"),
        }
    }
}

pub use tablet_topology::{DEFAULT_VIRTUAL_NODES, MAX_VIRTUAL_NODES};

/// Routing policy used by [`LocalGroupRouter`], cross-shard `GroupRouter`,
/// `ClusterGroupRouter`, and `PoolRouter`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RoutingStrategy {
    /// Distributes messages evenly across live routees in deterministic round-robin order.
    #[default]
    RoundRobin,
    /// Delivers a cloned message to every currently live routee.
    Broadcast,
    /// Deterministically maps routing keys onto live routees via a virtual-node
    /// consistent-hash ring ([`ConsistentHashRing`]) for warm-cache locality.
    ConsistentHash,
}

/// Deterministic `#![no_std]` virtual-node consistent-hash ring mapping arbitrary
/// `K: Hash` keys onto routee indices (`0..routees.len()`).
///
/// Delegates to [`tablet_topology::ConsistentHashRing`] with fixed FNV-1a + SplitMix64
/// hashing over `(ActorId, vnode)` so every shard and every cluster node computes
/// identical ring placements independent of randomized `std` hashers.
#[derive(Clone, Debug, Default)]
pub struct ConsistentHashRing {
    inner: tablet_topology::ConsistentHashRing,
}

impl ConsistentHashRing {
    /// Builds a consistent-hash ring for `actor_ids` with `virtual_nodes` replicas per routee
    /// (clamped to `1..=MAX_VIRTUAL_NODES`).
    pub fn from_actor_ids(actor_ids: &[ActorId], virtual_nodes: usize) -> Self {
        let inner =
            tablet_topology::ConsistentHashRing::from_indexed(actor_ids.len(), virtual_nodes, |idx, h| {
                let id = actor_ids[idx];
                h.write(&id.node().as_u32().to_le_bytes());
                h.write(&id.shard().as_u16().to_le_bytes());
                h.write(&id.local_id().as_u64().to_le_bytes());
            });
        Self { inner }
    }

    /// Returns the number of virtual nodes per routee configured on this ring.
    #[inline]
    pub const fn virtual_nodes(&self) -> usize {
        self.inner.virtual_nodes()
    }

    /// Returns `true` if the ring has no routees.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Returns the deterministic 64-bit FNV-1a ring hash for `key`.
    #[inline]
    pub fn hash_key<K: Hash + ?Sized>(key: &K) -> u64 {
        tablet_topology::ConsistentHashRing::hash_key(key)
    }

    /// Selects the routee index (`0..actor_ids.len()`) owning `key`, or `None` if empty.
    #[inline]
    pub fn pick_index<K: Hash + ?Sized>(&self, key: &K) -> Option<usize> {
        self.inner.pick_index(key)
    }
}

/// Errors returned by dynamic group routers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouterError {
    /// No live service instances are currently registered under the target [`ServiceKey`].
    NoRoutees,
    /// All candidate routee mailboxes were closed.
    Closed,
    /// Selected routee mailbox was full on `try_tell`.
    Full,
    /// Underlying `ask` request failed or timed out.
    Ask(AskError),
}

impl fmt::Display for RouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoRoutees => f.write_str("no live routees registered for service key"),
            Self::Closed => f.write_str("all routee mailboxes are closed"),
            Self::Full => f.write_str("selected routee mailbox is full"),
            Self::Ask(err) => write!(f, "routed ask failed: {err}"),
        }
    }
}

impl From<SendError<()>> for RouterError {
    fn from(_: SendError<()>) -> Self {
        Self::Closed
    }
}

impl From<TrySendError<()>> for RouterError {
    fn from(err: TrySendError<()>) -> Self {
        match err {
            TrySendError::Full(()) => Self::Full,
            TrySendError::Closed(()) | TrySendError::Unavailable => Self::Closed,
        }
    }
}

impl From<AskError> for RouterError {
    fn from(err: AskError) -> Self {
        Self::Ask(err)
    }
}

type LocalSubscriberCb<M> = Rc<dyn Fn(Listing<LocalRecipient<M>>)>;

struct RegisteredLocal<M> {
    recipient: LocalRecipient<M>,
    watcher_id: Option<WatcherId>,
}

struct LocalSubEntry<M> {
    callback: LocalSubscriberCb<M>,
    unwatch_fn: Option<Box<dyn FnOnce()>>,
}

struct LocalKeyBucket<M: 'static> {
    service_name: String,
    entries: BTreeMap<ActorId, RegisteredLocal<M>>,
    subscribers: BTreeMap<SubscriptionId, LocalSubEntry<M>>,
}

impl<M: 'static> LocalKeyBucket<M> {
    fn new(service_name: String) -> Self {
        Self {
            service_name,
            entries: BTreeMap::new(),
            subscribers: BTreeMap::new(),
        }
    }

    fn snapshot(&self) -> Listing<LocalRecipient<M>> {
        let instances = self
            .entries
            .values()
            .map(|e| e.recipient.clone())
            .collect();
        Listing::new(self.service_name.clone(), instances)
    }

    fn subscriber_callbacks(&self) -> Vec<LocalSubscriberCb<M>> {
        self.subscribers
            .values()
            .map(|s| Rc::clone(&s.callback))
            .collect()
    }
}

trait AnyLocalBucket {
    fn protocol_type_id(&self) -> TypeId;
    fn protocol_type_name(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce()>>;
    fn is_empty(&self) -> bool;
}

impl<M: 'static> AnyLocalBucket for LocalKeyBucket<M> {
    fn protocol_type_id(&self) -> TypeId {
        TypeId::of::<M>()
    }

    fn protocol_type_name(&self) -> &'static str {
        type_name::<M>()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce()>> {
        self.subscribers.remove(&sub_id).and_then(|s| s.unwatch_fn)
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.subscribers.is_empty()
    }
}

struct LocalReceptionistInner {
    next_sub_id: u64,
    buckets: BTreeMap<String, Box<dyn AnyLocalBucket>>,
    sub_to_key: BTreeMap<SubscriptionId, String>,
}

impl LocalReceptionistInner {
    fn new() -> Self {
        Self {
            next_sub_id: 1,
            buckets: BTreeMap::new(),
            sub_to_key: BTreeMap::new(),
        }
    }

    fn alloc_sub_id(&mut self) -> SubscriptionId {
        let id = SubscriptionId(self.next_sub_id);
        self.next_sub_id = self.next_sub_id.wrapping_add(1).max(1);
        id
    }

    fn get_or_create_bucket<M: 'static>(
        &mut self,
        key: &ServiceKey<M>,
    ) -> Result<&mut LocalKeyBucket<M>, ReceptionistError> {
        if let Some(existing) = self.buckets.get(key.name())
            && existing.protocol_type_id() != TypeId::of::<M>()
        {
            return Err(ReceptionistError::TypeMismatch {
                key: String::from(key.name()),
                expected: existing.protocol_type_name(),
                actual: type_name::<M>(),
            });
        }
        let bucket = self
            .buckets
            .entry(String::from(key.name()))
            .or_insert_with(|| Box::new(LocalKeyBucket::<M>::new(String::from(key.name()))));
        Ok(bucket
            .as_any_mut()
            .downcast_mut::<LocalKeyBucket<M>>()
            .expect("bucket protocol verified above"))
    }

    fn get_bucket<M: 'static>(
        &self,
        key: &ServiceKey<M>,
    ) -> Result<Option<&LocalKeyBucket<M>>, ReceptionistError> {
        let Some(existing) = self.buckets.get(key.name()) else {
            return Ok(None);
        };
        if existing.protocol_type_id() != TypeId::of::<M>() {
            return Err(ReceptionistError::TypeMismatch {
                key: String::from(key.name()),
                expected: existing.protocol_type_name(),
                actual: type_name::<M>(),
            });
        }
        Ok(existing.as_any().downcast_ref::<LocalKeyBucket<M>>())
    }

    fn get_bucket_mut<M: 'static>(
        &mut self,
        key: &ServiceKey<M>,
    ) -> Result<Option<&mut LocalKeyBucket<M>>, ReceptionistError> {
        let Some(existing) = self.buckets.get_mut(key.name()) else {
            return Ok(None);
        };
        if existing.protocol_type_id() != TypeId::of::<M>() {
            return Err(ReceptionistError::TypeMismatch {
                key: String::from(key.name()),
                expected: existing.protocol_type_name(),
                actual: type_name::<M>(),
            });
        }
        Ok(existing.as_any_mut().downcast_mut::<LocalKeyBucket<M>>())
    }

    fn gc_bucket_if_empty(&mut self, name: &str) {
        if self.buckets.get(name).is_some_and(|b| b.is_empty()) {
            self.buckets.remove(name);
        }
    }
}

/// Shard-local, zero-atomic typed service registry (`!Send + Clone`).
///
/// Automatically tracks registered actor liveness via [`LocalRecipient::watch_with`]
/// and notifies subscribed listeners whenever service membership changes.
#[derive(Clone)]
pub struct LocalReceptionist {
    inner: Rc<RefCell<LocalReceptionistInner>>,
}

impl Default for LocalReceptionist {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for LocalReceptionist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let key_count = self.inner.borrow().buckets.len();
        f.debug_struct("LocalReceptionist")
            .field("keys", &key_count)
            .finish()
    }
}

impl LocalReceptionist {
    /// Creates an empty shard-local receptionist.
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(LocalReceptionistInner::new())),
        }
    }

    /// Registers an actor or protocol-adapted [`LocalRecipient<M>`] under `key`.
    ///
    /// - Re-registering the same [`ActorId`] under the same key updates its recipient
    ///   idempotently without attaching duplicate watchers.
    /// - Automatically deregisters the actor and notifies subscribers when it terminates.
    pub fn register<M: 'static>(
        &self,
        key: &ServiceKey<M>,
        target: impl Into<LocalRecipient<M>>,
    ) -> Result<(), ReceptionistError> {
        let recipient: LocalRecipient<M> = target.into();
        let actor_id = recipient.id();
        if recipient.is_closed() {
            return Err(ReceptionistError::ActorClosed(actor_id));
        }

        let need_watch = {
            let mut inner = self.inner.borrow_mut();
            let bucket = inner.get_or_create_bucket(key)?;
            if let Some(existing) = bucket.entries.get_mut(&actor_id) {
                existing.recipient = recipient.clone();
                false
            } else {
                bucket.entries.insert(
                    actor_id,
                    RegisteredLocal {
                        recipient: recipient.clone(),
                        watcher_id: None,
                    },
                );
                true
            }
        };

        if need_watch {
            let weak: Weak<RefCell<LocalReceptionistInner>> = Rc::downgrade(&self.inner);
            let key_clone = key.clone();
            let wid = recipient.watch_with(Box::new(move |_| {
                if let Some(strong) = weak.upgrade() {
                    let rec = LocalReceptionist { inner: strong };
                    let _ = rec.remove_internal(&key_clone, actor_id, false);
                }
            }));

            let notify = {
                let mut inner = self.inner.borrow_mut();
                if let Ok(Some(bucket)) = inner.get_bucket_mut(key) {
                    if let Some(entry) = bucket.entries.get_mut(&actor_id) {
                        entry.watcher_id = Some(wid);
                        Some((bucket.snapshot(), bucket.subscriber_callbacks()))
                    } else {
                        None
                    }
                } else {
                    None
                }
            };

            if let Some((listing, callbacks)) = notify {
                for cb in callbacks {
                    cb(listing.clone());
                }
            }
        } else {
            let notify = {
                let inner = self.inner.borrow();
                inner
                    .get_bucket(key)
                    .ok()
                    .flatten()
                    .map(|b| (b.snapshot(), b.subscriber_callbacks()))
            };
            if let Some((listing, callbacks)) = notify {
                for cb in callbacks {
                    cb(listing.clone());
                }
            }
        }

        Ok(())
    }

    /// Explicitly removes `actor_id` from `key`, cancelling its liveness watcher and
    /// notifying active subscribers.
    pub fn deregister<M: 'static>(&self, key: &ServiceKey<M>, actor_id: ActorId) -> bool {
        self.remove_internal(key, actor_id, true)
    }

    fn remove_internal<M: 'static>(
        &self,
        key: &ServiceKey<M>,
        actor_id: ActorId,
        unwatch_target: bool,
    ) -> bool {
        let (removed, notify) = {
            let mut inner = self.inner.borrow_mut();
            let Ok(Some(bucket)) = inner.get_bucket_mut(key) else {
                return false;
            };
            let removed = bucket.entries.remove(&actor_id);
            let notify = if removed.is_some() {
                Some((bucket.snapshot(), bucket.subscriber_callbacks()))
            } else {
                None
            };
            inner.gc_bucket_if_empty(key.name());
            (removed, notify)
        };

        if let Some(entry) = removed {
            if unwatch_target
                && let Some(wid) = entry.watcher_id
            {
                let _ = entry.recipient.unwatch(wid);
            }
            if let Some((listing, callbacks)) = notify {
                for cb in callbacks {
                    cb(listing.clone());
                }
            }
            true
        } else {
            false
        }
    }

    /// Returns a point-in-time [`Listing`] of all live instances registered under `key`.
    pub fn find<M: 'static>(
        &self,
        key: &ServiceKey<M>,
    ) -> Result<Listing<LocalRecipient<M>>, ReceptionistError> {
        let inner = self.inner.borrow();
        match inner.get_bucket(key)? {
            Some(bucket) => Ok(bucket.snapshot()),
            None => Ok(Listing::new(String::from(key.name()), Vec::new())),
        }
    }

    /// Subscribes an actor (via a [`LocalRecipient`] accepting [`Listing`]) to membership
    /// updates for `key`.
    ///
    /// Delivers the current [`Listing`] immediately and automatically unsubscribes
    /// if the subscriber actor terminates.
    pub fn subscribe<M: 'static>(
        &self,
        key: &ServiceKey<M>,
        subscriber: impl Into<LocalRecipient<Listing<LocalRecipient<M>>>>,
    ) -> Result<SubscriptionId, ReceptionistError> {
        let sub_recipient: LocalRecipient<Listing<LocalRecipient<M>>> = subscriber.into();
        if sub_recipient.is_closed() {
            return Err(ReceptionistError::ActorClosed(sub_recipient.id()));
        }
        let delivery_target = sub_recipient.clone();
        let cb: LocalSubscriberCb<M> = Rc::new(move |listing| {
            let _ = delivery_target.try_tell(listing);
        });

        let (sub_id, initial_listing) = {
            let mut inner = self.inner.borrow_mut();
            let sub_id = inner.alloc_sub_id();
            let bucket = inner.get_or_create_bucket(key)?;
            bucket.subscribers.insert(
                sub_id,
                LocalSubEntry {
                    callback: Rc::clone(&cb),
                    unwatch_fn: None,
                },
            );
            let snapshot = bucket.snapshot();
            inner.sub_to_key.insert(sub_id, String::from(key.name()));
            (sub_id, snapshot)
        };

        let weak = Rc::downgrade(&self.inner);
        let wid = sub_recipient.watch_with(Box::new(move |_| {
            if let Some(strong) = weak.upgrade() {
                let rec = LocalReceptionist { inner: strong };
                let _ = rec.unsubscribe_internal(sub_id, false);
            }
        }));

        let unwatch_target = sub_recipient.clone();
        {
            let mut inner = self.inner.borrow_mut();
            if let Ok(Some(bucket)) = inner.get_bucket_mut(key)
                && let Some(entry) = bucket.subscribers.get_mut(&sub_id)
            {
                entry.unwatch_fn = Some(Box::new(move || {
                    let _ = unwatch_target.unwatch(wid);
                }));
            }
        }

        cb(initial_listing);
        Ok(sub_id)
    }

    /// Subscribes a direct callback to membership updates for `key`, immediately
    /// invoking it with the current [`Listing`].
    pub fn subscribe_callback<M: 'static>(
        &self,
        key: &ServiceKey<M>,
        callback: impl Fn(Listing<LocalRecipient<M>>) + 'static,
    ) -> Result<SubscriptionId, ReceptionistError> {
        let cb: LocalSubscriberCb<M> = Rc::new(callback);
        let (sub_id, initial_listing) = {
            let mut inner = self.inner.borrow_mut();
            let sub_id = inner.alloc_sub_id();
            let bucket = inner.get_or_create_bucket(key)?;
            bucket.subscribers.insert(
                sub_id,
                LocalSubEntry {
                    callback: Rc::clone(&cb),
                    unwatch_fn: None,
                },
            );
            let snapshot = bucket.snapshot();
            inner.sub_to_key.insert(sub_id, String::from(key.name()));
            (sub_id, snapshot)
        };
        cb(initial_listing);
        Ok(sub_id)
    }

    /// Cancels a subscription previously returned by [`Self::subscribe`] or
    /// [`Self::subscribe_callback`].
    pub fn unsubscribe(&self, sub_id: SubscriptionId) -> bool {
        self.unsubscribe_internal(sub_id, true)
    }

    fn unsubscribe_internal(&self, sub_id: SubscriptionId, run_unwatch: bool) -> bool {
        let (removed, unwatch_fn) = {
            let mut inner = self.inner.borrow_mut();
            let Some(key_name) = inner.sub_to_key.remove(&sub_id) else {
                return false;
            };
            let unwatch = inner
                .buckets
                .get_mut(&key_name)
                .and_then(|b| b.remove_subscriber(sub_id));
            inner.gc_bucket_if_empty(&key_name);
            (true, unwatch)
        };
        if run_unwatch && let Some(f) = unwatch_fn {
            f();
        }
        removed
    }

    /// Creates a dynamic [`LocalGroupRouter`] backed by live registrations under `key`.
    pub fn group_router<M: 'static>(
        &self,
        key: &ServiceKey<M>,
        strategy: RoutingStrategy,
    ) -> Result<LocalGroupRouter<M>, ReceptionistError> {
        LocalGroupRouter::new(self.clone(), key, strategy)
    }
}

struct LocalRouterTable<M> {
    routees: Vec<LocalRecipient<M>>,
    ring: ConsistentHashRing,
}

/// Dynamic shard-local router subscribed to a [`ServiceKey<M>`] on a [`LocalReceptionist`].
///
/// Automatically updates its live routee list whenever instances register, deregister,
/// or terminate, and unsubscribes cleanly when dropped.
pub struct LocalGroupRouter<M: 'static> {
    receptionist: LocalReceptionist,
    sub_id: SubscriptionId,
    strategy: RoutingStrategy,
    table: Rc<RefCell<LocalRouterTable<M>>>,
    cursor: Cell<usize>,
}

impl<M: 'static> Drop for LocalGroupRouter<M> {
    fn drop(&mut self) {
        let _ = self.receptionist.unsubscribe(self.sub_id);
    }
}

impl<M: 'static> fmt::Debug for LocalGroupRouter<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalGroupRouter")
            .field("strategy", &self.strategy)
            .field("routees", &self.table.borrow().routees.len())
            .finish()
    }
}

impl<M: 'static> LocalGroupRouter<M> {
    /// Creates a router subscribed to `key` using `strategy`.
    pub fn new(
        receptionist: LocalReceptionist,
        key: &ServiceKey<M>,
        strategy: RoutingStrategy,
    ) -> Result<Self, ReceptionistError> {
        let table = Rc::new(RefCell::new(LocalRouterTable {
            routees: Vec::new(),
            ring: ConsistentHashRing::default(),
        }));
        let table_cb = Rc::clone(&table);
        let sub_id = receptionist.subscribe_callback(key, move |listing| {
            let routees = listing.into_instances();
            let ids: Vec<ActorId> = routees.iter().map(LocalRecipient::id).collect();
            let ring = ConsistentHashRing::from_actor_ids(&ids, DEFAULT_VIRTUAL_NODES);
            let mut guard = table_cb.borrow_mut();
            guard.routees = routees;
            guard.ring = ring;
        })?;
        Ok(Self {
            receptionist,
            sub_id,
            strategy,
            table,
            cursor: Cell::new(0),
        })
    }

    /// Number of currently live routees.
    #[inline]
    pub fn routee_count(&self) -> usize {
        self.table.borrow().routees.len()
    }

    /// Returns the configured [`RoutingStrategy`].
    #[inline]
    pub fn strategy(&self) -> RoutingStrategy {
        self.strategy
    }

    fn pick_round_robin(&self) -> Option<LocalRecipient<M>> {
        let tbl = self.table.borrow();
        let len = tbl.routees.len();
        if len == 0 {
            return None;
        }
        let idx = self.cursor.get() % len;
        self.cursor.set(idx.wrapping_add(1));
        Some(tbl.routees[idx].clone())
    }

    fn pick_consistent_hash<K: Hash + ?Sized>(&self, key: &K) -> Option<LocalRecipient<M>> {
        let tbl = self.table.borrow();
        let idx = tbl.ring.pick_index(key)?;
        tbl.routees.get(idx).cloned()
    }

    /// Routes a single message to the next live routee (round-robin).
    pub async fn tell(&self, msg: M) -> Result<(), RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await?;
        Ok(())
    }

    /// Non-blockingly routes a single message to the next live routee (round-robin).
    pub fn try_tell(&self, msg: M) -> Result<(), RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        target.try_tell(msg)?;
        Ok(())
    }

    /// Deterministically routes `msg` to the live routee owning `key` on the consistent-hash ring.
    pub async fn tell_keyed<K: Hash + ?Sized>(&self, key: &K, msg: M) -> Result<(), RouterError> {
        let target = self.pick_consistent_hash(key).ok_or(RouterError::NoRoutees)?;
        target.tell(msg).await?;
        Ok(())
    }

    /// Non-blockingly routes `msg` to the live routee owning `key` on the consistent-hash ring.
    pub fn try_tell_keyed<K: Hash + ?Sized>(&self, key: &K, msg: M) -> Result<(), RouterError> {
        let target = self.pick_consistent_hash(key).ok_or(RouterError::NoRoutees)?;
        target.try_tell(msg)?;
        Ok(())
    }

    /// Broadcasts `msg` (cloned) to every currently live routee, returning the number
    /// of routees that accepted the message.
    pub async fn broadcast(&self, msg: M) -> Result<usize, RouterError>
    where
        M: Clone,
    {
        self.broadcast_with(|| msg.clone()).await
    }

    /// Broadcasts messages constructed by `make_msg` to every currently live routee,
    /// supporting protocol enums that are not `Clone` (for example enums containing reply tokens).
    pub async fn broadcast_with(&self, mut make_msg: impl FnMut() -> M) -> Result<usize, RouterError> {
        let targets: Vec<LocalRecipient<M>> = self.table.borrow().routees.clone();
        if targets.is_empty() {
            return Err(RouterError::NoRoutees);
        }
        let mut delivered = 0usize;
        for target in targets {
            if target.tell(make_msg()).await.is_ok() {
                delivered += 1;
            }
        }
        if delivered == 0 {
            Err(RouterError::Closed)
        } else {
            Ok(delivered)
        }
    }

    /// Sends a typed request to the next live routee and awaits its reply.
    pub async fn ask<C: ReplyChannel>(
        &self,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        Ok(target.ask(make_msg).await?)
    }

    /// Sends a typed request to the live routee owning `key` on the consistent-hash ring.
    pub async fn ask_keyed<K: Hash + ?Sized, C: ReplyChannel>(
        &self,
        key: &K,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, RouterError> {
        let target = self.pick_consistent_hash(key).ok_or(RouterError::NoRoutees)?;
        Ok(target.ask(make_msg).await?)
    }

    /// Sends a typed request to the next live routee with a whole-operation deadline.
    pub async fn ask_timeout<R: ActorRuntime, C: ReplyChannel>(
        &self,
        runtime: &R,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, RouterError> {
        let target = self.pick_round_robin().ok_or(RouterError::NoRoutees)?;
        Ok(target.ask_timeout(runtime, duration, make_msg).await?)
    }

    /// Sends a typed request to the live routee owning `key` with a whole-operation deadline.
    pub async fn ask_keyed_timeout<K: Hash + ?Sized, R: ActorRuntime, C: ReplyChannel>(
        &self,
        key: &K,
        runtime: &R,
        duration: Duration,
        make_msg: impl FnOnce(C) -> M,
    ) -> Result<C::Output, RouterError> {
        let target = self.pick_consistent_hash(key).ok_or(RouterError::NoRoutees)?;
        Ok(target.ask_timeout(runtime, duration, make_msg).await?)
    }
}
