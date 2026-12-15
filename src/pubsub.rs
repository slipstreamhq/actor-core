//! Typed topic publish/subscribe ([`Topic<E>`] and [`LocalEventBus`]).
//!
//! Decouples event publishers from subscriber actors without requiring manual
//! `GroupRouter` setup. Subscribers are monitored via [`LocalRecipient::watch_with`]
//! and automatically unsubscribed when they terminate.

use alloc::{
    boxed::Box,
    collections::BTreeMap,
    rc::{Rc, Weak},
    string::String,
    vec::Vec,
};
use core::{
    any::{Any, TypeId, type_name},
    cell::RefCell,
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
};

use crate::{
    id::{ActorId, WatcherId},
    receptionist::SubscriptionId,
    refs::LocalRecipient,
};

/// Strongly-typed topic key identifying an event stream of type `E`.
///
/// `Topic<E>` is `Send + Sync + Clone` regardless of whether `E` is `Send`.
pub struct Topic<E: 'static> {
    name: String,
    _marker: PhantomData<fn(E)>,
}

impl<E: 'static> Topic<E> {
    /// Creates a new typed topic key for event type `E`.
    #[inline]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _marker: PhantomData,
        }
    }

    /// Returns the human-readable topic name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the runtime [`TypeId`] of event type `E`.
    #[inline]
    pub fn event_type_id(&self) -> TypeId {
        TypeId::of::<E>()
    }
}

impl<E: 'static> Clone for Topic<E> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            _marker: PhantomData,
        }
    }
}

impl<E: 'static> fmt::Debug for Topic<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Topic")
            .field("name", &self.name)
            .field("event", &type_name::<E>())
            .finish()
    }
}

impl<E: 'static> PartialEq for Topic<E> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl<E: 'static> Eq for Topic<E> {}

impl<E: 'static> Hash for Topic<E> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        TypeId::of::<E>().hash(state);
    }
}

/// Errors returned by [`LocalEventBus`] (and cross-shard `EventBus`) operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PubSubError {
    /// A topic with the same name is already bound to a different event type `E`.
    TypeMismatch {
        /// Topic name.
        topic: String,
        /// Existing registered event type name.
        expected: &'static str,
        /// Conflicting requested event type name.
        actual: &'static str,
    },
    /// Attempted to subscribe an actor whose mailbox is already closed.
    ActorClosed(ActorId),
}

impl fmt::Display for PubSubError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeMismatch {
                topic,
                expected,
                actual,
            } => write!(
                f,
                "topic `{topic}` event type mismatch: expected `{expected}`, got `{actual}`"
            ),
            Self::ActorClosed(id) => write!(f, "cannot subscribe closed actor {id}"),
        }
    }
}

struct LocalSub<E> {
    recipient: LocalRecipient<E>,
    watcher_id: Option<WatcherId>,
}

struct LocalTopicBucket<E: 'static> {
    subscribers: BTreeMap<SubscriptionId, LocalSub<E>>,
}

impl<E: 'static> LocalTopicBucket<E> {
    fn new() -> Self {
        Self {
            subscribers: BTreeMap::new(),
        }
    }
}

trait AnyLocalTopic {
    fn event_type_id(&self) -> TypeId;
    fn event_type_name(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce()>>;
    fn is_empty(&self) -> bool;
}

impl<E: 'static> AnyLocalTopic for LocalTopicBucket<E> {
    fn event_type_id(&self) -> TypeId {
        TypeId::of::<E>()
    }

    fn event_type_name(&self) -> &'static str {
        type_name::<E>()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn remove_subscriber(&mut self, sub_id: SubscriptionId) -> Option<Box<dyn FnOnce()>> {
        let entry = self.subscribers.remove(&sub_id)?;
        let wid = entry.watcher_id?;
        let target = entry.recipient;
        Some(Box::new(move || {
            let _ = target.unwatch(wid);
        }))
    }

    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }
}

struct LocalEventBusInner {
    next_sub_id: u64,
    topics: BTreeMap<String, Box<dyn AnyLocalTopic>>,
    sub_to_topic: BTreeMap<SubscriptionId, String>,
}

impl LocalEventBusInner {
    fn new() -> Self {
        Self {
            next_sub_id: 1,
            topics: BTreeMap::new(),
            sub_to_topic: BTreeMap::new(),
        }
    }

    fn alloc_sub_id(&mut self) -> SubscriptionId {
        let id = SubscriptionId(self.next_sub_id);
        self.next_sub_id = self.next_sub_id.wrapping_add(1).max(1);
        id
    }

    fn get_or_create_bucket<E: 'static>(
        &mut self,
        topic: &Topic<E>,
    ) -> Result<&mut LocalTopicBucket<E>, PubSubError> {
        if let Some(existing) = self.topics.get(topic.name())
            && existing.event_type_id() != TypeId::of::<E>()
        {
            return Err(PubSubError::TypeMismatch {
                topic: String::from(topic.name()),
                expected: existing.event_type_name(),
                actual: type_name::<E>(),
            });
        }
        let bucket = self
            .topics
            .entry(String::from(topic.name()))
            .or_insert_with(|| Box::new(LocalTopicBucket::<E>::new()));
        Ok(bucket
            .as_any_mut()
            .downcast_mut::<LocalTopicBucket<E>>()
            .expect("topic event type verified above"))
    }

    fn get_bucket<E: 'static>(
        &self,
        topic: &Topic<E>,
    ) -> Result<Option<&LocalTopicBucket<E>>, PubSubError> {
        let Some(existing) = self.topics.get(topic.name()) else {
            return Ok(None);
        };
        if existing.event_type_id() != TypeId::of::<E>() {
            return Err(PubSubError::TypeMismatch {
                topic: String::from(topic.name()),
                expected: existing.event_type_name(),
                actual: type_name::<E>(),
            });
        }
        Ok(existing.as_any().downcast_ref::<LocalTopicBucket<E>>())
    }

    fn get_bucket_mut<E: 'static>(
        &mut self,
        topic: &Topic<E>,
    ) -> Result<Option<&mut LocalTopicBucket<E>>, PubSubError> {
        let Some(existing) = self.topics.get_mut(topic.name()) else {
            return Ok(None);
        };
        if existing.event_type_id() != TypeId::of::<E>() {
            return Err(PubSubError::TypeMismatch {
                topic: String::from(topic.name()),
                expected: existing.event_type_name(),
                actual: type_name::<E>(),
            });
        }
        Ok(existing.as_any_mut().downcast_mut::<LocalTopicBucket<E>>())
    }

    fn gc_topic_if_empty(&mut self, name: &str) {
        if self.topics.get(name).is_some_and(|b| b.is_empty()) {
            self.topics.remove(name);
        }
    }
}

/// Shard-local, zero-atomic typed topic publish/subscribe bus (`!Send + Clone`).
///
/// Automatically unsubscribes terminated actors via [`LocalRecipient::watch_with`].
#[derive(Clone)]
pub struct LocalEventBus {
    inner: Rc<RefCell<LocalEventBusInner>>,
}

impl Default for LocalEventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for LocalEventBus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalEventBus")
            .field("topics", &self.inner.borrow().topics.len())
            .finish()
    }
}

impl LocalEventBus {
    /// Creates an empty shard-local event bus.
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(LocalEventBusInner::new())),
        }
    }

    /// Subscribes an actor (or protocol-adapted [`LocalRecipient<E>`]) to `topic`.
    ///
    /// Automatically unsubscribes when the subscriber terminates.
    pub fn subscribe<E: 'static>(
        &self,
        topic: &Topic<E>,
        target: impl Into<LocalRecipient<E>>,
    ) -> Result<SubscriptionId, PubSubError> {
        let recipient: LocalRecipient<E> = target.into();
        if recipient.is_closed() {
            return Err(PubSubError::ActorClosed(recipient.id()));
        }

        let sub_id = {
            let mut inner = self.inner.borrow_mut();
            let sub_id = inner.alloc_sub_id();
            let bucket = inner.get_or_create_bucket(topic)?;
            bucket.subscribers.insert(
                sub_id,
                LocalSub {
                    recipient: recipient.clone(),
                    watcher_id: None,
                },
            );
            inner.sub_to_topic.insert(sub_id, String::from(topic.name()));
            sub_id
        };

        let weak: Weak<RefCell<LocalEventBusInner>> = Rc::downgrade(&self.inner);
        let wid = recipient.watch_with(Box::new(move |_| {
            if let Some(strong) = weak.upgrade() {
                let bus = LocalEventBus { inner: strong };
                let _ = bus.unsubscribe_internal(sub_id, false);
            }
        }));

        let mut inner = self.inner.borrow_mut();
        if let Ok(Some(bucket)) = inner.get_bucket_mut(topic)
            && let Some(entry) = bucket.subscribers.get_mut(&sub_id)
        {
            entry.watcher_id = Some(wid);
        }

        Ok(sub_id)
    }

    /// Cancels a subscription returned by [`Self::subscribe`].
    pub fn unsubscribe(&self, sub_id: SubscriptionId) -> bool {
        self.unsubscribe_internal(sub_id, true)
    }

    fn unsubscribe_internal(&self, sub_id: SubscriptionId, run_unwatch: bool) -> bool {
        let (removed, unwatch_fn) = {
            let mut inner = self.inner.borrow_mut();
            let Some(topic_name) = inner.sub_to_topic.remove(&sub_id) else {
                return false;
            };
            let unwatch = inner
                .topics
                .get_mut(&topic_name)
                .and_then(|b| b.remove_subscriber(sub_id));
            inner.gc_topic_if_empty(&topic_name);
            (true, unwatch)
        };
        if run_unwatch && let Some(f) = unwatch_fn {
            f();
        }
        removed
    }

    /// Non-blockingly publishes `event` to every live subscriber of `topic` via `try_tell`,
    /// returning how many subscribers accepted the event.
    pub fn publish<E: Clone + 'static>(
        &self,
        topic: &Topic<E>,
        event: E,
    ) -> Result<usize, PubSubError> {
        let targets: Vec<LocalRecipient<E>> = {
            let inner = self.inner.borrow();
            match inner.get_bucket(topic)? {
                Some(bucket) => bucket
                    .subscribers
                    .values()
                    .map(|s| s.recipient.clone())
                    .collect(),
                None => return Ok(0),
            }
        };

        let mut delivered = 0usize;
        let len = targets.len();
        for (i, target) in targets.into_iter().enumerate() {
            let msg = if i + 1 == len {
                return Ok(delivered + usize::from(target.try_tell(event).is_ok()));
            } else {
                event.clone()
            };
            if target.try_tell(msg).is_ok() {
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Asynchronously publishes `event` with bounded backpressure to every live subscriber
    /// of `topic`, returning how many subscribers accepted the event.
    pub async fn publish_async<E: Clone + 'static>(
        &self,
        topic: &Topic<E>,
        event: E,
    ) -> Result<usize, PubSubError> {
        let targets: Vec<LocalRecipient<E>> = {
            let inner = self.inner.borrow();
            match inner.get_bucket(topic)? {
                Some(bucket) => bucket
                    .subscribers
                    .values()
                    .map(|s| s.recipient.clone())
                    .collect(),
                None => return Ok(0),
            }
        };

        let mut delivered = 0usize;
        let len = targets.len();
        for (i, target) in targets.into_iter().enumerate() {
            let msg = if i + 1 == len {
                return Ok(delivered + usize::from(target.tell(event).await.is_ok()));
            } else {
                event.clone()
            };
            if target.tell(msg).await.is_ok() {
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Returns the number of live subscribers registered for `topic`.
    pub fn subscriber_count<E: 'static>(&self, topic: &Topic<E>) -> Result<usize, PubSubError> {
        let inner = self.inner.borrow();
        Ok(inner
            .get_bucket(topic)?
            .map_or(0, |b| b.subscribers.len()))
    }
}
