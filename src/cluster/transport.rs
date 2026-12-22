//! `#![no_std]` runtime-agnostic peer links, priority dual-lane outbound batching,
//! node-wide reply/delivery correlation tables, inbound handshake, and full-duplex
//! session frame dispatch.

use alloc::{
    boxed::Box,
    collections::{BTreeMap, BTreeSet, VecDeque},
    rc::Rc,
    string::String,
    vec::Vec,
};
use core::{
    cell::RefCell,
    fmt,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

use crate::{
    cluster::{
        config::{ClusterCoreConfig, ClusterError, ClusterMetrics},
        crdt::DistributedDataStore,
        direct::{
            ClusterServiceDirectory, ClusterTopicBus, DirectActorRegistry, RemoteLinkRegistry,
        },
        discovery::{SeedDirectory, resolve_advertise_addr},
        driver::ClusterDriver,
        framing::{
            AsyncFrameRead, AsyncFrameWrite, FrameReader, ShutdownSignal, race_shutdown,
            write_encoded_batch, write_single_frame_timeout_on,
        },
        gossip::{
            ClusterEventBus, RemoteWatchRegistry, execute_swim_actions, run_indirect_proxy_probe,
        },
        raft::{ProposeOutcome, RaftDriverCmd, RaftProposalRegistry},
    },
    error::{AskError, ExitReason},
    id::{ActorId, Incarnation, LocalId, NodeId, ShardId},
    mailbox::{DownEvent, SharedMailboxTx, SharedWatchCallback},
    observer::RaftObserverSnapshot,
    persistence::CodecError,
    remote::{
        CorrelationId, CreditError, CreditWindow, DeliveryOutcome, HelloStatus,
        InboundCreditTracker, MemberStatus, NodeEpoch, PendingReply, RawReplySender, RegionId,
        RemoteDecodeContext, RemoteEncodeContext, RemoteErrorCode, ReplyCorrelationTable,
        RouteEpoch, RouteRejection, SwimMembership, TabletId, TellMode, TopologyProvider,
        WireFrame, encode_frame, encode_frame_with_trace,
    },
    reply::{ReplyFuture, ReplyTo},
    runtime::{GatedActorRuntime, Instant},
    sharded::ShardInvoker,
    sync_loom::{Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Ordering, RwLock},
    trace::{TraceContext, current_trace_context, in_ambient_trace, with_ambient_trace},
};

/// Maximum number of pre-encoded wire frames coalesced into one vectored write call.
pub const MAX_WRITE_BATCH_FRAMES: usize = 64;
const MAX_CANCELLED_REPLY_IDS: usize = 4096;
/// Hard ceiling on concurrent connection-limit rejection writer tasks.
pub const MAX_CONCURRENT_REJECT_WRITERS: usize = 16;
const MAX_CONCURRENT_PROXY_PROBES: usize = 16;
const MAX_INBOUND_WATCHES_PER_CONN: usize = 16_384;
/// Upper bound on timeout when writing a connection-limit `HelloAck` rejection.
pub const REJECT_WRITE_MAX_TIMEOUT: Duration = Duration::from_millis(250);

/// Shared atomic counters exposed via [`ClusterMetrics`].
#[derive(Debug, Default)]
pub struct TransportStats {
    /// Active inbound connection count.
    pub active_inbound: Arc<AtomicUsize>,
    /// Active connection-limit reject writer tasks.
    pub active_reject_writers: Arc<AtomicUsize>,
    /// Active indirect SWIM proxy probes.
    pub active_proxy_probes: Arc<AtomicUsize>,
    /// Active outbound peer links across shards.
    pub outbound_links: Arc<AtomicUsize>,
    /// Total frames sent.
    pub frames_sent: Arc<AtomicU64>,
    /// Total frames received.
    pub frames_received: AtomicU64,
    /// Total stale-route `NotOwner` redirects.
    pub route_redirects: AtomicU64,
    /// Total rejected inbound connections.
    pub rejected_inbound: AtomicU64,
}

impl TransportStats {
    /// Increments the total decoded inbound frame counter.
    #[inline]
    pub fn record_frame_received(&self) {
        self.frames_received.fetch_add(1, Ordering::Relaxed);
    }

    /// Increments the rejected inbound connection counter.
    #[inline]
    pub fn record_rejected_inbound(&self) {
        self.rejected_inbound.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(
        &self,
        quarantined_peers: usize,
        active_remote_watches: usize,
    ) -> ClusterMetrics {
        ClusterMetrics {
            active_inbound_connections: self.active_inbound.load(Ordering::Relaxed),
            outbound_links: self.outbound_links.load(Ordering::Relaxed),
            frames_sent: self.frames_sent.load(Ordering::Relaxed),
            frames_received: self.frames_received.load(Ordering::Relaxed),
            route_redirects: self.route_redirects.load(Ordering::Relaxed),
            rejected_inbound_connections: self.rejected_inbound.load(Ordering::Relaxed),
            quarantined_peers,
            active_remote_watches,
        }
    }
}

struct OutboundLaneInner {
    control: VecDeque<Vec<u8>>,
    control_capacity: usize,
    data: VecDeque<Vec<u8>>,
    data_capacity: usize,
    writer_waker: Option<Waker>,
    ctrl_only_waker: Option<Waker>,
    data_only_waker: Option<Waker>,
    closed: bool,
}

/// Priority dual-lane outbound queue where control frames always preempt user data frames.
///
/// Supports both unified single-stream batching ([`Self::next_batch`]) for TCP/TLS and
/// split-stream control/data batching ([`Self::next_control_batch`] + [`Self::next_data_batch`])
/// for multi-stream transports such as QUIC.
#[derive(Clone)]
pub struct OutboundLane {
    inner: Arc<Mutex<OutboundLaneInner>>,
}

impl fmt::Debug for OutboundLane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboundLane").finish()
    }
}

impl OutboundLane {
    /// Creates a new dual-lane outbound queue with bounded `data_capacity`.
    pub fn new(data_capacity: usize) -> Self {
        let data_cap = data_capacity.max(1);
        let control_cap = data_cap.saturating_mul(8).max(4096);
        Self {
            inner: Arc::new(Mutex::new(OutboundLaneInner {
                control: VecDeque::new(),
                control_capacity: control_cap,
                data: VecDeque::new(),
                data_capacity: data_cap,
                writer_waker: None,
                ctrl_only_waker: None,
                data_only_waker: None,
                closed: false,
            })),
        }
    }

    /// Returns `true` if this lane has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.lock().closed
    }

    /// Enqueues a high-priority control frame, waking any parked writer outside the lock.
    pub fn push_control(&self, bytes: Vec<u8>) -> bool {
        let (waker, ctrl_waker) = {
            let mut guard = self.inner.lock();
            if guard.closed || guard.control.len() >= guard.control_capacity {
                return false;
            }
            guard.control.push_back(bytes);
            (guard.writer_waker.take(), guard.ctrl_only_waker.take())
        };
        if let Some(w) = waker {
            w.wake();
        }
        if let Some(w) = ctrl_waker {
            w.wake();
        }
        true
    }

    /// Enqueues a data-lane frame, waking any parked writer outside the lock.
    pub fn push_data(&self, bytes: Vec<u8>) -> Result<(), Vec<u8>> {
        let (waker, data_waker) = {
            let mut guard = self.inner.lock();
            if guard.closed || guard.data.len() >= guard.data_capacity {
                return Err(bytes);
            }
            guard.data.push_back(bytes);
            (guard.writer_waker.take(), guard.data_only_waker.take())
        };
        if let Some(w) = waker {
            w.wake();
        }
        if let Some(w) = data_waker {
            w.wake();
        }
        Ok(())
    }

    /// Closes this lane, dropping queued frames and waking all parked writers outside the lock.
    pub fn close(&self) {
        let (waker, ctrl_waker, data_waker, dropped_ctrl, dropped_data) = {
            let mut guard = self.inner.lock();
            guard.closed = true;
            (
                guard.writer_waker.take(),
                guard.ctrl_only_waker.take(),
                guard.data_only_waker.take(),
                core::mem::take(&mut guard.control),
                core::mem::take(&mut guard.data),
            )
        };
        drop(dropped_ctrl);
        drop(dropped_data);
        if let Some(w) = waker {
            w.wake();
        }
        if let Some(w) = ctrl_waker {
            w.wake();
        }
        if let Some(w) = data_waker {
            w.wake();
        }
    }

    /// Awaits the next batch of control-lane frames (used by split-stream transports like QUIC).
    pub async fn next_control_batch(&self, max_batch: usize) -> Option<Vec<Vec<u8>>> {
        let cap = max_batch.max(1);
        core::future::poll_fn(|cx| {
            let (poll_res, old_waker) = {
                let mut guard = self.inner.lock();
                if guard.closed {
                    (Poll::Ready(None), None)
                } else if guard.control.is_empty() {
                    let old = if guard
                        .ctrl_only_waker
                        .as_ref()
                        .is_none_or(|w| !w.will_wake(cx.waker()))
                    {
                        guard.ctrl_only_waker.replace(cx.waker().clone())
                    } else {
                        None
                    };
                    (Poll::Pending, old)
                } else {
                    let mut batch = Vec::with_capacity(guard.control.len().min(cap));
                    while batch.len() < cap {
                        if let Some(frame) = guard.control.pop_front() {
                            batch.push(frame);
                        } else {
                            break;
                        }
                    }
                    (Poll::Ready(Some(batch)), None)
                }
            };
            drop(old_waker);
            poll_res
        })
        .await
    }

    /// Awaits the next batch of data-lane frames (used by split-stream transports like QUIC).
    pub async fn next_data_batch(&self, max_batch: usize) -> Option<Vec<Vec<u8>>> {
        let cap = max_batch.max(1);
        core::future::poll_fn(|cx| {
            let (poll_res, old_waker) = {
                let mut guard = self.inner.lock();
                if guard.closed {
                    (Poll::Ready(None), None)
                } else if guard.data.is_empty() {
                    let old = if guard
                        .data_only_waker
                        .as_ref()
                        .is_none_or(|w| !w.will_wake(cx.waker()))
                    {
                        guard.data_only_waker.replace(cx.waker().clone())
                    } else {
                        None
                    };
                    (Poll::Pending, old)
                } else {
                    let mut batch = Vec::with_capacity(guard.data.len().min(cap));
                    while batch.len() < cap {
                        if let Some(frame) = guard.data.pop_front() {
                            batch.push(frame);
                        } else {
                            break;
                        }
                    }
                    (Poll::Ready(Some(batch)), None)
                }
            };
            drop(old_waker);
            poll_res
        })
        .await
    }

    /// Awaits the next combined batch with control frames strictly preempting data frames.
    pub async fn next_batch(&self, max_batch: usize) -> Option<Vec<Vec<u8>>> {
        let cap = max_batch.max(1);
        core::future::poll_fn(|cx| {
            let (poll_res, old_waker) = {
                let mut guard = self.inner.lock();
                if guard.closed {
                    (Poll::Ready(None), None)
                } else if guard.control.is_empty() && guard.data.is_empty() {
                    let old = if guard
                        .writer_waker
                        .as_ref()
                        .is_none_or(|w| !w.will_wake(cx.waker()))
                    {
                        guard.writer_waker.replace(cx.waker().clone())
                    } else {
                        None
                    };
                    (Poll::Pending, old)
                } else {
                    let total = (guard.control.len() + guard.data.len()).min(cap);
                    let mut batch = Vec::with_capacity(total);
                    while batch.len() < cap {
                        if let Some(frame) = guard.control.pop_front() {
                            batch.push(frame);
                        } else if let Some(frame) = guard.data.pop_front() {
                            batch.push(frame);
                        } else {
                            break;
                        }
                    }
                    (Poll::Ready(Some(batch)), None)
                }
            };
            drop(old_waker);
            poll_res
        })
        .await
    }
}

struct CancelledReplySet {
    order: VecDeque<CorrelationId>,
    set: BTreeSet<CorrelationId>,
}

impl CancelledReplySet {
    fn new() -> Self {
        Self {
            order: VecDeque::new(),
            set: BTreeSet::new(),
        }
    }

    fn insert(&mut self, id: CorrelationId) {
        if self.set.insert(id) {
            self.order.push_back(id);
            while self.order.len() > MAX_CANCELLED_REPLY_IDS {
                if let Some(oldest) = self.order.pop_front() {
                    self.set.remove(&oldest);
                }
            }
        }
    }

    fn contains(&self, id: CorrelationId) -> bool {
        self.set.contains(&id)
    }
}

struct LinkReplySender {
    lane: OutboundLane,
    cancelled: Arc<Mutex<CancelledReplySet>>,
    enable_crc32c: bool,
    max_frame_bytes: usize,
    frames_sent: Arc<AtomicU64>,
}

impl RawReplySender for LinkReplySender {
    fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
        if self.is_closed(corr_id) {
            return Err(payload);
        }
        let mut encoded = Vec::with_capacity(24 + payload.len());
        let frame = WireFrame::ReplyOk { corr_id, payload };
        if encode_frame(
            &frame,
            self.enable_crc32c,
            self.max_frame_bytes,
            &mut encoded,
        )
        .is_err()
        {
            self.send_closed(corr_id);
            let WireFrame::ReplyOk { payload, .. } = frame else {
                unreachable!()
            };
            return Err(payload);
        }
        if self.lane.push_control(encoded) {
            self.frames_sent.fetch_add(1, Ordering::Relaxed);
            Ok(())
        } else {
            let WireFrame::ReplyOk { payload, .. } = frame else {
                unreachable!()
            };
            Err(payload)
        }
    }

    fn send_closed(&self, corr_id: CorrelationId) {
        let mut encoded = Vec::with_capacity(24);
        let frame = WireFrame::ReplyClosed { corr_id };
        if encode_frame(
            &frame,
            self.enable_crc32c,
            self.max_frame_bytes,
            &mut encoded,
        )
        .is_ok()
            && self.lane.push_control(encoded)
        {
            self.frames_sent.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn is_closed(&self, corr_id: CorrelationId) -> bool {
        self.lane.is_closed() || self.cancelled.lock().contains(corr_id)
    }
}

/// Decode context bound to a specific peer link's control lane for sending replies back.
pub(crate) struct LinkDecodeContext {
    sender: Arc<dyn RawReplySender>,
}

impl RemoteDecodeContext for LinkDecodeContext {
    fn reply_sender(&self) -> Arc<dyn RawReplySender> {
        Arc::clone(&self.sender)
    }
}

enum DeliveryAckTarget {
    Waiter(ReplyTo<DeliveryOutcome>),
    FailRepliesOnError(Vec<CorrelationId>),
}

struct CorrelationState {
    replies: ReplyCorrelationTable,
    reply_tags: BTreeMap<CorrelationId, (NodeId, u64)>,
    next_delivery_id: u64,
    delivery_acks: BTreeMap<CorrelationId, (NodeId, u64, DeliveryAckTarget)>,
}

/// Node-wide reply and delivery-ack correlation registry supporting disconnect
/// fail-fast (per connection generation) and transparent `NotOwner` re-tagging.
pub(crate) struct NodeCorrelationRegistry {
    state: Mutex<CorrelationState>,
}

impl fmt::Debug for NodeCorrelationRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeCorrelationRegistry").finish()
    }
}

impl NodeCorrelationRegistry {
    pub(crate) fn new(max_pending_replies: usize) -> Self {
        Self {
            state: Mutex::new(CorrelationState {
                replies: ReplyCorrelationTable::new(max_pending_replies),
                reply_tags: BTreeMap::new(),
                next_delivery_id: 1,
                delivery_acks: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn register_reply(
        &self,
        peer: NodeId,
        conn_gen: u64,
        pending: Box<dyn PendingReply>,
    ) -> Result<(CorrelationId, Vec<CorrelationId>), CodecError> {
        let mut all_swept = Vec::new();
        let mut dropped_replies = Vec::new();
        let mut peer_swept = Vec::new();

        let outcome = {
            let mut guard = self.state.lock();
            let res =
                guard
                    .replies
                    .insert_defer_drop(pending, &mut all_swept, &mut dropped_replies);
            for s in all_swept {
                if let Some((tag_peer, tag_gen)) = guard.reply_tags.remove(&s)
                    && tag_peer == peer
                    && tag_gen == conn_gen
                {
                    peer_swept.push(s);
                }
            }
            match res {
                Ok(id) => {
                    guard.reply_tags.insert(id, (peer, conn_gen));
                    Ok(id)
                }
                Err((rejected, err)) => Err((rejected, err)),
            }
        };

        drop(dropped_replies);
        match outcome {
            Ok(id) => Ok((id, peer_swept)),
            Err((rejected, err)) => {
                drop(rejected);
                Err(err)
            }
        }
    }

    pub(crate) fn is_reply_closed(&self, corr_id: CorrelationId) -> bool {
        self.state.lock().replies.is_closed(corr_id)
    }

    pub(crate) fn retag_replies(&self, ids: &[CorrelationId], new_peer: NodeId, new_conn_gen: u64) {
        if ids.is_empty() {
            return;
        }
        let mut guard = self.state.lock();
        for &id in ids {
            if let Some(tag) = guard.reply_tags.get_mut(&id) {
                *tag = (new_peer, new_conn_gen);
            }
        }
    }

    pub(crate) fn remove_replies(&self, ids: &[CorrelationId]) {
        if ids.is_empty() {
            return;
        }
        let removed: Vec<Box<dyn PendingReply>> = {
            let mut guard = self.state.lock();
            ids.iter()
                .filter_map(|&id| {
                    guard.reply_tags.remove(&id);
                    guard.replies.take(id)
                })
                .collect()
        };
        for pending in removed {
            pending.complete(Err(AskError::Closed));
        }
    }

    pub(crate) fn complete_reply_ok(
        &self,
        peer: NodeId,
        conn_gen: u64,
        corr_id: CorrelationId,
        payload: Vec<u8>,
    ) {
        let entry = {
            let mut guard = self.state.lock();
            if guard.reply_tags.get(&corr_id) == Some(&(peer, conn_gen)) {
                guard.reply_tags.remove(&corr_id);
                guard.replies.take(corr_id)
            } else {
                None
            }
        };
        if let Some(pending) = entry {
            pending.complete(Ok(payload));
        }
    }

    pub(crate) fn complete_reply_closed(
        &self,
        peer: NodeId,
        conn_gen: u64,
        corr_id: CorrelationId,
    ) {
        let entry = {
            let mut guard = self.state.lock();
            if guard.reply_tags.get(&corr_id) == Some(&(peer, conn_gen)) {
                guard.reply_tags.remove(&corr_id);
                guard.replies.take(corr_id)
            } else {
                None
            }
        };
        if let Some(pending) = entry {
            pending.complete(Err(AskError::Closed));
        }
    }

    fn alloc_delivery_id_locked(guard: &mut CorrelationState) -> CorrelationId {
        loop {
            let raw = guard.next_delivery_id;
            guard.next_delivery_id = guard.next_delivery_id.wrapping_add(1).max(1);
            let candidate = CorrelationId(raw);
            if !guard.delivery_acks.contains_key(&candidate) {
                return candidate;
            }
        }
    }

    pub(crate) fn register_delivery_ack(
        &self,
        peer: NodeId,
        conn_gen: u64,
    ) -> (CorrelationId, ReplyFuture<DeliveryOutcome>) {
        let (tx, rx) = ReplyTo::channel();
        let mut guard = self.state.lock();
        let id = Self::alloc_delivery_id_locked(&mut guard);
        guard
            .delivery_acks
            .insert(id, (peer, conn_gen, DeliveryAckTarget::Waiter(tx)));
        (id, rx)
    }

    pub(crate) fn register_fire_and_forget_ack(
        &self,
        peer: NodeId,
        conn_gen: u64,
        reply_ids: Vec<CorrelationId>,
    ) -> CorrelationId {
        let mut guard = self.state.lock();
        let id = Self::alloc_delivery_id_locked(&mut guard);
        guard.delivery_acks.insert(
            id,
            (
                peer,
                conn_gen,
                DeliveryAckTarget::FailRepliesOnError(reply_ids),
            ),
        );
        id
    }

    pub(crate) fn complete_delivery_ack(
        &self,
        peer: NodeId,
        conn_gen: u64,
        delivery_id: CorrelationId,
        outcome: DeliveryOutcome,
    ) {
        let target = {
            let mut guard = self.state.lock();
            if guard
                .delivery_acks
                .get(&delivery_id)
                .is_some_and(|(p, g, _)| *p == peer && *g == conn_gen)
            {
                guard.delivery_acks.remove(&delivery_id).map(|(_, _, t)| t)
            } else {
                None
            }
        };
        match target {
            Some(DeliveryAckTarget::Waiter(tx)) => {
                let _ = tx.send(outcome);
            }
            Some(DeliveryAckTarget::FailRepliesOnError(reply_ids))
                if !matches!(outcome, DeliveryOutcome::Accepted) =>
            {
                self.remove_replies(&reply_ids);
            }
            Some(DeliveryAckTarget::FailRepliesOnError(_)) | None => {}
        }
    }

    pub(crate) fn remove_delivery_ack(&self, delivery_id: CorrelationId) {
        let dropped = self.state.lock().delivery_acks.remove(&delivery_id);
        drop(dropped);
    }

    pub(crate) fn fail_session(&self, peer: NodeId, conn_gen: u64) {
        let (failed_replies, failed_acks) = {
            let mut guard = self.state.lock();
            let reply_ids: Vec<CorrelationId> = guard
                .reply_tags
                .iter()
                .filter_map(|(&id, &(p, g))| {
                    if p == peer && g == conn_gen {
                        Some(id)
                    } else {
                        None
                    }
                })
                .collect();
            let mut failed_replies = Vec::with_capacity(reply_ids.len());
            for id in reply_ids {
                guard.reply_tags.remove(&id);
                if let Some(p) = guard.replies.take(id) {
                    failed_replies.push(p);
                }
            }

            let ack_ids: Vec<CorrelationId> = guard
                .delivery_acks
                .iter()
                .filter_map(|(&id, &(p, g, _))| {
                    if p == peer && g == conn_gen {
                        Some(id)
                    } else {
                        None
                    }
                })
                .collect();
            let mut failed_acks = Vec::with_capacity(ack_ids.len());
            for id in ack_ids {
                if let Some((_, _, target)) = guard.delivery_acks.remove(&id) {
                    failed_acks.push(target);
                }
            }
            (failed_replies, failed_acks)
        };

        for pending in failed_replies {
            pending.complete(Err(AskError::Closed));
        }
        drop(failed_acks);
    }

    pub(crate) fn fail_all(&self) {
        let (failed_replies, failed_acks) = {
            let mut guard = self.state.lock();
            guard.reply_tags.clear();
            let replies = guard.replies.drain_all();
            let acks = core::mem::take(&mut guard.delivery_acks);
            (replies, acks)
        };
        for pending in failed_replies {
            pending.complete(Err(AskError::Closed));
        }
        drop(failed_acks);
    }
}

/// Local loopback [`RawReplySender`] used when a `NotOwner` redirect resolves
/// back onto the originating node itself.
pub(crate) struct LocalLoopbackReplySender {
    local_node: NodeId,
    correlations: Arc<NodeCorrelationRegistry>,
}

impl LocalLoopbackReplySender {
    pub(crate) fn new(local_node: NodeId, correlations: Arc<NodeCorrelationRegistry>) -> Self {
        Self {
            local_node,
            correlations,
        }
    }
}

impl RawReplySender for LocalLoopbackReplySender {
    fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>> {
        self.correlations
            .complete_reply_ok(self.local_node, 0, corr_id, payload);
        Ok(())
    }

    fn send_closed(&self, corr_id: CorrelationId) {
        self.correlations
            .complete_reply_closed(self.local_node, 0, corr_id);
    }

    fn is_closed(&self, corr_id: CorrelationId) -> bool {
        self.correlations.is_reply_closed(corr_id)
    }
}

/// Encode context recording all correlation IDs registered during a single message encode.
pub(crate) struct TrackedEncodeContext<'a> {
    pub(crate) registry: &'a NodeCorrelationRegistry,
    pub(crate) peer: NodeId,
    pub(crate) conn_gen: u64,
    pub(crate) registered: Vec<CorrelationId>,
    pub(crate) swept_cancelled: Vec<CorrelationId>,
}

impl RemoteEncodeContext for TrackedEncodeContext<'_> {
    fn register_reply(
        &mut self,
        pending: Box<dyn PendingReply>,
    ) -> Result<CorrelationId, CodecError> {
        let (id, swept) = self
            .registry
            .register_reply(self.peer, self.conn_gen, pending)?;
        self.registered.push(id);
        self.swept_cancelled.extend(swept);
        Ok(id)
    }
}

/// Type-erased cancellation closure for an active inbound remote death-watch.
pub(crate) type WatchCancelFn = Box<dyn FnOnce() + Send>;

/// Boxed future resolving to a [`WatchCancelFn`] or immediate terminal [`ExitReason`].
pub(crate) type WatchEntityFuture =
    Pin<Box<dyn Future<Output = Result<WatchCancelFn, ExitReason>> + Send>>;

/// Boxed future resolving to exported binary tablet state chunks.
pub(crate) type ExportChunksFuture =
    Pin<Box<dyn Future<Output = Result<Vec<Vec<u8>>, ClusterError>> + Send>>;

/// Object-safe dispatch target registered per [`RegionId`] on a cluster node.
pub(crate) trait RegionDispatcher: Send + Sync + 'static {
    fn region_id(&self) -> RegionId;

    fn deliver_entity(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        mode: TellMode,
        entity_key: Vec<u8>,
        payload: Vec<u8>,
        decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync>,
    ) -> Pin<Box<dyn Future<Output = DeliveryOutcome> + Send>>;

    fn passivate_entity(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        entity_key: Vec<u8>,
    ) -> DeliveryOutcome;

    fn tablet_entity_count(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
    ) -> Pin<Box<dyn Future<Output = Result<usize, RouteRejection>> + Send>>;

    fn shutdown_tablet(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouteRejection>> + Send>>;

    fn watch_entity(
        &self,
        tablet_id: TabletId,
        route_epoch: RouteEpoch,
        entity_key: Vec<u8>,
        callback: SharedWatchCallback,
    ) -> Result<WatchEntityFuture, ExitReason>;

    fn drain_tablet(&self, tablet_id: TabletId) -> Pin<Box<dyn Future<Output = ()> + Send>>;

    fn activate_tablet(
        &self,
        tablet_id: TabletId,
        shard: ShardId,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + Send>>;

    fn export_tablet_state(
        &self,
        tablet_id: TabletId,
        from_shard: ShardId,
        max_chunk_bytes: usize,
    ) -> ExportChunksFuture;

    fn import_tablet_state_chunk(
        &self,
        tablet_id: TabletId,
        target_shard: ShardId,
        chunk: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + Send>>;
}

/// Thread-safe registry mapping [`RegionId`] to local shard-region dispatchers.
pub(crate) struct RegionRegistry {
    regions: RwLock<BTreeMap<RegionId, Arc<dyn RegionDispatcher>>>,
}

impl fmt::Debug for RegionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegionRegistry").finish()
    }
}

impl RegionRegistry {
    pub(crate) fn new() -> Self {
        Self {
            regions: RwLock::new(BTreeMap::new()),
        }
    }

    pub(crate) fn insert(&self, id: RegionId, dispatcher: Arc<dyn RegionDispatcher>) {
        self.regions.write().insert(id, dispatcher);
    }

    pub(crate) fn get(&self, id: RegionId) -> Option<Arc<dyn RegionDispatcher>> {
        self.regions.read().get(&id).cloned()
    }

    pub(crate) fn all(&self) -> Vec<Arc<dyn RegionDispatcher>> {
        self.regions.read().values().cloned().collect()
    }

    pub(crate) async fn drain_tablet_all_regions(&self, tablet_id: TabletId) {
        let dispatchers = self.all();
        for dispatcher in dispatchers {
            dispatcher.drain_tablet(tablet_id).await;
        }
    }

    pub(crate) async fn activate_tablet_all_regions(&self, tablet_id: TabletId, shard: ShardId) {
        let dispatchers = self.all();
        for dispatcher in dispatchers {
            let _ = dispatcher.activate_tablet(tablet_id, shard).await;
        }
    }
}

/// Shared peer address directory mutable at runtime (`add_peer` / `remove_peer`).
pub(crate) struct PeerDirectory {
    peers: RwLock<BTreeMap<NodeId, SocketAddr>>,
}

impl fmt::Debug for PeerDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerDirectory").finish()
    }
}

impl PeerDirectory {
    pub(crate) fn new(initial: BTreeMap<NodeId, SocketAddr>) -> Self {
        Self {
            peers: RwLock::new(initial),
        }
    }

    pub(crate) fn get(&self, peer: NodeId) -> Option<SocketAddr> {
        self.peers.read().get(&peer).copied()
    }

    pub(crate) fn insert(&self, peer: NodeId, addr: SocketAddr) {
        self.peers.write().insert(peer, addr);
    }

    pub(crate) fn remove(&self, peer: NodeId) -> Option<SocketAddr> {
        self.peers.write().remove(&peer)
    }

    pub(crate) fn snapshot(&self) -> Vec<(NodeId, SocketAddr)> {
        self.peers
            .read()
            .iter()
            .map(|(&id, &addr)| (id, addr))
            .collect()
    }
}

/// Pool of shard-local outbound [`PeerLink`] handles per remote peer (`Send + Sync`, zero cycles).
pub(crate) struct PeerLinkPool {
    num_shards: usize,
    links: Mutex<BTreeMap<NodeId, Vec<PeerLink>>>,
}

impl fmt::Debug for PeerLinkPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerLinkPool")
            .field("num_shards", &self.num_shards)
            .finish()
    }
}

impl PeerLinkPool {
    pub(crate) fn new(num_shards: usize) -> Self {
        Self {
            num_shards: num_shards.max(1),
            links: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn get_or_spawn<R: GatedActorRuntime, D: ClusterDriver<R>>(
        &self,
        peer: NodeId,
        slot_hint: usize,
        ctx: &Arc<NodeTransportContext<R, D>>,
    ) -> PeerLink {
        let mut guard = self.links.lock();
        let list = guard.entry(peer).or_insert_with(|| {
            (0..self.num_shards)
                .map(|idx| PeerLink::spawn(peer, ShardId(idx as u16), Arc::clone(ctx)))
                .collect()
        });
        list[slot_hint % list.len()].clone()
    }

    pub(crate) fn all_for_peer<R: GatedActorRuntime, D: ClusterDriver<R>>(
        &self,
        peer: NodeId,
        ctx: &Arc<NodeTransportContext<R, D>>,
    ) -> Vec<PeerLink> {
        let mut guard = self.links.lock();
        let list = guard.entry(peer).or_insert_with(|| {
            (0..self.num_shards)
                .map(|idx| PeerLink::spawn(peer, ShardId(idx as u16), Arc::clone(ctx)))
                .collect()
        });
        list.clone()
    }

    pub(crate) fn existing_for_peer(&self, peer: NodeId) -> Vec<PeerLink> {
        self.links.lock().get(&peer).cloned().unwrap_or_default()
    }

    pub(crate) fn remove_peer(&self, peer: NodeId) {
        let removed = self.links.lock().remove(&peer);
        if let Some(links) = removed {
            for link in links {
                link.close();
            }
        }
    }

    pub(crate) fn close_all(&self) {
        let all = {
            let mut guard = self.links.lock();
            core::mem::take(&mut *guard)
        };
        for (_, links) in all {
            for link in links {
                link.close();
            }
        }
    }
}

struct InboundSessionEntry {
    peer: NodeId,
    epoch: NodeEpoch,
    stop: ShutdownSignal,
    lane: OutboundLane,
    max_frame_bytes: usize,
}

/// Tracks active inbound connection stop signals and control lanes.
pub(crate) struct InboundSessionRegistry {
    sessions: Mutex<BTreeMap<u64, InboundSessionEntry>>,
}

impl fmt::Debug for InboundSessionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboundSessionRegistry").finish()
    }
}

impl InboundSessionRegistry {
    pub(crate) fn new() -> Self {
        Self {
            sessions: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn register(
        &self,
        conn_gen: u64,
        peer: NodeId,
        epoch: NodeEpoch,
        stop: ShutdownSignal,
        lane: OutboundLane,
        max_frame_bytes: usize,
    ) {
        self.sessions.lock().insert(
            conn_gen,
            InboundSessionEntry {
                peer,
                epoch,
                stop,
                lane,
                max_frame_bytes,
            },
        );
    }

    pub(crate) fn remove(&self, conn_gen: u64) {
        self.sessions.lock().remove(&conn_gen);
    }

    pub(crate) fn active_lane_for_peer(&self, peer: NodeId) -> Option<(OutboundLane, usize)> {
        self.sessions
            .lock()
            .values()
            .find(|e| e.peer == peer)
            .map(|e| (e.lane.clone(), e.max_frame_bytes))
    }

    pub(crate) fn active_lanes_by_peer(&self) -> Vec<(NodeId, OutboundLane, usize)> {
        let guard = self.sessions.lock();
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for entry in guard.values() {
            if seen.insert(entry.peer) {
                out.push((entry.peer, entry.lane.clone(), entry.max_frame_bytes));
            }
        }
        out
    }

    pub(crate) fn disconnect_quarantined(&self, peer: NodeId, max_epoch: NodeEpoch) {
        let stops: Vec<ShutdownSignal> = {
            let mut guard = self.sessions.lock();
            let ids: Vec<u64> = guard
                .iter()
                .filter_map(|(&gen_id, e)| {
                    if e.peer == peer && e.epoch <= max_epoch {
                        Some(gen_id)
                    } else {
                        None
                    }
                })
                .collect();
            let mut out = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(entry) = guard.remove(&id) {
                    out.push(entry.stop);
                }
            }
            out
        };
        for stop in stops {
            stop.trigger();
        }
    }

    pub(crate) fn close_all(&self) {
        let stops: Vec<ShutdownSignal> = {
            let mut guard = self.sessions.lock();
            let all = core::mem::take(&mut *guard);
            all.into_values().map(|e| e.stop).collect()
        };
        for stop in stops {
            stop.trigger();
        }
    }
}

/// RAII guard deregistering an inbound session from [`NodeTransportContext`] on drop.
pub struct InboundSessionGuard<R: GatedActorRuntime, D: ClusterDriver<R>> {
    conn_gen: u64,
    ctx: Arc<NodeTransportContext<R, D>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for InboundSessionGuard<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboundSessionGuard")
            .field("conn_gen", &self.conn_gen)
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> Drop for InboundSessionGuard<R, D> {
    fn drop(&mut self) {
        self.ctx.inbound_sessions.remove(self.conn_gen);
    }
}

/// Correlation registry for chunked P2P `TabletStateChunk` / `TabletStateAck` transfers.
pub(crate) struct TabletTransferAckRegistry {
    next_id: AtomicU64,
    pending: Mutex<BTreeMap<(CorrelationId, u32), ReplyTo<bool>>>,
}

impl fmt::Debug for TabletTransferAckRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TabletTransferAckRegistry").finish()
    }
}

impl TabletTransferAckRegistry {
    pub(crate) fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            pending: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn next_transfer_id(&self) -> CorrelationId {
        CorrelationId(self.next_id.fetch_add(1, Ordering::Relaxed).max(1))
    }

    pub(crate) fn register(&self, transfer_id: CorrelationId, chunk_seq: u32) -> ReplyFuture<bool> {
        let (tx, rx) = ReplyTo::channel();
        self.pending.lock().insert((transfer_id, chunk_seq), tx);
        rx
    }

    pub(crate) fn complete(&self, transfer_id: CorrelationId, chunk_seq: u32, ok: bool) {
        let waiter = self.pending.lock().remove(&(transfer_id, chunk_seq));
        if let Some(tx) = waiter {
            let _ = tx.send(ok);
        }
    }

    pub(crate) fn remove(&self, transfer_id: CorrelationId, chunk_seq: u32) {
        let dropped = self.pending.lock().remove(&(transfer_id, chunk_seq));
        drop(dropped);
    }

    pub(crate) fn fail_all(&self) {
        let drained = {
            let mut guard = self.pending.lock();
            core::mem::take(&mut *guard)
        };
        for tx in drained.into_values() {
            let _ = tx.send(false);
        }
    }
}

type RaftObserverFn = Arc<dyn Fn() -> RaftObserverSnapshot + Send + Sync>;

/// Shared context carried by every inbound and outbound connection on a cluster node.
pub struct NodeTransportContext<R: GatedActorRuntime, D: ClusterDriver<R>> {
    /// Runtime-agnostic cluster configuration.
    pub config: ClusterCoreConfig,
    /// Host transport driver (TCP / TLS / QUIC / bare metal / simulation).
    pub driver: D,
    /// Total shard count on this node.
    pub num_shards: usize,
    pub(crate) started_at: Instant,
    /// Cross-shard invoker targeting this node's [`crate::ActorSystem<R>`] instances.
    pub invoker: ShardInvoker<R>,
    pub(crate) peers: Arc<PeerDirectory>,
    pub(crate) seeds: Arc<SeedDirectory>,
    pub(crate) bound_listen_addr: RwLock<SocketAddr>,
    pub(crate) gossip_started: AtomicBool,
    pub(crate) peer_links: PeerLinkPool,
    pub(crate) inbound_sessions: InboundSessionRegistry,
    pub(crate) regions: Arc<RegionRegistry>,
    pub(crate) correlations: Arc<NodeCorrelationRegistry>,
    pub(crate) membership: Mutex<SwimMembership>,
    pub(crate) events: ClusterEventBus,
    pub(crate) watches: RemoteWatchRegistry,
    pub(crate) raft_driver: RwLock<Option<SharedMailboxTx<RaftDriverCmd>>>,
    pub(crate) observed_raft_leader: Mutex<Option<NodeId>>,
    pub(crate) raft_observer: RwLock<Option<RaftObserverFn>>,
    pub(crate) primary_topology: RwLock<Option<Arc<dyn TopologyProvider>>>,
    pub(crate) raft_proposals: RaftProposalRegistry,
    pub(crate) tablet_transfer_acks: TabletTransferAckRegistry,
    pub(crate) direct_actors: Arc<DirectActorRegistry>,
    pub(crate) remote_links: RemoteLinkRegistry,
    pub(crate) services: ClusterServiceDirectory,
    pub(crate) topics: Arc<ClusterTopicBus>,
    pub(crate) crdts: Arc<DistributedDataStore>,
    /// Node-wide multi-waiter shutdown signal.
    pub shutdown: ShutdownSignal,
    /// Shared atomic transport statistics.
    pub stats: Arc<TransportStats>,
    pub(crate) next_conn_gen: AtomicU64,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for NodeTransportContext<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeTransportContext")
            .field("node_id", &self.config.node_id)
            .field("num_shards", &self.num_shards)
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> NodeTransportContext<R, D> {
    pub(crate) fn set_raft_driver(&self, tx: SharedMailboxTx<RaftDriverCmd>) {
        *self.raft_driver.write() = Some(tx);
    }

    pub(crate) fn raft_driver(&self) -> Option<SharedMailboxTx<RaftDriverCmd>> {
        self.raft_driver.read().clone()
    }

    pub(crate) fn send_raft_cmd(&self, cmd: RaftDriverCmd) {
        if let Some(tx) = self.raft_driver() {
            let _ = tx.try_send(cmd);
        }
    }

    pub(crate) fn record_observed_raft_leader(&self, leader: NodeId) {
        *self.observed_raft_leader.lock() = Some(leader);
    }

    pub(crate) fn observed_raft_leader(&self) -> Option<NodeId> {
        *self.observed_raft_leader.lock()
    }

    pub(crate) fn next_generation(&self) -> u64 {
        self.next_conn_gen
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
            .max(1)
    }

    /// Returns a monotonic [`Instant`] relative to node startup.
    pub fn now_instant(&self) -> Instant {
        let elapsed = self
            .driver
            .now()
            .saturating_duration_since(self.started_at);
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        Instant::from_nanos(nanos)
    }

    /// Sleeps for `duration` using Shard 0's runtime timer while racing node shutdown.
    ///
    /// Safe to call from any thread (including non-shard callers) and in `#![no_std]`.
    /// Returns `true` if `duration` elapsed, or `false` if shutdown fired or Shard 0 closed.
    pub async fn sleep_send(&self, duration: Duration) -> bool {
        if self.shutdown.is_triggered() {
            return false;
        }
        let (tx, rx) = ReplyTo::<bool>::channel();
        let shut = self.shutdown.clone();
        if self
            .invoker
            .try_exec_on_shard(ShardId::LOCAL, move |sys| {
                let rt = sys.runtime().clone();
                let rt_inner = rt.clone();
                rt.spawn_local(async move {
                    let completed = race_shutdown(rt_inner.sleep(duration), &shut, None)
                        .await
                        .is_some();
                    let _ = tx.send(completed);
                });
            })
            .is_err()
        {
            return false;
        }
        matches!(race_shutdown(rx, &self.shutdown, None).await, Some(Ok(true)))
    }

    /// Races `fut` against node shutdown and a `deadline` timer driven by Shard 0.
    pub async fn race_shutdown_timeout<T>(
        &self,
        fut: impl Future<Output = T>,
        deadline: Duration,
    ) -> Option<T> {
        if self.shutdown.is_triggered() {
            return None;
        }
        let mut fut = core::pin::pin!(fut);
        let mut timer = core::pin::pin!(self.sleep_send(deadline));
        let mut shut = core::pin::pin!(self.shutdown.wait());
        core::future::poll_fn(|cx| {
            if self.shutdown.is_triggered() {
                return Poll::Ready(None);
            }
            if let Poll::Ready(out) = fut.as_mut().poll(cx) {
                return Poll::Ready(Some(out));
            }
            if timer.as_mut().poll(cx).is_ready() || shut.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await
    }

    /// Attempts to claim one inbound connection slot under `max_inbound_connections`.
    pub fn try_acquire_inbound_conn(&self) -> Option<InboundConnGuard> {
        let current = self.stats.active_inbound.fetch_add(1, Ordering::Relaxed);
        if current >= self.config.max_inbound_connections {
            self.stats.active_inbound.fetch_sub(1, Ordering::Relaxed);
            self.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
            None
        } else {
            Some(InboundConnGuard {
                counter: Arc::clone(&self.stats.active_inbound),
            })
        }
    }

    /// Attempts to claim one bounded connection-limit rejection writer slot.
    pub fn try_acquire_reject_writer(&self) -> Option<InboundConnGuard> {
        let active = self
            .stats
            .active_reject_writers
            .fetch_add(1, Ordering::Relaxed);
        if active < MAX_CONCURRENT_REJECT_WRITERS {
            Some(InboundConnGuard {
                counter: Arc::clone(&self.stats.active_reject_writers),
            })
        } else {
            self.stats
                .active_reject_writers
                .fetch_sub(1, Ordering::Relaxed);
            None
        }
    }

    /// Increments the rejected inbound connection counter.
    #[inline]
    pub fn record_rejected_inbound(&self) {
        self.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
    }

    /// Evaluates fail-closed Ops [`cluster_core::ClusterPolicy`] and [`cluster_core::PolicyHook`]
    /// admission rules for an accepted inbound socket `peer_addr` BEFORE reading wire bytes.
    ///
    /// Increments `rejected_inbound` whenever admission is denied.
    pub fn admit_inbound_addr(&self, peer_addr: SocketAddr) -> Result<(), ClusterError> {
        if let Err(err) = self.config.admit_source_addr(peer_addr) {
            self.record_rejected_inbound();
            return Err(err);
        }
        Ok(())
    }

    pub(crate) fn is_quarantined(&self, peer: NodeId, epoch: NodeEpoch) -> bool {
        self.membership.lock().is_quarantined(peer, epoch)
    }

    pub(crate) fn metrics_snapshot(&self) -> ClusterMetrics {
        let quarantined = {
            let guard = self.membership.lock();
            guard
                .members()
                .into_iter()
                .filter(|m| m.status == MemberStatus::Quarantined)
                .count()
        };
        let active_watches = self.watches.len();
        self.stats.snapshot(quarantined, active_watches)
    }

    pub(crate) fn upsert_peer(self: &Arc<Self>, peer: NodeId, addr: SocketAddr) {
        if peer == self.config.node_id {
            return;
        }
        if self.config.admit_source_addr(addr).is_err() {
            self.record_rejected_inbound();
            return;
        }
        self.peers.insert(peer, addr);
        for link in self.peer_links.existing_for_peer(peer) {
            link.notify_addr_changed(addr);
        }
    }

    pub(crate) fn apply_quarantine(&self, peer: NodeId, epoch: NodeEpoch) {
        if peer == self.config.node_id {
            return;
        }
        let superseded_by_newer = {
            let guard = self.membership.lock();
            guard
                .member(peer)
                .is_some_and(|m| m.node_epoch > epoch && m.status != MemberStatus::Quarantined)
        };
        if superseded_by_newer {
            for link in self.peer_links.existing_for_peer(peer) {
                link.disconnect_if_epoch_le(epoch);
            }
        } else {
            self.peers.remove(peer);
            self.peer_links.remove_peer(peer);
        }
        self.inbound_sessions.disconnect_quarantined(peer, epoch);
        self.watches.fail_node(peer, epoch);
        self.remote_links.fail_node(peer, epoch);
        self.services.purge_quarantined(peer, epoch);
    }

    pub(crate) fn send_control_to_peer(
        self: &Arc<Self>,
        peer: NodeId,
        shard_hint: usize,
        frame: &WireFrame,
    ) -> bool {
        if peer == self.config.node_id || self.shutdown.is_triggered() {
            return false;
        }
        let link = self.peer_links.get_or_spawn(peer, shard_hint, self);
        if let Some(session) = link.active_session() {
            return push_control_frame(
                &session.lane,
                frame,
                self.config.enable_crc32c,
                session.max_frame_bytes,
                &self.stats.frames_sent,
            );
        }
        if let Some((lane, max_frame)) = self.inbound_sessions.active_lane_for_peer(peer) {
            return push_control_frame(
                &lane,
                frame,
                self.config.enable_crc32c,
                max_frame,
                &self.stats.frames_sent,
            );
        }
        false
    }

    pub(crate) fn broadcast_control_to_peers(&self, frame: &WireFrame) -> usize {
        self.broadcast_control_to_peers_except(frame, None)
    }

    pub(crate) fn broadcast_control_to_peers_except(
        &self,
        frame: &WireFrame,
        exclude_peer: Option<NodeId>,
    ) -> usize {
        if self.shutdown.is_triggered() {
            return 0;
        }
        let mut sent_peers = BTreeSet::new();
        for (peer, _) in self.peers.snapshot() {
            if peer == self.config.node_id || exclude_peer == Some(peer) {
                continue;
            }
            for link in self.peer_links.existing_for_peer(peer) {
                if let Some(session) = link.active_session() {
                    if push_control_frame(
                        &session.lane,
                        frame,
                        self.config.enable_crc32c,
                        session.max_frame_bytes,
                        &self.stats.frames_sent,
                    ) {
                        sent_peers.insert(peer);
                    }
                    break;
                }
            }
        }
        for (peer, lane, max_frame) in self.inbound_sessions.active_lanes_by_peer() {
            if peer == self.config.node_id
                || exclude_peer == Some(peer)
                || sent_peers.contains(&peer)
            {
                continue;
            }
            if push_control_frame(
                &lane,
                frame,
                self.config.enable_crc32c,
                max_frame,
                &self.stats.frames_sent,
            ) {
                sent_peers.insert(peer);
            }
        }
        sent_peers.len()
    }
}

/// Internal state of an outbound [`PeerLink`] shared between credit waiters and the session loop.
pub(crate) struct PeerLinkState {
    credit_window: CreditWindow,
    active_session: Option<ActiveSession>,
    active_addr: Option<SocketAddr>,
    connector_waker: Option<Waker>,
    backoff_waker: Option<Waker>,
    reconnect_epoch: u64,
    connect_waiters: Vec<ReplyTo<Result<(), ClusterError>>>,
    desired_active: bool,
    closed: bool,
}

impl fmt::Debug for PeerLinkState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerLinkState")
            .field("active", &self.active_session.is_some())
            .field("closed", &self.closed)
            .finish()
    }
}

/// Opaque handle passed to [`ClusterDriver::run_dialed_session`] and [`run_connection_session`]
/// to route inbound `CreditGrant`, `ReplyOk`, and `DeliveryAck` frames to the owning outbound link.
pub struct OutboundSessionRef {
    peer: NodeId,
    conn_gen: u64,
    state: Arc<Mutex<PeerLinkState>>,
}

impl fmt::Debug for OutboundSessionRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboundSessionRef")
            .field("peer", &self.peer)
            .field("conn_gen", &self.conn_gen)
            .finish()
    }
}

#[derive(Clone)]
pub(crate) struct ActiveSession {
    pub(crate) conn_gen: u64,
    pub(crate) peer_epoch: NodeEpoch,
    pub(crate) lane: OutboundLane,
    pub(crate) conn_stop: ShutdownSignal,
    pub(crate) max_frame_bytes: usize,
}

/// Outbound per-`(local_shard, remote_node)` peer link handle (`Send + Sync + Clone`).
#[derive(Clone)]
pub(crate) struct PeerLink {
    peer: NodeId,
    state: Arc<Mutex<PeerLinkState>>,
    link_stop: ShutdownSignal,
}

impl fmt::Debug for PeerLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PeerLink")
            .field("peer", &self.peer)
            .finish()
    }
}

struct OutboundLinkGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for OutboundLinkGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

impl PeerLink {
    pub(crate) fn spawn<R: GatedActorRuntime, D: ClusterDriver<R>>(
        peer: NodeId,
        source_shard: ShardId,
        ctx: Arc<NodeTransportContext<R, D>>,
    ) -> Self {
        let state = Arc::new(Mutex::new(PeerLinkState {
            credit_window: CreditWindow::new(0, ctx.config.initial_credits),
            active_session: None,
            active_addr: None,
            connector_waker: None,
            backoff_waker: None,
            reconnect_epoch: 0,
            connect_waiters: Vec::new(),
            desired_active: false,
            closed: false,
        }));
        let link_stop = ShutdownSignal::new();
        ctx.stats.outbound_links.fetch_add(1, Ordering::Relaxed);
        let link_guard = OutboundLinkGuard {
            counter: Arc::clone(&ctx.stats.outbound_links),
        };

        let link = Self {
            peer,
            state: Arc::clone(&state),
            link_stop: link_stop.clone(),
        };
        let state_bg = Arc::clone(&state);
        let ctx_bg = Arc::clone(&ctx);
        if ctx
            .invoker
            .try_exec_on_shard(source_shard, move |sys| {
                let rt = sys.runtime().clone();
                rt.spawn_local(run_outbound_link(
                    peer,
                    source_shard,
                    state_bg,
                    link_stop,
                    link_guard,
                    ctx_bg,
                    rt.clone(),
                ));
            })
            .is_err()
        {
            link.close();
        }
        link
    }

    pub(crate) fn notify_addr_changed(&self, new_addr: SocketAddr) {
        let (conn_waker, backoff_waker, stale_session) = {
            let mut guard = self.state.lock();
            if guard.closed {
                return;
            }
            guard.desired_active = true;
            let stale = if guard.active_session.is_some() && guard.active_addr != Some(new_addr) {
                guard.active_addr = None;
                let max = guard.credit_window.max_credits();
                let _ = guard.credit_window.reset(0, max);
                guard.active_session.take()
            } else {
                None
            };
            if stale.is_some() || guard.active_session.is_none() {
                guard.reconnect_epoch = guard.reconnect_epoch.wrapping_add(1);
            }
            (
                guard.connector_waker.take(),
                guard.backoff_waker.take(),
                stale,
            )
        };
        if let Some(session) = stale_session {
            session.conn_stop.trigger();
            session.lane.close();
        }
        if let Some(w) = conn_waker {
            w.wake();
        }
        if let Some(w) = backoff_waker {
            w.wake();
        }
    }

    pub(crate) async fn wait_connected(&self) -> Result<(), ClusterError> {
        let rx = {
            let mut guard = self.state.lock();
            if guard.closed {
                return Err(ClusterError::Closed);
            }
            if guard.active_session.is_some() {
                return Ok(());
            }
            guard.desired_active = true;
            let (tx, rx) = ReplyTo::channel();
            guard.connect_waiters.push(tx);
            let waker = guard.connector_waker.take();
            drop(guard);
            if let Some(w) = waker {
                w.wake();
            }
            rx
        };
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(ClusterError::Closed),
        }
    }

    pub(crate) fn acquire_credit(&self) -> AcquireCreditFuture<'_> {
        AcquireCreditFuture {
            link: self,
            waiter_slot: None,
        }
    }

    pub(crate) fn try_acquire_credit(&self) -> Result<ActiveSession, CreditError> {
        let (res, wake) = {
            let mut guard = self.state.lock();
            if guard.closed {
                return Err(CreditError::Closed);
            }
            match guard.credit_window.try_acquire() {
                Ok(()) => {
                    let session = guard
                        .active_session
                        .clone()
                        .expect("positive credit implies active session");
                    (Ok(session), None)
                }
                Err(err) => {
                    guard.desired_active = true;
                    let w = if guard.active_session.is_none() {
                        guard.connector_waker.take()
                    } else {
                        None
                    };
                    (Err(err), w)
                }
            }
        };
        if let Some(w) = wake {
            w.wake();
        }
        res
    }

    pub(crate) fn active_session(&self) -> Option<ActiveSession> {
        let (session, wake) = {
            let mut guard = self.state.lock();
            if guard.closed {
                return None;
            }
            let session = guard.active_session.clone();
            let wake = if session.is_none() {
                guard.desired_active = true;
                guard.connector_waker.take()
            } else {
                None
            };
            (session, wake)
        };
        if let Some(w) = wake {
            w.wake();
        }
        session
    }

    pub(crate) fn refund_credit(&self, conn_gen: u64) {
        let wakers = {
            let mut guard = self.state.lock();
            if guard
                .active_session
                .as_ref()
                .is_some_and(|s| s.conn_gen == conn_gen)
            {
                guard.credit_window.grant(1)
            } else {
                Vec::new()
            }
        };
        for w in wakers {
            w.wake();
        }
    }

    pub(crate) fn disconnect_if_epoch_le(&self, max_epoch: NodeEpoch) {
        let (stale_session, wakers) = {
            let mut guard = self.state.lock();
            let should_drop = guard
                .active_session
                .as_ref()
                .is_some_and(|s| s.peer_epoch <= max_epoch);
            if should_drop {
                guard.active_addr = None;
                let max = guard.credit_window.max_credits();
                let w = guard.credit_window.reset(0, max);
                let sess = guard.active_session.take();
                (sess, w)
            } else {
                (None, Vec::new())
            }
        };
        if let Some(session) = stale_session {
            session.conn_stop.trigger();
            session.lane.close();
        }
        for w in wakers {
            w.wake();
        }
    }

    pub(crate) fn close(&self) {
        self.link_stop.trigger();
        let (wakers, conn_waker, backoff_waker, active_session, connect_waiters) = {
            let mut guard = self.state.lock();
            guard.closed = true;
            guard.active_addr = None;
            let session = guard.active_session.take();
            let wakers = guard.credit_window.close();
            let cw = guard.connector_waker.take();
            let bw = guard.backoff_waker.take();
            let waiters = core::mem::take(&mut guard.connect_waiters);
            (wakers, cw, bw, session, waiters)
        };
        if let Some(session) = active_session {
            session.conn_stop.trigger();
            session.lane.close();
        }
        if let Some(w) = conn_waker {
            w.wake();
        }
        if let Some(w) = backoff_waker {
            w.wake();
        }
        for w in wakers {
            w.wake();
        }
        for waiter in connect_waiters {
            let _ = waiter.send(Err(ClusterError::Closed));
        }
    }
}

/// Cancellation-safe future awaiting one data-lane credit on a [`PeerLink`].
pub(crate) struct AcquireCreditFuture<'a> {
    link: &'a PeerLink,
    waiter_slot: Option<u64>,
}

impl Future for AcquireCreditFuture<'_> {
    type Output = Result<ActiveSession, CreditError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        let (poll_res, wake_conn) = {
            let mut guard = this.link.state.lock();
            match guard.credit_window.poll_acquire(cx, &mut this.waiter_slot) {
                Poll::Ready(Ok(())) => {
                    let session = guard
                        .active_session
                        .clone()
                        .expect("positive credit implies active session");
                    (Poll::Ready(Ok(session)), None)
                }
                Poll::Ready(Err(err)) => (Poll::Ready(Err(err)), None),
                Poll::Pending => {
                    guard.desired_active = true;
                    let w = if guard.active_session.is_none() {
                        guard.connector_waker.take()
                    } else {
                        None
                    };
                    (Poll::Pending, w)
                }
            }
        };
        if let Some(w) = wake_conn {
            w.wake();
        }
        poll_res
    }
}

impl Drop for AcquireCreditFuture<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.waiter_slot.take() {
            let handoff = self.link.state.lock().credit_window.cancel_waiter(id);
            if let Some(waker) = handoff {
                waker.wake();
            }
        }
    }
}

enum BackoffResult {
    Elapsed,
    ResetAndRetry,
    Stopped,
}

async fn wait_link_activated(
    state: &Arc<Mutex<PeerLinkState>>,
    shutdown: &ShutdownSignal,
    link_stop: &ShutdownSignal,
) -> bool {
    let mut shut_fut = core::pin::pin!(shutdown.wait());
    let mut stop_fut = core::pin::pin!(link_stop.wait());
    core::future::poll_fn(|cx| {
        if shutdown.is_triggered() || link_stop.is_triggered() {
            return Poll::Ready(false);
        }
        let (ready, old_waker) = {
            let mut guard = state.lock();
            if guard.closed {
                (Some(false), None)
            } else if guard.desired_active {
                (Some(true), None)
            } else {
                let old = if guard
                    .connector_waker
                    .as_ref()
                    .is_none_or(|w| !w.will_wake(cx.waker()))
                {
                    guard.connector_waker.replace(cx.waker().clone())
                } else {
                    None
                };
                (None, old)
            }
        };
        drop(old_waker);
        if let Some(val) = ready {
            return Poll::Ready(val);
        }
        if shut_fut.as_mut().poll(cx).is_ready() || stop_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(false);
        }
        Poll::Pending
    })
    .await
}

async fn sleep_backoff<R: GatedActorRuntime>(
    duration: Duration,
    state: &Arc<Mutex<PeerLinkState>>,
    seen_epoch: u64,
    shutdown: &ShutdownSignal,
    link_stop: &ShutdownSignal,
    runtime: &R,
) -> BackoffResult {
    let mut timer = core::pin::pin!(runtime.sleep(duration));
    let mut shut_fut = core::pin::pin!(shutdown.wait());
    let mut stop_fut = core::pin::pin!(link_stop.wait());
    core::future::poll_fn(|cx| {
        if shutdown.is_triggered() || link_stop.is_triggered() {
            return Poll::Ready(BackoffResult::Stopped);
        }
        let (immediate, old_waker) = {
            let mut guard = state.lock();
            if guard.closed {
                (Some(BackoffResult::Stopped), None)
            } else if guard.reconnect_epoch != seen_epoch {
                (
                    Some(BackoffResult::ResetAndRetry),
                    guard.backoff_waker.take(),
                )
            } else {
                let old = if guard
                    .backoff_waker
                    .as_ref()
                    .is_none_or(|w| !w.will_wake(cx.waker()))
                {
                    guard.backoff_waker.replace(cx.waker().clone())
                } else {
                    None
                };
                (None, old)
            }
        };
        drop(old_waker);
        if let Some(res) = immediate {
            return Poll::Ready(res);
        }
        if timer.as_mut().poll(cx).is_ready() {
            let old = state.lock().backoff_waker.take();
            drop(old);
            return Poll::Ready(BackoffResult::Elapsed);
        }
        if shut_fut.as_mut().poll(cx).is_ready() || stop_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(BackoffResult::Stopped);
        }
        Poll::Pending
    })
    .await
}

/// Saturating `usize -> u32` wire frame ceiling helper.
#[inline]
pub fn wire_max_frame_u32(max_frame_bytes: usize) -> u32 {
    u32::try_from(max_frame_bytes).unwrap_or(u32::MAX)
}

async fn run_outbound_link<R: GatedActorRuntime, D: ClusterDriver<R>>(
    peer: NodeId,
    source_shard: ShardId,
    state: Arc<Mutex<PeerLinkState>>,
    link_stop: ShutdownSignal,
    _link_guard: OutboundLinkGuard,
    ctx: Arc<NodeTransportContext<R, D>>,
    runtime: R,
) {
    let mut backoff = ctx.config.initial_reconnect_backoff;

    loop {
        if !wait_link_activated(&state, &ctx.shutdown, &link_stop).await {
            break;
        }

        let seen_epoch = state.lock().reconnect_epoch;

        let Some(addr) = ctx.peers.get(peer) else {
            match sleep_backoff(
                backoff,
                &state,
                seen_epoch,
                &ctx.shutdown,
                &link_stop,
                &runtime,
            )
            .await
            {
                BackoffResult::Stopped => break,
                BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
                BackoffResult::Elapsed => {
                    backoff = (backoff * 2).min(ctx.config.max_reconnect_backoff);
                }
            }
            continue;
        };

        if ctx.config.admit_source_addr(addr).is_err() {
            match sleep_backoff(
                backoff,
                &state,
                seen_epoch,
                &ctx.shutdown,
                &link_stop,
                &runtime,
            )
            .await
            {
                BackoffResult::Stopped => break,
                BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
                BackoffResult::Elapsed => {
                    backoff = (backoff * 2).min(ctx.config.max_reconnect_backoff);
                }
            }
            continue;
        }

        let dial_res = ctx
            .driver
            .dial(
                addr,
                ctx.config.connect_timeout,
                &ctx,
                &runtime,
                Some(&link_stop),
            )
            .await;
        let Some(Ok(mut stream)) = dial_res else {
            if ctx.shutdown.is_triggered() || link_stop.is_triggered() {
                break;
            }
            match sleep_backoff(
                backoff,
                &state,
                seen_epoch,
                &ctx.shutdown,
                &link_stop,
                &runtime,
            )
            .await
            {
                BackoffResult::Stopped => break,
                BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
                BackoffResult::Elapsed => {
                    backoff = (backoff * 2).min(ctx.config.max_reconnect_backoff);
                }
            }
            continue;
        };

        let hello = WireFrame::Hello {
            cluster_id: ctx.config.cluster_id,
            node_id: ctx.config.node_id,
            node_epoch: ctx.config.node_epoch,
            source_shard,
            target_shard: source_shard,
            num_shards: ctx.num_shards as u16,
            initial_credits: ctx.config.initial_credits,
            max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
        };
        let hello_write = race_shutdown(
            write_single_frame_timeout_on(
                &mut stream,
                &hello,
                ctx.config.enable_crc32c,
                ctx.config.max_frame_bytes,
                &runtime,
                ctx.config.handshake_timeout,
            ),
            &ctx.shutdown,
            Some(&link_stop),
        )
        .await;
        if !matches!(hello_write, Some(Ok(()))) {
            if ctx.shutdown.is_triggered() || link_stop.is_triggered() {
                break;
            }
            match sleep_backoff(
                backoff,
                &state,
                seen_epoch,
                &ctx.shutdown,
                &link_stop,
                &runtime,
            )
            .await
            {
                BackoffResult::Stopped => break,
                BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
                BackoffResult::Elapsed => {
                    backoff = (backoff * 2).min(ctx.config.max_reconnect_backoff);
                }
            }
            continue;
        }
        ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

        let mut reader = FrameReader::new(ctx.config.max_frame_bytes);
        let ack_res = race_shutdown(
            reader.read_frame_timeout_on(&mut stream, &runtime, ctx.config.handshake_timeout),
            &ctx.shutdown,
            Some(&link_stop),
        )
        .await;

        let (ack_node, ack_epoch, ack_num_shards, peer_credits, peer_max_frame) = match ack_res {
            Some(Ok(Some(WireFrame::HelloAck {
                status: HelloStatus::Quarantined,
                ..
            }))) => {
                ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);
                break;
            }
            Some(Ok(Some(WireFrame::HelloAck {
                status: HelloStatus::Ok,
                node_id: ack_node,
                node_epoch: ack_epoch,
                num_shards: ack_num_shards,
                initial_credits: peer_credits,
                max_frame_bytes: peer_max_frame,
                ..
            }))) => (
                ack_node,
                ack_epoch,
                ack_num_shards,
                peer_credits,
                peer_max_frame,
            ),
            _ => {
                if ctx.shutdown.is_triggered() || link_stop.is_triggered() {
                    break;
                }
                match sleep_backoff(
                    backoff,
                    &state,
                    seen_epoch,
                    &ctx.shutdown,
                    &link_stop,
                    &runtime,
                )
                .await
                {
                    BackoffResult::Stopped => break,
                    BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
                    BackoffResult::Elapsed => {
                        backoff = (backoff * 2).min(ctx.config.max_reconnect_backoff);
                    }
                }
                continue;
            }
        };
        ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);

        if ack_node != peer || peer_credits == 0 || ctx.is_quarantined(ack_node, ack_epoch) {
            if ctx.shutdown.is_triggered() || link_stop.is_triggered() {
                break;
            }
            match sleep_backoff(
                backoff,
                &state,
                seen_epoch,
                &ctx.shutdown,
                &link_stop,
                &runtime,
            )
            .await
            {
                BackoffResult::Stopped => break,
                BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
                BackoffResult::Elapsed => {
                    backoff = (backoff * 2).min(ctx.config.max_reconnect_backoff);
                }
            }
            continue;
        }

        backoff = ctx.config.initial_reconnect_backoff;
        let effective_max = ctx
            .config
            .max_frame_bytes
            .min(peer_max_frame as usize)
            .max(64);
        let effective_credits = peer_credits
            .min(u32::try_from(ctx.config.outbound_queue_capacity).unwrap_or(u32::MAX))
            .max(1);
        reader.set_max_frame_bytes(effective_max);

        let conn_gen = ctx.next_generation();
        let lane = OutboundLane::new(ctx.config.outbound_queue_capacity);
        let conn_stop = ShutdownSignal::new();

        let (credit_wakers, connect_waiters, is_closed, addr_stale) = {
            let mut guard = state.lock();
            if guard.closed || link_stop.is_triggered() {
                (Vec::new(), Vec::new(), true, false)
            } else if ctx.peers.get(peer) != Some(addr) {
                (Vec::new(), Vec::new(), false, true)
            } else {
                guard.active_addr = Some(addr);
                guard.active_session = Some(ActiveSession {
                    conn_gen,
                    peer_epoch: ack_epoch,
                    lane: lane.clone(),
                    conn_stop: conn_stop.clone(),
                    max_frame_bytes: effective_max,
                });
                let wakers = guard
                    .credit_window
                    .reset(effective_credits, effective_credits);
                let waiters = core::mem::take(&mut guard.connect_waiters);
                (wakers, waiters, false, false)
            }
        };

        if is_closed {
            conn_stop.trigger();
            lane.close();
            break;
        }
        if addr_stale {
            conn_stop.trigger();
            lane.close();
            continue;
        }

        for w in credit_wakers {
            w.wake();
        }
        for waiter in connect_waiters {
            let _ = waiter.send(Ok(()));
        }

        if source_shard == ShardId::LOCAL
            && (ctx.config.gossip_enabled || !ctx.config.seeds.is_empty())
        {
            let (obs_actions, local_rec, digest) = {
                let now = ctx.now_instant();
                let mut guard = ctx.membership.lock();
                let acts = guard.observe_peer(ack_node, ack_epoch, addr, ack_num_shards, now);
                let local = guard.local_record();
                let dig = guard.build_digest();
                (acts, local, dig)
            };
            execute_swim_actions(obs_actions, &ctx);
            let _ = push_control_frame(
                &lane,
                &WireFrame::GossipPing {
                    seq: 0,
                    sender: local_rec,
                    digest,
                },
                ctx.config.enable_crc32c,
                effective_max,
                &ctx.stats.frames_sent,
            );
        }

        for watch_frame in ctx
            .watches
            .watches_for_peer_shard(peer, source_shard, ctx.num_shards)
        {
            let _ = push_control_frame(
                &lane,
                &watch_frame,
                ctx.config.enable_crc32c,
                effective_max,
                &ctx.stats.frames_sent,
            );
        }
        for link_frame in ctx.remote_links.links_for_peer_shard(
            ctx.config.node_id,
            peer,
            source_shard,
            ctx.num_shards,
        ) {
            let _ = push_control_frame(
                &lane,
                &link_frame,
                ctx.config.enable_crc32c,
                effective_max,
                &ctx.stats.frames_sent,
            );
        }
        if source_shard == ShardId::LOCAL {
            if let Some(sync_frame) = ctx
                .services
                .build_local_sync_frame(ctx.config.node_id, ctx.config.node_epoch)
            {
                let _ = push_control_frame(
                    &lane,
                    &sync_frame,
                    ctx.config.enable_crc32c,
                    effective_max,
                    &ctx.stats.frames_sent,
                );
            }
            for crdt_frame in ctx.crdts.build_full_sync_frames() {
                let _ = push_control_frame(
                    &lane,
                    &crdt_frame,
                    ctx.config.enable_crc32c,
                    effective_max,
                    &ctx.stats.frames_sent,
                );
            }
        }

        ctx.driver
            .run_dialed_session(
                stream,
                reader,
                lane.clone(),
                conn_stop,
                effective_max,
                OutboundSessionRef {
                    peer,
                    conn_gen,
                    state: Arc::clone(&state),
                },
                Arc::clone(&ctx),
                runtime.clone(),
            )
            .await;

        let credit_wakers_clear = {
            let mut guard = state.lock();
            if guard
                .active_session
                .as_ref()
                .is_some_and(|s| s.conn_gen == conn_gen)
            {
                guard.active_session = None;
                guard.active_addr = None;
                let max = guard.credit_window.max_credits();
                guard.credit_window.reset(0, max)
            } else {
                Vec::new()
            }
        };
        for w in credit_wakers_clear {
            w.wake();
        }
        lane.close();
        ctx.correlations.fail_session(peer, conn_gen);

        if ctx.shutdown.is_triggered() || link_stop.is_triggered() {
            break;
        }
        match sleep_backoff(
            backoff,
            &state,
            seen_epoch,
            &ctx.shutdown,
            &link_stop,
            &runtime,
        )
        .await
        {
            BackoffResult::Stopped => break,
            BackoffResult::ResetAndRetry => backoff = ctx.config.initial_reconnect_backoff,
            BackoffResult::Elapsed => {}
        }
    }

    let (wakers, cw, bw, waiters) = {
        let mut guard = state.lock();
        guard.closed = true;
        guard.active_session = None;
        guard.active_addr = None;
        let wakers = guard.credit_window.close();
        let cw = guard.connector_waker.take();
        let bw = guard.backoff_waker.take();
        let waiters = core::mem::take(&mut guard.connect_waiters);
        (wakers, cw, bw, waiters)
    };
    drop(cw);
    drop(bw);
    for w in wakers {
        w.wake();
    }
    for waiter in waiters {
        let _ = waiter.send(Err(ClusterError::Closed));
    }
}

/// RAII counter guard for bounded inbound connections and reject writers.
pub struct InboundConnGuard {
    counter: Arc<AtomicUsize>,
}

impl fmt::Debug for InboundConnGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboundConnGuard").finish()
    }
}

impl Drop for InboundConnGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Records the bound listener [`SocketAddr`] and updates the local SWIM advertised address.
pub fn record_bound_listen_addr<R: GatedActorRuntime, D: ClusterDriver<R>>(
    ctx: &Arc<NodeTransportContext<R, D>>,
    bound_addr: SocketAddr,
) {
    *ctx.bound_listen_addr.write() = bound_addr;
    let advertise = resolve_advertise_addr(ctx.config.advertise_addr, bound_addr);
    ctx.membership.lock().set_local_addr(advertise);
}

/// Builds a `HelloAck { status: ConnectionLimit }` rejection frame for an excess inbound socket.
pub fn make_connection_limit_ack<R: GatedActorRuntime, D: ClusterDriver<R>>(
    ctx: &Arc<NodeTransportContext<R, D>>,
) -> WireFrame {
    WireFrame::HelloAck {
        status: HelloStatus::ConnectionLimit,
        node_id: ctx.config.node_id,
        node_epoch: ctx.config.node_epoch,
        shard: ShardId::LOCAL,
        num_shards: ctx.num_shards as u16,
        initial_credits: 0,
        max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
    }
}

/// Result of a successful [`perform_inbound_hello_handshake`] ready for local or cross-shard handoff.
pub struct InboundHelloOutcome<R: GatedActorRuntime, D: ClusterDriver<R>> {
    /// Target shard assigned to own this inbound session.
    pub assigned_shard: ShardId,
    /// Negotiated per-connection maximum frame body size.
    pub effective_max: usize,
    /// Per-connection stop signal registered with [`NodeTransportContext`].
    pub conn_stop: ShutdownSignal,
    /// Outbound dual-lane writer queue for control responses and replies.
    pub lane: OutboundLane,
    /// RAII guard unregistering this inbound session on drop.
    pub session_guard: InboundSessionGuard<R, D>,
    /// Any pipelined bytes already read past `Hello`.
    pub leftover: Vec<u8>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for InboundHelloOutcome<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InboundHelloOutcome")
            .field("assigned_shard", &self.assigned_shard)
            .field("effective_max", &self.effective_max)
            .field("leftover_len", &self.leftover.len())
            .finish()
    }
}

/// Executes the inbound `Hello` / `HelloAck` protocol handshake on `stream` (cluster ID,
/// quarantine, credit/frame-size validation, and initial service/CRDT anti-entropy seeding).
pub async fn perform_inbound_hello_handshake<R, D, S>(
    stream: &mut S,
    ctx: &Arc<NodeTransportContext<R, D>>,
    runtime: &R,
) -> Option<InboundHelloOutcome<R, D>>
where
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
    S: AsyncFrameRead + AsyncFrameWrite,
{
    let mut reader = FrameReader::new(ctx.config.max_frame_bytes);
    let hello_res = race_shutdown(
        reader.read_frame_timeout_on(stream, runtime, ctx.config.handshake_timeout),
        &ctx.shutdown,
        None,
    )
    .await;

    let Some(Ok(Some(WireFrame::Hello {
        cluster_id,
        node_id: peer_node,
        node_epoch: peer_epoch,
        target_shard,
        initial_credits: peer_credits,
        max_frame_bytes: peer_max_frame,
        ..
    }))) = hello_res
    else {
        ctx.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
        return None;
    };
    ctx.stats.frames_received.fetch_add(1, Ordering::Relaxed);

    if cluster_id != ctx.config.cluster_id {
        ctx.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
        let ack = WireFrame::HelloAck {
            status: HelloStatus::ClusterMismatch,
            node_id: ctx.config.node_id,
            node_epoch: ctx.config.node_epoch,
            shard: ShardId::LOCAL,
            num_shards: ctx.num_shards as u16,
            initial_credits: 0,
            max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
        };
        let _ = race_shutdown(
            write_single_frame_timeout_on(
                stream,
                &ack,
                ctx.config.enable_crc32c,
                ctx.config.max_frame_bytes,
                runtime,
                ctx.config.handshake_timeout,
            ),
            &ctx.shutdown,
            None,
        )
        .await;
        return None;
    }

    if ctx.is_quarantined(peer_node, peer_epoch) {
        ctx.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
        let ack = WireFrame::HelloAck {
            status: HelloStatus::Quarantined,
            node_id: ctx.config.node_id,
            node_epoch: ctx.config.node_epoch,
            shard: ShardId::LOCAL,
            num_shards: ctx.num_shards as u16,
            initial_credits: 0,
            max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
        };
        let timeout = ctx.config.handshake_timeout.min(REJECT_WRITE_MAX_TIMEOUT);
        let _ = race_shutdown(
            write_single_frame_timeout_on(
                stream,
                &ack,
                ctx.config.enable_crc32c,
                ctx.config.max_frame_bytes,
                runtime,
                timeout,
            ),
            &ctx.shutdown,
            None,
        )
        .await;
        return None;
    }

    if peer_credits == 0 || peer_max_frame < 64 {
        ctx.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
        let ack = WireFrame::HelloAck {
            status: HelloStatus::Rejected,
            node_id: ctx.config.node_id,
            node_epoch: ctx.config.node_epoch,
            shard: ShardId::LOCAL,
            num_shards: ctx.num_shards as u16,
            initial_credits: 0,
            max_frame_bytes: wire_max_frame_u32(ctx.config.max_frame_bytes),
        };
        let _ = race_shutdown(
            write_single_frame_timeout_on(
                stream,
                &ack,
                ctx.config.enable_crc32c,
                ctx.config.max_frame_bytes,
                runtime,
                ctx.config.handshake_timeout,
            ),
            &ctx.shutdown,
            None,
        )
        .await;
        return None;
    }

    let assigned_shard = ShardId(target_shard.as_u16() % (ctx.num_shards as u16));
    let effective_max = ctx
        .config
        .max_frame_bytes
        .min(peer_max_frame as usize)
        .max(64);
    let ack = WireFrame::HelloAck {
        status: HelloStatus::Ok,
        node_id: ctx.config.node_id,
        node_epoch: ctx.config.node_epoch,
        shard: assigned_shard,
        num_shards: ctx.num_shards as u16,
        initial_credits: ctx.config.initial_credits,
        max_frame_bytes: wire_max_frame_u32(effective_max),
    };
    let ack_write = race_shutdown(
        write_single_frame_timeout_on(
            stream,
            &ack,
            ctx.config.enable_crc32c,
            ctx.config.max_frame_bytes,
            runtime,
            ctx.config.handshake_timeout,
        ),
        &ctx.shutdown,
        None,
    )
    .await;
    if !matches!(ack_write, Some(Ok(()))) {
        ctx.stats.rejected_inbound.fetch_add(1, Ordering::Relaxed);
        return None;
    }
    ctx.stats.frames_sent.fetch_add(1, Ordering::Relaxed);

    let inbound_gen = ctx.next_generation();
    let conn_stop = ShutdownSignal::new();
    let lane = OutboundLane::new(ctx.config.outbound_queue_capacity);
    ctx.inbound_sessions.register(
        inbound_gen,
        peer_node,
        peer_epoch,
        conn_stop.clone(),
        lane.clone(),
        effective_max,
    );
    let session_guard = InboundSessionGuard {
        conn_gen: inbound_gen,
        ctx: Arc::clone(ctx),
    };
    if ctx.is_quarantined(peer_node, peer_epoch) {
        return None;
    }

    if let Some(sync_frame) = ctx
        .services
        .build_local_sync_frame(ctx.config.node_id, ctx.config.node_epoch)
    {
        let _ = push_control_frame(
            &lane,
            &sync_frame,
            ctx.config.enable_crc32c,
            effective_max,
            &ctx.stats.frames_sent,
        );
    }
    for crdt_frame in ctx.crdts.build_full_sync_frames() {
        let _ = push_control_frame(
            &lane,
            &crdt_frame,
            ctx.config.enable_crc32c,
            effective_max,
            &ctx.stats.frames_sent,
        );
    }

    Some(InboundHelloOutcome {
        assigned_shard,
        effective_max,
        conn_stop,
        lane,
        session_guard,
        leftover: reader.into_leftover(),
    })
}

struct CreditReleaseGuard {
    tracker: Rc<RefCell<InboundCreditTracker>>,
    lane: OutboundLane,
    enable_crc32c: bool,
    max_frame_bytes: usize,
    frames_sent: Arc<AtomicU64>,
    released: bool,
}

impl CreditReleaseGuard {
    fn release_now(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let grant = self.tracker.borrow_mut().on_complete();
        if let Some(credits) = grant {
            let mut encoded = Vec::with_capacity(20);
            if encode_frame(
                &WireFrame::CreditGrant { credits },
                self.enable_crc32c,
                self.max_frame_bytes,
                &mut encoded,
            )
            .is_ok()
                && self.lane.push_control(encoded)
            {
                self.frames_sent.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Drop for CreditReleaseGuard {
    fn drop(&mut self) {
        self.release_now();
    }
}

enum InboundWatchSlot {
    Pending,
    Active(Box<dyn FnOnce() + Send>),
}

struct InboundWatchMap {
    closed: bool,
    entries: BTreeMap<CorrelationId, InboundWatchSlot>,
}

impl InboundWatchMap {
    fn new() -> Self {
        Self {
            closed: false,
            entries: BTreeMap::new(),
        }
    }

    fn drain_all_cancels(&mut self) -> Vec<Box<dyn FnOnce() + Send>> {
        self.closed = true;
        let drained = core::mem::take(&mut self.entries);
        drained
            .into_values()
            .filter_map(|slot| match slot {
                InboundWatchSlot::Pending => None,
                InboundWatchSlot::Active(cancel) => Some(cancel),
            })
            .collect()
    }
}

/// Per-connection frame dispatch state shared by single-stream TCP/TLS and multi-stream QUIC sessions.
pub struct SessionDispatchCtx<R: GatedActorRuntime, D: ClusterDriver<R>> {
    lane: OutboundLane,
    effective_max_frame: usize,
    outbound_state: Option<OutboundSessionRef>,
    /// Owning node transport context.
    pub ctx: Arc<NodeTransportContext<R, D>>,
    inbound_credits: Rc<RefCell<InboundCreditTracker>>,
    cancelled_replies: Arc<Mutex<CancelledReplySet>>,
    decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync>,
    inbound_watches: Arc<Mutex<InboundWatchMap>>,
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> fmt::Debug for SessionDispatchCtx<R, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionDispatchCtx")
            .field("effective_max_frame", &self.effective_max_frame)
            .field("outbound_state", &self.outbound_state)
            .finish()
    }
}

impl<R: GatedActorRuntime, D: ClusterDriver<R>> SessionDispatchCtx<R, D> {
    /// Constructs a new per-connection dispatch context.
    pub fn new(
        lane: OutboundLane,
        effective_max_frame: usize,
        outbound_state: Option<OutboundSessionRef>,
        ctx: Arc<NodeTransportContext<R, D>>,
    ) -> Self {
        let inbound_credits = Rc::new(RefCell::new(InboundCreditTracker::new(
            ctx.config.initial_credits,
        )));
        let cancelled_replies = Arc::new(Mutex::new(CancelledReplySet::new()));
        let reply_sender: Arc<dyn RawReplySender> = Arc::new(LinkReplySender {
            lane: lane.clone(),
            cancelled: Arc::clone(&cancelled_replies),
            enable_crc32c: ctx.config.enable_crc32c,
            max_frame_bytes: effective_max_frame,
            frames_sent: Arc::clone(&ctx.stats.frames_sent),
        });
        let decode_ctx: Arc<dyn RemoteDecodeContext + Send + Sync> = Arc::new(LinkDecodeContext {
            sender: reply_sender,
        });
        let inbound_watches = Arc::new(Mutex::new(InboundWatchMap::new()));
        Self {
            lane,
            effective_max_frame,
            outbound_state,
            ctx,
            inbound_credits,
            cancelled_replies,
            decode_ctx,
            inbound_watches,
        }
    }

    /// Borrows this session's dual-lane outbound queue.
    #[inline]
    pub fn lane(&self) -> &OutboundLane {
        &self.lane
    }

    /// Returns the negotiated maximum frame body size for this session.
    #[inline]
    pub const fn effective_max_frame(&self) -> usize {
        self.effective_max_frame
    }

    /// Cancels all inbound death-watch handles registered on this connection (call on session exit).
    pub fn drain_watches(&self) {
        let cancels = self.inbound_watches.lock().drain_all_cancels();
        for cancel in cancels {
            cancel();
        }
    }
}

/// Runs a full-duplex single-stream frame session over `(read_half, write_half)`.
#[allow(clippy::too_many_arguments)]
pub async fn run_connection_session<R, D, Rd, Wr>(
    mut read_half: Rd,
    mut write_half: Wr,
    mut reader: FrameReader,
    lane: OutboundLane,
    conn_stop: ShutdownSignal,
    effective_max_frame: usize,
    outbound_state: Option<OutboundSessionRef>,
    ctx: Arc<NodeTransportContext<R, D>>,
    runtime: R,
) where
    R: GatedActorRuntime,
    D: ClusterDriver<R>,
    Rd: AsyncFrameRead + 'static,
    Wr: AsyncFrameWrite + 'static,
{
    let writer_lane = lane.clone();
    let writer_stop = conn_stop.clone();
    let writer_shutdown = ctx.shutdown.clone();
    let (writer_done_tx, writer_done_rx) = ReplyTo::<()>::channel();

    runtime.spawn_local(async move {
        loop {
            let batch_opt = race_shutdown(
                writer_lane.next_batch(MAX_WRITE_BATCH_FRAMES),
                &writer_shutdown,
                Some(&writer_stop),
            )
            .await;
            let Some(Some(batch)) = batch_opt else {
                writer_stop.trigger();
                break;
            };
            let write_res = race_shutdown(
                write_encoded_batch(&mut write_half, &batch),
                &writer_shutdown,
                Some(&writer_stop),
            )
            .await;
            if !matches!(write_res, Some(Ok(()))) {
                writer_stop.trigger();
                break;
            }
        }
        let _ = writer_done_tx.send(());
    });

    let dispatch = SessionDispatchCtx::new(lane.clone(), effective_max_frame, outbound_state, ctx);

    loop {
        let frame_res = race_shutdown(
            reader.read_frame_with_trace(&mut read_half),
            &dispatch.ctx.shutdown,
            Some(&conn_stop),
        )
        .await;
        let Some(Ok(Some((frame, incoming_trace)))) = frame_res else {
            break;
        };
        dispatch
            .ctx
            .stats
            .frames_received
            .fetch_add(1, Ordering::Relaxed);
        if !dispatch_session_frame(&dispatch, frame, incoming_trace, &runtime) {
            break;
        }
    }

    dispatch.drain_watches();
    conn_stop.trigger();
    lane.close();
    let _ = writer_done_rx.await;
}

/// Dispatches a single decoded inbound [`WireFrame`] on a connection session.
///
/// Returns `false` if the session must be terminated (protocol violation or credit overflow).
pub fn dispatch_session_frame<R: GatedActorRuntime, D: ClusterDriver<R>>(
    d: &SessionDispatchCtx<R, D>,
    frame: WireFrame,
    incoming_trace: Option<TraceContext>,
    runtime: &R,
) -> bool {
    let lane = &d.lane;
    let effective_max_frame = d.effective_max_frame;
    let outbound_state = &d.outbound_state;
    let ctx = &d.ctx;
    let inbound_credits = &d.inbound_credits;
    let cancelled_replies = &d.cancelled_replies;
    let decode_ctx = &d.decode_ctx;
    let inbound_watches = &d.inbound_watches;

    match frame {
        WireFrame::CreditGrant { credits } => {
            if let Some(outbound) = outbound_state.as_ref() {
                let wakers = {
                    let mut guard = outbound.state.lock();
                    if guard
                        .active_session
                        .as_ref()
                        .is_some_and(|s| s.conn_gen == outbound.conn_gen)
                    {
                        guard.credit_window.grant(credits)
                    } else {
                        Vec::new()
                    }
                };
                for w in wakers {
                    w.wake();
                }
            }
        }
        WireFrame::Ping { seq, sent_ns } => {
            if !push_control_frame(
                lane,
                &WireFrame::Pong {
                    seq,
                    echoed_ns: sent_ns,
                },
                ctx.config.enable_crc32c,
                effective_max_frame,
                &ctx.stats.frames_sent,
            ) {
                return false;
            }
        }
        WireFrame::Pong { .. } => {}
        WireFrame::ReplyOk { corr_id, payload } => {
            if let Some(outbound) = outbound_state.as_ref() {
                ctx.correlations
                    .complete_reply_ok(outbound.peer, outbound.conn_gen, corr_id, payload);
            }
        }
        WireFrame::ReplyClosed { corr_id } | WireFrame::ReplyError { corr_id, .. } => {
            if let Some(outbound) = outbound_state.as_ref() {
                ctx.correlations
                    .complete_reply_closed(outbound.peer, outbound.conn_gen, corr_id);
            }
        }
        WireFrame::CancelReply { corr_id } => {
            cancelled_replies.lock().insert(corr_id);
        }
        WireFrame::DeliveryAck {
            delivery_id,
            outcome,
        } => {
            if let Some(outbound) = outbound_state.as_ref() {
                ctx.correlations.complete_delivery_ack(
                    outbound.peer,
                    outbound.conn_gen,
                    delivery_id,
                    outcome,
                );
            }
        }
        WireFrame::EntityTell {
            delivery_id,
            mode,
            region_id,
            tablet_id,
            route_epoch,
            entity_key,
            payload,
        } => {
            if inbound_credits.borrow_mut().on_receive().is_err() {
                return false;
            }
            let mut credit_guard = CreditReleaseGuard {
                tracker: Rc::clone(inbound_credits),
                lane: lane.clone(),
                enable_crc32c: ctx.config.enable_crc32c,
                max_frame_bytes: effective_max_frame,
                frames_sent: Arc::clone(&ctx.stats.frames_sent),
                released: false,
            };

            let Some(dispatcher) = ctx.regions.get(region_id) else {
                credit_guard.release_now();
                if !delivery_id.is_none() {
                    push_control_frame(
                        lane,
                        &WireFrame::DeliveryAck {
                            delivery_id,
                            outcome: DeliveryOutcome::UnknownRegion,
                        },
                        ctx.config.enable_crc32c,
                        effective_max_frame,
                        &ctx.stats.frames_sent,
                    );
                }
                return true;
            };

            let lane_bg = lane.clone();
            let dec_bg = Arc::clone(decode_ctx);
            let crc = ctx.config.enable_crc32c;
            let sent_counter = Arc::clone(&ctx.stats.frames_sent);
            runtime.spawn_local(async move {
                let outcome = with_ambient_trace(
                    incoming_trace,
                    dispatcher.deliver_entity(
                        tablet_id,
                        route_epoch,
                        mode,
                        entity_key,
                        payload,
                        dec_bg,
                    ),
                )
                .await;
                credit_guard.release_now();
                if !delivery_id.is_none() {
                    push_control_frame(
                        &lane_bg,
                        &WireFrame::DeliveryAck {
                            delivery_id,
                            outcome,
                        },
                        crc,
                        effective_max_frame,
                        &sent_counter,
                    );
                }
            });
        }
        WireFrame::ActorTell {
            delivery_id,
            mode,
            target,
            payload,
            ..
        } => {
            if inbound_credits.borrow_mut().on_receive().is_err() {
                return false;
            }
            let mut credit_guard = CreditReleaseGuard {
                tracker: Rc::clone(inbound_credits),
                lane: lane.clone(),
                enable_crc32c: ctx.config.enable_crc32c,
                max_frame_bytes: effective_max_frame,
                frames_sent: Arc::clone(&ctx.stats.frames_sent),
                released: false,
            };
            let Some(endpoint) = ctx.direct_actors.get(target) else {
                credit_guard.release_now();
                if !delivery_id.is_none() {
                    push_control_frame(
                        lane,
                        &WireFrame::DeliveryAck {
                            delivery_id,
                            outcome: DeliveryOutcome::Closed,
                        },
                        ctx.config.enable_crc32c,
                        effective_max_frame,
                        &ctx.stats.frames_sent,
                    );
                }
                return true;
            };
            let lane_bg = lane.clone();
            let dec_bg = Arc::clone(decode_ctx);
            let crc = ctx.config.enable_crc32c;
            let sent_counter = Arc::clone(&ctx.stats.frames_sent);
            runtime.spawn_local(async move {
                let outcome =
                    with_ambient_trace(incoming_trace, endpoint.deliver_raw(mode, payload, dec_bg))
                        .await;
                credit_guard.release_now();
                if !delivery_id.is_none() {
                    push_control_frame(
                        &lane_bg,
                        &WireFrame::DeliveryAck {
                            delivery_id,
                            outcome,
                        },
                        crc,
                        effective_max_frame,
                        &sent_counter,
                    );
                }
            });
        }
        WireFrame::EntityPassivate {
            delivery_id,
            region_id,
            tablet_id,
            route_epoch,
            entity_key,
        } => {
            let outcome = match ctx.regions.get(region_id) {
                Some(dispatcher) => dispatcher.passivate_entity(tablet_id, route_epoch, entity_key),
                None => DeliveryOutcome::UnknownRegion,
            };
            if !delivery_id.is_none() {
                push_control_frame(
                    lane,
                    &WireFrame::DeliveryAck {
                        delivery_id,
                        outcome,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
            }
        }
        WireFrame::TabletEntityCount {
            corr_id,
            region_id,
            tablet_id,
            route_epoch,
        } => {
            let Some(dispatcher) = ctx.regions.get(region_id) else {
                push_control_frame(
                    lane,
                    &WireFrame::ReplyError {
                        corr_id,
                        code: RemoteErrorCode::UnknownRegion,
                        detail: String::from("unknown region"),
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            };
            let lane_bg = lane.clone();
            let crc = ctx.config.enable_crc32c;
            let sent_counter = Arc::clone(&ctx.stats.frames_sent);
            runtime.spawn_local(async move {
                let frame = match dispatcher.tablet_entity_count(tablet_id, route_epoch).await {
                    Ok(count) => WireFrame::ReplyOk {
                        corr_id,
                        payload: (count as u64).to_le_bytes().to_vec(),
                    },
                    Err(_) => WireFrame::ReplyClosed { corr_id },
                };
                push_control_frame(&lane_bg, &frame, crc, effective_max_frame, &sent_counter);
            });
        }
        WireFrame::TabletShutdown {
            corr_id,
            region_id,
            tablet_id,
            route_epoch,
        } => {
            let Some(dispatcher) = ctx.regions.get(region_id) else {
                push_control_frame(
                    lane,
                    &WireFrame::ReplyClosed { corr_id },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            };
            let lane_bg = lane.clone();
            let crc = ctx.config.enable_crc32c;
            let sent_counter = Arc::clone(&ctx.stats.frames_sent);
            runtime.spawn_local(async move {
                let frame = match dispatcher.shutdown_tablet(tablet_id, route_epoch).await {
                    Ok(()) => WireFrame::ReplyOk {
                        corr_id,
                        payload: Vec::new(),
                    },
                    Err(_) => WireFrame::ReplyClosed { corr_id },
                };
                push_control_frame(&lane_bg, &frame, crc, effective_max_frame, &sent_counter);
            });
        }
        WireFrame::GossipPing {
            seq,
            sender,
            digest,
        } => {
            let (actions, local_record, reply_digest) = {
                let now = ctx.now_instant();
                let mut guard = ctx.membership.lock();
                let (acts, rep) = guard.on_gossip_ping(sender, &digest, now);
                (acts, guard.local_record(), rep)
            };
            execute_swim_actions(actions, ctx);
            if !reply_digest.is_empty() {
                let _ = push_control_frame(
                    lane,
                    &WireFrame::GossipAck {
                        seq,
                        sender: local_record,
                        digest: reply_digest,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
            }
        }
        WireFrame::GossipAck {
            seq,
            sender,
            digest,
        } => {
            let actions = {
                let now = ctx.now_instant();
                ctx.membership
                    .lock()
                    .on_gossip_ack(seq, sender, &digest, now)
            };
            execute_swim_actions(actions, ctx);
        }
        WireFrame::GossipPingReq {
            seq,
            target_node,
            target_addr,
            ..
        } => {
            let active = ctx
                .stats
                .active_proxy_probes
                .fetch_add(1, Ordering::Relaxed);
            if active >= MAX_CONCURRENT_PROXY_PROBES {
                ctx.stats
                    .active_proxy_probes
                    .fetch_sub(1, Ordering::Relaxed);
                let _ = push_control_frame(
                    lane,
                    &WireFrame::GossipPingReqAck {
                        seq,
                        target_node,
                        target_epoch: NodeEpoch(0),
                        ok: false,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            }
            let probe_guard = InboundConnGuard {
                counter: Arc::clone(&ctx.stats.active_proxy_probes),
            };
            let ctx_bg = Arc::clone(ctx);
            let lane_bg = lane.clone();
            let rt_bg = runtime.clone();
            let timeout = ctx
                .config
                .swim
                .direct_probe_timeout
                .min(ctx.config.connect_timeout)
                .max(Duration::from_millis(20));
            runtime.spawn_local(async move {
                let _guard = probe_guard;
                let (ok, target_epoch) =
                    run_indirect_proxy_probe(target_node, target_addr, timeout, &ctx_bg, &rt_bg)
                        .await;
                let _ = push_control_frame(
                    &lane_bg,
                    &WireFrame::GossipPingReqAck {
                        seq,
                        target_node,
                        target_epoch,
                        ok,
                    },
                    ctx_bg.config.enable_crc32c,
                    effective_max_frame,
                    &ctx_bg.stats.frames_sent,
                );
            });
        }
        WireFrame::GossipPingReqAck {
            seq,
            target_node,
            target_epoch,
            ok,
        } => {
            let actions = {
                let now = ctx.now_instant();
                ctx.membership
                    .lock()
                    .on_indirect_ack(seq, target_node, target_epoch, ok, now)
            };
            execute_swim_actions(actions, ctx);
        }
        WireFrame::WatchEntity {
            watch_id,
            region_id,
            tablet_id,
            route_epoch,
            entity_key,
        } => {
            let Some(dispatcher) = ctx.regions.get(region_id) else {
                let _ = push_control_frame(
                    lane,
                    &WireFrame::RemoteDown {
                        watch_id,
                        actor_id: ActorId::new(ctx.config.node_id, ShardId::LOCAL, LocalId(0)),
                        incarnation: Incarnation(0),
                        reason: ExitReason::Normal,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            };

            let inserted = {
                let mut guard = inbound_watches.lock();
                if guard.closed
                    || guard.entries.len() >= MAX_INBOUND_WATCHES_PER_CONN
                    || guard.entries.contains_key(&watch_id)
                {
                    false
                } else {
                    guard.entries.insert(watch_id, InboundWatchSlot::Pending);
                    true
                }
            };
            if !inserted {
                return true;
            }

            let watches_cb = Arc::clone(inbound_watches);
            let lane_cb = lane.clone();
            let crc = ctx.config.enable_crc32c;
            let sent_cb = Arc::clone(&ctx.stats.frames_sent);
            let callback: SharedWatchCallback = Box::new(move |down: DownEvent| {
                let should_send = watches_cb.lock().entries.remove(&watch_id).is_some();
                if should_send {
                    let _ = push_control_frame(
                        &lane_cb,
                        &WireFrame::RemoteDown {
                            watch_id,
                            actor_id: down.actor_id,
                            incarnation: down.incarnation,
                            reason: down.reason,
                        },
                        crc,
                        effective_max_frame,
                        &sent_cb,
                    );
                }
            });

            match dispatcher.watch_entity(tablet_id, route_epoch, entity_key, callback) {
                Ok(fut) => {
                    let watches_bg = Arc::clone(inbound_watches);
                    let lane_bg = lane.clone();
                    let sent_bg = Arc::clone(&ctx.stats.frames_sent);
                    let local_node = ctx.config.node_id;
                    runtime.spawn_local(async move {
                        match fut.await {
                            Ok(cancel_fn) => {
                                let leftover = {
                                    let mut guard = watches_bg.lock();
                                    if !guard.closed
                                        && matches!(
                                            guard.entries.get(&watch_id),
                                            Some(InboundWatchSlot::Pending)
                                        )
                                    {
                                        guard
                                            .entries
                                            .insert(watch_id, InboundWatchSlot::Active(cancel_fn));
                                        None
                                    } else {
                                        Some(cancel_fn)
                                    }
                                };
                                if let Some(cancel) = leftover {
                                    cancel();
                                }
                            }
                            Err(reason) => {
                                let should_send =
                                    watches_bg.lock().entries.remove(&watch_id).is_some();
                                if should_send {
                                    let _ = push_control_frame(
                                        &lane_bg,
                                        &WireFrame::RemoteDown {
                                            watch_id,
                                            actor_id: ActorId::new(
                                                local_node,
                                                ShardId::LOCAL,
                                                LocalId(0),
                                            ),
                                            incarnation: Incarnation(0),
                                            reason,
                                        },
                                        crc,
                                        effective_max_frame,
                                        &sent_bg,
                                    );
                                }
                            }
                        }
                    });
                }
                Err(reason) => {
                    let should_send = inbound_watches.lock().entries.remove(&watch_id).is_some();
                    if should_send {
                        let _ = push_control_frame(
                            lane,
                            &WireFrame::RemoteDown {
                                watch_id,
                                actor_id: ActorId::new(
                                    ctx.config.node_id,
                                    ShardId::LOCAL,
                                    LocalId(0),
                                ),
                                incarnation: Incarnation(0),
                                reason,
                            },
                            ctx.config.enable_crc32c,
                            effective_max_frame,
                            &ctx.stats.frames_sent,
                        );
                    }
                }
            }
        }
        WireFrame::UnwatchEntity { watch_id, .. } => {
            let slot = inbound_watches.lock().entries.remove(&watch_id);
            if let Some(InboundWatchSlot::Active(cancel)) = slot {
                cancel();
            }
        }
        WireFrame::RemoteDown {
            watch_id,
            actor_id,
            incarnation,
            reason,
        } => {
            ctx.watches.fire_one(
                watch_id,
                DownEvent {
                    actor_id,
                    incarnation,
                    reason,
                },
            );
        }
        WireFrame::RaftRequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => {
            ctx.send_raft_cmd(RaftDriverCmd::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            });
        }
        WireFrame::RaftRequestVoteResp {
            term,
            voter_id,
            vote_granted,
        } => {
            ctx.send_raft_cmd(RaftDriverCmd::RequestVoteResp {
                voter_id,
                term,
                vote_granted,
            });
        }
        WireFrame::RaftAppendEntries {
            term,
            leader_id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => {
            ctx.record_observed_raft_leader(leader_id);
            ctx.send_raft_cmd(RaftDriverCmd::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            });
        }
        WireFrame::RaftAppendEntriesResp {
            term,
            follower_id,
            success,
            match_index,
        } => {
            ctx.send_raft_cmd(RaftDriverCmd::AppendEntriesResp {
                follower_id,
                term,
                success,
                match_index,
            });
        }
        WireFrame::RaftInstallSnapshot {
            term,
            leader_id,
            snapshot,
        } => {
            ctx.record_observed_raft_leader(leader_id);
            ctx.send_raft_cmd(RaftDriverCmd::InstallSnapshot {
                term,
                leader_id,
                snapshot,
            });
        }
        WireFrame::RaftInstallSnapshotResp {
            term,
            follower_id,
            success,
            match_index,
        } => {
            ctx.send_raft_cmd(RaftDriverCmd::InstallSnapshotResp {
                follower_id,
                term,
                success,
                match_index,
            });
        }
        WireFrame::RaftPropose { corr_id, command } => {
            let Some(driver) = ctx.raft_driver() else {
                let _ = push_control_frame(
                    lane,
                    &WireFrame::RaftProposeResp {
                        corr_id,
                        accepted: false,
                        leader_hint: None,
                        committed_index: 0,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            };
            let lane_bg = lane.clone();
            let crc = ctx.config.enable_crc32c;
            let sent_bg = Arc::clone(&ctx.stats.frames_sent);
            let shut_bg = ctx.shutdown.clone();
            runtime.spawn_local(async move {
                let (reply, rx) = ReplyTo::<ProposeOutcome>::channel();
                let resp = if driver
                    .try_send(RaftDriverCmd::Propose { command, reply })
                    .is_err()
                {
                    WireFrame::RaftProposeResp {
                        corr_id,
                        accepted: false,
                        leader_hint: None,
                        committed_index: 0,
                    }
                } else {
                    match race_shutdown(rx, &shut_bg, None).await {
                        Some(Ok(ProposeOutcome::Committed(idx))) => WireFrame::RaftProposeResp {
                            corr_id,
                            accepted: true,
                            leader_hint: None,
                            committed_index: idx,
                        },
                        Some(Ok(ProposeOutcome::NotLeader(hint))) => WireFrame::RaftProposeResp {
                            corr_id,
                            accepted: false,
                            leader_hint: hint,
                            committed_index: 0,
                        },
                        _ => WireFrame::RaftProposeResp {
                            corr_id,
                            accepted: false,
                            leader_hint: None,
                            committed_index: 0,
                        },
                    }
                };
                let _ = push_control_frame(&lane_bg, &resp, crc, effective_max_frame, &sent_bg);
            });
        }
        WireFrame::RaftProposeResp {
            corr_id,
            accepted,
            leader_hint,
            committed_index,
        } => {
            ctx.raft_proposals
                .complete(corr_id, accepted, leader_hint, committed_index);
        }
        WireFrame::TabletStateChunk {
            transfer_id,
            region_id,
            tablet_id,
            target_shard,
            chunk_seq,
            payload,
            ..
        } => {
            let Some(dispatcher) = ctx.regions.get(region_id) else {
                let _ = push_control_frame(
                    lane,
                    &WireFrame::TabletStateAck {
                        transfer_id,
                        chunk_seq,
                        ok: false,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            };
            let lane_bg = lane.clone();
            let crc = ctx.config.enable_crc32c;
            let sent_bg = Arc::clone(&ctx.stats.frames_sent);
            runtime.spawn_local(async move {
                let ok = dispatcher
                    .import_tablet_state_chunk(tablet_id, target_shard, payload)
                    .await
                    .is_ok();
                let _ = push_control_frame(
                    &lane_bg,
                    &WireFrame::TabletStateAck {
                        transfer_id,
                        chunk_seq,
                        ok,
                    },
                    crc,
                    effective_max_frame,
                    &sent_bg,
                );
            });
        }
        WireFrame::TabletStateAck {
            transfer_id,
            chunk_seq,
            ok,
        } => {
            ctx.tablet_transfer_acks
                .complete(transfer_id, chunk_seq, ok);
        }
        WireFrame::WatchActor { watch_id, target } => {
            let Some(endpoint) = ctx.direct_actors.get(target) else {
                let _ = push_control_frame(
                    lane,
                    &WireFrame::RemoteDown {
                        watch_id,
                        actor_id: target,
                        incarnation: Incarnation(0),
                        reason: ExitReason::Normal,
                    },
                    ctx.config.enable_crc32c,
                    effective_max_frame,
                    &ctx.stats.frames_sent,
                );
                return true;
            };
            let inserted = {
                let mut guard = inbound_watches.lock();
                if guard.closed
                    || guard.entries.len() >= MAX_INBOUND_WATCHES_PER_CONN
                    || guard.entries.contains_key(&watch_id)
                {
                    false
                } else {
                    guard.entries.insert(watch_id, InboundWatchSlot::Pending);
                    true
                }
            };
            if !inserted {
                return true;
            }

            let watches_cb = Arc::clone(inbound_watches);
            let lane_cb = lane.clone();
            let crc = ctx.config.enable_crc32c;
            let sent_cb = Arc::clone(&ctx.stats.frames_sent);
            let callback: SharedWatchCallback = Box::new(move |down: DownEvent| {
                let should_send = watches_cb.lock().entries.remove(&watch_id).is_some();
                if should_send {
                    let _ = push_control_frame(
                        &lane_cb,
                        &WireFrame::RemoteDown {
                            watch_id,
                            actor_id: down.actor_id,
                            incarnation: down.incarnation,
                            reason: down.reason,
                        },
                        crc,
                        effective_max_frame,
                        &sent_cb,
                    );
                }
            });

            let wid = endpoint.watch_with(callback);
            let ep_cancel = Arc::clone(&endpoint);
            let cancel_fn: WatchCancelFn = Box::new(move || {
                let _ = ep_cancel.unwatch(wid);
            });
            let leftover = {
                let mut guard = inbound_watches.lock();
                if !guard.closed
                    && matches!(
                        guard.entries.get(&watch_id),
                        Some(InboundWatchSlot::Pending)
                    )
                {
                    guard
                        .entries
                        .insert(watch_id, InboundWatchSlot::Active(cancel_fn));
                    None
                } else {
                    Some(cancel_fn)
                }
            };
            if let Some(cancel) = leftover {
                cancel();
            }
        }
        WireFrame::UnwatchActor { watch_id, .. } => {
            let slot = inbound_watches.lock().entries.remove(&watch_id);
            if let Some(InboundWatchSlot::Active(cancel)) = slot {
                cancel();
            }
        }
        WireFrame::LinkActor {
            link_id,
            initiator,
            target,
        } => {
            ctx.remote_links
                .on_inbound_link(link_id, initiator, target, ctx);
        }
        WireFrame::UnlinkActor {
            link_id, initiator, ..
        } => {
            ctx.remote_links.on_inbound_unlink(link_id, initiator);
        }
        WireFrame::RemoteExit {
            link_id,
            source,
            reason,
            ..
        } => {
            ctx.remote_links
                .on_inbound_exit(ctx.config.node_id, link_id, source, reason);
        }
        WireFrame::ServiceSync {
            node_id,
            node_epoch,
            revision,
            entries,
        } => {
            ctx.services.apply_remote_sync(
                ctx.config.node_id,
                node_id,
                node_epoch,
                revision,
                entries,
                ctx,
            );
        }
        WireFrame::TopicPublish { topic, payload } => {
            in_ambient_trace(incoming_trace, || {
                ctx.topics.deliver_remote(&topic, &payload);
            });
        }
        WireFrame::CrdtSync { key, payload } => {
            let from_peer = outbound_state.as_ref().map(|o| o.peer);
            ctx.crdts.apply_remote_sync(from_peer, key, payload, ctx);
        }
        WireFrame::Hello { .. } | WireFrame::HelloAck { .. } => {
            return false;
        }
    }
    true
}

/// Encodes `frame` and pushes it onto `lane`'s high-priority control queue.
pub fn push_control_frame(
    lane: &OutboundLane,
    frame: &WireFrame,
    enable_crc32c: bool,
    max_frame_bytes: usize,
    frames_sent: &AtomicU64,
) -> bool {
    let mut encoded = Vec::with_capacity(64);
    let trace = if matches!(frame, WireFrame::TopicPublish { .. }) {
        current_trace_context()
    } else {
        None
    };
    if encode_frame_with_trace(frame, trace, enable_crc32c, max_frame_bytes, &mut encoded).is_ok()
        && lane.push_control(encoded)
    {
        frames_sent.fetch_add(1, Ordering::Relaxed);
        return true;
    }
    false
}

#[cfg(all(test, loom))]
mod loom_transport_tests {
    use super::*;

    #[test]
    fn loom_prod_outbound_lane_control_preemption_and_close() {
        loom::model(|| {
            let lane = OutboundLane::new(2);
            let writer_lane = lane.clone();

            let producer = loom::thread::spawn(move || {
                let _ = writer_lane.push_data(alloc::vec![1u8]);
                let _ = writer_lane.push_control(alloc::vec![99u8]);
                writer_lane.close();
            });

            let batches = loom::future::block_on(async move {
                let mut out = Vec::new();
                while let Some(batch) = lane.next_batch(4).await {
                    out.push(batch);
                }
                out
            });

            producer.join().unwrap();

            for batch in &batches {
                if batch.len() == 2 {
                    assert_eq!(
                        batch[0],
                        alloc::vec![99u8],
                        "control frame must strictly preempt queued data frame in batch"
                    );
                    assert_eq!(batch[1], alloc::vec![1u8]);
                }
            }
        });

        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let lane = OutboundLane::new(1);
            let w_lane = lane.clone();
            let c_lane = lane.clone();

            let t_push = loom::thread::spawn(move || {
                let _ = w_lane.push_control(alloc::vec![99u8]);
            });
            let t_close = loom::thread::spawn(move || {
                c_lane.close();
            });

            loom::future::block_on(async move { while lane.next_batch(2).await.is_some() {} });

            t_push.join().unwrap();
            t_close.join().unwrap();
        });
    }

    #[test]
    fn loom_prod_node_correlation_registry_deliver_vs_disconnect() {
        loom::model(|| {
            let reg = Arc::new(NodeCorrelationRegistry::new(8));
            let (delivery_id, ack_rx) = reg.register_delivery_ack(NodeId(2), 1);

            let reg_ok = Arc::clone(&reg);
            let t_ok = loom::thread::spawn(move || {
                reg_ok.complete_delivery_ack(NodeId(2), 1, delivery_id, DeliveryOutcome::Accepted);
            });

            let reg_fail = Arc::clone(&reg);
            let t_fail = loom::thread::spawn(move || {
                reg_fail.fail_session(NodeId(2), 1);
            });

            let outcome = loom::future::block_on(ack_rx);
            t_ok.join().unwrap();
            t_fail.join().unwrap();

            assert!(matches!(
                outcome,
                Ok(DeliveryOutcome::Accepted) | Err(AskError::Closed)
            ));
        });
    }
}
