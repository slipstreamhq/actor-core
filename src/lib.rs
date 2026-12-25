//! Runtime-agnostic `#![no_std]` + `alloc` typed actor engine.
//!
//! Provides strongly-typed actors, dual-lane lazy-allocating mailboxes,
//! request/reply tokens (`LocalReplyTo<R>` and `ReplyTo<R>`), mailbox-preserving
//! supervision, and single-shard per-entity regions with race-free passivation.

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

extern crate alloc;
#[cfg(any(feature = "std", test))]
extern crate std;

pub mod actor;
pub mod actor_ref;
#[cfg(feature = "cluster")]
pub mod cluster;
pub mod crdt;
pub mod error;
pub mod fsm;
pub mod heir;
pub mod id;
#[cfg(kani)]
mod kani_proofs;
pub mod lambda;
#[cfg(feature = "std")]
pub mod local_wal;
pub mod mailbox;
pub mod observer;
#[cfg(feature = "std")]
pub mod panic;
pub mod persistence;
pub mod persistent_term;
pub mod pool;
pub mod projection;
pub mod pubsub;
pub mod receptionist;
pub mod refs;
pub mod reliable;
pub mod reminders;
pub mod remote;
pub mod reply;
pub mod runner;
pub mod runtime;
#[cfg(any(feature = "postcard", feature = "serde-json"))]
pub mod serde_codecs;
pub mod sharded;
pub mod shared_ext;
pub mod shared_pubsub;
pub mod shared_receptionist;
pub mod shared_sharding;
pub mod shared_testkit;
pub mod sharding;
#[cfg(any(feature = "sim", test))]
pub mod sim;
pub mod state_store;
#[cfg(feature = "stream")]
pub mod stream;
#[cfg(feature = "stream")]
pub mod stream_dsl;
#[cfg(feature = "stream")]
pub mod stream_graph;
#[cfg(feature = "stream")]
pub mod stream_ops;
#[cfg(feature = "stream")]
pub mod stream_sharded;
#[cfg(feature = "stream")]
pub mod stream_shared;
pub mod supervision;
pub mod supervisor;
mod sync_loom;
pub mod system;
pub mod testkit;
pub mod timer;
pub mod trace;
pub mod wal_format;
#[cfg(feature = "stream")]
pub mod window;

pub use crate::{
    actor::{Actor, ActorContext, LinkHandle, ShardServices, Signal, SignalSender},
    actor_ref::{ActorRef, ActorSendFuture, Recipient},
    crdt::{
        Crdt, CrdtData, CrdtDot, CrdtKind, GCounter, LWWMap, LWWRegister, MAX_CRDT_ENTRIES,
        MAX_CRDT_KEY_BYTES, MAX_CRDT_VALUE_BYTES, ORSet, PNCounter, decode_crdt_data,
        encode_crdt_data,
    },
    error::{
        AskError, DeadLetterEvent, DeadLetterReason, ExitReason, PanicPolicy, SendError,
        ShardError, TrySendError,
    },
    fsm::{FsmAdapter, FsmConfig, FsmContext, FsmEffect, FsmEnterEffect, StateMachineActor},
    heir::{HeirError, HeirGuard, HeirSlot, LocalPersistentTerm, SharedHeirGuard, SharedHeirSlot},
    id::{ActorId, ActorIdGenerator, Incarnation, LocalId, NodeId, ShardId, WatcherId},
    lambda::{AsyncFnActor, FnActor, FnContext},
    mailbox::{
        DeadLetterHook, DownEvent, LocalKillFuture, LocalMailboxRx, LocalMailboxTx,
        LocalRecvIntoMutFuture, LocalRecvTracedFuture, MailboxConfig, MailboxItem, MailboxMetrics,
        MailboxReceiver, MailboxRecvItem, MessagePriority, OverflowPolicy, SelfMsgSender,
        SendDeadLetterHook, SendSignalSender, SharedKillFuture, SharedMailboxRx, SharedMailboxTx,
        SharedRecvFuture, SharedRecvIntoMutFuture, SharedRecvSystemFuture, SharedRecvTracedFuture,
        SharedRecvTracedMutFuture, SharedSendFuture, SharedWatchCallback, StashBuffer,
        SystemSignal, TrackedMailbox, local_mailbox, local_mailbox_with_dead_letters,
        local_priority_mailbox, shared_mailbox, shared_mailbox_with_dead_letters,
        shared_priority_mailbox,
    },
    observer::{
        ActorMailboxEntry, ActorSysStatus, ClusterObserverSnapshot, EntityLifecycleState,
        EntityObserverEntry, MAX_OBSERVER_TOP_ENTRIES, MAX_PENDING_SYS_QUERIES,
        RaftObserverSnapshot, RegionObserverSnapshot, ShardObserverSnapshot,
        SystemObserverSnapshot,
    },
    persistence::{
        Codec, CodecError, DelayedJournal, EventEnvelope, EventJournal, InMemoryJournal,
        JournalError, MAX_PERSISTENCE_ID_BYTES, NoopSnapshotStore, PersistActorError,
        PersistContext, PersistEffect, PersistenceConfig, PersistenceId, PersistenceIdError,
        PersistentActor, PersistentActorAdapter, RawBytesCodec, SnapshotRecord, SnapshotStore,
    },
    persistent_term::{LocalTermReader, PersistentTerm},
    pool::{PoolConfig, PoolRouter},
    projection::{
        InMemoryOffsetStore, ProjectionConfig, ProjectionError, ProjectionHandler,
        ProjectionOffset, ProjectionOffsetStore, ProjectionRunner, TaggedEventEnvelope,
        TaggedEventStream,
    },
    pubsub::{LocalEventBus, PubSubError, Topic},
    receptionist::{
        ConsistentHashRing, DEFAULT_VIRTUAL_NODES, Listing, LocalGroupRouter, LocalReceptionist,
        MAX_VIRTUAL_NODES, ReceptionistError, RouterError, RoutingStrategy, ServiceKey,
        SubscriptionId,
    },
    refs::{
        ActorTarget, LocalRecipient, LocalRef, RegionTarget, TimedActorTarget, TimedRegionTarget,
    },
    reliable::{
        ConsumerConfirmEvent, ConsumerDecision, DEFAULT_MAX_TRACKED_PRODUCERS, DeliveryAck,
        DeliveryAckCodec, DeliveryEnvelope, ProducerEvent, ReliableConsumerState,
        ReliableDeliveryError, ReliableProducerConfig, ReliableProducerState,
    },
    reminders::{
        InMemoryReminderStore, MAX_REMINDER_KEY_BYTES, MAX_REMINDER_NAME_BYTES,
        MAX_REMINDER_PAYLOAD_BYTES, MAX_REMINDERS_PER_STORE, REMINDER_FILE_MAGIC,
        REMINDER_FILE_VERSION, REMINDER_HEADER_LEN, ReminderRecord, ReminderScheduler,
        ReminderStore, ReminderTick, advance_periodic_due, decode_reminders_snapshot,
        encode_reminders_snapshot,
    },
    remote::{
        AskRemoteCodec, ClusterEvent, CorrelationId, CreditError, CreditProtocolViolation,
        CreditWindow, DEFAULT_MAX_QUARANTINE_ENTRIES, DEFAULT_REMOTE_MAX_FRAME_BYTES,
        DeliveryOutcome, DowningPolicy, EnvelopeRemoteCodec, GossipRingTopology, HelloStatus,
        I64Codec, InboundCreditTracker,
        MAX_CRDT_SYNC_KEY_BYTES, MAX_GOSSIP_DIGEST_MEMBERS, MAX_RAFT_ENTRIES_PER_FRAME, MAX_RAFT_LOG_ENTRIES,
        MAX_RAFT_SNAPSHOT_NODES, MAX_RAFT_SNAPSHOT_TABLETS, MAX_RAFT_SNAPSHOT_VOTERS,
        MAX_SERVICE_KEY_BYTES, MAX_SERVICE_SYNC_ENTRIES, MAX_TABLET_STATE_ENTITIES,
        MAX_TABLET_STATE_EVENTS_PER_ENTITY, MAX_TABLET_STATE_SNAPSHOTS, MAX_TOPIC_NAME_BYTES,
        MemberRecord,
        MemberStatus, NodeEpoch, NodeSlotInfo, PendingReply, PhiAccrualConfig, PhiAccrualDetector,
        PlainRemoteCodec, QuarantineTable, RAFT_STATE_MAGIC, RAFT_STATE_VERSION, REMOTE_CRC_LEN,
        REMOTE_FRAME_HEADER_LEN, REMOTE_PROTOCOL_MAGIC, REMOTE_PROTOCOL_VERSION, RaftAction,
        RaftConfig, RaftLogEntry, RaftPersistentState, RaftRole, RaftSnapshotData,
        RaftTopologyNode, RawReplySender,
        RegionId, RemoteAsk, RemoteCodec, RemoteDecodeContext, RemoteEncodeContext,
        RemoteErrorCode, RemoteMessage,
        ReplyCorrelationTable, RouteEpoch, RouteRejection, StringCodec, SwimAction, SwimConfig,
        SwimMembership, TABLET_STATE_BATCH_MAGIC, TABLET_STATE_BATCH_VERSION, TabletId,
        TabletMigration, TabletOwner, TabletSnapshotTransfer, TabletStateBatch, TabletTable,
        TabletWalEntityTransfer, TabletWalEventTransfer, TellMode,
        TopologyCommand, TopologyEffect, TopologyProvider, TopologyStateMachine, U32Codec,
        U64Codec, UnitCodec, WIRE_FLAG_CONTROL_PRIORITY, WIRE_FLAG_CRC32C,
        WIRE_FLAG_TRACE_CONTEXT, WireError, WireFrame, WireHeader, decode_frame, decode_frame_body,
        decode_frame_body_with_trace, decode_frame_header, decode_frame_with_trace,
        decode_raft_state, decode_reply, decode_tablet_state_batch, encode_frame,
        encode_frame_with_trace, encode_raft_state, encode_reply, encode_tablet_state_batch,
        pack_tablet_state_batches, snapshot_transfer_encoded_len, wal_entity_header_encoded_len,
        wal_event_transfer_encoded_len,
    },
    reply::{LocalOneshotFuture, LocalReplyTo, ReplyChannel, ReplyFuture, ReplySink, ReplyTo},
    runner::{
        NoCatchBoundary, PollBoundary, RunnerHooks, run_actor, run_actor_with_guard,
        run_actor_with_handles,
    },
    runtime::{
        ActorRuntime, AmbientTimer, GateGuard, GatedActorRuntime, Instant, NoAmbientTimer,
        RuntimeHandle, ShutdownGate, TaskGate, ambient_timeout, timeout,
    },
    sharded::{
        ShardControlCmd, ShardInvoker, ShardedCore, ShardedObserverHandle, run_shard_control_loop,
    },
    shared_ext::{
        SharedContextExt, SharedFnContextExt, SharedFsmContextExt, SharedPersistContextExt,
        SharedStateContextExt, SharedSupervisorExt, SharedSupervisorHandleExt,
    },
    shared_pubsub::EventBus,
    shared_receptionist::{GroupRouter, Receptionist},
    shared_sharding::{
        DirectShardTransport, ShardEndpoint, ShardRegion, ShardTransport, spawn_shard_endpoint,
        spawn_shard_endpoint_on,
    },
    shared_testkit::TestProbe,
    sharding::{EntityConfig, HashPartitioner, LocalShardRegion, Partitioner},
    state_store::{
        ConflictAction, DurableStateActor, DurableStateAdapter, DurableStateConfig,
        DurableStateError, FlushMode, InMemoryStateStore, StateContext, StateEffect, StateStore,
        StateStoreError, StoredState,
    },
    supervision::{ActorConfig, RestartPolicy, SupervisionStrategy},
    supervisor::{
        ChildRestart, ChildSnapshot, DynamicChildError, DynamicChildSpec, SupervisorActor,
        SupervisorBuilder, SupervisorConfig, SupervisorError, SupervisorHandle, SupervisorMsg,
        TreeStrategy,
    },
    system::{ActorSystem, SystemMetrics},
    testkit::{LocalTestProbe, ProbeError},
    timer::TimerHandle,
    trace::{
        SpanId, TRACE_CONTEXT_WIRE_LEN, TRACEPARENT_V0_LEN, TraceContext, TraceError, TraceFlags,
        TraceId, current_trace_context,
    },
    wal_format::{
        DEFAULT_MAX_FRAME_BYTES, DecodedSnapshot, DecodedWalFrame, MAX_WAL_EVENT_TAGS,
        MAX_WAL_TAG_BYTES, OFFSET_FILE_LEN, OFFSET_MAGIC, OFFSET_VERSION, RecoveryMode,
        WalFormatError, WalRecordKind, WalScanResult, WalTagIter, crc32c, crc32c_update,
        decode_offset_file, encode_offset_file, encode_tagged_event_frame, offset_filename_stem,
    },
};

#[cfg(feature = "stream")]
pub use crate::{
    stream::{
        AckStatus, AsyncFnBatchSink, AsyncFnProducer, BatchAcknowledger, BatchConfig,
        BatchErrorPolicy, BatchSinkActor, DEFAULT_BATCH_MAX_SIZE, DEFAULT_STAGE_MAX_BUFFER,
        DEFAULT_STAGE_MAX_DEMAND, EnvelopeBatch, LocalPipelineHandle, NoopAcknowledger,
        OffsetStoreAcknowledger, ProcessOutput, ProcessorActor, ProduceOutput, ProducerActor,
        ProducerMsg, ProducerUpstream, StageBatchSink, StageChannel, StageConfig, StageMetrics,
        StageMsg, StageProcessor, StageProducer, StageUpstream, StreamEnvelope,
        TaggedStreamProducer, UpstreamControl, spawn_local_pipeline_2, spawn_local_pipeline_3,
    },
    stream_dsl::{
        BatchByFlow, ChainFlow, DedupFlow, EventTimeFlow, FilterFlow, FilterMapFlow, FlatMapFlow,
        FlowBatch, FlowBuilder, FlowProcessor, IdentityFlow, IterProducer, MAX_SLIDING_WINDOW_LEN,
        MapEnvelopeFlow, MapFlow, ScanFlow, SkipFlow, SlidingFlow, StreamSource, SyncFlow,
        TakeFlow, TakeWhileFlow,
    },
    stream_graph::{
        AsyncOrder, AsyncStageMapper, BalanceActor, BroadcastActor, FanOutInputChannel, FanOutMsg,
        FnAsyncMapper, IndexedUpstream, LocalKillSwitch, MapAsyncActor, MapAsyncInputChannel,
        MapAsyncMsg, MapAsyncUpstream, MergeActor, MergeBranchChannel, MergeMsg, MergeUpstream,
        PartitionActor, ThrottleActor, ThrottleConfig,
    },
    stream_ops::{
        ConcatActor, ConflateActor, ExtrapolateActor, LocalQueueOfferFuture, LocalQueueProducer,
        LocalSourceQueue, QueueOfferError, QueueOverflowPolicy, RestartProducer,
        RestartSourceConfig, ZipActor, ZipLeftChannel, ZipMsg, ZipRightChannel, ZipUpstream,
        local_source_queue,
    },
    window::{
        DEFAULT_MAX_ACTIVE_WINDOWS, DropChannel, EventTimeWindowActor,
        MAX_SLIDING_WINDOWS_PER_ITEM, WatermarkStrategy, WindowAggregator, WindowAssigner,
        WindowBounds, WindowConfig, WindowEngine, WindowEngineConfig, WindowEvent, WindowedOutput,
    },
};

#[cfg(feature = "std")]
pub use crate::{
    local_wal::{
        LocalOffsetStore, LocalReminderStore, LocalSnapshotStore, LocalWal, LocalWalBackend,
        LocalWalBundle, LocalWalFuture, SyncPolicy, TypedSnapshotStore, TypedWalJournal,
        WalConfig, WalMetrics, WalRecoveryStats,
    },
    panic::StdPanicBoundary,
    trace::{TraceScopeGuard, enter_trace_context, with_trace_context},
};

#[cfg(feature = "cluster")]
pub use crate::{actor_ref::RemoteActorTarget, shared_sharding::EntityWatchReply};

#[cfg(feature = "stream")]
pub use crate::{
    stream_sharded::{PipelineHandle, SharedSourceExt},
    stream_shared::{
        SharedCancelHandle, SharedKillSwitch, SharedQueueOfferFuture, SharedQueueProducer,
        SharedSourceQueue, shared_source_queue,
    },
};

#[cfg(any(feature = "postcard", feature = "serde-json"))]
pub use crate::serde_codecs::DEFAULT_MAX_CODEC_BYTES;

#[cfg(feature = "postcard")]
pub use crate::serde_codecs::{PostcardCodec, decode_reply_postcard, encode_reply_postcard};

#[cfg(feature = "macros")]
pub use actor_core_macros::actor_protocol;

/// Internal re-exports used by generated `#[actor_protocol]` expansions so
/// user crates work identically under `#![no_std]` and `std` without naming
/// collisions.
#[doc(hidden)]
pub mod __private {
    pub use alloc::{string::String, vec::Vec};
    pub use core::{
        clone::Clone,
        convert::Infallible,
        future::Future,
        marker::{Send, Sync},
        option::Option,
        result::Result,
        time::Duration,
    };
}

#[cfg(feature = "serde-json")]
pub use crate::serde_codecs::{JsonCodec, decode_reply_json, encode_reply_json};

#[cfg(test)]
mod nostd_shared_tests {
    use super::*;
    use alloc::vec::Vec;

    #[test]
    fn shared_mailbox_works_without_std_feature() {
        let (tx, mut rx) = shared_mailbox::<u32>(
            ActorId::new(NodeId(1), ShardId(0), LocalId(1)),
            MailboxConfig::bounded(4),
        );
        assert!(tx.try_send(10).is_ok());
        assert!(tx.try_send(20).is_ok());
        assert!(tx.send_system(SystemSignal::Inspect).is_ok());

        // System signal preempts user messages.
        assert_eq!(rx.try_recv_system(), Some(SystemSignal::Inspect));

        let mut trace = None;
        assert_eq!(rx.try_recv_into_mut(&mut trace).unwrap(), Some(10));
        assert_eq!(rx.try_recv_into_mut(&mut trace).unwrap(), Some(20));
        assert_eq!(rx.try_recv_into_mut(&mut trace).unwrap(), None);

        // Multi-thread contention directly exercises the spin::Mutex path under --no-default-features.
        let threads: Vec<_> = (0..4u32)
            .map(|t| {
                let tx = tx.clone();
                std::thread::spawn(move || {
                    for i in 0..64u32 {
                        let val = t * 1000 + i;
                        loop {
                            match tx.try_send(val) {
                                Ok(()) => break,
                                Err(TrySendError::Full(_)) => std::thread::yield_now(),
                                Err(other) => panic!("unexpected send error: {other:?}"),
                            }
                        }
                    }
                })
            })
            .collect();

        let mut received = Vec::with_capacity(256);
        while received.len() < 256 {
            if let Some(MailboxRecvItem::User(v)) = rx.try_recv_batch_item() {
                received.push(v);
            } else {
                rx.flush_local_credit();
                std::thread::yield_now();
            }
        }
        rx.flush_local_credit();
        for h in threads {
            h.join().unwrap();
        }
        received.sort_unstable();
        assert_eq!(received.len(), 256);
        assert_eq!(received.first(), Some(&0));
        assert_eq!(received.last(), Some(&3063));
    }

    #[test]
    fn shared_heir_slot_handover_works_without_std_feature() {
        let slot = SharedHeirSlot::with_value(alloc::vec![1u32, 2, 3]);
        assert!(slot.has_value());
        assert!(!slot.is_claimed());
        {
            let mut guard = slot.try_claim().unwrap().unwrap();
            assert!(slot.is_claimed());
            assert_eq!(slot.try_claim().unwrap_err(), HeirError::AlreadyClaimed);
            guard.push(4);
        }
        assert_eq!(slot.handovers(), 1);
        let guard = slot.try_claim().unwrap().unwrap();
        assert_eq!(*guard, [1, 2, 3, 4]);
        let detached = guard.into_inner();
        assert_eq!(detached, [1, 2, 3, 4]);
        assert!(!slot.is_claimed());
        assert!(!slot.has_value());
    }

    #[cfg(feature = "stream")]
    #[test]
    fn stream_shared_primitives_work_without_std_feature() {
        use alloc::sync::Arc;
        use core::sync::atomic::{AtomicUsize, Ordering};

        let hits = Arc::new(AtomicUsize::new(0));
        let ks = SharedKillSwitch::new();
        {
            let hits = Arc::clone(&hits);
            ks.attach_fn(move || {
                hits.fetch_add(1, Ordering::Relaxed);
            });
        }
        assert_eq!(ks.attached_count(), 1);
        ks.shutdown();
        assert!(ks.is_triggered());
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        // Attaching after shutdown fires immediately.
        {
            let hits = Arc::clone(&hits);
            ks.attach_fn(move || {
                hits.fetch_add(1, Ordering::Relaxed);
            });
        }
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let (q, mut prod) = shared_source_queue::<u32, ()>(2, QueueOverflowPolicy::Backpressure);
        q.try_offer(StreamEnvelope::new(7)).unwrap();
        q.try_offer(StreamEnvelope::new(8)).unwrap();
        assert!(matches!(
            q.try_offer(StreamEnvelope::new(9)),
            Err(QueueOfferError::Full(_))
        ));
        q.complete();

        let sim = sim::SimRuntime::new();
        let (first, second) = sim.block_on(async move {
            let a = prod.produce(4).await.unwrap();
            let b = prod.produce(4).await.unwrap();
            (a, b)
        });
        match first {
            ProduceOutput::Items(items) => {
                assert_eq!(items.iter().map(|e| e.payload).collect::<Vec<_>>(), [7, 8]);
            }
            other => panic!("expected items, got {other:?}"),
        }
        assert!(matches!(second, ProduceOutput::Complete));
    }

    #[cfg(feature = "serde-json")]
    #[test]
    fn json_codec_works_without_std_feature() {
        use alloc::string::String;

        #[derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
        struct Sample {
            id: u64,
            name: String,
        }
        let codec = JsonCodec::with_max_bytes(64);
        let mut buf = alloc::vec![0xAAu8];
        let val = Sample {
            id: 42,
            name: String::from("baremetal"),
        };
        codec.encode(&val, &mut buf).unwrap();
        assert_eq!(buf[0], 0xAA);
        let decoded: Sample = codec.decode(&buf[1..]).unwrap();
        assert_eq!(decoded, val);

        // Over-limit encode leaves output buffer untouched.
        let tiny = JsonCodec::with_max_bytes(4);
        let len_before = buf.len();
        assert!(tiny.encode(&val, &mut buf).is_err());
        assert_eq!(buf.len(), len_before);
    }

    #[derive(Clone)]
    struct SimGatedRuntime {
        sim: sim::SimRuntime,
        gate: TaskGate,
    }

    impl ActorRuntime for SimGatedRuntime {
        type SleepFuture = sim::SimSleepFuture;

        fn now(&self) -> Instant {
            self.sim.now()
        }

        fn sleep(&self, dur: core::time::Duration) -> Self::SleepFuture {
            self.sim.sleep(dur)
        }

        fn yield_if_needed(&self) -> impl core::future::Future<Output = ()> {
            self.sim.yield_if_needed()
        }

        fn spawn_local<F>(&self, fut: F)
        where
            F: core::future::Future<Output = ()> + 'static,
        {
            self.sim.spawn_local(fut);
        }

        fn need_preempt(&self) -> bool {
            self.sim.need_preempt()
        }
    }

    impl GatedActorRuntime for SimGatedRuntime {
        type Gate = TaskGate;
        type Guard = GateGuard;
        type Timer = NoAmbientTimer;
        type Boundary = NoCatchBoundary;

        fn new_gated() -> (Self, Self::Gate) {
            let gate = TaskGate::new();
            let rt = Self {
                sim: sim::SimRuntime::new(),
                gate: gate.clone(),
            };
            (rt, gate)
        }

        fn try_acquire_guard(&self) -> Option<Self::Guard> {
            self.gate.try_acquire_guard()
        }

        fn spawn_unguarded<F>(&self, future: F)
        where
            F: core::future::Future<Output = ()> + 'static,
        {
            self.sim.spawn_local(future);
        }

        fn boundary(&self, _policy: PanicPolicy) -> Self::Boundary {
            NoCatchBoundary
        }
    }

    #[test]
    fn task_gate_multi_waiter_close_wakes_all_waiters() {
        use alloc::sync::Arc;
        use core::future::Future;
        use core::pin::pin;
        use core::sync::atomic::{AtomicUsize, Ordering};
        use core::task::{Context, Poll, Waker};

        struct Hit(AtomicUsize);
        impl std::task::Wake for Hit {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let gate = TaskGate::new();
        let guard = gate.try_acquire_guard().expect("open gate enters");

        let w1 = Arc::new(Hit(AtomicUsize::new(0)));
        let w2 = Arc::new(Hit(AtomicUsize::new(0)));
        let waker1 = Waker::from(Arc::clone(&w1));
        let waker2 = Waker::from(Arc::clone(&w2));
        let mut cx1 = Context::from_waker(&waker1);
        let mut cx2 = Context::from_waker(&waker2);

        let mut close1 = pin!(gate.close());
        let mut close2 = pin!(gate.close());

        assert!(matches!(close1.as_mut().poll(&mut cx1), Poll::Pending));
        assert!(matches!(close2.as_mut().poll(&mut cx2), Poll::Pending));
        assert!(!gate.is_open());
        assert!(gate.try_acquire_guard().is_none());

        drop(guard);
        assert_eq!(w1.0.load(Ordering::Relaxed), 1);
        assert_eq!(w2.0.load(Ordering::Relaxed), 1);
        assert!(matches!(close1.as_mut().poll(&mut cx1), Poll::Ready(())));
        assert!(matches!(close2.as_mut().poll(&mut cx2), Poll::Ready(())));
    }

    #[test]
    fn nostd_actor_system_orchestration_and_pool_resize_cancel_safety() {
        use alloc::string::String;
        use alloc::sync::Arc;
        use core::future::Future;
        use core::sync::atomic::{AtomicUsize, Ordering};
        use core::task::{Context, Waker};

        struct Counter {
            total: u64,
        }

        enum CounterMsg {
            Add(u64),
            Get(ReplyTo<u64>),
        }

        impl Actor for Counter {
            type Msg = CounterMsg;
            type Error = core::convert::Infallible;
            async fn handle(
                &mut self,
                msg: Self::Msg,
                _ctx: &mut ActorContext<Self>,
            ) -> Result<(), Self::Error> {
                match msg {
                    CounterMsg::Add(v) => self.total += v,
                    CounterMsg::Get(reply) => {
                        let _ = reply.send(self.total);
                    }
                }
                Ok(())
            }
        }

        let sim = sim::SimRuntime::new();
        let gate = TaskGate::new();
        let rt = SimGatedRuntime {
            sim: sim.clone(),
            gate: gate.clone(),
        };
        let system = ActorSystem::with_shard_and_runtime(NodeId(1), ShardId(0), rt.clone(), gate);

        // EventBus + Receptionist + GroupRouter + Recipient + TestProbe + PersistentTerm + PoolRouter
        let bus = EventBus::<NoAmbientTimer>::new();
        let receptionist = Receptionist::<NoAmbientTimer>::new();
        let probe = TestProbe::<u64, NoAmbientTimer>::new();
        let probe_ref = probe.actor_ref();

        let echo = system.spawn_fn_shared(|msg: (u64, ReplyTo<u64>), _ctx| {
            let _ = msg.1.send(msg.0 * 2);
            Ok::<(), core::convert::Infallible>(())
        });
        let recipient: Recipient<u64, NoAmbientTimer> = echo.recipient(|v: u64| {
            let (tx, _rx) = ReplyTo::channel();
            (v, tx)
        });
        assert!(recipient.try_tell(5).is_ok());

        let topic = Topic::<u64>::new("ticks");
        let _sub = bus.subscribe(&topic, probe_ref.clone()).unwrap();
        assert_eq!(bus.publish(&topic, 42u64).unwrap(), 1);
        assert_eq!(probe.try_recv(), Some(42));

        let key = ServiceKey::<u64>::new("workers");
        receptionist.register(&key, probe_ref.clone()).unwrap();
        let group = GroupRouter::new(receptionist.clone(), &key, RoutingStrategy::RoundRobin)
            .unwrap();
        assert!(group.try_tell(99).is_ok());
        assert_eq!(probe.try_recv(), Some(99));

        // ShardRegion over DirectShardTransport + PersistentTerm
        let ep = spawn_shard_endpoint(
            &system,
            EntityConfig::default(),
            PanicPolicy::Isolate,
            |_id: &String| Counter { total: 0 },
        );
        let region = ShardRegion::new(
            DirectShardTransport::from_endpoints(alloc::vec![ep]),
            HashPartitioner,
        );

        let (ctrl_tx, ctrl_rx) = shared_mailbox::<ShardControlCmd<SimGatedRuntime>>(
            ActorId::new(NodeId(1), ShardId(0), LocalId(999)),
            MailboxConfig::bounded(16),
        );
        let sys_for_ctrl = system.clone();
        sim.spawn_local(async move {
            run_shard_control_loop(sys_for_ctrl, ctrl_rx).await;
        });
        let core = ShardedCore::from_shards(
            NodeId(1),
            PanicPolicy::Isolate,
            alloc::vec![ctrl_tx],
        );

        let sys_for_block = system.clone();
        let rt_for_block = rt.clone();
        sim.block_on(async move {
            let term = core.create_persistent_term(123u64).await.unwrap();
            let pool = sys_for_block
                .spawn_pool(
                    PoolConfig::default().with_pool_size(2),
                    || Counter { total: 0 },
                )
                .await
                .unwrap();

            region
                .tell(String::from("acct-1"), CounterMsg::Add(7))
                .await
                .unwrap();
            let got = timeout(
                &rt_for_block,
                core::time::Duration::from_secs(1),
                region.ask(String::from("acct-1"), CounterMsg::Get),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(got, 7);

            pool.tell(CounterMsg::Add(10)).await.unwrap();
            assert_eq!(term.local_reader(&sys_for_block).unwrap().with(|v| *v), 123);
            assert_eq!(term.put(456u64).await, 2);
            assert_eq!(term.local_reader(&sys_for_block).unwrap().with(|v| *v), 456);

            // Resize pool up and down and verify cancellation safety of concurrent resize waiters.
            assert_eq!(pool.resize(3).await.unwrap(), 3);
            assert_eq!(pool.pool_size(), 3);

            struct NoopWake(AtomicUsize);
            impl std::task::Wake for NoopWake {
                fn wake(self: Arc<Self>) {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
            let w = Waker::from(Arc::new(NoopWake(AtomicUsize::new(0))));
            let mut cx = Context::from_waker(&w);

            // Start three resizes; drop the middle future while parked on the resize lock
            // and verify the third completes without deadlocking.
            {
                let mut f1 = alloc::boxed::Box::pin(pool.resize(4));
                let mut f2 = alloc::boxed::Box::pin(pool.resize(2));
                let mut f3 = alloc::boxed::Box::pin(pool.resize(1));
                let _ = f1.as_mut().poll(&mut cx);
                let _ = f2.as_mut().poll(&mut cx);
                let _ = f3.as_mut().poll(&mut cx);
                drop(f2);
                assert_eq!(f1.await.unwrap(), 4);
                assert_eq!(f3.await.unwrap(), 1);
            }
            assert_eq!(pool.pool_size(), 1);

            pool.shutdown();
            region.shutdown().await;
            let _ = core
                .shutdown_shards(Some(core::time::Duration::from_secs(1)))
                .await;
        });

        assert_eq!(system.metrics().active_actors, 0);
    }

    #[cfg(feature = "stream")]
    #[test]
    fn nostd_actor_system_stream_pipeline_works() {
        let sim = sim::SimRuntime::new();
        let gate = TaskGate::new();
        let rt = SimGatedRuntime {
            sim: sim.clone(),
            gate: gate.clone(),
        };
        let system = ActorSystem::with_shard_and_runtime(NodeId(1), ShardId(0), rt.clone(), gate);

        let collected = alloc::rc::Rc::new(core::cell::RefCell::new(Vec::new()));
        let collected_sink = alloc::rc::Rc::clone(&collected);

        let mut handle = system.spawn_pipeline_2(
            IterProducer::new(alloc::vec![1u32, 2, 3, 4]),
            AsyncFnBatchSink::new(move |_batch_id: u64, items: Vec<u32>| {
                let collected_sink = alloc::rc::Rc::clone(&collected_sink);
                async move {
                    collected_sink.borrow_mut().extend(items);
                    Ok::<_, &'static str>(())
                }
            }),
            NoopAcknowledger,
            StageConfig::default(),
            BatchConfig::default(),
        );

        let sys_for_block = system.clone();
        sim.block_on(async move {
            let metrics = handle.wait_complete().await.unwrap().unwrap();
            assert_eq!(metrics.items_out, 4);
            sys_for_block
                .shutdown_timeout(core::time::Duration::from_secs(1))
                .await;
        });
        assert_eq!(*collected.borrow(), alloc::vec![1, 2, 3, 4]);
    }

    #[cfg(feature = "cluster")]
    #[test]
    fn nostd_cluster_core_orchestration_works() {
        use crate::cluster::{
            AsyncFrameRead, AsyncFrameWrite, ClusterCoreConfig, ClusterDriver, ClusterError,
            ClusterIoError, ClusterIoErrorKind, ClusterNodeCore, ClusterPublisher, DialFuture,
            FrameReader, InMemoryRaftStateStorage, NodeTransportContext, OutboundLane,
            OutboundSessionRef, RaftStateStorage, SeedDirectory, ShutdownSignal,
            record_bound_listen_addr,
        };
        use crate::remote::{NodeEpoch, RaftPersistentState, TopologyProvider, WireFrame, encode_frame};
        use alloc::{boxed::Box, sync::Arc};
        use core::{
            future::Future,
            net::{IpAddr, Ipv4Addr, SocketAddr},
            pin::Pin,
            sync::atomic::{AtomicU64, Ordering},
            time::Duration,
        };

        struct DummyStream;
        impl AsyncFrameRead for DummyStream {
            async fn read_into_vec(&mut self, _buf: &mut Vec<u8>) -> Result<usize, ClusterIoError> {
                Ok(0)
            }
        }
        impl AsyncFrameWrite for DummyStream {
            async fn write_all_slices(&mut self, _bufs: &[&[u8]]) -> Result<(), ClusterIoError> {
                Ok(())
            }
        }

        #[derive(Debug)]
        struct NoopSimDriver {
            ticks_ns: AtomicU64,
        }

        impl ClusterDriver<SimGatedRuntime> for NoopSimDriver {
            type DialStream = DummyStream;

            fn now(&self) -> Instant {
                Instant::from_nanos(self.ticks_ns.fetch_add(1_000_000, Ordering::Relaxed))
            }

            fn dial<'a>(
                &'a self,
                _addr: SocketAddr,
                _timeout: Duration,
                _ctx: &'a Arc<NodeTransportContext<SimGatedRuntime, Self>>,
                _runtime: &'a SimGatedRuntime,
                _link_stop: Option<&'a ShutdownSignal>,
            ) -> DialFuture<'a, Self::DialStream> {
                Box::pin(async move {
                    Some(Err(ClusterIoError::new(
                        ClusterIoErrorKind::ConnectionRefused,
                        "sim driver does not dial",
                    )))
                })
            }

            fn run_dialed_session(
                &self,
                _stream: Self::DialStream,
                _reader: FrameReader,
                _lane: OutboundLane,
                _conn_stop: ShutdownSignal,
                _effective_max_frame: usize,
                _outbound_state: OutboundSessionRef,
                _ctx: Arc<NodeTransportContext<SimGatedRuntime, Self>>,
                _runtime: SimGatedRuntime,
            ) -> Pin<Box<dyn Future<Output = ()>>> {
                Box::pin(async move {})
            }

            fn start_inbound_listener(
                &self,
                ctx: Arc<NodeTransportContext<SimGatedRuntime, Self>>,
            ) -> Pin<Box<dyn Future<Output = Result<SocketAddr, ClusterError>>>> {
                Box::pin(async move {
                    let addr = ctx.config.listen_addr;
                    record_bound_listen_addr(&ctx, addr);
                    Ok(addr)
                })
            }
        }

        let sim = sim::SimRuntime::new();
        let gate = TaskGate::new();
        let rt = SimGatedRuntime {
            sim: sim.clone(),
            gate: gate.clone(),
        };
        let system = ActorSystem::with_shard_and_runtime(NodeId(1), ShardId(0), rt.clone(), gate);
        let (ctrl_tx, ctrl_rx) =
            shared_mailbox(ActorId::new(NodeId(1), ShardId(0), LocalId(0)), MailboxConfig::default());
        let core =
            ShardedCore::from_shards(NodeId(1), PanicPolicy::default(), alloc::vec![ctrl_tx]);
        {
            let sys = system.clone();
            rt.spawn_local(async move {
                sharded::run_shard_control_loop(sys, ctrl_rx).await;
            });
        }

        let listen_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_001);
        let cfg = ClusterCoreConfig::new(NodeId(1), listen_addr).with_node_epoch(NodeEpoch(42));
        let driver = NoopSimDriver {
            ticks_ns: AtomicU64::new(1_000_000),
        };

        sim.block_on(async move {
            // Verify FrameReader + OutboundLane + SeedDirectory + InMemoryRaftStateStorage in no_std.
            let mut encoded = Vec::new();
            encode_frame(
                &WireFrame::Ping {
                    seq: 7,
                    sent_ns: 99,
                },
                true,
                1024,
                &mut encoded,
            )
            .unwrap();
            let lane = OutboundLane::new(4);
            assert!(lane.push_data(alloc::vec![1u8]).is_ok());
            assert!(lane.push_control(alloc::vec![2u8]));
            let batch = lane.next_batch(4).await.unwrap();
            assert_eq!(batch, alloc::vec![alloc::vec![2u8], alloc::vec![1u8]]);

            let seeds = SeedDirectory::new(&[listen_addr]);
            assert_eq!(seeds.snapshot(), alloc::vec![listen_addr]);

            let storage = InMemoryRaftStateStorage::new();
            assert!(storage.load().await.unwrap().is_none());
            let persisted = RaftPersistentState {
                current_term: 3,
                voted_for: Some(NodeId(1)),
                snapshot: None,
                log: Vec::new(),
            };
            storage.persist(persisted.clone()).await.unwrap();
            assert_eq!(storage.load().await.unwrap().unwrap().current_term, 3);

            // Boot ClusterNodeCore completely in no_std over SimRuntime!
            let node = ClusterNodeCore::start(core.clone(), cfg, driver)
                .await
                .unwrap();
            assert_eq!(node.node_id(), NodeId(1));
            assert_eq!(node.listen_addr(), listen_addr);

            // Confirm ClusterPublisher was registered as a shard service.
            let has_pub = core
                .exec_on_shard(ShardId::LOCAL, |sys| {
                    sys.services()
                        .get::<ClusterPublisher<SimGatedRuntime, NoopSimDriver>>()
                        .is_some()
                })
                .await
                .unwrap();
            assert!(has_pub);

            // Exercise CRDT GCounter in no_std.
            let count = node.crdt_gcounter_inc("hits", 5).unwrap();
            assert_eq!(count, 5);
            assert_eq!(node.crdt_gcounter_get("hits"), 5);

            // Exercise cluster topic pub/sub delivering to a real actor in no_std.
            let received = Arc::new(crate::sync_loom::Mutex::new(Vec::<Vec<u8>>::new()));
            let recv_clone = Arc::clone(&received);
            let sub_actor = core
                .spawn_on_shard(ShardId::LOCAL, move || {
                    let recv = Arc::clone(&recv_clone);
                    FnActor::new(move |msg: Vec<u8>, _ctx: &mut FnContext<Vec<u8>>| {
                        recv.lock().push(msg);
                        Ok::<_, &'static str>(())
                    })
                })
                .await
                .unwrap();
            let topic = Topic::<Vec<u8>>::new("events");
            let sub = node
                .subscribe_cluster_topic(&topic, &sub_actor, RawBytesCodec)
                .unwrap();
            let delivered = node
                .publish_cluster_topic(&topic, alloc::vec![9u8, 8u8], &RawBytesCodec)
                .unwrap();
            assert_eq!(delivered, 1);
            rt.sleep(Duration::from_millis(1)).await;
            assert_eq!(*received.lock(), alloc::vec![alloc::vec![9u8, 8u8]]);
            assert!(node.unsubscribe_cluster_topic(sub));

            // Exercise Raft single-node topology startup with InMemoryRaftStateStorage.
            let raft = node
                .start_raft_topology(
                    crate::cluster::RaftClusterConfig::new(4, &[(NodeId(1), 1)])
                        .with_storage(Arc::new(InMemoryRaftStateStorage::new())),
                )
                .await
                .unwrap();
            assert_eq!(raft.num_tablets(), 4);

            // Exercise ClusterNodeConfig + SupportsTlsTransport / SupportsQuicTransport + DnsSeedDiscovery.
            #[derive(Clone, Debug, Default, PartialEq, Eq)]
            enum MockTransport {
                #[default]
                Tcp,
                Tls(u32),
                Quic(u16),
            }
            impl crate::cluster::SupportsTlsTransport<u32> for MockTransport {
                fn from_tls(tls: u32) -> Self {
                    Self::Tls(tls)
                }
            }
            impl crate::cluster::SupportsQuicTransport<u16> for MockTransport {
                fn from_quic(quic: u16) -> Self {
                    Self::Quic(quic)
                }
            }
            let (core_cfg, tr) = crate::cluster::ClusterNodeConfig::<MockTransport>::new(
                NodeId(7),
                listen_addr,
            )
            .with_cluster_id(99)
            .with_tls(443)
            .with_quic(8443)
            .with_zone("az-1")
            .with_label("role", "worker")
            .into_core_and_transport();
            assert_eq!(core_cfg.cluster_id, 99);
            assert_eq!(core_cfg.zone.as_deref(), Some("az-1"));
            assert_eq!(tr, MockTransport::Quic(8443));

            #[derive(Debug, Default)]
            struct MockDns;
            impl crate::cluster::AsyncDnsResolver for MockDns {
                fn lookup_host<'a>(
                    &'a self,
                    target: &'a str,
                ) -> crate::cluster::DnsLookupFuture<'a> {
                    Box::pin(async move {
                        if target == "seed.local:9000" {
                            Ok(alloc::vec![SocketAddr::new(
                                IpAddr::V4(Ipv4Addr::LOCALHOST),
                                9000
                            )])
                        } else {
                            Err(ClusterIoError::new(
                                ClusterIoErrorKind::NotFound,
                                "nxdomain",
                            ))
                        }
                    })
                }
            }
            let dns = crate::cluster::DnsSeedDiscovery::<MockDns>::new([
                "127.0.0.1:9001",
                "seed.local:9000",
                "bad.invalid:9002",
                "",
            ]);
            let resolved = crate::cluster::SeedDiscovery::discover(&dns).await.unwrap();
            assert_eq!(
                resolved,
                alloc::vec![
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000),
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
                ]
            );
            let fail_dns = crate::cluster::DnsSeedDiscovery::<MockDns>::new(["bad.invalid:9002"]);
            assert!(crate::cluster::SeedDiscovery::discover(&fail_dns).await.is_err());

            // Exercise ControlPlaneTopologyProvider live tablet drain/activation via SharedTopologyHandle.
            let initial_table = cluster_core::TabletTable::round_robin(
                2,
                &[(NodeId(1), 1)],
                RouteEpoch(1),
            );
            let handle = cluster_core::SharedTopologyHandle::new(1, initial_table);
            let cp_topo =
                node.start_control_plane_topology(handle.clone(), Duration::from_millis(5));
            assert_eq!(cp_topo.num_tablets(), 2);
            assert_eq!(cp_topo.owner(TabletId(0)).unwrap().node, NodeId(1));

            let cp_region = node
                .start_clustered_region_with_topology(
                    RegionId::from_name("cp-entities"),
                    cp_topo.clone(),
                    EntityConfig::default(),
                    HashPartitioner,
                    U64Codec,
                    PlainRemoteCodec(U64Codec),
                    |_sys| async { Ok::<(), ClusterError>(()) },
                    |_id: &u64, _st: &()| {
                        FnActor::new(|_msg: u64, _ctx: &mut FnContext<u64>| {
                            Ok::<_, core::convert::Infallible>(())
                        })
                    },
                )
                .await
                .unwrap();

            // Send to entity owned locally under gen 1.
            cp_region.tell(0u64, 123u64).await.unwrap();

            // Migrate all tablets to Node 2 in gen 2 -> watcher must drain Node 1's local tablets.
            let away_table = cluster_core::TabletTable::round_robin(
                2,
                &[(NodeId(2), 1)],
                RouteEpoch(2),
            );
            handle.publish(2, away_table);
            rt.sleep(Duration::from_millis(15)).await;
            assert_eq!(cp_topo.generation(), 2);
            assert_eq!(cp_topo.owner(TabletId(0)).unwrap().node, NodeId(2));

            // Move tablets back to Node 1 in gen 3 -> watcher must re-activate Node 1's local tablets.
            let back_table = cluster_core::TabletTable::round_robin(
                2,
                &[(NodeId(1), 1)],
                RouteEpoch(3),
            );
            handle.publish(3, back_table);
            rt.sleep(Duration::from_millis(15)).await;
            assert_eq!(cp_topo.generation(), 3);
            assert_eq!(cp_topo.owner(TabletId(0)).unwrap().node, NodeId(1));
            cp_region.tell(0u64, 456u64).await.unwrap();

            // Clean shutdown.
            node.shutdown().await;
            let _ = core.shutdown_shards(Some(Duration::from_secs(1))).await;
        });
    }
}
