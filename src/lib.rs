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
pub mod crdt;
pub mod error;
pub mod fsm;
pub mod heir;
pub mod id;
#[cfg(kani)]
mod kani_proofs;
pub mod lambda;
pub mod mailbox;
pub mod observer;
#[cfg(feature = "std")]
pub mod panic;
pub mod persistence;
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
pub mod stream_shared;
pub mod supervision;
pub mod supervisor;
mod sync_loom;
pub mod testkit;
pub mod timer;
pub mod trace;
pub mod wal_format;
#[cfg(feature = "stream")]
pub mod window;

pub use crate::{
    actor::{Actor, ActorContext, LinkHandle, ShardServices, Signal, SignalSender},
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
    runtime::{ActorRuntime, Instant, RuntimeHandle, timeout},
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
        WindowBounds, WindowConfig, WindowedOutput,
    },
};

#[cfg(feature = "std")]
pub use crate::{
    panic::StdPanicBoundary,
    trace::{TraceScopeGuard, enter_trace_context, with_trace_context},
};

#[cfg(feature = "stream")]
pub use crate::stream_shared::{
    SharedCancelHandle, SharedKillSwitch, SharedQueueOfferFuture, SharedQueueProducer,
    SharedSourceQueue, shared_source_queue,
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
}
