//! `#![no_std]` runtime-agnostic peer-to-peer cluster orchestration (feature `cluster`).
//!
//! Unifies SWIM gossip & failure detection, symmetric Raft topology & autonomous SBR,
//! virtual-tablet sharding, Raft-fenced Cluster Singletons, AP Delta-State CRDTs,
//! direct remote actors/watch/link, cluster `Receptionist` / `ClusterGroupRouter`,
//! cluster `EventBus`, and composable [`cluster_core`] Ops policies and multi-transport
//! control-plane seams across Linux `io_uring` Glommio, Tokio, and bare-metal UEFI runtimes.

pub mod config;
pub mod crdt;
pub mod direct;
pub mod discovery;
pub mod driver;
pub mod framing;
pub mod gossip;
pub mod node;
pub mod raft;
pub mod singleton;
pub mod transport;

pub use cluster_core;
pub use cluster_core::{
    AdminPolicy, ClusterBootConfig, ClusterControlPlane, ClusterPolicy, ClusterProfile,
    ControlAction, ControlChannel, ControlEnvelope, ControlPlaneDriver, ControlTransport,
    DataForwardTransport, EndpointRole, HandoffArtifact, HandoffPolicy, HandoffSource,
    HandoffStrategy, InboundControl, IpCidr, IpFamilyPolicy, MuxDecodeError, MuxFrame,
    MuxFrameDecoder, MuxOutboundQueue, PeerCapabilities, PeerDescriptor, PlacementPolicy,
    PolicyHook, PolicyViolation, SbrPolicy, SecurityPolicy, SharedPolicyHook, SharedTopologyHandle,
    TabletLifecycleAction, TopologyMode, TopologyPolicy, TopologyRaftSm, TransportCapabilities,
    TransportError, TransportPolicy,
};

pub use self::{
    config::{
        ClusterCoreConfig, ClusterError, ClusterIoError, ClusterIoErrorKind, ClusterMetrics,
        ClusterNodeConfig, DefaultClusterKeepalive, SupportsQuicTransport, SupportsTlsTransport,
        TcpKeepalive,
    },
    crdt::MAX_CRDT_KEYS_PER_NODE,
    direct::{ClusterGroupRouter, RemoteLinkHandle},
    discovery::{
        AsyncDnsResolver, DEFAULT_SEED_DISCOVERY_INTERVAL, DnsLookupFuture, DnsSeedDiscovery,
        MAX_DISCOVERED_SEEDS, SeedDirectory, SeedDiscovery, SharedSeedDiscovery,
        StaticSeedDiscovery, resolve_advertise_addr,
    },
    driver::{
        ClusterDriver, DialFuture, InMemoryRaftStateStorage, NoopRaftStateStorage, RaftStateStorage,
    },
    framing::{
        AsyncFrameRead, AsyncFrameWrite, FrameReader, RemoteIoError, ShutdownSignal,
        ShutdownWaitFuture, race_shutdown, race_shutdown_timeout_on, write_encoded_batch,
        write_single_frame, write_single_frame_timeout_ambient, write_single_frame_timeout_on,
    },
    node::{
        ClusterNodeCore, ClusterObserverHandle, ClusterPublisher, ClusteredShardRegion,
        NoopTabletStateTransfer, RemoteShardTransport, StaticTopologyProvider, TabletExportFuture,
        TabletImportFuture, TabletStateTransfer,
    },
    raft::{
        BootstrapConfig, ControlPlaneTopologyProvider, GossipRingTopologyProvider,
        RaftClusterConfig, RaftTopologyProvider,
    },
    singleton::{
        ClusterSingleton, ClusterSingletonConfig, FixedTabletPartitioner, singleton_tablet_id,
    },
    transport::{
        InboundConnGuard, InboundHelloOutcome, InboundSessionGuard, MAX_CONCURRENT_REJECT_WRITERS,
        MAX_WRITE_BATCH_FRAMES, NodeTransportContext, OutboundLane, OutboundSessionRef,
        REJECT_WRITE_MAX_TIMEOUT, SessionDispatchCtx, TransportStats, dispatch_session_frame,
        make_connection_limit_ack, perform_inbound_hello_handshake, push_control_frame,
        record_bound_listen_addr, run_connection_session, wire_max_frame_u32,
    },
};

#[cfg(feature = "std")]
pub use self::{config::default_node_epoch, node::LocalWalTabletTransfer};
