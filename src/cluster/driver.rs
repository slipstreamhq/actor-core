//! Narrow runtime transport & Raft state persistence traits bridging `#![no_std]`
//! cluster orchestration in `actor-core` to Linux `io_uring` Glommio, Tokio, bare-metal
//! UEFI NICs, and deterministic simulation harnesses.

use alloc::boxed::Box;
use core::{fmt, future::Future, net::SocketAddr, pin::Pin, time::Duration};

use crate::{
    cluster::{
        config::{ClusterError, ClusterIoError},
        framing::{AsyncFrameRead, AsyncFrameWrite, FrameReader, ShutdownSignal},
        transport::{NodeTransportContext, OutboundLane, OutboundSessionRef},
    },
    remote::RaftPersistentState,
    runtime::{GatedActorRuntime, Instant},
    sync_loom::{Arc, Mutex},
};

/// Future returned by [`ClusterDriver::dial`].
pub type DialFuture<'a, S> =
    Pin<Box<dyn Future<Output = Option<Result<S, ClusterIoError>>> + 'a>>;

/// Narrow transport driver seam implemented once per host runtime (`GlommioClusterDriver`,
/// `TokioClusterDriver`, bare-metal UEFI driver, or in-memory simulation driver).
///
/// All protocol state machines (SWIM, Raft, CRDTs, direct remote actors, remote death-watch,
/// remote links, credit flow control, and virtual-tablet sharding) live inside `actor-core`
/// and drive I/O exclusively through these four methods.
pub trait ClusterDriver<R: GatedActorRuntime>: fmt::Debug + Send + Sync + Sized + 'static {
    /// Transport stream returned by [`Self::dial`] for outbound peer links, SWIM seed probes,
    /// and Raft leader discovery probes.
    type DialStream: AsyncFrameRead + AsyncFrameWrite + 'static;

    /// Returns a monotonic timestamp used for uptime, SWIM probes, and Raft deadlines.
    fn now(&self) -> Instant;

    /// Dials a peer at `addr` (TCP, TLS 1.3 / mTLS, QUIC, or simulation pipe) while racing
    /// `ctx.shutdown` and optional per-link cancellation `link_stop`.
    ///
    /// Returns `None` if shutdown or `link_stop` fired before dialing completed.
    fn dial<'a>(
        &'a self,
        addr: SocketAddr,
        timeout: Duration,
        ctx: &'a Arc<NodeTransportContext<R, Self>>,
        runtime: &'a R,
        link_stop: Option<&'a ShutdownSignal>,
    ) -> DialFuture<'a, Self::DialStream>;

    /// Runs the full-duplex frame session for an already-handshaken outbound [`Self::DialStream`].
    ///
    /// Stream-oriented TCP/TLS drivers simply split `stream` into `(read_half, write_half)` and
    /// delegate directly to [`crate::cluster::transport::run_connection_session`]. Multi-stream
    /// transports (such as QUIC) open their secondary data stream and dispatch frames through
    /// [`crate::cluster::transport::SessionDispatchCtx`] +
    /// [`crate::cluster::transport::dispatch_session_frame`].
    #[allow(clippy::too_many_arguments)]
    fn run_dialed_session(
        &self,
        stream: Self::DialStream,
        reader: FrameReader,
        lane: OutboundLane,
        conn_stop: ShutdownSignal,
        effective_max_frame: usize,
        outbound_state: OutboundSessionRef,
        ctx: Arc<NodeTransportContext<R, Self>>,
        runtime: R,
    ) -> Pin<Box<dyn Future<Output = ()>>>;

    /// Binds the node's single inbound listener on Shard 0, records its bound address via
    /// [`crate::cluster::transport::record_bound_listen_addr`], spawns the accept loop, and
    /// returns the actual bound listening [`SocketAddr`].
    fn start_inbound_listener(
        &self,
        ctx: Arc<NodeTransportContext<R, Self>>,
    ) -> Pin<Box<dyn Future<Output = Result<SocketAddr, ClusterError>>>>;
}

/// Pluggable durable storage seam for symmetric Raft topology persistent state (`current_term`,
/// `voted_for`, log entries, and compacted snapshots).
///
/// Disk-backed adapters implement atomic write-temp + `fsync` + rename + dir-sync; bare-metal
/// and `#![no_std]` targets can back this with NVMe/S3 or [`InMemoryRaftStateStorage`].
pub trait RaftStateStorage: fmt::Debug + Send + Sync + 'static {
    /// Loads the latest persisted [`RaftPersistentState`], returning `Ok(None)` on fresh boot.
    fn load(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RaftPersistentState>, ClusterError>> + '_>>;

    /// Atomically and durably persists `state` before Raft acknowledges votes or log appends.
    fn persist(
        &self,
        state: RaftPersistentState,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + '_>>;
}

/// In-memory [`RaftStateStorage`] useful for `#![no_std]` tests and ephemeral nodes.
#[derive(Default)]
pub struct InMemoryRaftStateStorage {
    state: Mutex<Option<RaftPersistentState>>,
}

impl fmt::Debug for InMemoryRaftStateStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let has_state = self.state.lock().is_some();
        f.debug_struct("InMemoryRaftStateStorage")
            .field("has_state", &has_state)
            .finish()
    }
}

impl InMemoryRaftStateStorage {
    /// Creates an empty in-memory Raft state store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a cloned snapshot of the currently stored [`RaftPersistentState`].
    pub fn snapshot(&self) -> Option<RaftPersistentState> {
        self.state.lock().clone()
    }
}

impl RaftStateStorage for InMemoryRaftStateStorage {
    fn load(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RaftPersistentState>, ClusterError>> + '_>> {
        let out = self.state.lock().clone();
        Box::pin(async move { Ok(out) })
    }

    fn persist(
        &self,
        state: RaftPersistentState,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + '_>> {
        *self.state.lock() = Some(state);
        Box::pin(async { Ok(()) })
    }
}

/// Ephemeral no-op [`RaftStateStorage`] (matches `state_dir: None` behavior).
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopRaftStateStorage;

impl RaftStateStorage for NoopRaftStateStorage {
    fn load(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RaftPersistentState>, ClusterError>> + '_>> {
        Box::pin(async { Ok(None) })
    }

    fn persist(
        &self,
        _state: RaftPersistentState,
    ) -> Pin<Box<dyn Future<Output = Result<(), ClusterError>> + '_>> {
        Box::pin(async { Ok(()) })
    }
}
