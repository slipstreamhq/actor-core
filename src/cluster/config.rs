//! `#![no_std]` configuration, portable I/O error, cluster error, and metrics types.

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use core::{fmt, net::SocketAddr, time::Duration};

use cluster_core::{
    ClusterPolicy, ClusterProfile, DiscoveryError, EndpointRole, PeerCapabilities, PeerDescriptor,
    PolicyViolation, SharedPolicyHook, TransportCapabilities,
};

use crate::{
    cluster::discovery::{DEFAULT_SEED_DISCOVERY_INTERVAL, SeedDiscovery, SharedSeedDiscovery},
    id::NodeId,
    remote::{DEFAULT_REMOTE_MAX_FRAME_BYTES, DowningPolicy, NodeEpoch, SwimConfig},
    sync_loom::Arc,
};

/// Portable transport I/O error classification shared across `#![no_std]` bare-metal,
/// Linux `io_uring` Glommio, and Tokio cluster transports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ClusterIoErrorKind {
    /// Operation exceeded its deadline (`ETIMEDOUT`).
    TimedOut,
    /// Remote peer refused the connection (`ECONNREFUSED`).
    ConnectionRefused,
    /// Remote peer reset the connection (`ECONNRESET`).
    ConnectionReset,
    /// Connection was aborted locally or by the transport (`ECONNABORTED`).
    ConnectionAborted,
    /// Write attempted on a closed pipe/socket (`EPIPE`).
    BrokenPipe,
    /// Peer closed stream unexpectedly (`EOF`).
    UnexpectedEof,
    /// Non-blocking operation would block (`EAGAIN` / `EWOULDBLOCK`).
    WouldBlock,
    /// Write returned zero bytes before finishing (`WriteZero`).
    WriteZero,
    /// Requested resource/file/host was not found (`ENOENT`).
    NotFound,
    /// Invalid socket or protocol input (`EINVAL`).
    InvalidInput,
    /// Operation unsupported on this platform or mode.
    Unsupported,
    /// Any other I/O error.
    #[default]
    Other,
}

/// `#![no_std]` transport I/O error with lossless `std::io::Error` conversion under `feature = "std"`.
#[derive(Debug)]
pub struct ClusterIoError {
    kind: ClusterIoErrorKind,
    message: String,
    #[cfg(feature = "std")]
    std_inner: Option<std::io::Error>,
}

impl ClusterIoError {
    /// Constructs a new [`ClusterIoError`] with explicit kind and message.
    pub fn new(kind: ClusterIoErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            #[cfg(feature = "std")]
            std_inner: None,
        }
    }

    /// Constructs a [`ClusterIoErrorKind::TimedOut`] error.
    pub fn timed_out(message: impl Into<String>) -> Self {
        Self::new(ClusterIoErrorKind::TimedOut, message)
    }

    /// Constructs a [`ClusterIoErrorKind::Other`] error.
    pub fn other(message: impl Into<String>) -> Self {
        Self::new(ClusterIoErrorKind::Other, message)
    }

    /// Returns the portable [`ClusterIoErrorKind`] classification.
    #[inline]
    pub const fn kind(&self) -> ClusterIoErrorKind {
        self.kind
    }

    /// Returns the human-readable error message.
    #[inline]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Borrows the underlying `std::io::Error` if this error originated from `std::io`.
    #[cfg(feature = "std")]
    #[inline]
    pub fn as_std_io(&self) -> Option<&std::io::Error> {
        self.std_inner.as_ref()
    }

    /// Converts this error into a `std::io::Error`, preserving the original error when available.
    #[cfg(feature = "std")]
    pub fn into_std_io(self) -> std::io::Error {
        if let Some(err) = self.std_inner {
            return err;
        }
        std::io::Error::new(self.kind.to_std_io_kind(), self.message)
    }
}

impl fmt::Display for ClusterIoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(feature = "std")]
        if let Some(ref err) = self.std_inner {
            return fmt::Display::fmt(err, f);
        }
        f.write_str(&self.message)
    }
}

impl core::error::Error for ClusterIoError {
    #[cfg(feature = "std")]
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        self.std_inner
            .as_ref()
            .map(|e| e as &(dyn core::error::Error + 'static))
    }
}

#[cfg(feature = "std")]
impl ClusterIoErrorKind {
    /// Maps a [`std::io::ErrorKind`] to [`ClusterIoErrorKind`].
    pub const fn from_std_io_kind(kind: std::io::ErrorKind) -> Self {
        match kind {
            std::io::ErrorKind::TimedOut => Self::TimedOut,
            std::io::ErrorKind::ConnectionRefused => Self::ConnectionRefused,
            std::io::ErrorKind::ConnectionReset => Self::ConnectionReset,
            std::io::ErrorKind::ConnectionAborted => Self::ConnectionAborted,
            std::io::ErrorKind::BrokenPipe => Self::BrokenPipe,
            std::io::ErrorKind::UnexpectedEof => Self::UnexpectedEof,
            std::io::ErrorKind::WouldBlock => Self::WouldBlock,
            std::io::ErrorKind::WriteZero => Self::WriteZero,
            std::io::ErrorKind::NotFound => Self::NotFound,
            std::io::ErrorKind::InvalidInput => Self::InvalidInput,
            std::io::ErrorKind::Unsupported => Self::Unsupported,
            _ => Self::Other,
        }
    }

    /// Maps this kind back to [`std::io::ErrorKind`].
    pub const fn to_std_io_kind(self) -> std::io::ErrorKind {
        match self {
            Self::TimedOut => std::io::ErrorKind::TimedOut,
            Self::ConnectionRefused => std::io::ErrorKind::ConnectionRefused,
            Self::ConnectionReset => std::io::ErrorKind::ConnectionReset,
            Self::ConnectionAborted => std::io::ErrorKind::ConnectionAborted,
            Self::BrokenPipe => std::io::ErrorKind::BrokenPipe,
            Self::UnexpectedEof => std::io::ErrorKind::UnexpectedEof,
            Self::WouldBlock => std::io::ErrorKind::WouldBlock,
            Self::WriteZero => std::io::ErrorKind::WriteZero,
            Self::NotFound => std::io::ErrorKind::NotFound,
            Self::InvalidInput => std::io::ErrorKind::InvalidInput,
            Self::Unsupported => std::io::ErrorKind::Unsupported,
            Self::Other => std::io::ErrorKind::Other,
        }
    }
}

#[cfg(feature = "std")]
impl From<std::io::Error> for ClusterIoError {
    fn from(err: std::io::Error) -> Self {
        let kind = ClusterIoErrorKind::from_std_io_kind(err.kind());
        let message = alloc::format!("{err}");
        Self {
            kind,
            message,
            std_inner: Some(err),
        }
    }
}

#[cfg(feature = "std")]
impl From<ClusterIoError> for std::io::Error {
    fn from(err: ClusterIoError) -> Self {
        err.into_std_io()
    }
}

/// Cross-platform TCP keepalive settings applied to cluster sockets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TcpKeepalive {
    /// Idle duration before the first keepalive probe is sent.
    pub time: Option<Duration>,
    /// Interval between consecutive keepalive probes after the first.
    pub interval: Option<Duration>,
    /// Maximum number of unanswered keepalive probes (applied on platforms that support it).
    pub retries: Option<u32>,
}

impl TcpKeepalive {
    /// Creates an empty [`TcpKeepalive`] configuration.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            time: None,
            interval: None,
            retries: None,
        }
    }

    /// Sets the idle duration before the first keepalive probe.
    #[must_use]
    pub const fn with_time(mut self, time: Duration) -> Self {
        self.time = Some(time);
        self
    }

    /// Sets the interval between consecutive keepalive probes.
    #[must_use]
    pub const fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = Some(interval);
        self
    }

    /// Sets the keepalive retry count (applied on supported Unix platforms).
    #[must_use]
    pub const fn with_retries(mut self, retries: u32) -> Self {
        self.retries = Some(retries);
        self
    }
}

/// Errors returned while starting or operating a cluster node.
#[derive(Debug)]
pub enum ClusterError {
    /// Underlying OS, socket, or transport I/O failure.
    Io(ClusterIoError),
    /// Shard runtime, storage, or pool bootstrap error.
    Runtime(String),
    /// Internal shard executor channel closed during startup or dispatch.
    Closed,
    /// Invalid cluster or tablet configuration.
    InvalidConfig(String),
    /// Fail-closed Ops [`ClusterPolicy`] or [`cluster_core::PolicyHook`] rejection.
    Policy(PolicyViolation),
}

impl fmt::Display for ClusterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "cluster I/O error: {err}"),
            Self::Runtime(msg) => write!(f, "cluster runtime error: {msg}"),
            Self::Closed => f.write_str("cluster shard executor closed"),
            Self::InvalidConfig(msg) => write!(f, "invalid cluster config: {msg}"),
            Self::Policy(v) => write!(f, "cluster policy violation: {v}"),
        }
    }
}

impl core::error::Error for ClusterError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Policy(v) => Some(v),
            Self::Runtime(_) | Self::Closed | Self::InvalidConfig(_) => None,
        }
    }
}

impl From<PolicyViolation> for ClusterError {
    fn from(violation: PolicyViolation) -> Self {
        Self::Policy(violation)
    }
}

impl From<DiscoveryError> for ClusterError {
    fn from(err: DiscoveryError) -> Self {
        Self::InvalidConfig(alloc::format!("seed discovery error: {err}"))
    }
}

impl From<ClusterIoError> for ClusterError {
    fn from(err: ClusterIoError) -> Self {
        Self::Io(err)
    }
}

#[cfg(feature = "std")]
impl From<std::io::Error> for ClusterError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(ClusterIoError::from(err))
    }
}

/// Point-in-time health and traffic metrics for a cluster node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusterMetrics {
    /// Currently active inbound peer connections.
    pub active_inbound_connections: usize,
    /// Currently tracked outbound peer links across shards.
    pub outbound_links: usize,
    /// Total frames successfully encoded and queued onto peer links.
    pub frames_sent: u64,
    /// Total frames decoded from peer links.
    pub frames_received: u64,
    /// Total remote messages transparently redirected after a stale-epoch `NotOwner` hint.
    pub route_redirects: u64,
    /// Total inbound connections rejected due to handshake errors or connection cap.
    pub rejected_inbound_connections: u64,
    /// Number of remote peers currently tracked as permanently quarantined.
    pub quarantined_peers: usize,
    /// Number of active outbound remote death-watch subscriptions on this node.
    pub active_remote_watches: usize,
}

/// Generates a wall-clock-derived non-zero [`NodeEpoch`] on `std` targets.
#[cfg(feature = "std")]
pub fn default_node_epoch() -> NodeEpoch {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    NodeEpoch(nanos.max(1))
}

/// Runtime-agnostic configuration shared by [`crate::cluster::ClusterNodeCore`] across
/// Linux `io_uring` Glommio, Tokio, and bare-metal UEFI cluster drivers.
#[derive(Clone, Debug)]
pub struct ClusterCoreConfig {
    /// Logical cluster identifier checked during every `Hello` handshake.
    pub cluster_id: u64,
    /// Unique identifier of this node within the cluster.
    pub node_id: NodeId,
    /// Boot incarnation of this node (prevents stale session confusion across restarts).
    pub node_epoch: NodeEpoch,
    /// Socket address on which Shard 0 binds the node's single listener.
    pub listen_addr: SocketAddr,
    /// Optional routable address advertised to peers in SWIM gossip.
    pub advertise_addr: Option<SocketAddr>,
    /// Static initial peer directory mapping remote [`NodeId`]s to their listening [`SocketAddr`].
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Optional SWIM/gossip seed addresses dialed on startup to auto-discover peers.
    pub seeds: Vec<SocketAddr>,
    /// Optional pluggable [`SeedDiscovery`] provider polled periodically by Shard 0.
    pub seed_discovery: Option<SharedSeedDiscovery>,
    /// Refresh interval for polling [`Self::seed_discovery`] (default `5s`).
    pub seed_discovery_interval: Duration,
    /// SWIM gossip, Phi-accrual failure detector, and downing policy configuration.
    pub swim: SwimConfig,
    /// Explicitly enables the Shard 0 SWIM gossip driver even when `seeds` is empty.
    pub gossip_enabled: bool,
    /// Hard cap on simultaneous outbound remote death-watch subscriptions on this node.
    pub max_remote_watches: usize,
    /// Hard maximum frame body size in bytes (enforced before allocating body buffers).
    pub max_frame_bytes: usize,
    /// Initial per-connection data-lane frame credits advertised to peers (`>= 1`).
    pub initial_credits: u32,
    /// Maximum concurrent pending remote `ask` correlations tracked on this node.
    pub max_pending_replies: usize,
    /// Hard cap on simultaneous inbound connections accepted by this node.
    pub max_inbound_connections: usize,
    /// Per-connection bounded outbound data-lane queue capacity.
    pub outbound_queue_capacity: usize,
    /// Whether to append and verify Castagnoli CRC32C trailers on every wire frame.
    pub enable_crc32c: bool,
    /// Maximum duration allowed for an accepted or dialed socket to complete `Hello`/`HelloAck`.
    pub handshake_timeout: Duration,
    /// Timeout for dialing a remote peer socket.
    pub connect_timeout: Duration,
    /// Initial reconnect backoff after a failed dial or dropped peer connection.
    pub initial_reconnect_backoff: Duration,
    /// Maximum reconnect backoff cap.
    pub max_reconnect_backoff: Duration,
    /// Optional TCP keepalive probe configuration applied to all cluster sockets.
    pub tcp_keepalive: Option<TcpKeepalive>,
    /// Whether to enable `TCP_NODELAY` on cluster sockets (default `true`).
    pub tcp_nodelay: bool,
    /// Maximum number of transparent stale-route (`NotOwner`) redirect attempts per send.
    pub max_route_retries: u8,
    /// Optional declarative fail-closed Ops [`ClusterPolicy`] (transport encryption,
    /// mTLS, single-port mux, CIDR allowlist, IP family, durable WAL, placement).
    pub policy: Option<ClusterPolicy>,
    /// Optional custom Ops [`cluster_core::PolicyHook`] evaluated alongside [`Self::policy`].
    pub policy_hook: Option<SharedPolicyHook>,
    /// Optional availability zone / rack / failure-domain identifier advertised to peers.
    pub zone: Option<String>,
    /// Optional custom Ops metadata `(key, value)` labels advertised to peers.
    pub labels: Vec<(String, String)>,
}

impl ClusterCoreConfig {
    /// Creates a [`ClusterCoreConfig`] with production-safe defaults for `(node_id, listen_addr)`.
    pub fn new(node_id: NodeId, listen_addr: SocketAddr) -> Self {
        #[cfg(feature = "std")]
        let node_epoch = default_node_epoch();
        #[cfg(not(feature = "std"))]
        let node_epoch = NodeEpoch(1);

        Self {
            cluster_id: 1,
            node_id,
            node_epoch,
            listen_addr,
            advertise_addr: None,
            peers: BTreeMap::new(),
            seeds: Vec::new(),
            seed_discovery: None,
            seed_discovery_interval: DEFAULT_SEED_DISCOVERY_INTERVAL,
            swim: SwimConfig::default(),
            gossip_enabled: false,
            max_remote_watches: 65_536,
            max_frame_bytes: DEFAULT_REMOTE_MAX_FRAME_BYTES,
            initial_credits: 256,
            max_pending_replies: 65_536,
            max_inbound_connections: 1024,
            outbound_queue_capacity: 1024,
            enable_crc32c: true,
            handshake_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            initial_reconnect_backoff: Duration::from_millis(25),
            max_reconnect_backoff: Duration::from_secs(2),
            tcp_keepalive: Some(
                TcpKeepalive::new()
                    .with_time(Duration::from_secs(30))
                    .with_interval(Duration::from_secs(10))
                    .with_retries(3),
            ),
            tcp_nodelay: true,
            max_route_retries: 20,
            policy: None,
            policy_hook: None,
            zone: None,
            labels: Vec::new(),
        }
    }

    /// Sets the logical cluster identifier validated during `Hello` handshakes.
    #[must_use]
    pub const fn with_cluster_id(mut self, cluster_id: u64) -> Self {
        self.cluster_id = cluster_id;
        self
    }

    /// Overrides the node boot [`NodeEpoch`].
    #[must_use]
    pub const fn with_node_epoch(mut self, epoch: NodeEpoch) -> Self {
        self.node_epoch = epoch;
        self
    }

    /// Overrides the routable address advertised to peers in SWIM gossip.
    #[must_use]
    pub const fn with_advertise_addr(mut self, addr: SocketAddr) -> Self {
        self.advertise_addr = Some(addr);
        self
    }

    /// Registers an initial remote peer address in the node's peer directory.
    #[must_use]
    pub fn with_peer(mut self, peer: NodeId, addr: SocketAddr) -> Self {
        self.peers.insert(peer, addr);
        self
    }

    /// Adds a SWIM/gossip seed [`SocketAddr`] used for masterless peer discovery.
    #[must_use]
    pub fn with_seed(mut self, addr: SocketAddr) -> Self {
        if !self.seeds.contains(&addr) {
            self.seeds.push(addr);
        }
        self.gossip_enabled = true;
        self
    }

    /// Adds multiple SWIM/gossip seed addresses for masterless peer discovery.
    #[must_use]
    pub fn with_seeds<I>(mut self, seeds: I) -> Self
    where
        I: IntoIterator<Item = SocketAddr>,
    {
        for addr in seeds {
            if !self.seeds.contains(&addr) {
                self.seeds.push(addr);
            }
        }
        if !self.seeds.is_empty() {
            self.gossip_enabled = true;
        }
        self
    }

    /// Configures a pluggable asynchronous [`SeedDiscovery`] provider and enables gossip.
    #[must_use]
    pub fn with_seed_discovery(mut self, discovery: Arc<dyn SeedDiscovery>) -> Self {
        self.seed_discovery = Some(discovery);
        self.gossip_enabled = true;
        self
    }

    /// Sets the periodic refresh interval for [`Self::seed_discovery`] (clamped to `>= 50ms`).
    #[must_use]
    pub fn with_seed_discovery_interval(mut self, interval: Duration) -> Self {
        self.seed_discovery_interval = interval.max(Duration::from_millis(50));
        self
    }

    /// Configures SWIM gossip intervals, Phi-accrual parameters, and downing policy.
    #[must_use]
    pub const fn with_swim_config(mut self, swim: SwimConfig) -> Self {
        self.swim = swim;
        self.gossip_enabled = true;
        self
    }

    /// Overrides the quarantine [`DowningPolicy`] and enables gossip.
    #[must_use]
    pub const fn with_downing_policy(mut self, policy: DowningPolicy) -> Self {
        self.swim.downing_policy = policy;
        self.gossip_enabled = true;
        self
    }

    /// Explicitly enables or disables the Shard 0 SWIM gossip driver.
    #[must_use]
    pub const fn with_gossip(mut self, enabled: bool) -> Self {
        self.gossip_enabled = enabled;
        self
    }

    /// Sets the hard cap on simultaneous outbound remote death-watch subscriptions.
    #[must_use]
    pub fn with_max_remote_watches(mut self, max: usize) -> Self {
        self.max_remote_watches = max.max(1);
        self
    }

    /// Sets the per-connection hard cap on frame body bytes.
    #[must_use]
    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes.max(64);
        self
    }

    /// Sets the initial data-lane credit window advertised per link.
    #[must_use]
    pub fn with_initial_credits(mut self, credits: u32) -> Self {
        self.initial_credits = credits.max(1);
        self
    }

    /// Sets the hard cap on concurrent inbound connections.
    #[must_use]
    pub fn with_max_inbound_connections(mut self, max: usize) -> Self {
        self.max_inbound_connections = max.max(1);
        self
    }

    /// Enables or disables per-frame Castagnoli CRC32C trailers.
    #[must_use]
    pub const fn with_crc32c(mut self, enabled: bool) -> Self {
        self.enable_crc32c = enabled;
        self
    }

    /// Sets the handshake timeout for incoming and outgoing connections.
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Sets the connect timeout for outbound peer links.
    #[must_use]
    pub const fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the maximum number of transparent `NotOwner` redirect retries per send.
    #[must_use]
    pub const fn with_max_route_retries(mut self, retries: u8) -> Self {
        self.max_route_retries = retries;
        self
    }

    /// Configures a named Ops [`ClusterProfile`] preset evaluated fail-closed at boot
    /// and during peer admission.
    #[must_use]
    pub fn with_profile(mut self, profile: ClusterProfile) -> Self {
        self.policy = Some(ClusterPolicy::from_profile(profile));
        self
    }

    /// Configures an explicit declarative [`ClusterPolicy`] evaluated fail-closed.
    #[must_use]
    pub fn with_policy(mut self, policy: ClusterPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Attaches a custom Ops [`cluster_core::PolicyHook`] evaluated alongside [`Self::policy`].
    #[must_use]
    pub fn with_policy_hook(mut self, hook: SharedPolicyHook) -> Self {
        self.policy_hook = Some(hook);
        self
    }

    /// Sets the node's availability zone / failure-domain identifier.
    #[must_use]
    pub fn with_zone(mut self, zone: impl Into<String>) -> Self {
        let z = zone.into();
        if !z.is_empty() {
            self.zone = Some(z);
        }
        self
    }

    /// Attaches a custom Ops metadata label `(key, value)` advertised to peers.
    #[must_use]
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let k = key.into();
        let v = value.into();
        if !k.is_empty() {
            if let Some((_, existing)) = self.labels.iter_mut().find(|(ek, _)| *ek == k) {
                *existing = v;
            } else {
                self.labels.push((k, v));
            }
        }
        self
    }

    /// Validates `caps` fail-closed against [`Self::policy`] and [`Self::policy_hook`].
    ///
    /// Also enforces `security.require_crc32c` against [`Self::enable_crc32c`] and
    /// `transport.ip_family` against [`Self::listen_addr`].
    pub fn validate_transport(&self, caps: &TransportCapabilities) -> Result<(), ClusterError> {
        let hook = self.policy_hook.as_deref();
        if let Some(ref policy) = self.policy {
            policy.validate_transport(caps, hook)?;
            if policy.security.require_crc32c && !self.enable_crc32c {
                return Err(ClusterError::InvalidConfig(String::from(
                    "cluster policy requires CRC32C wire trailers (enable_crc32c = true)",
                )));
            }
            if !policy.transport.ip_family.allows(self.listen_addr.ip()) {
                return Err(ClusterError::Policy(PolicyViolation::PeerAddressRejected {
                    addr: self.listen_addr,
                }));
            }
        } else if let Some(h) = hook
            && let Err(reason) = h.validate_transport(caps)
        {
            return Err(ClusterError::Policy(PolicyViolation::CustomHookRejected {
                reason,
            }));
        }
        Ok(())
    }

    /// Validates Raft WAL durability fail-closed against [`Self::policy`].
    pub fn validate_raft_persistence(&self, is_durable: bool) -> Result<(), ClusterError> {
        if let Some(ref policy) = self.policy {
            policy.validate_raft_persistence(is_durable)?;
        }
        Ok(())
    }

    /// Evaluates whether inbound or outbound peer traffic with `addr` satisfies
    /// IP family, CIDR allowlist, and [`Self::policy_hook`] rules.
    pub fn admit_source_addr(&self, addr: SocketAddr) -> Result<(), ClusterError> {
        let hook = self.policy_hook.as_deref();
        if let Some(ref policy) = self.policy {
            policy.admit_source_addr(addr, hook)?;
        } else if let Some(h) = hook
            && let Err(reason) = h.admit_source_addr(addr)
        {
            return Err(ClusterError::Policy(PolicyViolation::CustomHookRejected {
                reason,
            }));
        }
        Ok(())
    }

    /// Builds a canonical [`PeerDescriptor`] advertising this node's shards, zone,
    /// labels, actor session endpoint, and transport capabilities.
    #[must_use]
    pub fn build_peer_descriptor(
        &self,
        num_shards: u16,
        caps: PeerCapabilities,
    ) -> PeerDescriptor {
        let port = self.advertise_addr.unwrap_or(self.listen_addr).port();
        let mut desc = PeerDescriptor::new(num_shards)
            .with_endpoint(EndpointRole::ActorSession, port)
            .with_capabilities(caps);
        if let Some(ref z) = self.zone {
            desc = desc.with_zone(z.clone());
        }
        for (k, v) in &self.labels {
            desc = desc.with_label(k.clone(), v.clone());
        }
        desc
    }
}

/// Supplies the production-safe default TCP keepalive profile (30s idle / 10s interval /
/// 3 retries) for [`ClusterNodeConfig::new`].
pub trait DefaultClusterKeepalive: Sized {
    /// Returns the default keepalive settings for cluster peer sockets.
    fn default_cluster_keepalive() -> Self;
}

impl DefaultClusterKeepalive for TcpKeepalive {
    fn default_cluster_keepalive() -> Self {
        Self::new()
            .with_time(Duration::from_secs(30))
            .with_interval(Duration::from_secs(10))
            .with_retries(3)
    }
}

/// Hook implemented by runtime transport enums that support TLS 1.3 / mTLS so
/// [`ClusterNodeConfig::with_tls`] works directly without extra trait imports.
pub trait SupportsTlsTransport<TlsCfg> {
    /// Constructs a TLS-enabled transport variant from `tls`.
    fn from_tls(tls: TlsCfg) -> Self;
}

/// Hook implemented by runtime transport enums that support QUIC so
/// [`ClusterNodeConfig::with_quic`] works directly without extra trait imports.
pub trait SupportsQuicTransport<QuicCfg> {
    /// Constructs a QUIC-enabled transport variant from `quic`.
    fn from_quic(quic: QuicCfg) -> Self;
}

/// Generic high-level cluster node configuration shared across Linux `io_uring` Glommio,
/// Tokio, and bare-metal UEFI adapters.
///
/// Parameterized by the runtime's wire transport selector `T` (e.g. `ClusterTransport`)
/// and optional runtime-native TCP keepalive type `K` (defaults to [`TcpKeepalive`]).
#[derive(Clone, Debug)]
pub struct ClusterNodeConfig<T, K = TcpKeepalive> {
    /// Logical cluster identifier checked during every `Hello` handshake.
    pub cluster_id: u64,
    /// Unique identifier of this node within the cluster.
    pub node_id: NodeId,
    /// Boot incarnation of this node (prevents stale session confusion across restarts).
    pub node_epoch: NodeEpoch,
    /// Socket address on which Shard 0 binds the node's single listener (`127.0.0.1:0` supported).
    pub listen_addr: SocketAddr,
    /// Optional routable address advertised to peers in SWIM gossip.
    pub advertise_addr: Option<SocketAddr>,
    /// Static initial peer directory mapping remote [`NodeId`]s to their listening [`SocketAddr`].
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Optional SWIM/gossip seed addresses dialed on startup to auto-discover peers.
    pub seeds: Vec<SocketAddr>,
    /// Optional pluggable [`SeedDiscovery`] provider polled periodically by Shard 0.
    pub seed_discovery: Option<SharedSeedDiscovery>,
    /// Refresh interval for polling [`Self::seed_discovery`] (default `5s`).
    pub seed_discovery_interval: Duration,
    /// SWIM gossip, Phi-accrual failure detector, and downing policy configuration.
    pub swim: SwimConfig,
    /// Explicitly enables the Shard 0 SWIM gossip driver even when `seeds` is empty.
    pub gossip_enabled: bool,
    /// Hard cap on simultaneous outbound remote death-watch subscriptions on this node.
    pub max_remote_watches: usize,
    /// Hard maximum frame body size in bytes (enforced before allocating body buffers).
    pub max_frame_bytes: usize,
    /// Initial per-connection data-lane frame credits advertised to peers (`>= 1`).
    pub initial_credits: u32,
    /// Maximum concurrent pending remote `ask` correlations tracked on this node.
    pub max_pending_replies: usize,
    /// Hard cap on simultaneous inbound connections accepted by this node.
    pub max_inbound_connections: usize,
    /// Per-connection bounded outbound data-lane queue capacity.
    pub outbound_queue_capacity: usize,
    /// Whether to append and verify Castagnoli CRC32C trailers on every wire frame.
    pub enable_crc32c: bool,
    /// Maximum duration allowed for an accepted or dialed socket to complete `Hello`/`HelloAck`.
    pub handshake_timeout: Duration,
    /// Timeout for dialing a remote peer socket.
    pub connect_timeout: Duration,
    /// Initial reconnect backoff after a failed dial or dropped peer connection.
    pub initial_reconnect_backoff: Duration,
    /// Maximum reconnect backoff cap.
    pub max_reconnect_backoff: Duration,
    /// Optional TCP keepalive probe configuration applied to all cluster sockets.
    pub tcp_keepalive: Option<K>,
    /// Whether to enable `TCP_NODELAY` on cluster sockets (default `true`).
    pub tcp_nodelay: bool,
    /// Maximum number of transparent stale-route (`NotOwner`) redirect attempts per send.
    pub max_route_retries: u8,
    /// Peer-to-peer wire transport selector (`Tcp`, `Tls`, `Quic`, etc.).
    pub transport: T,
    /// Optional fail-closed Ops [`ClusterPolicy`] (transport encryption, mTLS, CIDR, IP family).
    pub policy: Option<ClusterPolicy>,
    /// Optional custom Ops [`cluster_core::PolicyHook`] evaluated alongside [`Self::policy`].
    pub policy_hook: Option<SharedPolicyHook>,
    /// Optional availability zone / failure-domain identifier advertised to peers.
    pub zone: Option<String>,
    /// Optional custom Ops metadata `(key, value)` labels advertised to peers.
    pub labels: Vec<(String, String)>,
}

impl<T: Default, K: DefaultClusterKeepalive> ClusterNodeConfig<T, K> {
    /// Creates a [`ClusterNodeConfig`] with production-safe defaults for `(node_id, listen_addr)`.
    pub fn new(node_id: NodeId, listen_addr: SocketAddr) -> Self {
        #[cfg(feature = "std")]
        let node_epoch = default_node_epoch();
        #[cfg(not(feature = "std"))]
        let node_epoch = NodeEpoch(1);

        Self {
            cluster_id: 1,
            node_id,
            node_epoch,
            listen_addr,
            advertise_addr: None,
            peers: BTreeMap::new(),
            seeds: Vec::new(),
            seed_discovery: None,
            seed_discovery_interval: DEFAULT_SEED_DISCOVERY_INTERVAL,
            swim: SwimConfig::default(),
            gossip_enabled: false,
            max_remote_watches: 65_536,
            max_frame_bytes: DEFAULT_REMOTE_MAX_FRAME_BYTES,
            initial_credits: 256,
            max_pending_replies: 65_536,
            max_inbound_connections: 1024,
            outbound_queue_capacity: 1024,
            enable_crc32c: true,
            handshake_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            initial_reconnect_backoff: Duration::from_millis(25),
            max_reconnect_backoff: Duration::from_secs(2),
            tcp_keepalive: Some(K::default_cluster_keepalive()),
            tcp_nodelay: true,
            max_route_retries: 20,
            transport: T::default(),
            policy: None,
            policy_hook: None,
            zone: None,
            labels: Vec::new(),
        }
    }
}

impl<T> ClusterNodeConfig<T, TcpKeepalive> {
    /// Splits this configuration into [`ClusterCoreConfig`] plus the runtime transport `T`.
    pub fn into_core_and_transport(self) -> (ClusterCoreConfig, T) {
        let (core, transport, _keepalive) = self.into_core_and_transport_with(|k| *k);
        (core, transport)
    }
}

impl<T, K> ClusterNodeConfig<T, K> {
    /// Splits this configuration into [`ClusterCoreConfig`], the runtime transport `T`,
    /// and the runtime-native `Option<K>` keepalive configuration.
    pub fn into_core_and_transport_with<F>(
        self,
        map_keepalive: F,
    ) -> (ClusterCoreConfig, T, Option<K>)
    where
        F: FnOnce(&K) -> TcpKeepalive,
    {
        let keepalive = self.tcp_keepalive;
        let core_keepalive = keepalive.as_ref().map(map_keepalive);
        let transport = self.transport;
        let core = ClusterCoreConfig {
            cluster_id: self.cluster_id,
            node_id: self.node_id,
            node_epoch: self.node_epoch,
            listen_addr: self.listen_addr,
            advertise_addr: self.advertise_addr,
            peers: self.peers,
            seeds: self.seeds,
            seed_discovery: self.seed_discovery,
            seed_discovery_interval: self.seed_discovery_interval,
            swim: self.swim,
            gossip_enabled: self.gossip_enabled,
            max_remote_watches: self.max_remote_watches,
            max_frame_bytes: self.max_frame_bytes,
            initial_credits: self.initial_credits,
            max_pending_replies: self.max_pending_replies,
            max_inbound_connections: self.max_inbound_connections,
            outbound_queue_capacity: self.outbound_queue_capacity,
            enable_crc32c: self.enable_crc32c,
            handshake_timeout: self.handshake_timeout,
            connect_timeout: self.connect_timeout,
            initial_reconnect_backoff: self.initial_reconnect_backoff,
            max_reconnect_backoff: self.max_reconnect_backoff,
            tcp_keepalive: core_keepalive,
            tcp_nodelay: self.tcp_nodelay,
            max_route_retries: self.max_route_retries,
            policy: self.policy,
            policy_hook: self.policy_hook,
            zone: self.zone,
            labels: self.labels,
        };
        (core, transport, keepalive)
    }

    /// Configures the peer-to-peer wire transport `T`.
    #[must_use]
    pub fn with_transport(mut self, transport: T) -> Self {
        self.transport = transport;
        self
    }

    /// Enables TLS 1.3 / mTLS encryption for all cluster peer links and SWIM probes.
    #[must_use]
    pub fn with_tls<TlsCfg>(mut self, tls: TlsCfg) -> Self
    where
        T: SupportsTlsTransport<TlsCfg>,
    {
        self.transport = T::from_tls(tls);
        self
    }

    /// Enables QUIC (RFC 9000 + TLS 1.3 / mTLS) with multi-stream Control/Data isolation.
    #[must_use]
    pub fn with_quic<QuicCfg>(mut self, quic: QuicCfg) -> Self
    where
        T: SupportsQuicTransport<QuicCfg>,
    {
        self.transport = T::from_quic(quic);
        self
    }

    /// Sets the logical cluster identifier validated during `Hello` handshakes.
    #[must_use]
    pub const fn with_cluster_id(mut self, cluster_id: u64) -> Self {
        self.cluster_id = cluster_id;
        self
    }

    /// Overrides the node boot [`NodeEpoch`] (useful in deterministic tests).
    #[must_use]
    pub const fn with_node_epoch(mut self, epoch: NodeEpoch) -> Self {
        self.node_epoch = epoch;
        self
    }

    /// Overrides the routable address advertised to peers in SWIM gossip.
    #[must_use]
    pub const fn with_advertise_addr(mut self, addr: SocketAddr) -> Self {
        self.advertise_addr = Some(addr);
        self
    }

    /// Registers an initial remote peer address in the node's peer directory.
    #[must_use]
    pub fn with_peer(mut self, peer: NodeId, addr: SocketAddr) -> Self {
        self.peers.insert(peer, addr);
        self
    }

    /// Adds a SWIM/gossip seed [`SocketAddr`] used for masterless peer discovery.
    #[must_use]
    pub fn with_seed(mut self, addr: SocketAddr) -> Self {
        if !self.seeds.contains(&addr) {
            self.seeds.push(addr);
        }
        self.gossip_enabled = true;
        self
    }

    /// Adds multiple SWIM/gossip seed addresses for masterless peer discovery.
    #[must_use]
    pub fn with_seeds<I>(mut self, seeds: I) -> Self
    where
        I: IntoIterator<Item = SocketAddr>,
    {
        for addr in seeds {
            if !self.seeds.contains(&addr) {
                self.seeds.push(addr);
            }
        }
        if !self.seeds.is_empty() {
            self.gossip_enabled = true;
        }
        self
    }

    /// Configures a pluggable asynchronous [`SeedDiscovery`] provider.
    #[must_use]
    pub fn with_seed_discovery(mut self, discovery: Arc<dyn SeedDiscovery>) -> Self {
        self.seed_discovery = Some(discovery);
        self.gossip_enabled = true;
        self
    }

    /// Sets the periodic refresh interval for [`Self::seed_discovery`] (clamped to `>= 50ms`).
    #[must_use]
    pub fn with_seed_discovery_interval(mut self, interval: Duration) -> Self {
        self.seed_discovery_interval = interval.max(Duration::from_millis(50));
        self
    }

    /// Configures SWIM gossip intervals, Phi-accrual parameters, and downing policy.
    #[must_use]
    pub const fn with_swim_config(mut self, swim: SwimConfig) -> Self {
        self.swim = swim;
        self.gossip_enabled = true;
        self
    }

    /// Overrides the quarantine [`DowningPolicy`] and enables the Shard 0 gossip driver.
    #[must_use]
    pub const fn with_downing_policy(mut self, policy: DowningPolicy) -> Self {
        self.swim.downing_policy = policy;
        self.gossip_enabled = true;
        self
    }

    /// Explicitly enables or disables the Shard 0 SWIM gossip driver.
    #[must_use]
    pub const fn with_gossip(mut self, enabled: bool) -> Self {
        self.gossip_enabled = enabled;
        self
    }

    /// Sets the hard cap on simultaneous outbound remote death-watch subscriptions.
    #[must_use]
    pub fn with_max_remote_watches(mut self, max: usize) -> Self {
        self.max_remote_watches = max.max(1);
        self
    }

    /// Sets the per-connection hard cap on frame body bytes.
    #[must_use]
    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes.max(64);
        self
    }

    /// Sets the initial data-lane credit window advertised per link.
    #[must_use]
    pub fn with_initial_credits(mut self, credits: u32) -> Self {
        self.initial_credits = credits.max(1);
        self
    }

    /// Sets the hard cap on concurrent inbound connections.
    #[must_use]
    pub fn with_max_inbound_connections(mut self, max: usize) -> Self {
        self.max_inbound_connections = max.max(1);
        self
    }

    /// Enables or disables per-frame Castagnoli CRC32C trailers.
    #[must_use]
    pub const fn with_crc32c(mut self, enabled: bool) -> Self {
        self.enable_crc32c = enabled;
        self
    }

    /// Sets the handshake timeout for incoming and outgoing connections.
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Sets the connect timeout for outbound peer links.
    #[must_use]
    pub const fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the maximum number of transparent `NotOwner` redirect retries per send.
    #[must_use]
    pub const fn with_max_route_retries(mut self, retries: u8) -> Self {
        self.max_route_retries = retries;
        self
    }

    /// Configures a named fail-closed Ops [`ClusterProfile`] preset.
    #[must_use]
    pub fn with_profile(mut self, profile: ClusterProfile) -> Self {
        self.policy = Some(ClusterPolicy::from_profile(profile));
        self
    }

    /// Configures an explicit declarative fail-closed [`ClusterPolicy`].
    #[must_use]
    pub fn with_policy(mut self, policy: ClusterPolicy) -> Self {
        self.policy = Some(policy);
        self
    }

    /// Attaches a custom Ops [`cluster_core::PolicyHook`].
    #[must_use]
    pub fn with_policy_hook(mut self, hook: SharedPolicyHook) -> Self {
        self.policy_hook = Some(hook);
        self
    }

    /// Sets the node's availability zone / failure-domain identifier.
    #[must_use]
    pub fn with_zone(mut self, zone: impl Into<String>) -> Self {
        let z = zone.into();
        if !z.is_empty() {
            self.zone = Some(z);
        }
        self
    }

    /// Attaches a custom Ops metadata label `(key, value)`.
    #[must_use]
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let k = key.into();
        let v = value.into();
        if !k.is_empty() {
            if let Some((_, existing)) = self.labels.iter_mut().find(|(ek, _)| *ek == k) {
                *existing = v;
            } else {
                self.labels.push((k, v));
            }
        }
        self
    }
}
