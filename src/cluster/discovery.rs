//! Pluggable `#![no_std]` cluster seed discovery ([`SeedDiscovery`]), dynamic seed
//! directory, and built-in [`StaticSeedDiscovery`].

use alloc::{boxed::Box, collections::BTreeSet, vec::Vec};
use core::{fmt, future::Future, net::SocketAddr, pin::Pin, time::Duration};

use crate::{
    cluster::config::ClusterError,
    sync_loom::{Arc, RwLock},
};

/// Hard ceiling on total seed addresses retained in a node's seed directory
/// or returned by a single [`SeedDiscovery::discover`] poll.
pub const MAX_DISCOVERED_SEEDS: usize = 512;

/// Default periodic refresh interval for [`SeedDiscovery`] polling on Shard 0.
pub const DEFAULT_SEED_DISCOVERY_INTERVAL: Duration = Duration::from_secs(5);

/// Pluggable asynchronous seed discovery seam for SWIM membership and dynamic
/// cluster bootstrapping (DNS SRV/A/AAAA, Kubernetes headless services, Consul,
/// cloud instance metadata, or static lists).
///
/// Polled directly on Shard 0's local executor, so returned futures do not require `Send`.
pub trait SeedDiscovery: fmt::Debug + Send + Sync + 'static {
    /// Resolves the current set of candidate peer listening addresses.
    ///
    /// Returning `Err(_)` triggers stale-while-revalidate behavior: the node retains
    /// previously discovered seeds and retries on the next discovery interval.
    fn discover(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, ClusterError>> + '_>>;
}

/// Static in-memory [`SeedDiscovery`] returning a fixed deduplicated list of addresses.
#[derive(Clone, Debug)]
pub struct StaticSeedDiscovery {
    addrs: Vec<SocketAddr>,
}

impl StaticSeedDiscovery {
    /// Creates a [`StaticSeedDiscovery`] from an iterator of peer socket addresses.
    pub fn new(addrs: impl IntoIterator<Item = SocketAddr>) -> Self {
        let unique: BTreeSet<SocketAddr> = addrs.into_iter().take(MAX_DISCOVERED_SEEDS).collect();
        Self {
            addrs: unique.into_iter().collect(),
        }
    }

    /// Returns the configured static seed addresses.
    #[inline]
    pub fn addrs(&self) -> &[SocketAddr] {
        &self.addrs
    }
}

impl SeedDiscovery for StaticSeedDiscovery {
    fn discover(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SocketAddr>, ClusterError>> + '_>> {
        let addrs = self.addrs.clone();
        Box::pin(async move { Ok(addrs) })
    }
}

/// Resolves the effective advertised [`SocketAddr`] from an optional override and
/// the actual OS-bound listening address.
///
/// When `advertise` specifies port `0`, inherits the actual bound port from `bound`.
#[inline]
pub fn resolve_advertise_addr(advertise: Option<SocketAddr>, bound: SocketAddr) -> SocketAddr {
    match advertise {
        Some(adv) if adv.port() == 0 => SocketAddr::new(adv.ip(), bound.port()),
        Some(adv) => adv,
        None => bound,
    }
}

#[derive(Default)]
struct SeedDirectoryState {
    static_seeds: BTreeSet<SocketAddr>,
    discovered_seeds: BTreeSet<SocketAddr>,
}

/// Thread-safe bounded registry merging static/runtime seeds with periodically
/// refreshed [`SeedDiscovery`] results (stale-while-revalidate on discovery errors).
pub struct SeedDirectory {
    state: RwLock<SeedDirectoryState>,
}

impl fmt::Debug for SeedDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.state.read();
        f.debug_struct("SeedDirectory")
            .field("static_count", &guard.static_seeds.len())
            .field("discovered_count", &guard.discovered_seeds.len())
            .finish()
    }
}

impl SeedDirectory {
    /// Creates a bounded seed directory populated with `initial_seeds`.
    pub fn new(initial_seeds: &[SocketAddr]) -> Self {
        let mut static_seeds = BTreeSet::new();
        for &addr in initial_seeds {
            if static_seeds.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            static_seeds.insert(addr);
        }
        Self {
            state: RwLock::new(SeedDirectoryState {
                static_seeds,
                discovered_seeds: BTreeSet::new(),
            }),
        }
    }

    /// Inserts a static seed address if not already present and under [`MAX_DISCOVERED_SEEDS`].
    pub fn add_static(&self, addr: SocketAddr) -> bool {
        let mut guard = self.state.write();
        if guard.static_seeds.contains(&addr) || guard.static_seeds.len() >= MAX_DISCOVERED_SEEDS {
            return false;
        }
        guard.static_seeds.insert(addr)
    }

    /// Removes `addr` from both static and discovered seed sets.
    pub fn remove_static(&self, addr: SocketAddr) -> bool {
        let mut guard = self.state.write();
        let removed_static = guard.static_seeds.remove(&addr);
        let removed_disc = guard.discovered_seeds.remove(&addr);
        removed_static || removed_disc
    }

    /// Replaces the dynamically discovered seed set atomically.
    pub fn replace_discovered(&self, addrs: Vec<SocketAddr>) {
        let mut next = BTreeSet::new();
        for addr in addrs {
            if next.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            next.insert(addr);
        }
        let mut guard = self.state.write();
        guard.discovered_seeds = next;
    }

    /// Returns a merged, deduplicated snapshot of static and discovered seeds.
    pub fn snapshot(&self) -> Vec<SocketAddr> {
        let guard = self.state.read();
        let mut merged = BTreeSet::new();
        for &addr in &guard.static_seeds {
            if merged.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            merged.insert(addr);
        }
        for &addr in &guard.discovered_seeds {
            if merged.len() >= MAX_DISCOVERED_SEEDS {
                break;
            }
            merged.insert(addr);
        }
        merged.into_iter().collect()
    }
}

/// Shared pointer alias for an optional pluggable discovery provider.
pub type SharedSeedDiscovery = Arc<dyn SeedDiscovery>;

#[cfg(all(test, loom))]
mod loom_discovery_tests {
    use super::SeedDirectory;
    use alloc::vec;
    use core::net::{IpAddr, Ipv4Addr, SocketAddr};

    #[test]
    fn loom_seed_directory_concurrent_static_and_discovered_updates_never_lose_seeds() {
        loom::model(|| {
            let s1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001);
            let s2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9002);
            let d1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9010);
            let d2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9011);

            let dir = loom::sync::Arc::new(SeedDirectory::new(&[s1]));
            let dir_a = loom::sync::Arc::clone(&dir);
            let dir_b = loom::sync::Arc::clone(&dir);

            let t1 = loom::thread::spawn(move || {
                assert!(dir_a.add_static(s2));
                let snap = dir_a.snapshot();
                assert!(snap.contains(&s1));
                assert!(snap.contains(&s2));
            });

            let t2 = loom::thread::spawn(move || {
                dir_b.replace_discovered(vec![d1, d2]);
                dir_b.replace_discovered(vec![d2]);
            });

            t1.join().unwrap();
            t2.join().unwrap();

            let final_snap = dir.snapshot();
            assert_eq!(final_snap, vec![s1, s2, d2]);
            assert!(dir.remove_static(s2));
            assert_eq!(dir.snapshot(), vec![s1, d2]);
        });
    }
}
