#![cfg(all(feature = "cluster", feature = "std"))]

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use actor_core::{
    NodeId, ShardId,
    cluster::{
        ClusterBootConfig, ClusterControlPlane, ClusterCoreConfig, ClusterError, ClusterPolicy,
        ClusterProfile, ControlPlaneTopologyProvider, EndpointRole, IpCidr, IpFamilyPolicy,
        PeerCapabilities, PolicyHook, PolicyViolation, SbrPolicy, SharedTopologyHandle,
        TransportCapabilities, cluster_core,
    },
    crdt::{
        CrdtData, GCounter, LWWMap, LWWRegister, ORSet, PNCounter, decode_crdt_data,
        encode_crdt_data,
    },
    remote::{NodeEpoch, RouteEpoch, TabletId, TabletOwner, TopologyProvider},
};

#[derive(Debug)]
struct DenyPortHook(u16);

impl PolicyHook for DenyPortHook {
    fn admit_source_addr(&self, addr: SocketAddr) -> Result<(), String> {
        if addr.port() == self.0 {
            Err(format!("port {} blocked by ops hook", self.0))
        } else {
            Ok(())
        }
    }
}

#[test]
fn canonical_ids_and_sbr_policy_are_identical_to_cluster_core() {
    let n: NodeId = cluster_core::NodeId(7);
    let s: ShardId = cluster_core::ShardId(3);
    let e: NodeEpoch = cluster_core::NodeEpoch(42);
    let t: TabletId = cluster_core::TabletId::from_shard(s);
    let r: RouteEpoch = cluster_core::RouteEpoch(9);
    assert_eq!(n.as_u32(), 7);
    assert_eq!(s.as_u16(), 3);
    assert_eq!(e.as_u64(), 42);
    assert_eq!(t.as_u32(), 3);
    assert_eq!(r.as_u64(), 9);

    let sbr: SbrPolicy = cluster_core::SbrPolicy::StaticQuorum {
        min_quorum: 2,
        stable_after: Duration::from_secs(3),
        auto_rebalance: true,
    };
    assert!(matches!(sbr, SbrPolicy::StaticQuorum { min_quorum: 2, .. }));
}

#[test]
fn crdt_wire_codec_round_trips_all_variants_over_canonical_node_id() {
    let n1 = NodeId(1);
    let n2 = NodeId(2);

    let mut gc = GCounter::new();
    gc.increment(n1, 10);
    gc.increment(n2, 25);

    let mut pn = PNCounter::new();
    pn.increment(n1, 50);
    pn.decrement(n2, 12);

    let mut reg = LWWRegister::new();
    reg.set_at(n2, 99, b"hello".to_vec());

    let mut set = ORSet::new();
    set.add(n1, b"alpha".to_vec());
    set.add(n2, b"beta".to_vec());
    set.remove(&b"alpha".to_vec());

    let mut map = LWWMap::new();
    map.put_at(n1, 5, b"k1".to_vec(), b"v1".to_vec());
    map.put_at(n2, 6, b"k2".to_vec(), b"v2".to_vec());
    map.remove(n2, b"k2".to_vec());

    for data in [
        CrdtData::GCounter(gc),
        CrdtData::PNCounter(pn),
        CrdtData::LWWRegister(reg),
        CrdtData::ORSet(set),
        CrdtData::LWWMap(map),
    ] {
        let mut buf = Vec::new();
        encode_crdt_data(&data, &mut buf).expect("encode");
        let decoded = decode_crdt_data(&buf).expect("decode");
        assert_eq!(decoded, data);
    }
}

#[test]
fn cluster_core_config_ops_policy_enforces_fail_closed_rules() {
    let listen_v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9100);
    let cfg = ClusterCoreConfig::new(NodeId(1), listen_v4)
        .with_profile(ClusterProfile::ZeroTrustMtls)
        .with_zone("eu-north-1a")
        .with_label("env", "prod");

    // Reject UDP, plaintext TCP, and server-only TLS.
    assert!(matches!(
        cfg.validate_transport(&TransportCapabilities::udp("udp")),
        Err(ClusterError::Policy(PolicyViolation::UdpDisallowedByPolicy { .. }))
    ));
    assert!(matches!(
        cfg.validate_transport(&TransportCapabilities::tcp_mux("tcp")),
        Err(ClusterError::Policy(
            PolicyViolation::UnencryptedTransportRejected { .. }
        ))
    ));
    let mut tls_no_mtls = TransportCapabilities::mtls_mux("tls-only");
    tls_no_mtls.mutual_tls = false;
    assert!(matches!(
        cfg.validate_transport(&tls_no_mtls),
        Err(ClusterError::Policy(PolicyViolation::MutualTlsRequired { .. }))
    ));

    // Accept mTLS single-port mux.
    assert!(
        cfg.validate_transport(&TransportCapabilities::mtls_mux("mtls"))
            .is_ok()
    );

    // Reject disabled CRC32C when required by policy.
    let no_crc = cfg.clone().with_crc32c(false);
    assert!(matches!(
        no_crc.validate_transport(&TransportCapabilities::mtls_mux("mtls")),
        Err(ClusterError::InvalidConfig(_))
    ));

    // CIDR allowlist + IP family + custom hook + durable WAL requirement.
    let mut strict = ClusterPolicy::from_profile(ClusterProfile::ZeroTrustMtls);
    strict.transport.ip_family = IpFamilyPolicy::Ipv4Only;
    strict.security.allowed_peer_cidrs = vec![IpCidr::parse("10.20.0.0/16").unwrap()];
    strict.handoff.require_durable_raft_wal = true;

    let strict_cfg = ClusterCoreConfig::new(
        NodeId(1),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 20, 1, 5)), 9100),
    )
    .with_policy(strict)
    .with_policy_hook(Arc::new(DenyPortHook(9999)));

    assert!(
        strict_cfg
            .admit_source_addr(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 20, 9, 4)), 9100))
            .is_ok()
    );
    assert!(matches!(
        strict_cfg.admit_source_addr(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
            9100
        )),
        Err(ClusterError::Policy(PolicyViolation::PeerAddressRejected { .. }))
    ));
    assert!(matches!(
        strict_cfg.admit_source_addr(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9100)),
        Err(ClusterError::Policy(PolicyViolation::PeerAddressRejected { .. }))
    ));
    assert!(matches!(
        strict_cfg.admit_source_addr(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(10, 20, 1, 9)),
            9999
        )),
        Err(ClusterError::Policy(PolicyViolation::CustomHookRejected { .. }))
    ));
    assert!(matches!(
        strict_cfg.validate_raft_persistence(false),
        Err(ClusterError::Policy(PolicyViolation::DurableRaftWalRequired))
    ));
    assert!(strict_cfg.validate_raft_persistence(true).is_ok());

    let desc = cfg.build_peer_descriptor(4, PeerCapabilities(PeerCapabilities::MTLS));
    assert_eq!(desc.num_shards, 4);
    assert_eq!(desc.zone.as_deref(), Some("eu-north-1a"));
    assert_eq!(desc.label("env"), Some("prod"));
    assert_eq!(desc.port_for(EndpointRole::ActorSession), Some(9100));
    assert!(desc.capabilities.has(PeerCapabilities::MTLS));
}

#[test]
fn control_plane_topology_provider_mirrors_live_cluster_core_updates() {
    let mut boot = ClusterBootConfig::default().with_profile(ClusterProfile::Standalone);
    boot.node_id = Some(1);
    boot.num_tablets = 8;
    boot.num_shards = 2;
    let plane = ClusterControlPlane::new(
        boot,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        NodeEpoch(1),
        None,
        0,
    );
    let handle = SharedTopologyHandle::new(plane.topology_gen(), plane.tablet_table().clone());
    let provider = ControlPlaneTopologyProvider::new(handle.clone());

    assert_eq!(provider.num_tablets(), 8);
    let initial_owner = provider.owner(TabletId(0)).expect("tablet 0");
    assert_eq!(initial_owner.node, NodeId(1));

    // Local NotOwner hint advances monotonically.
    let hinted = TabletOwner {
        node: NodeId(2),
        shard: ShardId(1),
        epoch: RouteEpoch(initial_owner.epoch.as_u64() + 5),
    };
    assert!(provider.on_not_owner_hint(TabletId(0), hinted));
    assert_eq!(provider.owner(TabletId(0)), Some(hinted));

    // Publishing a newer control-plane generation updates other tablets while
    // preserving strictly newer local hints.
    let mut next_table = plane.tablet_table().clone();
    let updated_t1 = cluster_core::TabletOwner {
        node: NodeId(3),
        shard: 0,
        epoch: RouteEpoch(initial_owner.epoch.as_u64() + 2),
    };
    assert!(next_table.apply_owner_update(TabletId(1), updated_t1));
    handle.publish(plane.topology_gen() + 1, next_table);

    assert_eq!(provider.generation(), plane.topology_gen() + 1);
    assert_eq!(provider.owner(TabletId(1)).map(|o| o.node), Some(NodeId(3)));
    assert_eq!(provider.owner(TabletId(0)), Some(hinted));
}
