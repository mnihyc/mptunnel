use super::*;

#[tokio::test]
async fn disabled_socks_udp_authenticates_then_rejects_without_a_relay_or_outbound() {
    use crate::config::ProductPolicyConfig;
    use crate::ingress::LocalProxyUser;
    use crate::product::{RouteAction, RouteMatchSpec, RouteRuleSpec, RuleId};
    use crate::runtime::outbound_registry::{RuntimeOutboundRegistry, test_dns_generation};

    for mode in ["anonymous", "valid", "invalid"] {
        let product = ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("reject").unwrap(),
                RouteMatchSpec::default(),
                RouteAction::reject(),
            )],
        };
        let registry = RuntimeOutboundRegistry::compile([], &[], test_dns_generation()).unwrap();
        let router = ClientIngressRouter::new(&product, registry).unwrap();
        let auth = if mode == "anonymous" {
            ProxyAuthConfig::disabled()
        } else {
            ProxyAuthConfig::required([LocalProxyUser::new(
                "test-user".to_string(),
                PrincipalId::parse("test-principal").unwrap(),
                "u".to_string(),
                "p".to_string(),
            )
            .unwrap()])
            .unwrap()
        };
        let admission = LocalIngressAdmission::new(LocalIngressAdmissionConfig::default(), None);
        let permit = admission
            .try_admit_source("127.0.0.1".parse().unwrap())
            .unwrap();
        let (mut client, server) = tokio::io::duplex(256);
        let handler = tokio::spawn(handle_socks5_client_stream_with_auth(
            server,
            MuxLimits::default(),
            router,
            InboundId::parse("local-test").unwrap(),
            "127.0.0.1:40000".parse().unwrap(),
            auth,
            false,
            // The rejection must not attempt a bind to this nonlocal address.
            "2001:db8::1".parse().unwrap(),
            permit,
        ));
        let mut request = if mode == "anonymous" {
            vec![5, 1, 0]
        } else {
            vec![
                5,
                1,
                2,
                1,
                1,
                b'u',
                1,
                if mode == "valid" { b'p' } else { b'x' },
            ]
        };
        request.extend_from_slice(&[5, 3, 0, 1, 0, 0, 0, 0, 0, 0]);
        client.write_all(&request).await.unwrap();
        let mut reply = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut reply))
            .await
            .unwrap()
            .unwrap();
        let result = handler.await.unwrap();
        if mode == "invalid" {
            assert!(result.is_err());
            assert_eq!(
                reply,
                [5, 2, 1, 1],
                "failed auth does not receive a command reply"
            );
        } else {
            result.unwrap();
            let mut expected = if mode == "anonymous" {
                vec![5, 0]
            } else {
                vec![5, 2, 1, 0]
            };
            expected.extend_from_slice(&[5, 7, 0, 1, 0, 0, 0, 0, 0, 0]);
            assert_eq!(reply, expected);
        }
        let state = admission.state.lock().unwrap();
        assert_eq!(state.connections, 0);
        assert!(state.sources.is_empty());
        assert!(state.principals.is_empty());
    }
}

#[test]
fn default_local_admission_accepts_4096_rejects_4097_and_reuses_release() {
    let admission = LocalIngressAdmission::new(LocalIngressAdmissionConfig::default(), None);
    let source = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    let principal = PrincipalId::parse("browser").expect("principal");
    let mut permits = Vec::with_capacity(4_096);

    for _ in 0..4_096 {
        let mut permit = admission
            .try_admit_source(source)
            .expect("default admission below boundary");
        permit
            .admit_principal(&principal)
            .expect("default principal admission below boundary");
        permits.push(permit);
    }
    assert!(admission.try_admit_source(source).is_err());

    drop(permits.pop());
    let mut replacement = admission
        .try_admit_source(source)
        .expect("released slot is reusable");
    replacement
        .admit_principal(&principal)
        .expect("released principal slot is reusable");
}

#[test]
fn mixed_ingress_classification_is_strict_and_non_consuming_by_design() {
    assert_eq!(
        classify_mixed_ingress_byte(0x05).expect("SOCKS5 byte"),
        MixedIngressProtocol::Socks5
    );
    assert_eq!(
        classify_mixed_ingress_byte(b'C').expect("HTTP CONNECT byte"),
        MixedIngressProtocol::HttpConnect
    );
    for unsupported in [0x04, b' ', b'G', b'p', 0x16, 0xff] {
        assert!(classify_mixed_ingress_byte(unsupported).is_err());
    }
}

#[test]
fn socks_udp_lane_identity_includes_selected_context_and_target() {
    let peer = SocketAddr::from(([127, 0, 0, 1], 40_000));
    let first = SocksUdpLaneKey {
        peer,
        target_slot: 0,
    };
    assert_ne!(
        first,
        SocksUdpLaneKey {
            peer,
            target_slot: 1,
        }
    );
}

#[test]
fn socks_udp_classifies_once_per_cached_target() {
    use crate::config::{
        ClientSecurityConfig, GatewayBalancerConfig, ProductPolicyConfig, ResourceLimits,
        SharedSecret,
    };
    use crate::product::{
        BalancerId, EgressAction, GatewayBalancerSpec, GatewayMemberSpec, GatewayStrategy,
        InitialDemand, NetworkSet, OutboundId, RouteAction, RouteMatchSpec, RouteRuleSpec, RuleId,
    };
    use crate::runtime::outbound_registry::{RuntimeOutboundLeaf, RuntimeOutboundRegistry};

    let security = || {
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        )
    };
    let context = |port: u16| {
        ClientPathContext::new(
            vec![format!("quic://127.0.0.1:{port}").parse().expect("path")],
            security(),
            ResourceLimits::default(),
        )
        .expect("context")
    };
    let first = context(7443);
    let second = context(8443);
    let first_id = OutboundId::parse("edge-a").expect("outbound");
    let second_id = OutboundId::parse("edge-b").expect("outbound");
    let gateway_id = BalancerId::parse("edge-gateway").expect("gateway");
    let product = ProductPolicyConfig {
        generation: 11,
        routes: vec![RouteRuleSpec::new(
            RuleId::parse("default").expect("rule"),
            RouteMatchSpec::default(),
            RouteAction::allow(
                EgressAction::Balancer(gateway_id.clone()),
                None,
                InitialDemand::Automatic,
            ),
        )],
    };
    let gateways = [GatewayBalancerConfig {
        id: gateway_id,
        generation: product.generation,
        spec: GatewayBalancerSpec::new(
            GatewayStrategy::RoundRobin,
            vec![
                GatewayMemberSpec::new(first_id, 1, NetworkSet::TCP_UDP),
                GatewayMemberSpec::new(second_id, 1, NetworkSet::TCP_UDP),
            ],
        ),
    }];
    let registry = RuntimeOutboundRegistry::compile(
        [
            RuntimeOutboundLeaf::Mpp {
                id: OutboundId::parse("edge-a").expect("outbound"),
                context: first,
                performance: MppPerformanceConfig::default(),
            },
            RuntimeOutboundLeaf::Mpp {
                id: OutboundId::parse("edge-b").expect("outbound"),
                context: second,
                performance: MppPerformanceConfig::default(),
            },
        ],
        &gateways,
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("registry");
    let router = ClientIngressRouter::new(&product, registry).expect("router");
    let policy = SocksUdpAssociationPolicy {
        router,
        inbound: InboundId::parse("local-socks").expect("inbound"),
        source: "198.51.100.4:41000".parse().expect("source"),
        principal: PrincipalId::parse("anonymous").expect("principal"),
        idle_timeout: None,
    };
    let first_target = TargetAddr::Domain {
        host: "first.example".to_string(),
        port: 443,
    };
    let second_target = TargetAddr::Domain {
        host: "second.example".to_string(),
        port: 443,
    };
    let mut routes = Vec::new();
    let first_slot = resolve_socks_udp_target_route(&mut routes, 8, &first_target, &policy)
        .expect("first route")
        .expect("route capacity");
    let repeated_slot = resolve_socks_udp_target_route(&mut routes, 8, &first_target, &policy)
        .expect("cached route")
        .expect("route capacity");
    let second_slot = resolve_socks_udp_target_route(&mut routes, 8, &second_target, &policy)
        .expect("second route")
        .expect("route capacity");

    assert_eq!(first_slot, repeated_slot);
    assert_eq!(routes.len(), 2);
    assert!(routes[first_slot].binding.is_some());
    assert!(routes[second_slot].binding.is_some());
}
