use super::*;
use crate::config::{ClientSecurityConfig, GatewayBalancerConfig, ResourceLimits, SharedSecret};
use crate::ingress::ProxyAuthConfig;
use crate::outbound::{OutboundConfig, ProxyConfig};
use crate::performance::MppPerformanceConfig;
use crate::product::{
    BalancerId, CompiledDnsPolicy, DnsOverrideRecordId, DnsOverrideRecordSpec, DnsPlanId,
    DnsPlanSpec, DnsPolicySpec, DnsRuleId, DnsRuleMatch, DnsRuleSpec, DnsUpstreamEndpoint,
    DnsUpstreamId, DnsUpstreamSpec, DomainName, GatewayBalancerSpec, GatewayMemberSpec,
    GatewayStrategy, InitialDemand, NetworkSet, OutboundId, RouteAction, RouteMatchSpec,
    RouteRuleSpec, RouteStage, RuleId, TargetResolutionMode,
};
use crate::protocol::{PathId, SessionId, UnderlayProtocol};
use crate::runtime::ingress_runtime::{
    handle_http_connect_client_stream_with_auth, handle_socks5_client_stream_with_auth,
    local_admission_permit_for_test,
};
use crate::runtime::outbound_registry::{
    ProductDestination, RuntimeOutboundLeaf, RuntimeOutboundRegistry,
};
use crate::runtime::path::ClientPathContext;
use std::cell::Cell;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn security() -> ClientSecurityConfig {
    ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
    )
}

fn context(port: u16) -> ClientPathContext {
    ClientPathContext::new(
        vec![format!("quic://127.0.0.1:{port}").parse().expect("path")],
        security(),
        ResourceLimits::default(),
    )
    .expect("context")
}

fn registry(
    contexts: impl IntoIterator<Item = (&'static str, ClientPathContext)>,
    balancers: &[GatewayBalancerConfig],
) -> RuntimeOutboundRegistry {
    registry_with_dns(
        contexts,
        balancers,
        crate::runtime::outbound_registry::test_dns_generation(),
    )
}

fn registry_with_dns(
    contexts: impl IntoIterator<Item = (&'static str, ClientPathContext)>,
    balancers: &[GatewayBalancerConfig],
    dns: crate::dns::DnsGeneration,
) -> RuntimeOutboundRegistry {
    RuntimeOutboundRegistry::compile(
        contexts
            .into_iter()
            .map(|(id, context)| RuntimeOutboundLeaf::Mpp {
                id: OutboundId::parse(id).expect("outbound ID"),
                context,
                performance: MppPerformanceConfig::default(),
            }),
        balancers,
        dns,
    )
    .expect("runtime registry")
}

fn rule(id: &str, matcher: RouteMatchSpec, egress: EgressAction) -> RouteRuleSpec {
    RouteRuleSpec::new(
        RuleId::parse(id).expect("rule ID"),
        matcher,
        RouteAction::allow(egress, None, InitialDemand::Automatic),
    )
}

fn terminal_rule(id: &str, matcher: RouteMatchSpec, action: RouteAction) -> RouteRuleSpec {
    RouteRuleSpec::new(RuleId::parse(id).expect("rule ID"), matcher, action)
}

fn policy(rules: Vec<RouteRuleSpec>) -> ProductPolicyConfig {
    ProductPolicyConfig {
        generation: 9,
        routes: rules,
    }
}

fn source() -> SocketAddr {
    "198.51.100.8:41000".parse().expect("source")
}

fn inbound() -> InboundId {
    InboundId::parse("local-socks").expect("inbound")
}

fn anonymous() -> PrincipalId {
    PrincipalId::parse("anonymous").expect("principal")
}

fn mpp_ingress() -> ServerMppIngress {
    ServerMppIngress::for_test(
        SessionId(88),
        "203.0.113.7:51000".parse().expect("carrier peer"),
        UnderlayProtocol::Udp,
        Some("mobile-quic"),
        PathId(4),
        crate::model::path::CarrierPathInstanceId::from_raw(99),
    )
}

#[test]
fn restricted_address_is_a_named_routing_rejection_debug_decision() {
    let rule = RuleId::parse("public-only").expect("rule");
    let error = RouteAuthorizationError::RestrictedAddress {
        address: "127.0.0.1".parse().expect("loopback address"),
        class: crate::product::RestrictedIpClass::Loopback,
        rule_id: rule.clone(),
    };
    let (event, selected_rule, decision) =
        routing_terminal_debug_fields(&error).expect("routing debug decision");
    assert_eq!(event, crate::observability::RoutingDebugEvent::Rejected);
    assert_eq!(selected_rule, rule.as_str());
    assert_eq!(decision, "restricted-address");
}

#[tokio::test]
async fn final_route_group_preserves_debug_connection_rule_and_allow_restricted_identity() {
    let edge = context(7443);
    let edge_id = OutboundId::parse("edge").expect("outbound");
    let selected_rule = RuleId::parse("private-destination").expect("rule");
    let config = policy(vec![RouteRuleSpec::new(
        selected_rule.clone(),
        RouteMatchSpec::default(),
        RouteAction::allow_restricted(
            EgressAction::Outbound(edge_id.clone()),
            None,
            InitialDemand::Automatic,
        ),
    )]);
    let router = ClientIngressRouter::new(&config, registry([("edge", edge)], &[]))
        .expect("debug route router");
    let target = TargetAddr::Domain {
        host: "private.example".to_string(),
        port: 443,
    };
    let ClientRoute::Open(mut plan) = router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("debug route")
    else {
        panic!("expected open route");
    };
    assert_eq!(
        plan.flow_source,
        crate::runtime::telemetry::ProductFlowSource::local_peer(source())
    );
    let connection_id = crate::observability::DebugConnectionId::for_test(41);
    let debug_source = source().to_string();
    plan.debug_connection = Some(crate::observability::ConnectionDebugContext::for_test(
        connection_id,
        crate::observability::ConnectionDebugContextFields {
            network: "udp",
            origin: "local_inbound",
            inbound: "local-socks",
            principal: "anonymous",
            source: Some(&debug_source),
            source_kind: Some(crate::observability::ConnectionDebugSourceKind::LocalPeer),
            requested_destination: "private.example:443",
            session_id: None,
            ingress_underlay: None,
            ingress_path: None,
            ingress_path_id: None,
            ingress_path_instance: None,
        },
    ));

    let groups = plan
        .destination_route_groups(Network::Udp)
        .await
        .expect("final route groups");
    assert_eq!(groups.len(), 1);
    assert_eq!(
        groups[0]
            .debug_connection
            .as_ref()
            .map(crate::observability::ConnectionDebugContext::id_for_test),
        Some(connection_id)
    );
    assert_eq!(groups[0].rule_id, selected_rule);
    assert_eq!(groups[0].disposition, RouteDisposition::AllowRestricted);
    assert_eq!(groups[0].selection, EgressSelection::Outbound(edge_id),);
}

#[tokio::test]
async fn mpp_carrier_peer_is_trace_context_not_source_cidr_routing_evidence() {
    let carrier_match = OutboundId::parse("carrier-match").expect("outbound");
    let fallback = OutboundId::parse("fallback").expect("outbound");
    let routes = vec![
        rule(
            "carrier-source-must-not-match",
            RouteMatchSpec {
                source_cidrs: vec!["203.0.113.0/24".parse().expect("carrier CIDR")],
                ..RouteMatchSpec::default()
            },
            EgressAction::Outbound(carrier_match.clone()),
        ),
        rule(
            "fallback",
            RouteMatchSpec::default(),
            EgressAction::Outbound(fallback.clone()),
        ),
    ];
    let leaf = |id: OutboundId| RuntimeOutboundLeaf::Local {
        id,
        config: OutboundConfig::Direct,
        connect_timeout: Duration::from_millis(100),
        native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
    };
    let registry = RuntimeOutboundRegistry::compile(
        [leaf(carrier_match), leaf(fallback.clone())],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("native outbound registry");
    let router = ClientIngressRouter::new(&policy(routes), registry).expect("MPP router");
    let ingress = ServerMppIngress::for_test(
        SessionId(88),
        "203.0.113.7:51000".parse().expect("carrier peer"),
        UnderlayProtocol::Udp,
        Some("mobile-quic"),
        PathId(4),
        crate::model::path::CarrierPathInstanceId::from_raw(99),
    );
    let target = TargetAddr::Ip("1.1.1.1:443".parse().expect("target"));
    let ClientRoute::Open(plan) = router
        .route_mpp_tcp_with_ingress(&target, anonymous(), inbound(), &ingress)
        .expect("route MPP request")
    else {
        panic!("expected open MPP route");
    };
    assert!(plan.authorizer.flow.source().is_none());
    assert_eq!(
        plan.flow_source,
        crate::runtime::telemetry::ProductFlowSource::mpp_carrier_peer(
            "203.0.113.7:51000".parse().expect("carrier peer"),
        ),
        "the authenticated opening carrier is telemetry identity, not routing source evidence"
    );
    let groups = plan
        .destination_route_groups(Network::Tcp)
        .await
        .expect("route groups");

    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].selection, EgressSelection::Outbound(fallback));
}

#[tokio::test]
async fn round_robin_selects_independent_leaves_and_established_binding_stays_fixed() {
    let first_context = context(7443);
    let second_context = context(8443);
    let first_session = first_context.session_id;
    let second_session = second_context.session_id;
    let balancer_id = BalancerId::parse("all-edges").expect("balancer");
    let config = policy(vec![rule(
        "default",
        RouteMatchSpec::default(),
        EgressAction::Balancer(balancer_id.clone()),
    )]);
    let balancers = [GatewayBalancerConfig {
        id: balancer_id,
        generation: config.generation,
        spec: GatewayBalancerSpec::new(
            GatewayStrategy::RoundRobin,
            vec![
                GatewayMemberSpec::new(
                    OutboundId::parse("edge-a").expect("outbound"),
                    1,
                    NetworkSet::TCP_UDP,
                ),
                GatewayMemberSpec::new(
                    OutboundId::parse("edge-b").expect("outbound"),
                    1,
                    NetworkSet::TCP_UDP,
                ),
            ],
        ),
    }];
    let router = ClientIngressRouter::new(
        &config,
        registry(
            [("edge-a", first_context), ("edge-b", second_context)],
            &balancers,
        ),
    )
    .expect("router");

    let first_target = TargetAddr::Ip("8.8.8.8:443".parse().expect("first target"));
    let ClientRoute::Open(first) = router
        .route_udp(&first_target, source(), anonymous(), inbound())
        .expect("first route")
    else {
        panic!("expected first route");
    };
    let OpenedUdpOutbound::Mpp {
        context: first,
        gateway_lease: first_lease,
        ..
    } = first.open_udp(&first_target).await.expect("first open")
    else {
        panic!("expected MPP UDP leaf");
    };
    assert_eq!(first.session_id, first_session);
    assert!(first_lease.is_some());

    let second_target = TargetAddr::Ip("1.1.1.1:443".parse().expect("second target"));
    let ClientRoute::Open(second) = router
        .route_udp(&second_target, source(), anonymous(), inbound())
        .expect("second route")
    else {
        panic!("expected second route");
    };
    let OpenedUdpOutbound::Mpp {
        context: second, ..
    } = second.open_udp(&second_target).await.expect("second open")
    else {
        panic!("expected MPP UDP leaf");
    };
    assert_eq!(second.session_id, second_session);
    assert_eq!(
        first.session_id, first_session,
        "the first established binding is not migrated by later selection"
    );
}

#[tokio::test]
async fn udp_rules_select_their_own_context_and_datagram_traffic_class() {
    let udp_context = context(7443);
    let tcp_context = context(8443);
    let udp_session = udp_context.session_id;
    let config = policy(vec![
        rule(
            "udp",
            RouteMatchSpec {
                networks: vec![Network::Udp],
                ..RouteMatchSpec::default()
            },
            EgressAction::Outbound(OutboundId::parse("udp-edge").expect("outbound")),
        ),
        rule(
            "default",
            RouteMatchSpec::default(),
            EgressAction::Outbound(OutboundId::parse("tcp-edge").expect("outbound")),
        ),
    ]);
    let router = ClientIngressRouter::new(
        &config,
        registry([("udp-edge", udp_context), ("tcp-edge", tcp_context)], &[]),
    )
    .expect("router");
    let target = TargetAddr::Ip("8.8.4.4:443".parse().expect("target"));

    let ClientRoute::Open(selected) = router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("UDP route")
    else {
        panic!("expected UDP route");
    };
    let OpenedUdpOutbound::Mpp {
        context: selected,
        traffic_class,
        ..
    } = selected.open_udp(&target).await.expect("UDP open")
    else {
        panic!("expected MPP UDP leaf");
    };
    assert_eq!(selected.session_id, udp_session);
    assert_eq!(traffic_class, TrafficClass::RealtimeDatagram);
}

#[tokio::test]
async fn explicit_bind_family_makes_matching_route_fall_through_after_resolution() {
    let cases = [
        (
            "v6-only",
            OutboundConfig::BindSourceIps {
                ipv4: None,
                ipv6: Some("2001:db8::2".parse().expect("IPv6 source")),
            },
            "8.8.8.8:443",
            "8.8.8.8/32",
        ),
        (
            "v4-only",
            OutboundConfig::BindSourceIps {
                ipv4: Some(Ipv4Addr::new(198, 51, 100, 2)),
                ipv6: None,
            },
            "[2001:4860:4860::8888]:443",
            "2001:4860:4860::8888/128",
        ),
    ];

    for (bound_name, bound_config, target, destination_cidr) in cases {
        let bound_id = OutboundId::parse(bound_name).expect("bound outbound");
        let fallback_id = OutboundId::parse("fallback-mpp").expect("fallback outbound");
        let fallback_context = context(9443);
        let fallback_session = fallback_context.session_id;
        let config = policy(vec![
            rule(
                "family-constrained",
                RouteMatchSpec {
                    destination_cidrs: vec![destination_cidr.parse().expect("destination CIDR")],
                    ..RouteMatchSpec::default()
                },
                EgressAction::Outbound(bound_id.clone()),
            ),
            rule(
                "fallback",
                RouteMatchSpec::default(),
                EgressAction::Outbound(fallback_id.clone()),
            ),
        ]);
        let registry = RuntimeOutboundRegistry::compile(
            [
                RuntimeOutboundLeaf::Local {
                    id: bound_id,
                    config: bound_config,
                    connect_timeout: Duration::from_millis(100),
                    native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
                },
                RuntimeOutboundLeaf::Mpp {
                    id: fallback_id,
                    context: fallback_context,
                    performance: MppPerformanceConfig::default(),
                },
            ],
            &[],
            crate::runtime::outbound_registry::test_dns_generation(),
        )
        .expect("family-aware registry");
        let router = ClientIngressRouter::new(&config, registry).expect("family-aware router");
        let target = TargetAddr::Ip(target.parse().expect("literal target"));
        let ClientRoute::Open(plan) = router
            .route_udp(&target, source(), anonymous(), inbound())
            .expect("route plan")
        else {
            panic!("expected open plan");
        };
        let OpenedUdpOutbound::Mpp {
            context: selected, ..
        } = plan.open_udp(&target).await.expect("fallback open")
        else {
            panic!("expected MPP fallback");
        };
        assert_eq!(selected.session_id, fallback_session);
    }
}

#[tokio::test]
async fn family_fallthrough_cannot_relabel_an_answer_from_another_dns_policy() {
    let domain = DomainName::parse("family-policy.example").expect("domain");
    let upstream = DnsUpstreamId::parse("system").expect("upstream");
    let policy_a = DnsPlanId::parse("policy-a").expect("policy A");
    let policy_b = DnsPlanId::parse("policy-b").expect("policy B");
    let record_a = DnsOverrideRecordId::parse("record-a").expect("record A");
    let record_b = DnsOverrideRecordId::parse("record-b").expect("record B");
    let mut plan_a = DnsPlanSpec::new(policy_a.clone(), vec![upstream.clone()]);
    plan_a.override_records = vec![record_a.clone()];
    let mut plan_b = DnsPlanSpec::new(policy_b.clone(), vec![upstream.clone()]);
    plan_b.override_records = vec![record_b.clone()];
    let dns = crate::dns::DnsGeneration::compile(Arc::new(
        CompiledDnsPolicy::compile(
            31,
            DnsPolicySpec {
                upstreams: vec![DnsUpstreamSpec::direct(
                    upstream,
                    DnsUpstreamEndpoint::System,
                )],
                outbound_capabilities: Vec::new(),
                plans: vec![plan_a, plan_b],
                rules: vec![DnsRuleSpec {
                    id: DnsRuleId::parse("activate-policy-b").expect("DNS rule"),
                    matcher: DnsRuleMatch::Exact(
                        DomainName::parse("activate-b.example").expect("activation domain"),
                    ),
                    plan: policy_b.clone(),
                    explanation: None,
                }],
                override_records: vec![
                    DnsOverrideRecordSpec {
                        id: record_a,
                        domain: domain.clone(),
                        addresses: vec!["2001:4860:4860::8888".parse().expect("IPv6 answer")],
                    },
                    DnsOverrideRecordSpec {
                        id: record_b,
                        domain: domain.clone(),
                        addresses: vec!["8.8.8.8".parse().expect("IPv4 answer")],
                    },
                ],
                synthetic_captures: Vec::new(),
                default_plan: policy_a.clone(),
            },
        )
        .expect("DNS policy"),
    ))
    .expect("DNS generation");

    let v4 = OutboundId::parse("v4-only").expect("IPv4 outbound");
    let v6 = OutboundId::parse("v6-only").expect("IPv6 outbound");
    let domain_match = || RouteMatchSpec {
        domain_exact: vec![domain.clone()],
        ..RouteMatchSpec::default()
    };
    let config = policy(vec![
        RouteRuleSpec::new(
            RuleId::parse("first-policy-a").expect("first rule"),
            domain_match(),
            RouteAction::allow(
                EgressAction::Outbound(v4.clone()),
                Some(policy_a),
                InitialDemand::Automatic,
            ),
        ),
        RouteRuleSpec::new(
            RuleId::parse("second-policy-b").expect("second rule"),
            domain_match(),
            RouteAction::allow(
                EgressAction::Outbound(v6.clone()),
                Some(policy_b),
                InitialDemand::Automatic,
            ),
        ),
        terminal_rule("default", RouteMatchSpec::default(), RouteAction::reject()),
    ]);
    let leaf = |id, config| RuntimeOutboundLeaf::Local {
        id,
        config,
        connect_timeout: Duration::from_millis(100),
        native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
    };
    let registry = RuntimeOutboundRegistry::compile(
        [
            leaf(
                v4,
                OutboundConfig::BindSourceIps {
                    ipv4: Some(Ipv4Addr::new(198, 51, 100, 2)),
                    ipv6: None,
                },
            ),
            leaf(
                v6,
                OutboundConfig::BindSourceIps {
                    ipv4: None,
                    ipv6: Some("2001:db8::2".parse().expect("IPv6 source")),
                },
            ),
        ],
        &[],
        dns,
    )
    .expect("registry");
    let router = ClientIngressRouter::new(&config, registry).expect("router");
    let target = TargetAddr::Domain {
        host: domain.to_string(),
        port: 443,
    };
    let ClientRoute::Open(plan) = router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("provisional route")
    else {
        panic!("expected provisional open plan");
    };
    assert!(matches!(
        plan.open_udp(&target).await,
        Err(RuntimeError::RouteRejected)
    ));
}

#[tokio::test]
async fn stable_domain_route_delegates_canonical_target_without_dns() {
    let edge = context(7443);
    let config = policy(vec![rule(
        "default",
        RouteMatchSpec::default(),
        EgressAction::Outbound(OutboundId::parse("edge").expect("outbound")),
    )]);
    let router = ClientIngressRouter::new(
        &config,
        registry_with_dns(
            [("edge", edge)],
            &[],
            crate::dns::DnsGeneration::from_test_answers(HashMap::new()),
        ),
    )
    .expect("router");
    let target = TargetAddr::Domain {
        host: "ExAmPlE.COM".to_string(),
        port: 443,
    };

    let ClientRoute::Open(plan) = router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("domain route")
    else {
        panic!("expected an open plan");
    };
    let OpenedUdpOutbound::Mpp {
        target: delegated, ..
    } = plan.open_udp(&target).await.expect("domain delegation")
    else {
        panic!("expected MPP UDP outbound");
    };

    assert_eq!(
        delegated,
        TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        }
    );
}

#[tokio::test]
async fn explicit_target_resolution_modes_control_routing_dns_and_mpp_target_shape() {
    fn mode_rules(mode: TargetResolutionMode) -> Vec<RouteRuleSpec> {
        let edge = OutboundId::parse("edge").expect("outbound");
        vec![
            terminal_rule(
                "internal-address",
                RouteMatchSpec {
                    destination_cidrs: vec!["10.0.0.0/8".parse().expect("CIDR")],
                    stages: vec![RouteStage::PostResolution],
                    ..RouteMatchSpec::default()
                },
                RouteAction::allow_restricted(
                    EgressAction::Outbound(edge.clone()),
                    None,
                    InitialDemand::Automatic,
                )
                .with_target_resolution(mode),
            ),
            terminal_rule(
                "default",
                RouteMatchSpec::default(),
                RouteAction::allow(EgressAction::Outbound(edge), None, InitialDemand::Automatic)
                    .with_target_resolution(mode),
            ),
        ]
    }

    let target = TargetAddr::Domain {
        host: "internal.example".to_string(),
        port: 443,
    };

    let as_is_router = ClientIngressRouter::new(
        &policy(mode_rules(TargetResolutionMode::AsIs)),
        registry_with_dns(
            [("edge", context(7443))],
            &[],
            crate::dns::DnsGeneration::from_test_answers(HashMap::new()),
        ),
    )
    .expect("as-is router");
    let ClientRoute::Open(as_is_plan) = as_is_router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("as-is route")
    else {
        panic!("expected as-is open plan");
    };
    let as_is_groups = as_is_plan
        .destination_route_groups(Network::Udp)
        .await
        .expect("as-is groups without DNS");
    assert_eq!(as_is_groups[0].rule_id.as_str(), "default");
    assert!(matches!(
        &as_is_groups[0].destination,
        ProductDestination::PreservedDomain(domain)
            if domain.flow().target().domain().is_some_and(|domain| domain.as_str() == "internal.example")
    ));

    for mode in [
        TargetResolutionMode::RouteOnly,
        TargetResolutionMode::FullResolve,
    ] {
        let router = ClientIngressRouter::new(
            &policy(mode_rules(mode)),
            registry_with_dns(
                [("edge", context(7443))],
                &[],
                crate::dns::DnsGeneration::from_test_answers(HashMap::from([(
                    "internal.example".to_string(),
                    vec!["10.0.0.7".parse().expect("answer")],
                )])),
            ),
        )
        .expect("resolution-mode router");
        let ClientRoute::Open(plan) = router
            .route_udp(&target, source(), anonymous(), inbound())
            .expect("resolution-mode route")
        else {
            panic!("expected resolution-mode open plan");
        };
        let groups = plan
            .destination_route_groups(Network::Udp)
            .await
            .expect("resolution-mode groups");
        assert_eq!(groups[0].rule_id.as_str(), "internal-address");
        match (mode, &groups[0].destination) {
            (
                TargetResolutionMode::RouteOnly,
                ProductDestination::RoutedDomain { domain, resolved },
            ) => {
                assert_eq!(
                    domain
                        .flow()
                        .target()
                        .domain()
                        .map(|domain| domain.as_str()),
                    Some("internal.example"),
                );
                assert_eq!(resolved.targets()[0].address().to_string(), "10.0.0.7");
            }
            (TargetResolutionMode::FullResolve, ProductDestination::Resolved(_)) => {}
            _ => panic!("unexpected target representation for {}", mode.as_str()),
        }
    }
}

#[test]
fn as_is_terminal_rules_do_not_resolve_for_earlier_address_candidates() {
    let edge = OutboundId::parse("edge").expect("outbound");
    let target = TargetAddr::Domain {
        host: "blocked.example".to_string(),
        port: 443,
    };
    for (terminal, expected) in [
        (
            RouteAction::reject().with_target_resolution(TargetResolutionMode::AsIs),
            ClientPolicyDisposition::Reject,
        ),
        (
            RouteAction::drop().with_target_resolution(TargetResolutionMode::AsIs),
            ClientPolicyDisposition::Drop,
        ),
    ] {
        let config = policy(vec![
            terminal_rule(
                "address-candidate",
                RouteMatchSpec {
                    destination_cidrs: vec!["10.0.0.0/8".parse().expect("CIDR")],
                    stages: vec![RouteStage::PostResolution],
                    ..RouteMatchSpec::default()
                },
                RouteAction::allow_restricted(
                    EgressAction::Outbound(edge.clone()),
                    None,
                    InitialDemand::Automatic,
                )
                .with_target_resolution(TargetResolutionMode::AsIs),
            ),
            terminal_rule("default", RouteMatchSpec::default(), terminal),
        ]);
        let router = ClientIngressRouter::new(
            &config,
            registry_with_dns(
                [("edge", context(7443))],
                &[],
                crate::dns::DnsGeneration::from_test_answers(HashMap::new()),
            ),
        )
        .expect("as-is terminal router");
        assert!(matches!(
            router
                .route_tcp(&target, source(), anonymous(), inbound())
                .expect("terminal route"),
            ClientRoute::Deny(actual) if actual == expected
        ));
    }

    let implicit = policy(vec![terminal_rule(
        "address-candidate",
        RouteMatchSpec {
            destination_cidrs: vec!["10.0.0.0/8".parse().expect("CIDR")],
            stages: vec![RouteStage::PostResolution],
            ..RouteMatchSpec::default()
        },
        RouteAction::allow_restricted(EgressAction::Outbound(edge), None, InitialDemand::Automatic)
            .with_target_resolution(TargetResolutionMode::AsIs),
    )]);
    let router = ClientIngressRouter::new(
        &implicit,
        registry_with_dns(
            [("edge", context(7443))],
            &[],
            crate::dns::DnsGeneration::from_test_answers(HashMap::new()),
        ),
    )
    .expect("as-is implicit terminal router");
    assert!(matches!(
        router
            .route_tcp(&target, source(), anonymous(), inbound())
            .expect("implicit terminal route"),
        ClientRoute::Deny(ClientPolicyDisposition::Reject)
    ));
}

#[tokio::test]
async fn explicit_route_dns_policy_resolves_before_domain_capable_egress() {
    let edge = context(7443);
    let edge_session = edge.session_id;
    let outbound = OutboundId::parse("edge").expect("outbound");
    let dns_policy = DnsPlanId::parse("test-default").expect("DNS policy");
    let config = policy(vec![RouteRuleSpec::new(
        RuleId::parse("default").expect("rule"),
        RouteMatchSpec::default(),
        RouteAction::allow(
            EgressAction::Outbound(outbound),
            Some(dns_policy),
            InitialDemand::Automatic,
        ),
    )]);
    let router = ClientIngressRouter::new(
        &config,
        registry_with_dns(
            [("edge", edge)],
            &[],
            crate::dns::DnsGeneration::from_test_answers(HashMap::from([
                (
                    "policy-selected.example".to_string(),
                    vec!["8.8.8.8".parse().expect("answer")],
                ),
                (
                    "policy-selected-private.example".to_string(),
                    vec!["127.0.0.1".parse().expect("restricted answer")],
                ),
            ])),
        ),
    )
    .expect("router");
    let target = TargetAddr::Domain {
        host: "policy-selected.example".to_string(),
        port: 443,
    };

    let ClientRoute::Open(plan) = router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("route")
    else {
        panic!("expected open plan");
    };
    let OpenedUdpOutbound::Mpp {
        context: selected,
        target: delegated,
        ..
    } = plan.open_udp(&target).await.expect("resolved open")
    else {
        panic!("expected MPP UDP outbound");
    };
    assert_eq!(selected.session_id, edge_session);
    assert_eq!(
        delegated,
        TargetAddr::Ip("8.8.8.8:443".parse().expect("literal target"))
    );

    let restricted = TargetAddr::Domain {
        host: "policy-selected-private.example".to_string(),
        port: 443,
    };
    let ClientRoute::Open(plan) = router
        .route_udp(&restricted, source(), anonymous(), inbound())
        .expect("restricted provisional route")
    else {
        panic!("expected provisional open plan");
    };
    assert!(matches!(
        plan.open_udp(&restricted).await,
        Err(RuntimeError::DestinationDenied(_))
    ));
}

#[tokio::test]
async fn post_dns_routing_authorizes_the_complete_answer_and_opens_only_a_literal_action() {
    let routed_context = context(8443);
    let routed_session = routed_context.session_id;
    let routed_id = OutboundId::parse("routed-edge").expect("outbound");
    let config = policy(vec![
        terminal_rule(
            "skip-first-address",
            RouteMatchSpec {
                destination_cidrs: vec!["8.8.8.0/24".parse().expect("CIDR")],
                stages: vec![RouteStage::PostResolution],
                ..RouteMatchSpec::default()
            },
            RouteAction::reject(),
        ),
        RouteRuleSpec::new(
            RuleId::parse("route-second-address").expect("rule"),
            RouteMatchSpec {
                destination_cidrs: vec![
                    "1.1.1.0/24".parse().expect("public CIDR"),
                    "127.0.0.0/8".parse().expect("restricted CIDR"),
                ],
                stages: vec![RouteStage::PostResolution],
                ..RouteMatchSpec::default()
            },
            RouteAction::allow(
                EgressAction::Outbound(routed_id.clone()),
                None,
                InitialDemand::Throughput,
            ),
        ),
        terminal_rule("default", RouteMatchSpec::default(), RouteAction::reject()),
    ]);
    let dns = crate::dns::DnsGeneration::from_test_answers(HashMap::from([
        (
            "post-route.example".to_string(),
            vec![
                "8.8.8.8".parse().expect("first answer"),
                "1.1.1.1".parse().expect("second answer"),
            ],
        ),
        (
            "mixed-safety.example".to_string(),
            vec![
                "1.1.1.1".parse().expect("public answer"),
                "127.0.0.1".parse().expect("restricted answer"),
            ],
        ),
        (
            "denied.example".to_string(),
            vec!["8.8.8.8".parse().expect("denied answer")],
        ),
    ]));
    let router = ClientIngressRouter::new(
        &config,
        registry_with_dns([("routed-edge", routed_context)], &[], dns),
    )
    .expect("router");

    let target = TargetAddr::Domain {
        host: "post-route.example".to_string(),
        port: 443,
    };
    let ClientRoute::Open(plan) = router
        .route_udp(&target, source(), anonymous(), inbound())
        .expect("pre-resolution route")
    else {
        panic!("expected an open plan");
    };
    let OpenedUdpOutbound::Mpp {
        context: selected,
        target: routed_target,
        traffic_class,
        ..
    } = plan.open_udp(&target).await.expect("post-resolution open")
    else {
        panic!("expected MPP UDP outbound");
    };
    assert_eq!(selected.session_id, routed_session);
    assert_eq!(
        routed_target,
        TargetAddr::Ip("1.1.1.1:443".parse().expect("literal target"))
    );
    assert_eq!(traffic_class, TrafficClass::Throughput);

    let mixed_safety = TargetAddr::Domain {
        host: "mixed-safety.example".to_string(),
        port: 443,
    };
    let ClientRoute::Open(plan) = router
        .route_udp(&mixed_safety, source(), anonymous(), inbound())
        .expect("pre-resolution route")
    else {
        panic!("expected an open plan");
    };
    assert!(matches!(
        plan.open_udp(&mixed_safety).await,
        Err(RuntimeError::DestinationDenied(_))
    ));

    let denied = TargetAddr::Domain {
        host: "denied.example".to_string(),
        port: 443,
    };
    let ClientRoute::Open(plan) = router
        .route_udp(&denied, source(), anonymous(), inbound())
        .expect("provisional pre-resolution route")
    else {
        panic!("expected an open plan");
    };
    assert!(matches!(
        plan.open_udp(&denied).await,
        Err(RuntimeError::RouteRejected)
    ));
}

#[tokio::test]
async fn post_resolution_route_groups_keep_independent_member_deadlines() {
    let blackhole = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("blackhole proxy bind");
    let blackhole_addr = blackhole.local_addr().expect("blackhole proxy address");
    let working = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("working proxy bind");
    let working_addr = working.local_addr().expect("working proxy address");
    let first_target = TargetAddr::Ip("8.8.8.8:443".parse().expect("first target"));
    let second_target = TargetAddr::Ip("1.1.1.1:443".parse().expect("second target"));
    let first_expected = first_target.clone();
    let second_expected = second_target.clone();
    let blackhole_task = tokio::spawn(async move {
        let (mut stream, _) = blackhole.accept().await.expect("blackhole accept");
        let mut greeting = [0_u8; 3];
        stream
            .read_exact(&mut greeting)
            .await
            .expect("blackhole greeting");
        assert_eq!(greeting, crate::outbound::socks5::no_auth_greeting());
        stream
            .write_all(&[0x05, 0x00])
            .await
            .expect("blackhole method");
        let expected =
            crate::outbound::socks5::connect_request(&first_expected).expect("first request");
        let mut request = vec![0_u8; expected.len()];
        stream
            .read_exact(&mut request)
            .await
            .expect("blackhole request");
        assert_eq!(request, expected);
        let mut remainder = Vec::new();
        stream
            .read_to_end(&mut remainder)
            .await
            .expect("first route-group timeout closes");
    });
    let working_task = tokio::spawn(async move {
        let (mut stream, _) = working.accept().await.expect("working accept");
        let mut greeting = [0_u8; 3];
        stream
            .read_exact(&mut greeting)
            .await
            .expect("working greeting");
        assert_eq!(greeting, crate::outbound::socks5::no_auth_greeting());
        stream
            .write_all(&[0x05, 0x00])
            .await
            .expect("working method");
        let expected =
            crate::outbound::socks5::connect_request(&second_expected).expect("second request");
        let mut request = vec![0_u8; expected.len()];
        stream
            .read_exact(&mut request)
            .await
            .expect("working request");
        assert_eq!(request, expected);
        stream
            .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .expect("working success");
    });

    let first = OutboundId::parse("first-route-proxy").expect("first outbound");
    let second = OutboundId::parse("second-route-proxy").expect("second outbound");
    let routes = vec![
        rule(
            "first-address",
            RouteMatchSpec {
                destination_cidrs: vec!["8.8.8.0/24".parse().expect("first CIDR")],
                stages: vec![RouteStage::PostResolution],
                ..RouteMatchSpec::default()
            },
            EgressAction::Outbound(first.clone()),
        ),
        rule(
            "second-address",
            RouteMatchSpec {
                destination_cidrs: vec!["1.1.1.0/24".parse().expect("second CIDR")],
                stages: vec![RouteStage::PostResolution],
                ..RouteMatchSpec::default()
            },
            EgressAction::Outbound(second.clone()),
        ),
        terminal_rule("default", RouteMatchSpec::default(), RouteAction::reject()),
    ];
    let dns = crate::dns::DnsGeneration::from_test_answers(HashMap::from([(
        "route-group.example".to_string(),
        vec![
            "8.8.8.8".parse().expect("first IP"),
            "1.1.1.1".parse().expect("second IP"),
        ],
    )]));
    let leaf = |id: OutboundId, endpoint: SocketAddr| RuntimeOutboundLeaf::Local {
        id,
        config: OutboundConfig::Socks5(ProxyConfig::new(
            endpoint
                .to_string()
                .parse()
                .expect("literal proxy endpoint"),
            None,
        )),
        connect_timeout: Duration::from_millis(500),
        native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
    };
    let registry = RuntimeOutboundRegistry::compile(
        [leaf(first, blackhole_addr), leaf(second, working_addr)],
        &[],
        dns,
    )
    .expect("post-resolution registry");
    let router =
        ClientIngressRouter::new(&policy(routes), registry).expect("post-resolution router");
    let target = TargetAddr::Domain {
        host: "route-group.example".to_string(),
        port: 443,
    };
    let ClientRoute::Open(plan) = router
        .route_tcp(&target, source(), anonymous(), inbound())
        .expect("route plan")
    else {
        panic!("expected an open route plan");
    };
    let OpenedTcpOutbound::Local { .. } = plan
        .open_tcp(&target)
        .await
        .expect("second post-resolution route group")
    else {
        panic!("expected the working local proxy");
    };
    blackhole_task.await.expect("blackhole task");
    working_task.await.expect("working task");
}

#[test]
fn deny_actions_finish_before_target_lookup_or_destination_open_authority() {
    let config = policy(vec![
        terminal_rule(
            "drop",
            RouteMatchSpec {
                domain_exact: vec![DomainName::parse("drop.example").expect("domain")],
                ..RouteMatchSpec::default()
            },
            RouteAction::drop(),
        ),
        terminal_rule("reject", RouteMatchSpec::default(), RouteAction::reject()),
    ]);
    let router = ClientIngressRouter::new(&config, registry([], &[]))
        .expect("router without outbound bindings");
    for (host, expected) in [
        ("drop.example", ClientPolicyDisposition::Drop),
        ("other.example", ClientPolicyDisposition::Reject),
    ] {
        let target = TargetAddr::Domain {
            host: host.to_string(),
            port: 443,
        };
        assert!(matches!(
            router
                .route_tcp(&target, source(), anonymous(), inbound())
                .expect("deny route"),
            ClientRoute::Deny(actual) if actual == expected
        ));
        assert!(matches!(
            router
                .route_udp(&target, source(), anonymous(), inbound())
                .expect("UDP deny route"),
            ClientRoute::Deny(actual) if actual == expected
        ));
        let terminal_trace_allocations = Cell::<usize>::new(0);
        assert!(matches!(
            router
                .preflight_mpp_tcp_with_terminal_debug_connection(
                    &target,
                    anonymous(),
                    inbound(),
                    &mpp_ingress(),
                    || {
                        terminal_trace_allocations
                            .set(terminal_trace_allocations.get().saturating_add(1));
                        Some(crate::observability::DebugConnectionId::for_test(73))
                    },
                )
                .expect("MPP TCP preflight deny route"),
            ClientRoute::Deny(actual) if actual == expected
        ));
        assert_eq!(terminal_trace_allocations.get(), 1);
    }
}

#[test]
fn mpp_tcp_preflight_preserves_allow_without_a_trace_identity() {
    let outbound = OutboundId::parse("native-direct").expect("outbound");
    let config = policy(vec![rule(
        "default",
        RouteMatchSpec::default(),
        EgressAction::Outbound(outbound.clone()),
    )]);
    let registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound,
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_millis(100),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("native outbound registry");
    let router = ClientIngressRouter::new(&config, registry).expect("preflight router");
    let target = TargetAddr::Domain {
        host: "example.com".to_string(),
        port: 443,
    };

    let terminal_trace_allocations = Cell::<usize>::new(0);
    let ClientRoute::Open(plan) = router
        .preflight_mpp_tcp_with_terminal_debug_connection(
            &target,
            anonymous(),
            inbound(),
            &mpp_ingress(),
            || {
                terminal_trace_allocations.set(terminal_trace_allocations.get().saturating_add(1));
                Some(crate::observability::DebugConnectionId::for_test(74))
            },
        )
        .expect("allowed MPP TCP preflight")
    else {
        panic!("expected allowed preflight plan");
    };
    assert!(plan.debug_connection.is_none());
    assert_eq!(terminal_trace_allocations.get(), 0);

    let loopback = TargetAddr::Ip("127.0.0.1:443".parse().expect("loopback target"));
    let terminal_trace_allocations = Cell::<usize>::new(0);
    assert!(matches!(
        router
            .preflight_mpp_tcp_with_terminal_debug_connection(
                &loopback,
                anonymous(),
                inbound(),
                &mpp_ingress(),
                || {
                    terminal_trace_allocations
                        .set(terminal_trace_allocations.get().saturating_add(1));
                    Some(crate::observability::DebugConnectionId::for_test(75))
                },
            )
            .expect("restricted MPP TCP preflight"),
        ClientRoute::Deny(ClientPolicyDisposition::Reject)
    ));
    assert_eq!(terminal_trace_allocations.get(), 1);
}

#[tokio::test]
async fn plain_allow_denies_restricted_literal_before_mpp_open() {
    let context = context(7443);
    let config = policy(vec![rule(
        "default",
        RouteMatchSpec::default(),
        EgressAction::Outbound(OutboundId::parse("edge").expect("outbound")),
    )]);
    let router =
        ClientIngressRouter::new(&config, registry([("edge", context)], &[])).expect("router");
    let target = TargetAddr::Ip("127.0.0.1:443".parse().expect("target"));
    let ClientRoute::Open(plan) = router
        .route_tcp(&target, source(), anonymous(), inbound())
        .expect("provisional route")
    else {
        panic!("expected an open plan before destination authorization");
    };
    assert!(matches!(
        plan.open_tcp(&target).await,
        Err(RuntimeError::DestinationDenied(_))
    ));
}

#[tokio::test]
async fn target_resolution_modes_do_not_change_restricted_literal_authorization() {
    let target = TargetAddr::Ip("127.0.0.1:443".parse().expect("loopback target"));
    for mode in [
        TargetResolutionMode::AsIs,
        TargetResolutionMode::RouteOnly,
        TargetResolutionMode::FullResolve,
    ] {
        for disposition in [RouteDisposition::Allow, RouteDisposition::AllowRestricted] {
            let edge_id = OutboundId::parse("edge").expect("outbound");
            let action = match disposition {
                RouteDisposition::Allow => RouteAction::allow(
                    EgressAction::Outbound(edge_id),
                    None,
                    InitialDemand::Automatic,
                ),
                RouteDisposition::AllowRestricted => RouteAction::allow_restricted(
                    EgressAction::Outbound(edge_id),
                    None,
                    InitialDemand::Automatic,
                ),
                RouteDisposition::Reject | RouteDisposition::Drop => unreachable!(),
            }
            .with_target_resolution(mode);
            let config = policy(vec![terminal_rule(
                "default",
                RouteMatchSpec::default(),
                action,
            )]);
            let router =
                ClientIngressRouter::new(&config, registry([("edge", context(7443))], &[]))
                    .expect("MPP client/server-symmetric router");
            let ClientRoute::Open(plan) = router
                .route_tcp(&target, source(), anonymous(), inbound())
                .expect("provisional literal route")
            else {
                panic!("expected provisional literal plan");
            };
            let result = plan.destination_route_groups(Network::Tcp).await;
            match disposition {
                RouteDisposition::Allow => {
                    assert!(matches!(result, Err(RuntimeError::DestinationDenied(_))))
                }
                RouteDisposition::AllowRestricted => {
                    let groups = result.expect("explicit restricted authorization");
                    assert!(matches!(
                        groups[0].destination,
                        ProductDestination::Resolved(_)
                    ));
                }
                RouteDisposition::Reject | RouteDisposition::Drop => unreachable!(),
            }
        }
    }
}

#[tokio::test]
async fn socks5_post_resolution_reject_returns_connection_not_allowed() {
    let edge = context(8443);
    let edge_id = OutboundId::parse("allowlisted-edge").expect("outbound");
    let config = policy(vec![
        rule(
            "allowlisted-address",
            RouteMatchSpec {
                destination_cidrs: vec!["1.1.1.0/24".parse().expect("CIDR")],
                stages: vec![RouteStage::PostResolution],
                ..RouteMatchSpec::default()
            },
            EgressAction::Outbound(edge_id),
        ),
        terminal_rule("default", RouteMatchSpec::default(), RouteAction::reject()),
    ]);
    let router = ClientIngressRouter::new(
        &config,
        registry_with_dns(
            [("allowlisted-edge", edge)],
            &[],
            crate::dns::DnsGeneration::from_test_answers(HashMap::from([(
                "example.com".to_string(),
                vec!["8.8.8.8".parse().expect("non-allowlisted answer")],
            )])),
        ),
    )
    .expect("router");
    let udp_context = context(7443);
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(handle_socks5_client_stream_with_auth(
        server,
        udp_context.mux_limits,
        router,
        inbound(),
        source(),
        ProxyAuthConfig::disabled(),
        true,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        local_admission_permit_for_test(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    ));
    client
        .write_all(&[
            0x05, 0x01, 0x00, // no-auth negotiation
            0x05, 0x01, 0x00, 0x03, 0x0b, b'e', b'x', b'a', b'm', b'p', b'l', b'e', b'.', b'c',
            b'o', b'm', 0x01, 0xbb,
        ])
        .await
        .expect("request");
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.expect("response");
    task.await.expect("handler task").expect("policy reject");
    assert_eq!(&response[..2], &[0x05, 0x00]);
    assert_eq!(response[3], 0x02);

    let config = policy(vec![terminal_rule(
        "default",
        RouteMatchSpec::default(),
        RouteAction::drop(),
    )]);
    let router = ClientIngressRouter::new(&config, registry([], &[])).expect("router");
    let udp_context = context(7443);
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(handle_socks5_client_stream_with_auth(
        server,
        udp_context.mux_limits,
        router,
        inbound(),
        source(),
        ProxyAuthConfig::disabled(),
        true,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        local_admission_permit_for_test(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    ));
    client
        .write_all(&[
            0x05, 0x01, 0x00, // no-auth negotiation
            0x05, 0x01, 0x00, 0x03, 0x0b, b'e', b'x', b'a', b'm', b'p', b'l', b'e', b'.', b'c',
            b'o', b'm', 0x01, 0xbb,
        ])
        .await
        .expect("drop request");
    let mut negotiation = [0u8; 2];
    client
        .read_exact(&mut negotiation)
        .await
        .expect("method negotiation");
    assert_eq!(negotiation, [0x05, 0x00]);
    tokio::task::yield_now().await;
    assert!(
        !task.is_finished(),
        "drop must retain the accepted connection without a CONNECT reply"
    );
    drop(client);
    task.await.expect("drop handler task").expect("policy drop");
}

#[tokio::test]
async fn http_connect_reject_returns_forbidden_without_mpp_open() {
    let config = policy(vec![terminal_rule(
        "default",
        RouteMatchSpec::default(),
        RouteAction::reject(),
    )]);
    let router = ClientIngressRouter::new(&config, registry([], &[])).expect("router");
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(handle_http_connect_client_stream_with_auth(
        server,
        router,
        InboundId::parse("local-http").expect("inbound"),
        source(),
        ProxyAuthConfig::disabled(),
        local_admission_permit_for_test(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    ));
    client
        .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n")
        .await
        .expect("request");
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.expect("response");
    task.await.expect("handler task").expect("policy reject");
    assert!(response.starts_with(b"HTTP/1.1 403 Forbidden\r\n"));

    let config = policy(vec![terminal_rule(
        "default",
        RouteMatchSpec::default(),
        RouteAction::drop(),
    )]);
    let router = ClientIngressRouter::new(&config, registry([], &[])).expect("router");
    let (mut client, server) = tokio::io::duplex(1024);
    let task = tokio::spawn(handle_http_connect_client_stream_with_auth(
        server,
        router,
        InboundId::parse("local-http").expect("inbound"),
        source(),
        ProxyAuthConfig::disabled(),
        local_admission_permit_for_test(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    ));
    client
        .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n")
        .await
        .expect("drop request");
    tokio::task::yield_now().await;
    assert!(
        !task.is_finished(),
        "drop must retain the accepted connection without an HTTP response"
    );
    drop(client);
    task.await.expect("drop handler task").expect("policy drop");
}
