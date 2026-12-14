use super::*;
use crate::dns::{DnsGeneration, DnsRuntimeError};
use crate::ingress::socks5 as ingress_socks5;
use crate::product::{
    CompiledDnsPolicy, DnsPlanId, DnsPlanSpec, DnsPolicySpec, DnsUpstreamEndpoint, DnsUpstreamId,
    DnsUpstreamSpec, DomainName, EgressAction, FlowContext, InboundId, InitialDemand, Network,
    PortRange, PrincipalId, ProductPolicyGeneration, ProtocolTarget, RouteAction, RouteMatchSpec,
    RouteRuleSpec, RuleId, TargetResolutionMode,
};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};

struct TestHttpsIdentity {
    certificate: rustls::pki_types::CertificateDer<'static>,
    private_key_der: Vec<u8>,
}

fn test_https_identity() -> &'static TestHttpsIdentity {
    static IDENTITY: std::sync::OnceLock<TestHttpsIdentity> = std::sync::OnceLock::new();
    IDENTITY.get_or_init(|| {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["mptunnel.test".to_string()])
                .expect("generate HTTPS proxy test identity");
        TestHttpsIdentity {
            certificate: rustls::pki_types::CertificateDer::from(cert),
            private_key_der: signing_key.serialize_der(),
        }
    })
}

fn test_https_server_config() -> rustls::ServerConfig {
    let identity = test_https_identity();
    let private_key =
        rustls::pki_types::PrivatePkcs8KeyDer::from(identity.private_key_der.clone()).into();
    let mut config =
        rustls::ServerConfig::builder_with_provider(crate::transport::rustls_crypto_provider())
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .expect("ring provider supports TLS 1.2 and TLS 1.3")
            .with_no_client_auth()
            .with_single_cert(vec![identity.certificate.clone()], private_key)
            .expect("TLS server identity");
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config
}

fn test_https_proxy_config(
    endpoint: Endpoint,
    server_name: &str,
    credentials: Option<ProxyCredentials>,
) -> HttpsProxyConfig {
    let roots = vec![test_https_identity().certificate.clone()];
    HttpsProxyConfig::new(
        ProxyConfig::new(endpoint, credentials),
        Some(server_name.to_string()),
        roots,
    )
    .expect("HTTPS proxy config")
}

fn test_dns_runtime() -> DnsGeneration {
    let mut answers = HashMap::new();
    answers.insert(
        "example.com".to_string(),
        vec![IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10))],
    );
    DnsGeneration::from_test_answers(answers)
}

fn test_resolved_addr(port: u16) -> SocketAddr {
    SocketAddr::from(([192, 0, 2, 10], port))
}

fn static_dns_runtime(
    answers: impl IntoIterator<Item = (&'static str, Vec<IpAddr>)>,
) -> DnsGeneration {
    DnsGeneration::from_test_answers(
        answers
            .into_iter()
            .map(|(domain, addresses)| (domain.to_string(), addresses))
            .collect(),
    )
}

fn blackhole_dns_runtime(upstream: SocketAddr, lookup_timeout: Duration) -> DnsGeneration {
    let upstream_id = DnsUpstreamId::parse("blackhole").expect("upstream ID");
    let plan_id = DnsPlanId::parse("default").expect("plan ID");
    let mut plan = DnsPlanSpec::new(plan_id.clone(), vec![upstream_id.clone()]);
    plan.limits.lookup_timeout = lookup_timeout;
    let policy = CompiledDnsPolicy::compile(
        1,
        DnsPolicySpec {
            upstreams: vec![DnsUpstreamSpec::direct(
                upstream_id,
                DnsUpstreamEndpoint::Udp {
                    bootstrap: upstream,
                },
            )],
            outbound_capabilities: Vec::new(),
            plans: vec![plan],
            rules: Vec::new(),
            override_records: Vec::new(),
            synthetic_captures: Vec::new(),
            default_plan: plan_id,
        },
    )
    .expect("blackhole DNS policy");
    DnsGeneration::compile(Arc::new(policy)).expect("blackhole DNS generation")
}

struct TestDestinationPolicy {
    policy: ProductPolicyGeneration,
    principal: PrincipalId,
    inbound: InboundId,
}

impl TestDestinationPolicy {
    fn compile(routes: Vec<RouteRuleSpec>) -> Self {
        Self {
            policy: ProductPolicyGeneration::compile(9, routes).expect("test routing policy"),
            principal: PrincipalId::parse("test-peer").expect("test principal"),
            inbound: InboundId::parse("test-inbound").expect("test inbound"),
        }
    }
}

impl DestinationAuthorizer for TestDestinationPolicy {
    fn product_policy(&self) -> &ProductPolicyGeneration {
        &self.policy
    }

    fn flow(
        &self,
        network: Network,
        target: &ProtocolTarget,
    ) -> Result<Arc<FlowContext>, DestinationAuthorizationError> {
        Ok(Arc::new(FlowContext::without_source(
            network,
            target.clone(),
            self.principal.clone(),
            self.inbound.clone(),
        )))
    }
}

fn safe_destination_policy() -> TestDestinationPolicy {
    TestDestinationPolicy::compile(vec![RouteRuleSpec::new(
        RuleId::parse("default").expect("test route ID"),
        RouteMatchSpec::default(),
        RouteAction::allow(EgressAction::Direct, None, InitialDemand::Automatic),
    )])
}

#[derive(Default)]
struct RecordingTcpSocketConfigurator {
    attempts: std::sync::Mutex<Vec<(SocketAddr, SocketAddr)>>,
    reject_ipv6: bool,
}

impl RecordingTcpSocketConfigurator {
    fn attempts(&self) -> Vec<(SocketAddr, SocketAddr)> {
        self.attempts
            .lock()
            .expect("TCP socket attempt lock")
            .clone()
    }
}

impl crate::transport::NativeSocketConfigurator for RecordingTcpSocketConfigurator {
    fn configure_tcp(
        &self,
        socket: &tokio::net::TcpSocket,
        request: crate::transport::NativeSocketRequest,
    ) -> std::io::Result<()> {
        self.attempts
            .lock()
            .expect("TCP socket attempt lock")
            .push((request.remote_addr, socket.local_addr()?));
        if self.reject_ipv6 && request.remote_addr.is_ipv6() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "intentional test rejection of preferred IPv6 attempt",
            ));
        }
        Ok(())
    }

    fn configure_udp(
        &self,
        _socket: &std::net::UdpSocket,
        _request: crate::transport::NativeSocketRequest,
    ) -> std::io::Result<()> {
        Ok(())
    }
}

async fn ipv6_loopback_listener() -> TcpListener {
    TcpListener::bind(SocketAddr::from((Ipv6Addr::LOCALHOST, 0)))
        .await
        .expect("IPv6 loopback is required by this dual-family test")
}

fn spawn_tcp_accept(listener: TcpListener) {
    tokio::spawn(async move {
        let _accepted = listener.accept().await.expect("accept test connection");
    });
}

fn allow_restricted_destination_policy() -> TestDestinationPolicy {
    TestDestinationPolicy::compile(vec![RouteRuleSpec::new(
        RuleId::parse("default").expect("test route ID"),
        RouteMatchSpec::default(),
        RouteAction::allow_restricted(EgressAction::Direct, None, InitialDemand::Automatic),
    )])
}

fn scoped_loopback_policy(domain: &str, ports: &[u16]) -> TestDestinationPolicy {
    let matcher = RouteMatchSpec {
        domain_exact: vec![DomainName::parse(domain).expect("test route domain")],
        destination_cidrs: vec!["127.0.0.0/8".parse().expect("test route CIDR")],
        destination_ports: ports.iter().copied().map(PortRange::single).collect(),
        networks: vec![Network::Tcp, Network::Udp],
        ..RouteMatchSpec::default()
    };
    TestDestinationPolicy::compile(vec![
        RouteRuleSpec::new(
            RuleId::parse("allow-scoped-loopback").expect("test route ID"),
            matcher,
            RouteAction::allow_restricted(EgressAction::Direct, None, InitialDemand::Automatic),
        ),
        RouteRuleSpec::new(
            RuleId::parse("default-reject").expect("test route ID"),
            RouteMatchSpec::default(),
            RouteAction::reject(),
        ),
    ])
}

async fn connect_tcp(
    config: &OutboundConfig,
    dns: &DnsGeneration,
    target: &TargetAddr,
    timeout: Duration,
) -> Result<OutboundTcpStream, OutboundConnectError> {
    let policy = allow_restricted_destination_policy();
    super::connect_tcp(config, dns, None, &policy, target, timeout).await
}

async fn connect_udp(
    config: &OutboundConfig,
    dns: &DnsGeneration,
    target: &TargetAddr,
    timeout: Duration,
) -> Result<OutboundUdpSocket, OutboundConnectError> {
    let policy = allow_restricted_destination_policy();
    super::connect_udp(config, dns, None, &policy, target, timeout).await
}

#[test]
fn outbound_support_matrix_matches_protocol_semantics() {
    assert!(
        OutboundConfig::Direct
            .ensure_supports(TargetProtocol::Tcp)
            .is_ok()
    );
    assert!(
        OutboundConfig::Direct
            .ensure_supports(TargetProtocol::Udp)
            .is_ok()
    );
    let socks5 = OutboundConfig::Socks5(ProxyConfig::new(
        "127.0.0.1:1080".parse().expect("proxy"),
        None,
    ));
    assert!(socks5.ensure_supports(TargetProtocol::Tcp).is_ok());
    assert!(socks5.ensure_supports(TargetProtocol::Udp).is_ok());
    let http_connect = OutboundConfig::HttpConnect(ProxyConfig::new(
        "127.0.0.1:8080".parse().expect("proxy"),
        None,
    ));
    assert!(http_connect.ensure_supports(TargetProtocol::Tcp).is_ok());
    assert_eq!(
        http_connect.ensure_supports(TargetProtocol::Udp),
        Err(OutboundError::UdpNotSupported)
    );
}

#[test]
fn direct_source_bindings_select_only_the_explicit_destination_family() {
    let v4_remote = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    let v6_remote = IpAddr::V6("2001:db8::1".parse().expect("IPv6 remote"));
    let v4_source = Ipv4Addr::new(198, 51, 100, 2);
    let v6_source: Ipv6Addr = "2001:db8::2".parse().expect("IPv6 source");

    assert_eq!(
        OutboundConfig::Direct.source_binding_for(v4_remote),
        DirectSourceBinding::Default
    );
    assert_eq!(
        OutboundConfig::Direct.source_binding_for(v6_remote),
        DirectSourceBinding::Default
    );

    let legacy = OutboundConfig::BindSourceIp(IpAddr::V4(v4_source));
    assert_eq!(
        legacy.source_binding_for(v4_remote),
        DirectSourceBinding::Bound(IpAddr::V4(v4_source))
    );
    assert_eq!(
        legacy.source_binding_for(v6_remote),
        DirectSourceBinding::Ineligible
    );

    let dual = OutboundConfig::BindSourceIps {
        ipv4: Some(v4_source),
        ipv6: Some(v6_source),
    };
    assert_eq!(
        dual.source_binding_for(v4_remote),
        DirectSourceBinding::Bound(IpAddr::V4(v4_source))
    );
    assert_eq!(
        dual.source_binding_for(v6_remote),
        DirectSourceBinding::Bound(IpAddr::V6(v6_source))
    );

    let v6_only = OutboundConfig::BindSourceIps {
        ipv4: None,
        ipv6: Some(v6_source),
    };
    assert_eq!(
        v6_only.source_binding_for(v4_remote),
        DirectSourceBinding::Ineligible
    );
    assert_eq!(
        v6_only.source_binding_for(v6_remote),
        DirectSourceBinding::Bound(IpAddr::V6(v6_source))
    );
}

#[tokio::test]
async fn direct_dual_bind_tcp_prefers_first_dns_family_and_uses_its_source() {
    let v6_listener = ipv6_loopback_listener().await;
    let v6_target = v6_listener.local_addr().expect("IPv6 target address");
    let v4_listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("IPv4 target");
    let v4_target = v4_listener.local_addr().expect("IPv4 target address");
    spawn_tcp_accept(v6_listener);
    spawn_tcp_accept(v4_listener);

    let config = OutboundConfig::BindSourceIps {
        ipv4: Some(Ipv4Addr::LOCALHOST),
        ipv6: Some(Ipv6Addr::LOCALHOST),
    };
    for (addresses, expected_target, expected_source) in [
        (
            vec![v6_target, v4_target],
            v6_target,
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ),
        (
            vec![v4_target, v6_target],
            v4_target,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
        ),
    ] {
        let configurator = RecordingTcpSocketConfigurator::default();
        tokio::time::pause();
        let connect = super::connect_direct_tcp(
            &config,
            &addresses,
            tokio::time::Instant::now() + Duration::from_secs(2),
            &configurator,
        );
        tokio::pin!(connect);
        let first_poll = futures::poll!(connect.as_mut());
        let attempts = configurator.attempts();
        assert_eq!(
            attempts.len(),
            1,
            "the initial poll should configure only the DNS-preferred socket"
        );
        assert_eq!(attempts[0].0, expected_target);
        assert_eq!(attempts[0].1.ip(), expected_source);
        tokio::time::resume();

        let stream = match first_poll {
            std::task::Poll::Ready(result) => result.expect("preferred loopback target connects"),
            std::task::Poll::Pending => connect.await.expect("preferred loopback target connects"),
        };

        assert_eq!(stream.peer_addr().expect("peer address"), expected_target);
    }
}

#[tokio::test]
async fn direct_dual_bind_tcp_falls_back_after_preferred_socket_setup_fails() {
    drop(ipv6_loopback_listener().await);
    let v4_listener = TcpListener::bind("127.0.0.1:0").await.expect("IPv4 target");
    let v4_target = v4_listener.local_addr().expect("IPv4 target address");
    spawn_tcp_accept(v4_listener);
    let v6_target = SocketAddr::from((Ipv6Addr::LOCALHOST, v4_target.port()));
    let config = OutboundConfig::BindSourceIps {
        ipv4: Some(Ipv4Addr::LOCALHOST),
        ipv6: Some(Ipv6Addr::LOCALHOST),
    };
    let configurator = RecordingTcpSocketConfigurator {
        reject_ipv6: true,
        ..RecordingTcpSocketConfigurator::default()
    };

    let stream = super::connect_direct_tcp(
        &config,
        &[v6_target, v4_target],
        tokio::time::Instant::now() + Duration::from_secs(2),
        &configurator,
    )
    .await
    .expect("IPv4 fallback connects after preferred IPv6 setup fails");

    assert_eq!(stream.peer_addr().expect("peer address"), v4_target);
    let attempts = configurator.attempts();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].0, v6_target);
    assert_eq!(attempts[0].1.ip(), IpAddr::V6(Ipv6Addr::LOCALHOST));
    assert_eq!(attempts[1].0, v4_target);
    assert_eq!(attempts[1].1.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
}

#[tokio::test]
async fn direct_tcp_outbound_connects_to_target() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.expect("read");
        assert_eq!(&buf, b"ping");
        stream.write_all(b"pong").await.expect("write");
    });

    let config = OutboundConfig::Direct;
    let dns = test_dns_runtime();
    let mut stream = connect_tcp(&config, &dns, &TargetAddr::Ip(addr), Duration::from_secs(1))
        .await
        .expect("connect");
    stream.write_all(b"ping").await.expect("write");
    let mut buf = [0u8; 4];
    stream.read_exact(&mut buf).await.expect("read");

    assert_eq!(&buf, b"pong");
    server.await.expect("server");
}

#[tokio::test]
async fn direct_udp_outbound_connects_to_target() {
    let target = UdpSocket::bind("127.0.0.1:0").await.expect("target");
    let target_addr = target.local_addr().expect("target addr");
    let server = tokio::spawn(async move {
        let mut buf = [0u8; 16];
        let (len, peer) = target.recv_from(&mut buf).await.expect("recv");
        assert_eq!(&buf[..len], b"ping");
        target.send_to(b"pong", peer).await.expect("send");
    });

    let config = OutboundConfig::Direct;
    let dns = test_dns_runtime();
    let mut socket = connect_udp(
        &config,
        &dns,
        &TargetAddr::Ip(target_addr),
        Duration::from_secs(1),
    )
    .await
    .expect("connect");
    socket.send(b"ping").await.expect("send");
    let mut buf = [0u8; 16];
    let len = socket.recv(&mut buf).await.expect("recv");

    assert_eq!(&buf[..len], b"pong");
    server.await.expect("server");
}

#[tokio::test]
async fn proxy_host_resolution_obeys_explicit_dns_without_system_leakage() {
    let blackhole = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("blackhole resolver");
    let proxy_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("proxy listener");
    let config = OutboundConfig::Socks5(ProxyConfig::new(
        format!(
            "example.com:{}",
            proxy_listener.local_addr().expect("proxy address").port()
        )
        .parse()
        .expect("proxy endpoint"),
        None,
    ));
    let dns = blackhole_dns_runtime(
        blackhole.local_addr().expect("resolver address"),
        Duration::from_millis(40),
    );

    assert!(matches!(
        connect_tcp(
            &config,
            &dns,
            &TargetAddr::Ip("192.0.2.1:443".parse().expect("target")),
            Duration::from_secs(1),
        )
        .await,
        Err(OutboundConnectError::Dns(DnsRuntimeError::Timeout { domain, .. }))
            if domain.as_str() == "example.com"
    ));
}

#[tokio::test]
async fn proxy_transaction_deadline_includes_proxy_dns_resolution() {
    let blackhole = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("blackhole resolver");
    let config = OutboundConfig::Socks5(ProxyConfig::new(
        "example.com:1080".parse().expect("proxy endpoint"),
        None,
    ));
    let dns = blackhole_dns_runtime(
        blackhole.local_addr().expect("resolver address"),
        Duration::from_secs(2),
    );

    let error = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Ip("192.0.2.1:443".parse().expect("target")),
        Duration::from_millis(30),
    )
    .await
    .expect_err("proxy DNS must share outbound deadline");

    assert!(
        matches!(error, OutboundConnectError::ProxyTimeout),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn socks5_udp_outbound_builds_udp_association() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let target = TargetAddr::Domain {
        host: "example.com".to_string(),
        port: 53,
    };
    let expected_target = target.clone();
    let credentials = ProxyCredentials::new("alice".to_string(), "udp-password".to_string())
        .expect("credentials");
    let expected_auth = socks5::username_password_request(&credentials);
    let (release_control, control_released) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut greeting = [0u8; 3];
        stream.read_exact(&mut greeting).await.expect("greeting");
        assert_eq!(greeting, socks5::username_password_greeting());
        stream.write_all(&[0x05, 0x02]).await.expect("method");
        let mut auth = vec![0u8; expected_auth.len()];
        stream.read_exact(&mut auth).await.expect("auth");
        assert_eq!(auth, expected_auth);
        stream.write_all(&[0x01, 0x00]).await.expect("auth reply");

        let mut request = [0u8; 10];
        stream.read_exact(&mut request).await.expect("request");
        assert_eq!(
            request.as_slice(),
            socks5::udp_associate_request("0.0.0.0:0".parse().expect("addr"))
                .expect("expected request")
        );

        let relay = UdpSocket::bind("127.0.0.1:0").await.expect("relay bind");
        let relay_addr = relay.local_addr().expect("relay addr");
        stream
            .write_all(&ingress_socks5::connect_reply(
                ingress_socks5::Socks5Reply::Succeeded,
                relay_addr,
            ))
            .await
            .expect("reply");

        let mut packet = [0u8; 512];
        let (len, peer) = relay.recv_from(&mut packet).await.expect("relay recv");
        let (datagram, consumed) =
            ingress_socks5::parse_udp_datagram(&packet[..len]).expect("udp packet");
        assert_eq!(consumed, len);
        assert_eq!(datagram.target, expected_target);
        assert_eq!(&datagram.payload[..], b"ping");

        let response_target = TargetAddr::Ip(test_resolved_addr(53));
        let response =
            ingress_socks5::udp_datagram(&response_target, b"pong").expect("response packet");
        relay.send_to(&response, peer).await.expect("relay send");
        control_released.await.expect("client consumed response");
    });

    let config = OutboundConfig::Socks5(ProxyConfig::new(proxy, Some(credentials)));
    let dns = static_dns_runtime([]);
    let mut socket = connect_udp(&config, &dns, &target, Duration::from_secs(1))
        .await
        .expect("connect");
    socket.send(b"ping").await.expect("send");
    let mut buf = [0u8; 16];
    let len = socket.recv(&mut buf).await.expect("recv");

    assert_eq!(&buf[..len], b"pong");
    release_control.send(()).expect("release proxy control");
    server.await.expect("server");
}

async fn socks5_udp_association_with_control_eof() -> (Socks5UdpAssociation, UdpSocket) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
    let proxy = ProxyConfig::new(
        listener
            .local_addr()
            .expect("proxy address")
            .to_string()
            .parse()
            .expect("proxy endpoint"),
        None,
    );
    let target = TargetAddr::Domain {
        host: "example.com".to_string(),
        port: 53,
    };
    let server = async {
        let (mut control, _) = listener.accept().await.expect("proxy accept");
        let mut greeting = [0; 3];
        control.read_exact(&mut greeting).await.expect("greeting");
        assert_eq!(greeting, socks5::no_auth_greeting());
        control.write_all(&[0x05, 0x00]).await.expect("method");
        let mut request = [0; 10];
        control
            .read_exact(&mut request)
            .await
            .expect("associate request");
        assert_eq!(
            request.as_slice(),
            socks5::udp_associate_request("0.0.0.0:0".parse().expect("client endpoint"))
                .expect("expected association")
        );
        let relay = UdpSocket::bind("127.0.0.1:0").await.expect("relay bind");
        control
            .write_all(&ingress_socks5::connect_reply(
                ingress_socks5::Socks5Reply::Succeeded,
                relay.local_addr().expect("relay address"),
            ))
            .await
            .expect("associate reply");
        (control, relay)
    };
    let config = OutboundConfig::Socks5(proxy);
    let dns = static_dns_runtime([]);
    let ((mut control, relay), opened) = tokio::join!(
        server,
        connect_udp(&config, &dns, &target, Duration::from_secs(2)),
    );
    let OutboundUdpSocket::Socks5(mut association) = opened.expect("association opens") else {
        panic!("expected SOCKS5 association");
    };

    // Prove normal bidirectional UDP while the same control connection is live.
    association.send(b"live-request").await.expect("live send");
    let mut packet = [0; 512];
    let (len, peer) = relay.recv_from(&mut packet).await.expect("proxy datagram");
    let (datagram, consumed) =
        ingress_socks5::parse_udp_datagram(&packet[..len]).expect("request datagram");
    assert_eq!(consumed, len);
    assert_eq!(datagram.target, target);
    assert_eq!(&datagram.payload[..], b"live-request");
    relay
        .send_to(
            &ingress_socks5::udp_datagram(&target, b"live-response").expect("response"),
            peer,
        )
        .await
        .expect("proxy response");
    let mut response = [0; 32];
    let len = association.recv(&mut response).await.expect("live receive");
    assert_eq!(&response[..len], b"live-response");

    control.shutdown().await.expect("proxy sends control FIN");
    let mut probe = [0; 1];
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(2),
            association._control.peek(&mut probe)
        )
        .await
        .expect("control FIN arrives")
        .expect("control peek"),
        0,
        "observe actual control EOF without consuming it before testing UDP"
    );
    // Keep the shared UDP endpoint bound: no ICMP failure may mask lost control ownership.
    (association, relay)
}

#[tokio::test]
async fn socks5_udp_control_eof_terminates_receive() {
    let (mut association, _relay) = socks5_udp_association_with_control_eof().await;
    let mut response = [0; 32];
    let receive = association.recv(&mut response);
    tokio::pin!(receive);
    let outcome = futures::poll!(&mut receive);
    assert!(
        matches!(outcome, Poll::Ready(Err(OutboundConnectError::Io(ref error)))
            if error.kind() == std::io::ErrorKind::UnexpectedEof),
        "control EOF must terminate a receive even while the UDP endpoint is open: {outcome:?}"
    );
}

#[tokio::test]
async fn socks5_udp_control_eof_terminates_send() {
    let (mut association, relay) = socks5_udp_association_with_control_eof().await;
    let send = association.send(b"expired-request");
    tokio::pin!(send);
    let outcome = futures::poll!(&mut send);
    assert!(
        matches!(outcome, Poll::Ready(Err(OutboundConnectError::Io(ref error)))
            if error.kind() == std::io::ErrorKind::UnexpectedEof),
        "control EOF must reject a send to the expired association: {outcome:?}"
    );
    let mut packet = [0; 512];
    assert_eq!(
        relay
            .try_recv_from(&mut packet)
            .expect_err("no expired datagram")
            .kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn socks5_tcp_preserves_domain_unless_policy_requires_ip_evidence() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut greeting = [0u8; 3];
        stream.read_exact(&mut greeting).await.expect("greeting");
        assert_eq!(greeting, socks5::no_auth_greeting());
        stream.write_all(&[0x05, 0x00]).await.expect("method");

        let expected = socks5::connect_request(&TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        })
        .expect("expected request");
        let mut request = vec![0u8; expected.len()];
        stream.read_exact(&mut request).await.expect("request");
        assert_eq!(request, expected);
        stream
            .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .expect("reply");

        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.expect("payload read");
        assert_eq!(&buf, b"ping");
        stream.write_all(b"pong").await.expect("payload write");
        drop(stream);

        let (mut stream, _) = listener.accept().await.expect("second accept");
        stream.read_exact(&mut greeting).await.expect("greeting");
        assert_eq!(greeting, socks5::no_auth_greeting());
        stream.write_all(&[0x05, 0x00]).await.expect("method");
        let expected = socks5::connect_request(&TargetAddr::Ip(
            "127.0.0.1:443".parse().expect("authorized literal"),
        ))
        .expect("expected literal request");
        let mut request = vec![0u8; expected.len()];
        stream.read_exact(&mut request).await.expect("request");
        assert_eq!(
            request, expected,
            "IP-dependent ACL policy must resolve before proxy delegation"
        );
        stream
            .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .expect("reply");
        stream.read_exact(&mut buf).await.expect("payload read");
        assert_eq!(&buf, b"ping");
        stream.write_all(b"pong").await.expect("payload write");
    });

    let config = OutboundConfig::Socks5(ProxyConfig::new(proxy, None));
    let dns = static_dns_runtime([]);
    let mut stream = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        },
        Duration::from_secs(1),
    )
    .await
    .expect("connect");
    stream.write_all(b"ping").await.expect("payload write");
    let mut buf = [0u8; 4];
    stream.read_exact(&mut buf).await.expect("payload read");

    assert_eq!(&buf, b"pong");
    drop(stream);

    let resolved_dns = static_dns_runtime([("example.com", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])]);
    let resolved_policy = scoped_loopback_policy("example.com", &[443]);
    let target = TargetAddr::Domain {
        host: "example.com".to_string(),
        port: 443,
    };
    let mut stream = super::connect_tcp(
        &config,
        &resolved_dns,
        None,
        &resolved_policy,
        &target,
        Duration::from_secs(1),
    )
    .await
    .expect("policy-driven resolution");
    stream.write_all(b"ping").await.expect("payload write");
    stream.read_exact(&mut buf).await.expect("payload read");
    assert_eq!(&buf, b"pong");
    server.await.expect("server");
}

#[tokio::test]
async fn http_connect_tcp_outbound_builds_connect_tunnel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut request = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            stream.read_exact(&mut byte).await.expect("request byte");
            request.push(byte[0]);
            if request.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        assert_eq!(
            request,
            http_connect::connect_request(
                &TargetAddr::Domain {
                    host: "example.com".to_string(),
                    port: 443,
                },
                None,
                None,
            )
            .expect("expected request")
        );
        stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .expect("reply");

        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).await.expect("payload read");
        assert_eq!(&buf, b"ping");
        stream.write_all(b"pong").await.expect("payload write");
    });

    let config = OutboundConfig::HttpConnect(ProxyConfig::new(proxy, None));
    let dns = static_dns_runtime([]);
    let mut stream = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        },
        Duration::from_secs(1),
    )
    .await
    .expect("connect");
    stream.write_all(b"ping").await.expect("payload write");
    let mut buf = [0u8; 4];
    stream.read_exact(&mut buf).await.expect("payload read");

    assert_eq!(&buf, b"pong");
    server.await.expect("server");
}

#[tokio::test]
async fn https_connect_authenticates_proxy_name_and_builds_basic_tunnel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let credentials = ProxyCredentials::new("alice".to_string(), "https-password".to_string())
        .expect("credentials");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut stream = tokio_rustls::TlsAcceptor::from(Arc::new(test_https_server_config()))
            .accept(stream)
            .await
            .expect("TLS accept");
        let mut request = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            stream.read_exact(&mut byte).await.expect("request byte");
            request.push(byte[0]);
            assert!(request.len() <= 16 * 1024);
            if request.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let request = String::from_utf8(request).expect("request text");
        assert!(request.starts_with("CONNECT example.com:443 HTTP/1.1\r\n"));
        assert!(request.contains("Proxy-Authorization: Basic YWxpY2U6aHR0cHMtcGFzc3dvcmQ=\r\n"));
        stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .expect("reply");
        let mut payload = [0u8; 4];
        stream.read_exact(&mut payload).await.expect("payload");
        assert_eq!(&payload, b"ping");
        stream.write_all(b"pong").await.expect("response");
    });

    let config = OutboundConfig::HttpsConnect(Box::new(test_https_proxy_config(
        proxy,
        "mptunnel.test",
        Some(credentials),
    )));
    let dns = static_dns_runtime([]);
    let mut stream = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        },
        Duration::from_secs(2),
    )
    .await
    .expect("HTTPS CONNECT");
    stream.write_all(b"ping").await.expect("payload write");
    let mut payload = [0u8; 4];
    stream.read_exact(&mut payload).await.expect("payload read");

    assert_eq!(&payload, b"pong");
    server.await.expect("server");
}

#[tokio::test]
async fn https_connect_rejects_certificate_for_wrong_proxy_name() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let _ = tokio_rustls::TlsAcceptor::from(Arc::new(test_https_server_config()))
            .accept(stream)
            .await;
    });
    let config = OutboundConfig::HttpsConnect(Box::new(test_https_proxy_config(
        proxy,
        "wrong-name.test",
        None,
    )));
    let dns = static_dns_runtime([]);

    let error = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        },
        Duration::from_secs(2),
    )
    .await
    .expect_err("wrong proxy identity must fail");

    assert!(matches!(error, OutboundConnectError::Io(_)));
    assert!(!error.to_string().contains("https-password"));
    server.await.expect("server");
}

#[tokio::test]
async fn proxy_handshake_timeout_bounds_silent_http_proxy() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.expect("accept");
        std::future::pending::<()>().await;
    });
    let config = OutboundConfig::HttpConnect(ProxyConfig::new(proxy, None));
    let dns = static_dns_runtime([]);

    let error = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        },
        Duration::from_millis(40),
    )
    .await
    .expect_err("silent proxy must time out");

    assert!(matches!(error, OutboundConnectError::ProxyTimeout));
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn http_proxy_response_headers_are_strictly_bounded() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy: Endpoint = listener
        .local_addr()
        .expect("addr")
        .to_string()
        .parse()
        .expect("proxy");
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut request = Vec::new();
        let mut byte = [0u8; 1];
        while !request.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.expect("request");
            request.push(byte[0]);
        }
        stream
            .write_all(&vec![b'a'; MAX_HTTP_CONNECT_RESPONSE_BYTES])
            .await
            .expect("oversized response");
    });
    let config = OutboundConfig::HttpConnect(ProxyConfig::new(proxy, None));
    let dns = static_dns_runtime([]);

    let error = connect_tcp(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "example.com".to_string(),
            port: 443,
        },
        Duration::from_secs(2),
    )
    .await
    .expect_err("oversized proxy headers");

    assert!(matches!(error, OutboundConnectError::InvalidProxyResponse));
    server.await.expect("server");
}

#[tokio::test]
async fn safe_default_blocks_literal_pivot_before_tcp_or_udp_proxy_connector() {
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy bind");
    let proxy = ProxyConfig::new(
        proxy_listener
            .local_addr()
            .expect("proxy address")
            .to_string()
            .parse()
            .expect("proxy endpoint"),
        None,
    );
    let config = OutboundConfig::Socks5(proxy);
    let dns = static_dns_runtime([]);
    let policy = safe_destination_policy();
    let target = TargetAddr::Ip("127.0.0.1:443".parse().expect("target"));

    for result in [
        super::connect_tcp(
            &config,
            &dns,
            None,
            &policy,
            &target,
            Duration::from_secs(1),
        )
        .await
        .map(|_| ()),
        super::connect_udp(
            &config,
            &dns,
            None,
            &policy,
            &target,
            Duration::from_secs(1),
        )
        .await
        .map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(OutboundConnectError::DestinationAuthorization(
                DestinationAuthorizationError::Policy(
                    crate::product::RouteAuthorizationError::RestrictedAddress { .. }
                )
            ))
        ));
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(30), proxy_listener.accept())
            .await
            .is_err(),
        "a denied target must not invoke even the configured proxy connector"
    );
}

async fn connect_webhook_target(
    config: &OutboundConfig,
    dns: &DnsGeneration,
    target: &TargetAddr,
    resolution: TargetResolutionMode,
) -> Result<OutboundTcpStream, OutboundConnectError> {
    super::connect_tcp_webhook_target_with_configurator(
        config,
        dns,
        None,
        target,
        resolution,
        tokio::time::Instant::now() + Duration::from_secs(2),
        &crate::transport::SystemNativeSocketConfigurator,
    )
    .await
}

#[tokio::test]
async fn webhook_native_full_resolve_uses_configured_dns_and_opens_target() {
    let target_listener = TcpListener::bind("127.0.0.1:0").await.expect("target");
    let target_addr = target_listener.local_addr().expect("target address");
    let server = tokio::spawn(async move {
        let (mut stream, _) = target_listener.accept().await.expect("accept target");
        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.expect("request");
        assert_eq!(&request, b"ping");
        stream.write_all(b"pong").await.expect("response");
    });
    let dns = static_dns_runtime([("hook.example", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])]);
    let mut stream = connect_webhook_target(
        &OutboundConfig::Direct,
        &dns,
        &TargetAddr::Domain {
            host: "hook.example".to_owned(),
            port: target_addr.port(),
        },
        TargetResolutionMode::FullResolve,
    )
    .await
    .expect("native webhook target opens");
    stream.write_all(b"ping").await.expect("request write");
    let mut response = [0u8; 4];
    stream
        .read_exact(&mut response)
        .await
        .expect("response read");
    assert_eq!(&response, b"pong");
    server.await.expect("target server");
}

#[tokio::test]
async fn webhook_socks5_as_is_preserves_domain_for_proxy_resolution() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy");
    let proxy: Endpoint = listener.local_addr().unwrap().to_string().parse().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept proxy");
        let mut greeting = [0u8; 3];
        stream.read_exact(&mut greeting).await.expect("greeting");
        assert_eq!(greeting, socks5::no_auth_greeting());
        stream.write_all(&[0x05, 0x00]).await.expect("method reply");
        let expected = socks5::connect_request(&TargetAddr::Domain {
            host: "hook.example".to_owned(),
            port: 443,
        })
        .expect("expected domain request");
        let mut request = vec![0u8; expected.len()];
        stream
            .read_exact(&mut request)
            .await
            .expect("connect request");
        assert_eq!(request, expected);
        stream
            .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .expect("connect reply");
        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.expect("payload");
        assert_eq!(&request, b"ping");
        stream.write_all(b"pong").await.expect("response");
    });
    let config = OutboundConfig::Socks5(ProxyConfig::new(proxy, None));
    let dns = static_dns_runtime([]);
    let mut stream = connect_webhook_target(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "hook.example".to_owned(),
            port: 443,
        },
        TargetResolutionMode::AsIs,
    )
    .await
    .expect("SOCKS5 webhook target opens");
    stream.write_all(b"ping").await.expect("payload write");
    let mut response = [0u8; 4];
    stream
        .read_exact(&mut response)
        .await
        .expect("response read");
    assert_eq!(&response, b"pong");
    server.await.expect("proxy server");
}

#[tokio::test]
async fn webhook_http_connect_as_is_preserves_domain_for_proxy_resolution() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("proxy");
    let proxy: Endpoint = listener.local_addr().unwrap().to_string().parse().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept proxy");
        let mut request = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            stream.read_exact(&mut byte).await.expect("CONNECT header");
            request.push(byte[0]);
            if request.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        assert_eq!(
            request,
            http_connect::connect_request(
                &TargetAddr::Domain {
                    host: "hook.example".to_owned(),
                    port: 443,
                },
                None,
                None,
            )
            .expect("expected CONNECT request")
        );
        stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .expect("CONNECT response");
        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.expect("payload");
        assert_eq!(&request, b"ping");
        stream.write_all(b"pong").await.expect("response");
    });
    let config = OutboundConfig::HttpConnect(ProxyConfig::new(proxy, None));
    let dns = static_dns_runtime([]);
    let mut stream = connect_webhook_target(
        &config,
        &dns,
        &TargetAddr::Domain {
            host: "hook.example".to_owned(),
            port: 443,
        },
        TargetResolutionMode::AsIs,
    )
    .await
    .expect("HTTP CONNECT webhook target opens");
    stream.write_all(b"ping").await.expect("payload write");
    let mut response = [0u8; 4];
    stream
        .read_exact(&mut response)
        .await
        .expect("response read");
    assert_eq!(&response, b"pong");
    server.await.expect("proxy server");
}

#[tokio::test]
async fn mixed_public_and_loopback_dns_answer_fails_closed_before_any_dial() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("target bind");
    let port = listener.local_addr().expect("target address").port();
    let dns = static_dns_runtime([(
        "mixed.test",
        vec![
            "93.184.216.34".parse().expect("public answer"),
            IpAddr::V4(Ipv4Addr::LOCALHOST),
        ],
    )]);
    let target = TargetAddr::Domain {
        host: "mixed.test".to_string(),
        port,
    };
    let error = super::connect_tcp(
        &OutboundConfig::Direct,
        &dns,
        None,
        &safe_destination_policy(),
        &target,
        Duration::from_secs(1),
    )
    .await
    .expect_err("one denied DNS answer must deny the complete answer set");

    assert!(matches!(
        error,
        OutboundConnectError::DestinationAuthorization(DestinationAuthorizationError::Policy(
            crate::product::RouteAuthorizationError::RestrictedAddress { .. }
        ))
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err(),
        "no authorized or denied DNS answer may be dialed after mixed-answer denial"
    );
}

#[tokio::test]
async fn scoped_lan_override_authorizes_matching_domain_port_for_tcp_and_udp() {
    let tcp_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("TCP target bind");
    let tcp_port = tcp_listener
        .local_addr()
        .expect("TCP target address")
        .port();
    let udp_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("UDP target bind");
    let udp_port = udp_socket.local_addr().expect("UDP target address").port();
    let dns = static_dns_runtime([("lan.test", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])]);
    // TCP and UDP each ask their own socket namespace for an available port.
    // Equal numeric results would still be independent allocations, so the
    // proof binds each protocol target to its own socket instead of comparing
    // the two numbers.
    let policy = scoped_loopback_policy("lan.test", &[tcp_port, udp_port]);
    let tcp_target = TargetAddr::Domain {
        host: "lan.test".to_string(),
        port: tcp_port,
    };
    let udp_target = TargetAddr::Domain {
        host: "lan.test".to_string(),
        port: udp_port,
    };

    let tcp_authorization = policy
        .begin(Network::Tcp, &tcp_target)
        .expect("matching TCP domain and port enter scoped policy");
    assert_eq!(tcp_authorization.flow().network(), Network::Tcp);
    assert_eq!(tcp_authorization.flow().target().port().get(), tcp_port);
    let tcp_targets = policy
        .authorize_addresses(tcp_authorization, &[IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .expect("TCP-scoped rule authorizes loopback answer");
    assert_eq!(tcp_targets.len(), 1);
    assert_eq!(
        tcp_targets[0].permit().rule_id().as_str(),
        "allow-scoped-loopback"
    );

    let udp_authorization = policy
        .begin(Network::Udp, &udp_target)
        .expect("matching UDP domain and port enter scoped policy");
    assert_eq!(udp_authorization.flow().network(), Network::Udp);
    assert_eq!(udp_authorization.flow().target().port().get(), udp_port);
    let udp_targets = policy
        .authorize_addresses(udp_authorization, &[IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .expect("UDP-scoped rule authorizes loopback answer");
    assert_eq!(udp_targets.len(), 1);
    assert_eq!(
        udp_targets[0].permit().rule_id().as_str(),
        "allow-scoped-loopback"
    );

    let tcp_server = tokio::spawn(async move {
        let (mut stream, _) = tcp_listener.accept().await.expect("TCP accept");
        let mut request = [0u8; 4];
        stream.read_exact(&mut request).await.expect("TCP read");
        assert_eq!(&request, b"ping");
        stream.write_all(b"pong").await.expect("TCP write");
    });
    let udp_server = tokio::spawn(async move {
        let mut request = [0u8; 4];
        let (len, peer) = udp_socket
            .recv_from(&mut request)
            .await
            .expect("UDP receive");
        assert_eq!(&request[..len], b"ping");
        udp_socket.send_to(b"pong", peer).await.expect("UDP reply");
    });

    let mut tcp = super::connect_tcp(
        &OutboundConfig::Direct,
        &dns,
        None,
        &policy,
        &tcp_target,
        Duration::from_secs(1),
    )
    .await
    .expect("scoped TCP authorization");
    tcp.write_all(b"ping").await.expect("TCP request");
    let mut response = [0u8; 4];
    tcp.read_exact(&mut response).await.expect("TCP response");
    assert_eq!(&response, b"pong");

    let mut udp = super::connect_udp(
        &OutboundConfig::Direct,
        &dns,
        None,
        &policy,
        &udp_target,
        Duration::from_secs(1),
    )
    .await
    .expect("scoped UDP authorization");
    udp.send(b"ping").await.expect("UDP request");
    let len = udp.recv(&mut response).await.expect("UDP response");
    assert_eq!(&response[..len], b"pong");

    tcp_server.await.expect("TCP server");
    udp_server.await.expect("UDP server");
}

#[tokio::test]
async fn split_direct_udp_directions_preserve_one_socket_with_pending_receive() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let local = socket.local_addr().unwrap();
    socket.connect(target.local_addr().unwrap()).await.unwrap();
    let mut outbound = OutboundUdpSocket::Direct(socket);
    let (send, mut receive, control) = outbound.split_io();
    let mut response = [0; 32];
    let mut receiving = Box::pin(receive.recv(&mut response));
    assert!(futures::poll!(&mut receiving).is_pending());
    send.send(b"request").await.unwrap();
    let mut packet = [0; 32];
    let (len, peer) = target.recv_from(&mut packet).await.unwrap();
    assert_eq!(peer, local);
    assert_eq!(&packet[..len], b"request");
    target.send_to(b"response", peer).await.unwrap();
    let len = tokio::time::timeout(Duration::from_secs(1), receiving)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&response[..len], b"response");
    let mut terminal = Box::pin(control.closed());
    assert!(
        futures::poll!(&mut terminal).is_pending(),
        "Direct UDP has no separate proxy-control owner"
    );
}

#[tokio::test]
async fn split_socks5_control_eof_precedes_ready_send_and_pending_receive() {
    let (association, relay) = socks5_udp_association_with_control_eof().await;
    let mut outbound = OutboundUdpSocket::Socks5(association);
    let (send, mut receive, control) = outbound.split_io();
    let mut packet = [0; 512];
    let mut receiving = Box::pin(receive.recv(&mut packet));
    assert!(futures::poll!(&mut receiving).is_pending());
    // Exactly the worker's outer terminal-first arbitration: only one control
    // observer, and neither half privately races another control reader.
    let result = tokio::select! {
        biased;
        error = control.closed() => Err(error),
        result = send.send(b"expired-request") => result,
        result = &mut receiving => result,
    };
    assert!(matches!(result, Err(OutboundConnectError::Io(error))
        if error.kind() == std::io::ErrorKind::UnexpectedEof));
    drop(receiving);
    assert_eq!(
        relay.try_recv_from(&mut packet).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
