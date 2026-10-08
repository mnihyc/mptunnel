use super::*;
use crate::config::ProductPolicyConfig;
use crate::outbound::OutboundConfig;
use crate::product::{
    EgressAction, InboundId, InitialDemand, RouteAction, RouteMatchSpec, RouteRuleSpec, RuleId,
};
use crate::runtime::outbound_registry::{RuntimeOutboundLeaf, RuntimeOutboundRegistry};
use crate::runtime::path::commands::{
    ReliablePathCommand, recv_reliable_path_command, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_command,
};
use crate::runtime::path::{
    ServerDatagramOpenFailure, ServerDatagramRequest, ServerDatagramSendOutcome,
};
use crate::runtime::stream::ServerReliableStreamRegistry;
use crate::runtime::telemetry::RuntimeTelemetry;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use tokio::net::UdpSocket;
use tokio::sync::oneshot;

struct TestServerDatagramPort {
    inner: ServerDatagramPort,
    service: Arc<ServerDatagramService>,
    reliable_streams: crate::runtime::path::ServerStreamPort,
    carriers: Mutex<HashMap<SessionId, crate::runtime::path::ServerCarrierPathRegistration>>,
}

// Only fixture inputs; the helper below mints an actual authority-bearing
// request from a retained authenticated registration and this exact sender.
struct TestServerDatagramOpenRequest {
    session_id: SessionId,
    flow_id: DatagramFlowId,
    principal_permit: crate::product::PrincipalPermit,
    target: TargetAddr,
    commands: crate::runtime::path::commands::ReliablePathCommandSender,
}

struct TestResponseAuthority {
    owner: ServerStreamPort,
    registration: crate::runtime::path::ServerCarrierPathRegistration,
    flow: ServerDatagramFlowAuthority,
}

impl TestResponseAuthority {
    fn new(flow_id: DatagramFlowId, incarnation: Arc<()>, retired: Arc<AtomicBool>) -> Self {
        let owner = Arc::new(ServerReliableStreamRegistry::new(8)).path_port();
        let session_id = SessionId(969);
        let registration = owner
            .register_carrier_path_with_observed_peer_and_authority(
                session_id,
                crate::protocol::UnderlayProtocol::Udp,
                crate::protocol::PathId(0),
                crate::protocol::ConfiguredMemberSlot(0),
                crate::runtime::path::ServerLocalPathProperties::default(),
                crate::protocol::PathUsage::Available,
                1,
                crate::product::PrincipalPermit::for_test("test-peer"),
                crate::runtime::path::ServerCarrierPeer::fixed(
                    "203.0.113.7:51000".parse().unwrap(),
                ),
                None,
            )
            .unwrap();
        let flow = ServerDatagramFlowAuthority::for_slot(
            &owner,
            session_id,
            flow_id,
            incarnation,
            retired,
            registration.session_retirement(),
            owner.session_execution_domain(session_id).unwrap(),
        )
        .unwrap();
        Self {
            owner,
            registration,
            flow,
        }
    }

    fn route(
        &self,
        commands: ReliablePathCommandSender,
        attachment: &Arc<crate::runtime::path::ServerDatagramAttachmentLifetime>,
    ) -> ServerDatagramResponseRoute {
        self.owner
            .datagram_carrier_for_test(&self.registration, commands)
            .bind_flow(&self.flow, attachment)
            .unwrap()
    }
}

impl TestServerDatagramPort {
    async fn open(
        &self,
        request: TestServerDatagramOpenRequest,
    ) -> Result<AcceptedServerDatagramFlow, ServerDatagramOpenError> {
        let registration = {
            let mut carriers = self.carriers.lock().expect("test carrier registry");
            carriers
                .entry(request.session_id)
                .or_insert_with(|| {
                    self.reliable_streams
                        .register_carrier_path_with_observed_peer_and_authority(
                            request.session_id,
                            crate::protocol::UnderlayProtocol::Udp,
                            crate::protocol::PathId(0),
                            crate::protocol::ConfiguredMemberSlot(0),
                            crate::runtime::path::ServerLocalPathProperties::default(),
                            crate::protocol::PathUsage::Available,
                            1,
                            request.principal_permit.clone(),
                            crate::runtime::path::ServerCarrierPeer::fixed(
                                "203.0.113.7:51000"
                                    .parse()
                                    .expect("authenticated test carrier peer"),
                            ),
                            Some(Arc::from("test-quic")),
                        )
                        .expect("register authenticated test carrier")
                })
                .clone()
        };
        let carrier = self
            .reliable_streams
            .datagram_carrier_for_test(&registration, request.commands);
        let opening = carrier
            .open_request(request.flow_id, request.target)
            .map_err(ServerDatagramOpenError::new)?;
        // Registration stays strongly owned by the fixture and this pending
        // call; cancelling one waiter never invents a replacement authority.
        self.inner.open(opening).await
    }
}

fn test_server_datagram_port(telemetry: RuntimeTelemetry) -> TestServerDatagramPort {
    test_server_datagram_port_with_retention(telemetry, Duration::from_secs(60))
}

fn test_server_datagram_port_with_retention(
    telemetry: RuntimeTelemetry,
    retention: Duration,
) -> TestServerDatagramPort {
    test_server_datagram_port_with_lifetimes(telemetry, retention, None, MuxLimits::default())
}

fn test_server_datagram_port_with_limits(
    telemetry: RuntimeTelemetry,
    retention: Duration,
    mux_limits: MuxLimits,
) -> TestServerDatagramPort {
    test_server_datagram_port_with_lifetimes(telemetry, retention, None, mux_limits)
}

fn test_server_datagram_port_with_lifetimes(
    telemetry: RuntimeTelemetry,
    retention: Duration,
    flow_idle_timeout: Option<Duration>,
    mux_limits: MuxLimits,
) -> TestServerDatagramPort {
    test_server_datagram_port_with_outbound(
        telemetry,
        retention,
        flow_idle_timeout,
        mux_limits,
        OutboundConfig::Direct,
    )
}

fn test_server_datagram_port_with_outbound(
    telemetry: RuntimeTelemetry,
    retention: Duration,
    flow_idle_timeout: Option<Duration>,
    mux_limits: MuxLimits,
    outbound: OutboundConfig,
) -> TestServerDatagramPort {
    test_server_datagram_port_with_policy(
        telemetry,
        retention,
        flow_idle_timeout,
        mux_limits,
        outbound,
        None,
    )
}

fn test_server_datagram_port_with_policy(
    telemetry: RuntimeTelemetry,
    retention: Duration,
    flow_idle_timeout: Option<Duration>,
    mux_limits: MuxLimits,
    outbound: OutboundConfig,
    policy: Option<RouteAction>,
) -> TestServerDatagramPort {
    let id = crate::product::OutboundId::parse("test-direct").expect("outbound");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: id.clone(),
            config: outbound,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                policy.unwrap_or_else(|| {
                    RouteAction::allow_restricted(
                        EgressAction::Outbound(id),
                        None,
                        InitialDemand::Automatic,
                    )
                }),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let reliable_streams = Arc::new(ServerReliableStreamRegistry::new(8)).path_port();
    let service = Arc::new(ServerDatagramService::new(ServerDatagramServiceConfig {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        session_retention_timeout: retention,
        flow_idle_timeout,
        mux_limits,
        reliable_streams: reliable_streams.clone(),
        telemetry,
    }));
    let inner = ServerDatagramPort::new(service.clone());
    TestServerDatagramPort {
        inner,
        service,
        reliable_streams,
        carriers: Mutex::new(HashMap::new()),
    }
}

#[tokio::test]
async fn product_idle_retirement_bypasses_full_route_queue_and_releases_flow() {
    let telemetry = RuntimeTelemetry::new(4);
    let datagrams = test_server_datagram_port_with_lifetimes(
        telemetry.clone(),
        Duration::from_secs(60),
        Some(Duration::from_millis(100)),
        MuxLimits::default(),
    );
    let session_id = SessionId(70);
    let flow_id = DatagramFlowId(71);
    let mut attachments = Vec::new();
    for route_index in 0..3_u64 {
        let (commands, command_rx) = reliable_path_command_channels(1);
        let filler_id = DatagramId(72 + route_index);
        commands
            .try_enqueue_admitted_frame(
                Frame::DatagramData {
                    flow_id: DatagramFlowId(700 + route_index),
                    datagram_id: filler_id,
                    ttl_ms: 1_000,
                    payload: Bytes::from_static(b"queue-filler"),
                },
                TrafficClass::RealtimeDatagram,
            )
            .expect("fill an attachment's bounded queue before Product expiry");
        let flow = datagrams
            .open(TestServerDatagramOpenRequest {
                principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
                session_id,
                flow_id,
                target: TargetAddr::Ip("127.0.0.1:9".parse().expect("target")),
                commands,
            })
            .await
            .expect("attach a carrier route to the logical UDP flow");
        attachments.push((flow, command_rx, filler_id));
    }

    await_active_datagram_flows(&telemetry, 0, "Product-idle flow remained active").await;
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.flows.completed, 1);
    assert_eq!(snapshot.datagram.flows.failed, 0);

    for (route_index, (flow, command_rx, _)) in attachments.iter_mut().enumerate() {
        assert_eq!(
            flow.send(ServerDatagramRequest {
                datagram_id: DatagramId(80 + route_index as u64),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"after-expiry"),
            })
            .await
            .expect("retired flow outcome"),
            ServerDatagramSendOutcome::Closed,
        );
        let close = tokio::time::timeout(
            Duration::from_secs(1),
            recv_reliable_path_command(command_rx),
        )
        .await
        .expect("authoritative Product-idle retirement timeout")
        .expect("authoritative Product-idle retirement command");
        assert!(matches!(
            close,
            ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id: closed })
                if closed == flow_id
        ));
    }

    for (flow, mut command_rx, expected_id) in attachments {
        drop(flow);
        let filler = recv_reliable_path_command(&mut command_rx)
            .await
            .expect("preexisting bounded route work");
        assert!(matches!(
            &filler,
            ReliablePathCommand::SendFrame(Frame::DatagramData {
                datagram_id,
                payload,
                ..
            }) if *datagram_id == expected_id && payload == &Bytes::from_static(b"queue-filler")
        ));
        command_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&filler));
    }

    let (replacement_commands, _replacement_rx) = reliable_path_command_channels(1);
    let _replacement = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip("127.0.0.1:9".parse().expect("replacement target")),
            commands: replacement_commands,
        })
        .await
        .expect("expired logical flow and attachment ownership must be reusable");
    let replacement = telemetry.snapshot();
    assert_eq!(replacement.datagram.flows.opened, 2);
    assert_eq!(replacement.datagram.flows.active, 1);
}

#[tokio::test]
async fn detached_retirement_linearizes_with_registration_and_late_attach_is_flow_local() {
    let flow_id = DatagramFlowId(75);
    let slot = Arc::new(ServerDatagramFlowSlot {
        target: TargetAddr::Ip("127.0.0.1:9".parse().expect("target")),
        _incarnation: Arc::new(()),
        worker: OnceCell::new(),
        opening: watch::channel(None).0,
        owner_started: AtomicBool::new(false),
        owner_task: Mutex::new(None),
        execution_domain: None,
        open_waiters: AtomicUsize::new(0),
        request_slots: Arc::new(tokio::sync::Semaphore::new(
            server_datagram_request_queue_len(MuxLimits::default()).saturating_add(1),
        )),
        target_send_gate: Mutex::new(None),
        response_inventory_at_ack: Mutex::new(None),
        held_attach_probe: Mutex::new(None),
        attachments: Arc::new(AtomicUsize::new(0)),
        attachment_routes: Arc::new(Mutex::new(Vec::new())),
        attachment_changes: Arc::new(tokio::sync::Notify::new()),
        retired: Arc::new(AtomicBool::new(false)),
    });
    let authority =
        TestResponseAuthority::new(flow_id, slot._incarnation.clone(), slot.retired.clone());
    let (late_commands, mut late_rx) = reliable_path_command_channels(1);
    let route_lifetime = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    // The route was bound while eligible; retirement can race the subsequent
    // attachment membership registration without escalating to carrier failure.
    let late_route = authority.route(late_commands.clone(), &route_lifetime);
    let weak_slot = Arc::downgrade(&slot);
    let (first_commands, _first_rx) = reliable_path_command_channels(1);
    let first = ServerDatagramAttachment::new(
        flow_id,
        first_commands,
        slot.attachments.clone(),
        slot.attachment_routes.clone(),
        slot.attachment_changes.clone(),
        &slot.retired,
    );
    assert!(first.is_registered());
    assert!(
        !retire_detached_server_datagram_attachments(flow_id, &weak_slot),
        "registration that owns the route lock first prevents detached expiry"
    );
    assert!(!slot.retired.load(Ordering::Acquire));

    drop(first);
    assert!(retire_detached_server_datagram_attachments(
        flow_id, &weak_slot
    ));
    assert!(slot.retired.load(Ordering::Acquire));

    let late = ServerDatagramAttachment::new(
        flow_id,
        late_commands.clone(),
        slot.attachments.clone(),
        slot.attachment_routes.clone(),
        slot.attachment_changes.clone(),
        &slot.retired,
    );
    assert!(!late.is_registered());
    let (worker, worker_rx) = mpsc::channel(1);
    drop(worker_rx);
    attach_server_datagram_route(
        &worker,
        late_route,
        late_commands,
        Arc::downgrade(&route_lifetime),
        &late,
        &slot.retired,
    )
    .await
    .expect("late attachment is an accepted flow-local close, not carrier failure");
    let close = recv_reliable_path_command(&mut late_rx)
        .await
        .expect("late attachment close");
    assert!(matches!(
        close,
        ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id: closed })
            if closed == flow_id
    ));
}

#[tokio::test]
async fn repeated_server_datagram_retirement_emits_one_close_per_attachment() {
    let flow_id = DatagramFlowId(76);
    let slot = Arc::new(ServerDatagramFlowSlot {
        target: TargetAddr::Ip("127.0.0.1:9".parse().expect("target")),
        _incarnation: Arc::new(()),
        worker: OnceCell::new(),
        opening: watch::channel(None).0,
        owner_started: AtomicBool::new(false),
        owner_task: Mutex::new(None),
        execution_domain: None,
        open_waiters: AtomicUsize::new(0),
        request_slots: Arc::new(tokio::sync::Semaphore::new(
            server_datagram_request_queue_len(MuxLimits::default()).saturating_add(1),
        )),
        target_send_gate: Mutex::new(None),
        response_inventory_at_ack: Mutex::new(None),
        held_attach_probe: Mutex::new(None),
        attachments: Arc::new(AtomicUsize::new(0)),
        attachment_routes: Arc::new(Mutex::new(Vec::new())),
        attachment_changes: Arc::new(tokio::sync::Notify::new()),
        retired: Arc::new(AtomicBool::new(false)),
    });
    let (commands, mut receiver) = reliable_path_command_channels(1);
    let _attachment = ServerDatagramAttachment::new(
        flow_id,
        commands,
        slot.attachments.clone(),
        slot.attachment_routes.clone(),
        slot.attachment_changes.clone(),
        &slot.retired,
    );
    let weak = Arc::downgrade(&slot);

    retire_server_datagram_attachments(flow_id, &weak);
    retire_server_datagram_attachments(flow_id, &weak);

    assert!(matches!(
        recv_reliable_path_command(&mut receiver).await,
        Some(ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id: closed }))
            if closed == flow_id
    ));
    assert!(
        try_recv_reliable_path_command(&mut receiver).is_none(),
        "the first retirement transition owns the only terminal intent"
    );
}

#[tokio::test]
async fn shared_session_registry_saturation_is_an_explicit_capacity_failure() {
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port_with_limits(
        telemetry,
        Duration::from_secs(60),
        MuxLimits {
            max_streams: 1,
            ..MuxLimits::default()
        },
    );
    let session_id = SessionId(18);
    let (carrier_a_commands, _carrier_a_rx) = reliable_path_command_channels(8);
    let (carrier_b_commands, _carrier_b_rx) = reliable_path_command_channels(8);
    let first = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id: DatagramFlowId(1),
            target: TargetAddr::Ip("127.0.0.1:9".parse().expect("first target")),
            commands: carrier_a_commands,
        })
        .await
        .expect("occupy the shared session registry from carrier A");

    let failure = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id: DatagramFlowId(2),
            target: TargetAddr::Ip("127.0.0.1:10".parse().expect("second target")),
            commands: carrier_b_commands,
        })
        .await
        .expect_err("carrier B must observe the shared session limit");
    assert!(matches!(
        failure.into_failure(),
        ServerDatagramOpenFailure::Capacity
    ));
    drop(first);
}

async fn await_test_signal(signal: oneshot::Receiver<()>, context: &str) {
    tokio::time::timeout(Duration::from_secs(1), signal)
        .await
        .expect(context)
        .expect(context);
}

async fn await_datagram_to_peer_packets(
    telemetry: &RuntimeTelemetry,
    expected: u64,
    context: &str,
) {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if telemetry.snapshot().datagram.io.to_peer_packets >= expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(context);
}

async fn await_active_datagram_flows(telemetry: &RuntimeTelemetry, expected: u64, context: &str) {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if telemetry.snapshot().datagram.flows.active == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect(context);
}

#[tokio::test]
async fn server_datagram_port_owns_target_connection_and_worker() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().expect("UDP target address");
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (len, peer) = target
            .recv_from(&mut payload)
            .await
            .expect("target request");
        assert_eq!(&payload[..len], b"request");
        target
            .send_to(b"response", peer)
            .await
            .expect("target response");
    });
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands, mut command_rx) = reliable_path_command_channels(8);
    let flow_id = DatagramFlowId(21);
    let datagram_id = DatagramId(22);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id: crate::protocol::SessionId(20),
            flow_id,
            target: crate::protocol::TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .expect("open target-side datagram flow");

    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id,
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"request"),
        })
        .await
        .expect("admit target request"),
        ServerDatagramSendOutcome::Accepted,
    );
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(1),
            recv_reliable_path_command(&mut command_rx),
        )
        .await
        .expect("target response timeout"),
        Some(ReliablePathCommand::SendServerDatagram { frame: Frame::DatagramData {
            flow_id: response_flow_id,
            datagram_id: response_datagram_id,
            ttl_ms,
            payload,
        }, .. }) if response_flow_id == flow_id
            && response_datagram_id == DatagramId(0)
            && ttl_ms > 0
            && payload == Bytes::from_static(b"response")
    ));
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_bytes, 7);
    assert_eq!(snapshot.datagram.io.from_peer_packets, 1);
    assert_eq!(snapshot.datagram.io.to_peer_bytes, 8);
    assert_eq!(snapshot.datagram.io.to_peer_packets, 1);
    assert_eq!(snapshot.datagram.flows.opened, 1);
    assert_eq!(snapshot.datagram.flows.active, 1);
    target_task.await.expect("UDP target task");
}

#[tokio::test]
async fn distinct_client_datagrams_are_admitted_without_waiting_for_target_data() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().expect("UDP target address");
    let (first_seen, first_seen_rx) = oneshot::channel();
    let (second_seen, second_seen_rx) = oneshot::channel();
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (first_len, _) = target
            .recv_from(&mut payload)
            .await
            .expect("first target request");
        assert_eq!(&payload[..first_len], b"first-request");
        let _ = first_seen.send(());

        let (second_len, _) = target
            .recv_from(&mut payload)
            .await
            .expect("second target request");
        assert_eq!(&payload[..second_len], b"second-request");
        let _ = second_seen.send(());
    });

    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands, _command_rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id: SessionId(25),
            flow_id: DatagramFlowId(26),
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .expect("open target-side datagram flow");

    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(70),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"first-request"),
        })
        .await
        .expect("admit first request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(first_seen_rx, "first request observation timeout").await;
    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(71),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"second-request"),
        })
        .await
        .expect("admit second request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(second_seen_rx, "second request observation timeout").await;
    target_task.await.expect("UDP target task");

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_packets, 2);
    assert_eq!(snapshot.datagram.io.to_peer_packets, 0);
}

#[tokio::test]
async fn one_client_datagram_forwards_all_target_datagrams_with_direction_local_ids() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().expect("UDP target address");
    let (request_seen, request_seen_rx) = oneshot::channel();
    let (release_responses, release_responses_rx) = oneshot::channel();
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (len, peer) = target
            .recv_from(&mut payload)
            .await
            .expect("target request");
        assert_eq!(&payload[..len], b"request-with-two-responses");
        let _ = request_seen.send(());
        release_responses_rx
            .await
            .expect("release target responses");
        target
            .send_to(b"first-response", peer)
            .await
            .expect("first target response");
        target
            .send_to(b"second-response", peer)
            .await
            .expect("second target response");
    });

    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands, mut command_rx) = reliable_path_command_channels(8);
    let flow_id = DatagramFlowId(28);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id: SessionId(27),
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .expect("open target-side datagram flow");

    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(90),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"request-with-two-responses"),
        })
        .await
        .expect("admit target request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(request_seen_rx, "target request observation timeout").await;
    release_responses
        .send(())
        .expect("release target responses");

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), recv_reliable_path_command(&mut command_rx))
            .await
            .expect("first target response timeout"),
        Some(ReliablePathCommand::SendServerDatagram { frame: Frame::DatagramData {
            flow_id: response_flow_id,
            datagram_id: DatagramId(0),
            payload,
            ..
        }, .. }) if response_flow_id == flow_id
            && payload == Bytes::from_static(b"first-response")
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), recv_reliable_path_command(&mut command_rx))
            .await
            .expect("second target response timeout"),
        Some(ReliablePathCommand::SendServerDatagram { frame: Frame::DatagramData {
            flow_id: response_flow_id,
            datagram_id: DatagramId(1),
            payload,
            ..
        }, .. }) if response_flow_id == flow_id
            && payload == Bytes::from_static(b"second-response")
    ));
    target_task.await.expect("UDP target task");

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_packets, 1);
    assert_eq!(snapshot.datagram.io.to_peer_packets, 2);
}

#[tokio::test]
async fn delayed_target_datagram_after_later_request_is_not_mislabeled() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().expect("UDP target address");
    let (first_seen, first_seen_rx) = oneshot::channel();
    let (second_seen, second_seen_rx) = oneshot::channel();
    let (release_response, release_response_rx) = oneshot::channel();
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (first_len, peer) = target
            .recv_from(&mut payload)
            .await
            .expect("first target request");
        assert_eq!(&payload[..first_len], b"first-request");
        let _ = first_seen.send(());

        let (second_len, second_peer) = target
            .recv_from(&mut payload)
            .await
            .expect("second target request");
        assert_eq!(second_peer, peer);
        assert_eq!(&payload[..second_len], b"second-request");
        let _ = second_seen.send(());

        release_response_rx
            .await
            .expect("release delayed target response");
        target
            .send_to(b"delayed-first-response", peer)
            .await
            .expect("delayed target response");
    });

    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry);
    let (commands, mut command_rx) = reliable_path_command_channels(8);
    let flow_id = DatagramFlowId(30);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id: SessionId(29),
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .expect("open target-side datagram flow");

    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(100),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"first-request"),
        })
        .await
        .expect("admit first request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(first_seen_rx, "first request observation timeout").await;
    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(101),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"second-request"),
        })
        .await
        .expect("admit second request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(second_seen_rx, "second request observation timeout").await;
    release_response
        .send(())
        .expect("release delayed target response");

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), recv_reliable_path_command(&mut command_rx))
            .await
            .expect("delayed target response timeout"),
        Some(ReliablePathCommand::SendServerDatagram { frame: Frame::DatagramData {
            flow_id: response_flow_id,
            datagram_id: DatagramId(0),
            payload,
            ..
        }, .. }) if response_flow_id == flow_id
            && payload == Bytes::from_static(b"delayed-first-response")
    ));
    target_task.await.expect("UDP target task");
}

// These two worker fixtures need distinct authenticated configured members,
// not just separate writer queues on the helper's one session carrier.
async fn open_replay_test_alternative(
    datagrams: &TestServerDatagramPort,
    request: TestServerDatagramOpenRequest,
) -> (
    AcceptedServerDatagramFlow,
    crate::runtime::path::ServerCarrierPathRegistration,
) {
    let anchor = datagrams.carriers.lock().unwrap()[&request.session_id].clone();
    let registration = datagrams
        .reliable_streams
        .register_carrier_path_with_observed_peer_and_authority(
            request.session_id,
            crate::protocol::UnderlayProtocol::Udp,
            crate::protocol::PathId(1),
            crate::protocol::ConfiguredMemberSlot(1),
            crate::runtime::path::ServerLocalPathProperties::default(),
            crate::protocol::PathUsage::Available,
            1,
            anchor.principal_permit().clone(),
            crate::runtime::path::ServerCarrierPeer::fixed("203.0.113.8:51000".parse().unwrap()),
            Some(Arc::from("test-quic-alternative")),
        )
        .expect("register distinct authenticated response member");
    assert_ne!(anchor.configured_slot(), registration.configured_slot());
    let carrier = datagrams
        .reliable_streams
        .datagram_carrier_for_test(&registration, request.commands);
    let opening = carrier
        .open_request(request.flow_id, request.target)
        .unwrap();
    let flow = datagrams
        .inner
        .open(opening)
        .await
        .expect("open actual alternate member");
    // The route has weak registration authority. Keep its real issuer alive.
    (flow, registration)
}

fn replay_test_opportunity(datagrams: &TestServerDatagramPort, session: SessionId) -> Duration {
    let registration = datagrams.carriers.lock().unwrap()[&session].clone();
    // This modeled writer fixture binds no native QUIC timing producer. Use
    // the actual registration's paired startup inputs, as response_timing does,
    // rather than treating the old test watchdog as the peer opportunity.
    let initial = registration.initial_metrics();
    let peer = crate::model::timing::PeerTiming::prior(
        initial.map_or_else(crate::runtime::path::model::default_path_srtt_ms, |m| {
            f64::from(m.srtt_us) / 1000.0
        }),
        initial.map_or(0.0, |m| f64::from(m.rttvar_us) / 1000.0),
    );
    crate::model::timing::datagram_response_opportunity(peer)
}

struct ReplayTestClock;
impl ReplayTestClock {
    fn new() -> Self {
        tokio::time::pause();
        Self
    }
}
impl Drop for ReplayTestClock {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}

// Preserve the existing one-second failure bound in real time while allowing
// actual worker/socket progress at exact virtual admission/opportunity times.
async fn replay_at<F: Future>(at: Instant, work: F) -> F::Output {
    let watchdog = std::time::Instant::now();
    tokio::pin!(work);
    std::future::poll_fn(|cx| {
        assert_eq!(Instant::now(), at, "no fixture clock auto-advance");
        assert!(
            watchdog.elapsed() < Duration::from_secs(1),
            "response worker stalled"
        );
        match work.as_mut().poll(cx) {
            std::task::Poll::Ready(value) => std::task::Poll::Ready(value),
            std::task::Poll::Pending => {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }
    })
    .await
}

#[tokio::test]
async fn same_client_datagram_across_attachments_is_forwarded_once() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands_a, mut command_rx_a) = reliable_path_command_channels(8);
    let (commands_b, mut command_rx_b) = reliable_path_command_channels(8);
    let session_id = SessionId(30);
    let flow_id = DatagramFlowId(31);
    let request_id = DatagramId(32);
    let flow_a = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands_a,
        })
        .await
        .unwrap();
    let (flow_b, _registration_b) = open_replay_test_alternative(
        &datagrams,
        TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands_b,
        },
    )
    .await;
    let opportunity = replay_test_opportunity(&datagrams, session_id);
    let _clock = ReplayTestClock::new();
    let admitted_at = Instant::now();
    let request = || ServerDatagramRequest {
        datagram_id: request_id,
        ttl_ms: 1_000,
        payload: Bytes::from_static(b"same-request"),
    };
    assert_eq!(
        replay_at(admitted_at, flow_a.send(request()))
            .await
            .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let mut packet = [0; 64];
    let (len, peer) = replay_at(admitted_at, target.recv_from(&mut packet))
        .await
        .unwrap();
    assert_eq!(&packet[..len], b"same-request");
    assert_eq!(
        replay_at(admitted_at, flow_b.send(request()))
            .await
            .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    assert!(
        matches!(target.try_recv_from(&mut packet), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "duplicate on an actual alternate member must not forward again"
    );
    replay_at(admitted_at, target.send_to(b"same-response", peer))
        .await
        .unwrap();
    let original = replay_at(admitted_at, recv_reliable_path_command(&mut command_rx_a))
        .await
        .unwrap();
    let pending_bytes = reliable_path_command_pending_bytes(&original);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        mut settlement,
    } = original
    else {
        panic!("first authenticated source owns the original response");
    };
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: actual, datagram_id: DatagramId(0), payload, .. }
        if actual == flow_id && payload.as_ref() == b"same-response")
    );
    assert!(settlement.try_start(expires_at));
    settlement.admitted(); // Actual recorded admission instant is exactly admitted_at.
    command_rx_a.release_pending_command_bytes(pending_bytes);
    assert!(
        try_recv_reliable_path_command(&mut command_rx_b).is_none(),
        "latest duplicate request does not displace the established original"
    );

    let just_before = admitted_at + opportunity - Duration::from_nanos(1);
    tokio::time::advance(just_before - Instant::now()).await;
    // A real duplicate admission is a worker progress barrier. It must neither
    // renew timing nor force a cached response on the requesting attachment.
    assert_eq!(
        replay_at(just_before, flow_b.send(request()))
            .await
            .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    assert!(
        try_recv_reliable_path_command(&mut command_rx_b).is_none(),
        "alternate is not due yet"
    );
    assert!(
        matches!(target.try_recv_from(&mut packet), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
    );
    // Sleep wakeups are quantized; cross one existing timer-granularity tick
    // after the exact opportunity. This does not change its recorded deadline
    // or require another request to wake reverse-response service.
    let service_at =
        admitted_at + opportunity + crate::model::capacity::TRANSPORT_TIMER_GRANULARITY;
    tokio::time::advance(service_at - Instant::now()).await;
    let alternative = replay_at(service_at, recv_reliable_path_command(&mut command_rx_b))
        .await
        .unwrap();
    let pending_bytes = reliable_path_command_pending_bytes(&alternative);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at: copied_deadline,
        mut settlement,
    } = alternative
    else {
        panic!("same reverse identity on actual alternate member");
    };
    assert_eq!(copied_deadline, expires_at);
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: actual, datagram_id: DatagramId(0), payload, .. }
        if actual == flow_id && payload.as_ref() == b"same-response")
    );
    assert!(settlement.try_start(copied_deadline));
    settlement.admitted();
    command_rx_b.release_pending_command_bytes(pending_bytes);
    assert!(try_recv_reliable_path_command(&mut command_rx_a).is_none());
    drop(_clock);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), target.recv_from(&mut packet))
            .await
            .is_err(),
        "cross-carrier duplicates must not execute the target twice"
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            recv_reliable_path_command(&mut command_rx_a)
        )
        .await
        .is_err(),
        "the two emitted copies must not create another original"
    );
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_packets, 1);
    assert_eq!(snapshot.datagram.io.to_peer_packets, 1);
    assert_eq!(
        snapshot.datagram.flows.opened, 1,
        "one shared Product UDP flow"
    );
}

#[tokio::test]
async fn cached_server_datagram_replay_preserves_direction_local_id() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands_a, mut command_rx_a) = reliable_path_command_channels(8);
    let (commands_b, mut command_rx_b) = reliable_path_command_channels(8);
    let session_id = SessionId(40);
    let flow_id = DatagramFlowId(41);
    let flow_a = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands_a,
        })
        .await
        .unwrap();
    let opportunity = replay_test_opportunity(&datagrams, session_id);
    let _clock = ReplayTestClock::new();
    let admitted_at = Instant::now();
    assert_eq!(
        replay_at(
            admitted_at,
            flow_a.send(ServerDatagramRequest {
                datagram_id: DatagramId(42),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"cached-request"),
            })
        )
        .await
        .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let mut packet = [0; 64];
    let (len, peer) = replay_at(admitted_at, target.recv_from(&mut packet))
        .await
        .unwrap();
    assert_eq!(&packet[..len], b"cached-request");
    replay_at(admitted_at, target.send_to(b"cached-response", peer))
        .await
        .unwrap();
    let original = replay_at(admitted_at, recv_reliable_path_command(&mut command_rx_a))
        .await
        .unwrap();
    let pending_bytes = reliable_path_command_pending_bytes(&original);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        mut settlement,
    } = original
    else {
        panic!("first response retains writer settlement");
    };
    let first_response_id = match frame {
        Frame::DatagramData {
            datagram_id,
            payload,
            ..
        } if payload.as_ref() == b"cached-response" => datagram_id,
        _ => panic!("unexpected first target response"),
    };
    assert_eq!(first_response_id, DatagramId(0));
    assert!(settlement.try_start(expires_at));
    settlement.admitted();
    command_rx_a.release_pending_command_bytes(pending_bytes);

    let just_before = admitted_at + opportunity - Duration::from_nanos(1);
    tokio::time::advance(just_before - Instant::now()).await;
    let (_flow_b, _registration_b) = replay_at(
        just_before,
        open_replay_test_alternative(
            &datagrams,
            TestServerDatagramOpenRequest {
                principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
                session_id,
                flow_id,
                target: TargetAddr::Ip(target_addr),
                commands: commands_b,
            },
        ),
    )
    .await;
    assert!(
        try_recv_reliable_path_command(&mut command_rx_b).is_none(),
        "OPEN admits inventory but cannot mint an early opportunity"
    );
    // Sleep wakeups are quantized; cross one existing timer-granularity tick
    // after the exact opportunity. This does not change its recorded deadline
    // or require another request to wake reverse-response service.
    let service_at =
        admitted_at + opportunity + crate::model::capacity::TRANSPORT_TIMER_GRANULARITY;
    tokio::time::advance(service_at - Instant::now()).await;
    let alternative = replay_at(service_at, recv_reliable_path_command(&mut command_rx_b))
        .await
        .unwrap();
    let pending_bytes = reliable_path_command_pending_bytes(&alternative);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at: copied_deadline,
        mut settlement,
    } = alternative
    else {
        panic!("cached response retains exact writer settlement");
    };
    assert_eq!(
        copied_deadline, expires_at,
        "reattachment did not renew response lifetime"
    );
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: actual, datagram_id, payload, .. }
        if actual == flow_id && datagram_id == first_response_id && payload.as_ref() == b"cached-response")
    );
    assert!(settlement.try_start(copied_deadline));
    settlement.admitted();
    command_rx_b.release_pending_command_bytes(pending_bytes);
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_packets, 1);
    assert_eq!(snapshot.datagram.io.to_peer_packets, 1);
}

#[tokio::test]
async fn same_client_datagram_id_with_different_payload_is_rejected() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().expect("UDP target address");
    let (request_seen, request_seen_rx) = oneshot::channel();
    let (check_duplicate, check_duplicate_rx) = oneshot::channel();
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (len, _) = target
            .recv_from(&mut payload)
            .await
            .expect("target request");
        assert_eq!(&payload[..len], b"original-payload");
        let _ = request_seen.send(());
        check_duplicate_rx
            .await
            .expect("check for duplicate target request");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), target.recv_from(&mut payload))
                .await
                .is_err(),
            "payload-mismatched retry must not execute the target"
        );
    });

    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands_a, _command_rx_a) = reliable_path_command_channels(8);
    let (commands_b, _command_rx_b) = reliable_path_command_channels(8);
    let session_id = SessionId(45);
    let flow_id = DatagramFlowId(46);
    let datagram_id = DatagramId(47);
    let target = TargetAddr::Ip(target_addr);
    let flow_a = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: target.clone(),
            commands: commands_a,
        })
        .await
        .expect("open first carrier attachment");
    let flow_b = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target,
            commands: commands_b,
        })
        .await
        .expect("open second carrier attachment");

    assert_eq!(
        flow_a
            .send(ServerDatagramRequest {
                datagram_id,
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"original-payload"),
            })
            .await
            .expect("admit original request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(request_seen_rx, "target request observation timeout").await;
    let error = flow_b
        .send(ServerDatagramRequest {
            datagram_id,
            ttl_ms: 900,
            payload: Bytes::from_static(b"different-payload"),
        })
        .await
        .expect_err("payload-mismatched datagram ID reuse must fail");
    assert!(matches!(
        error,
        RuntimeError::Protocol("datagram ID reused with a different payload")
    ));
    check_duplicate
        .send(())
        .expect("check for duplicate target request");
    target_task.await.expect("UDP target task");

    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_packets, 1);
}

#[tokio::test]
async fn cached_target_datagram_is_delivered_when_live_route_capacity_returns() {
    let target = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind UDP target");
    let target_addr = target.local_addr().expect("UDP target address");
    let (request_seen, request_seen_rx) = oneshot::channel();
    let (release_response, release_response_rx) = oneshot::channel();
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (len, peer) = target
            .recv_from(&mut payload)
            .await
            .expect("target request");
        assert_eq!(&payload[..len], b"capacity-request");
        let _ = request_seen.send(());
        release_response_rx.await.expect("release target response");
        target
            .send_to(b"cached-until-capacity", peer)
            .await
            .expect("target response");
    });

    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let (commands, mut command_rx) = reliable_path_command_channels(1);
    let flow_id = DatagramFlowId(48);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id: SessionId(47),
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands.clone(),
        })
        .await
        .expect("open target-side datagram flow");
    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(49),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"capacity-request"),
        })
        .await
        .expect("admit target request"),
        ServerDatagramSendOutcome::Accepted,
    );
    await_test_signal(request_seen_rx, "target request observation timeout").await;

    commands
        .try_enqueue_admitted_frame(
            Frame::DatagramData {
                flow_id,
                datagram_id: DatagramId(900),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"queue-filler"),
            },
            TrafficClass::RealtimeDatagram,
        )
        .expect("fill live response route");
    release_response.send(()).expect("release target response");
    await_datagram_to_peer_packets(&telemetry, 1, "target response was not cached").await;
    tokio::task::yield_now().await;

    let filler = recv_reliable_path_command(&mut command_rx)
        .await
        .expect("queued route filler");
    assert!(matches!(
        &filler,
        ReliablePathCommand::SendFrame(Frame::DatagramData {
            datagram_id: DatagramId(900),
            payload,
            ..
        }) if payload == &Bytes::from_static(b"queue-filler")
    ));
    command_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&filler));

    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(1),
            recv_reliable_path_command(&mut command_rx),
        )
        .await
        .expect("cached target response capacity wakeup"),
        Some(ReliablePathCommand::SendServerDatagram { frame: Frame::DatagramData {
            flow_id: response_flow_id,
            datagram_id: DatagramId(0),
            payload,
            ..
        }, .. }) if response_flow_id == flow_id
            && payload == Bytes::from_static(b"cached-until-capacity")
    ));
    target_task.await.expect("UDP target task");
}

#[tokio::test]
async fn attachment_drop_starts_full_retention_and_target_traffic_does_not_extend_it() {
    async fn wait_at_frozen_time(
        frozen_at: tokio::time::Instant,
        condition: impl Fn() -> bool,
        context: &str,
    ) {
        let started = std::time::Instant::now();
        loop {
            assert_eq!(
                tokio::time::Instant::now(),
                frozen_at,
                "{context}: the controlled clock must not auto-advance"
            );
            if condition() {
                return;
            }
            assert!(started.elapsed() < Duration::from_secs(1), "{context}");
            // A runnable observer prevents idle-time auto-advance while actual
            // UDP I/O progresses. The failure guard uses the unpaused clock.
            tokio::task::yield_now().await;
        }
    }

    struct FloodGuard {
        running: Arc<AtomicBool>,
        task: tokio::task::AbortHandle,
        clock_paused: bool,
    }

    impl Drop for FloodGuard {
        fn drop(&mut self) {
            if self.clock_paused {
                tokio::time::resume();
            }
            self.running.store(false, Ordering::Release);
            self.task.abort();
        }
    }

    let retention = Duration::from_millis(200);
    let target = Arc::new(
        UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("bind UDP target"),
    );
    let target_addr = target.local_addr().expect("UDP target address");
    let target_receiver = target.clone();
    let (peer_tx, peer_rx) = oneshot::channel();
    let target_task = tokio::spawn(async move {
        let mut payload = [0_u8; 64];
        let (len, peer) = target_receiver
            .recv_from(&mut payload)
            .await
            .expect("initial target request");
        assert_eq!(&payload[..len], b"initial-request");
        let _ = peer_tx.send(peer);
    });

    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port_with_retention(telemetry.clone(), retention);
    let (commands, _command_rx) = reliable_path_command_channels(8);
    let session_id = SessionId(50);
    let flow_id = DatagramFlowId(51);
    let target_address = TargetAddr::Ip(target_addr);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: target_address.clone(),
            commands,
        })
        .await
        .expect("open target-side datagram flow");
    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(52),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"initial-request"),
        })
        .await
        .expect("admit initial target request"),
        ServerDatagramSendOutcome::Accepted,
    );
    let peer = tokio::time::timeout(Duration::from_secs(1), peer_rx)
        .await
        .expect("initial target request timeout")
        .expect("initial target peer");
    target_task.await.expect("UDP target task");

    tokio::time::sleep(retention + Duration::from_millis(20)).await;
    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(53),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"post-timer-request"),
        })
        .await
        .expect("admit request after original retention timer"),
        ServerDatagramSendOutcome::Accepted,
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    let flood_running = Arc::new(AtomicBool::new(true));
    let flood_packets = Arc::new(AtomicUsize::new(0));
    let flood_socket = target.clone();
    let flood_running_task = flood_running.clone();
    let flood_packets_task = flood_packets.clone();
    let (flood_started_tx, flood_started_rx) = oneshot::channel();
    let flood_task = tokio::spawn(async move {
        let mut flood_started_tx = Some(flood_started_tx);
        while flood_running_task.load(Ordering::Acquire) {
            if flood_socket
                .send_to(b"sustained-detached-target-traffic", peer)
                .await
                .is_err()
            {
                break;
            }
            flood_packets_task.fetch_add(1, Ordering::AcqRel);
            if let Some(started) = flood_started_tx.take() {
                let _ = started.send(());
            }
        }
    });
    let mut flood_guard = FloodGuard {
        running: flood_running.clone(),
        task: flood_task.abort_handle(),
        clock_paused: false,
    };
    tokio::time::timeout(Duration::from_secs(1), flood_started_rx)
        .await
        .expect("target flood start timeout")
        .expect("target flood start signal");
    tokio::time::pause();
    flood_guard.clock_paused = true;
    let dropped_at = tokio::time::Instant::now();
    let before_drop_packets = telemetry.snapshot().datagram.io.to_peer_packets;
    drop(flow);

    // Two post-drop native receives require an intervening worker loop. On
    // this current-thread runtime, that loop observes the absent attachment
    // at dropped_at and establishes the full retention deadline at fixed time.
    wait_at_frozen_time(
        dropped_at,
        || {
            let snapshot = telemetry.snapshot();
            assert_eq!(snapshot.datagram.flows.active, 1);
            snapshot.datagram.io.to_peer_packets >= before_drop_packets + 2
        },
        "worker did not receive target traffic after detachment",
    )
    .await;

    // Exercise the last representable instant before expiry, not a real-time
    // sleep whose observer can be scheduled after the retention deadline.
    let boundary_step = Duration::from_nanos(1);
    let before_deadline = dropped_at + retention - boundary_step;
    let before_boundary_packets = telemetry.snapshot().datagram.io.to_peer_packets;
    tokio::time::advance(retention - boundary_step).await;
    wait_at_frozen_time(
        before_deadline,
        || {
            let snapshot = telemetry.snapshot();
            assert_eq!(snapshot.datagram.flows.active, 1);
            snapshot.datagram.io.to_peer_packets >= before_boundary_packets + 2
        },
        "worker did not retain and receive target traffic immediately before expiry",
    )
    .await;
    let retained = telemetry.snapshot();
    assert_eq!(retained.datagram.flows.opened, 1);
    assert_eq!(retained.datagram.flows.active, 1);

    tokio::time::advance(boundary_step).await;
    wait_at_frozen_time(
        dropped_at + retention,
        || telemetry.snapshot().datagram.flows.active == 0,
        "detached datagram flow did not expire despite continuing target traffic",
    )
    .await;
    let expired = telemetry.snapshot();
    assert_eq!(expired.datagram.flows.opened, 1);
    assert_eq!(expired.datagram.flows.completed, 1);
    tokio::time::resume();
    flood_guard.clock_paused = false;
    flood_running.store(false, Ordering::Release);
    tokio::time::timeout(Duration::from_secs(1), flood_task)
        .await
        .expect("target flood stop timeout")
        .expect("target flood task");
    assert!(
        flood_packets.load(Ordering::Acquire) > 2,
        "test must keep target input continuously readable, not sample two packets"
    );

    let (replacement_commands, _replacement_command_rx) = reliable_path_command_channels(8);
    let _replacement = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: target_address,
            commands: replacement_commands,
        })
        .await
        .expect("open replacement after retained flow expiry");
    let replacement = telemetry.snapshot();
    assert_eq!(replacement.datagram.flows.opened, 2);
    assert_eq!(replacement.datagram.flows.active, 1);
}

#[tokio::test]
async fn datagram_response_queue_full_is_realtime_backpressure() {
    let flow_id = DatagramFlowId(12);
    let (commands, mut command_rx) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(
            Frame::DatagramData {
                flow_id,
                datagram_id: DatagramId(1),
                ttl_ms: 1000,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::RealtimeDatagram,
        )
        .expect("prefill realtime queue");

    let err = try_send_server_datagram_realtime_frame(
        &commands,
        Frame::DatagramData {
            flow_id,
            datagram_id: DatagramId(2),
            ttl_ms: 1000,
            payload: Bytes::from_static(b"later"),
        },
    )
    .expect_err("full realtime queue should be sender-service backpressure");

    assert!(matches!(err, RuntimeError::SenderServiceBlocked));
    assert!(matches!(
        recv_reliable_path_command(&mut command_rx).await,
        Some(ReliablePathCommand::SendFrame(Frame::DatagramData {
            datagram_id,
            payload,
            ..
        })) if datagram_id == DatagramId(1) && payload == Bytes::from_static(b"queued")
    ));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            recv_reliable_path_command(&mut command_rx)
        )
        .await
        .is_err(),
        "blocked datagram response must not enqueue another frame"
    );
}

#[tokio::test]
async fn datagram_response_waits_for_queue_capacity_before_its_deadline() {
    let flow_id = DatagramFlowId(14);
    let (commands, mut command_rx) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(
            Frame::DatagramData {
                flow_id,
                datagram_id: DatagramId(1),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::RealtimeDatagram,
        )
        .expect("prefill realtime queue");

    let waiting_commands = commands.clone();
    let waiting = tokio::spawn(async move {
        send_server_datagram_realtime_frame_until(
            &waiting_commands,
            Frame::DatagramData {
                flow_id,
                datagram_id: DatagramId(2),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"later"),
            },
            tokio::time::Instant::now() + Duration::from_secs(1),
        )
        .await
    });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());

    let queued = recv_reliable_path_command(&mut command_rx)
        .await
        .expect("first queued response");
    command_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&queued));
    tokio::time::timeout(Duration::from_millis(200), waiting)
        .await
        .expect("queue capacity wakeup")
        .expect("response admission task")
        .expect("response admitted before deadline");
    assert!(matches!(
        recv_reliable_path_command(&mut command_rx).await,
        Some(ReliablePathCommand::SendFrame(Frame::DatagramData {
            datagram_id: DatagramId(2),
            payload,
            ..
        })) if payload == Bytes::from_static(b"later")
    ));
}

#[tokio::test]
async fn datagram_close_queue_full_is_realtime_backpressure() {
    let flow_id = DatagramFlowId(13);
    let (commands, mut command_rx) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(
            Frame::DatagramData {
                flow_id,
                datagram_id: DatagramId(1),
                ttl_ms: 1000,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::RealtimeDatagram,
        )
        .expect("prefill realtime queue");

    let err = try_send_server_datagram_realtime_frame(&commands, Frame::DatagramClose { flow_id })
        .expect_err("full realtime queue should be sender-service backpressure");

    assert!(matches!(err, RuntimeError::SenderServiceBlocked));
    assert!(matches!(
        recv_reliable_path_command(&mut command_rx).await,
        Some(ReliablePathCommand::SendFrame(Frame::DatagramData {
            datagram_id,
            payload,
            ..
        })) if datagram_id == DatagramId(1) && payload == Bytes::from_static(b"queued")
    ));
    assert!(
        tokio::time::timeout(
            Duration::from_millis(20),
            recv_reliable_path_command(&mut command_rx)
        )
        .await
        .is_err(),
        "blocked datagram close must not wait or enqueue behind a full realtime queue"
    );
}

#[tokio::test]
async fn retired_request_is_not_admitted_or_forwarded_and_flow_remains_live() {
    let target = UdpSocket::bind("127.0.0.1:0").await.expect("UDP target");
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port_with_lifetimes(
        telemetry.clone(),
        Duration::from_secs(60),
        None,
        MuxLimits {
            max_datagram_replay_entries: 2,
            ..MuxLimits::default()
        },
    );
    let (commands, _receivers) = reliable_path_command_channels(8);
    let session_id = SessionId(851);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id: DatagramFlowId(852),
            target: TargetAddr::Ip(target.local_addr().expect("target address")),
            commands,
        })
        .await
        .expect("open datagram flow");
    let newest = 1000; // Larger than the two-entry history, without count pressure.
    let request = |id, payload| ServerDatagramRequest {
        datagram_id: DatagramId(id),
        ttl_ms: 1_000,
        payload: Bytes::from_static(payload),
    };
    let mut payload = [0_u8; 64];
    for (id, bytes) in [
        (newest, b"newest".as_slice()),
        (0, b"earlier"),
        (1, b"filler"),
        (3, b"filler"),
        (4, b"filler"),
    ] {
        assert_eq!(
            flow.send(request(id, bytes)).await.unwrap(),
            ServerDatagramSendOutcome::Accepted
        );
        let (len, _) = tokio::time::timeout(Duration::from_secs(1), target.recv_from(&mut payload))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&payload[..len], bytes);
        if id == 0 {
            assert_eq!(
                flow.send(request(id, bytes)).await.unwrap(),
                ServerDatagramSendOutcome::Accepted
            );
            assert_eq!(
                target.try_recv_from(&mut payload).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
        }
    }
    // Actual eviction retires an admitted ID and an unseen hole; neither may
    // assert a new receipt or execute at the target. A retained duplicate can ACK.
    for (id, bytes) in [(0, b"earlier".as_slice()), (2, b"unseen")] {
        assert_eq!(
            flow.send(request(id, bytes)).await.unwrap(),
            ServerDatagramSendOutcome::Retired
        );
    }
    assert_eq!(
        flow.send(request(newest, b"newest")).await.unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    assert_eq!(
        target.try_recv_from(&mut payload).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(
        flow.send(request(newest + 1, b"next")).await.unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let (len, _) = tokio::time::timeout(Duration::from_secs(1), target.recv_from(&mut payload))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&payload[..len], b"next");
    let snapshot = telemetry.snapshot();
    assert_eq!(snapshot.datagram.io.from_peer_packets, 6);
    assert_eq!(snapshot.datagram.io.from_peer_bytes, 35);
}

#[tokio::test]
async fn response_ack_cancels_queued_write_without_reopening_target_socket() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let session_id = SessionId(901);
    let flow_id = DatagramFlowId(902);
    let (commands, mut commands_rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands.clone(),
        })
        .await
        .unwrap();
    flow.send(ServerDatagramRequest {
        datagram_id: DatagramId(1),
        ttl_ms: 1_000,
        payload: Bytes::from_static(b"first"),
    })
    .await
    .unwrap();
    let mut buffer = [0; 32];
    let (_, first_peer) = target.recv_from(&mut buffer).await.unwrap();
    target.send_to(b"response", first_peer).await.unwrap();
    let command = tokio::time::timeout(
        Duration::from_secs(1),
        recv_reliable_path_command(&mut commands_rx),
    )
    .await
    .unwrap()
    .unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        mut settlement,
    } = command
    else {
        panic!("response must retain an exact writer settlement");
    };
    assert!(matches!(
        frame,
        Frame::DatagramData {
            datagram_id: DatagramId(0),
            ..
        }
    ));
    flow.acknowledge_response(vec![OffsetRange { start: 0, end: 1 }]);
    // The next real worker admission is a barrier after its feedback message.
    flow.send(ServerDatagramRequest {
        datagram_id: DatagramId(2),
        ttl_ms: 1_000,
        payload: Bytes::from_static(b"second"),
    })
    .await
    .unwrap();
    let (_, second_peer) = target.recv_from(&mut buffer).await.unwrap();
    assert_eq!(
        first_peer, second_peer,
        "one logical flow keeps one target socket"
    );
    assert!(
        !settlement.try_start(expires_at),
        "ACK cancelled still-queued custody"
    );
    commands_rx.release_pending_command_bytes(bytes);
    target
        .send_to(b"second-response", second_peer)
        .await
        .unwrap();
    let command = recv_reliable_path_command(&mut commands_rx).await.unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        expires_at,
        mut settlement,
        ..
    } = command
    else {
        panic!("second typed response writer custody");
    };
    assert!(settlement.try_start(expires_at));
    flow.acknowledge_response(vec![OffsetRange { start: 1, end: 2 }]);
    flow.send(ServerDatagramRequest {
        datagram_id: DatagramId(3),
        ttl_ms: 1_000,
        payload: Bytes::from_static(b"third"),
    })
    .await
    .unwrap();
    let (_, third_peer) = target.recv_from(&mut buffer).await.unwrap();
    assert_eq!(first_peer, third_peer);
    settlement.admitted(); // Late completion after ACK cannot resurrect response ID 1.
    commands_rx.release_pending_command_bytes(bytes);
    let (replacement_commands, mut replacement_rx) = reliable_path_command_channels(8);
    let _replacement = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: replacement_commands,
        })
        .await
        .unwrap();
    assert!(try_recv_reliable_path_command(&mut replacement_rx).is_none());
    assert_eq!(telemetry.snapshot().datagram.flows.opened, 1);
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn expired_response_ignores_late_started_completion_and_retains_target_socket() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let retention = Duration::from_secs(30);
    let datagrams = test_server_datagram_port_with_retention(telemetry.clone(), retention);
    let session_id = SessionId(903);
    let flow_id = DatagramFlowId(904);
    let (commands, mut commands_rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .unwrap();
    flow.send(ServerDatagramRequest {
        datagram_id: DatagramId(1),
        ttl_ms: 1_000,
        payload: Bytes::from_static(b"first"),
    })
    .await
    .unwrap();
    let mut buffer = [0; 32];
    let (_, first_peer) = target.recv_from(&mut buffer).await.unwrap();
    target.send_to(b"response", first_peer).await.unwrap();
    let command = recv_reliable_path_command(&mut commands_rx).await.unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        expires_at,
        mut settlement,
        ..
    } = command
    else {
        panic!("typed response writer custody");
    };
    assert!(settlement.try_start(expires_at));
    tokio::time::pause();
    tokio::time::advance(retention).await;
    flow.send(ServerDatagramRequest {
        datagram_id: DatagramId(2),
        ttl_ms: 1_000,
        payload: Bytes::from_static(b"second"),
    })
    .await
    .unwrap();
    let (_, second_peer) = target.recv_from(&mut buffer).await.unwrap();
    assert_eq!(first_peer, second_peer);
    settlement.admitted(); // The exact old receipt is gone; this cannot recreate cache state.
    commands_rx.release_pending_command_bytes(bytes);
    let (replacement_commands, mut replacement_rx) = reliable_path_command_channels(8);
    let _replacement = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: replacement_commands,
        })
        .await
        .unwrap();
    assert!(try_recv_reliable_path_command(&mut replacement_rx).is_none());
    assert_eq!(telemetry.snapshot().datagram.flows.opened, 1);
}

#[tokio::test(start_paused = true)]
async fn request_classification_checks_exact_binding_and_does_not_wake_for_duplicate() {
    async fn fixture_turn(owner: &mut super::ResponseOwner) -> Option<Result<(), RuntimeError>> {
        let step = owner.step();
        tokio::pin!(step);
        std::future::poll_fn(|cx| match step.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => std::task::Poll::Ready(Some(result)),
            std::task::Poll::Pending if tokio::task::coop::has_budget_remaining() => {
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        })
        .await
    }
    let limits = MuxLimits::default();
    let flow_id = DatagramFlowId(905);
    let authority =
        TestResponseAuthority::new(flow_id, Arc::new(()), Arc::new(AtomicBool::new(false)));
    let mut state = ServerDatagramFlowState::new(limits, authority.flow.clone());
    let (commands, mut receiver) = reliable_path_command_channels(1);
    let (other_commands, _other_receiver) = reliable_path_command_channels(1);
    let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    let route = authority.route(commands.clone(), &attachment);
    let deadline = Instant::now() + Duration::from_secs(30);
    let (admission, _completion) = oneshot::channel();
    let lease = Arc::new(
        Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_owned()
            .await
            .unwrap(),
    );
    let mut queued = QueuedServerDatagramRequest {
        route: route.clone(),
        request: ServerDatagramRequest {
            datagram_id: DatagramId(7),
            ttl_ms: 30_000,
            payload: Bytes::from_static(b"request"),
        },
        commands: other_commands,
        attachment: Arc::downgrade(&attachment),
        admission,
        expires_at: deadline,
        _request_lease: lease,
    };
    assert!(matches!(
        classify_server_datagram_request(flow_id, &mut state, &queued, limits),
        Err(RuntimeError::Protocol(
            "response attachment source binding changed"
        ))
    ));
    queued.commands = commands;
    let wrong_attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    queued.attachment = Arc::downgrade(&wrong_attachment);
    assert!(matches!(
        classify_server_datagram_request(flow_id, &mut state, &queued, limits),
        Err(RuntimeError::Protocol(
            "response attachment source binding changed"
        ))
    ));
    queued.attachment = Arc::downgrade(&attachment);
    // The real worker acknowledges OPEN before requests; this classification-only
    // fixture establishes that inventory boundary explicitly.
    state.responses.attach(queued.route.clone()).unwrap();
    let (admission, identity) =
        classify_server_datagram_request(flow_id, &mut state, &queued, limits).unwrap();
    assert_eq!(admission, DatagramAdmission::Fresh);
    // Classification-only fixture: establish the previously accepted identity
    // explicitly, without claiming that this test sent a native target datagram.
    state
        .received_requests
        .record_fresh(queued.request.datagram_id.0, identity);
    state
        .responses
        .insert(DatagramId(0), Bytes::from_static(b"response"), deadline)
        .unwrap();
    let mut parked = false;
    for _ in 0..128 {
        // finite fixture guard, not a production service quantum
        match fixture_turn(&mut state.responses).await {
            Some(result) => result.unwrap(),
            None => {
                parked = true;
                break;
            }
        }
    }
    assert!(parked, "owner parked before the duplicate request");
    let (admission, _) =
        classify_server_datagram_request(flow_id, &mut state, &queued, limits).unwrap();
    assert_eq!(admission, DatagramAdmission::Duplicate);
    assert!(
        fixture_turn(&mut state.responses).await.is_none(),
        "same-source duplicate classification must not schedule another response opportunity"
    );
    let command = try_recv_reliable_path_command(&mut receiver).expect("one original publication");
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        expires_at,
        mut settlement,
        ..
    } = command
    else {
        panic!("typed response custody");
    };
    assert_eq!(expires_at, deadline);
    assert!(settlement.try_start(expires_at));
    settlement.admitted();
    receiver.release_pending_command_bytes(bytes);
    assert!(try_recv_reliable_path_command(&mut receiver).is_none());
}

#[tokio::test]
async fn target_response_deadline_uses_response_retention_instead_of_request_ttl() {
    // Failure guard bounds real loopback fixture I/O; neither value configures
    // response scheduling. The request TTL and response lifetime differ 3:1.
    tokio::time::timeout(Duration::from_secs(5), async {
        let request_ttl_ms = 10_000;
        let retention = Duration::from_secs(30);
        let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let telemetry = RuntimeTelemetry::new(8);
        let datagrams = test_server_datagram_port_with_retention(telemetry, retention);
        let (commands, mut receiver) = reliable_path_command_channels(1);
        let flow = datagrams
            .open(TestServerDatagramOpenRequest {
                session_id: SessionId(906),
                flow_id: DatagramFlowId(907),
                principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
                target: TargetAddr::Ip(target.local_addr().unwrap()),
                commands,
            })
            .await
            .unwrap();
        assert_eq!(
            flow.send(ServerDatagramRequest {
                datagram_id: DatagramId(1),
                ttl_ms: request_ttl_ms,
                payload: Bytes::from_static(b"request"),
            })
            .await
            .unwrap(),
            ServerDatagramSendOutcome::Accepted
        );
        let mut buffer = [0; 32];
        let (len, peer) = target.recv_from(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..len], b"request");
        let response_not_before = Instant::now();
        target.send_to(b"response", peer).await.unwrap();
        let command = recv_reliable_path_command(&mut receiver).await.unwrap();
        let bytes = reliable_path_command_pending_bytes(&command);
        let ReliablePathCommand::SendServerDatagram {
            frame,
            expires_at,
            mut settlement,
        } = command
        else {
            panic!("real worker response command");
        };
        let response_observed_at = Instant::now();
        assert!(expires_at >= response_not_before + retention);
        assert!(expires_at <= response_observed_at + retention);
        assert!(
            matches!(frame, Frame::DatagramData { flow_id: DatagramFlowId(907),
            datagram_id: DatagramId(0), ttl_ms, payload } if ttl_ms > request_ttl_ms
            && payload == Bytes::from_static(b"response")),
            "response wire TTL derives from target receive lifetime, not the request TTL"
        );
        assert!(settlement.try_start(expires_at));
        settlement.admitted();
        receiver.release_pending_command_bytes(bytes);
        flow.acknowledge_response(vec![OffsetRange { start: 0, end: 1 }]);
    })
    .await
    .expect("finite real target response fixture");
}

// The maximum-sized native send is a Linux regression; other platforms can
// impose smaller socket limits. Portable edge tests cover the admission bound.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn server_udp_queue_rejects_oversize_before_custody_and_accepts_large_native_packet() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry);
    let session_id = SessionId(951);
    let flow_id = DatagramFlowId(952);
    let (commands, _rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target.local_addr().unwrap()),
            commands,
        })
        .await
        .unwrap();
    let slot = datagrams.service.flows.lock().unwrap()[&(session_id, flow_id)].clone();
    let bound = slot.request_slots.available_permits();
    assert_eq!(
        bound, 257,
        "256 queued plus the existing one active request"
    );
    assert!(matches!(
        flow.begin_send(ServerDatagramRequest {
            datagram_id: DatagramId(0),
            ttl_ms: 30_000,
            payload: Bytes::from(vec![0; u16::MAX as usize + 1]),
        }),
        Err(ServerDatagramSendOutcome::Full)
    ));
    assert_eq!(slot.request_slots.available_permits(), bound);
    assert!(!slot.retired.load(Ordering::Acquire));
    // Maximum IPv4 UDP payload: packet-count expansion must preserve ordinary
    // large datagrams, not buy a DNS win by imposing a small-packet-only limit.
    let payload = Bytes::from(vec![0x5a; 65_507]);
    assert_eq!(
        flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(1),
            ttl_ms: 30_000,
            payload: payload.clone(),
        })
        .await
        .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let mut received = vec![0; u16::MAX as usize];
    let (len, _) = tokio::time::timeout(Duration::from_secs(1), target.recv_from(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&received[..len], payload.as_ref());
    assert_eq!(slot.request_slots.available_permits(), bound);
}

#[tokio::test]
async fn target_send_failure_retires_only_its_flow_and_settles_every_alias() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let session_id = SessionId(948);
    let flow_id = DatagramFlowId(949);
    let (commands, mut first_rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .unwrap();
    let (commands, mut second_rx) = reliable_path_command_channels(8);
    let alias = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .unwrap();
    let (commands, _healthy_rx) = reliable_path_command_channels(8);
    let healthy = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id: DatagramFlowId(950),
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .unwrap();
    let request = |id, payload| ServerDatagramRequest {
        datagram_id: DatagramId(id),
        ttl_ms: 30_000,
        payload,
    };
    let slot = datagrams.service.flows.lock().unwrap()[&(session_id, flow_id)].clone();
    let permits = slot.request_slots.available_permits();
    let gate = Arc::new(ServerTargetSendGate::default());
    *slot.target_send_gate.lock().unwrap() = Some(gate.clone());
    // A real IPv4 UDP send cannot carry this payload. Unlike ICMP refusal,
    // EMSGSIZE deterministically exercises send failure, not a receive race.
    let failed = flow
        .begin_send(request(0, Bytes::from(vec![0; u16::MAX as usize])))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), gate.entered.notified())
        .await
        .unwrap();
    let queued = alias
        .begin_send(request(1, Bytes::from_static(b"must not send")))
        .unwrap();
    let cancelled = alias
        .begin_send(request(2, Bytes::from_static(b"cancelled")))
        .unwrap();
    drop(cancelled);
    gate.release.notify_one();
    for pending in [failed, queued] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), pending)
                .await
                .unwrap()
                .expect("target failure is a flow outcome, never a carrier error"),
            ServerDatagramSendOutcome::Closed
        );
    }
    assert!(slot.retired.load(Ordering::Acquire));
    for receiver in [&mut first_rx, &mut second_rx] {
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), recv_reliable_path_command(receiver))
                .await.unwrap(),
            Some(ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id: id }))
                if id == flow_id
        ));
        assert!(
            try_recv_reliable_path_command(receiver).is_none(),
            "one close per alias; no positive DATA receipt"
        );
    }
    await_active_datagram_flows(
        &telemetry,
        1,
        "failed target releases only its Product flow",
    )
    .await;
    assert_eq!(slot.request_slots.available_permits(), permits);
    assert!(matches!(
        alias.begin_send(request(3, Bytes::from_static(b"late"))),
        Err(ServerDatagramSendOutcome::Closed)
    ));
    let mut packet = [0; 64];
    assert_eq!(
        target.try_recv_from(&mut packet).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(
        healthy
            .send(request(0, Bytes::from_static(b"healthy")))
            .await
            .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let (len, _) = tokio::time::timeout(Duration::from_secs(1), target.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&packet[..len], b"healthy");
}

#[tokio::test]
async fn pending_target_send_preserves_receive_control_expiry_and_exact_request_capacity() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let defaults = MuxLimits::default();
    let mux_limits = MuxLimits {
        max_payload_bytes: defaults.udp_payload_limit(),
        max_datagram_queue_bytes: 2 * defaults.udp_payload_limit(),
        ..defaults
    };
    assert_eq!(server_datagram_request_queue_len(mux_limits), 2);
    let datagrams = test_server_datagram_port_with_lifetimes(
        telemetry.clone(),
        Duration::from_secs(60),
        None,
        mux_limits,
    );
    let session_id = SessionId(940);
    let flow_id = DatagramFlowId(941);
    let (commands, mut command_rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands,
        })
        .await
        .unwrap();
    let request = |id, ttl, payload: &'static [u8]| ServerDatagramRequest {
        datagram_id: DatagramId(id),
        ttl_ms: ttl,
        payload: Bytes::from_static(payload),
    };
    flow.send(request(0, 30_000, b"warm")).await.unwrap();
    let mut packet = [0; 64];
    let (_, peer) = target.recv_from(&mut packet).await.unwrap();
    let slot = datagrams
        .service
        .flows
        .lock()
        .unwrap()
        .get(&(session_id, flow_id))
        .unwrap()
        .clone();
    assert_eq!(
        slot.request_slots.available_permits(),
        3,
        "old N queued plus one active"
    );
    let gate = Arc::new(ServerTargetSendGate::default());
    *slot.target_send_gate.lock().unwrap() = Some(gate.clone());
    let held = flow.begin_send(request(1, 30_000, b"held")).unwrap();
    tokio::time::timeout(Duration::from_secs(1), gate.entered.notified())
        .await
        .unwrap();
    // Test-only gate holds the actual retained send future before the real socket
    // operation. Receive/control below still use the real target worker and socket.
    target.send_to(b"unsolicited-response", peer).await.unwrap();
    let command = tokio::time::timeout(
        Duration::from_secs(1),
        recv_reliable_path_command(&mut command_rx),
    )
    .await
    .expect("target receive remains independent of blocked send")
    .unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        expires_at,
        mut settlement,
        ..
    } = command
    else {
        panic!("typed response while target send is pending");
    };
    flow.acknowledge_response(vec![OffsetRange { start: 0, end: 1 }]);
    let (other_commands, mut other_rx) = reliable_path_command_channels(8);
    let _other = tokio::time::timeout(
        Duration::from_secs(1),
        datagrams.open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: other_commands,
        }),
    )
    .await
    .expect("Attach/ACK control remains independent of pending target send")
    .unwrap();
    assert!(!settlement.try_start(expires_at));
    command_rx.release_pending_command_bytes(bytes);
    assert!(try_recv_reliable_path_command(&mut other_rx).is_none());
    let expiring = flow.begin_send(request(2, 10, b"expires")).unwrap();
    let cancelled = flow.begin_send(request(3, 30_000, b"cancelled")).unwrap();
    assert!(matches!(
        flow.begin_send(request(4, 30_000, b"over-bound")),
        Err(ServerDatagramSendOutcome::Full)
    ));
    assert_eq!(slot.request_slots.available_permits(), 0);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), expiring)
            .await
            .unwrap()
            .unwrap(),
        ServerDatagramSendOutcome::Full,
        "queued expiry progresses while target send is held"
    );
    drop(cancelled);
    gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), held)
            .await
            .unwrap()
            .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let (len, held_peer) = target.recv_from(&mut packet).await.unwrap();
    assert_eq!(held_peer, peer);
    assert_eq!(&packet[..len], b"held");
    assert_eq!(
        flow.send(request(1, 30_000, b"held")).await.unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    assert_eq!(
        target.try_recv_from(&mut packet).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(slot.request_slots.available_permits(), 3);
    assert_eq!(telemetry.snapshot().datagram.flows.opened, 1);
}

#[tokio::test]
async fn retiring_flow_cancels_pending_target_operation_before_releasing_request_leases() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let datagrams = test_server_datagram_port(telemetry.clone());
    let session_id = SessionId(942);
    let flow_id = DatagramFlowId(943);
    let (commands, _command_rx) = reliable_path_command_channels(8);
    let flow = datagrams
        .open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target.local_addr().unwrap()),
            commands,
        })
        .await
        .unwrap();
    let slot = datagrams
        .service
        .flows
        .lock()
        .unwrap()
        .get(&(session_id, flow_id))
        .unwrap()
        .clone();
    let bound = slot.request_slots.available_permits();
    let gate = Arc::new(ServerTargetSendGate::default());
    *slot.target_send_gate.lock().unwrap() = Some(gate.clone());
    let pending = flow
        .begin_send(ServerDatagramRequest {
            datagram_id: DatagramId(0),
            ttl_ms: 30_000,
            payload: Bytes::from_static(b"held"),
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), gate.entered.notified())
        .await
        .unwrap();
    datagrams.inner.retire_session(session_id);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap(),
        ServerDatagramSendOutcome::Closed
    );
    assert_eq!(slot.request_slots.available_permits(), bound);
    await_active_datagram_flows(&telemetry, 0, "retired native owner releases Product flow").await;
    gate.release.notify_one();
    let mut packet = [0; 16];
    assert_eq!(
        target.try_recv_from(&mut packet).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn datagram_service_retirement_retains_wake_before_worker_registration() {
    let datagrams = test_server_datagram_port(RuntimeTelemetry::new(8));
    let session_id = SessionId(944);
    let slot = datagrams
        .service
        .flow_slot(
            (session_id, DatagramFlowId(945)),
            TargetAddr::Ip("127.0.0.1:9440".parse().unwrap()),
            None,
        )
        .unwrap();
    // The one worker has checked the sticky flag, but has not polled notified().
    // Exercise the actual retirement publisher in precisely that registration gap.
    assert!(!slot.retired.load(Ordering::Acquire));
    datagrams.inner.retire_session(session_id);
    assert!(slot.retired.load(Ordering::Acquire));
    tokio::time::timeout(Duration::from_secs(1), slot.attachment_changes.notified())
        .await
        .expect("retirement must retain one wake for the flow worker");
    assert!(datagrams.service.flows.lock().unwrap().is_empty());
}

#[tokio::test]
async fn expired_deferred_requests_release_one_owner_per_arbitration_turn() {
    let mut deferred = DeferredServerDatagramRequests::default();
    let slots = Arc::new(tokio::sync::Semaphore::new(3));
    let (commands, _commands_rx) = reliable_path_command_channels(3);
    let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    let authority = TestResponseAuthority::new(
        DatagramFlowId(970),
        Arc::new(()),
        Arc::new(AtomicBool::new(false)),
    );
    let route = authority.route(commands.clone(), &attachment);
    let now = Instant::now();
    let mut receipts = Vec::new();
    for id in 0..3 {
        let (admission, receipt) = oneshot::channel();
        receipts.push(receipt);
        assert!(
            deferred
                .push(QueuedServerDatagramRequest {
                    route: route.clone(),
                    request: ServerDatagramRequest {
                        datagram_id: DatagramId(id),
                        ttl_ms: 1,
                        payload: Bytes::from_static(b"expired")
                    },
                    commands: commands.clone(),
                    attachment: Arc::downgrade(&attachment),
                    admission,
                    expires_at: now,
                    _request_lease: Arc::new(slots.clone().try_acquire_owned().unwrap()),
                })
                .is_ok()
        );
    }
    for completed in 0..3 {
        deferred.expire_one(now);
        assert_eq!(slots.available_permits(), completed + 1);
        assert_eq!(
            receipts[completed].try_recv().unwrap().unwrap(),
            ServerDatagramSendOutcome::Full
        );
        if completed + 1 < receipts.len() {
            assert!(matches!(
                receipts[completed + 1].try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            ));
            assert_eq!(
                deferred.next_expiry(),
                Some(now),
                "continuation remains immediately eligible"
            );
        }
        assert_eq!(deferred.requests.len(), 2 - completed);
        assert_eq!(deferred.expiry.len(), 2 - completed);
    }
    assert!(deferred.is_empty());
    assert_eq!(deferred.next_expiry(), None);
}

async fn accept_held_socks_datagram_open(
    listener: &tokio::net::TcpListener,
) -> tokio::net::TcpStream {
    use tokio::io::AsyncReadExt;
    let (mut control, _) = listener.accept().await.unwrap();
    let mut greeting = [0; 3];
    control.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting, crate::outbound::socks5::no_auth_greeting());
    control
}

async fn finish_held_socks_datagram_open(control: &mut tokio::net::TcpStream) -> UdpSocket {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    control.write_all(&[5, 0]).await.unwrap();
    let mut associate = [0; 10];
    control
        .read_exact(&mut associate)
        .await
        .expect("same establishment survives waiter cancellation");
    assert_eq!(
        associate.as_slice(),
        crate::outbound::socks5::udp_associate_request("0.0.0.0:0".parse().unwrap()).unwrap()
    );
    let relay = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    control
        .write_all(&crate::ingress::socks5::connect_reply(
            crate::ingress::socks5::Socks5Reply::Succeeded,
            relay.local_addr().unwrap(),
        ))
        .await
        .unwrap();
    relay
}

fn proxy_datagram_request(
    session_id: SessionId,
    flow_id: DatagramFlowId,
    commands: crate::runtime::path::commands::ReliablePathCommandSender,
) -> TestServerDatagramOpenRequest {
    TestServerDatagramOpenRequest {
        session_id,
        flow_id,
        commands,
        target: TargetAddr::Ip("127.0.0.1:5300".parse().unwrap()),
        principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
    }
}

fn held_proxy_datagram_service(
    listener: &tokio::net::TcpListener,
    retention: Duration,
    mux_limits: MuxLimits,
) -> TestServerDatagramPort {
    test_server_datagram_port_with_outbound(
        RuntimeTelemetry::new(8),
        retention,
        None,
        mux_limits,
        OutboundConfig::Socks5(crate::outbound::ProxyConfig::new(
            listener.local_addr().unwrap().to_string().parse().unwrap(),
            None,
        )),
    )
}

#[tokio::test]
async fn cancelled_target_open_waiter_preserves_same_native_establishment_and_target_socket() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let datagrams =
            held_proxy_datagram_service(&listener, Duration::from_secs(1), MuxLimits::default());
        let session = SessionId(950);
        let flow_id = DatagramFlowId(951);
        let (commands, _commands_rx) = reliable_path_command_channels(4);
        let mut first =
            Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands.clone())));
        let mut control = tokio::select! {
            result = &mut first => panic!("opener completed before held proxy: {result:?}"),
            control = accept_held_socks_datagram_open(&listener) => control,
        };
        let original = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
        drop(first);
        let relay = finish_held_socks_datagram_open(&mut control).await;
        let flow = datagrams
            .open(proxy_datagram_request(session, flow_id, commands))
            .await
            .unwrap();
        let current = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
        assert!(Arc::ptr_eq(&original, &current));
        assert!(Arc::ptr_eq(&original._incarnation, &current._incarnation));
        assert_eq!(
            flow.send(ServerDatagramRequest {
                datagram_id: DatagramId(0),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"same owner")
            })
            .await
            .unwrap(),
            ServerDatagramSendOutcome::Accepted
        );
        let mut packet = [0_u8; 128];
        let (length, peer) = relay.recv_from(&mut packet).await.unwrap();
        let (request, _) = crate::ingress::socks5::parse_udp_datagram(&packet[..length]).unwrap();
        assert_eq!(request.payload.as_ref(), b"same owner");
        assert_eq!(
            flow.send(ServerDatagramRequest {
                datagram_id: DatagramId(1),
                ttl_ms: 1_000,
                payload: Bytes::from_static(b"same socket")
            })
            .await
            .unwrap(),
            ServerDatagramSendOutcome::Accepted
        );
        let (_, second_peer) = relay.recv_from(&mut packet).await.unwrap();
        assert_eq!(peer, second_peer);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err(),
            "no replacement TCP control establishment"
        );
        datagrams.inner.retire_session(session);
        drop(flow);
        use tokio::io::AsyncReadExt;
        assert_eq!(
            control.read(&mut packet).await.unwrap(),
            0,
            "exact owner releases proxy control"
        );
    })
    .await
    .expect("shared target opening/same socket watchdog");
}

#[tokio::test]
async fn cancelled_last_target_open_waiter_releases_registry_slot_after_existing_retention() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let datagrams = held_proxy_datagram_service(&listener, Duration::from_millis(20), MuxLimits { max_streams: 1, ..MuxLimits::default() });
        let session = SessionId(952);
        let flow_id = DatagramFlowId(953);
        let (commands, _commands_rx) = reliable_path_command_channels(1);
        let mut opening = Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands)));
        let mut control = tokio::select! {
            result = &mut opening => panic!("unexpected opener result: {result:?}"),
            control = accept_held_socks_datagram_open(&listener) => control,
        };
        let original = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
        drop(opening);
        while !datagrams.service.flows.lock().unwrap().is_empty() { tokio::task::yield_now().await; }
        assert!(original.retired.load(Ordering::Acquire));
        assert!(original.worker.get().is_none());
        use tokio::io::AsyncReadExt;
        assert_eq!(control.read(&mut [0; 1]).await.unwrap(), 0);
        assert!(matches!(original.opening.borrow().as_ref(), Some(Err(error)) if matches!(error.as_ref(), RuntimeError::SessionRetentionTimeout)));
    }).await.expect("cancelled opener cannot strand the only registry slot");
}

#[tokio::test]
async fn failed_target_initializer_old_waiter_cannot_redial_after_same_key_replacement() {
    use tokio::io::AsyncWriteExt;
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let datagrams = held_proxy_datagram_service(&listener, Duration::from_secs(1), MuxLimits { max_streams: 1, ..MuxLimits::default() });
        let session = SessionId(954);
        let flow_id = DatagramFlowId(955);
        let (commands, _commands_rx) = reliable_path_command_channels(4);
        let mut first = Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands.clone())));
        let mut rejected_control = tokio::select! {
            result = &mut first => panic!("unexpected opener result: {result:?}"),
            control = accept_held_socks_datagram_open(&listener) => control,
        };
        let old = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
        let mut existing_waiter = Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands.clone())));
        assert!(futures::poll!(&mut existing_waiter).is_pending());
        rejected_control.write_all(&[5, 0xff]).await.unwrap();
        let ServerDatagramOpenFailure::TargetUnavailable(first_error) = first.await.unwrap_err().into_failure() else { panic!("typed shared native failure"); };
        assert!(datagrams.service.flows.lock().unwrap().is_empty());
        let mut replacement = Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands)));
        let replacement_control = tokio::select! {
            result = &mut replacement => panic!("replacement should await proxy: {result:?}"),
            control = accept_held_socks_datagram_open(&listener) => control,
        };
        let new = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
        assert!(!Arc::ptr_eq(&old, &new));
        assert!(!Arc::ptr_eq(&old._incarnation, &new._incarnation));
        let result = tokio::select! {
            result = &mut existing_waiter => result,
            extra = listener.accept() => panic!("old waiter started a second detached initializer: {extra:?}"),
        };
        let ServerDatagramOpenFailure::TargetUnavailable(second_error) = result.unwrap_err().into_failure() else { panic!("same immutable failure"); };
        assert!(Arc::ptr_eq(&first_error, &second_error));
        ServerDatagramService::remove_flow_slot_if_current(&datagrams.service.flows, (session, flow_id), &old);
        assert!(Arc::ptr_eq(&new, &datagrams.service.flows.lock().unwrap()[&(session, flow_id)]), "old cleanup never removes replacement");
        drop(replacement);
        datagrams.inner.retire_session(session);
        drop(replacement_control);
    }).await.expect("failed initializer/waiter/replacement fence watchdog");
}

#[tokio::test]
async fn retiring_opening_target_fences_waiters_before_native_cleanup_releases_slot() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let datagrams = held_proxy_datagram_service(
            &listener,
            Duration::from_secs(1),
            MuxLimits {
                max_streams: 1,
                ..MuxLimits::default()
            },
        );
        let session = SessionId(956);
        let flow_id = DatagramFlowId(957);
        let (commands, _commands_rx) = reliable_path_command_channels(4);
        let mut opening =
            Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands)));
        let mut control = tokio::select! {
            result = &mut opening => panic!("unexpected opener result: {result:?}"),
            control = accept_held_socks_datagram_open(&listener) => control,
        };
        let slot = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
        datagrams.inner.retire_session(session);
        assert!(slot.retired.load(Ordering::Acquire));
        assert!(
            datagrams
                .service
                .flows
                .lock()
                .unwrap()
                .contains_key(&(session, flow_id)),
            "retirement publication cannot refund quota before native destructor runs"
        );
        assert!(slot.worker.get().is_none());
        assert!(matches!(
            opening.await.unwrap_err().into_failure(),
            ServerDatagramOpenFailure::AttachmentUnavailable
        ));
        use tokio::io::AsyncReadExt;
        assert_eq!(control.read(&mut [0; 1]).await.unwrap(), 0);
        while !datagrams.service.flows.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(
            slot.worker.get().is_none(),
            "late native completion cannot publish a retired worker"
        );
    })
    .await
    .expect("opening retirement exact cleanup watchdog");
}

#[test]
fn shared_target_open_failure_preserves_reject_drop_and_native_source() {
    assert!(matches!(
        shared_server_datagram_open_error(Arc::new(RuntimeError::RouteRejected)),
        RuntimeError::RouteRejected
    ));
    assert!(matches!(
        shared_server_datagram_open_error(Arc::new(RuntimeError::RouteDropped)),
        RuntimeError::RouteDropped
    ));
    let native = Arc::new(RuntimeError::Io(std::io::Error::from(
        std::io::ErrorKind::ConnectionRefused,
    )));
    let error = shared_server_datagram_open_error(native.clone());
    assert!(
        matches!(&error, RuntimeError::SharedDatagramTargetOpen(source) if Arc::ptr_eq(source, &native))
    );
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .is::<RuntimeError>()
    );
}

#[test]
fn target_setup_failure_scope_preserves_carrier_and_invariant_authority() {
    use crate::outbound::OutboundConnectError as Connect;
    use crate::transport::tcp::TcpTransportError as Tcp;
    for error in [
        RuntimeError::OutboundConnect(Connect::ProxyAuthRejected(255)),
        RuntimeError::OutboundConnect(Connect::ProxyTimeout),
        RuntimeError::OutboundConnect(Connect::Tcp(Tcp::Io(
            std::io::ErrorKind::ConnectionRefused.into(),
        ))),
    ] {
        let failure = ServerDatagramOwnerOpenFailure::target_open(error);
        let copy = failure.clone();
        let ServerDatagramOpenFailure::TargetUnavailable(one) =
            failure.into_open_error().into_failure()
        else {
            panic!("operational target establishment must be flow-local");
        };
        let ServerDatagramOpenFailure::TargetUnavailable(two) =
            copy.into_open_error().into_failure()
        else {
            panic!("all waiters share the same classification");
        };
        assert!(Arc::ptr_eq(&one, &two));
    }
    // The identical TCP error outside the connector phase has no target scope.
    assert!(matches!(
        server_datagram_open_error(RuntimeError::Tcp(Tcp::Io(
            std::io::ErrorKind::ConnectionRefused.into(),
        )))
        .into_failure(),
        ServerDatagramOpenFailure::Runtime(_)
    ));
    for error in [
        RuntimeError::Protocol("target identity mismatch"),
        RuntimeError::AuthenticationRejected("MPP authentication"),
        RuntimeError::GatewayStatePoisoned,
        RuntimeError::OutboundConnect(Connect::TargetResolutionRequired),
        RuntimeError::OutboundConnect(Connect::Tcp(Tcp::WrongUnderlay(
            crate::protocol::UnderlayProtocol::Udp,
        ))),
    ] {
        assert!(matches!(
            ServerDatagramOwnerOpenFailure::target_open(error)
                .into_open_error()
                .into_failure(),
            ServerDatagramOpenFailure::Runtime(_)
        ));
    }
    for refusal in [
        ServerDatagramRouteRefusal::Retired,
        ServerDatagramRouteRefusal::Ineligible,
        ServerDatagramRouteRefusal::StaleAuthority,
    ] {
        assert!(matches!(
            server_datagram_route_open_error(refusal).into_failure(),
            ServerDatagramOpenFailure::AttachmentUnavailable
        ));
    }
    for refusal in [
        ServerDatagramRouteRefusal::WrongFlow,
        ServerDatagramRouteRefusal::WrongTimingScope,
    ] {
        assert!(matches!(
            server_datagram_route_open_error(refusal).into_failure(),
            ServerDatagramOpenFailure::Runtime(RuntimeError::Protocol(_))
        ));
    }
}

#[tokio::test]
async fn concurrent_policy_refused_target_waiters_keep_flow_local_classification() {
    tokio::time::timeout(Duration::from_secs(2), async {
        // Current-thread poll order registers BOTH callers before the fixed
        // owner runs synchronous policy. Repeat with the first caller cancelled.
        for drop_policy in [false, true] {
            for cancel_first in [false, true] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let outbound = OutboundConfig::Socks5(crate::outbound::ProxyConfig::new(
                    listener.local_addr().unwrap().to_string().parse().unwrap(), None,
                ));
                let datagrams = test_server_datagram_port_with_policy(RuntimeTelemetry::new(8),
                    Duration::from_secs(1), None, MuxLimits { max_streams: 1, ..MuxLimits::default() },
                    outbound, Some(if drop_policy { RouteAction::drop() } else { RouteAction::reject() }));
                let session = SessionId(958);
                let flow_id = DatagramFlowId(959);
                let (commands, _commands_rx) = reliable_path_command_channels(4);
                let mut first = Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands.clone())));
                let mut second = Box::pin(datagrams.open(proxy_datagram_request(session, flow_id, commands)));
                assert!(futures::poll!(&mut first).is_pending());
                assert!(futures::poll!(&mut second).is_pending());
                let slot = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
                assert_eq!(slot.open_waiters.load(Ordering::Acquire), 2);
                let classify = |error: ServerDatagramOpenError| {
                    assert!(matches!((drop_policy, error.into_failure()),
                        (false, ServerDatagramOpenFailure::Runtime(RuntimeError::RouteRejected))
                        | (true, ServerDatagramOpenFailure::Runtime(RuntimeError::RouteDropped))));
                };
                if cancel_first { drop(first); } else { classify(first.await.unwrap_err()); }
                classify(second.await.unwrap_err());
                assert!(slot.retired.load(Ordering::Acquire));
                assert!(slot.worker.get().is_none());
                assert!(matches!(slot.opening.borrow().as_ref(), Some(Err(error)) if
                    matches!((drop_policy, error.as_ref()), (false, RuntimeError::RouteRejected) | (true, RuntimeError::RouteDropped))));
                assert!(datagrams.service.flows.lock().unwrap().is_empty());
                assert!(futures::poll!(Box::pin(listener.accept())).is_pending(), "policy refusal never starts native work");
            }
        }
    }).await.expect("policy result shared without changing carrier classification");
}

#[tokio::test]
async fn opening_detach_retirement_rechecks_new_waiter_under_membership_fence() {
    let datagrams = test_server_datagram_port(RuntimeTelemetry::new(4));
    let flow_id = DatagramFlowId(961);
    let slot = datagrams
        .service
        .flow_slot(
            (SessionId(960), flow_id),
            TargetAddr::Ip("127.0.0.1:5300".parse().unwrap()),
            None,
        )
        .unwrap();
    // Owner observed zero and an expired detached deadline; a neutral caller
    // registers before the retirement commit. Its demand must win the recheck.
    assert_eq!(slot.open_waiters.load(Ordering::Acquire), 0);
    let waiter = ServerDatagramOpenWaiter::new(slot.clone()).unwrap();
    assert!(!retire_detached_server_datagram_attachments(
        flow_id,
        &Arc::downgrade(&slot)
    ));
    assert!(!slot.retired.load(Ordering::Acquire));
    drop(waiter);
    assert!(retire_detached_server_datagram_attachments(
        flow_id,
        &Arc::downgrade(&slot)
    ));
    assert!(matches!(
        ServerDatagramOpenWaiter::new(slot.clone()),
        Err(RuntimeError::ReliablePathRetired)
    ));
}

#[path = "tests_server_u10.rs"]
mod tests_server_u10;

#[path = "tests_server_attachment_retirement.rs"]
mod tests_server_attachment_retirement;

#[path = "tests_server_attachment_cancel.rs"]
mod tests_server_attachment_cancel;
