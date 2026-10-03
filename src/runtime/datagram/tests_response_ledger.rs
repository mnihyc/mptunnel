//! Real registry/queue ownership regressions. No fake native capacity cursor.
//!
//! The ledger now exports bounded exact settlements; it owns no refusal gates.
//! Manually settled writer guards below test ledger mechanics, not production
//! source reachability. Even the test using real Quinn refusal cursors injects
//! those cursors into synthetic receipts and supplies no richer native evidence.
//!
//! Integration obligations in tests_response_owner: install extracted shared
//! gates before retry; reject self-retry after receipt/Product/structural wakes;
//! preserve unchanged gates across temporary route ineligibility; clear only
//! exact-queue or exact-native evidence; reject missing richer native evidence;
//! retain queued A when alternate B refuses and discover C with only B's refund.
//! No per-response refusal collection or stand-in shared owner is recreated here.
use super::*;
use crate::product::PrincipalPermit;
use crate::protocol::{
    ConfiguredMemberSlot, Frame, PathId, PathUsage, SessionId, UnderlayProtocol,
};
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_command,
};
use crate::runtime::path::{
    ServerCarrierPathRegistration, ServerCarrierPeer, ServerLocalPathProperties, ServerStreamPort,
};
use crate::runtime::stream::ServerReliableStreamRegistry;
use std::sync::atomic::AtomicBool;

const SESSION: SessionId = SessionId(4100);
const FLOW: DatagramFlowId = DatagramFlowId(4101);
const RESPONSE: DatagramId = DatagramId(4102);
// Branch fixture values, not production defaults or retry parameters.
const OPPORTUNITY: Duration = Duration::from_secs(1);
const LIFETIME: Duration = Duration::from_secs(30);

struct Route {
    _registration: ServerCarrierPathRegistration,
    _attachment: Arc<crate::runtime::path::ServerDatagramAttachmentLifetime>,
    route: ServerDatagramResponseRoute,
    queue: ReliablePathCommandReceivers,
}

fn register(
    owner: &ServerStreamPort,
    underlay: UnderlayProtocol,
    slot: u16,
    path: u16,
) -> ServerCarrierPathRegistration {
    owner
        .register_carrier_path_with_observed_peer_and_authority(
            SESSION,
            underlay,
            PathId(path),
            ConfiguredMemberSlot(slot),
            ServerLocalPathProperties::default(),
            PathUsage::Available,
            1,
            PrincipalPermit::for_test("response-ledger-peer"),
            ServerCarrierPeer::fixed("203.0.113.7:51000".parse().unwrap()),
            None,
        )
        .unwrap()
}

fn scope() -> (
    ServerStreamPort,
    ServerCarrierPathRegistration,
    ServerDatagramFlowAuthority,
) {
    let owner = Arc::new(ServerReliableStreamRegistry::new(8)).path_port();
    let anchor = register(&owner, UnderlayProtocol::Tcp, 0, 0);
    let flow = ServerDatagramFlowAuthority::for_slot(
        &owner,
        SESSION,
        FLOW,
        Arc::new(()),
        Arc::new(AtomicBool::new(false)),
        anchor.session_retirement(),
        owner.session_execution_domain(SESSION).unwrap(),
    )
    .unwrap();
    (owner, anchor, flow)
}

fn route(
    owner: &ServerStreamPort,
    flow: &ServerDatagramFlowAuthority,
    underlay: UnderlayProtocol,
    slot: u16,
    path: u16,
) -> Route {
    let registration = register(owner, underlay, slot, path);
    let (commands, queue) = reliable_path_command_channels(1);
    let carrier = owner.datagram_carrier_for_test(&registration, commands);
    let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    let route = carrier.bind_flow(flow, &attachment).unwrap();
    Route {
        _registration: registration,
        _attachment: attachment,
        route,
        queue,
    }
}

fn response(flow: &ServerDatagramFlowAuthority) -> ResponseLedger {
    ResponseLedger::new(
        flow.clone(),
        RESPONSE,
        Bytes::from_static(b"whole response"),
        Instant::now() + LIFETIME,
        Arc::new(Notify::new()),
    )
}

fn publish(ledger: &mut ResponseLedger, route: &Route) {
    ledger
        .publish(route.route.observe().unwrap(), OPPORTUNITY)
        .unwrap();
}

fn advance_without_refusal(ledger: &mut ResponseLedger) {
    assert!(
        ledger
            .advance(Instant::now())
            .into_iter()
            .all(|entry| entry.is_none()),
        "this transition must not emit a definite no-emission settlement"
    );
}

fn take_one_synthetic_refusal(
    ledger: &mut ResponseLedger,
    route: &ServerDatagramResponseRoute,
    expected: ServerDatagramWriteRefusal,
) -> ResponseSettlement {
    let mut settlements = ledger.advance(Instant::now()).into_iter().flatten();
    let settlement = settlements.next().expect("one exact refunded attempt");
    assert!(
        settlements.next().is_none(),
        "only the settled attempt is refunded"
    );
    assert!(settlement.source.same_attachment(route));
    assert!(settlement.source.matches_response(route.flow()));
    assert_eq!(settlement.source.carrier(), route.identity());
    assert_eq!(settlement.source.member(), route.member());
    assert_eq!(settlement.refusal, expected);
    assert!(
        settlement.native_refusal.is_none(),
        "synthetic ledger receipt must not invent actual writer geometry/charge evidence"
    );
    settlement
}

fn writer(route: &mut Route, deadline: Instant) -> ServerDatagramWriteGuard {
    let command = try_recv_reliable_path_command(&mut route.queue).expect("real queued command");
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        settlement,
    } = command
    else {
        panic!("guard and complete response share one real command");
    };
    assert_eq!(expires_at, deadline);
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: FLOW, datagram_id: RESPONSE, payload, .. }
        if payload == Bytes::from_static(b"whole response"))
    );
    route.queue.release_pending_command_bytes(bytes);
    settlement
}

#[tokio::test(start_paused = true)]
async fn response_ledger_v2_no_emission_rotations_do_not_exhaust_lifetime_member_inventory() {
    let (owner, _anchor, flow) = scope();
    let mut ledger = response(&flow);
    // More historical candidates than the registry's concurrent bound. Each
    // synthetic no-emission receipt is exported once and refunds its token;
    // the ledger retains no attachment-refusal inventory.
    for id in 1..20 {
        let mut candidate = route(&owner, &flow, UnderlayProtocol::Udp, id, id);
        ledger.current_routes_changed();
        publish(&mut ledger, &candidate);
        let mut guard = writer(&mut candidate, ledger.deadline());
        assert!(guard.try_start(ledger.deadline()));
        guard.not_admitted();
        let settlement = take_one_synthetic_refusal(
            &mut ledger,
            &candidate.route,
            ServerDatagramWriteRefusal::Unspecified,
        );
        assert_eq!(ledger.possible_emissions(), 0);
        advance_without_refusal(&mut ledger);
        ledger.current_routes_changed();
        assert!(
            ledger.ready(Instant::now()),
            "refund preserves an open opportunity"
        );
        // No second publication to this unchanged refused source: suppressing
        // it requires the shared owner's installed gate, tested separately.
        ledger.park();
        assert_eq!(ledger.next_wake(), Some(ledger.deadline()));
        assert!(settlement.source.same_attachment(&candidate.route));
        drop(candidate);
    }
    let mut healthy = route(&owner, &flow, UnderlayProtocol::Udp, 20, 20);
    ledger.current_routes_changed();
    publish(&mut ledger, &healthy);
    let mut guard = writer(&mut healthy, ledger.deadline());
    assert!(guard.try_start(ledger.deadline()));
    guard.admitted();
    advance_without_refusal(&mut ledger);
    assert_eq!(ledger.possible_emissions(), 1);
}

#[tokio::test(start_paused = true)]
async fn response_ledger_v2_native_spend_blocks_same_member_replacement_but_not_other_underlay() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let replacement = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 2);
    let mut b = route(&owner, &flow, UnderlayProtocol::Udp, 1, 3);

    let mut ledger = response(&flow);
    publish(&mut ledger, &a);
    let mut first = writer(&mut a, ledger.deadline());
    assert!(first.try_start(ledger.deadline()));
    first.admitted();
    advance_without_refusal(&mut ledger);
    ledger.current_routes_changed();
    assert!(
        !ledger.ready(Instant::now()),
        "attachment change does not advance timer"
    );
    tokio::time::advance(OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    assert!(matches!(
        ledger.publish(replacement.route.observe().unwrap(), OPPORTUNITY),
        Err(ResponsePublicationRefusal::AttemptedMember)
    ));
    publish(&mut ledger, &b);
    let mut second = writer(&mut b, ledger.deadline());
    assert!(second.try_start(ledger.deadline()));
    second.admitted();
    advance_without_refusal(&mut ledger);
    assert_eq!(ledger.possible_emissions(), 2);
    assert!(ledger.payload().is_none());
    assert_eq!(ledger.next_wake(), Some(ledger.deadline()));
    assert_eq!(
        ledger.attempts[0].as_ref().unwrap().timing.carrier,
        a.route.identity()
    );
    assert!(ledger.acknowledge(&b.route.response_feedback_source(), RESPONSE));
    assert_eq!(ledger.retired(), Some(ResponseRetirement::Acknowledged));
}

#[tokio::test(start_paused = true)]
async fn response_ledger_v2_queued_original_survives_alternate_native_size_refusal() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut b = route(&owner, &flow, UnderlayProtocol::Udp, 2, 2);
    let mut ledger = response(&flow);
    publish(&mut ledger, &a);
    tokio::time::advance(OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    ledger.park();
    assert_eq!(ledger.possible_emissions(), 1);
    assert_eq!(ledger.next_wake(), Some(ledger.deadline()));
    ledger.current_routes_changed();
    publish(&mut ledger, &b);
    assert_eq!(ledger.possible_emissions(), 2);
    assert!(
        !ledger.ready(Instant::now()),
        "two queued commands reserve both possible emissions"
    );
    let mut active = writer(&mut b, ledger.deadline());
    assert!(active.try_start(ledger.deadline()));
    // Synthetic codec refusal exercises custody; it is not a native producer.
    active.not_admitted_because(ServerDatagramWriteRefusal::NativePayloadTooLarge(None));
    let settlement = take_one_synthetic_refusal(
        &mut ledger,
        &b.route,
        ServerDatagramWriteRefusal::NativePayloadTooLarge(None),
    );
    assert_eq!(ledger.possible_emissions(), 1);
    advance_without_refusal(&mut ledger);
    ledger.current_routes_changed();
    // The shared owner must install this exact refusal before choosing B/C.
    // These ledger checks deliberately do not invent a local refusal gate.
    assert!(settlement.source.same_attachment(&b.route));
    ledger.park();
    let mut original = writer(&mut a, ledger.deadline());
    assert!(
        original.try_start(ledger.deadline()),
        "viable original was not cancelled for an unproven alternate"
    );
    original.admitted();
    advance_without_refusal(&mut ledger);
    assert_eq!(ledger.possible_emissions(), 1);
    assert!(ledger.acknowledge(&a.route.response_feedback_source(), RESPONSE));
    assert_eq!(ledger.retired(), Some(ResponseRetirement::Acknowledged));
}

#[tokio::test(start_paused = true)]
async fn response_ledger_v2_started_unknown_never_refunds_and_expiry_cleans_exact_receipts() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut b = route(&owner, &flow, UnderlayProtocol::Udp, 2, 2);

    let mut ledger = response(&flow);
    publish(&mut ledger, &a);
    let mut first = writer(&mut a, ledger.deadline());
    assert!(first.try_start(ledger.deadline()));
    tokio::time::advance(OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    publish(&mut ledger, &b);
    assert_eq!(
        ledger.possible_emissions(),
        2,
        "Started operation defeats queued cancellation"
    );
    drop(first);
    advance_without_refusal(&mut ledger);
    assert!(
        ledger.payload().is_some(),
        "unstarted second remains potentially refundable"
    );
    tokio::time::advance(LIFETIME).await;
    advance_without_refusal(&mut ledger);
    let mut cancelled = writer(&mut b, ledger.deadline());
    assert!(!cancelled.try_start(ledger.deadline()));
    assert_eq!(ledger.retired(), Some(ResponseRetirement::Expired));
    assert_eq!(ledger.possible_emissions(), 0);
    advance_without_refusal(&mut ledger);
    assert_eq!(ledger.next_wake(), None);
}

#[tokio::test(start_paused = true)]
async fn response_ledger_v2_receipt_time_and_old_positive_do_not_renew_or_cross_flow_generation() {
    let (owner, anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Udp, 1, 1);

    let mut ledger = response(&flow);
    publish(&mut ledger, &a);
    let mut writer = writer(&mut a, ledger.deadline());
    assert!(writer.try_start(ledger.deadline()));
    let accepted_at = Instant::now();
    writer.admitted();
    tokio::time::advance(OPPORTUNITY + OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    assert!(
        ledger.ready(Instant::now()),
        "owner observation cannot restart accepted_at + opportunity"
    );
    assert_eq!(ledger.next_wake(), Some(ledger.deadline()));
    assert!(accepted_at < Instant::now());
    let source = a.route.response_feedback_source();
    let fresh = ServerDatagramFlowAuthority::for_slot(
        &owner,
        SESSION,
        FLOW,
        Arc::new(()),
        Arc::new(AtomicBool::new(false)),
        anchor.session_retirement(),
        owner.session_execution_domain(SESSION).unwrap(),
    )
    .unwrap();
    let mut replacement = response(&fresh);
    assert!(!replacement.acknowledge(&source, RESPONSE));
    drop(a);
    assert!(
        ledger.acknowledge(&source, RESPONSE),
        "positive old authority survives physical retirement"
    );
    assert_eq!(ledger.retired(), Some(ResponseRetirement::Acknowledged));
}

#[tokio::test(start_paused = true)]
async fn response_ledger_real_product_slot_publishes_after_queue_release() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut ledger = response(&flow);
    let held = a
        .route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), ledger.deadline())
        .unwrap();
    assert!(matches!(
        ledger.publish(a.route.observe().unwrap(), OPPORTUNITY),
        Err(ResponsePublicationRefusal::Route(
            ServerDatagramRouteRefusal::QueueFull
        ))
    ));
    assert_eq!(ledger.possible_emissions(), 0);
    advance_without_refusal(&mut ledger);
    ledger.park();
    // Actual semaphore wait, armed while the borrowed reservation holds the
    // exact slot. Product readiness is not writer/native settlement evidence.
    let wait = a.route.priority_queue().reserve();
    tokio::pin!(wait);
    assert!(futures::poll!(wait.as_mut()).is_pending());
    drop(held);
    let slot = tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .expect("finite actual Product slot release")
        .unwrap();
    assert_eq!(
        ledger.possible_emissions(),
        0,
        "raw ready credit is not an emission"
    );
    ledger.current_routes_changed();
    ledger
        .publish_with_slot(a.route.observe().unwrap(), OPPORTUNITY, slot)
        .unwrap();
    assert_eq!(ledger.possible_emissions(), 1);
    ledger.retire(ResponseRetirement::Evicted);
    assert_eq!(ledger.next_wake(), None);
    let mut write = writer(&mut a, ledger.deadline());
    assert!(
        !write.try_start(ledger.deadline()),
        "eviction cancels exact queued custody"
    );
    advance_without_refusal(&mut ledger);
    // The owner must independently retain any unrelated native refusal while
    // servicing this Product slot; no ledger-level clear operation exists.
}

#[tokio::test(start_paused = true)]
async fn response_ledger_v2_park_preserves_opportunity_after_late_original_refund() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut b = route(&owner, &flow, UnderlayProtocol::Udp, 2, 2);
    let c = route(&owner, &flow, UnderlayProtocol::Udp, 3, 3);
    let mut ledger = response(&flow);
    publish(&mut ledger, &a);
    let mut first = writer(&mut a, ledger.deadline());
    assert!(first.try_start(ledger.deadline()));
    tokio::time::advance(OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    publish(&mut ledger, &b);
    let mut second = writer(&mut b, ledger.deadline());
    assert!(second.try_start(ledger.deadline()));
    second.admitted();
    first.not_admitted();
    let settlement = take_one_synthetic_refusal(
        &mut ledger,
        &a.route,
        ServerDatagramWriteRefusal::Unspecified,
    );
    assert_eq!(ledger.possible_emissions(), 1);
    assert!(settlement.source.same_attachment(&a.route));
    ledger.park();
    ledger.current_routes_changed();
    assert!(
        ledger.ready(Instant::now()),
        "parking cannot consume the exact refunded opportunity"
    );
    publish(&mut ledger, &c);
    assert_eq!(ledger.possible_emissions(), 2);
}

#[tokio::test(start_paused = true)]
async fn response_ledger_extracts_refusal_before_temporary_route_ineligibility() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut ledger = response(&flow);
    publish(&mut ledger, &a);
    let mut write = writer(&mut a, ledger.deadline());
    assert!(write.try_start(ledger.deadline()));
    write.not_admitted_because(ServerDatagramWriteRefusal::NativePayloadTooLarge(None));
    let settlement = take_one_synthetic_refusal(
        &mut ledger,
        &a.route,
        ServerDatagramWriteRefusal::NativePayloadTooLarge(None),
    );
    a._registration
        .set_state(crate::protocol::PeerPathState::Failed);
    assert!(a.route.is_live());
    assert!(matches!(
        a.route.observe(),
        Err(ServerDatagramRouteRefusal::Ineligible)
    ));
    ledger.current_routes_changed();
    advance_without_refusal(&mut ledger);
    a._registration
        .set_state(crate::protocol::PeerPathState::Active);
    assert!(a.route.observe().is_ok());
    assert!(settlement.source.same_attachment(&a.route));
    assert_eq!(
        settlement.refusal,
        ServerDatagramWriteRefusal::NativePayloadTooLarge(None)
    );
    assert_eq!(ledger.possible_emissions(), 0);
    // The exported source identity survives temporary ineligibility unchanged.
    // Keeping its shared gate (and rejecting a same-source retry) is now an
    // owner integration obligation, not a ledger refusal-Vec assertion.
    advance_without_refusal(&mut ledger);
    a._registration.begin_retirement();
    assert!(!a.route.is_live());
    assert!(
        settlement.source.matches_response(&flow),
        "source provenance and live inventory are distinct"
    );
    assert!(settlement.source.same_attachment(&a.route));
    ledger.park();
    assert_eq!(ledger.next_wake(), Some(ledger.deadline()));
}

#[tokio::test(start_paused = true)]
async fn response_ledger_binds_exact_product_slot_after_real_release() {
    let (owner, _anchor, flow) = scope();
    let a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut b = route(&owner, &flow, UnderlayProtocol::Udp, 2, 2);
    let mut ledger = response(&flow);
    let held = a
        .route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), ledger.deadline())
        .unwrap();
    assert!(matches!(
        ledger.publish(a.route.observe().unwrap(), OPPORTUNITY),
        Err(ResponsePublicationRefusal::Route(
            ServerDatagramRouteRefusal::QueueFull
        ))
    ));
    publish(&mut ledger, &b);
    let mut write = writer(&mut b, ledger.deadline());
    assert!(write.try_start(ledger.deadline()));
    // Deliberately synthetic: EncodingFailed is not claimed reachable for a
    // correctly bound production writer. The exact reason must still export.
    write.not_admitted_because(ServerDatagramWriteRefusal::EncodingFailed);
    let settlement = take_one_synthetic_refusal(
        &mut ledger,
        &b.route,
        ServerDatagramWriteRefusal::EncodingFailed,
    );
    assert_eq!(ledger.possible_emissions(), 0);
    let a_queue = a.route.priority_queue();
    let b_queue = b.route.priority_queue();
    assert!(!a_queue.same_queue(&b_queue));
    let wait = a_queue.reserve();
    tokio::pin!(wait);
    assert!(futures::poll!(wait.as_mut()).is_pending());
    // A different queue's real slot can become ready and be returned without
    // supplying any credit to A's still-full exact queue.
    let other = tokio::time::timeout(Duration::from_secs(1), b_queue.reserve())
        .await
        .expect("finite other-queue reservation")
        .unwrap();
    drop(other);
    assert!(futures::poll!(wait.as_mut()).is_pending());
    drop(held);
    let slot = tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .expect("finite exact Product release wake")
        .unwrap();
    assert!(settlement.source.same_attachment(&b.route));
    assert_eq!(
        settlement.refusal,
        ServerDatagramWriteRefusal::EncodingFailed
    );
    advance_without_refusal(&mut ledger);
    ledger.park();
    ledger.current_routes_changed();
    ledger
        .publish_with_slot(a.route.observe().unwrap(), OPPORTUNITY, slot)
        .unwrap();
    assert_eq!(ledger.possible_emissions(), 1);
    // Owner tests must reject native/static self-retry from Product events;
    // extracting this settlement does not install a stand-in gate here.
}

#[tokio::test]
async fn response_ledger_extracts_real_native_reason_from_synthetic_receipts() {
    tokio::time::timeout(Duration::from_secs(10), async {
        // Real Quinn TLS with the exact generated certificate as trust root.
        // No fake cursor or access to transport-private crypto configuration.
        // This isolates real native cursor→synthetic receipt→ledger extraction.
        // Binding the actual MPP writer and exporting its richer native evidence
        // is a separate producer/shared-owner integration gate.
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let key =
            rustls::pki_types::PrivateKeyDer::Pkcs8(certificate.signing_key.serialize_der().into());
        const QUEUE: usize = 4096; // Finite pressure geometry, not runtime policy.
        let mut transport = quinn::TransportConfig::default();
        transport
            .datagram_send_buffer_size(QUEUE)
            .datagram_receive_buffer_size(Some(2 * QUEUE))
            .mtu_discovery_config(None);
        let transport = Arc::new(transport);
        let mut server_config =
            quinn::ServerConfig::with_single_cert(vec![certificate.cert.der().clone()], key)
                .unwrap();
        server_config.transport = transport.clone();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate.cert.der().clone()).unwrap();
        let mut client_config =
            quinn::ClientConfig::with_root_certificates(Arc::new(roots)).unwrap();
        client_config.transport_config(transport);
        let server_endpoint =
            quinn::Endpoint::server(server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
        let mut client_endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client_endpoint.set_default_client_config(client_config);
        let (client, server) = tokio::join!(
            client_endpoint
                .connect(server_endpoint.local_addr().unwrap(), "localhost")
                .unwrap(),
            async { server_endpoint.accept().await.unwrap().await },
        );
        let client = client.unwrap();
        let server = server.unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let maximum = client.max_datagram_size().unwrap();
        let oversized = client
            .try_send_datagram_batch_until_observed(
                vec![Bytes::from(vec![0; maximum + 1])],
                deadline,
            )
            .unwrap_err();
        assert_eq!(oversized.error, quinn::SendDatagramBatchError::TooLarge);
        let unfit = client
            .try_send_datagram_batch_until_observed(vec![Bytes::new(); QUEUE + 1], deadline)
            .unwrap_err();
        assert_eq!(unfit.error, quinn::SendDatagramBatchError::BufferTooSmall);
        // No await occurs during fill, so the current-thread native driver
        // cannot packetize between admissions and the final real Blocked.
        let blocked = loop {
            match client.try_send_datagram_batch_until_observed(
                vec![Bytes::from(vec![0; maximum])],
                deadline,
            ) {
                Ok(()) => {}
                Err(error) => {
                    assert_eq!(error.error, quinn::SendDatagramBatchError::Blocked);
                    break error;
                }
            }
        };
        let cases = [
            (
                ServerDatagramWriteRefusal::NativeBlocked(blocked.capacity.clone()),
                blocked.capacity,
                true,
            ),
            (
                ServerDatagramWriteRefusal::NativeQueueTooSmall(unfit.capacity.clone()),
                unfit.capacity,
                false,
            ),
            (
                ServerDatagramWriteRefusal::NativePayloadTooLarge(Some(oversized.capacity.clone())),
                oversized.capacity,
                false,
            ),
        ];
        let (owner, _anchor, flow) = scope();
        let mut a = route(&owner, &flow, UnderlayProtocol::Udp, 1, 1);

        for (reason, expected, release_matters) in cases {
            let mut ledger = response(&flow);
            publish(&mut ledger, &a);
            let mut write = writer(&mut a, ledger.deadline());
            assert!(write.try_start(ledger.deadline()));
            // The cursor comes from a real Quinn refusal above. This guard is
            // still synthetic: no actual MPP adapter geometry/charge is minted.
            write.not_admitted_because(reason.clone());
            let settlement = take_one_synthetic_refusal(&mut ledger, &a.route, reason);
            let (cursor, actual_release_matters) = match &settlement.refusal {
                ServerDatagramWriteRefusal::NativeBlocked(cursor) => (cursor, true),
                ServerDatagramWriteRefusal::NativeQueueTooSmall(cursor)
                | ServerDatagramWriteRefusal::NativePayloadTooLarge(Some(cursor)) => {
                    (cursor, false)
                }
                _ => panic!("native refusal kind changed during extraction"),
            };
            assert_eq!(cursor, &expected);
            assert_eq!(actual_release_matters, release_matters);
            assert_eq!(ledger.possible_emissions(), 0);
            advance_without_refusal(&mut ledger);
            // The shared owner must reject missing native_refusal evidence;
            // this test proves exact extraction, not production gate admission.
        }
        client.close(0u32.into(), b"ledger native gate test complete");
        server.close(0u32.into(), b"ledger native gate test complete");
        client_endpoint.close(0u32.into(), b"ledger native gate test complete");
        server_endpoint.close(0u32.into(), b"ledger native gate test complete");
        tokio::join!(client_endpoint.wait_idle(), server_endpoint.wait_idle());
    })
    .await
    .expect("finite real native refusal fixture");
}

#[tokio::test(start_paused = true)]
async fn response_ledger_exports_two_refusals_once_without_hidden_publication_reap() {
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);
    let mut b = route(&owner, &flow, UnderlayProtocol::Udp, 2, 2);
    let mut c = route(&owner, &flow, UnderlayProtocol::Udp, 3, 3);
    let mut ledger = response(&flow);
    let deadline = ledger.deadline();
    publish(&mut ledger, &a);
    tokio::time::advance(OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    publish(&mut ledger, &b);
    tokio::time::advance(OPPORTUNITY).await;
    advance_without_refusal(&mut ledger);
    let mut first = writer(&mut a, deadline);
    let mut second = writer(&mut b, deadline);
    assert!(first.try_start(deadline));
    assert!(second.try_start(deadline));
    // Both guards are deliberately synthetic. The test covers transfer of
    // exact receipt outcomes, not reachability of either production cause.
    first.not_admitted_because(ServerDatagramWriteRefusal::Unspecified);
    second.not_admitted_because(ServerDatagramWriteRefusal::NativePayloadTooLarge(None));
    assert_eq!(
        ledger.possible_emissions(),
        2,
        "unprocessed terminal receipts still conservatively occupy their tokens"
    );
    assert!(
        matches!(
            ledger.publish(c.route.observe().unwrap(), OPPORTUNITY),
            Err(ResponsePublicationRefusal::EmissionLimit)
        ),
        "publication must not silently refund and consume a token before evidence extraction"
    );
    assert!(try_recv_reliable_path_command(&mut c.queue).is_none());
    let settlements = ledger.advance(Instant::now());
    assert_eq!(settlements.iter().flatten().count(), 2);
    let mut saw_a = false;
    let mut saw_b = false;
    for settlement in settlements.into_iter().flatten() {
        assert!(settlement.source.matches_response(&flow));
        assert!(settlement.native_refusal.is_none());
        if settlement.source.same_attachment(&a.route) {
            assert!(!saw_a, "one exact export for A");
            saw_a = true;
            assert_eq!(settlement.refusal, ServerDatagramWriteRefusal::Unspecified);
        } else if settlement.source.same_attachment(&b.route) {
            assert!(!saw_b, "one exact export for B");
            saw_b = true;
            assert_eq!(
                settlement.refusal,
                ServerDatagramWriteRefusal::NativePayloadTooLarge(None)
            );
        } else {
            panic!("settlement came from an unpublished attachment");
        }
    }
    assert!(saw_a && saw_b);
    assert_eq!(ledger.possible_emissions(), 0);
    assert_eq!(ledger.deadline(), deadline);
    assert!(ledger.ready(Instant::now()));
    advance_without_refusal(&mut ledger);
    // The actual owner installs the extracted gates before this choice. C is
    // a different source here, so no mock gate table is needed for the token test.
    publish(&mut ledger, &c);
    assert_eq!(ledger.possible_emissions(), 1);
    assert_eq!(ledger.deadline(), deadline);
}

#[tokio::test(start_paused = true)]
async fn response_opportunity_uses_actual_admission_time_even_when_owner_observes_late() {
    use crate::model::capacity::TRANSPORT_TIMER_GRANULARITY;
    use crate::model::timing::datagram_response_opportunity;
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);

    let mut ledger = response(&flow);
    let created_at = Instant::now();
    let original_deadline = ledger.deadline();
    let snapshot = a.route.observe().unwrap();
    let opportunity = datagram_response_opportunity(snapshot.timing.peer);
    ledger.publish(snapshot, opportunity).unwrap();
    let mut write = writer(&mut a, original_deadline);
    let step = TRANSPORT_TIMER_GRANULARITY;
    assert!(opportunity > step * 2);
    tokio::time::advance(step * 2).await;
    let admitted_at = Instant::now();
    assert!(write.try_start(original_deadline));
    write.admitted();
    // Observe after the original handoff clock, but still before actual native
    // admission + the captured interval. Neither observation-now nor enqueue
    // time is the correct replacement for the native receipt's timestamp.
    tokio::time::advance(opportunity - step).await;
    assert!(Instant::now() > created_at + opportunity);
    advance_without_refusal(&mut ledger);
    assert!(!ledger.ready(Instant::now()));
    assert_eq!(ledger.next_wake(), Some(admitted_at + opportunity));
    assert_eq!(ledger.deadline(), original_deadline);
    tokio::time::advance(step).await;
    advance_without_refusal(&mut ledger);
    assert!(ledger.ready(Instant::now()));
    assert_eq!(ledger.next_wake(), Some(original_deadline));
}

#[tokio::test(start_paused = true)]
async fn response_opportunity_before_at_or_beyond_creation_deadline_keeps_expiry_authority() {
    use crate::model::capacity::TRANSPORT_TIMER_GRANULARITY;
    use crate::model::timing::datagram_response_opportunity;
    // Exercise both command-handoff and native-admitted opportunity clocks.
    for admitted in [false, true] {
        for deadline_position in 0..3 {
            let (owner, _anchor, flow) = scope();
            let mut a = route(&owner, &flow, UnderlayProtocol::Udp, 1, 1);

            let snapshot = a.route.observe().unwrap();
            let opportunity = datagram_response_opportunity(snapshot.timing.peer);
            let created_at = Instant::now();
            let lifetime = match deadline_position {
                0 => opportunity - TRANSPORT_TIMER_GRANULARITY,
                1 => opportunity,
                _ => opportunity + TRANSPORT_TIMER_GRANULARITY,
            };
            let deadline = created_at + lifetime;
            let mut ledger = ResponseLedger::new(
                flow.clone(),
                RESPONSE,
                Bytes::from_static(b"whole response"),
                deadline,
                Arc::new(Notify::new()),
            );
            ledger.publish(snapshot, opportunity).unwrap();
            let mut write = Some(writer(&mut a, deadline));
            if admitted {
                let mut native = write.take().unwrap();
                assert!(native.try_start(deadline));
                native.admitted();
                advance_without_refusal(&mut ledger);
            }
            let due = (created_at + opportunity).min(deadline);
            assert_eq!(ledger.next_wake(), Some(due));
            tokio::time::advance(due.duration_since(Instant::now()) - Duration::from_nanos(1))
                .await;
            advance_without_refusal(&mut ledger);
            assert!(!ledger.ready(Instant::now()));
            assert_eq!(ledger.retired(), None);
            tokio::time::advance(Duration::from_nanos(1)).await;
            advance_without_refusal(&mut ledger);
            assert_eq!(ledger.deadline(), deadline);
            if due < deadline {
                assert!(ledger.ready(Instant::now()));
                assert_eq!(ledger.retired(), None);
                assert_eq!(ledger.next_wake(), Some(deadline));
                tokio::time::advance(deadline.duration_since(Instant::now())).await;
                advance_without_refusal(&mut ledger);
            }
            assert!(!ledger.ready(Instant::now()));
            assert_eq!(ledger.retired(), Some(ResponseRetirement::Expired));
            assert_eq!(ledger.next_wake(), None);
            if !admitted {
                assert!(
                    !write.as_mut().unwrap().try_start(deadline),
                    "expiry cancels the exact unstarted command"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn response_opportunity_offered_during_handoff_is_not_reissued_by_late_admission() {
    use crate::model::timing::datagram_response_opportunity;
    let (owner, _anchor, flow) = scope();
    let mut a = route(&owner, &flow, UnderlayProtocol::Tcp, 1, 1);

    let mut ledger = response(&flow);
    let snapshot = a.route.observe().unwrap();
    let opportunity = datagram_response_opportunity(snapshot.timing.peer);
    ledger.publish(snapshot, opportunity).unwrap();
    let mut write = writer(&mut a, ledger.deadline());
    tokio::time::advance(opportunity).await;
    advance_without_refusal(&mut ledger);
    assert!(ledger.ready(Instant::now()));
    ledger.park();
    assert!(write.try_start(ledger.deadline()));
    write.admitted();
    advance_without_refusal(&mut ledger);
    assert!(
        !ledger.ready(Instant::now()),
        "one handoff opportunity cannot be minted twice"
    );
    assert_eq!(ledger.next_wake(), Some(ledger.deadline()));
}
