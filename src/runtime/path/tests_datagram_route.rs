use super::*;
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_command,
};
use crate::runtime::stream::ServerReliableStreamRegistry;
use std::time::Duration;

#[path = "tests_datagram_attachment_lifetime.rs"]
mod attachment_lifetime;

const SESSION: SessionId = SessionId(410);
const FLOW: DatagramFlowId = DatagramFlowId(411);

fn owner() -> ServerStreamPort {
    Arc::new(ServerReliableStreamRegistry::new(8)).path_port()
}

fn registration(
    owner: &ServerStreamPort,
    underlay: UnderlayProtocol,
    id: u16,
) -> ServerCarrierPathRegistration {
    owner
        .register_carrier_path_with_observed_peer_and_authority(
            SESSION,
            underlay,
            PathId(id),
            ConfiguredMemberSlot(id),
            ServerLocalPathProperties::default(),
            PathUsage::Available,
            1,
            PrincipalPermit::for_test("datagram-route-peer"),
            ServerCarrierPeer::fixed("203.0.113.7:51000".parse().unwrap()),
            None,
        )
        .unwrap()
}

fn flow(
    owner: &ServerStreamPort,
    registration: &ServerCarrierPathRegistration,
) -> ServerDatagramFlowAuthority {
    ServerDatagramFlowAuthority::for_slot(
        owner,
        SESSION,
        FLOW,
        Arc::new(()),
        Arc::new(AtomicBool::new(false)),
        registration.session_retirement(),
        owner.session_execution_domain(SESSION).unwrap(),
    )
    .unwrap()
}

fn route(
    owner: &ServerStreamPort,
    registration: &ServerCarrierPathRegistration,
    flow: &ServerDatagramFlowAuthority,
) -> (
    ServerDatagramResponseRoute,
    Arc<ServerDatagramAttachmentLifetime>,
    ReliablePathCommandReceivers,
) {
    let (commands, incoming) = reliable_path_command_channels(1);
    let carrier = owner
        .datagram_carrier_authority(registration)
        .unwrap()
        .bind_commands(commands);
    let attachment = ServerDatagramAttachmentLifetime::new();
    let route = carrier.bind_flow(flow, &attachment).unwrap();
    (route, attachment, incoming)
}

/// Deliberately activate the same complete numeric identity in another real
/// registry. Global process allocation normally avoids this collision; a
/// registry-issued capability must still reject it, not trust that accident.
fn colliding_registration(
    owner: &ServerStreamPort,
    source: &ServerCarrierPathRegistration,
) -> ServerCarrierPathRegistration {
    let apply = ServerCarrierPathApplyAuthority::new();
    let (complete, retirement) = watch::channel(false);
    let session_retirement = owner
        .backend
        .activate_carrier_path(
            source.inner.identity,
            source.inner.configured_slot,
            source.inner.local,
            Some(PathUsage::Available),
            1,
            apply.clone(),
            source.inner.principal_permit.clone(),
            complete,
        )
        .unwrap();
    ServerCarrierPathRegistration {
        inner: Arc::new(ServerCarrierPathRegistrationInner {
            backend: owner.backend.clone(),
            owner_token: owner.owner_token,
            identity: source.inner.identity,
            configured_slot: source.inner.configured_slot,
            local: source.inner.local,
            principal_permit: source.inner.principal_permit.clone(),
            observed_ingress: source.inner.observed_ingress.clone(),
            session_retirement,
            apply_authority: apply,
            validation: Arc::new(AtomicBool::new(false)),
            retirement: ServerCarrierPathRetirement::pending(retirement),
        }),
    }
}

#[test]
fn datagram_route_rejects_foreign_registry_even_with_colliding_complete_identity_and_epoch() {
    let a = owner();
    let b = owner();
    let registration_a = registration(&a, UnderlayProtocol::Tcp, 1);
    let registration_b = colliding_registration(&b, &registration_a);
    let identity = registration_a.inner.identity;
    let status_a = a.carrier_path_statuses(&[identity])[0].unwrap();
    let status_b = b.carrier_path_statuses(&[identity])[0].unwrap();
    assert_eq!(status_a.eligibility_epoch, status_b.eligibility_epoch);
    assert_eq!(registration_a.inner.identity, registration_b.inner.identity);
    assert!(a.datagram_carrier_authority(&registration_a).is_ok());
    assert!(b.datagram_carrier_authority(&registration_b).is_ok());
    assert!(a.datagram_carrier_authority(&registration_b).is_err());
    assert!(b.datagram_carrier_authority(&registration_a).is_err());
}

#[tokio::test(start_paused = true)]
async fn datagram_route_retired_source_keeps_only_original_generation_positive_authority() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let original = flow(&owner, &registration);
    let replacement = flow(&owner, &registration);
    let (route, attachment, _incoming) = route(&owner, &registration, &original);
    let source = route.response_feedback_source();
    assert!(source.matches_response(&original));
    assert!(!source.matches_response(&replacement));
    assert!(source.same_attachment(&route));
    drop(attachment);
    drop(registration);
    assert!(matches!(
        route.observe(),
        Err(ServerDatagramRouteRefusal::Retired)
    ));
    assert!(
        source.matches_response(&original),
        "positive provenance is not new output authority"
    );
    assert!(
        !source.matches_response(&replacement),
        "same numeric flow cannot inherit old feedback"
    );
}

#[test]
fn datagram_route_slot_token_domain_and_session_epoch_are_all_required() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let original = flow(&owner, &registration);
    let cloned = original.clone();
    assert!(original.same_flow(&cloned));
    assert!(
        ServerDatagramFlowAuthority::for_slot(
            &owner,
            SESSION,
            FLOW,
            original.incarnation.clone(),
            original.retired.clone(),
            registration.session_retirement(),
            quinn::ExecutionDomain::default()
        )
        .is_err()
    );
    assert!(
        ServerDatagramFlowAuthority::for_slot(
            &owner,
            SESSION,
            FLOW,
            original.incarnation.clone(),
            original.retired.clone(),
            ServerSessionRetirement::active_for_test(),
            original.execution_domain.clone()
        )
        .is_err()
    );
    let mut wrong_flow = original.clone();
    wrong_flow.flow_id = DatagramFlowId(FLOW.0 + 1);
    assert!(!original.same_flow(&wrong_flow));
    let mut wrong_session = original.clone();
    wrong_session.session_id = SessionId(SESSION.0 + 1);
    assert!(!original.same_flow(&wrong_session));
}

#[tokio::test(start_paused = true)]
async fn datagram_route_typed_reservation_cannot_publish_on_another_sender_or_flow() {
    let owner = owner();
    let a = registration(&owner, UnderlayProtocol::Tcp, 1);
    let b = registration(&owner, UnderlayProtocol::Udp, 1);
    let flow = flow(&owner, &a);
    let (route_a, _a_lifetime, mut queue_a) = route(&owner, &a, &flow);
    let (route_b, _b_lifetime, mut queue_b) = route(&owner, &b, &flow);
    assert_ne!(
        route_a.member(),
        route_b.member(),
        "underlay qualifies authenticated slot"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let reservation = route_a
        .observe()
        .unwrap()
        .try_reserve_response(
            DatagramId(1),
            Bytes::from_static(b"typed exact response"),
            deadline,
        )
        .unwrap();
    assert!(!route_a.same_commands(&route_b.carrier.inner.commands));
    assert!(!route_a.same_attachment(&route_b.attachment));
    let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
    reservation
        .commit_with(&flow, || Ok::<_, ()>(guard))
        .unwrap()
        .unwrap();
    assert!(try_recv_reliable_path_command(&mut queue_b).is_none());
    let command = try_recv_reliable_path_command(&mut queue_a).unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        mut settlement,
    } = command
    else {
        panic!("typed writer guard stays with exact frame");
    };
    assert_eq!(expires_at, deadline);
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: FLOW, datagram_id: DatagramId(1), payload, .. }
        if payload == Bytes::from_static(b"typed exact response"))
    );
    assert!(settlement.try_start(deadline));
    settlement.admitted();
    assert!(receipt.outcome().is_some());
    queue_a.release_pending_command_bytes(bytes);

    let reservation = route_b
        .observe()
        .unwrap()
        .try_reserve_response(
            DatagramId(2),
            Bytes::from_static(b"wrong generation"),
            deadline,
        )
        .unwrap();
    let other_generation = super::tests::flow(&owner, &a);
    assert!(matches!(
        reservation.commit_with(
            &other_generation,
            || -> Result<ServerDatagramWriteGuard, ()> {
                panic!("wrong flow must not prepare ledger state")
            }
        ),
        Err(ServerDatagramRouteRefusal::WrongFlow)
    ));
    assert!(try_recv_reliable_path_command(&mut queue_b).is_none());
}

#[tokio::test(start_paused = true)]
async fn datagram_route_queue_refusal_and_expiry_do_not_call_prepare_or_spend_a_copy() {
    let owner = owner();
    let a = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &a);
    let (route, _attachment, mut queue) = route(&owner, &a, &flow);
    let deadline = Instant::now() + Duration::from_secs(1);
    let held = route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(1), Bytes::new(), deadline)
        .unwrap();
    assert!(matches!(
        route
            .observe()
            .unwrap()
            .try_reserve_response(DatagramId(2), Bytes::new(), deadline),
        Err(ServerDatagramRouteRefusal::QueueFull)
    ));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(matches!(
        held.commit_with(&flow, || -> Result<ServerDatagramWriteGuard, ()> {
            panic!("expired prepublication cannot prepare ownership")
        }),
        Err(ServerDatagramRouteRefusal::Expired)
    ));
    assert!(try_recv_reliable_path_command(&mut queue).is_none());
    assert!(
        route
            .observe()
            .unwrap()
            .try_reserve_response(
                DatagramId(3),
                Bytes::new(),
                Instant::now() + Duration::from_secs(1)
            )
            .is_ok()
    );
}

#[tokio::test(start_paused = true)]
async fn datagram_route_final_fence_rejects_retirement_with_strong_attachment_and_stale_policy() {
    let owner = owner();
    let a = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &a);
    let (route, _attachment, mut queue) = route(&owner, &a, &flow);
    let reservation = route
        .observe()
        .unwrap()
        .try_reserve_response(
            DatagramId(1),
            Bytes::new(),
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
    flow.execution_domain
        .with_exclusive(|| flow.retired.store(true, Ordering::Release));
    assert!(matches!(
        reservation.commit_with(&flow, || -> Result<ServerDatagramWriteGuard, ()> {
            panic!("strong attachment does not supersede slot retirement")
        }),
        Err(ServerDatagramRouteRefusal::Retired)
    ));
    assert!(try_recv_reliable_path_command(&mut queue).is_none());

    let fresh = super::tests::flow(&owner, &a);
    let (route, _attachment, mut queue) = super::tests::route(&owner, &a, &fresh);
    let reservation = route
        .observe()
        .unwrap()
        .try_reserve_response(
            DatagramId(1),
            Bytes::new(),
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
    a.set_state(PeerPathState::Draining);
    assert!(matches!(
        reservation.commit_with(&fresh, || -> Result<ServerDatagramWriteGuard, ()> {
            panic!("stale carrier epoch cannot prepare ownership")
        }),
        Err(ServerDatagramRouteRefusal::StaleAuthority)
    ));
    assert!(try_recv_reliable_path_command(&mut queue).is_none());
}

fn native_clock(
    instance: CarrierPathInstanceId,
    direction: PathMetricDirection,
) -> Arc<NativeCarrierRateAuthorityHandle> {
    let scope =
        crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(instance, direction);
    NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope,
        8_000_000,
        1,
        1,
        Some(8_000_000),
    )
    .unwrap()
}

fn native_shape(
    instance: CarrierPathInstanceId,
    direction: PathMetricDirection,
) -> NativeCarrierSchedulingShapeSnapshot {
    let scope =
        crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(instance, direction);
    let authority = native_clock(instance, direction);
    authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            1,
            Some(8_000_000),
            Duration::from_millis(40),
            Duration::from_millis(4),
            256_000,
            32_000,
            1400,
            Some(8_000_000),
            false,
        )
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn datagram_route_timing_is_exact_sender_direction_and_tcp_never_borrows_native_rtt() {
    let owner = owner();
    let udp = registration(&owner, UnderlayProtocol::Udp, 1);
    let clock = native_clock(udp.path_instance_id(), PathMetricDirection::ServerToClient);
    let authority = owner
        .datagram_carrier_authority(&udp)
        .unwrap()
        .with_native_clock(&clock)
        .unwrap();
    let mut status = owner.carrier_path_statuses(&[authority.identity])[0].unwrap();
    status.native_scheduling_shape = Some(native_shape(
        udp.path_instance_id(),
        PathMetricDirection::ClientToServer,
    ));
    assert!(matches!(
        response_timing(&authority, &status),
        Err(ServerDatagramRouteRefusal::WrongTimingScope)
    ));
    status.native_scheduling_shape = Some(native_shape(
        CarrierPathInstanceId::from_raw(u64::MAX),
        PathMetricDirection::ServerToClient,
    ));
    assert!(matches!(
        response_timing(&authority, &status),
        Err(ServerDatagramRouteRefusal::WrongTimingScope)
    ));
    status.native_scheduling_shape = Some(native_shape(
        udp.path_instance_id(),
        PathMetricDirection::ServerToClient,
    ));
    let measured = status.native_scheduling_shape.unwrap();
    status.native_scheduling_shape = Some(measured.as_startup_for_test());
    let prior = response_timing(&authority, &status).unwrap();
    assert_eq!(prior.source, ServerDatagramTimingSource::StartupPrior);
    assert_eq!(prior.peer, PeerTiming::prior(40.0, 4.0));
    assert!(!prior.peer.is_observed());

    status.native_scheduling_shape = Some(measured);
    let timing = response_timing(&authority, &status).unwrap();
    assert_eq!(timing.source, ServerDatagramTimingSource::QuicNative);
    assert_eq!(timing.peer, PeerTiming::new(40.0, 4.0));
    assert_eq!(timing.direction, PathMetricDirection::ServerToClient);
    assert_eq!(timing.carrier.path_instance_id, udp.path_instance_id());

    let tcp = registration(&owner, UnderlayProtocol::Tcp, 2);
    let tcp_authority = owner.datagram_carrier_authority(&tcp).unwrap();
    let mut tcp_status = owner.carrier_path_statuses(&[tcp_authority.identity])[0].unwrap();
    tcp_status.peer_timing = Some(PeerTiming::new(120.0, 12.0));
    tcp_status.native_scheduling_shape = status.native_scheduling_shape;
    let frozen = response_timing(&tcp_authority, &tcp_status).unwrap();
    assert_eq!(frozen.peer, PeerTiming::new(120.0, 12.0));
    assert_eq!(frozen.source, ServerDatagramTimingSource::TcpMppPeer);
    tcp_status.peer_timing = None;
    let prior = response_timing(&tcp_authority, &tcp_status).unwrap();
    assert_eq!(prior.source, ServerDatagramTimingSource::StartupPrior);
    assert!(!prior.peer.is_observed());
    assert_eq!(
        frozen.peer,
        PeerTiming::new(120.0, 12.0),
        "later observations cannot rewrite frozen timing"
    );
}

#[test]
fn datagram_route_retirement_and_publication_share_exact_execution_owner() {
    let owner = owner();
    let a = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &a);
    let (route, _attachment, mut incoming) = route(&owner, &a, &flow);
    let reservation = route
        .observe()
        .unwrap()
        .try_reserve_response(
            DatagramId(1),
            Bytes::new(),
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel();
    let (retiring_tx, retiring_rx) = std::sync::mpsc::channel();
    let (retired_tx, retired_rx) = std::sync::mpsc::channel();
    let (guard, _receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
    std::thread::scope(|threads| {
        let publish_flow = &flow;
        let publisher = threads.spawn(move || {
            reservation.commit_with(publish_flow, || {
                entered_tx.send(()).unwrap();
                finish_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok::<_, ()>(guard)
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let retire_flow = &flow;
        let retiring = threads.spawn(move || {
            retiring_tx.send(()).unwrap();
            retire_flow
                .execution_domain
                .with_exclusive(|| retire_flow.retired.store(true, Ordering::Release));
            retired_tx.send(()).unwrap();
        });
        retiring_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // A bounded synchronization watchdog, not a production retry delay.
        assert!(matches!(
            retired_rx.recv_timeout(Duration::from_millis(50)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(!flow.is_retired());
        finish_tx.send(()).unwrap();
        publisher.join().unwrap().unwrap().unwrap();
        retiring.join().unwrap();
        retired_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    });
    let command = try_recv_reliable_path_command(&mut incoming).unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    drop(command);
    incoming.release_pending_command_bytes(bytes);
    assert!(flow.is_retired());
    assert!(matches!(
        route.observe(),
        Err(ServerDatagramRouteRefusal::Retired)
    ));
}

// Structural discovery uses real registry transitions, not a synthetic epoch
// setter (except the finite exhaustion boundary explicitly named below).
async fn parked_structural_wait(
    cursor: ServerCarrierPathStructuralCursor,
) -> tokio::task::JoinHandle<
    Result<ServerCarrierPathStructuralCursor, ServerCarrierPathStructuralEnd>,
> {
    let (armed, first_poll) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut armed = Some(armed);
        let wait = cursor.changed();
        tokio::pin!(wait);
        std::future::poll_fn(|cx| {
            let result = wait.as_mut().poll(cx);
            if let Some(armed) = armed.take() {
                assert!(
                    result.is_pending(),
                    "fixture must first register a real parked wait"
                );
                let _ = armed.send(());
            }
            result
        })
        .await
    });
    first_poll.await.unwrap();
    task
}

#[tokio::test(start_paused = true)]
async fn datagram_route_structural_wait_tracks_usage_initialization_and_live_state() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let owner = owner();
        let carrier = owner.register_test_carrier_path(
            SESSION,
            underlay,
            PathId(1),
            ServerLocalPathProperties::default(),
        );
        let flow = flow(&owner, &carrier);
        // Initial OPEN binding keeps its existing eligibility requirement.
        // The carrier-level cursor can observe real usage initialization before
        // any route has been accepted; this is a registry contract witness.
        assert_eq!(
            owner.carrier_path_statuses(&[carrier.inner.identity])[0]
                .unwrap()
                .usage,
            None
        );
        let initial = carrier.apply_authority().structural_cursor().unwrap();
        let wait = parked_structural_wait(initial.clone()).await;
        owner.record_peer_path_usage(&carrier, 0, PathUsage::Available);
        let available = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(initial.same_carrier(&available));
        assert_ne!(initial, available);
        let (route, _attachment, _incoming) = route(&owner, &carrier, &flow);
        assert!(route.observe().is_ok());

        carrier.set_state(PeerPathState::Failed);
        assert!(
            route.is_live(),
            "temporary structural refusal is not carrier retirement"
        );
        assert!(matches!(
            route.observe(),
            Err(ServerDatagramRouteRefusal::Ineligible)
        ));
        let failed = route.structural_cursor().unwrap();
        let wait = parked_structural_wait(failed.clone()).await;
        carrier.set_state(PeerPathState::Active);
        let restored = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_ne!(failed, restored);
        assert!(route.observe().is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn datagram_route_structural_usage_change_reclassifies_the_same_live_route() {
    let owner = owner();
    let carrier = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &carrier);
    let (route, _attachment, _incoming) = route(&owner, &carrier, &flow);
    let current = route.structural_cursor().unwrap();
    let wait = parked_structural_wait(current).await;
    owner.record_peer_path_usage(&carrier, 1, PathUsage::Backup);
    let backup = tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(route.is_live());
    assert!(route.observe().unwrap().tier.backup);
    let wait = parked_structural_wait(backup).await;
    owner.record_peer_path_usage(&carrier, 2, PathUsage::Available);
    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!route.observe().unwrap().tier.backup);
}

struct StructuralWakeCounter {
    wakes: std::sync::atomic::AtomicUsize,
    actual: std::task::Waker,
}
impl std::task::Wake for StructuralWakeCounter {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::SeqCst);
        self.actual.wake_by_ref();
    }
}

#[tokio::test(start_paused = true)]
async fn datagram_route_structural_wait_ignores_native_rate_same_usage_and_other_carrier() {
    let owner = owner();
    let carrier = registration(&owner, UnderlayProtocol::Udp, 1);
    let other = registration(&owner, UnderlayProtocol::Udp, 2);
    let flow = flow(&owner, &carrier);
    let (route, _attachment, _incoming) = route(&owner, &carrier, &flow);
    let initial = route.structural_cursor().unwrap();
    let actual = std::future::poll_fn(|cx| std::task::Poll::Ready(cx.waker().clone())).await;
    let wakes = Arc::new(StructuralWakeCounter {
        wakes: std::sync::atomic::AtomicUsize::new(0),
        actual,
    });
    let waker = std::task::Waker::from(wakes.clone());
    let mut context = std::task::Context::from_waker(&waker);
    let mut wait = Box::pin(initial.changed());
    assert!(wait.as_mut().poll(&mut context).is_pending());
    assert!(owner.stage_native_scheduling_shape(
        &carrier,
        native_shape(
            carrier.path_instance_id(),
            PathMetricDirection::ServerToClient
        )
    ));
    owner.record_native_delivery(&carrier, None);
    owner.record_peer_path_usage(&carrier, 1, PathUsage::Available); // fresh sequence, identical usage
    owner.record_peer_path_usage(&carrier, 0, PathUsage::Backup); // stale sequence
    carrier.set_state(PeerPathState::Active); // identical state
    other.set_state(PeerPathState::Suspect); // exact different authority
    assert_eq!(initial.current().unwrap(), initial);
    assert_eq!(
        wakes.wakes.load(Ordering::SeqCst),
        0,
        "no common metric/sequence/sibling wake storm"
    );
    assert!(wait.as_mut().poll(&mut context).is_pending());
    carrier.set_state(PeerPathState::Suspect);
    assert!(
        wakes.wakes.load(Ordering::SeqCst) > 0,
        "actual registry structural producer must publish"
    );
    assert!(matches!(
        wait.as_mut().poll(&mut context),
        std::task::Poll::Ready(Ok(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn datagram_route_structural_change_before_first_poll_and_cancel_rearm_are_durable() {
    let owner = owner();
    let carrier = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &carrier);
    let (route, _attachment, _incoming) = route(&owner, &carrier, &flow);
    let initial = route.structural_cursor().unwrap();
    carrier.set_state(PeerPathState::Suspect);
    let current = tokio::time::timeout(Duration::from_secs(1), initial.changed())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        initial, current,
        "change before waiter construction remains observable"
    );
    let canceled = parked_structural_wait(current.clone()).await;
    canceled.abort();
    assert!(canceled.await.unwrap_err().is_cancelled());
    let wait = parked_structural_wait(current.clone()).await;
    carrier.set_state(PeerPathState::Active);
    let newer = tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    owner.record_peer_path_usage(&carrier, 1, PathUsage::Backup);
    assert_ne!(
        newer.current().unwrap(),
        newer,
        "fresh recheck cannot treat an old ready sample as current"
    );
    assert_ne!(
        tokio::time::timeout(Duration::from_secs(1), newer.changed())
            .await
            .unwrap()
            .unwrap(),
        newer
    );
}

#[tokio::test(start_paused = true)]
async fn datagram_route_structural_retirement_and_final_registration_drop_are_terminal() {
    for explicit in [false, true] {
        let owner = owner();
        let carrier = registration(&owner, UnderlayProtocol::Tcp, 1);
        let flow = flow(&owner, &carrier);
        let (route, attachment, _incoming) = route(&owner, &carrier, &flow);
        let current = route.structural_cursor().unwrap();
        let wait = parked_structural_wait(current.clone()).await;
        if explicit {
            carrier.begin_retirement();
        }
        drop(carrier);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), wait)
                .await
                .unwrap()
                .unwrap(),
            Err(ServerCarrierPathStructuralEnd::Retired)
        );
        assert_eq!(
            current.current(),
            Err(ServerCarrierPathStructuralEnd::Retired)
        );
        assert!(
            !route.is_live(),
            "cursor and strong attachment cannot retain physical registration"
        );
        assert!(Arc::strong_count(&attachment) > 0);
        let replacement = registration(&owner, UnderlayProtocol::Tcp, 1);
        let successor = replacement.apply_authority().structural_cursor().unwrap();
        assert!(
            !current.same_carrier(&successor),
            "same numeric path is a distinct physical authority"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn datagram_route_structural_exact_owner_and_epoch_exhaustion_fail_closed() {
    let a = owner();
    let b = owner();
    let carrier_a = registration(&a, UnderlayProtocol::Tcp, 1);
    let carrier_b = colliding_registration(&b, &carrier_a);
    let initial_a = carrier_a.apply_authority().structural_cursor().unwrap();
    let initial_b = carrier_b.apply_authority().structural_cursor().unwrap();
    assert!(
        !initial_a.same_carrier(&initial_b),
        "numeric identity and epoch cannot alias registries"
    );
    assert_ne!(initial_a, initial_b);
    let authority = carrier_a.apply_authority();
    authority.set_eligibility_epoch_for_test(Some(u64::MAX));
    let last = authority.structural_cursor().unwrap();
    let wait = parked_structural_wait(last.clone()).await;
    carrier_a.set_state(PeerPathState::Suspect);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .unwrap()
            .unwrap(),
        Err(ServerCarrierPathStructuralEnd::EpochExhausted)
    );
    assert_eq!(
        last.current(),
        Err(ServerCarrierPathStructuralEnd::EpochExhausted)
    );
    carrier_a.begin_retirement();
    assert_eq!(last.current(), Err(ServerCarrierPathStructuralEnd::Retired));
}

#[tokio::test(start_paused = true)]
async fn datagram_owned_slot_uses_sibling_route_on_same_queue_but_not_same_carrier_other_queue() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Udp, 1);
    let original = flow(&owner, &registration);
    let sibling = ServerDatagramFlowAuthority::for_slot(
        &owner,
        SESSION,
        DatagramFlowId(FLOW.0 + 1),
        Arc::new(()),
        Arc::new(AtomicBool::new(false)),
        registration.session_retirement(),
        owner.session_execution_domain(SESSION).unwrap(),
    )
    .unwrap();
    let (route_a, _attachment_a, mut incoming_a) = route(&owner, &registration, &original);
    let attachment_b = ServerDatagramAttachmentLifetime::new();
    let route_b = route_a.carrier.bind_flow(&sibling, &attachment_b).unwrap();
    let (route_c, _attachment_c, mut incoming_c) = route(&owner, &registration, &sibling);
    assert!(
        route_a
            .priority_queue()
            .same_queue(&route_b.priority_queue())
    );
    assert!(
        !route_a
            .priority_queue()
            .same_queue(&route_c.priority_queue()),
        "two QUIC stream writers on one physical registration do not share Product credit"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let slot = route_a.priority_queue().reserve().await.unwrap();
    assert!(matches!(
        route_c
            .observe()
            .unwrap()
            .bind_response_slot(slot, DatagramId(1), Bytes::new(), deadline,),
        Err(ServerDatagramRouteRefusal::UnexpectedQueue(
            RuntimeError::Protocol("response slot belongs to another priority queue")
        ))
    ));
    let slot = route_a.priority_queue().reserve().await.unwrap();
    original
        .execution_domain
        .with_exclusive(|| original.retired.store(true, Ordering::Release));
    let reservation = route_b
        .observe()
        .unwrap()
        .bind_response_slot(
            slot,
            DatagramId(2),
            Bytes::from_static(b"live sibling"),
            deadline,
        )
        .unwrap();
    let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
    reservation
        .commit_with(&sibling, || Ok::<_, ()>(guard))
        .unwrap()
        .unwrap();
    let command = try_recv_reliable_path_command(&mut incoming_a).unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        mut settlement,
    } = command
    else {
        panic!("exact sibling route must retain typed native settlement");
    };
    assert!(
        matches!(frame, Frame::DatagramData { flow_id, datagram_id: DatagramId(2), payload, .. }
        if flow_id == sibling.flow_id && payload == Bytes::from_static(b"live sibling"))
    );
    assert_eq!(expires_at, deadline);
    assert!(settlement.try_start(deadline));
    settlement.admitted();
    assert!(receipt.outcome().is_some());
    incoming_a.release_pending_command_bytes(bytes);
    assert!(try_recv_reliable_path_command(&mut incoming_c).is_none());
    assert!(matches!(
        route_a.observe(),
        Err(ServerDatagramRouteRefusal::Retired)
    ));
}

#[tokio::test(start_paused = true)]
async fn datagram_owned_slot_final_route_fence_still_precedes_ledger_prepare() {
    // Credit becomes Ready first; the route observation may become stale before
    // binding. Raw queue ownership is not flow/policy/generation authority.
    for transition in 0..4 {
        let owner = owner();
        let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
        let flow = flow(&owner, &registration);
        let (route, attachment, mut incoming) = route(&owner, &registration, &flow);
        let slot = route.priority_queue().reserve().await.unwrap();
        let snapshot = route.observe().unwrap();
        let mut attachment = Some(attachment);
        let mut registration = Some(registration);
        match transition {
            0 => flow
                .execution_domain
                .with_exclusive(|| flow.retired.store(true, Ordering::Release)),
            1 => registration
                .as_ref()
                .unwrap()
                .set_state(PeerPathState::Draining),
            2 => drop(attachment.take()),
            _ => drop(registration.take()),
        }
        let reservation = snapshot
            .bind_response_slot(
                slot,
                DatagramId(1),
                Bytes::new(),
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        let result = reservation.commit_with(&flow, || -> Result<ServerDatagramWriteGuard, ()> {
            panic!("stale authority must refuse before assigning receipt/copy ownership")
        });
        if transition == 1 {
            assert!(matches!(
                result,
                Err(ServerDatagramRouteRefusal::StaleAuthority)
            ));
        } else {
            assert!(matches!(
                result,
                Err(ServerDatagramRouteRefusal::Retired
                    | ServerDatagramRouteRefusal::StaleAuthority)
            ));
        }
        assert!(try_recv_reliable_path_command(&mut incoming).is_none());
        // Refusal returned the real permit; no fabricated Product receipt exists.
        drop(route.priority_queue().reserve().await.unwrap());
    }
}

#[tokio::test(start_paused = true)]
async fn datagram_owned_slot_closure_and_original_deadline_refuse_before_prepare() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (route, _attachment, mut incoming) = route(&owner, &registration, &flow);
    let slot = route.priority_queue().reserve().await.unwrap();
    let snapshot = route.observe().unwrap();
    incoming.close_for_path_drain();
    assert!(matches!(
        snapshot.bind_response_slot(
            slot,
            DatagramId(1),
            Bytes::new(),
            Instant::now() + Duration::from_secs(5),
        ),
        Err(ServerDatagramRouteRefusal::QueueClosed)
    ));
    assert!(try_recv_reliable_path_command(&mut incoming).is_none());

    let (fresh, _attachment, mut incoming) = super::tests::route(&owner, &registration, &flow);
    let deadline = Instant::now() + Duration::from_secs(1);
    let slot = fresh.priority_queue().reserve().await.unwrap();
    let snapshot = fresh.observe().unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(matches!(
        snapshot.bind_response_slot(slot, DatagramId(2), Bytes::new(), deadline),
        Err(ServerDatagramRouteRefusal::Expired)
    ));
    let slot = fresh.priority_queue().reserve().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    let bound = fresh
        .observe()
        .unwrap()
        .bind_response_slot(slot, DatagramId(3), Bytes::new(), deadline)
        .unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(matches!(
        bound.commit_with(&flow, || -> Result<ServerDatagramWriteGuard, ()> {
            panic!("binding queue credit must not restart the absolute deadline")
        }),
        Err(ServerDatagramRouteRefusal::Expired)
    ));
    assert!(try_recv_reliable_path_command(&mut incoming).is_none());
    drop(fresh.priority_queue().reserve().await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn datagram_owned_slot_prepare_refusal_returns_credit_without_publishing() {
    let owner = owner();
    let registration = registration(&owner, UnderlayProtocol::Tcp, 1);
    let flow = flow(&owner, &registration);
    let (route, _attachment, mut incoming) = route(&owner, &registration, &flow);
    let slot = route.priority_queue().reserve().await.unwrap();
    let reservation = route
        .observe()
        .unwrap()
        .bind_response_slot(
            slot,
            DatagramId(1),
            Bytes::new(),
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(
        reservation
            .commit_with(&flow, || Err::<ServerDatagramWriteGuard, _>(
                "ledger refused"
            ))
            .unwrap(),
        Err("ledger refused")
    );
    assert!(try_recv_reliable_path_command(&mut incoming).is_none());
    drop(route.priority_queue().reserve().await.unwrap());
}

#[test]
fn response_attachment_and_structural_keys_are_exact_weak_lifetime_identities() {
    let a = owner();
    let b = owner();
    let carrier_a = registration(&a, UnderlayProtocol::Tcp, 1);
    let carrier_b = colliding_registration(&b, &carrier_a);
    let flow_a = flow(&a, &carrier_a);
    let (route_a, attachment, _incoming) = route(&a, &carrier_a, &flow_a);
    let source = route_a.response_feedback_source();
    let key = route_a.attachment_key();
    let mut attachments = std::collections::HashSet::new();
    assert!(attachments.insert(key.clone()));
    assert!(!attachments.insert(source.attachment_key()));
    let (replacement, replacement_attachment, _other_incoming) = route(&a, &carrier_a, &flow_a);
    assert!(
        attachments.insert(replacement.attachment_key()),
        "same numeric flow/route cannot alias a replacement attachment"
    );
    drop(attachment);
    assert_eq!(
        key.attachment.strong_count(),
        0,
        "keys and feedback do not pin attachment custody"
    );
    assert!(attachments.contains(&key));
    assert!(replacement.is_live());
    drop(replacement_attachment);

    let cursor = carrier_a.apply_authority().structural_cursor().unwrap();
    let key = cursor.identity();
    let mut carriers = std::collections::HashSet::new();
    assert!(carriers.insert(key.clone()));
    carrier_a.set_state(PeerPathState::Suspect);
    let later = cursor.current().unwrap();
    assert_ne!(cursor, later);
    assert!(
        !carriers.insert(later.identity()),
        "structural revisions do not create another source group"
    );
    assert!(
        carriers.insert(
            carrier_b
                .apply_authority()
                .structural_cursor()
                .unwrap()
                .identity()
        ),
        "complete numeric identity collisions do not alias owners"
    );
    // A standalone apply fence makes allocation lifetime observable without a
    // session registry retaining its own metadata for legitimate reasons.
    let standalone = ServerCarrierPathApplyAuthority::new();
    let allocation = Arc::downgrade(&standalone.inner);
    let weak_key = standalone.structural_cursor().unwrap().identity();
    drop(standalone);
    assert!(allocation.upgrade().is_none());
    assert_eq!(weak_key.authority.strong_count(), 0);
}

#[test]
fn response_source_end_distinguishes_live_flow_attachment_and_priority_lifecycle() {
    use ServerDatagramResponseSourceEnd as End;
    for terminal in 0..5 {
        let owner = owner();
        let carrier = registration(&owner, UnderlayProtocol::Tcp, 1);
        let flow = flow(&owner, &carrier);
        let (route, attachment, mut incoming) = route(&owner, &carrier, &flow);
        assert!(route.native_encoding_geometry().is_none());
        assert_eq!(route.source_end(), None);
        match terminal {
            0 => flow
                .execution_domain
                .with_exclusive(|| flow.retired.store(true, Ordering::Release)),
            1 => drop(attachment),
            2 => {
                carrier.begin_retirement();
            }
            3 => incoming.close_for_path_drain(),
            _ => drop(incoming),
        }
        assert_eq!(
            route.source_end(),
            Some(match terminal {
                0 => End::FlowRetired,
                1 | 2 => End::AttachmentRetired,
                _ => End::QueueAdmissionClosed,
            })
        );
    }
}

#[test]
fn production_tcp_binding_rejects_udp_authority_without_a_native_source() {
    let owner = owner();
    let udp = registration(&owner, UnderlayProtocol::Udp, 1);
    let (commands, _incoming) = reliable_path_command_channels(1);
    assert!(matches!(
        owner
            .datagram_carrier_authority(&udp)
            .unwrap()
            .bind_tcp_commands(commands),
        Err(RuntimeError::Protocol(_))
    ));
    let tcp = registration(&owner, UnderlayProtocol::Tcp, 2);
    let (commands, _incoming) = reliable_path_command_channels(1);
    let flow = flow(&owner, &tcp);
    let attachment = ServerDatagramAttachmentLifetime::new();
    let route = owner
        .datagram_carrier_authority(&tcp)
        .unwrap()
        .bind_tcp_commands(commands)
        .unwrap()
        .bind_flow(&flow, &attachment)
        .unwrap();
    assert!(route.native_encoding_geometry().is_none());
    assert_eq!(route.source_end(), None);
}

#[tokio::test(start_paused = true)]
async fn datagram_timing_rejects_a_previous_activation_before_registry_refresh() {
    use crate::model::carrier_rate_authority::CarrierRateAuthorityScope;
    let owner = owner();
    let udp = registration(&owner, UnderlayProtocol::Udp, 1);
    let direction = PathMetricDirection::ServerToClient;
    let scope = CarrierRateAuthorityScope::new(udp.path_instance_id(), direction);
    let clock = native_clock(udp.path_instance_id(), direction);
    let authority = owner.datagram_carrier_authority(&udp).unwrap();
    let wrong = native_clock(udp.path_instance_id(), PathMetricDirection::ClientToServer);
    assert!(authority.clone().with_native_clock(&wrong).is_err());
    let (commands, _incoming) = reliable_path_command_channels(1);
    let carrier = authority
        .with_native_clock(&clock)
        .unwrap()
        .bind_commands(commands);
    let active = ServerDatagramAttachmentLifetime::new();
    let route = carrier.bind_flow(&flow(&owner, &udp), &active).unwrap();

    let publish = |activation, controller, ms| {
        let shape = clock
            .refresh_scheduling_shape_for_test(
                scope,
                activation,
                controller,
                Some(8_000_000),
                Duration::from_millis(ms),
                Duration::from_millis(4),
                256_000,
                32_000,
                1400,
                Some(8_000_000),
                false,
            )
            .unwrap();
        assert!(owner.stage_native_scheduling_shape(&udp, shape));
    };
    publish(1, 1, 40);
    let initial = route.observe().unwrap().timing;
    assert_eq!(initial.peer, PeerTiming::new(40.0, 4.0));
    // The carrier remains live and the earlier snapshot is unchanged.
    // The transport can move before either central or registry publication.
    clock.advance_transport_activation_for_test(2).unwrap();
    let stale = route.observe().unwrap().timing;
    assert!(!stale.peer.is_observed());
    assert_eq!(stale.source, ServerDatagramTimingSource::StartupPrior);
    assert!(stale.native_stamp.is_none());
    assert!(initial.peer.is_observed());
    clock
        .publish_observation_for_test(2, 2, Some(8_000_000))
        .unwrap();
    assert!(!route.observe().unwrap().timing.peer.is_observed());
    publish(2, 2, 160);
    assert_eq!(
        route.observe().unwrap().timing.peer,
        PeerTiming::new(160.0, 4.0)
    );
    // Reusing a prior controller on rollback still changes the activation.
    clock
        .publish_observation_for_test(3, 1, Some(8_000_000))
        .unwrap();
    assert!(!route.observe().unwrap().timing.peer.is_observed());
    publish(3, 1, 40);
    assert_eq!(
        route.observe().unwrap().timing.peer,
        PeerTiming::new(40.0, 4.0)
    );
}
