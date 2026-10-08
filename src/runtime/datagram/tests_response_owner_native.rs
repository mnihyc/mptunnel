//! Actual H3 writer/native preflight evidence at the neutral shared owner.
//! Synchronous pressure sections deliberately prevent driver packetization;
//! release assertions then run the actual native driver. No forged cursor,
//! predicted-charge receipt, or alternative producer implementation is used.
use super::*;
use crate::protocol::{TargetAddr, codec::CodecLimits};
use crate::runtime::path::{
    ServerUdpDatagramResponseWriterForTest, commands::ServerDatagramWriteOutcome,
};
use crate::transport::quic::{self as transport, Endpoint};

const NATIVE_FIXTURE_QUEUE: usize = 4096; // Branch geometry, not runtime policy.

struct NativeOwnerFixture {
    _client_endpoint: Endpoint,
    _server_endpoint: Endpoint,
    client: transport::Connection,
    server: transport::Connection,
    _client_sends: Vec<transport::SendStream>,
    _client_recvs: Vec<transport::RecvStream>,
    _server_recvs: Vec<transport::RecvStream>,
    writers: Vec<ServerUdpDatagramResponseWriterForTest>,
    native: quinn::Connection,
    routes: Vec<OwnerRoute>,
    limits: CodecLimits,
    first_quarter: u64,
}

impl NativeOwnerFixture {
    async fn new(scope: &OwnerScope) -> Self {
        let limits = CodecLimits {
            max_payload_bytes: NATIVE_FIXTURE_QUEUE,
            ..CodecLimits::default()
        };
        let mux = MuxLimits {
            max_payload_bytes: NATIVE_FIXTURE_QUEUE,
            max_datagram_queue_bytes: NATIVE_FIXTURE_QUEUE,
            max_reliable_relay_chunk_bytes: 2048,
            ..MuxLimits::default()
        };
        let server_endpoint = Endpoint::bind_server(
            "127.0.0.1:0".parse().unwrap(),
            &crate::transport::encrypted::test_server_tls_config(),
            transport::test_candidate_verifier(),
            mux,
        )
        .await
        .unwrap();
        let client_endpoint = Endpoint::bind_client(
            "127.0.0.1:0".parse().unwrap(),
            &crate::transport::encrypted::test_client_tls_config(),
            transport::test_candidate_selector(),
            mux,
        )
        .await
        .unwrap();
        let (client, server) = tokio::join!(
            client_endpoint.connect(server_endpoint.local_addr().unwrap()),
            server_endpoint.accept()
        );
        let client = client.unwrap();
        let server = server.unwrap();
        let registration = scope
            .port
            .register_carrier_path_with_observed_peer_and_authority(
                OWNER_SESSION,
                UnderlayProtocol::Udp,
                PathId(1),
                ConfiguredMemberSlot(1),
                ServerLocalPathProperties::default(),
                PathUsage::Available,
                1,
                // This physical carrier joins the already-authenticated session.
                // Preserve its exact principal authority across both underlays.
                scope._anchor.principal_permit().clone(),
                ServerCarrierPeer::fixed("203.0.113.8:51000".parse().unwrap()),
                None,
            )
            .unwrap();
        let mut writers = Vec::new();
        let mut routes = Vec::new();
        let mut client_sends = Vec::new();
        let mut client_recvs = Vec::new();
        let mut server_recvs = Vec::new();
        let mut native = None;
        let mut first_quarter = None;
        // Two authenticated logical attachments of one physical/native owner.
        // Their actual H3 QSID framing differs even when varint widths match.
        for index in 0..2 {
            let (client_stream, server_stream) = tokio::join!(client.open_bi(), server.accept_bi());
            let (mut client_send, mut client_recv) = client_stream.unwrap();
            let (mut server_send, mut server_recv) = server_stream.unwrap();
            transport::write_frame(
                &mut client_send,
                &Frame::OpenDatagramFlow {
                    flow_id: OWNER_FLOW,
                    target: TargetAddr::Ip("127.0.0.1:53".parse().unwrap()),
                },
                limits,
            )
            .await
            .unwrap();
            assert!(matches!(
                transport::read_frame(&mut server_recv, limits)
                    .await
                    .unwrap(),
                Frame::OpenDatagramFlow {
                    flow_id: OWNER_FLOW,
                    ..
                }
            ));
            transport::write_frame(&mut server_send, &Frame::Pong { nonce: index }, limits)
                .await
                .unwrap();
            assert_eq!(
                transport::read_frame(&mut client_recv, limits)
                    .await
                    .unwrap(),
                Frame::Pong { nonce: index }
            );
            native.get_or_insert_with(|| server_send.native_connection_for_test());
            first_quarter.get_or_insert(server_send.request_stream_id() / 4);
            let writer = ServerUdpDatagramResponseWriterForTest::new(server_send);
            let (commands, queue) = reliable_path_command_channels(8); // Four candidate responses plus control reserve.
            let source = writer.source(limits).unwrap();
            let carrier =
                scope
                    .port
                    .datagram_quic_carrier_for_test(&registration, commands.clone(), source);
            let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
            let route = carrier.bind_flow(&scope.flow, &attachment).unwrap();
            routes.push(OwnerRoute {
                _registration: registration.clone(),
                attachment: Some(attachment),
                route,
                _commands: commands,
                queue: Some(queue),
            });
            writers.push(writer);
            client_sends.push(client_send);
            client_recvs.push(client_recv);
            server_recvs.push(server_recv);
        }
        Self {
            _client_endpoint: client_endpoint,
            _server_endpoint: server_endpoint,
            client,
            server,
            _client_sends: client_sends,
            _client_recvs: client_recvs,
            _server_recvs: server_recvs,
            writers,
            native: native.unwrap(),
            routes,
            limits,
            first_quarter: first_quarter.unwrap(),
        }
    }

    fn owner(&self, scope: &OwnerScope) -> ResponseOwner {
        let limits = MuxLimits {
            max_payload_bytes: NATIVE_FIXTURE_QUEUE,
            max_datagram_response_cache_entries: 8,
            max_datagram_queue_bytes: 8 * NATIVE_FIXTURE_QUEUE,
            ..MuxLimits::default()
        };
        let mut owner = ResponseOwner::new(scope.flow.clone(), limits);
        for route in &self.routes {
            owner.attach(route.route.clone()).unwrap();
        }
        owner
    }

    fn write_now(
        &mut self,
        writer: usize,
        frame: &Frame,
        deadline: Instant,
        guard: ServerDatagramWriteGuard,
    ) -> ServerDatagramWriteOutcome {
        let mut write = Box::pin(self.writers[writer].write(frame, self.limits, deadline, guard));
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        match write.as_mut().poll(&mut cx) {
            Poll::Ready(result) => result.expect("actual native writer result"),
            Poll::Pending => panic!("warmed native atomic writer unexpectedly awaited"),
        }
    }

    fn take(&mut self, route: usize) -> (Frame, Instant, ServerDatagramWriteGuard) {
        let queue = self.routes[route].queue.as_mut().unwrap();
        let command =
            try_recv_reliable_path_command(queue).expect("actual Product response custody");
        let bytes = reliable_path_command_pending_bytes(&command);
        let ReliablePathCommand::SendServerDatagram {
            frame,
            expires_at,
            settlement,
        } = command
        else {
            panic!("typed native response")
        };
        queue.release_pending_command_bytes(bytes);
        (frame, expires_at, settlement)
    }

    fn fill(&mut self, payload_bytes: usize, deadline: Instant) -> quinn::DatagramCapacityCursor {
        let geometry = self.writers[0]
            .source(self.limits)
            .unwrap()
            .geometry()
            .clone();
        let charge = geometry
            .plan(payload_bytes, geometry.sizing_capacity())
            .unwrap()
            .timed_charge()
            .bytes()
            .unwrap();
        assert!(
            (1..=NATIVE_FIXTURE_QUEUE).contains(&charge),
            "the fill batch must fit an empty configured native queue"
        );
        // send_buffer_space() already subtracts one plain-entry overhead;
        // dividing it by the complete timed charge can stop one attempt early.
        // The endpoint installs this exact configured byte budget. Every
        // synchronous admission consumes charge, with no driver poll to drain it.
        let initial_payload_space = self.native.datagram_send_buffer_space();
        let old_attempt_bound = initial_payload_space / charge + 1;
        let attempts = NATIVE_FIXTURE_QUEUE / charge + 1;
        for id in 0..attempts {
            let frame = Frame::DatagramData {
                flow_id: OWNER_FLOW,
                datagram_id: DatagramId(1000 + id as u64),
                ttl_ms: 30_000,
                payload: Bytes::from(vec![b'F'; payload_bytes]),
            };
            let (guard, receipt) =
                ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
            match self.write_now(0, &frame, deadline, guard) {
                ServerDatagramWriteOutcome::Admitted => {}
                ServerDatagramWriteOutcome::NotAdmitted => {
                    let Some(ServerDatagramWriteRefusal::NativeBlocked(cursor)) = receipt.refusal()
                    else {
                        panic!("actual fill reaches occupied native queue")
                    };
                    let refusal = receipt.native_refusal().expect("actual preflight evidence");
                    let refusal_charge = refusal.charge().unwrap().bytes().unwrap();
                    assert_eq!(
                        refusal_charge, charge,
                        "actual native preflight charge matches the fill plan"
                    );
                    eprintln!(
                        "{{\"fixture\":\"response_owner_native_fill\",\"initial_payload_space\":{},\"timed_charge\":{},\"configured_queue_bytes\":{},\"successful_admissions\":{},\"old_attempt_bound\":{},\"corrected_attempt_bound\":{},\"first_blocked_attempt\":{},\"refusal_charge\":{}}}",
                        initial_payload_space,
                        charge,
                        NATIVE_FIXTURE_QUEUE,
                        id,
                        old_attempt_bound,
                        attempts,
                        id + 1,
                        refusal_charge,
                    );
                    return cursor;
                }
                ServerDatagramWriteOutcome::EmissionUncertain => {
                    panic!("atomic no-await native fixture")
                }
            }
        }
        panic!("actual projected charge bounds first blocked admission");
    }

    fn assert_empty(&mut self) {
        for route in &mut self.routes {
            owner_empty(route);
        }
    }
}
impl Drop for NativeOwnerFixture {
    fn drop(&mut self) {
        self.client.close();
        self.server.close();
    }
}

fn native_owner_drain_now(owner: &mut ResponseOwner) {
    let mut cx = Context::from_waker(futures::task::noop_waker_ref());
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        let result = owner.poll_step(&mut cx);
        assert_source_witness_count(owner);
        match result {
            Poll::Ready(result) => result.expect("actual owner step"),
            Poll::Pending => return,
        }
    }
    panic!("bounded native owner fixture failed to park");
}

async fn native_classes_case(large_first: bool) {
    let scope = owner_scope();
    let mut fixture = NativeOwnerFixture::new(&scope).await;
    let mut owner = fixture.owner(&scope);
    let deadline = Instant::now() + OWNER_LIFETIME;
    let small_bytes = fixture.native.max_datagram_size().unwrap() / 2;
    let large_bytes = NATIVE_FIXTURE_QUEUE;
    let a = fixture.routes[0]
        .route
        .native_encoding_geometry()
        .unwrap()
        .clone();
    let b = fixture.routes[1]
        .route
        .native_encoding_geometry()
        .unwrap()
        .clone();
    assert!(!a.same_framing(&b));
    assert!(a.sizing_capacity().same_connection(b.sizing_capacity()));
    assert_eq!(
        owner.natives.len(),
        1,
        "H3 aliases share exactly one native source"
    );
    assert_eq!(
        owner.queues.len(),
        2,
        "actual H3 command queues remain distinct"
    );
    let mut large_ids = Vec::new();
    let mut small_ids = Vec::new();
    // Keep driver stopped only during this finite producer-pressure section.
    // Unconstrained is fixture scheduling control, not an ordinary-cost sample.
    tokio::task::unconstrained(async {
        let blocked = fixture.fill(small_bytes, deadline);
        assert!(a.plan(large_bytes, a.sizing_capacity()).unwrap().timed_charge().bytes().unwrap() > NATIVE_FIXTURE_QUEUE,
            "a payload within the coherent codec/Product limit can exceed native queue after actual framing/metadata");
        for id in 0..4 {
            let large = (id % 2 == 0) == large_first;
            let bytes = if large { large_ids.push(id); large_bytes } else { small_ids.push(id); small_bytes };
            owner.insert(DatagramId(id), Bytes::from(vec![id as u8; bytes]), deadline).unwrap();
        }
        native_owner_drain_now(&mut owner);
        // All four first attempts precede reaping any refusal, reflecting actual
        // independent queued ownership rather than invented negative receipts.
        for _ in 0..4 {
            let (frame, expires_at, guard) = fixture.take(0);
            assert_eq!(fixture.write_now(0, &frame, expires_at, guard), ServerDatagramWriteOutcome::NotAdmitted);
        }
        native_owner_drain_now(&mut owner);
        fixture.assert_empty();
        let native = owner.natives.values().next().unwrap();
        assert!(native.blocked.is_some()); assert!(native.too_small.is_some());
        assert_eq!(native.witnesses[0].unwrap().response, large_ids[0]);
        assert_eq!(native.witnesses[1].unwrap().response, small_ids[0]);
        assert!(native.waits.iter().all(Option::is_some));
        assert_eq!(owner.source_witnesses, 2, "both native demand classes own independent waits");
        owner.acknowledge(fixture.routes[0].route.response_feedback_source(), Vec::new()).unwrap();
        for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
            if !owner.has_maintenance() { break; }
            owner.maintenance_step().unwrap();
            assert_source_witness_count(&owner);
        }
        assert!(!owner.has_maintenance());
        assert_eq!(owner.source_witnesses, 0);
        assert!(owner.natives.values().all(|row| row.waits.iter().all(Option::is_none)));
        assert!(owner.natives.values().all(|row| row.witnesses.iter().all(Option::is_none)));
        owner.service_between_ack_items().await.unwrap();
        native_owner_drain_now(&mut owner);
        let native = owner.natives.values().next().unwrap();
        assert_eq!(owner.source_witnesses, 2, "live class demands rearm through real candidate service");
        assert_eq!(native.witnesses[0].unwrap().response, large_ids[0]);
        assert_eq!(native.witnesses[1].unwrap().response, small_ids[0]);
        assert!(native.waits.iter().all(Option::is_some));
        assert_eq!(blocked.current().unwrap(), blocked, "Product refunds/receipt processing never release native custody");
        let blocked_demand = native.blocked.as_ref().unwrap().demand;
        let structural_demand = native.too_small.as_ref().unwrap().demand;
        fixture.routes[0]._registration.set_state(crate::protocol::PeerPathState::Failed);
        native_owner_drain_now(&mut owner);
        assert_eq!(owner.routes.len(), 2, "temporary eligibility does not erase lifetime inventory");
        assert!(fixture.routes[0].route.is_live());
        assert!(matches!(fixture.routes[0].route.observe(), Err(ServerDatagramRouteRefusal::Ineligible)));
        fixture.routes[0]._registration.set_state(crate::protocol::PeerPathState::Active);
        native_owner_drain_now(&mut owner);
        let native = owner.natives.values().next().unwrap();
        assert_eq!(native.blocked.as_ref().unwrap().demand, blocked_demand);
        assert_eq!(native.too_small.as_ref().unwrap().demand, structural_demand);
        assert_eq!(blocked.current().unwrap(), blocked, "structural progress cannot clear native pressure");
        fixture.assert_empty();
        // Remove each class's sole concrete witness while a second demand in
        // that class is retained. Production retirement/index cleanup must
        // rediscover the remaining witness without per-response source tables.
        for (class, ids) in [(0, &large_ids), (1, &small_ids)] {
            owner.retire_response(ids[0], ResponseRetirement::Evicted).unwrap();
            native_owner_drain_now(&mut owner);
            let native = owner.natives.values().next().unwrap();
            assert_eq!(native.witnesses[class].unwrap().response, ids[1]);
            assert!(native.waits[class].is_some());
            fixture.assert_empty();
        }
        // Force a real release without allowing any driver/MTUD poll: the
        // backwards-compatible native API evicts old queue custody. Its new
        // packet can occupy the freed bytes, so this is negative-proof expiry,
        // not a promise that the small batch will now be admitted.
        let maximum = fixture.native.max_datagram_size().unwrap();
        assert!(fixture.native.datagram_send_buffer_space() < maximum);
        assert!(fixture.first_quarter < 64); // Actual first H3 stream varint.
        let payload = maximum - 30; // Versioned native wire envelope below.
        let mut legacy = Vec::with_capacity(maximum);
        legacy.push(fixture.first_quarter as u8); legacy.push(1);
        legacy.extend_from_slice(&OWNER_FLOW.0.to_be_bytes());
        legacy.extend_from_slice(&9000u64.to_be_bytes());
        legacy.extend_from_slice(&30_000u32.to_be_bytes());
        legacy.extend_from_slice(&0u16.to_be_bytes()); legacy.extend_from_slice(&1u16.to_be_bytes());
        legacy.extend_from_slice(&(payload as u32).to_be_bytes()); legacy.resize(maximum, 0);
        fixture.native.send_datagram(legacy.into()).unwrap();
        let released = blocked.current().unwrap();
        assert_ne!(released, blocked, "real legacy eviction publishes native release");
        assert!(released.same_capability(&blocked), "no native driver or MTUD poll occurred");
        native_owner_drain_now(&mut owner);
        let native = owner.natives.values().next().unwrap();
        assert!(native.too_small.is_some(), "release alone cannot clear empty-queue refusal");
        assert!(native.witnesses[0].is_some());
        let (frame, expires_at, guard) = fixture.take(0);
        assert!(matches!(&frame, Frame::DatagramData { datagram_id, .. } if *datagram_id == DatagramId(small_ids[1])));
        let outcome = fixture.write_now(0, &frame, expires_at, guard);
        assert!(matches!(outcome, ServerDatagramWriteOutcome::Admitted | ServerDatagramWriteOutcome::NotAdmitted));
        native_owner_drain_now(&mut owner);
        fixture.assert_empty();
        assert!(owner.natives.values().next().unwrap().too_small.is_some());
    }).await;
}

#[tokio::test]
async fn response_owner_native_classes_large_then_small_keep_independent_waits() {
    tokio::time::timeout(Duration::from_secs(10), native_classes_case(true))
        .await
        .expect("finite real native fixture");
}
#[tokio::test]
async fn response_owner_native_classes_small_then_large_keep_independent_waits() {
    tokio::time::timeout(Duration::from_secs(10), native_classes_case(false))
        .await
        .expect("finite real native fixture");
}

#[tokio::test]
async fn response_owner_rejects_missing_and_same_connection_foreign_framing_evidence() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for wrong_framing in [false, true] {
            // Every exact lifetime has one owner registration. Independent
            // negative cases require fresh actual attachments, not hook reset.
            let scope = owner_scope();
            let mut fixture = NativeOwnerFixture::new(&scope).await;
            let mut owner = fixture.owner(&scope);
            let deadline = Instant::now() + OWNER_LIFETIME;
            tokio::task::unconstrained(async {
                owner
                    .insert(
                        DatagramId(0),
                        Bytes::from(vec![0; NATIVE_FIXTURE_QUEUE]),
                        deadline,
                    )
                    .unwrap();
                native_owner_drain_now(&mut owner);
                let (frame, expires_at, mut guard) = fixture.take(0);
                if wrong_framing {
                    // Actual negative receipt, deliberately routed to another
                    // H3 writer on the same connection: identity must reject it.
                    assert_eq!(
                        fixture.write_now(1, &frame, expires_at, guard),
                        ServerDatagramWriteOutcome::NotAdmitted
                    );
                } else {
                    // Explicit negative control: a cursor alone is not actual
                    // charge/geometry evidence, even if it names this owner.
                    assert!(guard.try_start(expires_at));
                    guard.not_admitted_because(ServerDatagramWriteRefusal::NativeBlocked(
                        fixture.native.datagram_capacity_cursor(),
                    ));
                }
                assert!(matches!(
                    owner.response_step(0),
                    Err(RuntimeError::Protocol(_))
                ));
                assert!(
                    owner
                        .natives
                        .values()
                        .all(|row| row.blocked.is_none() && row.too_small.is_none())
                );
            })
            .await;
        }
    })
    .await
    .expect("finite real evidence-boundary fixture");
}

#[tokio::test]
async fn response_owner_native_release_before_first_wait_poll_survives_newer_shared_sample() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let scope = owner_scope();
        let mut fixture = NativeOwnerFixture::new(&scope).await;
        let mut owner = fixture.owner(&scope);
        let deadline = Instant::now() + OWNER_LIFETIME;
        let bytes = fixture.native.max_datagram_size().unwrap() / 2;
        let (blocked, native_id, route_id) = tokio::task::unconstrained(async {
            let blocked = fixture.fill(bytes, deadline);
            owner
                .insert(DatagramId(0), Bytes::from(vec![0; bytes]), deadline)
                .unwrap();
            native_owner_drain_now(&mut owner);
            let (frame, expires_at, guard) = fixture.take(0);
            assert_eq!(
                fixture.write_now(0, &frame, expires_at, guard),
                ServerDatagramWriteOutcome::NotAdmitted
            );
            let route_id = owner.route_index[&fixture.routes[0].route.attachment_key()];
            let native_id = owner.routes[&route_id].native.unwrap();
            // Visit only the response: its negative candidate will schedule a
            // native membership but no actual native wait is polled yet.
            for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
                owner.response_step(0).unwrap();
                if owner.natives[&native_id].witnesses[1].is_some() {
                    break;
                }
            }
            let native = &owner.natives[&native_id];
            assert!(native.witnesses[1].is_some());
            assert!(native.waits[1].is_none());
            assert_eq!(native.wait_cursors[1].as_ref(), Some(&blocked));
            (blocked, native_id, route_id)
        })
        .await;
        let current = tokio::time::timeout(Duration::from_secs(5), blocked.changed())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(current, blocked);
        tokio::task::unconstrained(async {
            // A later candidate makes a fresh real sample before the older
            // wait's first poll. That cannot overwrite its observation baseline.
            owner
                .insert(DatagramId(1), Bytes::from(vec![0; bytes]), deadline)
                .unwrap();
            assert!(!owner.native_gate(1, route_id).unwrap());
            assert_ne!(owner.natives[&native_id].cursor, blocked);
            assert_eq!(
                owner.natives[&native_id].wait_cursors[1].as_ref(),
                Some(&blocked)
            );
            let work = Work::Native(native_id, true);
            let key = owner.natives[&native_id].memberships[1].handle().clone();
            let waker = Waker::from(key);
            owner
                .native_step(native_id, true, &mut Context::from_waker(&waker))
                .unwrap();
            assert!(
                owner.natives[&native_id].witnesses[1].is_none(),
                "earlier real release is consumed on first poll"
            );
            assert!(owner.natives[&native_id].waits[1].is_none());
            assert!(!owner.responses[&0].links.contains(&work));
            native_owner_drain_now(&mut owner);
            assert!(
                owner.responses[&0].ledger.possible_emissions() > 0,
                "retained head retries after authentic native release"
            );
        })
        .await;
    })
    .await
    .expect("finite native first-poll race fixture");
}

#[tokio::test]
async fn response_owner_actual_native_close_keeps_queued_request_valid_and_healthy_sibling() {
    tokio::time::timeout(Duration::from_secs(10), async {
        use crate::model::datagram::DatagramAdmission;
        use crate::runtime::path::{AcceptedServerDatagramFlow, ServerDatagramRequest};
        let scope = owner_scope();
        let mut fixture = NativeOwnerFixture::new(&scope).await;
        let mut owner = fixture.owner(&scope);
        let mut b = owner_route(&scope, 2, PathUsage::Available, 1);
        owner.attach(b.route.clone()).unwrap();
        let a = fixture.routes[0].route.clone();
        let a_key = a.attachment_key();
        let a_id = owner.route_index[&a_key];
        let deadline = Instant::now() + OWNER_LIFETIME;
        let limits = MuxLimits {
            max_payload_bytes: NATIVE_FIXTURE_QUEUE,
            max_datagram_queue_bytes: 8 * NATIVE_FIXTURE_QUEUE,
            ..MuxLimits::default()
        };
        let (requests, mut queued) = tokio::sync::mpsc::channel(1);
        let accepted = AcceptedServerDatagramFlow::holding(
            OWNER_FLOW,
            requests,
            Arc::new(tokio::sync::Semaphore::new(1)),
            MuxLimits::default().udp_payload_limit(),
            fixture.routes[0]._commands.clone(),
            fixture.routes[0].attachment.as_ref().unwrap().clone(),
            a.clone(),
            scope.retired.clone(),
            scope._anchor.session_retirement(),
            (),
        );
        let pending = accepted
            .begin_send_until(
                ServerDatagramRequest {
                    datagram_id: DatagramId(77),
                    ttl_ms: 30_000,
                    payload: Bytes::from_static(
                        b"already authenticated and queued before native close",
                    ),
                },
                deadline,
            )
            .unwrap();
        let message = queued
            .try_recv()
            .expect("actual Accepted request queue custody");
        // A live native source is not enough to bypass OPEN acknowledgement:
        // bind another real exact marker/queue to this actual H3 source, but do
        // not put it through owner Attach. No synthetic geometry is involved.
        let (unack_commands, _unack_receiver) = reliable_path_command_channels(1);
        let unack_carrier = scope.port.datagram_quic_carrier_for_test(
            &fixture.routes[0]._registration,
            unack_commands,
            fixture.writers[0].source(fixture.limits).unwrap(),
        );
        let unack_marker = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
        let unack_native = unack_carrier.bind_flow(&scope.flow, &unack_marker).unwrap();
        assert!(unack_native.source_end().is_none());
        assert!(
            unack_native
                .native_encoding_geometry()
                .unwrap()
                .sizing_capacity()
                .current()
                .is_ok()
        );
        assert!(matches!(
            owner.refresh_attachment(&unack_native),
            Err(RuntimeError::Protocol(
                "request used an unacknowledged response attachment"
            ))
        ));
        // No native driver progress is needed after the close: distinguish
        // exact Quinn terminal state from independently retained logical/marker,
        // registration and Product queue owners in one finite synchronous turn.
        tokio::task::unconstrained(async {
            assert!(a.source_end().is_none());
            assert!(
                a.native_encoding_geometry()
                    .unwrap()
                    .sizing_capacity()
                    .current()
                    .is_ok()
            );
            owner_insert(&mut owner, 0, deadline);
            fixture.native.close(
                quinn::VarInt::from_u32(0),
                b"actual native terminal witness",
            );
            assert!(
                a.native_encoding_geometry()
                    .unwrap()
                    .sizing_capacity()
                    .current()
                    .is_err()
            );
            assert!(
                a.source_end().is_none(),
                "logical flow/marker/registry/queue are still live"
            );
            assert!(
                owner.native_gate(0, a_id).unwrap(),
                "actual native predicate prunes selection"
            );
            assert!(!owner.route_index.contains_key(&a_key));
            let (returned_owner, classification) =
                crate::runtime::datagram::server::classify_queued_response_request_for_test(
                    owner, message, limits,
                );
            owner = returned_owner;
            assert_eq!(
                classification.unwrap(),
                DatagramAdmission::Fresh,
                "native response pruning is not evidence that this queued request skipped OPEN"
            );
            // The helper ran the real classifier only. It did not claim a target
            // send, synthesize an Accepted result, or emit gateway feedback.
            drop(pending);
            assert!(
                !owner.route_index.contains_key(&a_key),
                "no route reinsertion or registration reset"
            );
            let probe = Arc::new(ReadyQueue::default());
            let membership = probe.insert(0_u8);
            assert_eq!(
                a.register_retirement(&membership),
                Err(ServerDatagramRetirementRegistrationError::AlreadyRegistered)
            );
            native_owner_drain_now(&mut owner);
            let mut guard = owner_take(&mut b, 0, deadline);
            assert_eq!(
                owner.responses[&0].ledger.possible_emissions(),
                1,
                "healthy sibling remains selectable after A native termination"
            );
            // This is actual Product command selection, not a TCP delivery claim.
            owner
                .acknowledge(
                    b.route.response_feedback_source(),
                    vec![OffsetRange { start: 0, end: 1 }],
                )
                .unwrap();
            native_owner_drain_now(&mut owner);
            assert!(!guard.try_start(deadline));
            let never_acknowledged = owner_route(&scope, 3, PathUsage::Available, 1);
            assert!(matches!(
                owner.refresh_attachment(&never_acknowledged.route),
                Err(RuntimeError::Protocol(
                    "request used an unacknowledged response attachment"
                ))
            ));
            drop(accepted);
            let weak = Arc::downgrade(fixture.routes[0].attachment.as_ref().unwrap());
            drop(fixture.routes[0].attachment.take());
            assert!(weak.upgrade().is_none());
            native_owner_drain_now(&mut owner);
            assert!(
                !owner.route_index.contains_key(&a_key),
                "late lifetime publication is inert for already-pruned route"
            );
            assert!(owner.route_index.contains_key(&b.route.attachment_key()));
        })
        .await;
    })
    .await
    .expect("finite actual native close and queued request fixture");
}
