//! Response source ownership at the actual protected TCP writer boundary.
//!
//! These tests reuse the encrypted carrier fixture. Registry admission and
//! advertised receive credit are real; no rate, flight, or Native capacity is
//! injected. They prove ordered placement, not a wall-clock speed improvement.

#[path = "tests_prepared_recovery.rs"]
mod recovery;

use super::*;
use crate::model::capacity::{
    adaptive_reliable_relay_chunk_bytes_with_frame_limit, reliable_path_startup_sample_limit_bytes,
};
use crate::model::path::CarrierPathKey;
use crate::mux::{MuxLimits, stream::ReliableSendStream};
use crate::runtime::path::commands::{ReliablePathCommandSender, reliable_path_command_queue};
use crate::runtime::path::{ServerStreamOpenRequest, ServerStreamPathAttachment};
use crate::runtime::relay::io::{
    begin_reliable_stream_ack, update_reinjection_authoritative_ack_snapshot,
};
use crate::runtime::sender::{
    PreparedResponseSource, ResponseProductState, ServerResponseSenderService,
    SharedResponseProduct, publish_prepared_response_work,
};
use crate::runtime::stream::{
    AcceptedServerReliableStream, ReliablePathStream, ReliablePathStreamOutput,
    ServerReliableStreamOpen, ServerReliableStreamRegistry,
};

type ProtectedCarrier = (
    ServerTcpPathSession,
    EncryptedFramedStream<TcpStream>,
    ReliablePathCommandSender,
    TestPathFrameSender,
    crate::runtime::relay::ServerReliableRelayService,
);

struct PreparedResponseFixture {
    a: ProtectedCarrier,
    b: ProtectedCarrier,
    owner: SharedResponseProduct,
    path_stream: ReliablePathStream,
    _accepted: AcceptedServerReliableStream,
    registry: Arc<ServerReliableStreamRegistry>,
    quantum: usize,
    lane: TrafficClass,
}

impl PreparedResponseFixture {
    async fn new() -> Self {
        Self::new_with_lane(TrafficClass::Throughput).await
    }

    async fn new_with_lane(lane: TrafficClass) -> Self {
        let limits = MuxLimits::default();
        let session_id = SessionId(321);
        let stream_id = StreamId(321);
        let quantum = adaptive_reliable_relay_chunk_bytes_with_frame_limit(
            None,
            lane,
            limits,
            limits.max_payload_bytes,
        )
        .min(usize::try_from(reliable_path_startup_sample_limit_bytes(limits)).unwrap());
        assert!(quantum > 0);
        assert!(2 * quantum <= limits.max_repair_bytes);
        let capacity = reliable_path_command_queue(limits);
        let mut a = server_tcp_test_session_with_mode(
            session_id,
            PathId(0),
            crate::config::ForwardingMode::L4,
            Some(capacity),
        )
        .await;
        let mut b = server_tcp_test_session_with_mode(
            session_id,
            PathId(1),
            crate::config::ForwardingMode::L4,
            Some(capacity),
        )
        .await;

        // Enroll both already-protected endpoints in one real stream registry
        // before opening Product source. Unlike the old dispatcher-only test
        // constructor, these are the physical IDs used by the native writers.
        let registry = Arc::new(ServerReliableStreamRegistry::new(limits.max_streams));
        let port = registry.path_port();
        for carrier in [&mut a, &mut b] {
            carrier.0.context.reliable_streams = port.clone();
            carrier.0.path_registration = port.register_test_carrier_path(
                session_id,
                UnderlayProtocol::Tcp,
                carrier.0.path_id,
                ServerLocalPathProperties::default(),
            );
        }
        // A remains a legal sole Backup; later Regular B supplies a
        // deterministic preference without a fabricated completion estimate.
        port.record_peer_path_usage(&a.0.path_registration, 1, PathUsage::Backup);
        let mut accepted = match registry
            .open_or_attach(Self::open_request(&a, stream_id, false, lane))
            .expect("open response through its actual registered carrier")
        {
            ServerReliableStreamOpen::New(accepted, _) => *accepted,
            _ => panic!("expected a newly admitted logical stream"),
        };
        let mut path_stream = accepted.take_stream();
        let ReliablePathStreamOutput::Switchable(binding) = &path_stream.output else {
            panic!("response has a shared binding")
        };
        let binding = binding.clone();
        let mut send_stream = ReliableSendStream::new_with_initial_max_offset(stream_id, limits, 0);
        assert_eq!(send_stream.send_credit_bytes(), 0);
        port.route_frame(
            &a.0.path_registration,
            stream_id,
            Frame::StreamMaxData {
                stream_id,
                max_offset: limits.max_stream_window_bytes,
            },
        )
        .await
        .expect("route advertised response credit through exact attachment");
        let Frame::StreamMaxData {
            stream_id: credited,
            max_offset,
        } = path_stream
            .recv_frame()
            .await
            .expect("receive advertised credit")
        else {
            panic!("expected response credit")
        };
        assert_eq!(credited, stream_id);
        send_stream.update_max_offset(max_offset);
        assert!(send_stream.send_credit_bytes() >= 2 * quantum);
        let owner = SharedResponseProduct::new(
            ResponseProductState {
                sender: ServerResponseSenderService::new(session_id, stream_id),
                send_stream,
                last_send_ack: Default::default(),
                prepared: PreparedResponseSource::new(lane, quantum),
            },
            binding,
        );
        Self {
            a,
            b,
            owner,
            path_stream,
            _accepted: accepted,
            registry,
            quantum,
            lane,
        }
    }

    fn open_request(
        carrier: &ProtectedCarrier,
        stream_id: StreamId,
        existing: bool,
        lane: TrafficClass,
    ) -> ServerStreamOpenRequest {
        ServerStreamOpenRequest {
            session_id: carrier.0.session_id,
            stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
            initial_demand: if lane == TrafficClass::Latency {
                StreamDemandHint::Latency
            } else {
                StreamDemandHint::Throughput
            },
            return_plan: if existing {
                StreamReturnPlan {
                    phase: StreamAttachmentPhase::Ordinary,
                    ..Default::default()
                }
            } else {
                StreamReturnPlan::default()
            },
            attachment: ServerStreamPathAttachment {
                path_registration: carrier.0.path_registration.clone(),
                commands: carrier.2.clone(),
                max_frame_payload_bytes: carrier.0.context.mux_limits.max_payload_bytes,
            },
            mux_limits: carrier.0.context.mux_limits,
        }
    }

    fn publish(&self, payload: Bytes) {
        let mut state = self.owner.lock();
        state.sender.enqueue_data_for_lane(payload, self.lane);
        publish_prepared_response_work(&mut state, &self.owner, self.lane, self.quantum, true);
    }

    fn attach_b(&self) {
        assert!(matches!(
            self.registry
                .open_or_attach(Self::open_request(
                    &self.b,
                    self.path_stream.stream_id,
                    true,
                    self.lane,
                ))
                .expect("attach current Regular B to the same response"),
            ServerReliableStreamOpen::Existing(lane) if lane == self.lane
        ));
        let mut state = self.owner.lock();
        publish_prepared_response_work(&mut state, &self.owner, self.lane, self.quantum, true);
        let b = self
            .owner
            .binding()
            .sender_path_targets(self.lane, self.quantum)
            .into_iter()
            .find(|target| target.observation.key.path_id == PathId(1))
            .unwrap();
        assert_eq!(
            b.observation.path_instance_id,
            self.b.0.path_registration.path_instance_id()
        );
        assert!(b.product_admission_active);
        assert!(!b.observation.stale_for_original_data);
    }

    fn original_bytes(&self, path_id: PathId) -> u64 {
        self.owner
            .binding()
            .sender_path_targets(self.lane, self.quantum)
            .into_iter()
            .find(|target| {
                target.observation.key
                    == CarrierPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        path_id,
                    }
            })
            // B's protected carrier exists before its Product attachment. No
            // Original can be assigned to that not-yet-attached fixture output.
            .map_or(0, |target| target.observation.original_data_in_flight_bytes)
    }

    fn assert_source(&self, accepted: usize, claimed: usize, acked: usize) {
        let state = self.owner.lock();
        assert_eq!(state.sender.data_bytes(), accepted - claimed);
        assert_eq!(state.send_stream.next_offset(), claimed as u64);
        assert_eq!(state.send_stream.reinjection_bytes(), claimed - acked);
        assert_eq!(
            self.original_bytes(PathId(0)) + self.original_bytes(PathId(1)),
            (claimed - acked) as u64
        );
        assert!(state.prepared.pending_error.is_none());
    }

    async fn acknowledge(&mut self, end: u64) {
        let stream_id = self.path_stream.stream_id;
        self.registry
            .path_port()
            .route_frame(
                &self.a.0.path_registration,
                stream_id,
                Frame::StreamAck {
                    stream_id,
                    scope_start: Some(0),
                    ranges: vec![crate::protocol::OffsetRange { start: 0, end }],
                },
            )
            .await
            .expect("route received ACK through the actual attachment");
        let Frame::StreamAck {
            stream_id: received,
            scope_start,
            ranges,
        } = self
            .path_stream
            .recv_frame()
            .await
            .expect("receive routed ACK")
        else {
            panic!("expected routed response ACK")
        };
        assert_eq!(received, stream_id);
        // Exercise the production validator and paired cache/flight releases.
        // This writer fixture does not claim to execute the whole relay actor.
        let mut state = self.owner.lock();
        let ack = begin_reliable_stream_ack(&state.send_stream, scope_start, ranges).unwrap();
        if !state.last_send_ack.subsumes(&ack, &state.send_stream) {
            let applied = state.send_stream.apply_validated_ack(&ack).unwrap();
            state.sender.record_delivered_data(applied.released_bytes);
            self.owner
                .binding()
                .release_normalized_acked_ranges(ack.ranges());
            state
                .sender
                .release_normalized_acked_reinjections(ack.ranges());
            let ResponseProductState {
                last_send_ack,
                send_stream,
                ..
            } = &mut *state;
            update_reinjection_authoritative_ack_snapshot(last_send_ack, &ack, send_stream);
            publish_prepared_response_work(&mut state, &self.owner, self.lane, self.quantum, true);
        }
    }
}

async fn write_prepared_response(carrier: &mut ProtectedCarrier) -> Frame {
    let command = try_recv_reliable_path_command(&mut carrier.0.commands_rx)
        .expect("real prepared source notice is queued");
    assert!(
        matches!(&command, ReliablePathCommand::PreparedOriginal(_)),
        "prepared source must not be a private future Data command"
    );
    assert!(matches!(
        carrier
            .0
            .drain_commands(command)
            .await
            .expect("run actual protected writer"),
        ServerTcpSessionDisposition::Continue
    ));
    let frame = receive_product_frame(carrier).await;
    assert_eq!(carrier.2.pending_bytes(), 0);
    assert_eq!(carrier.2.writer_pending_bytes(), 0);
    frame
}

#[tokio::test]
async fn prepared_response_native_blocked_writer_keeps_source_for_ready_alternate() {
    let mut fixture = PreparedResponseFixture::new().await;
    let payload = Bytes::from(vec![0x51; fixture.quantum]);
    fixture.publish(payload.clone());
    let a_instance = fixture.a.0.path_registration.path_instance_id();
    let old_ready = fixture
        .a
        .0
        .commands_rx
        .writer_ready_boundary(a_instance)
        .unwrap()
        .receipt();
    // This is an operational permission transition, not a native metric.
    // The actual socket adapter separately proves blocked/readiness wakes.
    fixture
        .a
        .0
        .writer
        .set_original_handoff_permission_for_test(false);
    let command = try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).unwrap();
    assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
    fixture.a.0.drain_commands(command).await.unwrap();
    {
        let state = fixture.owner.lock();
        assert_eq!(
            state.send_stream.next_offset(),
            0,
            "an idle but native-blocked carrier must not assign the shared source"
        );
        assert_eq!(state.sender.data_bytes(), fixture.quantum);
        assert_eq!(state.send_stream.reinjection_bytes(), 0);
    }
    assert!(!old_ready.is_current());
    assert_eq!(fixture.a.2.pending_bytes(), 0);
    assert_eq!(fixture.a.2.writer_pending_bytes(), 0);
    assert!(try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).is_none());

    fixture.attach_b();
    fixture.assert_source(fixture.quantum, 0, 0);
    assert_eq!(
        write_prepared_response(&mut fixture.b).await,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: 0,
            payload,
        }
    );
    fixture.assert_source(fixture.quantum, fixture.quantum, 0);
    assert_eq!(fixture.original_bytes(PathId(0)), 0);

    // Native admission restricts only fresh Original assignment. A control
    // command still reaches the ordinary protected writer while it is false.
    let ping = Frame::Ping { nonce: 323 };
    fixture
        .a
        .2
        .try_enqueue_admitted_frame(ping.clone(), TrafficClass::Control)
        .unwrap();
    let command = try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).unwrap();
    assert!(matches!(&command, ReliablePathCommand::SendFrame(frame) if frame == &ping));
    fixture.a.0.drain_commands(command).await.unwrap();
    assert_eq!(fixture.a.1.read_frame().await.unwrap(), ping);
    assert_eq!(fixture.a.2.pending_bytes(), 0);
    assert_eq!(fixture.a.2.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn prepared_response_ready_alternate_writes_lowest_unclaimed_prefix() {
    let mut fixture = PreparedResponseFixture::new().await;
    let first = Bytes::from(vec![0x51; fixture.quantum]);
    let second = Bytes::from(vec![0x62; fixture.quantum]);
    fixture.publish(first.clone());
    fixture.publish(second);
    fixture.attach_b();
    let before = {
        let state = fixture.owner.lock();
        (
            state.sender.data_bytes(),
            state.send_stream.next_offset(),
            state.send_stream.reinjection_bytes(),
            fixture.original_bytes(PathId(0)),
            fixture.a.2.pending_bytes(),
            fixture.a.2.writer_pending_bytes(),
        )
    };

    let received = write_prepared_response(&mut fixture.b).await;
    assert_eq!(
        received,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: 0,
            payload: first,
        },
        "actual alternate peer must receive the shared lowest prefix, not a later source suffix"
    );
    assert_eq!(before, (2 * fixture.quantum, 0, 0, 0, 0, 0));
    fixture.assert_source(2 * fixture.quantum, fixture.quantum, 0);
    assert_eq!(fixture.original_bytes(PathId(0)), 0);
    assert_eq!(fixture.original_bytes(PathId(1)), fixture.quantum as u64);
}

#[tokio::test]
async fn prepared_response_started_original_stays_owned_when_alternate_writes() {
    let mut fixture = PreparedResponseFixture::new().await;
    let first = Bytes::from(vec![0x51; fixture.quantum]);
    let second = Bytes::from(vec![0x62; fixture.quantum]);
    fixture.publish(first.clone());
    fixture.publish(second.clone());
    assert_eq!(
        write_prepared_response(&mut fixture.a).await,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: 0,
            payload: first,
        }
    );
    fixture.attach_b();
    assert_eq!(fixture.original_bytes(PathId(0)), fixture.quantum as u64);
    assert_eq!(
        write_prepared_response(&mut fixture.b).await,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: fixture.quantum as u64,
            payload: second,
        }
    );
    fixture.assert_source(2 * fixture.quantum, 2 * fixture.quantum, 0);
    assert_eq!(fixture.original_bytes(PathId(0)), fixture.quantum as u64);
    assert_eq!(fixture.original_bytes(PathId(1)), fixture.quantum as u64);
}

#[tokio::test]
async fn prepared_response_ack_does_not_rewind_a_queued_shared_claim() {
    let mut fixture = PreparedResponseFixture::new().await;
    let first = Bytes::from(vec![0x51; fixture.quantum]);
    let second = Bytes::from(vec![0x62; fixture.quantum]);
    fixture.publish(first.clone());
    fixture.publish(second.clone());
    assert_eq!(
        write_prepared_response(&mut fixture.a).await,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: 0,
            payload: first,
        }
    );
    fixture.attach_b();
    let quantum = fixture.quantum;
    fixture.acknowledge(quantum as u64).await;
    fixture.assert_source(2 * quantum, quantum, quantum);
    assert_eq!(fixture.original_bytes(PathId(0)), 0);
    assert_eq!(
        write_prepared_response(&mut fixture.b).await,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: quantum as u64,
            payload: second,
        }
    );
    fixture.assert_source(2 * quantum, 2 * quantum, quantum);
    fixture.acknowledge((2 * quantum) as u64).await;
    fixture.acknowledge((2 * quantum) as u64).await;
    fixture.assert_source(2 * quantum, 2 * quantum, 2 * quantum);
}

#[tokio::test]
async fn prepared_response_losing_ready_writer_preserves_winner_and_control_service() {
    let mut fixture = PreparedResponseFixture::new().await;
    let payload = Bytes::from(vec![0x51; fixture.quantum]);
    fixture.publish(payload.clone());
    fixture.attach_b();
    let a_instance = fixture.a.0.path_registration.path_instance_id();
    let b_instance = fixture.b.0.path_registration.path_instance_id();
    let a_ready = fixture
        .a
        .0
        .commands_rx
        .writer_ready_boundary(a_instance)
        .unwrap()
        .receipt();
    let b_ready = fixture
        .b
        .0
        .commands_rx
        .writer_ready_boundary(b_instance)
        .unwrap()
        .receipt();
    let a_command = try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).unwrap();
    assert!(matches!(
        &a_command,
        ReliablePathCommand::PreparedOriginal(_)
    ));
    assert!(matches!(
        fixture.a.0.drain_commands(a_command).await.unwrap(),
        ServerTcpSessionDisposition::Continue
    ));
    fixture.assert_source(fixture.quantum, 0, 0);
    assert!(
        a_ready.is_current(),
        "a refused metadata claim is not physical writer occupancy"
    );
    assert!(
        b_ready.is_current(),
        "an unselected writer cannot revoke B's exact Ready epoch"
    );
    assert_eq!(
        write_prepared_response(&mut fixture.b).await,
        Frame::StreamData {
            stream_id: fixture.path_stream.stream_id,
            offset: 0,
            payload,
        }
    );
    fixture.assert_source(fixture.quantum, fixture.quantum, 0);

    let ping = Frame::Ping { nonce: 321 };
    fixture
        .a
        .2
        .try_enqueue_admitted_frame(ping.clone(), TrafficClass::Control)
        .unwrap();
    let command = try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).unwrap();
    assert!(matches!(&command, ReliablePathCommand::SendFrame(frame) if frame == &ping));
    fixture.a.0.drain_commands(command).await.unwrap();
    assert_eq!(fixture.a.1.read_frame().await.unwrap(), ping);
    assert!(
        !a_ready.is_current(),
        "actual protected control I/O withdraws idle Ready"
    );
    assert_eq!(fixture.a.2.pending_bytes(), 0);
    assert_eq!(fixture.a.2.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn prepared_response_cancelled_source_notice_does_not_own_the_carrier() {
    let fixture = PreparedResponseFixture::new().await;
    let lifetime = fixture.owner.actor_lifetime();
    fixture.publish(Bytes::from(vec![0x51; fixture.quantum]));
    fixture.attach_b();
    drop(lifetime);
    fixture.assert_source(fixture.quantum, 0, 0);
    assert!(!fixture.owner.lock().prepared.claims_active);
    assert!(fixture.owner.lock().prepared.registrations.is_empty());
    let PreparedResponseFixture {
        mut a,
        mut b,
        owner,
        path_stream,
        _accepted,
        registry,
        ..
    } = fixture;
    let weak = owner.downgrade();
    drop(owner);
    assert!(
        weak.upgrade().is_none(),
        "carrier notices retain no strong source owner"
    );
    for carrier in [&mut a, &mut b] {
        if let Some(command) = try_recv_reliable_path_command(&mut carrier.0.commands_rx) {
            assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
            carrier.0.drain_commands(command).await.unwrap();
        }
        let ping = Frame::Ping { nonce: 322 };
        carrier
            .2
            .try_enqueue_admitted_frame(ping.clone(), TrafficClass::Control)
            .unwrap();
        let command = try_recv_reliable_path_command(&mut carrier.0.commands_rx).unwrap();
        carrier.0.drain_commands(command).await.unwrap();
        assert_eq!(carrier.1.read_frame().await.unwrap(), ping);
        assert_eq!(carrier.2.pending_bytes(), 0);
        assert_eq!(carrier.2.writer_pending_bytes(), 0);
    }
    drop((path_stream, _accepted, registry));
}

fn carrier(fixture: &mut PreparedResponseFixture, a: bool) -> &mut ProtectedCarrier {
    if a { &mut fixture.a } else { &mut fixture.b }
}

fn publish_ready(carrier: &mut ProtectedCarrier) {
    let instance = carrier.0.path_registration.path_instance_id();
    carrier
        .0
        .commands_rx
        .writer_ready_boundary(instance)
        .expect("active carrier publishes its idle writer");
}

/// Runs every notice already queued on this carrier through its real writer.
async fn run_queued_notices(carrier: &mut ProtectedCarrier) -> usize {
    let mut handled = 0;
    while let Some(command) = try_recv_reliable_path_command(&mut carrier.0.commands_rx) {
        assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
        assert!(matches!(
            carrier
                .0
                .drain_commands(command)
                .await
                .expect("run actual protected writer"),
            ServerTcpSessionDisposition::Continue
        ));
        handled += 1;
        assert!(
            handled <= 8,
            "a source notice must not keep re-queueing itself"
        );
    }
    handled
}

/// The publication wakes one writer. Unrelated work takes that writer's
/// physical turn, and when it reaches the notice its native admission refuses
/// a hand-off while the publisher still owns Product. The real writer must
/// hand the source to its ready sibling without the Product lock and without
/// a later event.
#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "the held Product guard is the contended producer under test"
)]
async fn prepared_response_sole_notice_refused_under_product_contention_reaches_ready_sibling() {
    use crate::runtime::path::prepared::sole_reoffers_on_this_thread;
    let mut fixture = PreparedResponseFixture::new().await;
    // Two Regular carriers: either may carry an Original while the other is
    // occupied, so the scheduler's preference cannot hide a stranded source.
    fixture.registry.path_port().record_peer_path_usage(
        &fixture.a.0.path_registration,
        2,
        PathUsage::Available,
    );
    fixture.attach_b();
    let quantum = fixture.quantum;
    let stream_id = fixture.path_stream.stream_id;
    publish_ready(&mut fixture.a);
    publish_ready(&mut fixture.b);

    // Steady state: one carrier won a quantum through its real writer, the
    // peer acknowledged it, and every older notice has drained.
    let first = Bytes::from(vec![0x51; quantum]);
    fixture.publish(first.clone());
    for _ in 0..2 {
        run_queued_notices(&mut fixture.a).await;
        run_queued_notices(&mut fixture.b).await;
    }
    fixture.assert_source(quantum, quantum, 0);
    let a_won = fixture.original_bytes(PathId(0)) > 0;
    assert_eq!(
        receive_product_frame(carrier(&mut fixture, a_won)).await,
        Frame::StreamData {
            stream_id,
            offset: 0,
            payload: first,
        }
    );
    fixture.acknowledge(quantum as u64).await;
    for _ in 0..2 {
        run_queued_notices(&mut fixture.a).await;
        run_queued_notices(&mut fixture.b).await;
    }
    fixture.assert_source(quantum, quantum, quantum);
    publish_ready(&mut fixture.a);
    publish_ready(&mut fixture.b);

    // The next small quantum wakes exactly one writer.
    let second = Bytes::from(vec![0x62; quantum]);
    fixture.publish(second.clone());
    let nominated: Vec<_> = fixture
        .owner
        .lock()
        .prepared
        .registrations
        .iter()
        .filter(|registration| registration.sole_notice_pending())
        .cloned()
        .collect();
    assert_eq!(nominated.len(), 1, "a small quantum is a targeted wake");
    let nominee = nominated.into_iter().next().unwrap();
    let nominee_is_a = nominee.response_instance().unwrap().path_instance_id
        == fixture.a.0.path_registration.path_instance_id();
    assert!(
        try_recv_reliable_path_command(&mut carrier(&mut fixture, !nominee_is_a).0.commands_rx)
            .is_none(),
        "the sibling is not woken by the publication"
    );

    // Unrelated control work takes the nominated writer's physical turn: its
    // real writer serves that ahead of the queued source notice.
    let ping = Frame::Ping { nonce: 324 };
    carrier(&mut fixture, nominee_is_a)
        .2
        .try_enqueue_admitted_frame(ping.clone(), TrafficClass::Control)
        .unwrap();
    let unrelated =
        try_recv_reliable_path_command(&mut carrier(&mut fixture, nominee_is_a).0.commands_rx)
            .expect("control work precedes the source notice");
    assert!(matches!(&unrelated, ReliablePathCommand::SendFrame(frame) if frame == &ping));
    carrier(&mut fixture, nominee_is_a)
        .0
        .drain_commands(unrelated)
        .await
        .expect("run actual protected writer");
    assert_eq!(
        receive_product_frame(carrier(&mut fixture, nominee_is_a)).await,
        ping
    );
    assert!(
        nominee.sole_notice_pending(),
        "the queued notice still answers for the source"
    );

    // By the time the writer reaches the notice, native admission refuses.
    carrier(&mut fixture, nominee_is_a)
        .0
        .writer
        .set_original_handoff_permission_for_test(false);
    let command =
        try_recv_reliable_path_command(&mut carrier(&mut fixture, nominee_is_a).0.commands_rx)
            .expect("the nominated writer holds the only notice");
    assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
    // Observations are taken under the producer's lock and asserted after it.
    let owner = fixture.owner.clone();
    let producer = owner.lock();
    let reoffers = sole_reoffers_on_this_thread();
    let refused = carrier(&mut fixture, nominee_is_a)
        .0
        .drain_commands(command)
        .await;
    let reoffered = sole_reoffers_on_this_thread() - reoffers;
    let queued_bytes = producer.sender.data_bytes();
    let offered =
        try_recv_reliable_path_command(&mut carrier(&mut fixture, !nominee_is_a).0.commands_rx);
    let duplicate =
        try_recv_reliable_path_command(&mut carrier(&mut fixture, !nominee_is_a).0.commands_rx);
    drop(producer);
    assert!(matches!(
        refused.expect("run actual protected writer"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(reoffered, 1);
    assert!(!nominee.sole_notice_pending());
    assert_eq!(queued_bytes, quantum);
    // The sibling was told while Product was still held: nothing is owed at
    // unlock, so no unlock can lose it.
    let offered = offered.expect("the ready sibling is told of the queued source");
    assert!(matches!(&offered, ReliablePathCommand::PreparedOriginal(_)));
    assert!(duplicate.is_none(), "exactly one notice per sibling");

    // Quiet source: no further publication. The sibling's real writer claims
    // and writes the whole quantum.
    assert!(matches!(
        carrier(&mut fixture, !nominee_is_a)
            .0
            .drain_commands(offered)
            .await
            .expect("run actual protected writer"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        receive_product_frame(carrier(&mut fixture, !nominee_is_a)).await,
        Frame::StreamData {
            stream_id,
            offset: quantum as u64,
            payload: second,
        }
    );
    fixture.assert_source(2 * quantum, 2 * quantum, quantum);

    // Bounded: the refused notice stays parked on its own writer's boundary,
    // the sibling's successor notice settles, and nothing polls.
    run_queued_notices(&mut fixture.a).await;
    run_queued_notices(&mut fixture.b).await;
    assert!(try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).is_none());
    assert!(try_recv_reliable_path_command(&mut fixture.b.0.commands_rx).is_none());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

async fn receive_product_frame(carrier: &mut ProtectedCarrier) -> Frame {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = carrier.1.read_frame().await.expect("protected peer frame");
            if let Frame::PathProofData {
                path_id,
                proof_id,
                payload,
            } = frame
            {
                carrier
                    .0
                    .handle_frame(crate::runtime::path::proof::path_proof_ack_frame(
                        path_id,
                        proof_id,
                        payload.len(),
                    ))
                    .await
                    .expect("receipt for the actual protected prefix");
            } else {
                return frame;
            }
        }
    })
    .await
    .expect("existing protected peer completion guard")
}
