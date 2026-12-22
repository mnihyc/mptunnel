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

    const SESSION: SessionId = SessionId(321);

    fn quantum(lane: TrafficClass) -> usize {
        let limits = MuxLimits::default();
        adaptive_reliable_relay_chunk_bytes_with_frame_limit(
            None,
            lane,
            limits,
            limits.max_payload_bytes,
        )
        .min(usize::try_from(reliable_path_startup_sample_limit_bytes(limits)).unwrap())
    }

    async fn new_with_lane(lane: TrafficClass) -> Self {
        let capacity = reliable_path_command_queue(MuxLimits::default());
        let a = server_tcp_test_session_with_mode(
            Self::SESSION,
            PathId(0),
            crate::config::ForwardingMode::L4,
            Some(capacity),
        )
        .await;
        let b = server_tcp_test_session_with_mode(
            Self::SESSION,
            PathId(1),
            crate::config::ForwardingMode::L4,
            Some(capacity),
        )
        .await;
        Self::new_with_carriers(lane, a, b).await
    }

    async fn new_with_carriers(
        lane: TrafficClass,
        mut a: ProtectedCarrier,
        mut b: ProtectedCarrier,
    ) -> Self {
        let limits = MuxLimits::default();
        let session_id = Self::SESSION;
        let stream_id = StreamId(321);
        let quantum = Self::quantum(lane);
        assert!(quantum > 0);
        assert!(2 * quantum <= limits.max_repair_bytes);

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

/// Two Regular carriers in the steady state: one of them won a quantum through
/// its real writer, the peer acknowledged it, and every older notice has
/// drained. A second small quantum is then published and wakes exactly one
/// writer. Returns that payload, the nominated registration and whether it
/// belongs to carrier A.
async fn second_quantum_wakes_one_writer(
    fixture: &mut PreparedResponseFixture,
) -> (
    Bytes,
    Arc<crate::runtime::path::prepared::PreparedOriginalRegistration>,
    bool,
) {
    // Either carrier may carry an Original while the other is occupied, so
    // the scheduler's preference cannot hide a stranded source.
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

    let first = Bytes::from(vec![0x51; quantum]);
    fixture.publish(first.clone());
    for _ in 0..2 {
        run_queued_notices(&mut fixture.a).await;
        run_queued_notices(&mut fixture.b).await;
    }
    fixture.assert_source(quantum, quantum, 0);
    let a_won = fixture.original_bytes(PathId(0)) > 0;
    assert_eq!(
        receive_product_frame(carrier(fixture, a_won)).await,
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
        try_recv_reliable_path_command(&mut carrier(fixture, !nominee_is_a).0.commands_rx)
            .is_none(),
        "the sibling is not woken by the publication"
    );
    (second, nominee, nominee_is_a)
}

/// The publication wakes one writer. When it reaches the notice its native
/// admission refuses a hand-off while the publisher still owns Product. The
/// real writer must hand the source to its ready sibling without the Product
/// lock and without a later event.
#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "the held Product guard is the contended producer under test"
)]
async fn prepared_response_sole_notice_refused_under_product_contention_reaches_ready_sibling() {
    use crate::runtime::path::prepared::sole_reoffers_on_this_thread;
    let mut fixture = PreparedResponseFixture::new().await;
    let (second, nominee, nominee_is_a) = second_quantum_wakes_one_writer(&mut fixture).await;
    let quantum = fixture.quantum;
    let stream_id = fixture.path_stream.stream_id;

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

/// Rule S2 of the sole notice at a real writer. Unrelated control work takes
/// the nominated writer's physical turn before it dequeues the source notice.
/// Ending that turn is itself the wake for the ready sibling: no Product lock
/// is held and no later event follows.
#[tokio::test]
async fn prepared_response_sole_notice_of_a_preempted_writer_reaches_ready_sibling() {
    use crate::runtime::path::prepared::sole_reoffers_on_this_thread;
    let mut fixture = PreparedResponseFixture::new().await;
    let (second, nominee, nominee_is_a) = second_quantum_wakes_one_writer(&mut fixture).await;
    let quantum = fixture.quantum;
    let stream_id = fixture.path_stream.stream_id;
    let reoffers = sole_reoffers_on_this_thread();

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

    // The nominated turn is spent on the ping, so the queued notice no longer
    // answers alone. The sibling was told once; the nominee dequeued nothing.
    assert!(!nominee.sole_notice_pending());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(fixture.owner.lock().sender.data_bytes(), quantum);
    let offered =
        try_recv_reliable_path_command(&mut carrier(&mut fixture, !nominee_is_a).0.commands_rx)
            .expect("the ready sibling is told when the nominated turn is lost");
    assert!(matches!(&offered, ReliablePathCommand::PreparedOriginal(_)));
    assert!(
        try_recv_reliable_path_command(&mut carrier(&mut fixture, !nominee_is_a).0.commands_rx)
            .is_none(),
        "exactly one notice per sibling"
    );

    // The sibling's real writer claims and writes the whole quantum while the
    // nominee's own notice is still queued.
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

    // Bounded: the nominee's own notice finds nothing queued, one writer is
    // left watching the retained quantum, and nothing polls.
    for _ in 0..2 {
        run_queued_notices(&mut fixture.a).await;
        run_queued_notices(&mut fixture.b).await;
    }
    assert!(try_recv_reliable_path_command(&mut fixture.a.0.commands_rx).is_none());
    assert!(try_recv_reliable_path_command(&mut fixture.b.0.commands_rx).is_none());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    let state = fixture.owner.lock();
    let watching = state
        .prepared
        .registrations
        .iter()
        .filter(|registration| registration.holds_recovery_watch())
        .count();
    drop(state);
    assert_eq!(watching, 1);
}

#[cfg(any(target_os = "linux", target_os = "android"))]
async fn carrier_with_bounded_socket(
    path_id: PathId,
    send_bytes: libc::c_int,
) -> (ProtectedCarrier, std::os::fd::OwnedFd) {
    use std::os::fd::AsFd;

    let mut writer_socket = None;
    let (session, client, commands, frames, relay, _reader) =
        server_tcp_test_session_with_socket_setup(
            PreparedResponseFixture::SESSION,
            path_id,
            crate::config::ForwardingMode::L4,
            Some(reliable_path_command_queue(MuxLimits::default())),
            |socket, client_socket| {
                set_test_tcp_socket_buffer(client_socket, libc::SO_RCVBUF, send_bytes / 8);
                set_test_tcp_socket_buffer(socket, libc::SO_SNDBUF, send_bytes);
                writer_socket = Some(
                    socket
                        .as_fd()
                        .try_clone_to_owned()
                        .expect("duplicate the exact server socket for bounded saturation"),
                );
                None
            },
        )
        .await;
    (
        (session, client, commands, frames, relay),
        writer_socket.expect("captured the exact server socket"),
    )
}

/// Rule P of the sole notice at a real blocked socket. The nominated writer
/// commits the quantum and its protected write then waits on a full socket.
/// The commit left the stream quiet, so until that write returns the requeued
/// notice is the only party that would take the recovery watch. The suspended
/// writer hands the watch back and the ready sibling takes it.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn prepared_response_sole_notice_watch_leaves_a_writer_blocked_in_its_own_write() {
    let quantum = PreparedResponseFixture::quantum(TrafficClass::Throughput);
    // Room for the steady-state quantum while the peer is not reading yet,
    // and little enough that an unread peer saturates the socket quickly.
    let send_bytes = libc::c_int::try_from(4 * quantum).unwrap();
    let (a, a_socket) = carrier_with_bounded_socket(PathId(0), send_bytes).await;
    let (b, b_socket) = carrier_with_bounded_socket(PathId(1), send_bytes).await;
    let mut fixture =
        PreparedResponseFixture::new_with_carriers(TrafficClass::Throughput, a, b).await;
    let (_second, nominee, nominee_is_a) = second_quantum_wakes_one_writer(&mut fixture).await;

    // The peer stops reading and the nominee's socket fills up.
    let accepted = fill_server_tcp_send_queue_until_stably_blocked(if nominee_is_a {
        &a_socket
    } else {
        &b_socket
    })
    .await;
    assert!(accepted > 0, "saturation used actual native send bytes");

    let owner = fixture.owner.clone();
    let (writer, sibling) = if nominee_is_a {
        (&mut fixture.a, &mut fixture.b)
    } else {
        (&mut fixture.b, &mut fixture.a)
    };
    let command = try_recv_reliable_path_command(&mut writer.0.commands_rx)
        .expect("the nominated writer holds the only notice");
    assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
    let reoffers = nominee.reoffers_for_test();
    // The production loop runs under this same guard.
    let suspension = writer.0.commands_rx.writer_suspension();
    let write = suspension.guard(Box::pin(writer.0.drain_commands(command)));
    tokio::pin!(write);
    assert!(
        futures::poll!(&mut write).is_pending(),
        "the claimed write waits on the full socket"
    );

    // The claim committed the whole quantum before the write suspended, and
    // the suspended writer no longer answers for the watch.
    {
        let state = owner.lock();
        let queued = state.sender.data_bytes();
        let claimed = state.send_stream.next_offset();
        drop(state);
        assert_eq!(queued, 0);
        assert_eq!(claimed, 2 * quantum as u64);
    }
    assert!(!nominee.sole_notice_pending());
    assert!(!nominee.holds_recovery_watch());
    assert_eq!(nominee.reoffers_for_test(), reoffers + 1);

    // The sibling was told and its real writer becomes the recorded watcher.
    assert_eq!(run_queued_notices(sibling).await, 1);
    let state = owner.lock();
    let recorded = state.prepared.recovery_watcher_for_test();
    let holders: Vec<_> = state
        .prepared
        .registrations
        .iter()
        .filter(|registration| registration.holds_recovery_watch())
        .map(|registration| registration.response_instance())
        .collect();
    drop(state);
    assert_eq!(holders.len(), 1);
    assert_ne!(holders[0], nominee.response_instance());
    assert_eq!(recorded, holders[0]);

    // Still blocked: polling the same suspended write releases nothing more.
    assert!(futures::poll!(&mut write).is_pending());
    assert_eq!(nominee.reoffers_for_test(), reoffers + 1);
    assert!(try_recv_reliable_path_command(&mut sibling.0.commands_rx).is_none());
}

/// Rules W and P for the watch at real writers. The watcher's real writer
/// serves unrelated control work on a writable socket: it never suspends
/// outside its ready epoch, so the watch stays where it is. Then the peer
/// stops reading and the same control work blocks on the full socket: the
/// watch goes to the ready sibling, whose real writer becomes the recorded
/// watcher.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn prepared_response_sole_notice_watch_leaves_a_writer_blocked_in_unrelated_work() {
    let quantum = PreparedResponseFixture::quantum(TrafficClass::Throughput);
    let send_bytes = libc::c_int::try_from(4 * quantum).unwrap();
    let (a, a_socket) = carrier_with_bounded_socket(PathId(0), send_bytes).await;
    let (b, b_socket) = carrier_with_bounded_socket(PathId(1), send_bytes).await;
    let mut fixture =
        PreparedResponseFixture::new_with_carriers(TrafficClass::Throughput, a, b).await;
    let (second, watcher, watcher_is_a) = second_quantum_wakes_one_writer(&mut fixture).await;
    let stream_id = fixture.path_stream.stream_id;

    // The nominated writer writes the quantum and parks on the recovery
    // deadline: it is the recorded watcher.
    assert!(run_queued_notices(carrier(&mut fixture, watcher_is_a)).await >= 1);
    assert_eq!(
        receive_product_frame(carrier(&mut fixture, watcher_is_a)).await,
        Frame::StreamData {
            stream_id,
            offset: quantum as u64,
            payload: second,
        }
    );
    fixture.assert_source(2 * quantum, 2 * quantum, quantum);
    assert!(watcher.holds_recovery_watch());
    assert_eq!(
        fixture.owner.lock().prepared.recovery_watcher_for_test(),
        watcher.response_instance()
    );
    let reoffers = watcher.reoffers_for_test();
    let owner = fixture.owner.clone();
    let (writer, sibling) = if watcher_is_a {
        (&mut fixture.a, &mut fixture.b)
    } else {
        (&mut fixture.b, &mut fixture.a)
    };
    assert!(try_recv_reliable_path_command(&mut sibling.0.commands_rx).is_none());

    // Served on a writable socket, under the guard the production loop runs
    // in: no hand-off.
    let ping = Frame::Ping { nonce: 325 };
    writer
        .2
        .try_enqueue_admitted_frame(ping.clone(), TrafficClass::Control)
        .unwrap();
    let command = try_recv_reliable_path_command(&mut writer.0.commands_rx)
        .expect("control work for the watcher's writer");
    // One writer run of a loop that goes on: the handle outlives the run.
    let suspension = writer.0.commands_rx.writer_suspension();
    assert!(matches!(
        suspension
            .guard_stretch(Box::pin(writer.0.drain_commands(command)))
            .await
            .expect("run actual protected writer"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(receive_product_frame(writer).await, ping);
    assert!(
        watcher.holds_recovery_watch(),
        "work served without suspending keeps the watch"
    );
    assert_eq!(watcher.reoffers_for_test(), reoffers);
    assert!(try_recv_reliable_path_command(&mut sibling.0.commands_rx).is_none());

    // The peer stops reading and the socket fills up: the same work blocks.
    let accepted = fill_server_tcp_send_queue_until_stably_blocked(if watcher_is_a {
        &a_socket
    } else {
        &b_socket
    })
    .await;
    assert!(accepted > 0, "saturation used actual native send bytes");
    writer
        .2
        .try_enqueue_admitted_frame(Frame::Ping { nonce: 326 }, TrafficClass::Control)
        .unwrap();
    let command = try_recv_reliable_path_command(&mut writer.0.commands_rx)
        .expect("control work for the watcher's writer");
    let blocked = suspension.guard_stretch(Box::pin(writer.0.drain_commands(command)));
    tokio::pin!(blocked);
    assert!(
        futures::poll!(&mut blocked).is_pending(),
        "the control write waits on the full socket"
    );
    assert!(!watcher.holds_recovery_watch());
    assert_eq!(watcher.reoffers_for_test(), reoffers + 1);

    // The sibling was told and its real writer becomes the recorded watcher.
    assert_eq!(run_queued_notices(sibling).await, 1);
    let state = owner.lock();
    let recorded = state.prepared.recovery_watcher_for_test();
    let holders: Vec<_> = state
        .prepared
        .registrations
        .iter()
        .filter(|registration| registration.holds_recovery_watch())
        .map(|registration| registration.response_instance())
        .collect();
    drop(state);
    assert_eq!(holders.len(), 1);
    assert_ne!(holders[0], watcher.response_instance());
    assert_eq!(recorded, holders[0]);

    // Still blocked: polling the same suspended write releases nothing more.
    assert!(futures::poll!(&mut blocked).is_pending());
    assert_eq!(watcher.reoffers_for_test(), reoffers + 1);
    assert!(try_recv_reliable_path_command(&mut sibling.0.commands_rx).is_none());
}

#[tokio::test]
async fn server_first_response_follows_the_grant_when_control_was_reserved() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for lane in [TrafficClass::Throughput, TrafficClass::Latency] {
            let mut f = PreparedResponseFixture::new_with_lane(lane).await;
            let commands = f.a.2.clone();
            let mut held = Vec::new();
            while let Ok(permit) = commands
                .try_reserve_admitted_frame(Frame::Ping { nonce: 11 }, TrafficClass::Control)
            {
                held.push(permit);
            }
            assert!(!held.is_empty());
            let stream_id = f.path_stream.stream_id;
            let offered = f.path_stream.publish_max_data(65536);
            assert!(offered.max_data.pending);
            let payload = Bytes::from(vec![0x31; f.quantum]);
            f.publish(payload.clone());
            // The input has already supplied a real reverse-direction
            // window. Neither a latency nor a bulk writer may use it yet.
            run_queued_notices(&mut f.a).await;
            f.assert_source(f.quantum, 0, 0);
            drop(held);
            assert_eq!(
                f.path_stream
                    .retry_pending_max_data()
                    .max_data
                    .published_offset,
                Some(65536)
            );
            let grant = recv_reliable_path_command(&mut f.a.0.commands_rx)
                .await
                .unwrap();
            assert!(matches!(
                grant,
                ReliablePathCommand::SendFrame(Frame::StreamMaxData {
                    max_offset: 65536,
                    ..
                })
            ));
            f.a.0.drain_commands(grant).await.unwrap();
            assert_eq!(
                f.a.1.read_frame().await.unwrap(),
                Frame::StreamMaxData {
                    stream_id,
                    max_offset: 65536
                }
            );
            // Only the grant and its normal publication wake may unblock
            // the actor. No second application write is needed.
            let notice = recv_reliable_path_command(&mut f.a.0.commands_rx)
                .await
                .unwrap();
            assert!(matches!(notice, ReliablePathCommand::PreparedOriginal(_)));
            f.a.0.drain_commands(notice).await.unwrap();
            assert_eq!(
                receive_product_frame(&mut f.a).await,
                Frame::StreamData {
                    stream_id,
                    offset: 0,
                    payload
                }
            );
            f.assert_source(f.quantum, f.quantum, 0);
        }
    })
    .await
    .expect("first target grant and first reply");
}
