use super::super::scheduling::choose_request_ack_clock_measurement_with_rates;
use super::super::test_support::{
    client_test_context_with_paths, consume_client_path_proof_for_test,
    mark_client_path_proof_fresh_for_test, opened_test_relay_stream,
    opened_test_relay_stream_with_native_source, opened_test_relay_stream_with_underlay, security,
    seed_client_bulk_evidence_for_test,
};
use super::*;
use crate::config::ResourceLimits;
use crate::model::capacity::{
    PATH_OPEN_SCORE_BYTES, PathRateSample, RELIABLE_INITIAL_WINDOW_PACKETS,
    TcpCapacityProofCandidate, adaptive_reliable_relay_reinjection_bytes,
    reliable_bulk_carrier_feed_quantum_bytes, reliable_bulk_product_windows,
    reliable_path_startup_sample_limit_bytes, reliable_product_feedback_window_bytes,
    reliable_product_recovery_window_bytes,
};
use crate::model::path::{PathPolicy, next_carrier_path_instance_id};
use crate::model::requalification::StreamPathQualification;
use crate::model::request_capacity::request_tcp_capacity_candidate_can_start_receipt;
use crate::model::request_evidence::RequestProductRateEpoch;
use crate::model::work::ReliableWorkClass;
use crate::mux::MuxLimits;
use crate::protocol::frame::reliable_stream_frame_extent;
use crate::protocol::{PathId, PathUsage};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::RequestRelayPathObservation;
use crate::runtime::path::commands::{
    ReliablePathCommand, recv_reliable_path_command, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_command,
};
use crate::runtime::path::tcp::group::ClientTcpEndpointControlState;
use crate::runtime::sender::queue::ReliableRelayQueuedWorkKind;
use crate::runtime::stream::{ReliableRelayRemoteInput, ReliableRelayRemoteSet};
use crate::transport::PathSpec;
use bytes::Bytes;

fn data_frame(stream_id: StreamId, offset: u64, payload_bytes: usize) -> Frame {
    Frame::StreamData {
        stream_id,
        offset,
        payload: Bytes::from(vec![0x5a; payload_bytes]),
    }
}

struct PreparedCompletionFixture {
    context: ClientPathContext,
    remotes: ReliableRelayRemoteSet,
    _input: ReliableRelayRemoteInput,
    sender: super::super::RequestSenderService,
    send_stream: ReliableSendStream,
    queue: ReliableRelaySenderQueue,
    ack: crate::runtime::relay::io::AuthoritativeStreamAckSnapshot,
    owner: RelayPathInstance,
    target: RelayPathInstance,
    owner_receivers: crate::runtime::path::commands::ReliablePathCommandReceivers,
    target_receivers: crate::runtime::path::commands::ReliablePathCommandReceivers,
}

impl PreparedCompletionFixture {
    fn finish_attachment_proof(
        receivers: &mut crate::runtime::path::commands::ReliablePathCommandReceivers,
        expected_path: PathId,
    ) {
        let command = try_recv_reliable_path_command(receivers).expect("attachment proof");
        assert!(matches!(&command,
            ReliablePathCommand::SendFrame(Frame::PathProofData { path_id, payload, .. })
                if *path_id == expected_path && !payload.is_empty()
        ));
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }

    fn new() -> Self {
        let context = client_test_context_with_paths(&[
            "tcp://127.0.0.1:10431?initial-srtt-s=1&initial-rate-mbps=200",
            "tcp://127.0.0.1:10432?initial-srtt-s=0.02&initial-rate-mbps=200",
        ]);
        let initial_max_offset = context.mux_limits.max_stream_window_bytes;
        Self::with_initial_credit(context, initial_max_offset, 4096)
    }

    fn with_initial_credit(
        context: ClientPathContext,
        initial_max_offset: u64,
        original_bytes: usize,
    ) -> Self {
        let stream_id = StreamId(431);
        let (commands, mut owner_receivers) = reliable_path_command_channels(8);
        let (mut remotes, input) =
            ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, commands), 8);
        Self::finish_attachment_proof(&mut owner_receivers, PathId(0));
        let owner = remotes.paths[0].instance();
        context.install_relay_path_instance_for_test(owner);
        context.mark_tcp_path_open_success(0, Duration::from_secs(1), TrafficClass::Latency);
        let mut sender = super::super::RequestSenderService::new(stream_id);
        let mut send_stream = ReliableSendStream::new_with_initial_max_offset(
            stream_id,
            context.mux_limits,
            initial_max_offset,
        );
        let original = send_stream
            .send_data(Bytes::from(vec![0x5a; original_bytes]))
            .unwrap();
        sender
            .send_frame(
                &context,
                &mut remotes,
                original.clone(),
                RelaySendCause::StreamData,
                Some(TrafficClass::Latency),
            )
            .expect("real Original queue Apply establishes the owner before any alternate exists");
        // Installing the exact owner advances its proof generation. Ordinary
        // planning refreshes the attachment proof before publishing Product
        // data; consume that real control work and its writer charge as well.
        loop {
            let command = try_recv_reliable_path_command(&mut owner_receivers)
                .expect("successful Original Apply publishes its frame");
            let is_original = match &command {
                ReliablePathCommand::SendFrame(Frame::PathProofData {
                    path_id,
                    proof_id,
                    payload,
                }) => {
                    assert_eq!(*path_id, PathId(0));
                    assert_eq!(Some(*proof_id), remotes.paths[0].path_proof_id);
                    assert!(!payload.is_empty());
                    false
                }
                ReliablePathCommand::SendFrame(frame) if *frame == original => true,
                _ => panic!("expected current attachment proof or committed Original"),
            };
            owner_receivers
                .release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            if is_original {
                break;
            }
        }

        let (commands, mut target_receivers) = reliable_path_command_channels(8);
        remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, commands));
        Self::finish_attachment_proof(&mut target_receivers, PathId(1));
        let target = remotes.paths[1].instance();
        context.install_relay_path_instance_for_test(target);
        context.mark_tcp_path_open_success(1, Duration::from_millis(20), TrafficClass::Latency);
        Self {
            context,
            remotes,
            _input: input,
            sender,
            send_stream,
            queue: ReliableRelaySenderQueue::default(),
            ack: Default::default(),
            owner,
            target,
            owner_receivers,
            target_receivers,
        }
    }

    fn query(
        &mut self,
        lane: TrafficClass,
        ready: &[RelayPathInstance],
        now: Instant,
    ) -> super::super::RequestPreparedRecoveryObservation {
        let inputs = RequestRelayNativeCapture::new(
            self.remotes.membership_generation(),
            &self.remotes.paths,
        )
        .resolve();
        self.sender.next_prepared_recovery(
            &self.context,
            &self.remotes,
            &self.send_stream,
            &self.queue,
            &self.ack,
            lane,
            &inputs,
            ready,
            now,
        )
    }

    fn ack(&mut self, scope_start: Option<u64>, ranges: Vec<OffsetRange>) {
        let ack = crate::runtime::relay::io::begin_reliable_stream_ack(
            &self.send_stream,
            scope_start,
            ranges,
        )
        .unwrap();
        self.sender
            .apply_request_product_ack(&self.context, &self.remotes, &mut self.send_stream, &ack)
            .unwrap();
        crate::runtime::relay::io::update_reinjection_authoritative_ack_snapshot(
            &mut self.ack,
            &ack,
            &self.send_stream,
        );
    }
}

#[path = "tests_credit_frontier.rs"]
mod credit_frontier;

#[path = "tests_recovery_projection.rs"]
mod recovery_projection;

#[path = "tests_occupied_recovery.rs"]
mod occupied_recovery;

#[tokio::test]
async fn prepared_latency_completion_uses_real_ready_apply_once_and_refusal_spends_nothing() {
    let mut f = PreparedCompletionFixture::new();
    let now = Instant::now();
    let target = f.target;
    assert!(
        !f.context
            .relay_path_instance_has_bulk_model_evidence(target)
    );
    let ordinary = f.query(TrafficClass::Throughput, &[target], now);
    assert!(ordinary.candidate.is_none());
    assert!(
        ordinary
            .next_deadline
            .is_some_and(|deadline| deadline > now)
    );
    assert!(f.query(TrafficClass::Latency, &[], now).candidate.is_none());
    assert!(
        f.query(TrafficClass::Latency, &[f.owner], now)
            .candidate
            .is_none()
    );
    let candidate = f
        .query(TrafficClass::Latency, &[target], now)
        .candidate
        .expect("fresh retained tail has one distinct Ready completion opportunity");
    assert_eq!(
        candidate.authority.early_lane(),
        Some(TrafficClass::Latency)
    );
    assert!(matches!(
        candidate.cause,
        RelaySendCause::CompletionTailReinjection(_)
    ));
    assert!(f.ack.gaps().is_empty());
    let (start, end, bytes) = reliable_stream_frame_extent(&candidate.frame).unwrap();
    let range = OffsetRange { start, end };
    assert_eq!(
        range,
        OffsetRange {
            start: 0,
            end: 4096
        }
    );
    let ready = f
        .owner_receivers
        .writer_ready_boundary(f.owner.path_instance_id)
        .unwrap();
    assert!(matches!(
        f.sender.commit_prepared_recovery(
            &f.context,
            &mut f.remotes,
            &f.send_stream,
            &f.queue,
            &candidate,
            ready,
            None,
        ),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    assert!(ready.receipt().is_current());
    assert_eq!(f.sender.multipath.raw_uncopied_prefix(range), Some(range));
    assert_eq!(f.sender.multipath.accepted_reinjected_data_bytes(target), 0);
    assert!(try_recv_reliable_path_command(&mut f.target_receivers).is_none());

    let ready = f
        .target_receivers
        .writer_ready_boundary(target.path_instance_id)
        .unwrap();
    f.sender
        .commit_prepared_recovery(
            &f.context,
            &mut f.remotes,
            &f.send_stream,
            &f.queue,
            &candidate,
            ready,
            None,
        )
        .expect("exact target Ready accepts normal carrier repair work");
    assert!(!ready.receipt().is_current());
    assert_eq!(
        f.sender.multipath.accepted_reinjected_data_bytes(target),
        bytes
    );
    assert_eq!(f.sender.multipath.raw_uncopied_prefix(range), None);
    assert_eq!(
        f.sender.optional_reinjection.reinjected_bytes(),
        bytes as u64
    );
    let command = try_recv_reliable_path_command(&mut f.target_receivers).unwrap();
    assert!(matches!(&command, ReliablePathCommand::SendFrame(frame) if *frame == candidate.frame));
    f.target_receivers
        .release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    let ready = f
        .target_receivers
        .writer_ready_boundary(target.path_instance_id)
        .unwrap();
    assert!(matches!(
        f.sender.commit_prepared_recovery(
            &f.context,
            &mut f.remotes,
            &f.send_stream,
            &f.queue,
            &candidate,
            ready,
            None,
        ),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    assert!(ready.receipt().is_current());
    assert_eq!(
        f.sender.multipath.accepted_reinjected_data_bytes(target),
        bytes
    );
    assert!(
        f.query(TrafficClass::Latency, &[target], now)
            .candidate
            .is_none()
    );
    assert_eq!(f.send_stream.next_offset(), 4096);
    assert_eq!(f.send_stream.reinjection_bytes(), 4096);
    assert!(
        !f.context
            .relay_path_instance_has_bulk_model_evidence(target),
        "completion admission leaves the target's startup prior unqualified",
    );
}

#[tokio::test]
async fn prepared_latency_completion_clips_raw_history_and_preserves_spent_head_fallback() {
    let mut f = PreparedCompletionFixture::new();
    let now = Instant::now();
    let target = f.target;
    let retired = RelayPathInstance {
        key: target.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: target.attachment_id + 1,
    };
    let copied = data_frame(f.remotes.stream_id(), 1024, 1024);
    f.sender
        .multipath
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(
            retired,
            &copied,
            Duration::ZERO,
        );
    assert!(!f.remotes.contains_path_instance(retired));
    let candidate = f
        .query(TrafficClass::Latency, &[target], now)
        .candidate
        .unwrap();
    assert_eq!(
        candidate.authority.early_lane(),
        Some(TrafficClass::Latency)
    );
    assert_eq!(
        reliable_stream_frame_extent(&candidate.frame),
        Some((0, 1024, 1024))
    );
    f.ack(
        None,
        vec![OffsetRange {
            start: 0,
            end: 1536,
        }],
    );
    let spent = f.query(TrafficClass::Latency, &[target], now);
    assert!(
        spent.candidate.is_none(),
        "ACK splitting and detach cannot reopen the spent head"
    );
    let fallback = spent
        .next_deadline
        .expect("ordinary fallback is still armed");
    assert!(fallback > now);
    assert!(
        f.query(TrafficClass::Latency, &[target], fallback)
            .candidate
            .is_none(),
        "maturity alone does not relax the unchanged normal prepared target policy",
    );
    f.ack(
        None,
        vec![OffsetRange {
            start: 1536,
            end: 2048,
        }],
    );
    let suffix = f
        .query(TrafficClass::Latency, &[target], now)
        .candidate
        .unwrap();
    assert_eq!(suffix.authority.early_lane(), Some(TrafficClass::Latency));
    assert_eq!(
        reliable_stream_frame_extent(&suffix.frame),
        Some((2048, 4096, 2048))
    );
}

#[tokio::test]
async fn prepared_latency_proven_completion_rechecks_raw_acceptance_at_apply() {
    let mut f = PreparedCompletionFixture::new();
    let target = f.target;
    assert!(
        !f.context
            .relay_path_instance_has_bulk_model_evidence(target)
    );
    f.ack(
        Some(0),
        vec![OffsetRange {
            start: 2048,
            end: 4096,
        }],
    );
    assert_eq!(
        f.ack.gaps(),
        &[OffsetRange {
            start: 0,
            end: 2048
        }]
    );
    let candidate = f
        .query(TrafficClass::Latency, &[target], Instant::now())
        .candidate
        .unwrap();
    assert_eq!(
        candidate.authority.early_lane(),
        Some(TrafficClass::Latency)
    );
    assert!(matches!(
        candidate.cause,
        RelaySendCause::CompletionTailReinjection(_)
    ));
    // A separately accepted copy can expire and retire between advisory Decide
    // and final Apply. Its raw overlap still defeats this stale opportunity.
    let retired = RelayPathInstance {
        key: target.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: target.attachment_id + 1,
    };
    f.sender
        .multipath
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(
            retired,
            &data_frame(f.remotes.stream_id(), 1024, 512),
            Duration::ZERO,
        );
    let ready = f
        .target_receivers
        .writer_ready_boundary(target.path_instance_id)
        .unwrap();
    assert!(matches!(
        f.sender.commit_prepared_recovery(
            &f.context,
            &mut f.remotes,
            &f.send_stream,
            &f.queue,
            &candidate,
            ready,
            None,
        ),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    assert!(ready.receipt().is_current());
    assert_eq!(f.sender.multipath.accepted_reinjected_data_bytes(target), 0);
    assert!(try_recv_reliable_path_command(&mut f.target_receivers).is_none());
    let current = f
        .query(TrafficClass::Latency, &[target], Instant::now())
        .candidate
        .unwrap();
    assert_eq!(
        reliable_stream_frame_extent(&current.frame),
        Some((0, 1024, 1024))
    );
}

async fn mixed_remote_set() -> (
    ClientPathContext,
    ReliableRelayRemoteSet,
    ReliableRelayRemoteInput,
    RelayPathInstance,
    RelayPathInstance,
) {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let stream_id = StreamId(17);
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();

    let (udp_commands, _udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    (context, remotes, _remote_input, tcp, udp)
}

#[tokio::test]
async fn bounded_ack_gap_uses_an_active_unmeasured_alternate() {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let stream_id = StreamId(17);
    let (tcp_commands, mut tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, mut udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    consume_client_path_proof_for_test(&mut tcp_receivers);
    consume_client_path_proof_for_test(&mut udp_receivers);
    context.install_relay_path_instance_for_test(tcp);
    context.install_relay_path_instance_for_test(udp);

    let controller = RequestMultipathController::new(stream_id);
    let frame = data_frame(stream_id, 0, 4096);

    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &[tcp],
        )
        .expect("bounded repair needs an active alternate, not a mature rate model");
    assert_eq!(remotes.paths[selected].instance(), udp);

    assert!(matches!(
        controller.choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::PersistentAckGapReinjection,
            &[tcp],
        ),
        Err(RequestMultipathPlanError::OutputUnavailable)
    ));

    let mut recovery_observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        None,
        TrafficClass::Throughput,
        PATH_OPEN_SCORE_BYTES,
        true,
        &StreamPathRequalification::default(),
    );
    recovery_observation
        .paths
        .iter_mut()
        .find(|path| path.instance == udp)
        .expect("frozen alternate observation")
        .has_bulk_model_evidence = true;
    assert!(
        !context.relay_path_instance_has_bulk_model_evidence(udp),
        "the live context must disagree with the deliberately frozen evidence batch",
    );
    let selected = controller
        .choose_lowest_eta_relay_path_for_extent(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::PersistentAckGapReinjection,
            &[tcp],
            reliable_stream_frame_accounted_bytes(&frame),
            Some((&recovery_observation).into()),
        )
        .expect("persistent repair must use its one immutable evidence batch");
    assert_eq!(remotes.paths[selected].instance(), udp);
}

#[tokio::test]
async fn ordinary_data_does_not_borrow_a_successor_carriers_health() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10258?initial-srtt-s=0.005",
        "quic://127.0.0.1:10259?initial-srtt-s=0.08",
    ]);
    let stream_id = StreamId(172);
    let (predecessor_commands, _predecessor_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, predecessor_commands),
        8,
    );
    let predecessor = remotes.paths[0].instance();
    let (alternate_commands, _alternate_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        alternate_commands,
    ));
    let alternate = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("current alternate")
        .instance();
    let successor = RelayPathInstance {
        key: predecessor.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: predecessor.attachment_id.wrapping_add(1),
    };
    context.install_relay_path_instance_for_test(successor);
    context.install_relay_path_instance_for_test(alternate);

    let frame = data_frame(stream_id, 0, 4096);
    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Latency,
        4096,
        false,
        &StreamPathRequalification::default(),
    );
    let predecessor_observation = observation
        .path_by_instance(predecessor)
        .expect("predecessor remains in attachment topology");
    assert!(predecessor_observation.shared_snapshot.is_none());
    assert!(!predecessor_observation.output.can_enqueue_stream_lane);
    assert!(matches!(
        choose_observed_ordinary_data_path(
            &observation,
            TrafficClass::Latency,
            4096,
            0,
            &[],
            None,
        ),
        ObservedOrdinaryPathChoice::Selected(instance) if instance == alternate
    ));
}

#[tokio::test]
async fn exact_current_unmeasured_attachment_keeps_startup_admission() {
    let context = client_test_context_with_paths(&["tcp://127.0.0.1:10260"]);
    let stream_id = StreamId(173);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, commands), 8);
    let current = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(current);
    let frame = data_frame(stream_id, 0, 4096);

    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Latency,
        4096,
        false,
        &StreamPathRequalification::default(),
    );
    let current_observation = observation
        .path_by_instance(current)
        .expect("exact current attachment observation");
    assert!(current_observation.shared_snapshot.is_some());
    assert!(current_observation.output.can_enqueue_stream_lane);
    assert!(!current_observation.has_bulk_model_evidence);
    assert!(matches!(
        choose_observed_ordinary_data_path(
            &observation,
            TrafficClass::Latency,
            4096,
            0,
            &[],
            None,
        ),
        ObservedOrdinaryPathChoice::Selected(instance) if instance == current
    ));
}

#[tokio::test]
async fn sole_authoritative_gap_owner_keeps_its_proven_product_evidence() {
    let context = client_test_context_with_paths(&["quic://127.0.0.1:10266?initial-srtt-s=0.02"]);
    let stream_id = StreamId(177);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, commands),
        8,
    );
    let owner = remotes.paths[0].instance();
    seed_client_bulk_evidence_for_test(&context, owner);
    let qualified_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20))
        .expect("qualified bulk sample");
    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        context.mark_relay_path_rate_sample_for_test(owner.key, qualified_sample);
    }

    // This exact owner has more flight than the unproven startup allowance,
    // but remains inside its measured Product service window. A receiver-
    // proven gap revokes only its native-only exemption; it must not erase the
    // capacity evidence needed by ordinary Product admission.
    let prior_bytes = 1024 * 1024;
    let prior = data_frame(stream_id, 0, prior_bytes);
    let next = data_frame(stream_id, prior_bytes as u64, 4096);
    context.record_relay_path_send(owner, prior_bytes);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .path_states
        .get_mut(owner)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(
            qualified_sample.rate_bps(),
            RELIABLE_INITIAL_WINDOW_PACKETS as u32,
        ));
    controller.record_original_frame_for_test(owner, &prior);

    let plan = controller
        .plan_relay_path_send_at_frontier(
            &context,
            &mut remotes,
            &next,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &[],
            ReliableDataAckFrontierState::Live,
        )
        .expect("measured sole owner remains inside ordinary Product admission");
    assert_eq!(plan.target().1, owner);
}

fn fill_exact_original_product_debt(
    controller: &mut RequestMultipathController,
    instance: RelayPathInstance,
    stream_id: StreamId,
    bytes: usize,
) {
    let end = fill_exact_original_product_debt_at(controller, instance, stream_id, 0, bytes);
    assert_eq!(end, bytes as u64);
}

fn fill_exact_original_product_debt_at(
    controller: &mut RequestMultipathController,
    instance: RelayPathInstance,
    stream_id: StreamId,
    mut offset: u64,
    bytes: usize,
) -> u64 {
    let end = offset.saturating_add(bytes as u64);
    while offset < end {
        let payload_bytes = usize::try_from((end - offset).min(64 * 1024)).unwrap();
        controller.record_original_frame_for_test(
            instance,
            &data_frame(stream_id, offset, payload_bytes),
        );
        offset += payload_bytes as u64;
    }
    offset
}

fn original_data_apply_plan(
    remotes: &ReliableRelayRemoteSet,
    target: RelayPathInstance,
) -> RequestMultipathPlan {
    RequestMultipathPlan {
        target: RequestMultipathTarget {
            membership_generation: remotes.membership_generation(),
            instance: target,
        },
        product_mutation: RequestProductSendMutation::Data,
        product_limit_bytes: None,
        selected_payload_bytes: None,
        guard1_ramp_limited: false,
        request_load_expectation: None,
        request_proof_expectation: None,
        native_authority_stamp: None,
        path_eligibility_expectation: SmallVec::new(),
    }
}

fn bounded_product_test_context(paths: &[&str]) -> ClientPathContext {
    let product_window = 1024 * 1024;
    let limits = ResourceLimits {
        max_stream_window_bytes: product_window as u64,
        max_repair_bytes: product_window,
        max_reorder_bytes: product_window,
        max_path_flight_bytes: product_window,
        ..ResourceLimits::default()
    };
    ClientPathContext::new(
        paths
            .iter()
            .map(|path| path.parse::<PathSpec>().expect("path"))
            .collect(),
        security(),
        limits,
    )
    .expect("bounded Product context")
}

fn bounded_mixed_remote_set(
    stream_id: StreamId,
) -> (
    ClientPathContext,
    ReliableRelayRemoteSet,
    ReliableRelayRemoteInput,
    RelayPathInstance,
    RelayPathInstance,
    crate::runtime::path::commands::ReliablePathCommandSender,
    crate::runtime::path::commands::ReliablePathCommandReceivers,
    crate::runtime::path::commands::ReliablePathCommandReceivers,
) {
    let context = bounded_product_test_context(&[
        "tcp://127.0.0.1:10370?initial-srtt-s=0.02",
        "quic://127.0.0.1:10371?initial-srtt-s=0.02",
    ]);
    let (tcp_commands, tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands.clone(),
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    context.install_relay_path_instance_for_test(tcp);
    context.install_relay_path_instance_for_test(udp);
    (
        context,
        remotes,
        _remote_input,
        tcp,
        udp,
        udp_commands,
        tcp_receivers,
        udp_receivers,
    )
}

#[tokio::test]
async fn spilled_request_batch_keeps_storage_and_completes_outputs_after_unlock() {
    let context = client_test_context_with_paths(&["tcp://127.0.0.1:10372?max-tcp-carriers=6"]);
    let stream_id = StreamId(381);
    let (commands, rx) = reliable_path_command_channels(8);
    let (mut remotes, _input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, commands), 8);
    let mut receivers = vec![rx];
    for index in 1..6 {
        let (commands, rx) = reliable_path_command_channels(8);
        remotes.attach_candidate(opened_test_relay_stream(stream_id, index, commands));
        receivers.push(rx);
    }
    for rx in &mut receivers {
        consume_client_path_proof_for_test(rx);
    }
    for path in &remotes.paths {
        let mut current = path.instance();
        if path.key().index == 1 {
            current.path_instance_id = next_carrier_path_instance_id();
        }
        context.install_relay_path_instance_for_test(current);
    }
    let generation = remotes.membership_generation();
    let inputs = RequestRelayNativeCapture::new(generation, &remotes.paths).resolve();
    let batch = observe_request_relay_path_evidence_from_native_inputs(
        &context,
        generation,
        &remotes.paths,
        RequestPathEvidenceScope::Attached,
        &inputs,
    )
    .expect("exact attachment order");
    assert_eq!(batch.paths.len(), 6);
    assert!(batch.paths.spilled());
    let storage = batch.paths.as_ptr();
    for row in &batch.paths {
        assert!(!row.output.can_enqueue_frame && !row.output.can_enqueue_stream_lane);
        assert!(row.output.carrier_pending_bytes.is_none());
    }
    let frame = data_frame(stream_id, 0, 4096);
    let observed = project_request_relay_scheduling_observation(
        &context,
        stream_id,
        generation,
        &remotes.paths,
        Some(&frame),
        TrafficClass::Latency,
        batch,
        |instance| {
            assert!(context.health().try_lock().is_ok());
            instance.key.index != 2
        },
    );
    assert_eq!(observed.paths.as_ptr(), storage);
    for (row, path) in observed.paths.iter().zip(&remotes.paths) {
        assert_eq!(row.instance, path.instance());
        assert_eq!(row.shared_snapshot.is_some(), path.key().index != 1);
        let allowed = !matches!(path.key().index, 1 | 2);
        assert_eq!(row.output.can_enqueue_frame, allowed);
        assert_eq!(row.output.can_enqueue_stream_lane, allowed);
        assert_eq!(row.output.carrier_pending_bytes, Some(0));
    }
}

#[tokio::test]
async fn detached_request_native_receipt_preserves_unchanged_observation() {
    let stream_id = StreamId(382);
    let (context, remotes, _remote_input, tcp, udp, _commands, mut tcp_rx, mut udp_rx) =
        bounded_mixed_remote_set(stream_id);
    consume_client_path_proof_for_test(&mut tcp_rx);
    consume_client_path_proof_for_test(&mut udp_rx);
    for instance in [tcp, udp] {
        mark_client_path_proof_fresh_for_test(
            &context,
            &remotes,
            instance,
            Duration::from_millis(20),
        );
    }
    let udp_path = remotes
        .paths
        .iter()
        .find(|path| path.instance() == udp)
        .expect("exact QUIC attachment");
    let ReliablePathStreamOutput::Fixed(output) = &udp_path.stream.output else {
        panic!("QUIC fixture retains a fixed Native output");
    };
    let native = output
        .commands()
        .native_rate_authority()
        .expect("exact QUIC Native owner");
    native
        .publish_observation_for_test(1, 1, Some(100_000_000))
        .expect("existing Native test producer publishes capacity");
    let native_shape = native
        .refresh_scheduling_shape_for_test(
            CarrierRateAuthorityScope::new(
                udp.path_instance_id,
                PathMetricDirection::ClientToServer,
            ),
            1,
            1,
            Some(100_000_000),
            Duration::from_millis(20),
            Duration::from_millis(4),
            512 * 1024,
            0,
            1400,
            Some(100_000_000),
            false,
        )
        .expect("coherent Native source for detached resolution");
    let frame = data_frame(stream_id, 0, 4096);
    let requalification = StreamPathRequalification::default();
    let capture = RequestRelayNativeCapture::new(remotes.membership_generation(), &remotes.paths);
    let detached = observe_request_relay_scheduling_from_native_inputs(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Throughput,
        4096,
        true,
        &requalification,
        capture.resolve(),
    )
    .expect("unchanged detached receipt remains valid");
    let immediate = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Throughput,
        4096,
        true,
        &requalification,
    );
    assert_eq!(
        detached.membership_generation,
        immediate.membership_generation
    );
    assert_eq!(detached.paths.len(), immediate.paths.len());
    assert_eq!(
        detached
            .path_by_instance(udp)
            .unwrap()
            .native_authority_stamp,
        Some(native_shape.stamp()),
    );
    for (detached, immediate) in detached.paths.iter().zip(&immediate.paths) {
        // Observation wall time and derived ages are intentionally not equality fields.
        let identity = |path: &RequestRelayPathObservation| {
            (
                path.instance,
                path.fresh_proof,
                path.native_authority_stamp,
                path.native_authority_unavailable,
                path.output.can_enqueue_frame,
                path.output.can_enqueue_stream_lane,
                path.output.carrier_pending_bytes,
                path.output.load_owned,
                path.config_ordinal,
                path.member_ordinal,
            )
        };
        assert_eq!(identity(detached), identity(immediate));
        let authority = |path: &RequestRelayPathObservation| {
            path.shared_snapshot.map(|snapshot| {
                (
                    snapshot.delivery_rate_bps,
                    snapshot.carrier_inflight_limit_bytes,
                    snapshot.data_level_limit_bytes,
                    snapshot.data_level_bytes_in_flight,
                    snapshot.data_level_queue_bytes,
                )
            })
        };
        assert_eq!(authority(detached), authority(immediate));
    }
    assert_eq!(
        choose_observed_ordinary_data_path(&detached, TrafficClass::Throughput, 4096, 0, &[], None),
        choose_observed_ordinary_data_path(
            &immediate,
            TrafficClass::Throughput,
            4096,
            0,
            &[],
            None
        ),
    );
}

#[tokio::test]
async fn detached_request_native_receipt_rejects_changed_attachment_projection() {
    for change in ["replacement", "order", "proof"] {
        let stream_id = StreamId(383);
        let (context, mut remotes, _remote_input, tcp, _udp, _commands, mut tcp_rx, mut udp_rx) =
            bounded_mixed_remote_set(stream_id);
        consume_client_path_proof_for_test(&mut tcp_rx);
        consume_client_path_proof_for_test(&mut udp_rx);
        let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
        let frame = send_stream
            .send_data(Bytes::from_static(b"retained"))
            .expect("real cached Product source");
        let mut controller = RequestMultipathController::new(stream_id);
        controller.record_original_frame_for_test(tcp, &frame);
        let generation = remotes.membership_generation();
        let capture = RequestRelayNativeCapture::new(generation, &remotes.paths);
        let before = (
            send_stream.next_offset(),
            send_stream.reinjection_bytes(),
            controller
                .request
                .flights
                .total_original_data_in_flight_bytes(),
        );
        let mut replacement_receiver = None;
        match change {
            "replacement" => {
                drop(
                    remotes
                        .remove_path_instance(tcp)
                        .expect("withdraw exact old attachment"),
                );
                let (commands, receivers) = reliable_path_command_channels(8);
                replacement_receiver = Some(receivers);
                remotes.attach_candidate(opened_test_relay_stream(
                    stream_id,
                    tcp.key.index,
                    commands,
                ));
                let successor = remotes
                    .path_instance_for_key(tcp.key)
                    .expect("same-key successor");
                context.install_relay_path_instance_for_test(successor);
                assert_ne!(successor, tcp);
                assert_ne!(remotes.membership_generation(), generation);
            }
            "order" => {
                // Isolate the positional projection guard; not a claimed deployed reordering race.
                remotes.paths.swap(0, 1);
                assert_eq!(remotes.membership_generation(), generation);
            }
            "proof" => {
                let old_proof = request_path_proof(&remotes.paths[0]);
                context.set_tcp_endpoint_control(
                    tcp.key.index,
                    ClientTcpEndpointControlState::Suspect,
                );
                remotes.retry_pending_path_proofs(&context);
                assert_ne!(request_path_proof(&remotes.paths[0]), old_proof);
                assert_eq!(remotes.membership_generation(), generation);
                consume_client_path_proof_for_test(&mut tcp_rx);
            }
            _ => unreachable!(),
        }
        assert!(
            observe_request_relay_scheduling_from_native_inputs(
                &context,
                stream_id,
                remotes.membership_generation(),
                &remotes.paths,
                Some(&frame),
                TrafficClass::Throughput,
                8,
                true,
                &controller.request.requalification,
                capture.resolve(),
            )
            .is_none(),
            "{change} must reject a detached receipt before pairing it with current attachments",
        );
        assert_eq!(
            (
                send_stream.next_offset(),
                send_stream.reinjection_bytes(),
                controller
                    .request
                    .flights
                    .total_original_data_in_flight_bytes(),
            ),
            before,
            "receipt rejection does not commit or release Product ownership",
        );
        assert_eq!(
            controller
                .request
                .flights
                .original_data_in_flight_bytes(tcp),
            8,
            "even attachment replacement leaves exact retained debt with its original owner",
        );
        drop(replacement_receiver);
    }
}

#[tokio::test]
async fn request_product_acquisition_does_not_preempt_ordinary_completion_order() {
    let stream_id = StreamId(377);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10375?initial-srtt-s=0.02&initial-rate-mbps=100",
        "tcp://127.0.0.1:10376?initial-srtt-s=0.5&initial-rate-mbps=1",
        "tcp://127.0.0.1:10377?initial-srtt-s=0.005&initial-rate-mbps=1000",
    ]);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();

    let (attachment_first_commands, mut attachment_first_receivers) =
        reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        1,
        attachment_first_commands.clone(),
    ));
    let attachment_first = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("first additional attachment")
        .instance();

    let (attachment_second_commands, mut attachment_second_receivers) =
        reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        2,
        attachment_second_commands,
    ));
    let attachment_second = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 2)
        .expect("second additional attachment")
        .instance();

    for receivers in [
        &mut owner_receivers,
        &mut attachment_first_receivers,
        &mut attachment_second_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, attachment_first, attachment_second] {
        context.install_relay_path_instance_for_test(instance);
    }

    let mut controller = RequestMultipathController::new(stream_id);
    for instance in [owner, attachment_first, attachment_second] {
        controller.request.path_states.get_mut(instance);
    }
    controller.record_original_frame_for_test(owner, &data_frame(stream_id, 0, 4096));
    let pending = data_frame(stream_id, 4096, 4096);
    assert!(attachment_first_commands.can_enqueue_frame_now(&pending, TrafficClass::Throughput));

    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&pending),
        TrafficClass::Throughput,
        4096,
        true,
        &controller.request.requalification,
    );
    let ordinary = choose_ordinary_bulk_relay_path_avoiding(BulkRelayFrameRequest {
        staged_backlog_bytes: None,
        observation: &observation,
        lane: TrafficClass::Throughput,
        frame: &pending,
        cursor: 0,
        avoid_instances: &[],
        path_flights: Some(&controller.request.flights),
        request_state: Some(RequestSchedulingState {
            operation: controller.request.ack_clock_operation,
            path_states: &controller.request.path_states,
            flights: Some(&controller.request.flights),
        }),
        frontier_state: ReliableDataAckFrontierState::Live,
    });
    let BulkRelayPathChoice::Selected(ordinary_target) = ordinary else {
        panic!("ordinary completion policy must select a live Product output: {ordinary:?}");
    };
    assert_ne!(
        ordinary_target, attachment_first,
        "the fixture must make attachment order disagree with ordinary completion order",
    );

    let planned = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &pending,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("ordinary Product placement remains schedulable");
    assert_eq!(
        planned.target().1,
        ordinary_target,
        "qualification may bound Product eligibility, but cannot preempt ordinary rank plus owner hysteresis",
    );
}

#[tokio::test]
async fn request_ack_clock_annotation_cannot_retarget_the_ordinary_product_choice() {
    let stream_id = StreamId(379);
    let context = client_test_context_with_paths(&[
        "quic://127.0.0.1:10381?initial-srtt-s=0.02&initial-rate-mbps=100",
        "tcp://127.0.0.1:10382?initial-srtt-s=0.08&initial-rate-mbps=100",
        "tcp://127.0.0.1:10383?initial-srtt-s=0.005&initial-rate-mbps=1000",
    ]);
    let (reference_commands, mut reference_receivers) = reliable_path_command_channels(1);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(
            stream_id,
            UnderlayProtocol::Udp,
            0,
            reference_commands.clone(),
        ),
        8,
    );
    let reference = remotes.paths[0].instance();

    let (cursor_first_commands, mut cursor_first_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Tcp,
        0,
        cursor_first_commands,
    ));
    let cursor_first = remotes
        .paths
        .iter()
        .find(|path| {
            path.key()
                == RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: 0,
                }
        })
        .expect("cursor-first TCP candidate")
        .instance();

    let (ordinary_commands, mut ordinary_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Tcp,
        1,
        ordinary_commands,
    ));
    let ordinary_target = remotes
        .paths
        .iter()
        .find(|path| {
            path.key()
                == RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: 1,
                }
        })
        .expect("fast ordinary TCP candidate")
        .instance();

    for receivers in [
        &mut reference_receivers,
        &mut cursor_first_receivers,
        &mut ordinary_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [reference, cursor_first, ordinary_target] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    remotes.retry_pending_path_proofs(&context);
    for receivers in [
        &mut reference_receivers,
        &mut cursor_first_receivers,
        &mut ordinary_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for candidate in [cursor_first, ordinary_target] {
        mark_client_path_proof_fresh_for_test(
            &context,
            &remotes,
            candidate,
            Duration::from_millis(20),
        );
    }

    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .path_states
        .get_mut(reference)
        .mark_product_path_use_proven();
    for candidate in [cursor_first, ordinary_target] {
        let state = controller.request.path_states.get_mut(candidate);
        state.mark_capacity_admitted();
        state.mark_ack_clock_first_window();
    }
    controller.record_original_frame_for_test(reference, &data_frame(stream_id, 0, 4096));
    let pending = data_frame(stream_id, 4096, 4096);

    // The reference still defines the lower Product frontier, but cannot own
    // the next native reservation. Both TCP candidates remain valid receipt
    // measurements, so the legacy acquisition ordering would choose the first
    // cursor candidate even though ordinary completion order prefers the fast
    // second candidate.
    reference_commands
        .try_enqueue_admitted_frame(
            data_frame(StreamId(1379), 0, 4096),
            TrafficClass::Throughput,
        )
        .expect("fill only the reference writer");
    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&pending),
        TrafficClass::Throughput,
        4096,
        true,
        &controller.request.requalification,
    );
    let request_state = RequestSchedulingState {
        operation: controller.request.ack_clock_operation,
        path_states: &controller.request.path_states,
        flights: Some(&controller.request.flights),
    };
    let reference_observation = observation
        .path_by_instance(reference)
        .expect("reference observation");
    assert!(reference_observation.has_bulk_model_evidence);
    assert!(!observation.latency_pressure);
    for candidate in [cursor_first, ordinary_target] {
        let candidate_observation = observation
            .path_by_instance(candidate)
            .expect("candidate observation");
        assert!(candidate_observation.has_bulk_model_evidence);
        assert!(candidate_observation.native_rate_proof_expires_at.is_none());
        assert!(candidate_observation.fresh_proof.is_some());
        assert!(candidate_observation.output.can_enqueue_frame);
        let state = controller
            .request
            .path_states
            .get(candidate)
            .expect("candidate state");
        assert!(state.capacity_admitted());
        assert!(state.ack_clock_first_window());
        assert!(!state.ack_clock_proven());
    }
    let old_arbitration = choose_request_ack_clock_measurement_with_rates(
        &observation,
        TrafficClass::Throughput,
        4096,
        4096,
        0,
        Some(reference.key),
        Some(&controller.request.flights),
        Some(request_state),
    );
    assert!(
        matches!(
            old_arbitration,
            Some(BulkRelayPathChoice::SelectedAckClockMeasurement { candidate, .. })
                if candidate == cursor_first
        ),
        "legacy arbitration fixture selected {old_arbitration:?}"
    );
    assert_eq!(
        choose_ordinary_bulk_relay_path_avoiding(BulkRelayFrameRequest {
            staged_backlog_bytes: None,
            observation: &observation,
            lane: TrafficClass::Throughput,
            frame: &pending,
            cursor: 0,
            avoid_instances: &[],
            path_flights: Some(&controller.request.flights),
            request_state: Some(request_state),
            frontier_state: ReliableDataAckFrontierState::Live,
        }),
        BulkRelayPathChoice::Selected(ordinary_target),
    );

    let planned = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &pending,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("ordinary target can carry its own receipt annotation");
    assert_eq!(planned.target().1, ordinary_target);
    assert!(matches!(
        planned.product_mutation,
        RequestProductSendMutation::OriginalData { candidate, .. }
            if candidate == ordinary_target
    ));
}

#[tokio::test]
async fn request_ordinary_writer_failure_replans_around_a_and_commits_same_tier_b() {
    let stream_id = StreamId(378);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10378?initial-srtt-s=0.02",
        "tcp://127.0.0.1:10379?initial-srtt-s=0.02",
        "tcp://127.0.0.1:10380?initial-srtt-s=0.02",
    ]);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(1);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, owner_commands.clone()),
        8,
    );
    let owner = remotes.paths[0].instance();

    let (a_commands, mut a_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, a_commands.clone()));
    let a = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("same-tier candidate A")
        .instance();

    let (b_commands, mut b_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, b_commands.clone()));
    let b = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 2)
        .expect("same-tier candidate B")
        .instance();

    for receivers in [&mut owner_receivers, &mut a_receivers, &mut b_receivers] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, a, b] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }

    // Keep the established owner structurally Regular but transiently unable
    // to accept this quantum. Ordinary ranking must therefore choose between
    // the two independently writable additional outputs.
    owner_commands
        .try_enqueue_admitted_frame(
            data_frame(StreamId(1377), 0, 4096),
            TrafficClass::Throughput,
        )
        .expect("concurrent carrier work fills the owner's one-slot writer");

    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(owner, &data_frame(stream_id, 0, 4096));
    let pending = data_frame(stream_id, 4096, 4096);

    let plan_a = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &pending,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("ordinary ranking selects the first legal additional output");
    assert_eq!(plan_a.target().1, a);

    // Another producer fills A's shared carrier writer after observation. The
    // real reservation now fails. The retry records only exact A as locally
    // rejected and runs ordinary ranking again; it owns no persistent
    // acquisition turn and cannot change the remaining candidates' order.
    a_commands
        .try_enqueue_admitted_frame(
            data_frame(StreamId(1378), 0, 4096),
            TrafficClass::Throughput,
        )
        .expect("concurrent carrier work fills A's one-slot writer");
    assert!(!a_commands.can_enqueue_frame_now(&pending, TrafficClass::Throughput));
    assert!(matches!(
        a_commands.try_reserve_admitted_frame(pending.clone(), TrafficClass::Throughput),
        Err(crate::runtime::RuntimeError::SenderServiceBlocked)
    ));
    let mut rejected = SmallVec::<[RelayPathInstance; 8]>::new();
    assert!(plan_a.reject_failed_bulk_original_target(TrafficClass::Throughput, &mut rejected,));
    assert_eq!(rejected.as_slice(), &[a]);

    let plan_b = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &pending,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &rejected,
        )
        .expect("ordinary ranking remains work-conserving after exact A fails");
    assert_eq!(plan_b.target().1, b);
    let command_b = b_commands
        .try_reserve_admitted_frame(pending.clone(), TrafficClass::Throughput)
        .expect("independent B writer remains available");
    let load_claim = plan_b
        .load_expectation()
        .map(|(key, active, latency_sensitive)| {
            assert_eq!(key, b.key);
            context
                .try_reserve_relay_path_load_if_unchanged(
                    b,
                    TrafficClass::Throughput,
                    active,
                    latency_sensitive,
                )
                .expect("B's observed load authority remains current")
        });
    let authority = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan_b,
            &pending,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            load_claim.is_some(),
        )
        .expect("exact B Product authority is still current");
    assert!(authority.has_headroom());

    controller
        .record_emitted_frame(
            &context,
            b,
            &pending,
            RelaySendCause::StreamData,
            None,
            None,
        )
        .expect("B receipt and flight commit before carrier publication");
    let b_position = remotes
        .paths
        .iter()
        .position(|path| path.instance() == b)
        .expect("B remains attached");
    if let Some(claim) = load_claim {
        remotes.paths[b_position].load_lease = Some(claim);
    }
    controller.commit_enqueued_request_product_send(
        &context,
        &pending,
        &plan_b,
        b_position,
        remotes.paths.len(),
    );
    command_b.commit();

    assert_eq!(
        controller.request.flights.original_data_in_flight_bytes(a),
        0
    );
    assert_eq!(
        controller.request.flights.original_data_in_flight_bytes(b),
        4096,
        "only B owns the committed pending Product range",
    );
    let published = loop {
        match try_recv_reliable_path_command(&mut b_receivers) {
            Some(ReliablePathCommand::SendFrame(Frame::PathProofData { .. })) => continue,
            command => break command,
        }
    };
    match published {
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: emitted_stream,
            offset: 4096,
            payload,
        })) => {
            assert_eq!(emitted_stream, stream_id);
            assert_eq!(payload.len(), 4096);
        }
        Some(ReliablePathCommand::SendFrame(frame)) => {
            panic!("B published a non-Product frame: {frame:?}")
        }
        Some(_) => panic!("B published a non-frame command"),
        None => panic!("B did not publish its committed Product frame"),
    }
}

#[tokio::test]
async fn request_native_authority_change_after_reservation_cannot_publish_product() {
    let stream_id = StreamId(379);
    let context = client_test_context_with_paths(&["quic://127.0.0.1:10381?initial-srtt-s=0.02"]);
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let (opened, native) = opened_test_relay_stream_with_native_source(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        commands.clone(),
        crate::transport::RateHint::BitsPerSecond(25_000_000),
        7,
        Some(100_000_000),
    );
    let native = native.expect("initial exact QUIC authority");
    let instance = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        path_instance_id: opened.path_instance_id(),
        attachment_id: 0,
    };
    let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
        instance.path_instance_id,
        crate::protocol::PathMetricDirection::ClientToServer,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 8);
    let target = remotes.paths[0].instance();
    assert_eq!(target.path_instance_id, instance.path_instance_id);
    consume_client_path_proof_for_test(&mut receivers);
    seed_client_bulk_evidence_for_test(&context, target);

    let frame = data_frame(stream_id, 0, 4096);
    let mut sender = crate::runtime::sender::request::RequestSenderService::new(stream_id);
    let native_after_reserve = native.clone();
    sender.set_after_frame_reservation_for_test(move || {
        native_after_reserve
            .advance_transport_activation_for_test(2)
            .expect("transport switches activation after reservation");
        native_after_reserve
            .publish_observation_for_test(2, 8, Some(100_000_000))
            .expect("same-rate successor advances the central authority stamp");
        let _ = native_after_reserve
            .refresh_scheduling_shape_for_test(
                scope,
                2,
                8,
                Some(100_000_000),
                Duration::from_millis(20),
                Duration::from_millis(4),
                512 * 1024,
                0,
                1400,
                Some(100_000_000),
                false,
            )
            .expect("successor shape is ready for the immediate replan");
    });

    let outcome = sender
        .send_frame(
            &context,
            &mut remotes,
            frame.clone(),
            RelaySendCause::StreamData,
            Some(TrafficClass::Throughput),
        )
        .expect("stale Native authority replans the same live path");
    assert_eq!(outcome.path_key, target.key);

    assert_eq!(
        sender
            .multipath
            .request
            .flights
            .original_data_in_flight_bytes(target),
        4096,
        "only the successor-authorized apply publishes Product ownership",
    );
    let mut published_data = 0;
    while let Some(published) = try_recv_reliable_path_command(&mut receivers) {
        match published {
            ReliablePathCommand::SendFrame(Frame::PathProofData { .. }) => {}
            ReliablePathCommand::SendFrame(Frame::StreamData {
                stream_id: emitted_stream,
                offset: 0,
                payload,
            }) => {
                assert_eq!(emitted_stream, stream_id);
                assert_eq!(payload.len(), 4096);
                published_data += 1;
            }
            ReliablePathCommand::SendFrame(frame) => {
                panic!("request apply published an unexpected frame: {frame:?}")
            }
            _ => panic!("request apply published a non-frame command"),
        }
    }
    assert_eq!(
        published_data, 1,
        "the stale attempt must not publish a duplicate carrier command",
    );
}

#[tokio::test]
async fn request_reinjection_commit_uses_same_stamp_current_native_recovery_clock() {
    let stream_id = StreamId(381);
    let context = client_test_context_with_paths(&[
        "quic://127.0.0.1:10386?initial-srtt-s=0.02&initial-rate-mbps=100",
    ]);
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let (opened, native) = opened_test_relay_stream_with_native_source(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        commands,
        crate::transport::RateHint::BitsPerSecond(100_000_000),
        7,
        Some(100_000_000),
    );
    let native = native.expect("exact QUIC authority");
    let instance = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        path_instance_id: opened.path_instance_id(),
        attachment_id: 0,
    };
    let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
        instance.path_instance_id,
        crate::protocol::PathMetricDirection::ClientToServer,
    );
    let initial_shape = native
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            7,
            Some(100_000_000),
            Duration::from_millis(20),
            Duration::from_millis(4),
            512 * 1024,
            0,
            1400,
            Some(100_000_000),
            false,
        )
        .expect("initial coherent shape");
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 8);
    let target = remotes.paths[0].instance();
    consume_client_path_proof_for_test(&mut receivers);
    seed_client_bulk_evidence_for_test(&context, target);

    let mut sender = crate::runtime::sender::request::RequestSenderService::new(stream_id);
    let native_after_reserve = native.clone();
    sender.set_after_frame_reservation_for_test(move || {
        let current_shape = native_after_reserve
            .refresh_scheduling_shape_for_test(
                scope,
                1,
                7,
                Some(100_000_000),
                Duration::from_millis(300),
                Duration::from_millis(50),
                64 * 1024,
                60 * 1024,
                1400,
                Some(100_000_000),
                false,
            )
            .expect("same-source current coherent shape");
        assert_eq!(
            current_shape.stamp(),
            initial_shape.stamp(),
            "the race changes only activation-local shape, not Native authority",
        );
    });

    let accepted_before = Instant::now();
    let outcome = sender
        .send_frame(
            &context,
            &mut remotes,
            data_frame(stream_id, 0, 4096),
            RelaySendCause::CompletionTailReinjection(ClientReinjectionOutputIdentity {
                instance: target,
            }),
            Some(TrafficClass::Throughput),
        )
        .expect("same-stamp current Native shape remains publishable");
    let accepted_after = Instant::now();
    let committed_deadline = outcome
        .accepted_copy_deadline
        .expect("reinjection publishes one immutable suppression deadline");
    let current_interval = crate::model::timing::transport_pto_from_ms(300.0, 50.0);
    assert!(
        committed_deadline >= accepted_before + current_interval
            && committed_deadline <= accepted_after + current_interval,
        "accepted reinjection must freeze the current same-stamp Native recovery clock",
    );
}

#[tokio::test]
async fn request_native_activation_shape_gap_falls_through_to_tcp_without_blacklisting() {
    let stream_id = StreamId(380);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10384?initial-srtt-s=0.2&initial-rate-mbps=1",
        "quic://127.0.0.1:10385?initial-srtt-s=0.005&initial-rate-mbps=500",
    ]);

    let (tcp_commands, mut tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(
            stream_id,
            UnderlayProtocol::Tcp,
            0,
            tcp_commands.clone(),
        ),
        8,
    );
    let tcp = remotes.paths[0].instance();

    let (udp_commands, mut udp_receivers) = reliable_path_command_channels(8);
    let (udp_opened, native) = opened_test_relay_stream_with_native_source(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands.clone(),
        crate::transport::RateHint::BitsPerSecond(500_000_000),
        17,
        Some(500_000_000),
    );
    let native = native.expect("initial fast QUIC authority");
    remotes.attach_candidate(udp_opened);
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("QUIC candidate")
        .instance();
    consume_client_path_proof_for_test(&mut tcp_receivers);
    consume_client_path_proof_for_test(&mut udp_receivers);
    context.install_relay_path_instance_for_test(tcp);
    context.install_relay_path_instance_for_test(udp);
    context.mark_tcp_path_open_success(0, Duration::from_millis(200), TrafficClass::Throughput);
    context.mark_udp_path_open_success(0, Duration::from_millis(5));

    let frame = data_frame(stream_id, 0, 4096);
    let mut sender = crate::runtime::sender::request::RequestSenderService::new(stream_id);
    let native_after_reserve = native.clone();
    sender.set_after_frame_reservation_for_test(move || {
        native_after_reserve
            .advance_transport_activation_for_test(2)
            .expect("transport advances before successor shape publication");
        native_after_reserve
            .publish_observation_for_test(2, 18, Some(500_000_000))
            .expect("same-rate successor advances central authority");
        // Deliberately leave the coherent shape unavailable. Request
        // observation must not borrow the predecessor shape from health.
    });

    let outcome = sender
        .send_frame(
            &context,
            &mut remotes,
            frame,
            RelaySendCause::StreamData,
            Some(TrafficClass::Throughput),
        )
        .expect("the healthy TCP peer wins while QUIC shape is unpublished");
    assert_eq!(outcome.path_key, tcp.key);
    assert_eq!(
        sender
            .multipath
            .request
            .flights
            .original_data_in_flight_bytes(udp),
        0,
        "stale QUIC never gains Product ownership",
    );
    assert_eq!(
        sender
            .multipath
            .request
            .flights
            .original_data_in_flight_bytes(tcp),
        4096,
        "fallback is a fresh ordinary decision, not a path failure",
    );
    assert!(
        !matches!(
            try_recv_reliable_path_command(&mut udp_receivers),
            Some(ReliablePathCommand::SendFrame(Frame::StreamData { .. }))
        ),
        "the stale QUIC reservation must remain unpublished",
    );
}

#[tokio::test]
async fn request_apply_shared_stream_window_blocks_before_each_output_product_window() {
    let stream_id = StreamId(370);
    let (
        context,
        remotes,
        _remote_input,
        target,
        sibling,
        target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let windows = reliable_bulk_product_windows(context.mux_limits);
    assert_eq!(
        windows.stream_resource_limit_bytes, windows.per_output_product_limit_bytes,
        "the fixture isolates shared W with two half-full outputs",
    );
    let half = usize::try_from(windows.stream_resource_limit_bytes / 2).unwrap();
    let mut controller = RequestMultipathController::new(stream_id);
    let next_offset =
        fill_exact_original_product_debt_at(&mut controller, target, stream_id, 0, half);
    let next_offset =
        fill_exact_original_product_debt_at(&mut controller, sibling, stream_id, next_offset, half);
    let frame = data_frame(stream_id, next_offset, 4096);
    let plan = original_data_apply_plan(&remotes, target);

    let reservation = target_commands
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("the actual native writer reservation has headroom");
    let authority = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &frame,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("exact target remains structurally eligible");
    assert_eq!(
        authority.position,
        BulkCandidatePosition::ContiguousFrontier
    );
    assert_eq!(
        authority.stream_outstanding_bytes,
        authority.stream_limit_bytes,
    );
    assert!(authority.output_outstanding_bytes < authority.output.assignment_limit_bytes);
    assert!(
        !authority.has_headroom(),
        "O_stream == W must fail even after the native reservation while O_i < P",
    );
    drop(reservation);
}

#[tokio::test]
async fn request_apply_additional_output_uses_e_until_exact_qualification() {
    let stream_id = StreamId(371);
    let (
        context,
        remotes,
        _remote_input,
        owner,
        target,
        _target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let mut controller = RequestMultipathController::new(stream_id);
    let owner_bytes = 4096;
    let target_entry =
        fill_exact_original_product_debt_at(&mut controller, owner, stream_id, 0, owner_bytes);
    let plan = original_data_apply_plan(&remotes, target);
    let preview = data_frame(stream_id, target_entry, 4096);
    let initial = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &preview,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("unqualified additional output has bounded acquisition authority");
    assert_eq!(initial.position, BulkCandidatePosition::AdditionalPath);
    assert!(initial.output.exploration_limit_bytes < initial.output.product_limit_bytes);
    assert_eq!(
        initial.output.assignment_limit_bytes,
        initial.output.exploration_limit_bytes,
    );

    let exploration = usize::try_from(initial.output.exploration_limit_bytes).unwrap();
    let next_offset = fill_exact_original_product_debt_at(
        &mut controller,
        target,
        stream_id,
        target_entry,
        exploration,
    );
    let next = data_frame(stream_id, next_offset, 4096);
    let exhausted = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &next,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("additional target remains structurally eligible");
    assert!(!exhausted.has_headroom(), "O_i == E must fail closed");

    seed_client_bulk_evidence_for_test(&context, target);
    let sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20))
        .expect("qualified Product sample");
    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        context.mark_relay_path_rate_sample_for_test(target.key, sample);
    }
    let qualification_floor = reliable_path_startup_sample_limit_bytes(context.mux_limits);
    assert!(qualification_floor < exploration as u64);
    let qualification = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: target_entry,
            end: target_entry + qualification_floor,
        }],
        Instant::now(),
    );
    assert_eq!(qualification.as_slice(), &[target]);
    let target_state = controller.request.path_states.get_mut(target);
    assert!(target_state.product_assignment_qualified());
    target_state.mark_capacity_admitted();
    target_state.set_product_rate_epoch(RequestProductRateEpoch::for_test(
        sample.rate_bps(),
        RELIABLE_INITIAL_WINDOW_PACKETS as u32,
    ));
    let qualified = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &next,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("qualified additional target remains eligible");
    assert_eq!(qualified.position, BulkCandidatePosition::AdditionalPath);
    assert_eq!(
        qualified.output.assignment_limit_bytes,
        qualified.output.product_limit_bytes,
    );
    assert!(
        qualified.has_headroom(),
        "exact qualification expands E to P"
    );
}

#[tokio::test]
async fn request_apply_one_ack_and_sibling_product_evidence_do_not_qualify_additional_output() {
    let stream_id = StreamId(372);
    let (
        context,
        remotes,
        _remote_input,
        owner,
        target,
        _target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let mut controller = RequestMultipathController::new(stream_id);
    let owner_end = fill_exact_original_product_debt_at(&mut controller, owner, stream_id, 0, 4096);
    let plan = original_data_apply_plan(&remotes, target);
    let preview = data_frame(stream_id, owner_end, 4096);
    let exploration = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &preview,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("bounded additional authority")
        .output
        .exploration_limit_bytes;
    let next_offset = fill_exact_original_product_debt_at(
        &mut controller,
        target,
        stream_id,
        owner_end,
        usize::try_from(exploration).unwrap(),
    );
    let one_ack = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: owner_end,
            end: owner_end + 1,
        }],
        Instant::now(),
    );
    assert_eq!(one_ack.as_slice(), &[target]);
    let target_state = controller
        .request
        .path_states
        .get(target)
        .expect("tagged target state");
    assert!(target_state.product_path_use_proven());
    assert!(!target_state.product_assignment_qualified());
    let sibling_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20))
        .expect("sibling Product sample");
    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        context.mark_relay_path_rate_sample_for_test(target.key, sibling_sample);
    }
    assert!(
        context.relay_path_instance_has_bulk_model_evidence(target),
        "the shared carrier record contains mature sibling Product evidence",
    );

    let next = data_frame(stream_id, next_offset, 4096);
    let authority = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &next,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("additional target remains eligible");
    assert_eq!(authority.position, BulkCandidatePosition::AdditionalPath);
    assert_eq!(authority.output.assignment_limit_bytes, exploration);
    assert!(
        !authority.has_headroom(),
        "one ACK bit and another stream's shared Product epoch cannot expand E to P",
    );
}

#[tokio::test]
async fn request_apply_recomputes_target_after_unrelated_sibling_retirement() {
    let stream_id = StreamId(373);
    let (
        context,
        mut remotes,
        _remote_input,
        sibling,
        target,
        target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let controller = RequestMultipathController::new(stream_id);
    let frame = data_frame(stream_id, 0, 4096);
    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Throughput,
        4096,
        true,
        &controller.request.requalification,
    );
    let plan = original_data_apply_plan(&remotes, target)
        .with_eligibility_expectation(
            &observation,
            TrafficClass::Throughput,
            Some(RequestSchedulingState {
                operation: controller.request.ack_clock_operation,
                path_states: &controller.request.path_states,
                flights: Some(&controller.request.flights),
            }),
        )
        .expect("both initial outputs are regular");
    let reservation = target_commands
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("target writer reservation succeeds before sibling retirement");

    assert_eq!(sibling.key.underlay, UnderlayProtocol::Tcp);
    context.set_tcp_endpoint_control(sibling.key.index, ClientTcpEndpointControlState::Failed);
    assert!(
        !plan.target_retains_exact_eligibility(&context, TrafficClass::Throughput),
        "the former whole-vector fence rejects unrelated retirement",
    );
    let prior_generation = plan.target().0;
    drop(
        remotes
            .remove_path_instance(sibling)
            .expect("retire only the unrelated sibling attachment"),
    );
    assert_ne!(remotes.membership_generation(), prior_generation);
    assert!(
        plan.target_position_for_apply(&remotes, TrafficClass::Throughput)
            .is_some(),
        "bulk apply follows exact target identity across unrelated membership retirement",
    );
    let authority = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &frame,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("fresh structural recheck retains the exact healthy target");
    assert_eq!(authority.position, BulkCandidatePosition::FirstPath);
    assert!(authority.has_headroom());
    drop(reservation);
}

#[tokio::test]
async fn request_bulk_apply_rejects_backup_displaced_by_fresh_regular_sibling() {
    let stream_id = StreamId(376);
    let (
        context,
        remotes,
        _remote_input,
        sibling,
        target,
        target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    for instance in [sibling, target] {
        assert!(context.update_relay_path_usage_for_test(instance, 1, PathUsage::Backup));
    }
    let controller = RequestMultipathController::new(stream_id);
    let frame = data_frame(stream_id, 0, 4096);
    let plan = original_data_apply_plan(&remotes, target);
    let reservation = target_commands
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("backup target writer reservation succeeds");

    assert!(context.update_relay_path_usage_for_test(sibling, 2, PathUsage::Available));
    assert!(
        controller
            .bulk_original_data_apply_authority(
                &context,
                &remotes,
                &plan,
                &frame,
                TrafficClass::Throughput,
                ReliableDataAckFrontierState::Live,
                false,
            )
            .is_none(),
        "a fresh regular tier must displace the planned backup before publication",
    );
    drop(reservation);
}

#[tokio::test]
async fn request_apply_sole_current_tier_remains_additional_behind_stale_owner() {
    let stream_id = StreamId(377);
    let (
        context,
        remotes,
        _remote_input,
        owner,
        target,
        target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let mut controller = RequestMultipathController::new(stream_id);
    let next_offset =
        fill_exact_original_product_debt_at(&mut controller, owner, stream_id, 0, 4096);
    assert!(controller.mark_path_stale(owner));

    let frame = data_frame(stream_id, next_offset, 4096);
    let plan = original_data_apply_plan(&remotes, target);
    let reservation = target_commands
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("the sole current-tier writer accepts the native reservation");
    let authority = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &frame,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("the sole current-tier target remains structurally eligible");

    assert_eq!(authority.position, BulkCandidatePosition::AdditionalPath);
    assert_eq!(
        authority.output.assignment_limit_bytes, authority.output.exploration_limit_bytes,
        "a different exact stale owner keeps the sole current-tier target inside E",
    );
    assert!(
        authority.output.exploration_limit_bytes < authority.output.product_limit_bytes,
        "only exact qualification may expand an additional target from E to P",
    );
    drop(reservation);
}

#[tokio::test]
async fn request_apply_same_key_successor_does_not_inherit_contiguous_frontier() {
    let stream_id = StreamId(374);
    let (
        context,
        remotes,
        _remote_input,
        target,
        _sibling,
        _target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let predecessor = RelayPathInstance {
        key: target.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: target.attachment_id.wrapping_add(100),
    };
    assert_ne!(predecessor, target);
    let mut controller = RequestMultipathController::new(stream_id);
    let target_entry =
        fill_exact_original_product_debt_at(&mut controller, predecessor, stream_id, 0, 4096);
    let plan = original_data_apply_plan(&remotes, target);
    let preview = data_frame(stream_id, target_entry, 4096);
    let exploration = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &preview,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("same-key successor is eligible only as an additional output");
    assert_eq!(exploration.position, BulkCandidatePosition::AdditionalPath);
    let next_offset = fill_exact_original_product_debt_at(
        &mut controller,
        target,
        stream_id,
        target_entry,
        usize::try_from(exploration.output.exploration_limit_bytes).unwrap(),
    );
    let next = data_frame(stream_id, next_offset, 4096);
    let exhausted = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &next,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("same-key successor remains structurally eligible");
    assert_eq!(exhausted.position, BulkCandidatePosition::AdditionalPath);
    assert!(
        !exhausted.has_headroom(),
        "a reconnect cannot inherit the old incarnation's P-sized contiguous authority",
    );
}

#[tokio::test]
async fn request_apply_first_assignment_becomes_exact_contiguous_frontier() {
    let stream_id = StreamId(375);
    let (
        context,
        remotes,
        _remote_input,
        target,
        _sibling,
        _target_commands,
        _tcp_receivers,
        _udp_receivers,
    ) = bounded_mixed_remote_set(stream_id);
    let mut controller = RequestMultipathController::new(stream_id);
    let plan = original_data_apply_plan(&remotes, target);
    let first = data_frame(stream_id, 0, 4096);
    let first_authority = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &first,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("empty stream has one leading assignment authority");
    assert_eq!(first_authority.position, BulkCandidatePosition::FirstPath);
    assert_eq!(
        first_authority.output.assignment_limit_bytes,
        first_authority.output.product_limit_bytes,
    );
    assert!(first_authority.has_headroom());

    controller.record_original_frame_for_test(target, &first);
    let next = data_frame(stream_id, 4096, 4096);
    let contiguous = controller
        .bulk_original_data_apply_authority(
            &context,
            &remotes,
            &plan,
            &next,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            false,
        )
        .expect("the exact first owner becomes the contiguous frontier");
    assert_eq!(
        contiguous.position,
        BulkCandidatePosition::ContiguousFrontier
    );
    assert_eq!(
        contiguous.output.assignment_limit_bytes,
        contiguous.output.product_limit_bytes,
    );
    assert!(contiguous.has_headroom());
}

#[tokio::test]
async fn active_ack_clock_original_data_rechecks_downshifted_product_window_and_ack_reopens() {
    let context = client_test_context_with_paths(&["tcp://127.0.0.1:10270?initial-srtt-s=0.1"]);
    let stream_id = StreamId(184);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, commands), 8);
    let owner = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(owner);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.request.ack_clock_operation = Some(RequestAckClockOperation::Owner {
        candidate: owner,
        target_bytes: 16 * 1024 * 1024,
    });
    let preview = data_frame(stream_id, 0, 4096);
    let initial_observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&preview),
        TrafficClass::Throughput,
        4096,
        true,
        &controller.request.requalification,
    );
    let downshifted_window = request_original_data_authority_snapshot(
        &initial_observation,
        owner,
        None,
        TrafficClass::Throughput,
        Some(RequestSchedulingState {
            operation: controller.request.ack_clock_operation,
            path_states: &controller.request.path_states,
            flights: Some(&controller.request.flights),
        }),
        false,
    )
    .expect("exact request authority")
    .data_level_limit_bytes as usize;
    fill_exact_original_product_debt(&mut controller, owner, stream_id, downshifted_window);
    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&preview),
        TrafficClass::Throughput,
        4096,
        true,
        &controller.request.requalification,
    );
    let plan = RequestMultipathPlan {
        target: RequestMultipathTarget {
            membership_generation: remotes.membership_generation(),
            instance: owner,
        },
        product_mutation: RequestProductSendMutation::OriginalData {
            candidate: owner,
            target_bytes: 16 * 1024 * 1024,
            payload_bytes: 4096,
            entry_offset: downshifted_window as u64,
            foreign_optional_ranges: 0,
            foreign_optional_bytes: 0,
        },
        product_limit_bytes: None,
        selected_payload_bytes: None,
        guard1_ramp_limited: false,
        request_load_expectation: None,
        request_proof_expectation: None,
        native_authority_stamp: None,
        path_eligibility_expectation: SmallVec::new(),
    }
    .with_eligibility_expectation(
        &observation,
        TrafficClass::Throughput,
        Some(RequestSchedulingState {
            operation: controller.request.ack_clock_operation,
            path_states: &controller.request.path_states,
            flights: Some(&controller.request.flights),
        }),
    )
    .expect("measurement plan captures exact Product authority");
    assert_eq!(plan.product_limit_bytes, Some(downshifted_window as u64));

    assert!(
        !controller.plan_retains_exact_product_headroom(&plan),
        "an active ACK-clock owner is still OriginalData and cannot continue when exact O == downshifted P",
    );
    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: 64 * 1024,
        }],
        Instant::now(),
    );
    assert!(
        controller.plan_retains_exact_product_headroom(&plan),
        "exact DataACK debt release reopens the same immutable Product envelope",
    );
}

#[tokio::test]
async fn sole_request_product_window_exhausts_until_exact_data_ack_reopens_it() {
    let context = client_test_context_with_paths(&["quic://127.0.0.1:10267?initial-srtt-s=0.1"]);
    let stream_id = StreamId(178);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, commands),
        8,
    );
    let owner = remotes.paths[0].instance();
    seed_client_bulk_evidence_for_test(&context, owner);
    let product_window = reliable_product_feedback_window_bytes(
        context.reliable_path_snapshot_for_instance(owner),
        TrafficClass::Throughput,
        context.mux_limits,
    );
    let mut controller = RequestMultipathController::new(stream_id);
    fill_exact_original_product_debt(&mut controller, owner, stream_id, product_window);

    let next = data_frame(stream_id, product_window as u64, 4096);
    assert!(
        matches!(
            controller.plan_relay_path_send(
                &context,
                &mut remotes,
                &next,
                TrafficClass::Throughput,
                RelaySendCause::StreamData,
                &[],
            ),
            Err(RequestMultipathPlanError::ServiceBlocked)
        ),
        "a sole path cannot bypass exact per-stream Product debt O == P"
    );

    let ack = OffsetRange::new(0, product_window as u64).expect("complete Product ACK");
    controller.apply_product_ack(&context, &remotes, &[ack], Instant::now());
    let reopened = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &next,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("exact Data ACK releases Product authority");
    assert_eq!(reopened.target().1, owner);
}

#[tokio::test]
async fn latency_request_cannot_bypass_exact_product_window() {
    let context = client_test_context_with_paths(&["quic://127.0.0.1:10268?initial-srtt-s=0.1"]);
    let stream_id = StreamId(179);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, commands),
        8,
    );
    let owner = remotes.paths[0].instance();
    seed_client_bulk_evidence_for_test(&context, owner);
    let product_window = reliable_product_feedback_window_bytes(
        context.reliable_path_snapshot_for_instance(owner),
        TrafficClass::Latency,
        context.mux_limits,
    );
    let mut controller = RequestMultipathController::new(stream_id);
    fill_exact_original_product_debt(&mut controller, owner, stream_id, product_window);

    let next = data_frame(stream_id, product_window as u64, 4096);
    assert!(
        matches!(
            controller.plan_relay_path_send(
                &context,
                &mut remotes,
                &next,
                TrafficClass::Latency,
                RelaySendCause::StreamData,
                &[],
            ),
            Err(RequestMultipathPlanError::ServiceBlocked)
        ),
        "latency priority may bypass ranking, never the Product O < P authority"
    );
}

#[tokio::test]
async fn request_product_debt_isolated_from_sibling_stream_carrier_aggregate() {
    let context = client_test_context_with_paths(&["quic://127.0.0.1:10269?initial-srtt-s=0.1"]);
    let stream_id = StreamId(180);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, commands),
        8,
    );
    let owner = remotes.paths[0].instance();
    seed_client_bulk_evidence_for_test(&context, owner);
    let sibling_bytes = reliable_product_feedback_window_bytes(
        context.reliable_path_snapshot_for_instance(owner),
        TrafficClass::Throughput,
        context.mux_limits,
    );
    context.record_relay_path_send(owner, sibling_bytes);

    let mut controller = RequestMultipathController::new(stream_id);
    let first = data_frame(stream_id, 0, 4096);
    let plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &first,
            TrafficClass::Throughput,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("this stream has O=0 even when the carrier aggregate is full");
    assert_eq!(plan.target().1, owner);
}

#[tokio::test]
async fn request_plan_revalidates_exact_health_after_same_key_replacement() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10261?initial-srtt-s=0.005",
        "quic://127.0.0.1:10262?initial-srtt-s=0.08",
    ]);
    let stream_id = StreamId(174);
    let (selected_commands, mut selected_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, selected_commands.clone()),
        8,
    );
    let selected = remotes.paths[0].instance();
    let (alternate_commands, _alternate_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        alternate_commands,
    ));
    let alternate = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("alternate attachment")
        .instance();
    consume_client_path_proof_for_test(&mut selected_receivers);
    context.install_relay_path_instance_for_test(selected);
    context.install_relay_path_instance_for_test(alternate);
    let observed_generation = remotes.membership_generation();
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    let plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("initial exact-current plan");
    assert_eq!(plan.target(), (observed_generation, selected));
    assert!(plan.target_retains_exact_eligibility(&context, TrafficClass::Latency));
    // Installing the first physical owner advances the health proof
    // generation. The fixture stream starts bulk, so planning must refresh
    // that proof before it can publish Product data.
    consume_client_path_proof_for_test(&mut selected_receivers);
    assert!(
        try_recv_reliable_path_command(&mut selected_receivers).is_none(),
        "the planner must emit only the required refreshed path proof",
    );

    let successor = RelayPathInstance {
        key: selected.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: selected.attachment_id.wrapping_add(1),
    };
    context.install_relay_path_instance_for_test(successor);

    assert_eq!(remotes.membership_generation(), observed_generation);
    assert!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .is_some()
    );
    let (_key, active_flows, active_latency_flows) =
        plan.load_expectation().expect("unowned selected path load");
    assert!(
        context
            .try_reserve_relay_path_load_if_unchanged(
                selected,
                TrafficClass::Latency,
                active_flows,
                active_latency_flows,
            )
            .is_none(),
        "a predecessor plan cannot reserve successor load"
    );
    let reserved_predecessor_command = selected_commands
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Latency)
        .expect("the predecessor queue can still reserve before exact apply validation");
    assert!(
        !plan.target_retains_exact_eligibility(&context, TrafficClass::Latency),
        "apply must reject the observed predecessor even though attachment membership did not change",
    );
    drop(reserved_predecessor_command);
    match try_recv_reliable_path_command(&mut selected_receivers) {
        None => {}
        Some(ReliablePathCommand::SendFrame(published)) if published == frame => {
            panic!("rejected apply published the planned predecessor StreamData")
        }
        Some(_) => panic!("rejected apply produced an unclassified carrier command"),
    }
    assert_eq!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .expect("successor remains exact-current")
            .active_flows,
        0,
        "rejected apply rolls the logical load claim back",
    );
}

#[test]
fn request_apply_eligibility_preserves_only_schedulable_regular_backup_classes() {
    let mut snapshot = PathSnapshot::new(PathId(7), UnderlayProtocol::Tcp, 20.0, 10_000_000.0);
    snapshot.peer_usage = Some(PathUsage::Available);
    assert_eq!(
        request_path_eligibility(Some(snapshot), TrafficClass::Latency),
        Some(scheduler::PathTier::default()),
    );

    snapshot.state = scheduler::PathState::Suspect;
    assert_eq!(
        request_path_eligibility(Some(snapshot), TrafficClass::Latency),
        Some(scheduler::PathTier::default()),
        "Suspect remains an RFC-schedulable carrier",
    );
    for state in [scheduler::PathState::Failed, scheduler::PathState::Draining] {
        snapshot.state = state;
        assert_eq!(
            request_path_eligibility(Some(snapshot), TrafficClass::Latency),
            None,
        );
    }

    snapshot.state = scheduler::PathState::Active;
    snapshot.peer_usage = Some(PathUsage::Backup);
    assert_eq!(
        request_path_eligibility(Some(snapshot), TrafficClass::Latency),
        Some(scheduler::PathTier {
            backup: true,
            expensive: false
        }),
    );
    snapshot.peer_usage = None;
    assert_eq!(
        request_path_eligibility(Some(snapshot), TrafficClass::Latency),
        None,
        "an attachment without authenticated directional usage is not ready",
    );

    snapshot.peer_usage = Some(PathUsage::Available);
    snapshot.policy.probe_only = true;
    assert_eq!(
        request_path_eligibility(Some(snapshot), TrafficClass::Latency),
        None,
        "apply uses the same immutable lane policy as selection",
    );

    let policies = [
        PathPolicy::default(),
        PathPolicy {
            backup: true,
            ..PathPolicy::default()
        },
        PathPolicy {
            expensive: true,
            ..PathPolicy::default()
        },
        PathPolicy {
            bulk_allowed: false,
            ..PathPolicy::default()
        },
        PathPolicy {
            probe_only: true,
            ..PathPolicy::default()
        },
        PathPolicy {
            no_udp: true,
            ..PathPolicy::default()
        },
    ];
    for state in [
        scheduler::PathState::Active,
        scheduler::PathState::Suspect,
        scheduler::PathState::Draining,
        scheduler::PathState::Failed,
    ] {
        for lane in [
            TrafficClass::Control,
            TrafficClass::Latency,
            TrafficClass::Throughput,
            TrafficClass::RealtimeDatagram,
        ] {
            for policy in policies {
                for peer_usage in [PathUsage::Available, PathUsage::Backup] {
                    snapshot.state = state;
                    snapshot.policy = policy;
                    snapshot.peer_usage = Some(peer_usage);
                    let schedulable = scheduler::path_is_schedulable(snapshot, lane);
                    assert_eq!(
                        scheduler::score_path(snapshot, lane, 4096).is_some(),
                        schedulable,
                        "score eligibility drifted from the scheduler predicate: state={state:?} lane={lane:?} policy={policy:?}",
                    );
                    let expected = schedulable.then_some(scheduler::PathTier {
                        backup: policy.backup || peer_usage == PathUsage::Backup,
                        expensive: policy.expensive,
                    });
                    assert_eq!(
                        request_path_eligibility(Some(snapshot), lane),
                        expected,
                        "apply eligibility drifted from selection: state={state:?} lane={lane:?} policy={policy:?} peer_usage={peer_usage:?}",
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn control_only_request_path_cannot_authorize_withdrawing_a_payload_owner() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10274",
        "quic://127.0.0.1:10275?control-only=true",
    ]);
    let stream_id = StreamId(176);
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (alternate_commands, _alternate_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        alternate_commands,
    ));
    let alternate = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("control-only alternate")
        .instance();
    for instance in [owner, alternate] {
        context.install_relay_path_instance_for_test(instance);
    }
    let controller = RequestMultipathController::new(stream_id);

    assert!(
        !controller.has_reinjection_path(&context, &remotes, owner, TrafficClass::Throughput,),
        "a control-only attachment cannot be the payload-recovery survivor",
    );
    assert_eq!(
        controller.owner_capable_instances(&context, &remotes, TrafficClass::Throughput),
        vec![owner],
        "tail-recovery ownership must use the same payload eligibility as request dispatch",
    );
}

#[tokio::test]
async fn request_plan_revalidates_same_instance_health_transitions() {
    let context = client_test_context_with_paths(&["tcp://127.0.0.1:10263?initial-srtt-s=0.005"]);
    let stream_id = StreamId(175);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, commands), 8);
    let instance = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(instance);
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    let plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("active exact-current plan");

    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Suspect);
    assert!(plan.target_retains_exact_eligibility(&context, TrafficClass::Latency));
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Failed);
    assert!(
        context
            .reliable_path_snapshot_for_instance(instance)
            .is_some_and(|snapshot| snapshot.state == scheduler::PathState::Failed),
        "same-instance health remains present while becoming unschedulable",
    );
    assert!(!plan.target_retains_exact_eligibility(&context, TrafficClass::Latency));

    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Enabled);
    let replacement_plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("Suspect remains schedulable after re-enable");
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Disabled);
    assert!(
        context
            .reliable_path_snapshot_for_instance(instance)
            .is_some_and(|snapshot| snapshot.state == scheduler::PathState::Failed),
        "manual disable retains exact identity until ordered retirement",
    );
    assert!(!replacement_plan.target_retains_exact_eligibility(&context, TrafficClass::Latency));
}

#[tokio::test]
async fn request_plan_revalidates_regular_backup_set_changes() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10264?initial-srtt-s=0.005",
        "quic://127.0.0.1:10265?initial-srtt-s=0.08",
    ]);
    let stream_id = StreamId(176);
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, _udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    for instance in [tcp, udp] {
        context.install_relay_path_instance_for_test(instance);
        assert!(context.update_relay_path_usage_for_test(instance, 1, PathUsage::Backup));
    }
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    let plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("backup-only set remains usable");
    assert!(plan.target_retains_exact_eligibility(&context, TrafficClass::Latency));

    let alternate = if plan.target().1 == tcp { udp } else { tcp };
    assert!(context.update_relay_path_usage_for_test(alternate, 2, PathUsage::Available));
    assert!(
        !plan.target_retains_exact_eligibility(&context, TrafficClass::Latency),
        "a newly regular alternate changes the RFC eligibility set and requires recomputation",
    );
}

#[tokio::test]
async fn request_recovery_plan_keeps_native_absence_distinct_from_structural_eligibility() {
    let stream_id = StreamId(436);
    let (context, mut remotes, _input, tcp, udp, _commands, _tcp_rx, _udp_rx) =
        bounded_mixed_remote_set(stream_id);
    // A real transport activation precedes the next coherent Native shape.
    // The old health record remains present, as it does between driver and
    // telemetry turns. It must not resurrect this unavailable Native input.
    let ReliablePathStreamOutput::Fixed(output) = &remotes
        .paths
        .iter()
        .find(|path| path.instance() == udp)
        .unwrap()
        .stream
        .output
    else {
        panic!("fixed QUIC output");
    };
    output
        .commands()
        .native_rate_authority()
        .unwrap()
        .advance_transport_activation_for_test(2)
        .unwrap();
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(udp, &frame);
    let plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::ClientStalePathReinjection {
                owner: udp,
                target: ClientReinjectionOutputIdentity { instance: tcp },
            },
            &[udp],
        )
        .expect("the unchanged TCP survivor can repair the unavailable owner");
    assert_eq!(plan.target().1, tcp);
    assert!(
        plan.target_retains_exact_eligibility(&context, TrafficClass::Latency),
        "unchanged owners and policy must validate against the same Native-availability view",
    );
    context.set_tcp_endpoint_control(tcp.key.index, ClientTcpEndpointControlState::Disabled);
    assert!(
        !plan.target_retains_exact_eligibility(&context, TrafficClass::Latency),
        "the surviving target still needs current structural admission",
    );
}

#[tokio::test]
async fn live_tail_does_not_republish_exhausted_copies_after_suppression_expiry() {
    use super::super::{ClientQueuedDispatch, RequestSenderService};

    let stream_id = StreamId(438);
    let context = client_test_context_with_paths(&[
        "quic://127.0.0.1:10438",
        "quic://127.0.0.1:10439",
        "quic://127.0.0.1:10440",
    ]);
    let (commands, mut owner_rx) = reliable_path_command_channels(8);
    let (mut remotes, _input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, commands),
        8,
    );
    let owner = remotes.paths[0].instance();
    let (commands, mut copy_rx) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        1,
        commands,
    ));
    let copy = remotes.paths[1].instance();
    for instance in [owner, copy] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    consume_client_path_proof_for_test(&mut owner_rx);
    consume_client_path_proof_for_test(&mut copy_rx);
    let mut source = ReliableSendStream::new(stream_id, context.mux_limits);
    let prefix = source
        .send_data(Bytes::from_static(b"acknowledged"))
        .unwrap();
    let tail = source.send_data(Bytes::from(vec![0x5a; 4096])).unwrap();
    let mut sender = RequestSenderService::new(stream_id);
    sender.record_original_frame_for_test(owner, &prefix);
    sender.record_original_frame_for_test(owner, &tail);
    let prefix_end = reliable_stream_frame_extent(&prefix).unwrap().1;
    source
        .apply_ack(&[OffsetRange {
            start: 0,
            end: prefix_end,
        }])
        .unwrap();
    tokio::time::sleep(reliable_data_retransmission_interval(
        Some(owner.key.underlay),
        context.reliable_path_snapshot_for_instance(owner),
    ))
    .await;
    let mut queue = ReliableRelaySenderQueue::default();
    assert!(sender.enqueue_tail_reinjection(
        &mut queue,
        &context,
        &remotes,
        &source,
        TrafficClass::Throughput,
    ));
    assert!(matches!(
        sender
            .dispatch_client_repair_work(
                &context,
                TrafficClass::Throughput,
                &mut remotes,
                &mut queue,
            )
            .unwrap(),
        Some(ClientQueuedDispatch::Reinjection {
            payload_bytes: 4096,
            ..
        })
    ));
    let command = try_recv_reliable_path_command(&mut copy_rx).unwrap();
    assert!(matches!(&command, ReliablePathCommand::SendFrame(frame) if *frame == tail));
    copy_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    sender
        .multipath
        .request
        .flights
        .age_reinjected_flights_for_test(Duration::from_secs(60));
    assert!(
        sender
            .earliest_reinjection_suppression_deadline(&remotes)
            .is_none()
    );
    for _ in 0..8 {
        assert!(
            !sender.enqueue_tail_reinjection(
                &mut queue,
                &context,
                &remotes,
                &source,
                TrafficClass::Throughput,
            ),
            "expiry permits another output, not another proposal to already occupied outputs"
        );
        assert!(queue.is_empty());
    }
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(copy), 4096);
    assert_eq!(source.reinjection_bytes(), 4096);

    // Membership is an actual new authority: both a third output and a new
    // incarnation of an exhausted output must become usable without a timer.
    for index in [2, 1] {
        if index == 1 {
            drop(remotes.remove_path_instance(copy));
        }
        let (commands, mut fresh_rx) = reliable_path_command_channels(8);
        remotes.attach_candidate(opened_test_relay_stream_with_underlay(
            stream_id,
            UnderlayProtocol::Udp,
            index,
            commands,
        ));
        let fresh = remotes.paths.last().unwrap().instance();
        assert_ne!(fresh, copy);
        seed_client_bulk_evidence_for_test(&context, fresh);
        consume_client_path_proof_for_test(&mut fresh_rx);
        assert!(sender.enqueue_tail_reinjection(
            &mut queue,
            &context,
            &remotes,
            &source,
            TrafficClass::Throughput,
        ));
        assert!(matches!(
            sender
                .dispatch_client_repair_work(
                    &context,
                    TrafficClass::Throughput,
                    &mut remotes,
                    &mut queue,
                )
                .unwrap(),
            Some(ClientQueuedDispatch::Reinjection {
                payload_bytes: 4096,
                ..
            })
        ));
        let command = try_recv_reliable_path_command(&mut fresh_rx).unwrap();
        assert!(matches!(&command, ReliablePathCommand::SendFrame(frame) if *frame == tail));
        fresh_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        assert_eq!(sender.multipath.accepted_reinjected_data_bytes(fresh), 4096);
        sender
            .multipath
            .request
            .flights
            .age_reinjected_flights_for_test(Duration::from_secs(60));
        assert!(!sender.enqueue_tail_reinjection(
            &mut queue,
            &context,
            &remotes,
            &source,
            TrafficClass::Throughput,
        ));
    }
    assert!(try_recv_reliable_path_command(&mut owner_rx).is_none());
}

#[tokio::test]
async fn live_tail_waits_for_coherent_native_target_before_publishing_work() {
    use super::super::{ClientQueuedDispatch, RequestSenderService};

    let stream_id = StreamId(439);
    let (context, mut remotes, _input, owner, target, _commands, mut owner_rx, mut target_rx) =
        bounded_mixed_remote_set(stream_id);
    for instance in [owner, target] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    consume_client_path_proof_for_test(&mut owner_rx);
    consume_client_path_proof_for_test(&mut target_rx);
    let ReliablePathStreamOutput::Fixed(output) = &remotes.paths[1].stream.output else {
        panic!("fixed QUIC output");
    };
    let native = output.commands().native_rate_authority().unwrap().clone();
    let target_commands = output.commands().clone();
    native.advance_transport_activation_for_test(2).unwrap();
    let mut source = ReliableSendStream::new(stream_id, context.mux_limits);
    let prefix = source
        .send_data(Bytes::from_static(b"acknowledged"))
        .unwrap();
    let tail = source.send_data(Bytes::from(vec![0x5a; 4096])).unwrap();
    let mut sender = RequestSenderService::new(stream_id);
    sender.record_original_frame_for_test(owner, &prefix);
    sender.record_original_frame_for_test(owner, &tail);
    source
        .apply_ack(&[OffsetRange {
            start: 0,
            end: reliable_stream_frame_extent(&prefix).unwrap().1,
        }])
        .unwrap();
    tokio::time::sleep(reliable_data_retransmission_interval(
        Some(owner.key.underlay),
        context.reliable_path_snapshot_for_instance(owner),
    ))
    .await;
    let mut queue = ReliableRelaySenderQueue::default();
    assert!(
        !sender.enqueue_tail_reinjection(
            &mut queue,
            &context,
            &remotes,
            &source,
            TrafficClass::Throughput,
        ),
        "cached health cannot make an absent Native target dispatchable"
    );
    assert!(queue.is_empty());
    native
        .publish_observation_for_test(2, 1, Some(100_000_000))
        .unwrap();
    let _ = native
        .refresh_scheduling_shape_for_test(
            CarrierRateAuthorityScope::new(
                target.path_instance_id,
                PathMetricDirection::ClientToServer,
            ),
            2,
            1,
            Some(100_000_000),
            Duration::from_millis(20),
            Duration::from_millis(4),
            512 * 1024,
            0,
            1400,
            Some(100_000_000),
            false,
        )
        .unwrap();
    // A coherent but full target is a waitable obligation, unlike the absent
    // target above. Releasing its native queue must permit the same proposal.
    let mut queued_unrelated = 0;
    loop {
        match target_commands.try_enqueue_reinjection_frame(
            data_frame(StreamId(999), 0, 4096),
            TrafficClass::Throughput,
        ) {
            Ok(()) => {
                queued_unrelated += 1;
                assert!(queued_unrelated <= 8, "fixture's channel bound");
            }
            Err(RuntimeError::SenderServiceBlocked) => break,
            Err(error) => panic!("unexpected native queue failure: {error:?}"),
        }
    }
    assert!(queued_unrelated > 0);
    assert!(sender.enqueue_tail_reinjection(
        &mut queue,
        &context,
        &remotes,
        &source,
        TrafficClass::Throughput,
    ));
    assert!(matches!(
        sender.dispatch_client_repair_work(
            &context,
            TrafficClass::Throughput,
            &mut remotes,
            &mut queue,
        ),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    assert_eq!(queue.reinjection_bytes(), 4096);
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(target), 0);
    for _ in 0..queued_unrelated {
        let command = try_recv_reliable_path_command(&mut target_rx).unwrap();
        assert!(matches!(
            &command,
            ReliablePathCommand::SendFrame(Frame::StreamData {
                stream_id: StreamId(999),
                ..
            })
        ));
        target_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }
    assert!(matches!(
        sender
            .dispatch_client_repair_work(
                &context,
                TrafficClass::Throughput,
                &mut remotes,
                &mut queue,
            )
            .unwrap(),
        Some(ClientQueuedDispatch::Reinjection {
            payload_bytes: 4096,
            ..
        })
    ));
    assert!(matches!(try_recv_reliable_path_command(&mut target_rx),
        Some(ReliablePathCommand::SendFrame(frame)) if frame == tail));
    assert_eq!(
        sender.multipath.accepted_reinjected_data_bytes(target),
        4096
    );
}

#[tokio::test]
async fn direct_request_recovery_commits_with_unavailable_native_sibling() {
    use super::super::RequestSenderService;
    use crate::runtime::sender::ClientQueuedDispatch;

    // Both a TCP survivor and a QUIC survivor must repair the unchanged owner.
    // A target activation race must still refuse publication after reservation.
    for (target_underlay, invalidate_target) in [
        (UnderlayProtocol::Tcp, false),
        (UnderlayProtocol::Udp, false),
        (UnderlayProtocol::Udp, true),
    ] {
        let stream_id = StreamId(437);
        let target_spec = match target_underlay {
            UnderlayProtocol::Tcp => "tcp://127.0.0.1:10451?initial-srtt-s=0.02",
            UnderlayProtocol::Udp => "quic://127.0.0.1:10451?initial-srtt-s=0.02",
        };
        let context = client_test_context_with_paths(&[
            "quic://127.0.0.1:10450?initial-srtt-s=0.02",
            target_spec,
        ]);
        let (owner_commands, mut owner_rx) = reliable_path_command_channels(8);
        let (opened, owner_native) = opened_test_relay_stream_with_native_source(
            stream_id,
            UnderlayProtocol::Udp,
            0,
            owner_commands,
            crate::transport::RateHint::BitsPerSecond(100_000_000),
            7,
            Some(100_000_000),
        );
        let (mut remotes, _input) = ReliableRelayRemoteSet::new(opened, 8);
        let owner = remotes.paths[0].instance();
        let (target_commands, mut target_rx) = reliable_path_command_channels(8);
        let (opened, target_native) = opened_test_relay_stream_with_native_source(
            stream_id,
            target_underlay,
            usize::from(target_underlay == UnderlayProtocol::Udp),
            target_commands,
            crate::transport::RateHint::BitsPerSecond(100_000_000),
            7,
            Some(100_000_000),
        );
        remotes.attach_candidate(opened);
        let target = remotes.paths[1].instance();
        for instance in [owner, target] {
            context.install_relay_path_instance_for_test(instance);
            seed_client_bulk_evidence_for_test(&context, instance);
        }
        consume_client_path_proof_for_test(&mut owner_rx);
        consume_client_path_proof_for_test(&mut target_rx);
        owner_native
            .unwrap()
            .advance_transport_activation_for_test(2)
            .unwrap();

        let mut send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
        let frame = send_stream
            .send_data(Bytes::from(vec![0x5a; 4096]))
            .unwrap();
        let mut sender = RequestSenderService::new(stream_id);
        sender.record_original_frame_for_test(owner, &frame);
        assert!(sender.multipath.mark_path_stale(owner));
        let reserved = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed_reservation = reserved.clone();
        sender.set_after_frame_reservation_for_test(move || {
            observed_reservation.store(true, std::sync::atomic::Ordering::SeqCst);
            if invalidate_target {
                target_native
                    .unwrap()
                    .advance_transport_activation_for_test(2)
                    .unwrap();
            }
        });
        let queue = ReliableRelaySenderQueue::default();
        let mut batch = sender.collect_request_path_recovery(&remotes, &queue);
        let dispatch = sender
            .dispatch_next_request_path_recovery(
                &mut batch,
                &context,
                &mut remotes,
                &send_stream,
                &queue,
            )
            .expect("an unavailable Native view is backpressure, not session failure");
        assert!(reserved.load(std::sync::atomic::Ordering::SeqCst));
        if invalidate_target {
            assert!(dispatch.is_none());
            assert!(try_recv_reliable_path_command(&mut target_rx).is_none());
            assert_eq!(sender.multipath.accepted_reinjected_data_bytes(target), 0);
        } else {
            assert!(matches!(
                dispatch,
                Some(ClientQueuedDispatch::Reinjection {
                    payload_bytes: 4096,
                    ..
                })
            ));
            let command = try_recv_reliable_path_command(&mut target_rx)
                .expect("surviving carrier receives the actual committed repair");
            assert!(matches!(command,
                ReliablePathCommand::SendFrame(Frame::StreamData {
                    stream_id: actual, offset: 0, payload,
                }) if actual == stream_id && payload == vec![0x5a; 4096]
            ));
            assert_eq!(
                sender.multipath.accepted_reinjected_data_bytes(target),
                4096
            );
        }
        assert!(try_recv_reliable_path_command(&mut owner_rx).is_none());
        assert_eq!(send_stream.data_ack_frontier(), 0);
        assert_eq!(send_stream.reinjection_bytes(), 4096);
        assert!(queue.is_empty());
    }
}

#[tokio::test]
async fn persistent_ack_gap_does_not_borrow_a_successor_carriers_rate_model() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10253?initial-srtt-s=0.04",
        "quic://127.0.0.1:10254?initial-srtt-s=0.005",
        "quic://127.0.0.1:10255?initial-srtt-s=0.08",
    ]);
    let stream_id = StreamId(170);
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();

    let (predecessor_commands, _predecessor_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        predecessor_commands,
    ));
    let predecessor = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp && path.key().index == 0)
        .expect("predecessor UDP attachment")
        .instance();

    let (current_commands, _current_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        1,
        current_commands,
    ));
    let current = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp && path.key().index == 1)
        .expect("current UDP attachment")
        .instance();

    context.install_relay_path_instance_for_test(owner);
    let successor = RelayPathInstance {
        key: predecessor.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: predecessor.attachment_id.wrapping_add(1),
    };
    context.install_relay_path_instance_for_test(successor);
    context.install_relay_path_instance_for_test(current);

    let successor_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20))
        .expect("fast successor sample");
    let current_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_secs(1))
        .expect("slower current attachment sample");
    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        context.mark_relay_path_rate_sample(successor, successor_sample);
        context.mark_relay_path_rate_sample(current, current_sample);
    }
    assert!(context.relay_path_instance_has_bulk_model_evidence(successor));
    assert!(context.relay_path_instance_has_bulk_model_evidence(current));
    assert!(
        !context.relay_path_instance_has_bulk_model_evidence(predecessor),
        "the predecessor attachment cannot own its same-key successor's model"
    );

    let frame = data_frame(stream_id, 0, 64 * 1024);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(owner, &frame);
    let observation = controller.data_ack_gap_reinjection_model(
        &context,
        &remotes,
        &frame,
        TrafficClass::Throughput,
    );

    assert_eq!(
        observation.reinjection_target.map(|(target, _)| target),
        Some(ClientReinjectionOutputIdentity { instance: current }),
        "persistent repair must use a measured current attachment, never a predecessor ranked with successor evidence",
    );
}

#[tokio::test]
async fn persistent_ack_gap_does_not_time_a_predecessor_with_successor_evidence() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10256?initial-srtt-s=0.005",
        "quic://127.0.0.1:10257?initial-srtt-s=0.04",
    ]);
    let stream_id = StreamId(171);
    let (predecessor_commands, _predecessor_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, predecessor_commands),
        8,
    );
    let predecessor = remotes.paths[0].instance();

    let (alternate_commands, _alternate_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        alternate_commands,
    ));
    let alternate = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("current UDP alternate")
        .instance();

    let successor = RelayPathInstance {
        key: predecessor.key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: predecessor.attachment_id.wrapping_add(1),
    };
    context.install_relay_path_instance_for_test(successor);
    context.install_relay_path_instance_for_test(alternate);
    let alternate_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(50))
        .expect("measured current alternate");
    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        context.mark_relay_path_rate_sample(alternate, alternate_sample);
    }
    assert!(context.reliable_path_snapshot(predecessor.key).is_some());
    assert!(
        context
            .reliable_path_snapshot_for_instance(predecessor)
            .is_none()
    );
    assert!(context.relay_path_instance_has_bulk_model_evidence(alternate));

    let frame = data_frame(stream_id, 0, 64 * 1024);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(predecessor, &frame);
    let observation = controller.data_ack_gap_reinjection_model(
        &context,
        &remotes,
        &frame,
        TrafficClass::Throughput,
    );

    assert!(observation.has_live_original_path);
    assert_eq!(
        observation.reinjection_target.map(|(target, _)| target),
        Some(ClientReinjectionOutputIdentity {
            instance: alternate,
        }),
        "the matching-current alternate is a valid persistent recovery target",
    );
    assert!(
        observation.original_path_timing.is_none(),
        "a predecessor attachment must not inherit its same-key successor's recovery clock",
    );
    assert_eq!(
        observation.owner_completion, None,
        "a predecessor attachment cannot contribute a current owner completion projection",
    );
}

#[tokio::test]
async fn retained_tail_uses_only_a_measured_earlier_completion() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10253?initial-srtt-s=0.02",
        "quic://127.0.0.1:10254?initial-srtt-s=0.02",
        "quic://127.0.0.1:10255?initial-srtt-s=0.02",
    ]);
    let stream_id = StreamId(18);
    let (tcp_commands, mut tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, mut udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    let (unmeasured_commands, mut unmeasured_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        1,
        unmeasured_commands,
    ));
    let unmeasured = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp && path.key().index == 1)
        .expect("unmeasured UDP attachment")
        .instance();
    consume_client_path_proof_for_test(&mut tcp_receivers);
    consume_client_path_proof_for_test(&mut udp_receivers);
    consume_client_path_proof_for_test(&mut unmeasured_receivers);

    context.install_relay_path_instance_for_test(tcp);
    context.install_relay_path_instance_for_test(udp);
    context.install_relay_path_instance_for_test(unmeasured);

    let slow_owner_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_secs(10))
        .expect("single-digit-Mbps measured owner");
    let fast_alternate_sample = PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20))
        .expect("fast measured alternate");
    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        context.mark_relay_path_rate_sample(tcp, slow_owner_sample);
        context.mark_relay_path_rate_sample(udp, fast_alternate_sample);
    }
    assert!(context.relay_path_instance_has_bulk_model_evidence(tcp));
    assert!(context.relay_path_instance_has_bulk_model_evidence(udp));
    assert!(!context.relay_path_instance_has_bulk_model_evidence(unmeasured));

    let frame = data_frame(stream_id, 0, 64 * 1024);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .path_states
        .get_mut(tcp)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(
            slow_owner_sample.rate_bps(),
            RELIABLE_INITIAL_WINDOW_PACKETS as u32,
        ));
    controller
        .request
        .path_states
        .get_mut(udp)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(
            fast_alternate_sample.rate_bps(),
            RELIABLE_INITIAL_WINDOW_PACKETS as u32,
        ));
    controller.record_original_frame_for_test(tcp, &frame);
    context.record_relay_path_send(tcp, reliable_stream_frame_accounted_bytes(&frame));

    let original = context
        .reliable_path_snapshot_for_instance(tcp)
        .expect("exact original snapshot");
    let alternate = context
        .reliable_path_snapshot_for_instance(udp)
        .expect("exact alternate snapshot");
    let payload_bytes = reliable_stream_frame_accounted_bytes(&frame);
    let original_score = scheduler::score_path(original, TrafficClass::Throughput, payload_bytes)
        .expect("original completion score");
    let alternate_score = scheduler::score_path(alternate, TrafficClass::Throughput, payload_bytes)
        .expect("alternate completion score");
    assert!(
        alternate_score.eta_ms < original_score.eta_ms,
        "alternate ETA {} ms must beat original ETA {} ms (rates {}/{})",
        alternate_score.eta_ms,
        original_score.eta_ms,
        alternate.delivery_rate_bps,
        original.delivery_rate_bps,
    );
    assert!(!scheduler::path_within_adaptive_lead_hysteresis(
        original_score.eta_ms,
        original,
        alternate_score.eta_ms,
        alternate,
        payload_bytes,
    ));

    let target = controller
        .tail_reinjection_earlier_completion_target(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
        )
        .expect("the measured alternate completes earlier");
    assert_eq!(target, ClientReinjectionOutputIdentity { instance: udp });
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::CompletionTailReinjection(target),
            &[tcp],
        )
        .expect("the completion copy remains bound to its proven output");
    assert_eq!(
        remotes.paths[selected].instance(),
        udp,
        "an unmeasured attachment cannot replace the proven completion output"
    );
    assert!(!controller.path_is_stale(tcp));
}

#[tokio::test]
async fn ack_gap_avoidance_does_not_exclude_a_same_key_replacement() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251?initial-srtt-s=0.02&initial-rate-mbps=200",
    ]);
    let stream_id = StreamId(32);
    let (old_commands, _old_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, old_commands), 8);
    let old = remotes.paths[0].instance();
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(old, &frame);

    drop(remotes.remove_path_instance(old));
    let (replacement_commands, _replacement_receivers) = reliable_path_command_channels(8);
    remotes.attach(opened_test_relay_stream(
        stream_id,
        old.key.index,
        replacement_commands,
    ));
    let replacement = remotes.paths[0].instance();
    assert_eq!(replacement.key, old.key);
    assert_ne!(replacement, old);
    context.install_relay_path_instance_for_test(replacement);
    let avoid =
        controller.reinjection_avoid_instances(&frame, RelaySendCause::AckGapReinjection, &remotes);
    assert_eq!(
        avoid,
        vec![old],
        "un-DataACKed ownership remains exact to the retired incarnation",
    );

    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &avoid,
        )
        .expect("the replacement is a distinct carrier output");
    assert_eq!(remotes.paths[selected].instance(), replacement);
}

#[tokio::test]
async fn clipped_gap_keeps_expired_ineligible_copy_boundary() {
    use super::super::RequestSenderService;

    // Lower-layer mask control; the separate relay fixture owns the actual
    // PreparedOriginal/receiver-ACK/accepted-copy production RED.
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10421?initial-srtt-s=0.02&initial-rate-mbps=200",
        "tcp://127.0.0.1:10422?initial-srtt-s=0.01&initial-rate-mbps=200",
        "tcp://127.0.0.1:10423?initial-srtt-s=0.1&initial-rate-mbps=200",
    ]);
    let stream_id = StreamId(421);
    let lane = TrafficClass::Throughput;
    let (a_commands, mut a_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, a_commands), 8);
    let (b_commands, mut b_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, b_commands));
    let (c_commands, mut c_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, c_commands));
    for receivers in [&mut a_receivers, &mut b_receivers, &mut c_receivers] {
        consume_client_path_proof_for_test(receivers);
    }
    let [owner, copy, alternate] = remotes.path_instances().try_into().unwrap();
    for instance in [owner, copy, alternate] {
        context.install_relay_path_instance_for_test(instance);
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    let mut send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
    let original = send_stream
        .send_data(Bytes::from(vec![0x61; 4096]))
        .unwrap();
    let mut sender = RequestSenderService::new(stream_id);
    sender.record_original_frame_for_test(owner, &original);
    let copied = data_frame(stream_id, 0, 2048);
    let (_, deadline) = sender
        .multipath
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(copy, &copied, Duration::ZERO);
    assert!(deadline.is_some_and(|deadline| deadline <= Instant::now()));
    assert!(sender.multipath.mark_path_stale(copy));
    assert!(remotes.contains_path_instance(copy));
    let capable = sender
        .multipath
        .owner_capable_instances(&context, &remotes, lane);
    assert!(capable.contains(&owner) && capable.contains(&alternate));
    assert!(!capable.contains(&copy));
    let gap = OffsetRange {
        start: 1024,
        end: 4096,
    };
    let preview = send_stream
        .first_retransmission_frame_for_range(gap, 3072)
        .unwrap();
    assert!(
        sender
            .reinjection_suppression_deadline_for_frame(&preview, &remotes)
            .is_none()
    );
    assert!(
        sender
            .multipath
            .request
            .flights
            .sent_instances_for_frame(&preview)
            .is_empty()
    );
    let queue = ReliableRelaySenderQueue::default();
    let model = sender.data_ack_gap_reinjection_model(
        &context,
        &remotes,
        &send_stream,
        &queue,
        &[gap],
        3072,
        lane,
    );
    assert_eq!(
        model.reinjection_target.map(|(target, _)| target.instance),
        Some(alternate)
    );
    assert_eq!(
        model.uniform_frontier_extent_bytes, 1024,
        "an attached expired copy still ends the uniform scored prefix at offset 2048"
    );
    assert_eq!(sender.accepted_reinjected_data_bytes_for_test(copy), 2048);
    assert!(queue.is_empty());

    drop(remotes.remove_path_instance(copy));
    let detached = sender.data_ack_gap_reinjection_model(
        &context,
        &remotes,
        &send_stream,
        &queue,
        &[gap],
        3072,
        lane,
    );
    assert_eq!(
        detached
            .reinjection_target
            .map(|(target, _)| target.instance),
        Some(alternate)
    );
    assert_eq!(
        detached.uniform_frontier_extent_bytes, 3072,
        "only removal of that exact attachment removes its ownership boundary"
    );
    assert_eq!(
        sender.accepted_reinjected_data_bytes_for_test(copy),
        2048,
        "detachment and suppression expiry are not positive byte receipt"
    );
}

#[tokio::test]
async fn ack_gap_repair_history_remains_avoided_until_data_ack() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251?initial-srtt-s=0.02&initial-rate-mbps=200",
        "quic://127.0.0.1:10252?initial-srtt-s=0.015&initial-rate-mbps=250",
        "quic://127.0.0.1:10253?initial-srtt-s=0.01&initial-rate-mbps=300",
    ]);
    let stream_id = StreamId(33);
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, original_commands), 8);
    let original = remotes.paths[0].instance();

    let (first_commands, _first_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        first_commands,
    ));
    let first_repair = remotes
        .paths
        .iter()
        .find(|path| {
            path.key()
                == RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index: 0,
                }
        })
        .expect("first repair attachment")
        .instance();

    let (second_commands, _second_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        1,
        second_commands,
    ));
    let second_repair = remotes
        .paths
        .iter()
        .find(|path| {
            path.key()
                == RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index: 1,
                }
        })
        .expect("second repair attachment")
        .instance();
    for instance in [original, first_repair, second_repair] {
        context.install_relay_path_instance_for_test(instance);
    }

    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .flights
        .record_original_frame_instance(original, &frame);
    for repair in [first_repair, second_repair] {
        controller
            .request
            .flights
            .record_reinjection_frame_instance(repair, &frame);
    }
    let avoid =
        controller.reinjection_avoid_instances(&frame, RelaySendCause::AckGapReinjection, &remotes);
    assert_eq!(
        avoid,
        vec![original, first_repair, second_repair],
        "every unresolved exact copy remains ineligible for same-incarnation retry",
    );
    assert!(matches!(
        controller.choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &avoid,
        ),
        Err(RequestMultipathPlanError::OutputUnavailable)
    ));
    controller
        .request
        .flights
        .age_reinjected_flights_for_test(Duration::from_secs(1));
    let aged_avoid =
        controller.reinjection_avoid_instances(&frame, RelaySendCause::AckGapReinjection, &remotes);
    assert_eq!(
        aged_avoid, avoid,
        "native suppression expiry cannot release exact Product ownership",
    );
    assert!(matches!(
        controller.choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &aged_avoid,
        ),
        Err(RequestMultipathPlanError::OutputUnavailable)
    ));
    controller
        .request
        .flights
        .release_normalized_acked_ranges(&[OffsetRange {
            start: 0,
            end: 4096,
        }]);
    assert!(
        controller
            .reinjection_avoid_instances(&frame, RelaySendCause::AckGapReinjection, &remotes)
            .is_empty(),
        "Product DataACK is the event that releases every exact copy",
    );
}

#[tokio::test]
async fn portable_quic_repair_uses_exact_k_despite_unrelated_product_flight() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251?initial-srtt-s=0.02&initial-rate-mbps=200",
        "quic://127.0.0.1:10252?initial-srtt-s=0.01&initial-rate-mbps=300",
    ]);
    let stream_id = StreamId(35);
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, original_commands), 8);
    let original = remotes.paths[0].instance();
    let (quic_commands, _quic_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        quic_commands,
    ));
    let quic = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("QUIC attachment")
        .instance();
    context.install_relay_path_instance_for_test(original);
    context.install_relay_path_instance_for_test(quic);
    let mut controller = RequestMultipathController::new(stream_id);
    let repair = data_frame(stream_id, 0, 4096);
    let quic_original = data_frame(stream_id, 4096, 4096);
    controller.record_original_frame_for_test(quic, &quic_original);

    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &repair,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &[original],
        )
        .expect("unrelated Product flight consumes K but does not hard-veto repair");
    assert_eq!(remotes.paths[selected].instance(), quic);
    drop(remotes.remove_path_instance(original));
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &repair,
            TrafficClass::Throughput,
            RelaySendCause::PathFailureReinjection,
            &[original],
        )
        .expect("confirmed failure may reschedule onto the only live survivor");
    assert_eq!(remotes.paths[selected].instance(), quic);

    controller
        .request
        .flights
        .release_normalized_acked_ranges(&[OffsetRange {
            start: 4096,
            end: 8192,
        }]);
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &repair,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &[original],
        )
        .expect("Data ACK restores the Product bytes consumed by unrelated flight");
    assert_eq!(remotes.paths[selected].instance(), quic);
}

#[tokio::test]
async fn repair_uses_reserved_lane_while_writer_has_unrelated_dequeued_bytes() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251?initial-srtt-s=0.02&initial-rate-mbps=200",
        "quic://127.0.0.1:10252?initial-srtt-s=0.01&initial-rate-mbps=300",
    ]);
    let stream_id = StreamId(36);
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, original_commands), 8);
    let original = remotes.paths[0].instance();
    let (quic_commands, mut quic_receivers) = reliable_path_command_channels(8);
    let quic_commands_for_writer = quic_commands.clone();
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        quic_commands,
    ));
    let quic = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("QUIC attachment")
        .instance();
    context.install_relay_path_instance_for_test(original);
    context.install_relay_path_instance_for_test(quic);
    consume_client_path_proof_for_test(&mut quic_receivers);
    quic_commands_for_writer
        .try_enqueue_stream_ordered_frame(
            data_frame(stream_id, 4096, 4096),
            TrafficClass::Throughput,
        )
        .expect("queue fresh carrier work");
    let dequeued = recv_reliable_path_command(&mut quic_receivers)
        .await
        .expect("writer dequeues fresh carrier work");
    let controller = RequestMultipathController::new(stream_id);
    let repair = data_frame(stream_id, 0, 4096);

    assert!(quic_commands_for_writer.has_reinjection_slot());
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &repair,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &[original],
        )
        .expect("actual reinjection-lane capacity, not unrelated dequeued bytes, owns admission");
    assert_eq!(remotes.paths[selected].instance(), quic);
    quic_receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&dequeued));
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &repair,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &[original],
        )
        .expect("writer drain does not change already-valid repair eligibility");
    assert_eq!(remotes.paths[selected].instance(), quic);
}

#[tokio::test]
async fn native_backlog_ranks_repair_but_cannot_veto_exact_k() {
    let context = client_test_context_with_paths(&[
        "quic://127.0.0.1:10251?initial-srtt-s=0.02&initial-rate-mbps=200",
        "tcp://127.0.0.1:10252?initial-srtt-s=0.002&initial-rate-mbps=1000",
        "tcp://127.0.0.1:10253?initial-srtt-s=0.03&initial-rate-mbps=100",
    ]);
    let stream_id = StreamId(34);
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(
            stream_id,
            UnderlayProtocol::Udp,
            0,
            original_commands,
        ),
        8,
    );
    let original = remotes.paths[0].instance();

    let (busy_commands, _busy_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 0, busy_commands));
    let busy = remotes
        .paths
        .iter()
        .find(|path| {
            path.key()
                == RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: 0,
                }
        })
        .expect("busy TCP attachment")
        .instance();

    let (idle_commands, _idle_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, idle_commands));
    let idle = remotes
        .paths
        .iter()
        .find(|path| {
            path.key()
                == RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: 1,
                }
        })
        .expect("idle TCP attachment")
        .instance();

    for instance in [original, busy, idle] {
        context.install_relay_path_instance_for_test(instance);
    }

    {
        let mut health = context.health().lock().expect("path health lock");
        health.tcp[busy.key.index].carrier_bytes_in_flight = 64 * 1024;
        health.tcp[busy.key.index].carrier_bytes_in_flight_observed = true;
        health.tcp[busy.key.index].carrier_queue_bytes = 8 * 1024;
        health.tcp[busy.key.index].carrier_queue_bytes_observed = true;
        health.tcp[busy.key.index].carrier_inflight_limit_bytes = 512 * 1024;
        health.tcp[busy.key.index].native_drain_observed = true;
    }
    let frame = data_frame(stream_id, 0, 4096);
    let controller = RequestMultipathController::new(stream_id);
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            RelaySendCause::AckGapReinjection,
            &[original],
        )
        .expect("a K-valid carrier remains eligible despite sampled native backlog");
    assert_eq!(
        remotes.paths[selected].instance(),
        busy,
        "native backlog remains ETA evidence, but cannot make the faster K-valid carrier unavailable",
    );

    // Production attachments publish their exact carrier instance before rate
    // evidence can be admitted. Keep this measured-recovery control faithful
    // to that ownership model instead of seeding only a numeric path key.
    seed_client_bulk_evidence_for_test(&context, busy);
    assert!(context.relay_path_instance_has_bulk_model_evidence(busy));
    let busy_snapshot = context
        .reliable_path_snapshot(busy.key)
        .expect("busy TCP snapshot");
    let bound_cause = RelaySendCause::persistent_client_ack_gap_reinjection(
        ClientReinjectionOutputIdentity { instance: busy },
        busy_snapshot,
    );
    let selected = controller
        .choose_lowest_eta_relay_path(
            &context,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            bound_cause,
            &[original],
        )
        .expect("the measured recovery decision admits bounded repair on a busy carrier");
    assert_eq!(remotes.paths[selected].instance(), busy);
}

#[tokio::test]
async fn capacity_reference_is_the_fastest_mature_attached_path() {
    let (context, remotes, _remote_input, tcp, udp) = mixed_remote_set().await;
    seed_client_bulk_evidence_for_test(&context, tcp);
    seed_client_bulk_evidence_for_test(&context, udp);
    let mut controller = RequestMultipathController::new(StreamId(17));
    controller
        .request
        .path_states
        .get_mut(tcp)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(120_000_000.0, 10));
    assert_eq!(
        context
            .reliable_path_snapshot(tcp.key)
            .map(|path| path.state),
        Some(scheduler::PathState::Active)
    );
    assert!(
        controller
            .request
            .path_states
            .get(tcp)
            .and_then(|state| state.product_rate_epoch())
            .is_some()
    );
    controller
        .request
        .path_states
        .get_mut(udp)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(240_000_000.0, 10));

    let (reference, model) = controller
        .request_capacity_reference(&context, &remotes)
        .expect("mature path reference");
    assert_eq!(reference, udp);
    assert_eq!(model.rate_bps, 240_000_000.0);

    context.mark_udp_path_failure(udp.key.index);
    assert_eq!(
        controller
            .request_capacity_reference(&context, &remotes)
            .map(|value| value.0),
        Some(tcp)
    );
}

#[tokio::test]
async fn normal_product_planning_does_not_enqueue_an_automatic_tcp_capacity_train() {
    let context = client_test_context_with_paths(&[
        "quic://127.0.0.1:10380?initial-srtt-s=0.02&initial-rate-mbps=500",
        "tcp://127.0.0.1:10381?initial-srtt-s=0.08&initial-rate-mbps=500",
    ]);
    let stream_id = StreamId(183);
    let (reference_commands, mut reference_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(
            stream_id,
            UnderlayProtocol::Udp,
            0,
            reference_commands,
        ),
        8,
    );
    let (candidate_commands, mut candidate_receivers) = reliable_path_command_channels(8);
    remotes.attach(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Tcp,
        0,
        candidate_commands,
    ));
    consume_client_path_proof_for_test(&mut reference_receivers);
    consume_client_path_proof_for_test(&mut candidate_receivers);

    let reference = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("QUIC reference attachment")
        .instance();
    let candidate = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Tcp)
        .expect("TCP candidate attachment")
        .instance();
    seed_client_bulk_evidence_for_test(&context, reference);
    context.install_relay_path_instance_for_test(candidate);
    context.mark_tcp_path_open_success(
        candidate.key.index,
        Duration::from_millis(20),
        TrafficClass::Throughput,
    );
    mark_client_path_proof_fresh_for_test(&context, &remotes, candidate, Duration::from_millis(20));

    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .path_states
        .qualify_product_assignment_for_test(reference);
    let reference_state = controller.request.path_states.get_mut(reference);
    reference_state.mark_product_path_use_proven();
    reference_state.mark_capacity_admitted();
    reference_state.set_product_rate_epoch(RequestProductRateEpoch::for_test(
        200_000_000.0,
        RELIABLE_INITIAL_WINDOW_PACKETS as u32,
    ));
    assert_eq!(
        controller
            .request_capacity_reference(&context, &remotes)
            .map(|(instance, _)| instance),
        Some(reference),
        "the fixture must expose the mature reference that triggered the legacy automatic train",
    );
    assert!(
        !context.relay_path_instance_has_bulk_model_evidence(candidate),
        "the candidate must still require exact per-output Product evidence",
    );
    assert!(!context.reliable_relay_has_latency_pressure());
    assert!(
        context.automatic_bulk_path_count(UnderlayProtocol::Tcp, None) > 0,
        "the legacy automatic campaign must see the configured TCP candidate",
    );
    assert!(request_tcp_capacity_candidate_can_start_receipt(
        context
            .reliable_path_snapshot_for_instance(candidate)
            .expect("candidate snapshot"),
    ));
    assert!(
        remotes
            .paths
            .iter()
            .find(|path| path.instance() == candidate)
            .expect("candidate attachment")
            .stream
            .can_enqueue_work_lane_now(ReliableWorkClass::Data, TrafficClass::Throughput),
    );

    let frame = data_frame(stream_id, 0, 4096);
    let _ = controller.plan_relay_path_send(
        &context,
        &mut remotes,
        &frame,
        TrafficClass::Throughput,
        RelaySendCause::StreamData,
        &[],
    );
    consume_client_path_proof_for_test(&mut candidate_receivers);
    mark_client_path_proof_fresh_for_test(&context, &remotes, candidate, Duration::from_millis(20));

    let _ = controller.plan_relay_path_send(
        &context,
        &mut remotes,
        &frame,
        TrafficClass::Throughput,
        RelaySendCause::StreamData,
        &[],
    );

    while let Some(command) = try_recv_reliable_path_command(&mut candidate_receivers) {
        assert!(
            !matches!(command, ReliablePathCommand::SendTcpCapacityProbe(_)),
            "normal Product planning must not inject an offset-free PATH_CAPACITY train before bounded exact Product acquisition",
        );
    }
}

#[test]
fn tcp_capacity_receipt_does_not_create_request_product_evidence() {
    let target = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 184,
    };
    let accepted_at = Instant::now();
    let mut controller = RequestMultipathController::new(StreamId(184));

    controller.apply_request_tcp_capacity_event(RequestTcpCapacityEvent::CarrierProofAccepted {
        target,
        token: 1,
        proof: TcpCapacityProofCandidate {
            token: 1,
            train_bytes: PATH_OPEN_SCORE_BYTES as u64,
            received_bytes: PATH_OPEN_SCORE_BYTES as u64,
            rate_sample_bytes: PATH_OPEN_SCORE_BYTES as u64,
            proof_elapsed: Duration::from_millis(20),
            receipt_rate_bps: 200_000_000,
            rate_bps: 200_000_000,
            accepted_at,
            expires_at: accepted_at + Duration::from_secs(1),
        },
    });

    let state = controller
        .request
        .path_states
        .get(target)
        .expect("the legacy receipt installs a target record");
    assert!(
        !state.has_product_evidence(),
        "an offset-free carrier receipt cannot create, seed, or qualify exact per-output Product evidence",
    );
}

#[tokio::test]
async fn capacity_reference_ignores_immature_higher_rate_samples() {
    let (context, remotes, _remote_input, tcp, udp) = mixed_remote_set().await;
    seed_client_bulk_evidence_for_test(&context, tcp);
    seed_client_bulk_evidence_for_test(&context, udp);
    let mut controller = RequestMultipathController::new(StreamId(17));
    controller
        .request
        .path_states
        .get_mut(tcp)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(100_000_000.0, 10));
    controller
        .request
        .path_states
        .get_mut(udp)
        .set_product_rate_epoch(RequestProductRateEpoch::for_test(900_000_000.0, 1));
    assert_eq!(
        context
            .reliable_path_snapshot(tcp.key)
            .map(|path| path.state),
        Some(scheduler::PathState::Active)
    );
    assert!(
        controller
            .request
            .path_states
            .get(tcp)
            .and_then(|state| state.product_rate_epoch())
            .is_some()
    );

    assert_eq!(
        controller
            .request_capacity_reference(&context, &remotes)
            .map(|value| value.0),
        Some(tcp)
    );
}

#[tokio::test]
async fn capacity_reference_ignores_faster_expired_product_epoch() {
    let (context, remotes, _remote_input, tcp, udp) = mixed_remote_set().await;
    seed_client_bulk_evidence_for_test(&context, tcp);
    seed_client_bulk_evidence_for_test(&context, udp);
    let now = Instant::now();
    let mut controller = RequestMultipathController::new(StreamId(17));
    controller
        .request
        .path_states
        .get_mut(tcp)
        .set_product_rate_epoch(
            RequestProductRateEpoch::new(100_000_000.0, 10, now, Duration::from_secs(60))
                .expect("fresh TCP epoch"),
        );
    controller
        .request
        .path_states
        .get_mut(udp)
        .set_product_rate_epoch(
            RequestProductRateEpoch::new(
                900_000_000.0,
                10,
                now - Duration::from_secs(2),
                Duration::from_secs(1),
            )
            .expect("expired UDP epoch"),
        );

    assert_eq!(
        controller
            .request_capacity_reference(&context, &remotes)
            .map(|value| value.0),
        Some(tcp),
        "expired rate is retained diagnostically but cannot size a new measurement",
    );
}

#[test]
fn request_product_rate_after_expiry_starts_a_new_unblended_epoch() {
    let instance = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 991,
    };
    let observed_at = Instant::now();
    let expired = RequestProductRateEpoch::new(
        1_000_000.0,
        100,
        observed_at - Duration::from_secs(2),
        Duration::from_secs(1),
    )
    .expect("expired diagnostic epoch");
    let mut controller = RequestMultipathController::new(StreamId(181));
    controller
        .request
        .path_states
        .get_mut(instance)
        .set_product_rate_epoch(expired);
    let sample = PathRateSample::new(1024 * 1024, Duration::from_millis(20))
        .expect("fresh exact Product sample");
    controller.record_request_per_flow_rate_sample(
        instance,
        sample,
        false,
        observed_at,
        Duration::from_secs(1),
    );

    let epoch = controller
        .request
        .path_states
        .get(instance)
        .and_then(|state| state.product_rate_epoch())
        .expect("new Product authority epoch");
    assert_eq!(epoch.rate_bps, sample.rate_bps());
    assert_eq!(epoch.delivery_samples, 1);
    assert_eq!(epoch.observed_at, observed_at);
    assert_eq!(epoch.expires_at, observed_at + Duration::from_secs(1));
}

#[tokio::test]
async fn expired_request_product_epoch_resets_successor_boundary_only_once() {
    let (context, remotes, _remote_input, _tcp, udp) = mixed_remote_set().await;
    context.install_relay_path_instance_for_test(udp);
    let stream_id = StreamId(182);
    let now = Instant::now();
    let expired = RequestProductRateEpoch::new(
        1_000_000.0,
        100,
        now - Duration::from_secs(2),
        Duration::from_secs(1),
    )
    .expect("expired diagnostic epoch");
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .path_states
        .get_mut(udp)
        .set_product_rate_epoch(expired);

    let first_bytes = PATH_OPEN_SCORE_BYTES / 2;
    let second_bytes = PATH_OPEN_SCORE_BYTES - first_bytes;
    let first = data_frame(stream_id, 0, first_bytes);
    let second = data_frame(stream_id, first_bytes as u64, second_bytes);
    controller.record_original_frame_for_test(udp, &first);
    controller.record_original_frame_for_test(udp, &second);

    let first_ack_at = now + Duration::from_millis(10);
    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: first_bytes as u64,
        }],
        first_ack_at,
    );
    assert!(
        controller
            .request
            .path_states
            .get(udp)
            .and_then(|state| state.product_rate_epoch())
            .is_some_and(|epoch| epoch.fresh_rate_at(first_ack_at).is_none()),
        "one sub-floor ACK retains only the expired diagnostic epoch",
    );

    let second_ack_at = now + Duration::from_millis(20);
    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: first_bytes as u64,
            end: PATH_OPEN_SCORE_BYTES as u64,
        }],
        second_ack_at,
    );
    let successor = controller
        .request
        .path_states
        .get(udp)
        .and_then(|state| state.product_rate_epoch())
        .expect("cumulative post-expiry ACKs cross the unchanged rate floor");
    assert_eq!(successor.delivery_samples, 1);
    assert_eq!(successor.observed_at, second_ack_at);
    assert!(successor.fresh_rate_at(second_ack_at).is_some());
}

#[tokio::test]
async fn duplicated_product_ack_does_not_invent_exact_path_progress() {
    let (context, remotes, _remote_input, tcp, udp) = mixed_remote_set().await;
    let stream_id = StreamId(17);
    let payload_bytes = 64 * 1024;
    let frame = data_frame(stream_id, 0, payload_bytes);
    let (_, end, _) = reliable_stream_frame_extent(&frame).expect("data extent");
    let range = OffsetRange::new(0, end).expect("ACK range");
    let mut controller = RequestMultipathController::new(stream_id);
    assert!(controller.mark_path_stale(tcp));
    assert_eq!(
        controller
            .request
            .flights
            .record_original_frame_instance(tcp, &frame),
        payload_bytes
    );
    assert_eq!(
        controller
            .request
            .flights
            .record_reinjection_frame_instance(udp, &frame),
        payload_bytes
    );

    let data_ack_progress_paths =
        controller.apply_product_ack(&context, &remotes, &[range], Instant::now());
    assert!(
        data_ack_progress_paths.is_empty(),
        "a Data ACK cannot identify which duplicate delivered the range"
    );
    assert!(
        controller.path_is_stale(tcp),
        "ambiguous reinjection progress must not reactivate the original path"
    );
    assert!(
        controller
            .latest_unacked_ranges_for_path_instance(tcp)
            .is_empty()
    );
    assert!(
        controller
            .latest_unacked_ranges_for_path_instance(udp)
            .is_empty()
    );
}

#[tokio::test]
async fn unique_sub_floor_product_ack_proves_use_but_not_assignment_qualification() {
    let (context, remotes, _remote_input, _tcp, udp) = mixed_remote_set().await;
    let stream_id = StreamId(171);
    let payload_bytes = 4096;
    let frame = data_frame(stream_id, 0, payload_bytes);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(udp, &frame);
    let range = OffsetRange {
        start: 0,
        end: payload_bytes as u64,
    };

    let progress = controller.apply_product_ack(&context, &remotes, &[range], Instant::now());
    assert_eq!(progress.as_slice(), &[udp]);
    let state = controller
        .request
        .path_states
        .get(udp)
        .expect("exact-path state");
    assert!(
        state.product_path_use_proven(),
        "one uniquely attributed Product ACK proves exact path use",
    );
    assert!(
        !state.product_assignment_qualified(),
        "one uniquely attributed Product ACK proves path use, but exact assignment qualification requires the full Product-volume floor",
    );
    assert!(
        !state.capacity_admitted(),
        "sub-floor progress is bounded acquisition evidence, not a rate qualification",
    );
    assert!(state.product_rate_epoch().is_none());

    let replay = controller.apply_product_ack(&context, &remotes, &[range], Instant::now());
    assert!(replay.as_slice().is_empty());
    let state = controller
        .request
        .path_states
        .get(udp)
        .expect("retained exact-path state");
    assert!(
        !state.product_assignment_qualified(),
        "a duplicate Data ACK cannot advance Product qualification",
    );
    assert!(!state.capacity_admitted());
    assert!(state.product_rate_epoch().is_none());
}

#[test]
fn rejected_request_qualification_admission_installs_no_flight() {
    let stream_id = StreamId(170);
    let owner = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 170,
    };

    let mut revoked = RequestMultipathController::new(stream_id);
    revoked
        .request
        .path_states
        .get_mut(owner)
        .reset_for_requalification();
    assert_eq!(
        revoked.record_original_frame_with_qualification(
            owner,
            &data_frame(stream_id, 0, 8),
            true,
            MuxLimits::default(),
        ),
        Err(ProductQualificationAdmissionError::AuthorityRevoked),
    );
    assert_eq!(
        revoked
            .request
            .flights
            .total_original_data_in_flight_bytes(),
        0
    );

    let mut oversized = RequestMultipathController::new(stream_id);
    let small_quantum = MuxLimits {
        max_reliable_relay_chunk_bytes: 4,
        ..MuxLimits::default()
    };
    assert_eq!(
        oversized.record_original_frame_with_qualification(
            owner,
            &data_frame(stream_id, 0, 8),
            true,
            small_quantum,
        ),
        Err(ProductQualificationAdmissionError::QuantumExceedsMaximum),
    );
    assert_eq!(
        oversized
            .request
            .flights
            .total_original_data_in_flight_bytes(),
        0,
    );

    let mut overlap = RequestMultipathController::new(stream_id);
    let frame = data_frame(stream_id, 0, 8);
    assert_eq!(
        overlap
            .record_original_frame_with_qualification(owner, &frame, true, MuxLimits::default(),),
        Ok(8),
    );
    let before = overlap
        .request
        .flights
        .total_original_data_in_flight_bytes();
    assert_eq!(
        overlap
            .record_original_frame_with_qualification(owner, &frame, true, MuxLimits::default(),),
        Err(ProductQualificationAdmissionError::OverlapsOutstandingTag),
    );
    assert_eq!(
        overlap
            .request
            .flights
            .total_original_data_in_flight_bytes(),
        before,
        "a rejected overlapping admission cannot install a second flight",
    );
}

#[tokio::test]
async fn request_final_product_quantum_tags_only_the_remaining_floor_byte() {
    let (context, remotes, _remote_input, tcp, _udp) = mixed_remote_set().await;
    let stream_id = StreamId(172);
    let floor = reliable_path_startup_sample_limit_bytes(MuxLimits::default());
    assert!(floor > 1);
    let prefix_bytes = usize::try_from(floor - 1).expect("test floor fits usize");
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(tcp, &data_frame(stream_id, 0, prefix_bytes));
    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: floor - 1,
        }],
        Instant::now(),
    );
    let before_final = controller
        .request
        .path_states
        .get(tcp)
        .expect("qualification generation")
        .product_qualification_invariant();
    assert_eq!(before_final.verified_bytes, floor - 1);
    assert_eq!(before_final.outstanding_tag_bytes, 0);
    assert!(
        !controller
            .request
            .path_states
            .get(tcp)
            .expect("qualification generation")
            .product_assignment_qualified()
    );

    let final_quantum_bytes = 4096;
    let final_start = floor - 1;
    let final_end = final_start + final_quantum_bytes as u64;
    controller.record_original_frame_for_test(
        tcp,
        &data_frame(stream_id, final_start, final_quantum_bytes),
    );
    let after_commit = controller
        .request
        .path_states
        .get(tcp)
        .expect("final qualification tag")
        .product_qualification_invariant();
    assert_eq!(after_commit.verified_bytes, floor - 1);
    assert_eq!(after_commit.outstanding_tag_bytes, 1);
    assert_eq!(
        controller
            .request
            .flights
            .original_data_in_flight_bytes(tcp),
        final_quantum_bytes as u64,
        "the full ordinary quantum enters O_i while only its residual prefix is tagged",
    );

    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: floor,
            end: final_end,
        }],
        Instant::now(),
    );
    let after_surplus = controller
        .request
        .path_states
        .get(tcp)
        .expect("retained one-byte qualification tag");
    assert!(!after_surplus.product_assignment_qualified());
    assert_eq!(
        after_surplus
            .product_qualification_invariant()
            .verified_bytes,
        floor - 1,
        "untagged exact Product remains eligible for rate sampling but cannot advance V",
    );

    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: final_start,
            end: floor,
        }],
        Instant::now(),
    );
    let qualified = controller
        .request
        .path_states
        .get(tcp)
        .expect("qualified exact output");
    assert!(qualified.product_assignment_qualified());
    assert_eq!(
        qualified.product_qualification_invariant().verified_bytes,
        floor
    );
}

#[tokio::test]
async fn request_qualification_survives_capacity_retirement_but_not_stale_lifecycle() {
    let (context, remotes, _remote_input, tcp, _udp) = mixed_remote_set().await;
    let stream_id = StreamId(173);
    let floor = reliable_path_startup_sample_limit_bytes(MuxLimits::default());
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(
        tcp,
        &data_frame(
            stream_id,
            0,
            usize::try_from(floor).expect("test floor fits usize"),
        ),
    );
    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: floor,
        }],
        Instant::now(),
    );
    {
        let state = controller.request.path_states.get_mut(tcp);
        assert!(state.product_assignment_qualified());
        state.mark_tcp_capacity_proven();
        state.mark_capacity_admitted();
    }
    assert!(!controller.revoke_request_tcp_capacity_measurement(tcp, false));
    assert!(
        controller
            .request
            .path_states
            .get(tcp)
            .expect("retained active state")
            .product_assignment_qualified(),
        "carrier capacity retirement cannot falsify exact Product-volume history",
    );

    let predecessor = data_frame(stream_id, floor, 4096);
    controller.record_original_frame_for_test(tcp, &predecessor);
    let retained_debt = controller
        .request
        .flights
        .original_data_in_flight_bytes(tcp);
    assert_eq!(retained_debt, 4096);
    assert!(controller.mark_path_stale(tcp));
    let stale = controller
        .request
        .path_states
        .get(tcp)
        .expect("stale exact state");
    assert!(!stale.product_assignment_qualified());
    assert_eq!(stale.product_qualification_invariant().floor_bytes, None);
    assert_eq!(
        controller
            .request
            .flights
            .original_data_in_flight_bytes(tcp),
        retained_debt,
        "stale entry scrubs qualification metadata without deleting O_i",
    );

    let predecessor_ack = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: floor,
            end: floor + 4096,
        }],
        Instant::now(),
    );
    assert!(predecessor_ack.is_empty());
    assert!(
        !controller
            .request
            .path_states
            .get(tcp)
            .expect("stale exact state")
            .product_assignment_qualified()
    );
}

#[tokio::test]
async fn request_detach_scrubs_qualification_without_deleting_product_debt() {
    let (context, mut remotes, _remote_input, owner, _survivor) = mixed_remote_set().await;
    let stream_id = StreamId(175);
    let payload_bytes = 4096;
    let frame = data_frame(stream_id, 0, payload_bytes);
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(owner, &frame);
    assert_eq!(
        controller
            .request
            .path_states
            .get(owner)
            .expect("active qualification generation")
            .product_qualification_invariant()
            .outstanding_tag_bytes,
        payload_bytes as u64,
    );

    drop(remotes.remove_path_instance(owner));
    controller.reconcile_request_attachment_membership(&remotes);
    assert!(
        controller.request.path_states.get(owner).is_none(),
        "detach removes the exact predecessor's qualification generation",
    );
    assert_eq!(
        controller
            .request
            .flights
            .original_data_in_flight_bytes(owner),
        payload_bytes as u64,
        "detach preserves unresolved O_i for ACK release and recovery",
    );

    let predecessor_ack = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: payload_bytes as u64,
        }],
        Instant::now(),
    );
    assert!(predecessor_ack.is_empty());
    assert!(
        controller.request.path_states.get(owner).is_none(),
        "a detached predecessor ACK cannot recreate qualification state",
    );
    assert_eq!(
        controller
            .request
            .flights
            .original_data_in_flight_bytes(owner),
        0,
        "the predecessor ACK still releases its retained Product debt",
    );
}

#[tokio::test]
async fn accepted_request_reinjection_removes_only_overlapping_tag_weight() {
    let (_context, _remotes, _remote_input, owner, repair) = mixed_remote_set().await;
    let stream_id = StreamId(174);
    let floor = reliable_path_startup_sample_limit_bytes(MuxLimits::default());
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(
        owner,
        &data_frame(
            stream_id,
            0,
            usize::try_from(floor).expect("test floor fits usize"),
        ),
    );
    let overlap_bytes = 4096_u64.min(floor);
    controller.record_reinjected_frame_for_test(
        repair,
        &data_frame(stream_id, 0, usize::try_from(overlap_bytes).unwrap()),
    );
    let state = controller
        .request
        .path_states
        .get(owner)
        .expect("original qualification state");
    let invariant = state.product_qualification_invariant();
    assert_eq!(invariant.verified_bytes, 0);
    assert_eq!(invariant.outstanding_tag_bytes, floor - overlap_bytes);
    assert_eq!(
        state.product_qualification_deficit_bytes(),
        Some(overlap_bytes),
    );
    assert_eq!(
        controller
            .request
            .flights
            .original_data_in_flight_bytes(owner),
        floor,
        "accepted recovery changes qualification attribution, not Product ownership",
    );
}

#[tokio::test]
async fn request_load_becomes_idle_only_after_final_unique_original_ack() {
    let (context, remotes, _remote_input, owner, repair) = mixed_remote_set().await;
    let stream_id = StreamId(17);
    let first = data_frame(stream_id, 0, 1024);
    let second = data_frame(stream_id, 1024, 1024);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .flights
        .record_original_frame_instance(owner, &first);
    controller
        .request
        .flights
        .record_original_frame_instance(owner, &second);
    controller
        .request
        .flights
        .record_reinjection_frame_instance(repair, &second);

    let partial = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange { start: 0, end: 512 }],
        Instant::now(),
    );
    assert!(partial.idle_original_data_instances.is_empty());

    let replay = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange { start: 0, end: 512 }],
        Instant::now(),
    );
    assert!(replay.idle_original_data_instances.is_empty());

    let first_complete = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 512,
            end: 1024,
        }],
        Instant::now(),
    );
    assert!(first_complete.idle_original_data_instances.is_empty());

    let final_release = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 1024,
            end: 2048,
        }],
        Instant::now(),
    );
    assert_eq!(
        final_release.idle_original_data_instances.as_slice(),
        &[owner],
        "only the exact OriginalData owner becomes idle; its reinjection copy never owns load",
    );
}

struct PendingRequestRequalification {
    controller: RequestMultipathController,
    candidate: RelayPathInstance,
    sibling: RelayPathInstance,
    probe: StreamRequalificationProbe,
    deadline: Instant,
}

fn pending_request_requalification(stream_id: StreamId) -> PendingRequestRequalification {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let payload_bytes = 4096;
    let (candidate_commands, mut candidate_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, candidate_commands),
        8,
    );
    let candidate = remotes.paths[0].instance();
    let (sibling_commands, mut sibling_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        sibling_commands,
    ));
    let sibling = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("authenticated sibling return carrier")
        .instance();
    consume_client_path_proof_for_test(&mut candidate_receivers);
    consume_client_path_proof_for_test(&mut sibling_receivers);
    context.install_relay_path_instance_for_test(candidate);
    context.install_relay_path_instance_for_test(sibling);

    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let old = send_stream
        .send_data(Bytes::from(vec![0x35; payload_bytes]))
        .expect("candidate Product source");
    let sibling_source = send_stream
        .send_data(Bytes::from(vec![0x36; payload_bytes]))
        .expect("sibling Product source");
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(candidate, &old);
    controller.record_original_frame_for_test(sibling, &sibling_source);
    assert!(controller.mark_path_stale(candidate));
    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            payload_bytes,
        ),
        Ok(attempt) if attempt.published_payload_bytes() == Some(payload_bytes)
    ));
    let probe = match try_recv_reliable_path_command(&mut candidate_receivers) {
        Some(ReliablePathCommand::SendFrame(Frame::StreamRequalifyData {
            probe_id,
            offset,
            payload,
            ..
        })) => StreamRequalificationProbe {
            id: probe_id,
            offset,
            payload_bytes: payload.len() as u32,
        },
        _ => panic!("candidate receives the pending exact probe"),
    };
    let deadline = controller
        .requalification_deadline()
        .expect("frozen exact deadline");

    PendingRequestRequalification {
        controller,
        candidate,
        sibling,
        probe,
        deadline,
    }
}

#[tokio::test]
async fn request_requalification_ack_on_authenticated_sibling_resolves_pending_target() {
    let PendingRequestRequalification {
        mut controller,
        candidate,
        sibling,
        probe,
        deadline,
    } = pending_request_requalification(StreamId(182));

    assert!(
        controller.acknowledge_requalification_probe_at(
            sibling,
            probe,
            deadline - Duration::from_nanos(1),
        ),
        "the exact pending tuple, not its authenticated return carrier, identifies the target"
    );
    assert!(
        controller
            .request
            .requalification
            .state(candidate)
            .acquiring()
    );
    assert_eq!(
        controller
            .request
            .path_states
            .get(candidate)
            .expect("candidate path state")
            .product_qualification_authority(),
        ProductQualificationAuthority::Active
    );
    assert_eq!(
        controller.request.requalification.state(sibling),
        StreamPathQualification::Qualified,
        "the ACK carrier is not the requalification target"
    );
}

#[tokio::test]
async fn request_requalification_ack_at_or_after_deadline_does_not_reactivate_target() {
    for (index, lateness) in [Duration::ZERO, Duration::from_millis(1)]
        .into_iter()
        .enumerate()
    {
        let PendingRequestRequalification {
            mut controller,
            candidate,
            sibling,
            probe,
            deadline,
        } = pending_request_requalification(StreamId(183 + index as u64));

        assert!(!controller.acknowledge_requalification_probe_at(
            sibling,
            probe,
            deadline + lateness,
        ));
        assert_eq!(
            controller.request.requalification.state(candidate),
            StreamPathQualification::Stale { retry_at: deadline }
        );
        assert_eq!(
            controller
                .request
                .path_states
                .get(candidate)
                .expect("candidate path state")
                .product_qualification_authority(),
            ProductQualificationAuthority::Revoked
        );
    }
}

#[tokio::test]
async fn request_requalification_needs_exact_probe_then_fresh_original_ack() {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let stream_id = StreamId(18);
    let payload_bytes = 4096;
    let (tcp_commands, mut tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, mut udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("healthy UDP attachment")
        .instance();
    consume_client_path_proof_for_test(&mut tcp_receivers);
    consume_client_path_proof_for_test(&mut udp_receivers);
    context.install_relay_path_instance_for_test(tcp);
    context.install_relay_path_instance_for_test(udp);

    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let old = send_stream
        .send_data(Bytes::from(vec![0x31; payload_bytes]))
        .expect("pre-stale candidate data");
    let healthy = send_stream
        .send_data(Bytes::from(vec![0x32; payload_bytes]))
        .expect("healthy retained probe source");
    let fresh = send_stream
        .send_data(Bytes::from(vec![0x33; payload_bytes]))
        .expect("post-probe candidate data");
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(tcp, &old);
    controller.record_original_frame_for_test(udp, &healthy);
    assert!(controller.mark_path_stale(tcp));
    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            payload_bytes,
        ),
        Ok(attempt) if attempt.published_payload_bytes() == Some(payload_bytes)
    ));
    let probe = match try_recv_reliable_path_command(&mut tcp_receivers) {
        Some(ReliablePathCommand::SendFrame(Frame::StreamRequalifyData {
            probe_id,
            offset,
            payload,
            ..
        })) => StreamRequalificationProbe {
            id: probe_id,
            offset,
            payload_bytes: payload.len() as u32,
        },
        _ => panic!("stale exact attachment receives the requalification probe"),
    };
    assert_eq!(probe.offset, 0);
    assert_eq!(
        controller.latest_unacked_ranges_for_path_instance(tcp),
        vec![OffsetRange {
            start: 0,
            end: payload_bytes as u64,
        }],
        "a same-owner probe never becomes an alternate DSN owner"
    );
    assert_eq!(
        controller.latest_unacked_ranges_for_path_instance(udp),
        vec![OffsetRange {
            start: payload_bytes as u64,
            end: (payload_bytes * 2) as u64,
        }]
    );

    assert!(!controller.acknowledge_requalification_probe(
        udp,
        StreamRequalificationProbe {
            id: probe.id + 1,
            ..probe
        },
    ));
    assert!(controller.path_is_stale(tcp));
    assert!(controller.acknowledge_requalification_probe(udp, probe));
    assert!(controller.request.requalification.state(tcp).acquiring());
    assert_eq!(
        controller.request.requalification.state(udp),
        StreamPathQualification::Qualified,
        "the authenticated ACK carrier is not the forward probe target"
    );

    let old_progress = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: payload_bytes as u64,
        }],
        Instant::now(),
    );
    assert!(old_progress.is_empty());
    assert!(controller.request.requalification.state(tcp).acquiring());
    assert!(
        !controller
            .request
            .path_states
            .get(tcp)
            .is_some_and(|state| state.has_product_evidence()),
        "pre-stale ACK releases credit but cannot rebuild acquisition authority"
    );
    assert!(!controller.acknowledge_requalification_probe(tcp, probe));

    controller.record_original_frame_for_test(tcp, &fresh);
    let fresh_progress = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: (payload_bytes * 2) as u64,
            end: (payload_bytes * 3) as u64,
        }],
        Instant::now(),
    );
    assert_eq!(fresh_progress.as_slice(), &[tcp]);
    assert!(
        !controller.path_is_stale(tcp),
        "only post-probe uniquely owned OriginalData qualifies the attachment"
    );
    assert_eq!(
        controller.request.requalification.state(tcp),
        StreamPathQualification::Qualified
    );
}

#[tokio::test]
async fn quic_only_stale_fallback_can_requalify_without_a_qualified_source() {
    let context = client_test_context_with_paths(&["quic://127.0.0.1:10252"]);
    let stream_id = StreamId(181);
    let payload_bytes = 4096;
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, commands),
        8,
    );
    let quic = remotes.paths[0].instance();
    consume_client_path_proof_for_test(&mut receivers);
    context.install_relay_path_instance_for_test(quic);

    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let fallback = send_stream
        .send_data(Bytes::from(vec![0x51; payload_bytes]))
        .expect("sole-stale fallback Product data");
    let mut controller = RequestMultipathController::new(stream_id);
    assert!(controller.mark_path_stale(quic));
    controller.record_original_frame_for_test(quic, &fallback);
    assert!(controller.path_is_stale(quic));

    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            payload_bytes,
        ),
        Ok(attempt) if attempt.published_payload_bytes() == Some(payload_bytes)
    ));
    let probe = match try_recv_reliable_path_command(&mut receivers) {
        Some(ReliablePathCommand::SendFrame(Frame::StreamRequalifyData {
            probe_id,
            offset,
            payload,
            ..
        })) => StreamRequalificationProbe {
            id: probe_id,
            offset,
            payload_bytes: payload.len() as u32,
        },
        _ => panic!("sole stale QUIC attachment receives the exact probe"),
    };
    assert_eq!(probe.offset, 0);
    assert_eq!(
        controller.latest_unacked_ranges_for_path_instance(quic),
        vec![OffsetRange {
            start: 0,
            end: payload_bytes as u64,
        }],
        "the probe adds no alternate DSN owner"
    );
    assert!(controller.acknowledge_requalification_probe(quic, probe));
    assert!(controller.request.requalification.state(quic).acquiring());

    let fresh = send_stream
        .send_data(Bytes::from(vec![0x52; payload_bytes]))
        .expect("post-probe fresh Product data");
    controller.record_original_frame_for_test(quic, &fresh);
    assert_eq!(
        controller
            .apply_product_ack(
                &context,
                &remotes,
                &[OffsetRange {
                    start: payload_bytes as u64,
                    end: (payload_bytes * 2) as u64,
                }],
                Instant::now(),
            )
            .as_slice(),
        &[quic]
    );
    assert_eq!(
        controller.request.requalification.state(quic),
        StreamPathQualification::Qualified
    );
}

#[tokio::test]
async fn requalification_skips_draining_and_full_stale_attachments() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251",
        "tcp://127.0.0.1:10252",
        "tcp://127.0.0.1:10253",
    ]);
    let stream_id = StreamId(182);
    let (draining_commands, mut draining_receivers) = reliable_path_command_channels(1);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, draining_commands.clone()),
        8,
    );
    let draining = remotes.paths[0].instance();
    let (full_commands, mut full_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        1,
        full_commands.clone(),
    ));
    let full = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("full attachment")
        .instance();
    let (ready_commands, mut ready_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, ready_commands));
    let ready = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 2)
        .expect("ready attachment")
        .instance();
    consume_client_path_proof_for_test(&mut draining_receivers);
    consume_client_path_proof_for_test(&mut full_receivers);
    consume_client_path_proof_for_test(&mut ready_receivers);
    draining_commands.begin_path_drain();
    full_commands
        .try_enqueue_reinjection_frame(data_frame(StreamId(999), 0, 4096), TrafficClass::Throughput)
        .expect("fill first active candidate reinjection queue");

    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let source = send_stream
        .send_data(Bytes::from(vec![0x71; 4096]))
        .expect("retained fallback source");
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(ready, &source);
    assert!(controller.mark_path_stale(draining));
    assert!(controller.mark_path_stale(full));
    assert!(controller.mark_path_stale(ready));

    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            4096,
        ),
        Ok(attempt) if attempt.published_payload_bytes() == Some(4096)
    ));
    assert!(try_recv_reliable_path_command(&mut draining_receivers).is_none());
    assert!(matches!(
        try_recv_reliable_path_command(&mut full_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: StreamId(999),
            ..
        }))
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut ready_receivers),
        Some(ReliablePathCommand::SendFrame(
            Frame::StreamRequalifyData { .. }
        ))
    ));
}

#[tokio::test]
async fn request_fin_replay_follows_exact_peer_else_distinct_live_output() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251",
        "tcp://127.0.0.1:10252",
        "tcp://127.0.0.1:10253",
    ]);
    let stream_id = StreamId(183);
    let fin = Frame::StreamFin {
        stream_id,
        final_offset: 2048,
    };
    let (a_commands, mut a_output) = reliable_path_command_channels(8);
    let (mut remotes, _input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, a_commands.clone()),
        8,
    );
    consume_client_path_proof_for_test(&mut a_output);
    let a = remotes.paths[0].instance();
    seed_client_bulk_evidence_for_test(&context, a);
    let mut sender = super::super::RequestSenderService::new(stream_id);
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFin,
        )
        .unwrap();
    assert_eq!(remotes.first_fin_output, Some(a));
    assert!(matches!(try_recv_reliable_path_command(&mut a_output),
                     Some(ReliablePathCommand::SendFrame(frame)) if frame==fin));

    let (b_commands, mut b_output) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, b_commands));
    consume_client_path_proof_for_test(&mut b_output);
    let b = remotes.paths[1].instance();
    seed_client_bulk_evidence_for_test(&context, b);
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFinReplay(None),
        )
        .unwrap();
    assert!(matches!(try_recv_reliable_path_command(&mut b_output),
                     Some(ReliablePathCommand::SendFrame(frame)) if frame==fin));
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFinReplay(Some(a)),
        )
        .unwrap();
    assert!(matches!(try_recv_reliable_path_command(&mut b_output),
                     Some(ReliablePathCommand::SendFrame(frame)) if frame==fin));

    let (c_commands, mut c_output) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, c_commands.clone()));
    consume_client_path_proof_for_test(&mut c_output);
    let c = remotes.paths[2].instance();
    seed_client_bulk_evidence_for_test(&context, c);
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFinReplay(Some(c)),
        )
        .unwrap();
    assert!(matches!(try_recv_reliable_path_command(&mut c_output),
                     Some(ReliablePathCommand::SendFrame(frame)) if frame==fin));

    // Qualify b through this stream's exact Original receipt. c remains
    // the observed ingress, while b has demonstrated the outgoing direction.
    let floor =
        crate::model::capacity::reliable_path_startup_sample_limit_bytes(context.mux_limits);
    let extent = crate::protocol::OffsetRange {
        start: 0,
        end: floor,
    };
    let receipt = sender
        .multipath
        .request
        .path_states
        .tag_admitted_original(b, floor, floor, extent)
        .unwrap()
        .unwrap();
    assert_eq!(
        sender
            .multipath
            .request
            .path_states
            .release_exact_product_qualification(receipt, extent),
        floor
    );
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFinReplay(Some(c)),
        )
        .unwrap();
    assert!(
        matches!(try_recv_reliable_path_command(&mut b_output),Some(ReliablePathCommand::SendFrame(frame)) if frame==fin)
    );
    assert!(try_recv_reliable_path_command(&mut c_output).is_none());

    // The latency queue still has room, but the FIN must reserve the ordered queue.
    while c_commands
        .try_enqueue_stream_ordered_frame(data_frame(stream_id, 0, 64), TrafficClass::Latency)
        .is_ok()
    {}
    assert!(c_commands.can_enqueue_lane_now(TrafficClass::Latency));
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFinReplay(Some(c)),
        )
        .unwrap();
    assert!(matches!(try_recv_reliable_path_command(&mut b_output),
                     Some(ReliablePathCommand::SendFrame(frame)) if frame==fin));
    assert_eq!(remotes.first_fin_output, Some(a));
}

#[tokio::test]
async fn stale_survivor_can_finish_after_fresh_attachment_is_removed() {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "tcp://127.0.0.1:10252"]);
    let stream_id = StreamId(184);
    let (first_commands, mut first_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, first_commands), 8);
    let (second_commands, mut second_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, second_commands));
    consume_client_path_proof_for_test(&mut first_receivers);
    consume_client_path_proof_for_test(&mut second_receivers);
    let mut sender = crate::runtime::sender::RequestSenderService::new(stream_id);
    for instance in remotes.path_instances() {
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    let survivor = remotes.paths[0].instance();
    let removed = remotes.paths[1].instance();
    sender.record_original_frame_for_test(survivor, &data_frame(stream_id, 0, 4096));
    assert!(
        sender.mark_request_path_stale(&context, &remotes, survivor, TrafficClass::Throughput,)
    );
    // The production stale-entry guard has a fresh alternate at entry. That
    // alternate can subsequently terminate; it is not a permanent invariant.
    drop(
        remotes
            .remove_path_instance(removed)
            .expect("exact terminal removal"),
    );
    let fin = Frame::StreamFin {
        stream_id,
        final_offset: 4096,
    };
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFin,
        )
        .expect("stale payload evidence must not manufacture a session close at FIN");
    assert!(sender.request_path_is_stale(survivor));
    assert!(remotes.contains_path_instance(survivor));
    assert!(matches!(
        try_recv_reliable_path_command(&mut first_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamFin {
            stream_id: actual, final_offset: 4096,
        })) if actual == stream_id
    ));
    sender
        .send_control_frame(
            &context,
            &mut remotes,
            fin.clone(),
            RelaySendCause::StreamFinReplay(Some(removed)),
        )
        .unwrap();
    assert!(
        matches!(try_recv_reliable_path_command(&mut first_receivers),
                     Some(ReliablePathCommand::SendFrame(frame)) if frame==fin)
    );
    assert_eq!(remotes.first_fin_output, Some(survivor));
    assert!(sender.request_path_is_stale(survivor));
}

#[tokio::test]
async fn all_full_stale_requalification_returns_bounded_backpressure() {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "tcp://127.0.0.1:10252"]);
    let stream_id = StreamId(183);
    let (first_commands, mut first_receivers) = reliable_path_command_channels(1);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, first_commands.clone()),
        8,
    );
    let first = remotes.paths[0].instance();
    let (second_commands, mut second_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        1,
        second_commands.clone(),
    ));
    let second = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("second attachment")
        .instance();
    consume_client_path_proof_for_test(&mut first_receivers);
    consume_client_path_proof_for_test(&mut second_receivers);
    for (commands, filler_stream) in [(&first_commands, 991), (&second_commands, 992)] {
        commands
            .try_enqueue_reinjection_frame(
                data_frame(StreamId(filler_stream), 0, 4096),
                TrafficClass::Throughput,
            )
            .expect("fill stale reinjection queue");
    }
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let source = send_stream
        .send_data(Bytes::from(vec![0x72; 4096]))
        .expect("retained fallback source");
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(first, &source);
    assert!(controller.mark_path_stale(first));
    assert!(controller.mark_path_stale(second));

    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            4096,
        ),
        Ok(attempt) if attempt.is_capacity_blocked()
    ));
    assert!(controller.requalification_deadline().is_none());
    assert!(controller.path_is_stale(first));
    assert!(controller.path_is_stale(second));
}

#[tokio::test]
async fn stale_path_is_not_selected_for_new_request_data() {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let stream_id = StreamId(19);
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, mut udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands.clone(),
    ));
    super::super::test_support::consume_client_path_proof_for_test(&mut udp_receivers);
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    seed_client_bulk_evidence_for_test(&context, tcp);
    seed_client_bulk_evidence_for_test(&context, udp);
    let frame = data_frame(stream_id, 0, 4096);
    assert!(udp_commands.can_enqueue_frame_now(&frame, TrafficClass::Throughput));
    let mut controller = RequestMultipathController::new(stream_id);
    assert!(controller.mark_path_stale(tcp));

    let observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Latency,
        4096,
        false,
        &controller.request.requalification,
    );
    assert!(
        !observation
            .path_by_instance(tcp)
            .expect("stale path observation")
            .output
            .can_enqueue_stream_lane
    );
    assert!(
        observation
            .path_by_instance(udp)
            .expect("alternate path observation")
            .output
            .can_enqueue_stream_lane
    );
    assert!(matches!(
        choose_observed_ordinary_data_path(
            &observation,
            TrafficClass::Latency,
            4096,
            0,
            &[],
            None,
        ),
        ObservedOrdinaryPathChoice::Selected(instance) if instance == udp
    ));

    let plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("the progressing path remains available");

    assert_eq!(plan.target().1, udp);

    let fin = Frame::StreamFin {
        stream_id,
        final_offset: 4096,
    };
    let fin_plan = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &fin,
            TrafficClass::Latency,
            RelaySendCause::StreamFin,
            &[],
        )
        .expect("connection FIN remains schedulable on the progressing path");
    assert_eq!(fin_plan.target().1, udp);

    udp_commands.begin_path_drain();
    let fallback_observation = observe_request_relay_scheduling(
        &context,
        stream_id,
        remotes.membership_generation(),
        &remotes.paths,
        Some(&frame),
        TrafficClass::Latency,
        4096,
        false,
        &controller.request.requalification,
    );
    assert!(
        fallback_observation
            .path_by_instance(tcp)
            .expect("stale active fallback")
            .output
            .can_enqueue_stream_lane
    );
    assert!(
        !fallback_observation
            .path_by_instance(udp)
            .expect("draining alternate")
            .output
            .can_enqueue_stream_lane
    );
    let fallback = controller
        .plan_relay_path_send(
            &context,
            &mut remotes,
            &frame,
            TrafficClass::Latency,
            RelaySendCause::StreamData,
            &[],
        )
        .expect("a Product-inactive drain restores the stale active fallback");
    assert_eq!(fallback.target().1, tcp);
    assert!(
        controller.path_is_stale(tcp),
        "sole-survivor scheduling must not erase stale evidence"
    );
}

#[tokio::test]
async fn current_recovery_copy_does_not_clock_a_disjoint_stale_range() {
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let stream_id = StreamId(20);
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, _udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    for instance in [tcp, udp] {
        context.install_relay_path_instance_for_test(instance);
    }
    let first = data_frame(stream_id, 0, 4096);
    let second = data_frame(stream_id, 4096, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .flights
        .record_original_frame_instance(tcp, &first);
    controller
        .request
        .flights
        .record_original_frame_instance(tcp, &second);
    controller
        .request
        .flights
        .record_reinjection_frame_instance(udp, &first);
    assert!(controller.mark_path_stale(tcp));
    assert_eq!(
        controller
            .path_recovery_state(&remotes, tcp)
            .uncovered_ranges,
        vec![OffsetRange {
            start: 4096,
            end: 8192,
        }],
        "the never-attempted second range remains immediately eligible"
    );

    let data_ack_progress_paths = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: 4096,
        }],
        Instant::now(),
    );

    assert!(
        data_ack_progress_paths.is_empty(),
        "a Data ACK for duplicated data does not identify the delivering path"
    );
    assert!(controller.path_is_stale(tcp));
    assert_eq!(
        controller
            .path_recovery_state(&remotes, tcp)
            .uncovered_ranges,
        vec![OffsetRange {
            start: 4096,
            end: 8192,
        }],
        "acknowledging one recovery range leaves the disjoint range eligible"
    );
}

#[tokio::test]
async fn exact_recovery_copy_suppresses_only_its_recovery_interval() {
    let stream_id = StreamId(21);
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "quic://127.0.0.1:10252"]);
    let (tcp_commands, mut tcp_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, tcp_commands), 8);
    let tcp = remotes.paths[0].instance();
    let (udp_commands, mut udp_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        udp_commands,
    ));
    let udp = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("UDP attachment")
        .instance();
    for instance in [tcp, udp] {
        context.install_relay_path_instance_for_test(instance);
    }
    consume_client_path_proof_for_test(&mut tcp_receivers);
    consume_client_path_proof_for_test(&mut udp_receivers);
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let frame = send_stream
        .send_data(Bytes::from(vec![0x5b; 4096]))
        .expect("retained original data");
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .flights
        .record_original_frame_instance(tcp, &frame);
    controller
        .request
        .flights
        .record_reinjection_frame_instance(udp, &frame);
    assert!(controller.mark_path_stale(tcp));

    let recovery = controller.path_recovery_state(&remotes, tcp);
    assert!(
        recovery.uncovered_ranges.is_empty(),
        "the current exact-range recovery copy suppresses a duplicate"
    );
    assert!(
        recovery.retry_deadline.is_some(),
        "the current copy exposes its retry wake deadline"
    );

    controller
        .request
        .flights
        .age_reinjected_flights_for_test(Duration::from_secs(2));
    assert_eq!(
        controller
            .path_recovery_state(&remotes, tcp)
            .uncovered_ranges,
        vec![OffsetRange {
            start: 0,
            end: 4096,
        }],
        "an unacknowledged exact range is eligible after its recovery interval"
    );

    drop(remotes.remove_path_instance(udp));
    controller.reconcile_request_path_state(&context, &remotes);
    assert!(
        controller.path_is_stale(tcp),
        "sole-survivor scheduling keeps stale evidence until exact requalification"
    );
    assert!(!controller.has_reinjection_path(&context, &remotes, tcp, TrafficClass::Throughput,));
    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            4096,
        ),
        Ok(attempt) if attempt.published_payload_bytes() == Some(4096)
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut tcp_receivers),
        Some(ReliablePathCommand::SendFrame(
            Frame::StreamRequalifyData { .. }
        ))
    ));
}

#[tokio::test]
async fn accepted_request_copy_owns_exact_reserve_until_data_ack() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10301?initial-srtt-s=0.05&initial-rate-mbps=100",
        "tcp://127.0.0.1:10302?initial-srtt-s=0.01&initial-rate-mbps=500",
    ]);
    let stream_id = StreamId(230);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (target_commands, mut target_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        1,
        target_commands.clone(),
    ));
    let target = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("recovery target")
        .instance();
    consume_client_path_proof_for_test(&mut owner_receivers);
    consume_client_path_proof_for_test(&mut target_receivers);
    for instance in [owner, target] {
        context.install_relay_path_instance_for_test(instance);
    }
    seed_client_bulk_evidence_for_test(&context, target);

    let limits = context.mux_limits;
    let mut controller = RequestMultipathController::new(stream_id);
    let target_path = remotes
        .paths
        .iter()
        .find(|path| path.instance() == target)
        .expect("exact target path");
    let snapshot = controller
        .request_reinjection_target_snapshot(&context, &remotes, target_path)
        .expect("published exact target Product authority");
    let pending_bytes =
        reliable_product_recovery_window_bytes(Some(snapshot), TrafficClass::Throughput, limits)
            .max(
                adaptive_reliable_relay_reinjection_bytes(
                    Some(snapshot),
                    TrafficClass::Throughput,
                    limits,
                )
                .max(reliable_bulk_carrier_feed_quantum_bytes(limits)),
            );
    let repair = data_frame(stream_id, 0, pending_bytes);
    target_commands
        .try_enqueue_reinjection_frame(repair.clone(), TrafficClass::Throughput)
        .expect("accepted target command remains pending");

    controller.record_original_frame_for_test(owner, &repair);
    let (_, accepted_deadline) = controller
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(
            target,
            &repair,
            Duration::ZERO,
        );
    assert!(accepted_deadline.is_some_and(|deadline| deadline <= Instant::now()));
    assert_eq!(
        controller.accepted_reinjected_data_bytes(target),
        pending_bytes,
        "a retry deadline never releases the same exact reliable target's accepted Product debt",
    );
    let sender_queue = ReliableRelaySenderQueue::default();
    let (target_selection, target_service_exhausted) = controller.reinjection_path_snapshot(
        &context,
        &remotes,
        &[owner],
        &sender_queue,
        4096,
        limits,
    );
    assert!(
        target_selection.is_none() && target_service_exhausted,
        "the accepted un-DataACKed copy consumes the exact target reserve after its retry deadline",
    );
    let next_gap = data_frame(stream_id, pending_bytes as u64, 4096);
    controller.record_original_frame_for_test(owner, &next_gap);
    let persistent = controller.data_ack_gap_reinjection_service_model(
        &context,
        &remotes,
        &next_gap,
        TrafficClass::Throughput,
        &sender_queue,
        4096,
        limits,
    );
    assert!(persistent.reinjection_target.is_none());
    assert!(persistent.target_service_exhausted);

    let pending = recv_reliable_path_command(&mut target_receivers)
        .await
        .expect("pending recovery command");
    target_receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&pending));
    assert_eq!(
        controller
            .reinjection_path_snapshot(&context, &remotes, &[owner], &sender_queue, 4096, limits,)
            .0
            .map(|(instance, _, _)| instance),
        None,
        "native command release cannot mint same-incarnation Product recovery authority",
    );

    controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: pending_bytes as u64,
        }],
        Instant::now(),
    );
    assert_eq!(controller.accepted_reinjected_data_bytes(target), 0);
    assert_eq!(
        controller
            .reinjection_path_snapshot(&context, &remotes, &[owner], &sender_queue, 4096, limits,)
            .0
            .map(|(instance, _, _)| instance),
        Some(target),
        "Data ACK releases the exact Product repair debt and restores target service",
    );
}

#[tokio::test]
async fn direct_request_recovery_admission_follows_the_current_lane() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10341?initial-srtt-s=0.08&initial-rate-mbps=100",
        "tcp://127.0.0.1:10342?initial-srtt-s=0.005&initial-rate-mbps=1000&allow-bulk=false",
        "tcp://127.0.0.1:10343?initial-srtt-s=0.04&initial-rate-mbps=200",
    ]);
    let stream_id = StreamId(233);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (regular_commands, mut regular_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, regular_commands));
    let regular = remotes.paths[1].instance();
    let (backup_commands, mut backup_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, backup_commands));
    let backup = remotes.paths[2].instance();
    for receivers in [
        &mut owner_receivers,
        &mut regular_receivers,
        &mut backup_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, regular, backup] {
        context.install_relay_path_instance_for_test(instance);
    }
    for instance in [regular, backup] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    assert!(context.update_relay_path_usage_for_test(backup, 1, PathUsage::Backup));

    let limits = context.mux_limits;
    let controller = RequestMultipathController::new(stream_id);
    let sender_queue = ReliableRelaySenderQueue::default();
    for (lane, expected) in [
        (TrafficClass::Latency, regular),
        (TrafficClass::Throughput, backup),
        (TrafficClass::Latency, regular),
    ] {
        remotes.set_lane(lane);
        let (target, _) = controller.reinjection_path_snapshot(
            &context,
            &remotes,
            &[owner],
            &sender_queue,
            4096,
            limits,
        );
        assert_eq!(
            target.map(|(instance, _, _)| instance),
            Some(expected),
            "{lane:?}"
        );
    }
}

#[tokio::test]
async fn request_recovery_target_selection_captures_one_coherent_observation() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10341?initial-srtt-s=0.08&initial-rate-mbps=100",
        "tcp://127.0.0.1:10342?initial-srtt-s=0.005&initial-rate-mbps=1000",
        "tcp://127.0.0.1:10343?initial-srtt-s=0.04&initial-rate-mbps=200",
    ]);
    let stream_id = StreamId(233);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (regular_commands, mut regular_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, regular_commands));
    let regular = remotes.paths[1].instance();
    let (backup_commands, mut backup_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, backup_commands));
    let backup = remotes.paths[2].instance();
    for receivers in [
        &mut owner_receivers,
        &mut regular_receivers,
        &mut backup_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, regular, backup] {
        context.install_relay_path_instance_for_test(instance);
    }
    for instance in [regular, backup] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }
    assert!(context.update_relay_path_usage_for_test(backup, 1, PathUsage::Backup));

    let limits = context.mux_limits;
    let mut controller = RequestMultipathController::new(stream_id);
    let sender_queue = ReliableRelaySenderQueue::default();
    let ((excluded_target, excluded_exhausted), excluded_captures) =
        count_request_relay_scheduling_captures(|| {
            controller.reinjection_path_snapshot(
                &context,
                &remotes,
                &[owner, regular, backup],
                &sender_queue,
                4096,
                limits,
            )
        });
    assert!(excluded_target.is_none() && !excluded_exhausted);
    assert_eq!(excluded_captures, 0, "excluded paths need no observation");
    let target_snapshots = [regular, backup].map(|instance| {
        let path = remotes
            .paths
            .iter()
            .find(|path| path.instance() == instance)
            .expect("exact attached target");
        assert!(path.stream.product_admission_active());
        assert!(path.stream.has_reinjection_slot());
        let snapshot = controller
            .request_reinjection_target_snapshot(&context, &remotes, path)
            .expect("real installed path exposes Product repair authority");
        assert!(snapshot.data_level_limit_bytes > 0);
        snapshot
    });
    assert!(!scheduler::path_is_backup(target_snapshots[0]));
    assert!(scheduler::path_is_backup(target_snapshots[1]));

    let ((positive, positive_exhausted), positive_captures) =
        count_request_relay_scheduling_captures(|| {
            controller.reinjection_path_snapshot(
                &context,
                &remotes,
                &[owner],
                &sender_queue,
                4096,
                limits,
            )
        });
    assert_eq!(positive.map(|(instance, _, _)| instance), Some(regular));
    assert!(!positive_exhausted);

    // Use the same exact accepted-copy ledger/accounting as the neighboring
    // reserve controls. Native queue readiness alone must not erase this debt.
    let occupied_bytes = target_snapshots.map(|snapshot| {
        reliable_product_recovery_window_bytes(Some(snapshot), TrafficClass::Throughput, limits)
            .max(
                adaptive_reliable_relay_reinjection_bytes(
                    Some(snapshot),
                    TrafficClass::Throughput,
                    limits,
                )
                .max(reliable_bulk_carrier_feed_quantum_bytes(limits)),
            )
    });
    let original = data_frame(stream_id, 0, occupied_bytes[0].max(occupied_bytes[1]));
    controller.record_original_frame_for_test(owner, &original);
    controller
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(
            regular,
            &data_frame(stream_id, 0, occupied_bytes[0]),
            Duration::from_secs(60),
        );
    assert_eq!(
        controller.accepted_reinjected_data_bytes(regular),
        occupied_bytes[0]
    );
    let ((fallback, fallback_exhausted), fallback_captures) =
        count_request_relay_scheduling_captures(|| {
            controller.reinjection_path_snapshot(
                &context,
                &remotes,
                &[owner],
                &sender_queue,
                4096,
                limits,
            )
        });
    assert_eq!(fallback.map(|(instance, _, _)| instance), Some(backup));
    assert!(
        !fallback_exhausted,
        "an eligible Backup must retain independent service"
    );

    controller
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(
            backup,
            &data_frame(stream_id, 0, occupied_bytes[1]),
            Duration::from_secs(60),
        );
    assert_eq!(
        controller.accepted_reinjected_data_bytes(backup),
        occupied_bytes[1]
    );
    let ((blocked, exhausted), blocked_captures) = count_request_relay_scheduling_captures(|| {
        controller.reinjection_path_snapshot(
            &context,
            &remotes,
            &[owner],
            &sender_queue,
            4096,
            limits,
        )
    });
    assert!(
        blocked.is_none() && exhausted,
        "all exact target reserves are occupied"
    );

    // Counts full scheduling captures in this actual selector, not wall time,
    // individual native reads, ledger work, or later fresh Apply validation.
    // All semantic controls above must pass before the intended work RED.
    assert_eq!(
        (positive_captures, fallback_captures, blocked_captures),
        (1, 1, 1),
        "one selector invocation must share its observation across candidates and Regular/Backup passes",
    );
}

#[tokio::test]
async fn request_recovery_skips_exhausted_fast_target_for_free_second_target() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10311?initial-srtt-s=0.08&initial-rate-mbps=100",
        "tcp://127.0.0.1:10312?initial-srtt-s=0.005&initial-rate-mbps=1000",
        "tcp://127.0.0.1:10313?initial-srtt-s=0.04&initial-rate-mbps=200",
    ]);
    let stream_id = StreamId(231);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (fast_commands, mut fast_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, fast_commands));
    let fast = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("fast recovery target")
        .instance();
    let (free_commands, mut free_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, free_commands));
    let free = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 2)
        .expect("free second target")
        .instance();
    for receivers in [
        &mut owner_receivers,
        &mut fast_receivers,
        &mut free_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, fast, free] {
        context.install_relay_path_instance_for_test(instance);
    }
    for instance in [fast, free] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }

    let limits = context.mux_limits;
    let mut controller = RequestMultipathController::new(stream_id);
    let sender_queue = ReliableRelaySenderQueue::default();
    let fast_path = remotes
        .paths
        .iter()
        .find(|path| path.instance() == fast)
        .expect("fast recovery target path");
    let fast_snapshot = controller
        .request_reinjection_target_snapshot(&context, &remotes, fast_path)
        .expect("fast target must publish exact Product authority");
    assert!(fast_snapshot.data_level_limit_bytes > 0);
    assert_eq!(
        controller
            .reinjection_path_snapshot(&context, &remotes, &[owner], &sender_queue, 4096, limits,)
            .0
            .map(|(instance, _, _)| instance),
        Some(fast),
        "the fixture's fastest target must win before its service is consumed",
    );
    let occupied_bytes = reliable_product_recovery_window_bytes(
        Some(fast_snapshot),
        TrafficClass::Throughput,
        limits,
    )
    .max(
        adaptive_reliable_relay_reinjection_bytes(
            Some(fast_snapshot),
            TrafficClass::Throughput,
            limits,
        )
        .max(reliable_bulk_carrier_feed_quantum_bytes(limits)),
    );
    let repair = data_frame(stream_id, 0, occupied_bytes);
    controller.record_original_frame_for_test(owner, &repair);
    controller
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(
            fast,
            &repair,
            Duration::from_secs(60),
        );

    assert_eq!(
        controller
            .reinjection_path_snapshot(&context, &remotes, &[owner], &sender_queue, 4096, limits,)
            .0
            .map(|(instance, _, _)| instance),
        Some(free),
        "stale/failure recovery must skip a faster target whose service window is exhausted",
    );
    let persistent_gap = data_frame(stream_id, occupied_bytes as u64, 4096);
    controller.record_original_frame_for_test(owner, &persistent_gap);
    let persistent = controller.data_ack_gap_reinjection_service_model(
        &context,
        &remotes,
        &persistent_gap,
        TrafficClass::Throughput,
        &sender_queue,
        4096,
        limits,
    );
    assert_eq!(
        persistent
            .reinjection_target
            .map(|(target, _)| target.instance),
        Some(free),
        "persistent ACK-gap recovery must make the same target-service decision",
    );
}

#[tokio::test]
async fn bound_request_repair_consumes_only_its_exact_targets_emergency_reserve() {
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10321?initial-srtt-s=0.05&initial-rate-mbps=100",
        "tcp://127.0.0.1:10322?initial-srtt-s=0.01&initial-rate-mbps=500",
        "tcp://127.0.0.1:10323?initial-srtt-s=0.02&initial-rate-mbps=300",
    ]);
    let stream_id = StreamId(232);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (first_commands, mut first_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, first_commands));
    let first = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("first recovery target")
        .instance();
    let (second_commands, mut second_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, second_commands));
    let second = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 2)
        .expect("second recovery target")
        .instance();
    for receivers in [
        &mut owner_receivers,
        &mut first_receivers,
        &mut second_receivers,
    ] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, first, second] {
        context.install_relay_path_instance_for_test(instance);
    }
    for instance in [first, second] {
        seed_client_bulk_evidence_for_test(&context, instance);
    }

    let limits = context.mux_limits;
    let mut controller = RequestMultipathController::new(stream_id);
    let first_path = remotes
        .paths
        .iter()
        .find(|path| path.instance() == first)
        .expect("first exact target path");
    let second_path = remotes
        .paths
        .iter()
        .find(|path| path.instance() == second)
        .expect("second exact target path");
    let first_snapshot = controller
        .request_reinjection_target_snapshot(&context, &remotes, first_path)
        .expect("first target must publish exact Product authority");
    let second_snapshot = controller
        .request_reinjection_target_snapshot(&context, &remotes, second_path)
        .expect("second target must publish exact Product authority");
    let first_window = reliable_product_recovery_window_bytes(
        Some(first_snapshot),
        TrafficClass::Throughput,
        limits,
    );
    let second_window = reliable_product_recovery_window_bytes(
        Some(second_snapshot),
        TrafficClass::Throughput,
        limits,
    );
    assert_eq!(
        first_window, second_window,
        "the configured path-flight cap makes both ordinary windows identical",
    );
    let emergency_quantum = adaptive_reliable_relay_reinjection_bytes(
        Some(first_snapshot),
        TrafficClass::Throughput,
        limits,
    )
    .max(reliable_bulk_carrier_feed_quantum_bytes(limits));

    let mut sender_queue = ReliableRelaySenderQueue::default();
    let first_original = data_frame(stream_id, 0, first_window);
    let repair = data_frame(stream_id, first_window as u64, emergency_quantum);
    sender_queue.push_critical_reinjection_with_cause(
        repair.clone(),
        RelaySendCause::ClientPathFailureReinjection(ClientReinjectionOutputIdentity {
            instance: first,
        }),
    );
    let (_, queued_front) = sender_queue.front().expect("bound repair queue front");
    let ReliableRelayQueuedWorkKind::Reinjection { cause, .. } = queued_front.kind else {
        panic!("critical bound repair must remain at the queue front");
    };
    assert_eq!(
        cause.client_target(),
        Some(first),
        "request recovery stores an exact target before carrier dispatch",
    );

    controller.record_original_frame_for_test(first, &first_original);
    controller.record_original_frame_for_test(owner, &repair);
    let selected = controller
        .reinjection_path_snapshot(
            &context,
            &remotes,
            &[owner],
            &sender_queue,
            limits.max_repair_bytes,
            limits,
        )
        .0
        .map(|(instance, _, _)| instance);
    assert_eq!(
        selected,
        Some(second),
        "a queued quantum bound to target A consumes only A's exact emergency reserve; target B retains its independent reserve",
    );
    let persistent = controller.data_ack_gap_reinjection_service_model(
        &context,
        &remotes,
        &repair,
        TrafficClass::Throughput,
        &sender_queue,
        limits.max_repair_bytes,
        limits,
    );
    assert_eq!(
        persistent
            .reinjection_target
            .map(|(target, _)| target.instance),
        Some(second),
        "persistent-gap selection must use the same exact-target queue view as failure recovery",
    );
}

#[tokio::test]
async fn direct_request_recovery_full_target_preserves_independent_range_service() {
    use super::super::{ClientQueuedDispatch, RequestSenderService};

    let stream_id = StreamId(398);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10401",
        "tcp://127.0.0.1:10402",
        "tcp://127.0.0.1:10403",
    ]);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (c_commands, mut c_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, c_commands.clone()));
    let c = remotes.paths[1].instance();
    let (d_commands, mut d_receivers) = reliable_path_command_channels(1);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 2, d_commands.clone()));
    let d = remotes.paths[2].instance();
    for receivers in [&mut owner_receivers, &mut c_receivers, &mut d_receivers] {
        consume_client_path_proof_for_test(receivers);
    }
    for instance in [owner, c, d] {
        context.install_relay_path_instance_for_test(instance);
    }

    let q = 4096;
    let mut send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
    let original = send_stream
        .send_data(Bytes::from(vec![0x5a; 2 * q]))
        .expect("one actual cache chunk spans both recovery ranges");
    let mut sender = RequestSenderService::new(stream_id);
    sender.record_original_frame_for_test(owner, &original);
    let first = data_frame(stream_id, 0, q);
    let second = data_frame(stream_id, q as u64, q);
    let (_, deadline) = sender
        .multipath
        .request
        .flights
        .record_reinjection_frame_instance_with_suppression_interval(d, &first, Duration::ZERO);
    assert!(deadline.is_some_and(|deadline| deadline <= Instant::now()));
    assert!(sender.multipath.mark_path_stale(owner));
    let cause = RelaySendCause::StalePathReinjection(owner);
    assert!(
        sender
            .multipath
            .reinjection_avoid_instances(&first, cause, &remotes)
            .contains(&d),
        "expiry does not vacate D's exact ownership of the first range"
    );
    assert!(
        !sender
            .multipath
            .reinjection_avoid_instances(&second, cause, &remotes)
            .contains(&d),
        "D remains independently eligible for the disjoint second range"
    );
    let queue = ReliableRelaySenderQueue::default();
    let selected = sender
        .multipath
        .reinjection_path_snapshot(
            &context,
            &remotes,
            &[owner, d],
            &queue,
            send_stream.reinjection_bytes(),
            context.mux_limits,
        )
        .0
        .expect("C has actual Product repair authority before native capacity is consumed");
    assert_eq!(selected.0, c);
    assert!(selected.2 >= q);
    c_commands
        .try_enqueue_reinjection_frame(data_frame(StreamId(998), 0, q), TrafficClass::Throughput)
        .expect("fill the actual one-slot C repair command lane");
    assert!(!c_commands.has_reinjection_slot());
    assert!(d_commands.has_reinjection_slot());
    assert!(matches!(
        c_commands.try_enqueue_reinjection_frame(first.clone(), TrafficClass::Throughput),
        Err(RuntimeError::SenderServiceBlocked)
    ));

    // Before testing the disjoint D opportunity, occupy BOTH physical
    // repair lanes. Neither a different offset nor Product credit can
    // make a full command queue a candidate for an immediate publication.
    d_commands
        .try_enqueue_reinjection_frame(data_frame(StreamId(999), 0, q), TrafficClass::Throughput)
        .expect("fill the other repair lane");
    let mut blocked = sender.collect_request_path_recovery(&remotes, &queue);
    assert!(
        blocked.ranges.len() > 1,
        "the D copy splits the owner's range"
    );
    let (result, captures) = count_request_relay_scheduling_captures(|| {
        sender.dispatch_next_request_path_recovery(
            &mut blocked,
            &context,
            &mut remotes,
            &send_stream,
            &queue,
        )
    });
    assert!(result.unwrap().is_none());
    assert!(blocked.blocked_for_carrier_capacity);
    assert!(!blocked.has_pending());
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(c), 0);
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(d), q);
    assert_eq!(
        captures, 0,
        "a full repair lane cannot use a scheduling observation"
    );
    let held = try_recv_reliable_path_command(&mut d_receivers).expect("D still owns the filler");
    d_receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&held));

    let mut batch = sender.collect_request_path_recovery(&remotes, &queue);
    let dispatch = sender
        .dispatch_next_request_path_recovery(
            &mut batch,
            &context,
            &mut remotes,
            &send_stream,
            &queue,
        )
        .expect("C backpressure must not become an attachment failure");
    assert!(matches!(
        dispatch,
        Some(ClientQueuedDispatch::Reinjection { payload_bytes, .. }) if payload_bytes == q
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut d_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: actual, offset, payload,
        })) if actual == stream_id && offset == q as u64 && payload.len() == q
    ));
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(c), 0);
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(d), 2 * q);
    assert!(
        queue.is_empty(),
        "structural obligations never become provisional payload debt"
    );
    assert!(try_recv_reliable_path_command(&mut owner_receivers).is_none());

    let filler =
        try_recv_reliable_path_command(&mut c_receivers).expect("C retains only its filler");
    assert!(matches!(
        &filler,
        ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: StreamId(998),
            ..
        })
    ));
    c_receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&filler));
    assert!(c_commands.has_reinjection_slot());
    // A new capacity observation restores the lower range; the exhausted
    // transient cursor must not permanently lose it or await the suffix ACK.
    let mut batch = sender.collect_request_path_recovery(&remotes, &queue);
    assert!(matches!(
        sender
            .dispatch_next_request_path_recovery(
                &mut batch,
                &context,
                &mut remotes,
                &send_stream,
                &queue,
            )
            .expect("released C command capacity can serve the retained lower range"),
        Some(ClientQueuedDispatch::Reinjection { payload_bytes, .. }) if payload_bytes == q
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut c_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: actual, offset: 0, payload,
        })) if actual == stream_id && payload.len() == q
    ));
}

#[tokio::test]
async fn direct_request_recovery_apply_charges_unrelated_queued_front() {
    use super::super::{RequestReinjectionQueueContext, RequestSenderService};
    use crate::model::admission::ReliableDataAckFrontierState;
    use crate::model::work::{
        ReliableReinjectionTargetWork, reliable_reinjection_service_limit_bytes,
    };

    let stream_id = StreamId(399);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10411?initial-srtt-s=0.05&initial-rate-mbps=100",
        "tcp://127.0.0.1:10412?initial-srtt-s=0.01&initial-rate-mbps=500",
    ]);
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (target_commands, mut target_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        1,
        target_commands.clone(),
    ));
    let target = remotes.paths[1].instance();
    consume_client_path_proof_for_test(&mut owner_receivers);
    consume_client_path_proof_for_test(&mut target_receivers);
    for instance in [owner, target] {
        context.install_relay_path_instance_for_test(instance);
    }
    seed_client_bulk_evidence_for_test(&context, target);
    let limits = context.mux_limits;
    let mut sender = RequestSenderService::new(stream_id);
    let snapshot = sender
        .multipath
        .request_reinjection_target_snapshot(&context, &remotes, &remotes.paths[1])
        .expect("exact target Product authority");
    let ordinary_window =
        reliable_product_recovery_window_bytes(Some(snapshot), TrafficClass::Throughput, limits);
    let reserve =
        adaptive_reliable_relay_reinjection_bytes(Some(snapshot), TrafficClass::Throughput, limits)
            .max(reliable_bulk_carrier_feed_quantum_bytes(limits));
    let q = 4096.min(reserve);
    assert!(q > 0);
    let mut send_stream = ReliableSendStream::new(stream_id, limits);
    let direct = send_stream
        .send_data(Bytes::from(vec![0x5a; q]))
        .expect("actual retained direct-recovery source");
    let queued = send_stream
        .send_data(Bytes::from(vec![0x5a; reserve]))
        .expect("actual disjoint retained queued-repair source");
    sender.record_original_frame_for_test(owner, &direct);
    sender.record_original_frame_for_test(owner, &queued);
    // Reuse the existing exact-flight/emergency-reserve fixture. This tests
    // admission from that ledger, not a full mux/native saturation history.
    sender.record_original_frame_for_test(
        target,
        &data_frame(stream_id, send_stream.next_offset(), ordinary_window),
    );
    assert!(sender.multipath.mark_path_stale(owner));
    let target_identity = ClientReinjectionOutputIdentity { instance: target };
    let mut queue = ReliableRelaySenderQueue::default();
    queue.push_critical_reinjection_with_cause(
        queued,
        RelaySendCause::CompletionTailReinjection(target_identity),
    );
    assert!(!queue.has_queued_reinjection_overlap(&direct));
    assert_eq!(
        queue.request_target_queued_reinjection_bytes(target, false),
        reserve
    );
    assert_eq!(
        queue.request_target_queued_reinjection_bytes(target, true),
        0
    );
    let snapshot = sender
        .multipath
        .request_reinjection_target_snapshot(&context, &remotes, &remotes.paths[1])
        .expect("saturated Original flight retains its exact emergency authority");
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(snapshot), reserve, 0),
            q,
            limits,
        ),
        0
    );
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(snapshot), 0, 0),
            q,
            limits,
        ),
        q
    );
    assert!(target_commands.has_reinjection_slot());

    let mut batch = sender.collect_request_path_recovery(&remotes, &queue);
    assert!(
        sender
            .dispatch_next_request_path_recovery(
                &mut batch,
                &context,
                &mut remotes,
                &send_stream,
                &queue,
            )
            .expect("exhausted repair authority is retained, not a closed session")
            .is_none()
    );
    let cause = RelaySendCause::ClientStalePathReinjection {
        owner,
        target: target_identity,
    };
    let reserved = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed_reservation = reserved.clone();
    sender.set_after_frame_reservation_for_test(move || {
        observed_reservation.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    assert!(matches!(
        sender.send_frame_at_frontier(
            &context,
            &mut remotes,
            direct.clone(),
            cause,
            Some(TrafficClass::Throughput),
            ReliableDataAckFrontierState::Live,
            Some(RequestReinjectionQueueContext {
                queue: &queue,
                exclude_front: false
            }),
        ),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    assert!(
        reserved.load(std::sync::atomic::Ordering::SeqCst),
        "the negative control reaches post-native-reservation Apply, not only target selection"
    );
    assert!(try_recv_reliable_path_command(&mut target_receivers).is_none());
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(target), 0);
    assert_eq!(
        queue.request_target_queued_reinjection_bytes(target, false),
        reserve
    );
    assert!(target_commands.has_reinjection_slot());

    queue
        .commit_front()
        .expect("remove only the unrelated provisional intent for the control");
    let outcome = sender
        .send_frame_at_frontier(
            &context,
            &mut remotes,
            direct,
            cause,
            Some(TrafficClass::Throughput),
            ReliableDataAckFrontierState::Live,
            Some(RequestReinjectionQueueContext {
                queue: &queue,
                exclude_front: false,
            }),
        )
        .expect("identical direct Apply succeeds once that reserve is genuinely free");
    assert!(outcome.accepted_copy_deadline.is_some());
    assert_eq!(sender.multipath.accepted_reinjected_data_bytes(target), q);
    assert!(matches!(
        try_recv_reliable_path_command(&mut target_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: actual, offset: 0, payload,
        })) if actual == stream_id && payload.len() == q
    ));
}

#[tokio::test]
async fn committed_request_recovery_copy_survives_target_drain_until_retry_deadline() {
    let stream_id = StreamId(22);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10251",
        "quic://127.0.0.1:10252",
        "tcp://127.0.0.1:10253",
    ]);
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    let owner = remotes.paths[0].instance();
    let (copy_commands, _copy_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream_with_underlay(
        stream_id,
        UnderlayProtocol::Udp,
        0,
        copy_commands.clone(),
    ));
    let copy = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Udp)
        .expect("QUIC recovery copy")
        .instance();
    let (survivor_commands, _survivor_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, survivor_commands));
    let survivor = remotes
        .paths
        .iter()
        .find(|path| path.key().underlay == UnderlayProtocol::Tcp && path.key().index == 1)
        .expect("TCP recovery survivor")
        .instance();
    for instance in [owner, copy, survivor] {
        context.install_relay_path_instance_for_test(instance);
    }
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .flights
        .record_original_frame_instance(owner, &frame);
    controller
        .request
        .flights
        .record_reinjection_frame_instance(copy, &frame);
    assert!(controller.mark_path_stale(owner));

    copy_commands.begin_path_drain();
    let recovery = controller.path_recovery_state(&remotes, owner);
    assert!(
        recovery.uncovered_ranges.is_empty(),
        "an already-committed request copy remains transport-owned during ordered drain",
    );
    assert!(
        recovery.retry_deadline.is_some(),
        "the committed request copy suppresses only until its bounded retry deadline",
    );

    drop(remotes.remove_path_instance(copy));
    assert_eq!(
        controller
            .path_recovery_state(&remotes, owner)
            .uncovered_ranges,
        vec![OffsetRange {
            start: 0,
            end: 4096,
        }],
        "exact detach revokes the old copy while the healthy survivor makes recovery ready",
    );
}

#[tokio::test]
async fn missing_owner_detection_is_fenced_by_attachment_instance() {
    let context = client_test_context_with_paths(&["tcp://127.0.0.1:10251"]);
    let stream_id = StreamId(31);
    let (first_commands, _first_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, first_commands), 8);
    let old_instance = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(old_instance);
    let frame = data_frame(stream_id, 0, 4096);
    let mut controller = RequestMultipathController::new(stream_id);
    controller
        .request
        .flights
        .record_original_frame_instance(old_instance, &frame);
    let original_assignment_at = controller
        .request
        .flights
        .unique_original_sent_at_for_frame(&frame)
        .expect("original request assignment epoch");

    drop(remotes.remove_path_instance(old_instance));
    let (replacement_commands, _replacement_receivers) = reliable_path_command_channels(8);
    remotes.attach(opened_test_relay_stream(stream_id, 0, replacement_commands));
    let replacement = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(replacement);
    assert_eq!(replacement.key, old_instance.key);
    assert_ne!(replacement, old_instance);
    let observation = controller.data_ack_gap_reinjection_model(
        &context,
        &remotes,
        &frame,
        TrafficClass::Throughput,
    );
    assert!(
        observation.original_path_timing.is_none(),
        "a replacement attachment cannot lend path timing to the prior instance's Data ACK gap"
    );
    assert_eq!(
        observation.original_assignment_at,
        Some(original_assignment_at),
        "Data ACK recovery retains the exact original assignment epoch across attachment replacement",
    );

    assert_eq!(
        controller.request_recovery_original_paths(&remotes),
        vec![old_instance]
    );
    assert_eq!(
        controller
            .path_recovery_state(&remotes, old_instance)
            .uncovered_ranges,
        vec![OffsetRange {
            start: 0,
            end: 4096,
        }],
        "failure makes the exact unresolved original range immediately recoverable"
    );

    controller
        .request
        .flights
        .record_reinjection_frame_instance(replacement, &frame);
    let current_recovery = controller.path_recovery_state(&remotes, old_instance);
    assert!(current_recovery.uncovered_ranges.is_empty());
    assert!(current_recovery.retry_deadline.is_some());

    controller
        .request
        .flights
        .age_reinjected_flights_for_test(Duration::from_secs(2));
    assert_eq!(
        controller
            .path_recovery_state(&remotes, old_instance)
            .uncovered_ranges,
        vec![OffsetRange {
            start: 0,
            end: 4096,
        }],
        "an unresolved failed-owner range becomes eligible after its recovery interval"
    );

    controller.release_all(&context);
}

async fn commit_request_rate_cohort(
    sender: &mut crate::runtime::sender::request::RequestSenderService,
    context: &ClientPathContext,
    remotes: &mut ReliableRelayRemoteSet,
    receivers: &mut crate::runtime::path::commands::ReliablePathCommandReceivers,
    range: OffsetRange,
) {
    let stream_id = remotes.stream_id();
    let quantum = crate::model::capacity::reliable_relay_buffer_len(context.mux_limits);
    let mut offset = range.start;
    while offset < range.end {
        let bytes = quantum.min((range.end - offset) as usize);
        sender
            .send_frame(
                context,
                remotes,
                data_frame(stream_id, offset, bytes),
                RelaySendCause::StreamData,
                Some(TrafficClass::Throughput),
            )
            .expect("ordinary planning, exact admission, reservation and Product commit succeed");
        loop {
            match try_recv_reliable_path_command(receivers) {
                Some(ReliablePathCommand::SendFrame(Frame::PathProofData {
                    path_id,
                    proof_id,
                    payload,
                })) => {
                    assert_eq!(path_id, PathId(0));
                    assert_eq!(Some(proof_id), remotes.paths[0].path_proof_id);
                    assert!(!payload.is_empty());
                    continue;
                }
                Some(ReliablePathCommand::SendFrame(Frame::StreamData {
                    stream_id: published_stream,
                    offset: published_offset,
                    payload,
                })) => {
                    assert_eq!(published_stream, stream_id);
                    assert_eq!(published_offset, offset);
                    assert_eq!(payload.len(), bytes);
                    break;
                }
                Some(ReliablePathCommand::SendFrame(frame)) => {
                    panic!("expected committed Product or attachment proof, got {frame:?}")
                }
                Some(_) => panic!("unexpected non-frame command"),
                None => panic!("committed Product frame was not published"),
            }
        }
        offset += bytes as u64;
    }
}

async fn retained_completion_tail_after_positive_ack(aligned_horizon: bool) {
    use crate::mux::stream::ReliableRecvStream;
    use crate::runtime::relay::io::{
        AuthoritativeStreamAckSnapshot, begin_reliable_stream_ack,
        update_reinjection_authoritative_ack_snapshot,
    };
    use crate::runtime::sender::request::RequestSenderService;

    let stream_id = StreamId(395);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10395?initial-srtt-s=0.02",
        "tcp://127.0.0.1:10396?initial-srtt-s=0.02",
    ]);
    let limits = context.mux_limits;
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    consume_client_path_proof_for_test(&mut owner_receivers);
    let owner = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(owner);
    context.mark_tcp_path_open_success(0, Duration::from_millis(20), TrafficClass::Throughput);

    // Three small equal cache chunks isolate H < F < N without changing any
    // resource bound; their total also fits the existing startup allowance.
    let unit = 4096;
    let mut send_stream = ReliableSendStream::new(stream_id, limits);
    let mut sender = RequestSenderService::new(stream_id);
    let mut originals = Vec::new();
    for _ in 0..3 {
        let frame = send_stream
            .send_data(Bytes::from(vec![0x5a; unit]))
            .expect("source bytes enter the real retransmission cache");
        let (start, end, _) =
            reliable_stream_frame_extent(&frame).expect("cached OriginalData extent");
        commit_request_rate_cohort(
            &mut sender,
            &context,
            &mut remotes,
            &mut owner_receivers,
            OffsetRange { start, end },
        )
        .await;
        originals.push(frame);
    }
    assert_eq!(
        sender
            .multipath
            .request
            .flights
            .original_data_in_flight_bytes(owner),
        (3 * unit) as u64,
        "ordinary publication, not an injected flight, owns every cached byte",
    );

    let mut receiver = ReliableRecvStream::new(stream_id, limits);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    for (index, original) in originals.iter().take(2).enumerate() {
        let Frame::StreamData {
            offset, payload, ..
        } = original
        else {
            panic!("expected OriginalData");
        };
        let received = receiver
            .receive_data(*offset, payload.clone())
            .expect("receiver accepts the exact committed prefix");
        assert_eq!(
            received.delivered.iter().map(Bytes::len).sum::<usize>(),
            unit
        );
        let frames = if index == 0 || aligned_horizon {
            receiver.ack_frames()
        } else {
            let (start, end, _) =
                reliable_stream_frame_extent(original).expect("new positive receipt extent");
            vec![Frame::StreamAck {
                stream_id,
                scope_start: None,
                ranges: vec![OffsetRange { start, end }],
            }]
        };
        assert_eq!(frames.len(), 1);
        let Frame::StreamAck {
            scope_start,
            ranges,
            ..
        } = frames.into_iter().next().expect("one ACK publication")
        else {
            panic!("expected receiver-produced ACK");
        };
        assert_eq!(
            scope_start, None,
            "a received contiguous prefix carries no omission"
        );
        let ack = begin_reliable_stream_ack(&send_stream, scope_start, ranges)
            .expect("receiver ACK validates against actual assigned extent");
        let applied = sender
            .apply_request_product_ack(&context, &remotes, &mut send_stream, &ack)
            .expect("positive ACK releases exact cache and original ownership");
        assert_eq!(applied.mux.released_bytes, unit);
        update_reinjection_authoritative_ack_snapshot(&mut snapshot, &ack, &send_stream);
    }
    let frontier = send_stream.data_ack_frontier();
    assert_eq!(frontier, (2 * unit) as u64);
    assert!(
        snapshot.gaps().is_empty(),
        "neither cumulative prefixes nor positive deltas prove the unobserved tail missing"
    );
    assert_eq!(send_stream.reinjection_bytes(), unit);
    assert_eq!(
        sender
            .multipath
            .request
            .flights
            .original_data_in_flight_bytes(owner),
        unit as u64,
    );
    let retained = &originals[2];
    let (retained_start, retained_end, _) =
        reliable_stream_frame_extent(retained).expect("retained tail");
    assert_eq!(retained_start, frontier);
    assert_eq!(retained_end, send_stream.next_offset());
    let assigned_at = sender
        .multipath
        .request
        .flights
        .unique_original_sent_at_for_frame(retained)
        .expect("the unresolved tail retains its actual original commit clock");
    let owner_deadline = assigned_at
        + reliable_data_retransmission_interval(
            Some(owner.key.underlay),
            context.reliable_path_snapshot_for_instance(owner),
        );
    tokio::time::sleep_until(tokio::time::Instant::from_std(owner_deadline)).await;
    assert!(Instant::now() >= owner_deadline);

    // Attach after all original commits, so the owner is deterministic. Use
    // the existing measured-alternate fixture and prove its exact fallback
    // service before reaching the H/F regression assertion.
    let (target_commands, mut target_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, target_commands)),
        crate::runtime::stream::ReliableRelayAttachOutcome::Attached,
    );
    consume_client_path_proof_for_test(&mut target_receivers);
    let target = remotes
        .path_instance_for_key(RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 1,
        })
        .expect("distinct current fallback target");
    context.install_relay_path_instance_for_test(target);
    context.mark_tcp_path_open_success(1, Duration::from_millis(20), TrafficClass::Throughput);
    context.mark_relay_path_rate_sample_for_test(
        target.key,
        PathRateSample::new(64 * 1024, Duration::from_millis(20))
            .expect("existing measured target rate fixture"),
    );
    assert!(context.relay_path_instance_has_bulk_model_evidence(target));
    let mut queue = ReliableRelaySenderQueue::default();
    let eligible = sender
        .multipath
        .tail_reinjection_fallback_service_target_observation_for_extent(
            &context,
            &remotes,
            retained,
            TrafficClass::Throughput,
            &queue,
            send_stream.reinjection_bytes(),
            limits,
            unit,
            &[owner],
        )
        .target
        .expect("owner-independent alternate qualification and service are already valid");
    assert_eq!(eligible.identity.instance, target);
    assert!(eligible.service_limit_bytes >= unit);

    let outcome = sender.enqueue_retained_frontier_reinjection(
        &mut queue,
        &context,
        &remotes,
        &send_stream,
        TrafficClass::Throughput,
    );
    assert!(
        outcome.queued,
        "retained ownership survives positive-only ACK progress: cumulative={aligned_horizon} F={frontier} N={} outcome={outcome:?}",
        send_stream.next_offset(),
    );
    let (_, queued) = queue.pop_front().expect("exact retained-tail repair");
    assert!(matches!(
        queued.kind,
        ReliableRelayQueuedWorkKind::Reinjection {
            frame: Frame::StreamData { offset, payload, .. },
            cause: RelaySendCause::CompletionTailReinjection(identity),
        } if offset == frontier && payload.len() == unit && identity.instance == target
    ));
    assert!(queue.is_empty());
    assert!(
        snapshot.gaps().is_empty(),
        "recovery must not invent negative ACK authority"
    );
}

#[tokio::test]
async fn retained_completion_tail_survives_partial_ack_frontier_beyond_horizon() {
    retained_completion_tail_after_positive_ack(false).await;
}

#[tokio::test]
async fn retained_completion_tail_with_aligned_complete_ack_horizon_control() {
    retained_completion_tail_after_positive_ack(true).await;
}

#[tokio::test]
async fn active_request_retained_hole_recovers_after_partial_ack_beyond_horizon() {
    use crate::mux::stream::ReliableRecvStream;
    use crate::runtime::relay::io::{
        AuthoritativeStreamAckSnapshot, begin_reliable_stream_ack,
        update_reinjection_authoritative_ack_snapshot,
    };
    use crate::runtime::relay::request_retained_frontier_candidate;
    use crate::runtime::sender::request::RequestSenderService;

    let stream_id = StreamId(396);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10397?initial-srtt-s=0.02",
        "tcp://127.0.0.1:10398?initial-srtt-s=0.02",
    ]);
    let limits = context.mux_limits;
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, owner_commands), 8);
    consume_client_path_proof_for_test(&mut owner_receivers);
    let owner = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(owner);
    context.mark_tcp_path_open_success(0, Duration::from_millis(20), TrafficClass::Throughput);

    // Four equal chunks fit unchanged bootstrap credit and distinguish the
    // retained middle hole from an already positively acknowledged suffix.
    let unit = 2048;
    let mut send_stream = ReliableSendStream::new(stream_id, limits);
    let mut sender = RequestSenderService::new(stream_id);
    let mut originals = Vec::new();
    for _ in 0..4 {
        let frame = send_stream
            .send_data(Bytes::from(vec![0x5a; unit]))
            .expect("source commits real cached data without a FIN");
        let (start, end, _) = reliable_stream_frame_extent(&frame).expect("original extent");
        commit_request_rate_cohort(
            &mut sender,
            &context,
            &mut remotes,
            &mut owner_receivers,
            OffsetRange { start, end },
        )
        .await;
        originals.push(frame);
    }
    let mut receiver = ReliableRecvStream::new(stream_id, limits);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    for index in [0, 1, 3] {
        let Frame::StreamData {
            offset, payload, ..
        } = &originals[index]
        else {
            panic!("committed OriginalData");
        };
        receiver
            .receive_data(*offset, payload.clone())
            .expect("receiver accepts prefix or out-of-order suffix");
        let frames = if index == 0 {
            receiver.ack_frames()
        } else {
            vec![Frame::StreamAck {
                stream_id,
                scope_start: None,
                ranges: vec![OffsetRange {
                    start: *offset,
                    end: *offset + payload.len() as u64,
                }],
            }]
        };
        assert_eq!(frames.len(), 1);
        let Frame::StreamAck {
            scope_start,
            ranges,
            ..
        } = frames.into_iter().next().expect("receiver-produced ACK")
        else {
            panic!("StreamAck");
        };
        assert_eq!(scope_start, None);
        let ack = begin_reliable_stream_ack(&send_stream, scope_start, ranges)
            .expect("ACK validates against committed source extent");
        let applied = sender
            .apply_request_product_ack(&context, &remotes, &mut send_stream, &ack)
            .expect("positive receipt releases exact Product ownership");
        assert_eq!(applied.mux.released_bytes, unit);
        update_reinjection_authoritative_ack_snapshot(&mut snapshot, &ack, &send_stream);
    }
    let frontier = (2 * unit) as u64;
    assert!(snapshot.gaps().is_empty());
    assert_eq!(send_stream.data_ack_frontier(), frontier);
    assert_eq!(send_stream.next_offset(), (4 * unit) as u64);
    assert_eq!(send_stream.reinjection_bytes(), unit);
    assert_eq!(receiver.reorder_bytes(), unit);
    assert_eq!(
        sender
            .multipath
            .request
            .flights
            .original_data_in_flight_bytes(owner),
        unit as u64,
    );
    let retained = &originals[2];
    let assigned_at = sender
        .multipath
        .request
        .flights
        .unique_original_sent_at_for_frame(retained)
        .expect("the retained middle hole has its actual original owner clock");
    let owner_deadline = assigned_at
        + reliable_data_retransmission_interval(
            Some(owner.key.underlay),
            context.reliable_path_snapshot_for_instance(owner),
        );

    let (target_commands, mut target_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, target_commands)),
        crate::runtime::stream::ReliableRelayAttachOutcome::Attached,
    );
    consume_client_path_proof_for_test(&mut target_receivers);
    let target = remotes
        .path_instance_for_key(RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 1,
        })
        .expect("distinct current target");
    context.install_relay_path_instance_for_test(target);
    context.mark_tcp_path_open_success(1, Duration::from_millis(20), TrafficClass::Throughput);
    context.mark_relay_path_rate_sample_for_test(
        target.key,
        PathRateSample::new(64 * 1024, Duration::from_millis(20))
            .expect("existing measured-alternate fixture"),
    );
    assert!(context.relay_path_instance_has_bulk_model_evidence(target));
    // This is the same eligibility predicate used by the production actor;
    // source EOF/staging drain is not supplied as recovery authority. The
    // source still accepts further work, and this test has emitted no FIN.
    assert!(
        send_stream
            .prepare_data(Bytes::from_static(b"more source data"))
            .is_ok()
    );
    assert!(request_retained_frontier_candidate(&send_stream, &remotes));
    let mut queue = ReliableRelaySenderQueue::default();
    let eligible = sender
        .multipath
        .tail_reinjection_fallback_service_target_observation_for_extent(
            &context,
            &remotes,
            retained,
            TrafficClass::Throughput,
            &queue,
            send_stream.reinjection_bytes(),
            limits,
            unit,
            &[owner],
        )
        .target
        .expect("target qualification and exact service are not the rejection cause");
    assert_eq!(eligible.identity.instance, target);
    assert!(eligible.service_limit_bytes >= unit);
    assert!(
        Instant::now() < owner_deadline,
        "fixture must reach the fresh-owner control"
    );
    let fresh = sender.enqueue_retained_frontier_reinjection(
        &mut queue,
        &context,
        &remotes,
        &send_stream,
        TrafficClass::Throughput,
    );
    assert!(
        !fresh.queued,
        "positive ACK progress cannot age a fresh original"
    );
    assert!(queue.is_empty());

    tokio::time::sleep_until(tokio::time::Instant::from_std(owner_deadline)).await;
    assert!(Instant::now() >= owner_deadline);
    let due = sender.enqueue_retained_frontier_reinjection(
        &mut queue,
        &context,
        &remotes,
        &send_stream,
        TrafficClass::Throughput,
    );
    assert!(
        due.queued,
        "active H<F middle-hole recovery must not require source closure: {due:?}"
    );
    assert_eq!(queue.reinjection_bytes(), unit);
    let (_, queued) = queue.front().expect("one exact frontier repair");
    assert!(matches!(
        &queued.kind,
        ReliableRelayQueuedWorkKind::Reinjection {
            frame: Frame::StreamData { offset, payload, .. },
            cause: RelaySendCause::CompletionTailReinjection(identity),
        } if *offset == frontier && payload.len() == unit && identity.instance == target
    ));
    let duplicate = sender.enqueue_retained_frontier_reinjection(
        &mut queue,
        &context,
        &remotes,
        &send_stream,
        TrafficClass::Throughput,
    );
    assert!(!duplicate.queued);
    assert_eq!(
        queue.reinjection_bytes(),
        unit,
        "no queued copy or ACKed suffix duplication"
    );
    assert!(snapshot.gaps().is_empty());

    let Frame::StreamData {
        offset, payload, ..
    } = retained
    else {
        panic!("retained OriginalData");
    };
    receiver
        .receive_data(*offset, payload.clone())
        .expect("original or copy closes the hole");
    let frames = vec![Frame::StreamAck {
        stream_id,
        scope_start: None,
        ranges: vec![OffsetRange {
            start: *offset,
            end: *offset + payload.len() as u64,
        }],
    }];
    assert_eq!(frames.len(), 1);
    let Frame::StreamAck {
        scope_start,
        ranges,
        ..
    } = frames.into_iter().next().expect("hole ACK")
    else {
        panic!("StreamAck");
    };
    assert_eq!(scope_start, None);
    let ack =
        begin_reliable_stream_ack(&send_stream, scope_start, ranges).expect("hole ACK validates");
    let applied = sender
        .apply_request_product_ack(&context, &remotes, &mut send_stream, &ack)
        .expect("hole receipt releases final retained ownership");
    assert_eq!(applied.mux.released_bytes, unit);
    assert_eq!(
        queue.release_normalized_acked_reinjections(ack.ranges()),
        unit
    );
    update_reinjection_authoritative_ack_snapshot(&mut snapshot, &ack, &send_stream);
    assert_eq!(send_stream.data_ack_frontier(), send_stream.next_offset());
    assert_eq!(send_stream.reinjection_bytes(), 0);
    assert!(
        snapshot.gaps().is_empty(),
        "positive-only receipts do not create negative authority"
    );
    assert!(!request_retained_frontier_candidate(&send_stream, &remotes));
    let resolved = sender.enqueue_retained_frontier_reinjection(
        &mut queue,
        &context,
        &remotes,
        &send_stream,
        TrafficClass::Throughput,
    );
    assert!(!resolved.queued);
    assert!(queue.is_empty());
    assert!(
        send_stream
            .prepare_data(Bytes::from_static(b"source remains open"))
            .is_ok()
    );
}

#[tokio::test]
async fn tcp_prefix_alone_cannot_hold_an_unpriced_request() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::custody::CarrierCustody;
    let mut f = PreparedCompletionFixture::new();
    let frame = f
        .send_stream
        .send_data(Bytes::from(vec![0x5b; 4096]))
        .unwrap();
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    assert_eq!(
        reliable_stream_frame_extent(&frame),
        Some((4096, 8192, 4096))
    );
    assert_eq!(f.owner.key.underlay, UnderlayProtocol::Tcp);
    let lane = TrafficClass::Throughput;
    let now = Instant::now() + Duration::from_millis(50);
    let hold = |f: &PreparedCompletionFixture, now: Instant, waiting: usize| {
        f.sender.queued_repair_hold_until(
            &f.context,
            &f.remotes,
            range,
            None,
            crate::runtime::path::custody::QueuedRepair::new(lane, waiting, now),
        )
    };
    let progressing = |now: Instant| CarrierCustody {
        native_prefix: None,
        sent_bytes: 16_384,
        delivered_bytes: 4096,
        progress_at: Some(now - Duration::from_millis(1)),
        confirmed_marker_at: None,
        pace_bps: 100_000_000.0,
        min_rtt: Some(Duration::from_millis(10)),
        native_repair_at: None,
        sustained: true,
    };
    f.sender.multipath.record_marked_original_frame_for_test(
        f.owner,
        &frame,
        OrderedCarrierCustodyMark {
            instance: f.owner.path_instance_id,
            fifo_end: 8192,
        },
    );
    // Generic TCP progress has no authority over an unpriced repair.
    f.owner_receivers
        .publish_tcp_peer_service(f.owner.path_instance_id, None, progressing(now));
    assert_eq!(hold(&f, now, 4096), None);
    f.owner_receivers.publish_tcp_peer_service(
        f.owner.path_instance_id,
        None,
        CarrierCustody {
            delivered_bytes: 8192,
            ..progressing(now)
        },
    );
    assert_eq!(hold(&f, now, 0), None, "nor does delivered TCP custody");
}

/// Qualification ledger of one exact request attachment.
fn request_ledger(
    f: &PreparedCompletionFixture,
    instance: RelayPathInstance,
) -> crate::model::product_qualification::ProductQualificationInvariant {
    f.sender
        .multipath
        .request
        .path_states
        .get(instance)
        .expect("request path state")
        .product_qualification_invariant()
}

fn request_output_qualified(f: &PreparedCompletionFixture, instance: RelayPathInstance) -> bool {
    f.sender
        .multipath
        .request
        .path_states
        .get(instance)
        .is_some_and(|state| state.product_assignment_qualified())
}

/// Sends `bytes` of new stream data in quanta of at most 64 KiB and records
/// each quantum as tagged OriginalData owned by `instance`.
fn send_tagged_originals(
    f: &mut PreparedCompletionFixture,
    instance: RelayPathInstance,
    bytes: u64,
) -> OffsetRange {
    let limits = f.context.mux_limits;
    let start = f.send_stream.next_offset();
    let end = start + bytes;
    while f.send_stream.next_offset() < end {
        let quantum = (end - f.send_stream.next_offset()).min(65_536) as usize;
        let frame = f
            .send_stream
            .send_data(Bytes::from(vec![0x5a; quantum]))
            .expect("stream credit covers the test data");
        f.sender
            .multipath
            .record_original_frame_with_qualification(instance, &frame, true, limits)
            .expect("OriginalData satisfies qualification admission");
    }
    OffsetRange { start, end }
}

/// Next requalification probe published to one carrier. Attachment proof
/// refreshes that precede it are consumed.
fn next_requalification_probe(
    receivers: &mut crate::runtime::path::commands::ReliablePathCommandReceivers,
) -> Option<StreamRequalificationProbe> {
    loop {
        let command = try_recv_reliable_path_command(receivers)?;
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        match command {
            ReliablePathCommand::SendFrame(Frame::StreamRequalifyData {
                probe_id,
                offset,
                payload,
                ..
            }) => {
                return Some(StreamRequalificationProbe {
                    id: probe_id,
                    offset,
                    payload_bytes: payload.len() as u32,
                });
            }
            ReliablePathCommand::SendFrame(Frame::PathProofData { .. }) => {}
            _ => return None,
        }
    }
}

#[tokio::test]
async fn request_competing_copies_never_withdraw_or_credit_the_original_owner() {
    // The withdrawn failed-trial rule changed its answer at `V = F / 2`. The
    // amount of unique feedback applied before the copies must not matter any
    // more, on either side of that boundary.
    for verified in [0_u64, 65_536, 131_071, 131_072] {
        let mut f = PreparedCompletionFixture::new();
        let floor = reliable_path_startup_sample_limit_bytes(f.context.mux_limits);
        assert_eq!(floor, 262_144);
        let stream_id = f.sender.multipath.stream_id;
        let owner = f.owner;
        let alternate = f.target;
        f.sender
            .multipath
            .request
            .path_states
            .qualify_product_assignment_for_test(alternate);

        // The fixture's owner already holds 0..4096. Extend its
        // unacknowledged originals to exactly the floor.
        send_tagged_originals(&mut f, owner, floor - 4096);
        let admitted = request_ledger(&f, owner);
        assert_eq!(admitted.authority, ProductQualificationAuthority::Active);
        assert_eq!(admitted.outstanding_tag_bytes, floor);
        if verified > 0 {
            f.ack(
                None,
                vec![OffsetRange {
                    start: 0,
                    end: verified,
                }],
            );
        }
        assert_eq!(request_ledger(&f, owner).verified_bytes, verified);

        // The qualified alternate accepts a competing copy of every byte the
        // owner has not had acknowledged. No Data ACK is applied meanwhile.
        let mut cursor = verified;
        while cursor < floor {
            let bytes = (floor - cursor).min(65_536);
            f.sender.multipath.record_reinjected_frame_for_test(
                alternate,
                &data_frame(stream_id, cursor, bytes as usize),
            );
            cursor += bytes;
            assert!(
                !f.sender.request_path_is_stale(owner),
                "V = {verified}: an accepted competing copy has no failure authority"
            );
            assert_eq!(f.sender.requalification_deadline(), None);
        }
        let copied = request_ledger(&f, owner);
        assert_eq!(copied.epoch, admitted.epoch);
        assert_eq!(copied.authority, ProductQualificationAuthority::Active);
        assert_eq!(
            copied.verified_bytes, verified,
            "V = {verified}: an accepted competing copy is not delivery evidence"
        );
        assert_eq!(
            copied.outstanding_tag_bytes, 0,
            "V = {verified}: each copy released the tag weight it overlapped"
        );
        assert!(!f.sender.request_path_is_stale(alternate));
        assert!(f.ack.gaps().is_empty());

        // A positive-only Data ACK then covers the whole floor with no gap.
        // The receiver cannot say which copy arrived, so the owner gains no
        // evidence and still loses none.
        f.ack(
            None,
            vec![OffsetRange {
                start: 0,
                end: floor,
            }],
        );
        assert!(f.ack.gaps().is_empty());
        let acked = request_ledger(&f, owner);
        assert_eq!(
            acked.verified_bytes, verified,
            "V = {verified}: ambiguous delivery never raises V"
        );
        assert_eq!(acked.epoch, admitted.epoch);
        assert!(!request_output_qualified(&f, owner));
        assert!(
            !f.sender.request_path_is_stale(owner),
            "V = {verified}: the owner's own ACK"
        );
        assert_eq!(f.sender.requalification_deadline(), None);

        // Later unique delivery completes the same generation.
        let unique = send_tagged_originals(&mut f, owner, floor);
        f.ack(None, vec![unique]);
        let finished = request_ledger(&f, owner);
        assert_eq!(finished.verified_bytes, floor);
        assert_eq!(finished.epoch, admitted.epoch);
        assert!(request_output_qualified(&f, owner), "V = {verified}");
        assert!(!f.sender.request_path_is_stale(owner));
        assert_eq!(f.sender.requalification_deadline(), None);
    }
}

/// A real repair commit publishes a competing copy on a qualified alternate.
/// The owner's Data ACK is applied afterwards, while that copy is still in the
/// alternate's queue.
async fn request_owner_ack_after_a_committed_competing_copy(lane: TrafficClass) {
    // One legal 4 KiB Product window and one atomic payload, so one copy
    // covers the owner's whole qualification floor.
    let credit = if lane == TrafficClass::Throughput {
        8192
    } else {
        12288
    };
    let limits = ResourceLimits {
        max_stream_window_bytes: credit,
        max_path_flight_bytes: 4096,
        max_reliable_relay_chunk_bytes: 4096,
        ..ResourceLimits::default()
    };
    limits.validate().expect("valid settings");
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:10431?initial-srtt-s=0.25&initial-rate-mbps=200",
            "tcp://127.0.0.1:10432?initial-srtt-s=0.01&initial-rate-mbps=200",
        ]
        .iter()
        .map(|path| path.parse::<PathSpec>().expect("path spec"))
        .collect(),
        security(),
        limits,
    )
    .expect("client path context");
    assert_eq!(
        reliable_path_startup_sample_limit_bytes(context.mux_limits),
        4096
    );

    let mut f = PreparedCompletionFixture::with_initial_credit(context, credit, 4096);
    let owner = f.owner;
    let alternate = f.target;
    // The owner holds 0..4096 and has filled its path flight. The alternate
    // delivers its own disjoint range and qualifies before the repair.
    let second = send_tagged_originals(&mut f, alternate, 4096);
    assert_eq!(
        second,
        OffsetRange {
            start: 4096,
            end: 8192
        }
    );
    f.ack(None, vec![second]);
    assert!(request_output_qualified(&f, alternate));
    assert_eq!(f.send_stream.reinjection_bytes(), 4096);
    assert!(f.ack.gaps().is_empty());
    let admitted = request_ledger(&f, owner);
    assert_eq!(admitted.outstanding_tag_bytes, 4096);

    if lane == TrafficClass::Throughput {
        seed_client_bulk_evidence_for_test(&f.context, owner);
    }
    let start = Instant::now();
    let mut observation = f.query(lane, &[alternate], start);
    if observation.candidate.is_none() {
        let due = observation
            .next_deadline
            .expect("a retained frontier without a candidate owns a recovery clock");
        assert!(due <= start + Duration::from_secs(10));
        tokio::time::sleep_until(tokio::time::Instant::from_std(due)).await;
        if lane == TrafficClass::Throughput {
            seed_client_bulk_evidence_for_test(&f.context, alternate);
        }
        observation = f.query(lane, &[alternate], Instant::now());
    }
    let choice = observation
        .candidate
        .expect("the retained frontier has a recovery candidate on the ready alternate");
    assert_eq!(
        choice.authority.early_lane() == Some(TrafficClass::Latency),
        lane == TrafficClass::Latency
    );
    assert_eq!(
        reliable_stream_frame_extent(&choice.frame),
        Some((0, 4096, 4096))
    );
    let ready = f
        .target_receivers
        .writer_ready_boundary(alternate.path_instance_id)
        .expect("alternate writer boundary");
    f.sender
        .commit_prepared_recovery(
            &f.context,
            &mut f.remotes,
            &f.send_stream,
            &f.queue,
            &choice,
            ready,
            None,
        )
        .expect("the ready alternate accepts the copy");
    assert_eq!(
        f.sender.multipath.accepted_reinjected_data_bytes(alternate),
        4096
    );

    // The copy has not left the alternate's queue. Publication is not
    // delivery: it removes the overlapped tag weight and nothing else.
    assert!(
        !f.sender.request_path_is_stale(owner),
        "publishing a competing copy must not withdraw the original owner"
    );
    assert_eq!(f.sender.requalification_deadline(), None);
    let copied = request_ledger(&f, owner);
    assert_eq!(copied.authority, ProductQualificationAuthority::Active);
    assert_eq!(copied.epoch, admitted.epoch);
    assert_eq!(copied.verified_bytes, 0);
    assert_eq!(copied.outstanding_tag_bytes, 0);

    // Feedback for the owner's range is applied after the copy was published.
    assert!(f.ack.gaps().is_empty());
    f.ack(
        Some(0),
        vec![OffsetRange {
            start: 0,
            end: 4096,
        }],
    );
    assert!(f.ack.gaps().is_empty());
    assert_eq!(f.send_stream.reinjection_bytes(), 0);
    assert!(
        !f.sender.request_path_is_stale(owner),
        "the owner's own ACK must not withdraw it"
    );
    assert_eq!(f.sender.requalification_deadline(), None);
    let acked = request_ledger(&f, owner);
    assert_eq!(acked.epoch, admitted.epoch);
    assert_eq!(
        acked.verified_bytes, 0,
        "the sender cannot attribute the overlapped range to either copy"
    );
    assert!(!request_output_qualified(&f, owner));

    // Later unique delivery qualifies the owner under the same generation.
    f.send_stream
        .update_max_offset(f.send_stream.next_offset() + 4096);
    let unique = send_tagged_originals(&mut f, owner, 4096);
    f.ack(None, vec![unique]);
    let finished = request_ledger(&f, owner);
    assert_eq!(finished.verified_bytes, 4096);
    assert_eq!(finished.epoch, admitted.epoch);
    assert!(request_output_qualified(&f, owner));
    assert!(!f.sender.request_path_is_stale(owner));
    assert_eq!(f.sender.requalification_deadline(), None);
}

#[tokio::test]
async fn request_owner_survives_its_ack_after_a_committed_bulk_recovery_copy() {
    request_owner_ack_after_a_committed_competing_copy(TrafficClass::Throughput).await;
}

#[tokio::test]
async fn request_owner_survives_its_ack_after_an_early_latency_completion_copy() {
    request_owner_ack_after_a_committed_competing_copy(TrafficClass::Latency).await;
}

#[tokio::test]
async fn request_lost_original_goes_stale_without_a_timer_and_returns_through_the_probe() {
    let mut f = PreparedCompletionFixture::new();
    let floor = reliable_path_startup_sample_limit_bytes(f.context.mux_limits);
    let lane = TrafficClass::Throughput;
    let owner = f.owner;
    let alternate = f.target;
    let before = request_ledger(&f, owner);
    assert_eq!(before.outstanding_tag_bytes, 4096);

    // The alternate delivers a later range. Only a scoped Data ACK that omits
    // the owner's lower range names the owner as a candidate for withdrawal.
    let later = send_tagged_originals(&mut f, alternate, 4096);
    assert!(
        f.sender
            .unacked_original_paths_for_gaps(&f.remotes, f.ack.gaps())
            .is_empty(),
        "without an authoritative gap no output is a withdrawal candidate"
    );
    f.ack(Some(0), vec![later]);
    assert_eq!(
        f.ack.gaps(),
        &[OffsetRange {
            start: 0,
            end: 4096
        }]
    );
    assert_eq!(
        f.sender
            .unacked_original_paths_for_gaps(&f.remotes, f.ack.gaps())
            .as_slice(),
        &[owner]
    );

    // The relay withdraws the owner when its placement-persistence clock
    // expires while a structural alternative exists.
    assert!(
        f.sender
            .mark_request_path_stale(&f.context, &f.remotes, owner, lane)
    );
    assert!(f.sender.request_path_is_stale(owner));
    let stale = request_ledger(&f, owner);
    assert_eq!(stale.authority, ProductQualificationAuthority::Revoked);
    assert_ne!(stale.epoch, before.epoch);
    assert_eq!(
        f.sender.requalification_deadline(),
        None,
        "a stale output is probe-eligible at once and owns no timer"
    );
    assert!(
        !f.sender
            .mark_request_path_stale(&f.context, &f.remotes, alternate, lane),
        "the last non-stale output is never withdrawn"
    );

    // The first visit publishes one data-bearing probe on the stale output.
    // Only that pending probe owns a deadline.
    let attempt = f
        .sender
        .try_send_requalification_probe(&f.context, &f.remotes, &f.send_stream, lane)
        .expect("requalification attempt");
    assert!(attempt.published_payload_bytes().is_some());
    let probe = next_requalification_probe(&mut f.owner_receivers)
        .expect("the stale output receives the probe");
    assert!(f.sender.requalification_deadline().is_some());
    assert!(
        f.sender.request_path_is_stale(owner),
        "a pending probe is not qualification"
    );

    assert!(f.sender.acknowledge_requalification_probe(
        alternate,
        probe.id,
        probe.offset,
        probe.payload_bytes
    ));
    assert!(!f.sender.request_path_is_stale(owner));
    assert!(
        f.sender
            .multipath
            .request
            .requalification
            .state(owner)
            .acquiring()
    );
    assert_eq!(f.sender.requalification_deadline(), None);
    let acquiring = request_ledger(&f, owner);
    assert_eq!(acquiring.authority, ProductQualificationAuthority::Active);
    assert_eq!(acquiring.epoch, stale.epoch);
    assert_eq!(acquiring.verified_bytes, 0);
    assert!(!request_output_qualified(&f, owner));

    // A Data ACK for the pre-stale flight releases its debt, but the flight
    // belongs to the revoked epoch and proves nothing.
    f.ack(
        Some(0),
        vec![OffsetRange {
            start: 0,
            end: 8192,
        }],
    );
    assert!(f.ack.gaps().is_empty());
    assert!(
        f.sender
            .multipath
            .request
            .requalification
            .state(owner)
            .acquiring()
    );
    assert_eq!(request_ledger(&f, owner).verified_bytes, 0);

    // Fresh unique delivery of F bytes under the new epoch qualifies it.
    let fresh = send_tagged_originals(&mut f, owner, floor);
    f.ack(None, vec![fresh]);
    assert_eq!(
        f.sender.multipath.request.requalification.state(owner),
        StreamPathQualification::Qualified
    );
    let returned = request_ledger(&f, owner);
    assert_eq!(returned.verified_bytes, floor);
    assert_eq!(returned.epoch, stale.epoch);
    assert!(request_output_qualified(&f, owner));
    assert_eq!(f.sender.requalification_deadline(), None);
}

#[tokio::test]
async fn request_sole_survivor_is_never_withdrawn() {
    let mut f = PreparedCompletionFixture::new();
    let lane = TrafficClass::Throughput;
    let survivor = f.owner;
    let peer = f.target;
    f.sender
        .multipath
        .request
        .path_states
        .qualify_product_assignment_for_test(peer);
    let before = request_ledger(&f, survivor);

    assert!(
        f.sender
            .mark_request_path_stale(&f.context, &f.remotes, peer, lane)
    );
    assert!(
        !f.sender
            .mark_request_path_stale(&f.context, &f.remotes, survivor, lane),
        "the last non-stale output has no structural alternative and keeps its placement"
    );
    assert!(!f.sender.request_path_is_stale(survivor));
    assert_eq!(request_ledger(&f, survivor), before);
    assert!(!request_output_qualified(&f, peer));
    assert!(!request_output_qualified(&f, survivor));
    assert_eq!(f.sender.requalification_deadline(), None);
}

#[tokio::test]
async fn request_stale_peer_is_reported_to_the_frontier_cap_premise() {
    let mut f = PreparedCompletionFixture::new();
    let lane = TrafficClass::Throughput;
    let survivor = f.owner;
    let peer = f.target;
    f.sender
        .multipath
        .request
        .path_states
        .qualify_product_assignment_for_test(peer);
    assert!(
        f.sender
            .mark_request_path_stale(&f.context, &f.remotes, peer, lane)
    );

    // The withdrawn peer lost its qualification, and the scheduling
    // observation reports it stale. It therefore cannot be the qualified
    // regular peer of the unqualified-frontier floor cap, so the unqualified
    // survivor keeps its ordinary envelope.
    assert!(!request_output_qualified(&f, peer));
    assert!(!request_output_qualified(&f, survivor));
    let observation = observe_request_relay_scheduling(
        &f.context,
        f.remotes.stream_id(),
        f.remotes.membership_generation(),
        &f.remotes.paths,
        None,
        lane,
        4096,
        true,
        &f.sender.multipath.request.requalification,
    );
    assert_eq!(
        observation.lifecycle.stale_for_original_data.as_slice(),
        &[peer]
    );
    assert!(observation.lifecycle.admission_closed.is_empty());
}

#[tokio::test]
async fn request_successor_attachment_inherits_no_qualification_staleness_or_probe() {
    let limits = MuxLimits::default();
    let floor = reliable_path_startup_sample_limit_bytes(limits);
    let context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10251", "tcp://127.0.0.1:10252"]);
    let stream_id = StreamId(4301);
    let (old_commands, mut old_receivers) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) =
        ReliableRelayRemoteSet::new(opened_test_relay_stream(stream_id, 0, old_commands), 8);
    let old = remotes.paths[0].instance();
    let (peer_commands, mut peer_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(stream_id, 1, peer_commands));
    let peer = remotes
        .paths
        .iter()
        .find(|path| path.key().index == 1)
        .expect("peer attachment")
        .instance();
    consume_client_path_proof_for_test(&mut old_receivers);
    consume_client_path_proof_for_test(&mut peer_receivers);
    context.install_relay_path_instance_for_test(old);
    context.install_relay_path_instance_for_test(peer);

    let mut send_stream = ReliableSendStream::new(stream_id, limits);
    let source = send_stream
        .send_data(Bytes::from(vec![0x41; 4096]))
        .expect("retained probe source");
    let mut controller = RequestMultipathController::new(stream_id);
    controller.record_original_frame_for_test(peer, &source);

    // The predecessor qualifies, is withdrawn, and has a probe pending when
    // its carrier is replaced.
    controller
        .request
        .path_states
        .qualify_product_assignment_for_test(old);
    assert!(controller.mark_path_stale(old));
    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            4096,
        ),
        Ok(attempt) if attempt.published_payload_bytes() == Some(4096)
    ));
    let probe = next_requalification_probe(&mut old_receivers)
        .expect("the stale predecessor receives the probe");
    assert!(controller.requalification_deadline().is_some());

    drop(remotes.remove_path_instance(old));
    let (successor_commands, _successor_receivers) = reliable_path_command_channels(8);
    remotes.attach_candidate(opened_test_relay_stream(
        stream_id,
        old.key.index,
        successor_commands,
    ));
    let successor = remotes
        .paths
        .iter()
        .find(|path| path.key() == old.key)
        .expect("successor attachment")
        .instance();
    assert_ne!(successor, old);
    context.install_relay_path_instance_for_test(successor);

    // Membership is reconciled before any probe or placement decision.
    assert!(matches!(
        controller.try_enqueue_requalification_probe(
            &context,
            &remotes,
            &send_stream,
            TrafficClass::Throughput,
            4096,
        ),
        Ok(attempt) if attempt.published_payload_bytes().is_none()
    ));
    assert_eq!(
        controller.requalification_deadline(),
        None,
        "the predecessor's pending probe left with it"
    );
    assert!(
        !controller.path_is_stale(successor),
        "staleness belongs to the exact attachment"
    );
    assert_eq!(
        controller.request.requalification.state(successor),
        StreamPathQualification::Qualified
    );
    assert!(controller.request.path_states.get(old).is_none());
    assert!(
        controller
            .request
            .path_states
            .get(successor)
            .is_none_or(
                |state| !state.product_assignment_qualified() && !state.has_product_evidence()
            ),
        "the successor starts without the predecessor's qualification"
    );
    assert!(
        !controller.acknowledge_requalification_probe(peer, probe),
        "the predecessor's probe receipt names no live transaction"
    );
    assert!(!controller.path_is_stale(successor));

    // The successor qualifies only on its own F bytes of unique delivery.
    let start = send_stream.next_offset();
    while send_stream.next_offset() < start + floor {
        let frame = send_stream
            .send_data(Bytes::from(vec![0x42; 65_536]))
            .expect("successor data");
        controller.record_original_frame_for_test(successor, &frame);
    }
    let state = |controller: &RequestMultipathController| {
        controller
            .request
            .path_states
            .get(successor)
            .expect("successor path state")
            .product_qualification_invariant()
    };
    assert_eq!(state(&controller).verified_bytes, 0);
    assert_eq!(state(&controller).outstanding_tag_bytes, floor);
    let _ = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start,
            end: start + floor,
        }],
        Instant::now(),
    );
    assert_eq!(state(&controller).verified_bytes, floor);
    assert!(
        controller
            .request
            .path_states
            .get(successor)
            .is_some_and(|state| state.product_assignment_qualified())
    );
    assert_eq!(controller.requalification_deadline(), None);
}

#[tokio::test]
async fn request_claim_slices_cold_quic_to_1rtt_and_demotes_rejected_ready_ecf_peer_without_livelock()
 {
    use crate::model::admission::ReliableDataAckFrontierState;
    use crate::model::capacity::reliable_bulk_product_windows;
    use crate::model::path::RelayPathProofEpoch;
    use crate::runtime::path::{RequestRelayOutputObservation, RequestRelayPathObservation};
    use crate::runtime::sender::request::scheduling::{
        RequestOutputLifecycleObservation, RequestRelaySchedulingObservation,
    };
    use crate::transport::RateHint;

    let mut limits = MuxLimits::default();
    let mut context =
        client_test_context_with_paths(&["tcp://127.0.0.1:10261", "quic://127.0.0.1:10262"]);
    let stream_id = StreamId(4302);
    let (tcp_commands, _tcp_rx) = reliable_path_command_channels(8);
    let (quic_commands, _quic_rx) = reliable_path_command_channels(8);
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(
        opened_test_relay_stream(stream_id, 0, tcp_commands.clone()),
        8,
    );
    let tcp_inst = remotes.paths[0].instance();
    let quic_stream =
        opened_test_relay_stream_with_underlay(stream_id, UnderlayProtocol::Udp, 0, quic_commands);
    remotes.attach_candidate(quic_stream);
    let quic_inst = remotes
        .paths
        .iter()
        .find(|p| p.key().underlay == UnderlayProtocol::Udp)
        .expect("quic attachment")
        .instance();
    context.install_relay_path_instance_for_test(tcp_inst);
    context.install_relay_path_instance_for_test(quic_inst);

    let mut controller = RequestMultipathController::new(stream_id);
    // Qualify `tcp_inst` through normal MuxLimits::default() floor delivery so
    // subsequent `record_original_frame_for_test` uses the same frozen parameters.
    let qual_floor = reliable_path_startup_sample_limit_bytes(limits);
    let qual_frame = Frame::StreamData {
        stream_id,
        offset: 0,
        payload: Bytes::from(vec![0x11; qual_floor as usize]),
    };
    controller.record_original_frame_for_test(tcp_inst, &qual_frame);
    let _ = controller.apply_product_ack(
        &context,
        &remotes,
        &[OffsetRange {
            start: 0,
            end: qual_floor,
        }],
        Instant::now(),
    );
    assert!(
        controller
            .request
            .path_states
            .get(tcp_inst)
            .is_some_and(|state| state.product_assignment_qualified())
    );
    controller
        .request
        .path_states
        .get_mut(quic_inst)
        .mark_capacity_admitted();

    let send_stream = ReliableSendStream::new(stream_id, limits);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x55; 65_536]))
        .expect("64 KiB prepared frame");
    let now = Instant::now();
    let p_limit = reliable_bulk_product_windows(limits).per_output_product_limit_bytes;

    let build_observation = |obs_limits: MuxLimits,
                             tcp_flight: u64,
                             tcp_service: Option<
        crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot,
    >,
                             quic_cwnd: u64| {
        let obs_p_limit = reliable_bulk_product_windows(obs_limits).per_output_product_limit_bytes;
        let mut tcp_snap = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, 150_000_000.0);
        tcp_snap.peer_usage = Some(PathUsage::Available);
        tcp_snap.data_level_bytes_in_flight = tcp_flight;
        tcp_snap.data_level_limit_bytes = obs_p_limit;
        let mut quic_snap =
            PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 120.0, 20_000_000.0);
        quic_snap.peer_usage = Some(PathUsage::Available);
        quic_snap.carrier_inflight_limit_bytes = quic_cwnd;
        quic_snap.data_level_limit_bytes = obs_p_limit;
        RequestRelaySchedulingObservation {
            stream_id,
            membership_generation: remotes.membership_generation(),
            mux_limits: obs_limits,
            paths: smallvec::smallvec![
                RequestRelayPathObservation {
                    output: RequestRelayOutputObservation {
                        can_enqueue_frame: true,
                        can_enqueue_stream_lane: true,
                        load_owned: true,
                        tcp_peer_service: tcp_service,
                        ..Default::default()
                    },
                    instance: tcp_inst,
                    shared_snapshot: Some(tcp_snap),
                    initial_rate: Some(RateHint::BitsPerSecond(150_000_000)),
                    has_bulk_model_evidence: true,
                    native_rate_proof_expires_at: Some(
                        Instant::now() + std::time::Duration::from_secs(1)
                    ),
                    fresh_proof: None,
                    native_authority_stamp: None,
                    native_authority_unavailable: false,
                    sized_payload_bytes: None,
                    guard1_ramp_limited: false,
                    config_ordinal: 0,
                    member_ordinal: 0,
                },
                RequestRelayPathObservation {
                    output: RequestRelayOutputObservation {
                        can_enqueue_frame: true,
                        can_enqueue_stream_lane: true,
                        load_owned: true,
                        ..Default::default()
                    },
                    instance: quic_inst,
                    shared_snapshot: Some(quic_snap),
                    initial_rate: Some(RateHint::Unknown),
                    has_bulk_model_evidence: false,
                    native_rate_proof_expires_at: None,
                    fresh_proof: Some(RelayPathProofEpoch {
                        proof_id: 1,
                        proof_generation: 0,
                        attached_at: now,
                    }),
                    native_authority_stamp: None,
                    native_authority_unavailable: false,
                    sized_payload_bytes: None,
                    guard1_ramp_limited: false,
                    config_ordinal: 1,
                    member_ordinal: 0,
                },
            ],
            lifecycle: RequestOutputLifecycleObservation::default(),
            global_bulk_candidates: smallvec::SmallVec::new(),
            latency_pressure: false,
            observed_at: now,
        }
    };

    // 1. Cold unqualified QUIC (`cwnd = 14_520`) slices a 64 KiB frame to
    //    `floor(0.9 * 14_520) = 13_068 B` in both `selected_payload_bytes` and
    //    `product_mutation`, and clears any stale `ecf_wake_deadline`.
    let obs_slice = build_observation(limits, 0, None, 14_520);
    let mut ecf_suppression = Some(crate::model::admission::BulkEcfSuppression {
        refresh_idle_rtt: false,
        wake_deadline: now + Duration::from_secs(10),
        unblock_backlog_bytes: Some(128 * 1024),
    });
    let plan = controller
        .plan_original_claim_from_observation(
            &context,
            obs_slice,
            None,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            &[quic_inst],
            16 * 1024 * 1024,
            Some(quic_inst),
            &mut ecf_suppression,
        )
        .expect("cold QUIC must admit a 1-RTT sliced quantum when TCP is not ready");
    assert_eq!(plan.target().1, quic_inst);
    assert_eq!(plan.selected_payload_bytes(), Some(13_068));
    assert_eq!(
        ecf_suppression, None,
        "successful selection must clear stale ecf_suppression"
    );

    // 2. Rejected `is_ready = true` peer livelock prevention: configure per-output
    //    `P = 256 KiB < W = 16 MiB` and put `O_tcp = P - 4096 = 252 KiB` on TCP
    //    (below TCP's 375 KiB BDP -> 0 excess queue, so TCP initially suppresses
    //    QUIC on a 128 KiB tail while `O_tcp < P` sets `is_ready = true`, yet a
    //    64 KiB frame fails TCP's whole-frame per-output `P` headroom!). TCP has
    //    no active custody -> must be demoted immediately so QUIC wins with zero
    //    livelock while stream-wide `W` still has headroom.
    let _ = p_limit;
    let tcp_service = Some(
        crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot {
            rate_bps: 150_000_000.0,
            outstanding_bytes: 0,
            app_limited: false,
            sustained: true,
            rate_observed_at: now,
        },
    );
    let per_output_cap = 256 * 1024u64;
    let filler = Frame::StreamData {
        stream_id,
        offset: 1_000_000,
        payload: Bytes::from(vec![0; (per_output_cap - 4096) as usize]),
    };
    controller.record_original_frame_for_test(tcp_inst, &filler);
    limits.max_path_flight_bytes = per_output_cap as usize;
    context.mux_limits.max_path_flight_bytes = per_output_cap as usize;
    let obs_demote = build_observation(limits, per_output_cap - 4096, tcp_service, 80 * 1024);
    let mut demote_deadline = None;
    let demote_plan = controller
        .plan_original_claim_from_observation(
            &context,
            obs_demote,
            None,
            &remotes,
            &frame,
            TrafficClass::Throughput,
            ReliableDataAckFrontierState::Live,
            &[tcp_inst, quic_inst],
            128 * 1024,
            Some(quic_inst),
            &mut demote_deadline,
        )
        .expect("failed is_ready peer without custody must demote and admit ready QUIC peer");
    assert_eq!(demote_plan.target().1, quic_inst);
    assert_eq!(demote_deadline, None);

    // 3. Per-caller ECF suppression isolation (S2-CRITICAL-1): when fast TCP
    //    has active custody (progressing) and is NOT in `ready` (e.g. waiting
    //    on `commitment_waits` or Product headroom) while slow QUIC IS in
    //    `ready` and gets ECF-suppressed behind TCP:
    //    - Calling as slow QUIC (`Some(quic_inst)`) MUST report ECF suppression.
    //    - Calling as fast TCP (`Some(tcp_inst)`) MUST return `ecf_suppression = None`
    //      so the fast writer NEVER enters ECF-suppressed wait and drops its
    //      `commitment_waits` / `work_changed` / `tcp_service` wakes!
    let progressing_custody = crate::runtime::path::custody::CarrierCustody {
        sent_bytes: 256 * 1024,
        delivered_bytes: 128 * 1024,
        progress_at: Some(now),
        min_rtt: Some(Duration::from_millis(20)),
        ..Default::default()
    };
    tcp_commands.publish_tcp_peer_service(
        tcp_inst.path_instance_id,
        tcp_service,
        progressing_custody,
    );
    let obs_for_quic = build_observation(limits, 64 * 1024, tcp_service, 80 * 1024);
    let mut quic_suppression = None;
    let err_quic = controller.plan_original_claim_from_observation(
        &context,
        obs_for_quic,
        None,
        &remotes,
        &frame,
        TrafficClass::Throughput,
        ReliableDataAckFrontierState::Live,
        &[quic_inst],
        64 * 1024,
        Some(quic_inst),
        &mut quic_suppression,
    );
    assert!(err_quic.is_err());
    assert!(
        quic_suppression.is_some(),
        "invoking writer that was itself ECF-suppressed must receive suppression metadata"
    );

    let obs_for_tcp = build_observation(limits, 64 * 1024, tcp_service, 80 * 1024);
    let mut tcp_suppression = Some(crate::model::admission::BulkEcfSuppression {
        refresh_idle_rtt: false,
        wake_deadline: now + Duration::from_secs(1),
        unblock_backlog_bytes: Some(128 * 1024),
    });
    let err_tcp = controller.plan_original_claim_from_observation(
        &context,
        obs_for_tcp,
        None,
        &remotes,
        &frame,
        TrafficClass::Throughput,
        ReliableDataAckFrontierState::Live,
        &[quic_inst],
        64 * 1024,
        Some(tcp_inst),
        &mut tcp_suppression,
    );
    assert!(err_tcp.is_err());
    assert_eq!(
        tcp_suppression, None,
        "non-ECF-suppressed invoking writer (fast TCP) must NEVER inherit slow peer's ECF suppression"
    );
}

fn qualify_later_epoch(f: &mut PreparedCompletionFixture, owner: RelayPathInstance) {
    // The first unresolved Original already occupies this generation's
    // qualification ledger. Only later, distinct evidence can replace it.
    f.sender
        .multipath
        .request
        .flights
        .invalidate_original_evidence(owner);
    let state = f.sender.multipath.request.path_states.get_mut(owner);
    state.reset_for_requalification();
    state.reactivate_product_qualification().unwrap();
    let floor = reliable_path_startup_sample_limit_bytes(f.context.mux_limits);
    let range = send_tagged_originals(f, owner, floor);
    f.ack(None, vec![range]);
    assert!(request_output_qualified(f, owner));
}

fn early_upload_fixture(qualified: bool, repair: bool) -> PreparedCompletionFixture {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::custody::CarrierCustody;
    let mut f = PreparedCompletionFixture::new();
    f.ack(
        None,
        vec![OffsetRange {
            start: 0,
            end: 4096,
        }],
    );
    let frame = f
        .send_stream
        .send_data(Bytes::from(vec![0x5b; 4096]))
        .unwrap();
    f.sender.multipath.record_marked_original_frame_for_test(
        f.owner,
        &frame,
        OrderedCarrierCustodyMark {
            instance: f.owner.path_instance_id,
            fifo_end: 8192,
        },
    );
    let owner = f.owner.path_instance_id;
    f.owner_receivers.publish_tcp_peer_service(
        owner,
        None,
        CarrierCustody {
            sent_bytes: 8192,
            delivered_bytes: 4096,
            progress_at: Some(Instant::now()),
            native_repair_at: repair.then(Instant::now),
            ..Default::default()
        },
    );
    seed_client_bulk_evidence_for_test(&f.context, f.target);
    if qualified {
        f.sender
            .multipath
            .request
            .path_states
            .qualify_product_assignment_for_test(f.target);
    }
    f
}

#[tokio::test]
async fn request_reported_head_commits_one_uncopied_prefix_only_with_live_proof() {
    for change in [
        "none",
        "interior",
        "prefix",
        "expired",
        "qualified",
        "target_revoked",
        "owner_removed",
        "unrelated_max",
    ] {
        let mut f = early_upload_fixture(true, true);
        let target = f.target;
        let owner = f.owner;
        f.ack(
            Some(4096),
            vec![OffsetRange {
                start: 6144,
                end: 8192,
            }],
        );
        let at = Instant::now() + Duration::from_millis(250);
        let mut candidate = f
            .query(TrafficClass::Throughput, &[target], at)
            .candidate
            .expect("reported unqualified request head has an earlier target");
        let crate::runtime::sender::PreparedCopyAuthority::ReportedHead { expires_at, .. } =
            &mut candidate.authority
        else {
            panic!("specific reported head permission required")
        };
        assert!(at < *expires_at);
        let (_, end, size) =
            crate::protocol::frame::reliable_stream_frame_extent(&candidate.frame).unwrap();
        assert!(end <= 6144 && size > 0);
        match change {
            "none" => {}
            "interior" => f.ack(
                Some(4096),
                vec![OffsetRange {
                    start: 4097,
                    end: 4098,
                }],
            ),
            "prefix" => f.ack(
                Some(4096),
                vec![OffsetRange {
                    start: 4096,
                    end: 4097,
                }],
            ),
            "expired" => *expires_at = Instant::now(),
            "qualified" => qualify_later_epoch(&mut f, owner),
            "target_revoked" => {
                f.sender.multipath.mark_path_stale(target);
            }
            "owner_removed" => drop(f.remotes.remove_path_instance(owner)),
            "unrelated_max" => {
                f.send_stream
                    .update_max_offset(f.send_stream.peer_max_offset() + 1);
            }
            _ => unreachable!(),
        }
        let ready = f
            .target_receivers
            .writer_ready_boundary(target.path_instance_id)
            .unwrap();
        let outcome = f.sender.commit_prepared_recovery(
            &f.context,
            &mut f.remotes,
            &f.send_stream,
            &f.queue,
            &candidate,
            ready,
            None,
        );
        if matches!(change, "none" | "unrelated_max") {
            assert!(outcome.is_ok(), "{change}");
            assert_eq!(
                f.sender.multipath.accepted_reinjected_data_bytes(target),
                size
            );
            let cmd = try_recv_reliable_path_command(&mut f.target_receivers).unwrap();
            assert!(
                matches!(&cmd,ReliablePathCommand::SendFrame(frame) if *frame==candidate.frame)
            );
            f.target_receivers
                .release_pending_command_bytes(reliable_path_command_pending_bytes(&cmd));
            let ready = f
                .target_receivers
                .writer_ready_boundary(target.path_instance_id)
                .unwrap();
            assert!(
                f.sender
                    .commit_prepared_recovery(
                        &f.context,
                        &mut f.remotes,
                        &f.send_stream,
                        &f.queue,
                        &candidate,
                        ready,
                        None
                    )
                    .is_err()
            );
            assert!(ready.receipt().is_current());
            assert_eq!(
                f.sender.multipath.accepted_reinjected_data_bytes(target),
                size
            );
        } else {
            assert!(outcome.is_err(), "lost current {change} proof");
            assert!(ready.receipt().is_current());
            assert_eq!(f.sender.multipath.accepted_reinjected_data_bytes(target), 0);
        }
    }
}

#[tokio::test]
async fn request_reported_head_needs_the_first_hole_ready_and_qualified_alternate() {
    for missing in [
        "unscoped", "suffix", "owner", "target", "ready", "evidence", "stale", "repair",
    ] {
        let mut f = early_upload_fixture(missing != "target", missing != "repair");
        if missing == "owner" {
            let owner = f.owner;
            qualify_later_epoch(&mut f, owner);
        }
        if missing == "stale" {
            f.sender.multipath.mark_path_stale(f.owner);
        }
        if missing != "evidence" {
            let scope = match missing {
                "unscoped" => None,
                "suffix" => Some(5120),
                _ => Some(4096),
            };
            f.ack(
                scope,
                vec![OffsetRange {
                    start: 6144,
                    end: 8192,
                }],
            );
        }
        let writers = if missing == "ready" {
            vec![]
        } else {
            vec![f.target]
        };
        let result = f.query(
            TrafficClass::Throughput,
            &writers,
            Instant::now() + Duration::from_millis(250),
        );
        assert!(
            result
                .candidate
                .as_ref()
                .is_none_or(|c| c.authority.early_lane().is_none()),
            "{missing}"
        );
    }
}

#[test]
fn request_repair_exposure_is_scoped_to_outstanding_payload_and_current_interval() {
    use crate::runtime::path::custody::CarrierCustody;
    let start = Instant::now();
    let interval = Duration::from_secs(1);
    let at = start + interval;
    let f = CarrierCustody {
        sent_bytes: 3000,
        delivered_bytes: 1000,
        native_repair_at: Some(start),
        ..Default::default()
    };
    assert_eq!(f.repair_exposure(1000, interval, start), None);
    assert_eq!(f.repair_exposure(3001, interval, start), None);
    assert_eq!(f.repair_exposure(3000, interval, start), Some(at));
    assert_eq!(
        f.repair_exposure(2000, interval, start - Duration::from_nanos(1)),
        None
    );
    assert_eq!(
        f.repair_exposure(2000, interval, at - Duration::from_nanos(1)),
        Some(at)
    );
    assert_eq!(f.repair_exposure(2000, interval, at), None);
    assert_eq!(f.repair_exposure(2000, Duration::MAX, start), None);
}

#[tokio::test]
async fn queued_tcp_request_price_tracks_the_exact_owner_and_its_lifetime() {
    let mut f = PreparedCompletionFixture::new();
    let frame = f
        .send_stream
        .send_data(Bytes::from(vec![0x5b; 4096]))
        .unwrap();
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    f.sender.multipath.record_marked_original_frame_for_test(
        f.owner,
        &frame,
        crate::model::timing::OrderedCarrierCustodyMark {
            instance: f.owner.path_instance_id,
            fifo_end: 8192,
        },
    );
    let (_, _, claimed) = f
        .sender
        .multipath
        .original_custody_for_range(range, None)
        .unwrap();

    let now = claimed + Duration::from_millis(70);
    let fallback = claimed + Duration::from_millis(200);
    let review =
        crate::runtime::path::custody::QueuedRepair::new(TrafficClass::Throughput, 4096, now)
            .priced_gap(
                crate::model::timing::ReliableDataAckGapTiming {
                    assignment_at: claimed,
                    loss_at: Some(claimed + Duration::from_millis(50)),
                    fallback_at: fallback,
                },
                Duration::from_millis(50),
                1,
            );
    let fifo = crate::runtime::path::custody::CarrierCustody {
        sent_bytes: 16_384,
        delivered_bytes: 4096,
        confirmed_marker_at: Some(claimed),
        progress_at: Some(now - Duration::from_millis(1)),
        min_rtt: Some(Duration::from_millis(40)),
        pace_bps: 10_000_000.0,
        sustained: true,
        ..Default::default()
    };
    let expected = Some(now + Duration::from_millis(39));

    let price = |f: &PreparedCompletionFixture, range| {
        f.sender
            .queued_repair_hold_until(&f.context, &f.remotes, range, None, review)
    };
    f.owner_receivers
        .publish_tcp_peer_service(f.owner.path_instance_id, None, fifo);
    assert_eq!(price(&f, range), expected);
    assert_eq!(price(&f, OffsetRange { end: 8193, ..range }), None);
    f.owner_receivers.publish_tcp_peer_service(
        f.remotes.paths[1].instance().path_instance_id,
        None,
        fifo,
    );
    assert_eq!(price(&f, range), None);
    f.owner_receivers
        .publish_tcp_peer_service(f.owner.path_instance_id, None, fifo);
    assert!(f.sender.multipath.mark_path_stale(f.owner));
    assert_eq!(price(&f, range), None);
}

#[tokio::test]
async fn request_native_gap_and_tail_observe_the_same_advancing_owner() {
    exercise_native_gap(false);
}

#[tokio::test]
async fn request_established_native_head_revalidates_its_earlier_window() {
    exercise_native_gap(true);
}

fn exercise_native_gap(established: bool) {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::custody::QueuedRepair;
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};

    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10431?initial-srtt-s=0.02&initial-rate-mbps=200",
        "tcp://127.0.0.1:10432?initial-srtt-s=0.02&initial-rate-mbps=200",
        "quic://127.0.0.1:10433?initial-srtt-s=0.02&initial-rate-mbps=200",
    ]);
    let mut f = PreparedCompletionFixture::with_initial_credit(context, 16384, 4096);
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let (commitment, native) = native_fixture();
    receivers
        .bind_native_commitment(commitment.clone())
        .unwrap();
    let (opened, authority) = opened_test_relay_stream_with_native_source(
        f.remotes.stream_id(),
        UnderlayProtocol::Udp,
        0,
        commands,
        crate::transport::RateHint::BitsPerSecond(200_000_000),
        31,
        Some(200_000_000),
    );
    f.remotes.attach_candidate(opened);
    consume_client_path_proof_for_test(&mut receivers);
    let owner = f
        .remotes
        .paths
        .iter()
        .find(|r| r.key().underlay == UnderlayProtocol::Udp)
        .unwrap()
        .instance();
    let target = f.target;
    for id in [owner, target] {
        seed_client_bulk_evidence_for_test(&f.context, id);
    }
    f.sender
        .multipath
        .request
        .path_states
        .qualify_product_assignment_for_test(target);
    if established {
        let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
            owner.path_instance_id,
            crate::protocol::PathMetricDirection::ClientToServer,
        );
        let _shape = authority
            .unwrap()
            .refresh_scheduling_shape_for_test(
                scope,
                1,
                31,
                Some(200_000_000),
                Duration::from_secs(1),
                Duration::from_millis(50),
                512 * 1024,
                0,
                1400,
                Some(200_000_000),
                false,
            )
            .unwrap();
        let floor = reliable_path_startup_sample_limit_bytes(f.context.mux_limits);
        f.send_stream.update_max_offset(floor + 16384);
        let prefix = send_tagged_originals(&mut f, owner, floor);
        f.ack(
            None,
            vec![OffsetRange {
                start: 0,
                end: prefix.end,
            }],
        );
        assert!(request_output_qualified(&f, owner));
    }
    let start = f.send_stream.next_offset();
    let frame = f.send_stream.send_data(Bytes::from(vec![2; 4096])).unwrap();
    f.sender.multipath.record_marked_original_frame_for_test(
        owner,
        &frame,
        OrderedCarrierCustodyMark {
            instance: owner.path_instance_id,
            fifo_end: 4096,
        },
    );
    let native_end = 4096 + 64;
    native.publish(Ok(SendStreamProgress {
        accepted_end: native_end,
        first_unpacketized: native_end,
    }));
    commitment.record_written(&[frame]);
    f.ack(
        None,
        vec![OffsetRange {
            start: 0,
            end: start,
        }],
    );
    let suffix = OffsetRange {
        start: start + 2048,
        end: start + 4096,
    };
    f.ack(None, vec![suffix]);
    assert!(!f.ack.reports_frontier(&f.send_stream));
    f.ack(Some(start), vec![suffix]);
    assert!(f.ack.reports_frontier(&f.send_stream));
    f.queue.push_data(Bytes::from_static(b"pending upload"));
    let gap = OffsetRange {
        start,
        end: start + 2048,
    };
    if established {
        let (_, _, claim) = f
            .sender
            .multipath
            .original_custody_for_range(gap, None)
            .unwrap();
        let now = claim + Duration::from_millis(400);
        let at = now - Duration::from_millis(1);
        native.publish_custody(SendStreamCustody {
            delivery: SendStreamDelivery {
                accepted_end: native_end,
                acked_end: 512,
                acked_at: Some(at),
                prefix_acked_at: Some(at),
                lost_at: None,
            },
            min_rtt: Duration::from_millis(20),
        });
        let lane = TrafficClass::Throughput;
        let mut candidate = f
            .query(lane, &[target], now)
            .candidate
            .expect("qualified delayed QUIC owner");
        let crate::runtime::sender::PreparedCopyAuthority::ReportedHead {
            owner_qualified: true,
            expires_at,
            ..
        } = &mut candidate.authority
        else {
            panic!("expected a timed qualified race")
        };
        *expires_at = Instant::now();
        let ready = f
            .target_receivers
            .writer_ready_boundary(target.path_instance_id)
            .unwrap();
        assert!(
            f.sender
                .commit_prepared_recovery(
                    &f.context,
                    &mut f.remotes,
                    &f.send_stream,
                    &f.queue,
                    &candidate,
                    ready,
                    None
                )
                .is_err()
        );
        assert!(ready.receipt().is_current());
        assert_eq!(f.sender.multipath.accepted_reinjected_data_bytes(target), 0);
        let due = f
            .query(lane, &[target], now + Duration::from_secs(5))
            .candidate
            .expect("ordinary recovery");
        assert!(matches!(
            due.authority,
            crate::runtime::sender::PreparedCopyAuthority::Due
        ));
        return;
    }
    let (timing, _) = f
        .sender
        .multipath
        .observe_original_recovery_clock_for_range(gap, |id| {
            f.context.reliable_path_snapshot_for_instance(id)
        })
        .unwrap();
    let now = timing.fallback_at;
    let at = now - Duration::from_millis(1);
    let until = at + (timing.fallback_at - timing.assignment_at);
    let lane = TrafficClass::Throughput;
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            accepted_end: native_end,
            acked_end: 512,
            prefix_acked_at: Some(at),
            acked_at: Some(at),
            lost_at: Some(at),
        },
        min_rtt: Duration::from_millis(20),
    });
    let queued = |f: &PreparedCompletionFixture, at| {
        let q = QueuedRepair::new(lane, f.queue.data_bytes(), at)
            .credited(f.send_stream.send_credit_bytes(), timing.fallback_at);
        f.sender
            .queued_repair_hold_until(&f.context, &f.remotes, gap, None, q)
    };
    assert_eq!(queued(&f, now), Some(until));
    let assessment = f.query(lane, &[target], now);
    assert!(assessment.candidate.is_none());
    assert_eq!(queued(&f, until), None);
    assert!(f.query(lane, &[target], until).candidate.is_some());
    assert!(f.sender.multipath.mark_path_stale(owner));
    assert_eq!(queued(&f, now), None);
}
