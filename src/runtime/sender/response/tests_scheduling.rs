use super::*;
use crate::model::admission::ReliableDataAckFrontierState;
use crate::model::capacity::{
    PATH_OPEN_SCORE_BYTES, reliable_bulk_carrier_feed_quantum_bytes,
    reliable_bulk_unproven_exploration_limit_bytes,
};
use crate::model::path::CarrierPathKey;
use crate::model::response::{response_oldest_lower_flight_owner, response_ordering_debt_bytes};
use crate::protocol::{Frame, PathId, PathUsage, SessionId, StreamId, UnderlayProtocol};
use crate::runtime::path::commands::{
    reliable_path_command_channels, reliable_path_command_pending_bytes,
    try_recv_reliable_path_command,
};
use crate::runtime::sender::response::test_support::response_target;
use crate::runtime::stream::response::ResponseStreamBinding;
use crate::scheduler::{PathRateScope, PathState};
use bytes::Bytes;

fn select(
    targets: &[ResponseSenderPathTarget],
    lower_flights: &[CarrierPathFlightDebt],
    ordering_debt: usize,
) -> Option<CarrierPathKey> {
    select_response_data_path(
        targets,
        TrafficClass::Throughput,
        64 * 1024,
        MuxLimits::default(),
        lower_flights,
        ordering_debt,
    )
    .map(|target| target.observation.key)
}

fn block_data_queue(target: &mut ResponseSenderPathTarget) {
    let (commands, _receivers) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(
            Frame::StreamData {
                stream_id: StreamId(1),
                offset: 0,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::Throughput,
        )
        .expect("fill data queue");
    target.command_queue = commands.queue_snapshot();
}

#[test]
fn debt_projection_represents_empty_external_debt_without_summary_storage() {
    let target = response_target(0, UnderlayProtocol::Tcp, 800.0, 0, 16 * 1024, true);
    let identity = ResponseAcquisitionOutputId::from(&target);
    let debts = [CarrierPathFlightDebt {
        key: identity.key,
        output_incarnation: identity.incarnation,
        bytes: 0,
    }];
    let projection = ResponseDebtProjection::from_ordered_debts(vec![target], &debts);

    assert_eq!(
        projection.oldest_owner(),
        Some((identity.key, identity.incarnation))
    );
    assert_eq!(projection.exact_other_path_debt_bytes(0), Some(0));
    assert_eq!(projection.exact_other_path_debt_bytes(1), None);
    assert!(!projection.has_materialized_target_debts());
    assert_eq!(
        ResponseAcquisitionOutputId::from(&projection.targets()[0]),
        identity,
        "the projection owns the exact target snapshot, so another target slice cannot be paired with it",
    );
}

#[test]
fn debt_projection_keeps_reference_u64_sum_overflow_behavior() {
    let target = response_target(0, UnderlayProtocol::Tcp, 800.0, 0, 16 * 1024, true);
    let candidate_key = target.observation.key;
    let other_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(65000),
    };
    let debts = [
        CarrierPathFlightDebt {
            key: other_key,
            output_incarnation: 1,
            bytes: u64::MAX,
        },
        CarrierPathFlightDebt {
            key: other_key,
            output_incarnation: 1,
            bytes: 1,
        },
    ];
    let expected = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        response_ordering_debt_bytes(&debts, candidate_key, target.observation.incarnation)
    }));
    let actual = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ResponseDebtProjection::from_ordered_debts(vec![target], &debts)
            .exact_other_path_debt_bytes(0)
            .expect("complete summary")
    }));

    match (expected, actual) {
        (Ok(expected), Ok(actual)) => assert_eq!(actual, expected),
        (Err(_), Err(_)) => {}
        _ => panic!("fold and reference must have identical u64 overflow behavior"),
    }
}

#[test]
fn t04a_response_completion_counts_dequeued_writer_charge_once() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(43),
    };
    let (commands, mut receivers) = reliable_path_command_channels(2);
    let binding = ResponseStreamBinding::new(
        SessionId(43),
        key.underlay,
        key.path_id,
        commands.clone(),
        TrafficClass::Throughput,
    );
    for (offset, bytes) in [(0, 4_096), (4_096, 8_192)] {
        commands
            .try_enqueue_stream_ordered_frame(
                Frame::StreamData {
                    stream_id: StreamId(43),
                    offset,
                    payload: Bytes::from(vec![0x43; bytes]),
                },
                TrafficClass::Throughput,
            )
            .expect("response carrier queue accepts the exact test command");
    }

    let total_command_pending = commands.pending_bytes();
    let queued = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target before writer dequeue");
    assert_eq!(
        queued.observation.snapshot.queue_bytes,
        total_command_pending
    );
    assert_eq!(queued.observation.writer_pending_bytes, 0);
    assert!(
        !queued.command_queue.can_enqueue_stream_ordered_frame(),
        "bounded queue admission remains full before the writer dequeues a command",
    );
    assert_eq!(
        response_completion_snapshot(&queued).queue_bytes,
        total_command_pending,
    );

    let dequeued = try_recv_reliable_path_command(&mut receivers)
        .expect("writer dequeues the first response command");
    let dequeued_writer_subset = reliable_path_command_pending_bytes(&dequeued) as u64;
    let writing = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target while writer owns a command");
    assert_eq!(
        commands.pending_bytes(),
        total_command_pending,
        "dequeue retains the total command charge until the writer releases it",
    );
    assert_eq!(
        writing.observation.snapshot.queue_bytes,
        total_command_pending
    );
    assert_eq!(
        writing.observation.writer_pending_bytes, dequeued_writer_subset,
        "writer pending is an exact subset of total command pending",
    );
    assert!(
        writing.command_queue.can_enqueue_stream_ordered_frame(),
        "dequeue releases bounded queue admission independently of byte-charge lifetime",
    );
    let writing_completion = response_completion_snapshot(&writing);

    let mut native_floor = writing.clone();
    native_floor.observation.native_drain_observed = true;
    native_floor.observation.native_queue_bytes = total_command_pending + 1_024;
    let native_floor_completion = response_completion_snapshot(&native_floor);

    receivers.release_pending_command_bytes(dequeued_writer_subset as usize);
    let released = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target after writer release");
    assert_eq!(released.observation.writer_pending_bytes, 0);
    assert_eq!(
        released.observation.snapshot.queue_bytes,
        total_command_pending - dequeued_writer_subset,
        "writer release removes its charge while the second queued command remains",
    );

    assert_eq!(
        writing_completion.queue_bytes, total_command_pending,
        "completion work must not add the dequeued writer subset to the total command charge",
    );
    assert_eq!(
        native_floor_completion.queue_bytes, native_floor.observation.native_queue_bytes,
        "an observed native queue remains a floor, not another reason to add the writer subset",
    );

    let remaining = try_recv_reliable_path_command(&mut receivers)
        .expect("writer dequeues the remaining response command");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&remaining));
}

#[test]
fn t04b_response_product_headroom_is_not_revoked_by_adverse_completion_inference() {
    let payload_bytes = 64 * 1024;
    let lower_bytes = 8 * 1024 * 1024_u64;
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        80.0,
        lower_bytes,
        16 * 1024 * 1024,
        true,
    );
    block_data_queue(&mut owner);
    let mut favorable = response_target(1, UnderlayProtocol::Udp, 20.0, 0, 16 * 1024 * 1024, false);
    favorable.observation.snapshot.delivery_rate_bps = 500_000_000.0;
    favorable.observation.snapshot.pacing_rate_bps = 500_000_000.0;
    favorable.observation.snapshot.set_rttvar_for_test(1.0);
    favorable.observation.snapshot.loss_rate = 0.0;
    favorable.observation.snapshot.confidence = 1.0;
    favorable.observation.snapshot.active_flows = 1;

    let mut adverse = favorable.clone();
    adverse.observation.snapshot.set_rtt_for_test(800.0);
    adverse.observation.snapshot.delivery_rate_bps = 1_000_000.0;
    adverse.observation.snapshot.pacing_rate_bps = 1_000_000.0;
    adverse.observation.snapshot.set_rttvar_for_test(200.0);
    adverse.observation.snapshot.loss_rate = 0.20;
    adverse.observation.snapshot.confidence = 0.05;
    adverse.observation.snapshot.active_flows = 64;

    assert_eq!(
        (
            adverse.product_admission_active,
            adverse.observation.stale_for_original_data,
            adverse.command_queue.can_enqueue_stream_ordered_frame(),
            adverse.observation.snapshot.data_level_limit_bytes,
            adverse.observation.original_data_in_flight_bytes,
            adverse.observation.snapshot.data_level_bytes_in_flight,
            adverse.observation.product_assignment_qualified,
            adverse.observation.has_bulk_rate_evidence,
            adverse.observation.snapshot.carrier_inflight_limit_bytes,
        ),
        (
            favorable.product_admission_active,
            favorable.observation.stale_for_original_data,
            favorable.command_queue.can_enqueue_stream_ordered_frame(),
            favorable.observation.snapshot.data_level_limit_bytes,
            favorable.observation.original_data_in_flight_bytes,
            favorable.observation.snapshot.data_level_bytes_in_flight,
            favorable.observation.product_assignment_qualified,
            favorable.observation.has_bulk_rate_evidence,
            favorable.observation.snapshot.carrier_inflight_limit_bytes,
        ),
        "the variants share lifecycle, queue admission, Product P/debt/evidence, and configured carrier limits",
    );
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: lower_bytes,
    }];
    let select_candidate = |candidate: ResponseSenderPathTarget| {
        select_response_data_path(
            &[owner.clone(), candidate],
            TrafficClass::Throughput,
            payload_bytes,
            MuxLimits::default(),
            &lower,
            lower_bytes as usize,
        )
        .map(|selected| selected.observation.key)
    };

    assert_eq!(
        select_candidate(favorable.clone()),
        Some(favorable.observation.key)
    );
    assert_eq!(
        select_candidate(adverse),
        Some(favorable.observation.key),
        "adverse rate/RTT/jitter/loss/confidence/flow inference may rank this sole enqueueable path last, but cannot revoke unchanged Product and resource headroom",
    );
}

#[test]
fn response_data_queue_readiness_follows_its_traffic_class() {
    let mut target = response_target(0, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, true);
    block_data_queue(&mut target);

    assert!(
        select_response_data_path(
            std::slice::from_ref(&target),
            TrafficClass::Throughput,
            4096,
            MuxLimits::default(),
            &[],
            0,
        )
        .is_none(),
        "a full bulk queue remains backpressured",
    );
    assert_eq!(
        select_response_data_path(
            std::slice::from_ref(&target),
            TrafficClass::Latency,
            4096,
            MuxLimits::default(),
            &[],
            0,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "latency data may use its independent priority queue",
    );
}

#[test]
fn stale_response_output_is_excluded_until_it_is_the_only_live_output() {
    let mut stale = response_target(0, UnderlayProtocol::Tcp, 1.0, 0, 16 * 1024 * 1024, true);
    stale.observation.stale_for_original_data = true;
    let mut alternate = response_target(1, UnderlayProtocol::Udp, 40.0, 0, 16 * 1024 * 1024, false);

    assert_eq!(
        select(&[stale.clone(), alternate.clone()], &[], 0),
        Some(alternate.observation.key),
        "a live non-stale output owns all new OriginalData placement"
    );
    let mut draining = alternate.clone();
    draining.product_admission_active = false;
    assert_eq!(
        select(&[stale.clone(), draining], &[], 0),
        Some(stale.observation.key),
        "a Product-inactive drain cannot suppress the stale active fallback"
    );
    let mut probe_only = alternate.clone();
    probe_only.observation.snapshot.policy.probe_only = true;
    assert_eq!(
        select(&[stale.clone(), probe_only], &[], 0),
        Some(stale.observation.key),
        "an unschedulable non-stale output cannot suppress the stale active fallback"
    );
    block_data_queue(&mut alternate);
    assert_eq!(
        select(&[stale.clone(), alternate], &[], 0),
        None,
        "transient alternate backpressure does not reactivate stale placement"
    );
    assert_eq!(
        select(std::slice::from_ref(&stale), &[], 0),
        Some(stale.observation.key),
        "the still-live stale output is the sole-output liveness fallback"
    );

    let identity = crate::runtime::sender::ServerReinjectionOutputIdentity {
        key: stale.observation.key,
        incarnation: stale.observation.incarnation,
    };
    let frame = Frame::StreamData {
        stream_id: StreamId(1),
        offset: 0,
        payload: Bytes::from_static(b"repair"),
    };
    assert!(
        select_response_frame_path(
            std::slice::from_ref(&stale),
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::Classified,
            &[(identity.key, identity.incarnation)],
            Some(RelaySendCause::StaleResponsePathReinjection(identity)),
        )
        .is_none(),
        "stale recovery never reinjects onto its stale owner"
    );
}

#[test]
fn latency_response_does_not_wait_for_a_bulk_service_window() {
    let mut target = response_target(0, UnderlayProtocol::Tcp, 20.0, 0, 1024 * 1024, true);
    target.observation.snapshot.active_flows = 2;
    target.observation.snapshot.active_latency_sensitive_flows = 1;
    target.observation.snapshot.queue_bytes = 64 * 1024;
    target.observation.snapshot.data_level_limit_bytes = 24 * 1024;

    assert_eq!(
        select_response_data_path(
            &[target.clone()],
            TrafficClass::Latency,
            64,
            MuxLimits::default(),
            &[],
            0,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "waiting cannot reprioritize a latency frame ahead of an ordered carrier backlog",
    );
}

#[test]
fn latency_response_still_requires_exact_product_headroom() {
    let mut target = response_target(0, UnderlayProtocol::Tcp, 20.0, 0, 1024 * 1024, true);
    target.observation.snapshot.data_level_limit_bytes = 24 * 1024;
    target.observation.snapshot.data_level_bytes_in_flight = 24 * 1024;
    target.observation.original_data_in_flight_bytes = 24 * 1024;

    assert!(
        select_response_data_path(
            &[target],
            TrafficClass::Latency,
            64,
            MuxLimits::default(),
            &[],
            0,
        )
        .is_none(),
        "latency ranking cannot bypass exact Product O < P authority",
    );
}

#[test]
fn completion_time_selects_the_earliest_available_path() {
    let first = response_target(0, UnderlayProtocol::Tcp, 80.0, 0, 16 * 1024 * 1024, true);
    let later = response_target(1, UnderlayProtocol::Tcp, 5.0, 0, 16 * 1024 * 1024, false);

    assert_eq!(
        select(&[first, later.clone()], &[], 0),
        Some(later.observation.key)
    );
}

#[test]
fn authenticated_carrier_does_not_wait_for_redundant_stream_proof() {
    let validated = response_target(0, UnderlayProtocol::Tcp, 80.0, 0, 16 * 1024 * 1024, true);
    let mut unvalidated =
        response_target(1, UnderlayProtocol::Udp, 5.0, 0, 16 * 1024 * 1024, false);
    unvalidated.observation.has_path_proof_evidence = false;

    assert_eq!(
        select(&[validated.clone(), unvalidated.clone()], &[], 0),
        Some(unvalidated.observation.key),
        "carrier establishment and authenticated path join already authorize placement",
    );

    unvalidated.observation.has_path_proof_evidence = true;
    assert_eq!(
        select(&[validated, unvalidated.clone()], &[], 0),
        Some(unvalidated.observation.key),
        "proof completion admits the faster path without a timing threshold",
    );
}

#[test]
fn sole_tcp_path_is_not_double_limited_by_product_flight() {
    let mux_limits = MuxLimits::default();
    let mut target = response_target(0, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, true);
    let send_window =
        reliable_bulk_unproven_exploration_limit_bytes(target.observation.snapshot, mux_limits);
    target.observation.original_data_in_flight_bytes = send_window;
    target.observation.snapshot.bytes_in_flight = send_window;
    target.observation.snapshot.data_level_bytes_in_flight = send_window;
    target.observation.snapshot.carrier_inflight_limit_bytes = send_window;
    target.observation.has_bulk_rate_evidence = true;
    target.observation.snapshot.has_durable_product_progress = false;

    assert_eq!(
        select_response_data_path(
            &[target.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[],
            send_window as usize,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "one live carrier remains work-conserving under its native TCP controller"
    );
}

#[test]
fn sole_tcp_path_with_a_latency_flow_defers_native_arbitration_to_its_writer() {
    let mux_limits = MuxLimits::default();
    let product_flight = 2 * 1024 * 1024_u64;
    let mut target = response_target(
        0,
        UnderlayProtocol::Tcp,
        20.0,
        product_flight,
        16 * 1024 * 1024,
        true,
    );
    target.observation.snapshot.active_flows = 2;
    target.observation.snapshot.active_latency_sensitive_flows = 1;

    assert_eq!(
        select_response_data_path(
            &[target],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[],
            product_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(0),
        }),
        "sampled flow mix ranks completion but cannot replace the exact bounded writer reservation as native admission authority",
    );
}

#[test]
fn sole_quic_path_is_not_double_limited_by_product_flight() {
    let mux_limits = MuxLimits::default();
    let mut target = response_target(0, UnderlayProtocol::Udp, 20.0, 0, 16 * 1024 * 1024, true);
    let startup_flight =
        reliable_bulk_unproven_exploration_limit_bytes(target.observation.snapshot, mux_limits);
    target.observation.original_data_in_flight_bytes = startup_flight;
    target.observation.snapshot.bytes_in_flight = startup_flight;
    target.observation.snapshot.data_level_bytes_in_flight = startup_flight;
    target.observation.has_bulk_rate_evidence = true;
    target.observation.snapshot.has_durable_product_progress = false;

    assert_eq!(
        select_response_data_path(
            &[target.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[],
            startup_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "one live carrier remains work-conserving under Quinn's native controller",
    );
}

#[test]
fn sole_tcp_path_does_not_treat_sampled_native_shape_as_enqueue_credit() {
    let mux_limits = MuxLimits::default();
    let native_cwnd = 112 * 1024_u64;
    let product_flight = 10 * 1024 * 1024_u64;
    let mut target = response_target(
        0,
        UnderlayProtocol::Tcp,
        100.0,
        native_cwnd,
        native_cwnd,
        true,
    );
    target.observation.snapshot.has_durable_product_progress = false;
    target.observation.original_data_in_flight_bytes = product_flight;
    target.observation.snapshot.data_level_bytes_in_flight = product_flight;
    target.observation.snapshot.data_level_limit_bytes = product_flight + 64 * 1024;
    target.observation.snapshot.queue_bytes = product_flight - native_cwnd;

    assert_eq!(
        select_response_data_path(
            &[target.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[],
            product_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "exact queue readiness and the bounded writer head, not periodic cwnd/queue samples, own feed",
    );
}

#[test]
fn sole_tcp_path_without_native_telemetry_still_uses_the_bounded_writer_head() {
    let mux_limits = MuxLimits::default();
    let product_flight = 32 * 1024 * 1024_u64;
    let mut target = response_target(0, UnderlayProtocol::Tcp, 100.0, product_flight, 0, true);
    target.observation.snapshot.data_level_limit_bytes = product_flight + 64 * 1024;

    assert_eq!(
        select_response_data_path(
            &[target.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[],
            product_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "optional TCP telemetry cannot turn unknown native state into a closed Product gate",
    );
}

#[test]
fn sole_quic_path_defers_native_enqueue_authority_to_exact_writer_reservation() {
    let mux_limits = MuxLimits::default();
    let native_cwnd = 112 * 1024_u64;
    let product_flight = 10 * 1024 * 1024_u64;
    let mut target = response_target(
        0,
        UnderlayProtocol::Udp,
        100.0,
        native_cwnd,
        native_cwnd,
        true,
    );
    target.observation.snapshot.has_durable_product_progress = false;
    target.observation.original_data_in_flight_bytes = product_flight;
    target.observation.snapshot.data_level_bytes_in_flight = product_flight;
    target.observation.snapshot.queue_bytes = product_flight - native_cwnd;

    assert_eq!(
        select_response_data_path(
            &[target.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[],
            product_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(target.observation.key),
        "sampled native queue/cwnd are completion diagnostics; the exact bounded QUIC writer reservation owns native enqueue authority",
    );
}

#[test]
fn repair_debt_cannot_reopen_additional_path_original_credit() {
    let mux_limits = MuxLimits::default();
    let payload_bytes = 64 * 1024;
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        100.0,
        payload_bytes as u64,
        4 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.data_level_limit_bytes = 4 * 1024 * 1024;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: payload_bytes as u64,
    }];

    let native_window = 1024 * 1024_u64;
    let repair_flight = 64 * 1024_u64;
    let forward_ceiling = native_window
        + u64::try_from(reliable_bulk_carrier_feed_quantum_bytes(mux_limits))
            .expect("test feed quantum fits u64");
    let mut alternate = response_target(1, UnderlayProtocol::Udp, 5.0, 0, native_window, false);
    alternate.observation.snapshot.data_level_limit_bytes = forward_ceiling;
    alternate.observation.original_data_in_flight_bytes = 8 * 1024 * 1024;
    alternate.observation.snapshot.data_level_bytes_in_flight =
        alternate.observation.original_data_in_flight_bytes + repair_flight;

    assert_eq!(
        select_response_data_path(
            &[owner.clone(), alternate.clone()],
            TrafficClass::Throughput,
            payload_bytes,
            mux_limits,
            &lower,
            payload_bytes,
        )
        .map(|selected| selected.observation.key),
        Some(owner.observation.key),
        "retained OriginalData and repair debt cannot renew an additional path's forward credit",
    );

    alternate.observation.original_data_in_flight_bytes =
        forward_ceiling.saturating_sub(payload_bytes as u64);
    alternate.observation.snapshot.data_level_bytes_in_flight =
        alternate.observation.original_data_in_flight_bytes + repair_flight;
    assert_eq!(
        select_response_data_path(
            &[owner, alternate.clone()],
            TrafficClass::Throughput,
            payload_bytes,
            mux_limits,
            &lower,
            payload_bytes,
        )
        .map(|selected| selected.observation.key),
        Some(alternate.observation.key),
        "Data ACK progress below the live forward ceiling reopens the faster additional path",
    );
}

#[test]
fn sole_survivor_cannot_extend_a_nonlive_cross_path_frontier_without_bound() {
    let mux_limits = MuxLimits::default();
    let mut survivor = response_target(
        3,
        UnderlayProtocol::Udp,
        900.0,
        8 * 1024 * 1024,
        3 * 1024 * 1024,
        true,
    );
    survivor.observation.snapshot.data_level_limit_bytes = 3 * 1024 * 1024;
    survivor.observation.snapshot.data_level_bytes_in_flight = 8 * 1024 * 1024;
    let absent_owner = CarrierPathFlightDebt {
        key: crate::model::path::CarrierPathKey {
            underlay: UnderlayProtocol::Udp,
            path_id: crate::protocol::PathId(2),
        },
        output_incarnation: survivor.observation.incarnation.wrapping_add(1),
        bytes: 10 * 1024 * 1024,
    };

    assert!(
        select_response_data_path(
            &[survivor],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &[absent_owner],
            18 * 1024 * 1024,
        )
        .is_none(),
        "a sole survivor is still an additional output while another output owns the lower Data Sequence frontier",
    );
}

#[test]
fn clear_frontier_owner_remains_work_conserving_below_product_window() {
    let mux_limits = MuxLimits::default();
    let product_flight = 2 * 1024 * 1024_u64;
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        5.0,
        product_flight,
        512 * 1024,
        true,
    );
    owner.observation.snapshot.data_level_limit_bytes = product_flight + 64 * 1024;
    owner.observation.snapshot.bytes_in_flight = 0;
    let mut alternate = response_target(1, UnderlayProtocol::Udp, 50.0, 0, 16 * 1024 * 1024, false);
    block_data_queue(&mut alternate);
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: product_flight,
    }];

    assert_eq!(
        select_response_data_path(
            &[owner.clone(), alternate.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &lower,
            product_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(owner.observation.key),
        "the exact frontier owner remains work-conserving while Product credit remains",
    );
}

#[test]
fn live_response_frontier_cannot_bypass_an_exhausted_product_window() {
    let mux_limits = MuxLimits::default();
    let product_flight = 48 * 1024 * 1024_u64;
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        5.0,
        product_flight,
        512 * 1024,
        true,
    );
    owner.observation.snapshot.data_level_limit_bytes = 1024 * 1024;
    owner.observation.snapshot.bytes_in_flight = 0;
    let mut alternate = response_target(1, UnderlayProtocol::Udp, 50.0, 0, 16 * 1024 * 1024, false);
    block_data_queue(&mut alternate);
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: product_flight,
    }];

    assert!(
        select_response_data_path(
            &[owner.clone(), alternate.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &lower,
            product_flight as usize,
        )
        .is_none(),
        "a live contiguous owner cannot renew Product debt merely because TCP has native credit",
    );
    assert!(
        select_response_data_path_at_frontier(
            &[owner, alternate],
            TrafficClass::Throughput,
            64 * 1024,
            mux_limits,
            &lower,
            product_flight as usize,
            ReliableDataAckFrontierState::AuthoritativeGap,
        )
        .is_none(),
        "an authoritative gap remains blocked by the same exhausted Product authority",
    );
}

#[test]
fn unproven_path_payload_is_not_hard_capped_by_sampled_native_window() {
    let mut target = response_target(0, UnderlayProtocol::Tcp, 800.0, 0, 16 * 1024, true);
    target.observation.has_bulk_rate_evidence = false;
    target.observation.snapshot.has_durable_product_progress = false;
    target.observation.snapshot.product_progress_rate_bps = None;

    let selected = select_response_data_path_with_payload(
        &[target],
        TrafficClass::Throughput,
        64 * 1024,
        MuxLimits::default(),
        &[],
        0,
        ReliableDataAckFrontierState::Live,
    )
    .expect("unproven path with native credit");

    assert_eq!(
        selected.payload_bytes,
        64 * 1024,
        "sampled native flight is completion evidence, not user-space send credit",
    );
}

#[test]
fn additional_unproven_path_owns_at_most_one_startup_flight() {
    let mux_limits = MuxLimits::default();
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        80.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.product_assignment_qualified = false;
    let mut candidate = response_target(1, UnderlayProtocol::Tcp, 5.0, 0, 16 * 1024 * 1024, false);
    let exploration_limit =
        reliable_bulk_unproven_exploration_limit_bytes(candidate.observation.snapshot, mux_limits);
    candidate.observation.original_data_in_flight_bytes = exploration_limit;
    candidate.observation.snapshot.bytes_in_flight = exploration_limit;
    candidate.observation.snapshot.data_level_bytes_in_flight = exploration_limit;
    candidate.observation.product_assignment_qualified = false;
    candidate.observation.snapshot.has_durable_product_progress = false;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    let selected = select_response_data_path(
        &[owner.clone(), candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        (64 * 1024) + exploration_limit as usize,
    )
    .expect("the frontier owner remains eligible");
    assert_eq!(selected.observation.key, owner.observation.key);

    candidate.observation.original_data_in_flight_bytes = 0;
    candidate.observation.snapshot.bytes_in_flight = 0;
    candidate.observation.snapshot.data_level_bytes_in_flight = 0;
    let selected = select_response_data_path(
        &[owner.clone(), candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        64 * 1024,
    )
    .expect("Data ACK release opens another bounded exploration flight");
    assert_eq!(
        selected.observation.key, candidate.observation.key,
        "connection acknowledgement must not become a permanent per-path send quota",
    );

    candidate.observation.original_data_in_flight_bytes = exploration_limit;
    candidate.observation.snapshot.bytes_in_flight = exploration_limit;
    candidate.observation.snapshot.data_level_bytes_in_flight = exploration_limit;
    candidate.observation.product_assignment_qualified = true;
    candidate.observation.snapshot.has_durable_product_progress = true;
    let selected = select_response_data_path(
        &[owner, candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        (64 * 1024) + exploration_limit as usize,
    )
    .expect("durable Data ACK progress unlocks additional-path placement");
    assert_eq!(selected.observation.key, candidate.observation.key);
}

#[test]
fn recovered_quic_native_opportunity_receives_unique_product_before_product_rate_refresh() {
    let mux_limits = MuxLimits::default();
    let payload_bytes = 64 * 1024;
    let lead_flight = 8 * 1024 * 1024_u64;
    let mut lead = response_target(
        0,
        UnderlayProtocol::Tcp,
        100.0,
        lead_flight,
        2 * 1024 * 1024,
        true,
    );
    lead.observation.snapshot.delivery_rate_bps = 16_000_000.0;
    lead.observation.snapshot.pacing_rate_bps = 16_000_000.0;
    lead.observation.snapshot.carrier_delivery_rate_bps = Some(16_000_000.0);
    lead.observation.snapshot.product_progress_rate_bps = Some(16_000_000.0);

    let mut recovered = response_target(1, UnderlayProtocol::Udp, 100.0, 0, 6_250_000, false);
    // This is the reported recovery state: native QUIC has already exposed a
    // high delivery/pacing opportunity, while the path-local Product rate has
    // expired because no fresh unique range has yet completed on this output.
    recovered.observation.snapshot.delivery_rate_bps = 392_000_000.0;
    recovered.observation.snapshot.pacing_rate_bps = 471_000_000.0;
    recovered.observation.snapshot.carrier_delivery_rate_bps = Some(392_000_000.0);
    recovered.observation.snapshot.product_progress_rate_bps = None;
    recovered.observation.snapshot.has_durable_product_progress = false;
    recovered.observation.has_bulk_rate_evidence = true;

    let lower = [CarrierPathFlightDebt {
        key: lead.observation.key,
        output_incarnation: lead.observation.incarnation,
        bytes: lead_flight,
    }];

    assert_eq!(
        select_response_data_path(
            &[lead.clone(), recovered.clone()],
            TrafficClass::Throughput,
            payload_bytes,
            mux_limits,
            &lower,
            lead_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(recovered.observation.key),
        "fresh native completion evidence must admit real Product that refreshes the stale Product rate; stale Product evidence cannot create a circular no-work gate",
    );

    recovered.observation.snapshot.delivery_rate_bps = 351_000.0;
    recovered.observation.snapshot.pacing_rate_bps = 351_000.0;
    recovered.observation.snapshot.carrier_delivery_rate_bps = None;
    recovered.observation.has_bulk_rate_evidence = false;
    assert_eq!(
        select_response_data_path(
            &[lead, recovered.clone()],
            TrafficClass::Throughput,
            payload_bytes,
            mux_limits,
            &lower,
            lead_flight as usize,
        )
        .map(|selected| selected.observation.key),
        Some(recovered.observation.key),
        "even after the native rate sample expires, one bounded Product quantum completes before the lead's lower backlog and refreshes the recovered path without forced exploration",
    );
}

#[test]
fn mature_additional_tcp_output_keeps_fresh_product_completion_evidence() {
    let mux_limits = MuxLimits::default();
    let owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        80.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    let mut candidate = response_target(1, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, false);
    let startup_flight =
        reliable_bulk_unproven_exploration_limit_bytes(candidate.observation.snapshot, mux_limits);
    candidate.observation.original_data_in_flight_bytes = startup_flight;
    candidate.observation.snapshot.bytes_in_flight = startup_flight;
    candidate.observation.snapshot.data_level_bytes_in_flight = startup_flight;
    let native_rate_bps = 1_000_000.0;
    let product_rate_bps = 500_000_000.0;
    candidate.observation.snapshot.carrier_delivery_rate_bps = Some(native_rate_bps);
    candidate.observation.snapshot.delivery_rate_bps = product_rate_bps;
    candidate.observation.snapshot.product_progress_rate_bps = Some(product_rate_bps);
    candidate.observation.snapshot.has_durable_product_progress = true;
    candidate.observation.has_bulk_rate_evidence = true;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];
    let ordering_debt = (64 * 1024) + startup_flight as usize;

    let mut native_only = candidate.clone();
    native_only.observation.snapshot.delivery_rate_bps = native_rate_bps;
    native_only.observation.snapshot.product_progress_rate_bps = None;
    let native_selection = select_response_data_path(
        &[owner.clone(), native_only],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        ordering_debt,
    )
    .expect("the lower-frontier owner remains schedulable");
    assert_eq!(
        native_selection.observation.key, owner.observation.key,
        "the candidate's qualified native TCP completion cannot beat the existing lower frontier",
    );

    let selected = select_response_data_path(
        &[owner.clone(), candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        ordering_debt,
    )
    .expect("fresh Product completion keeps the mature additional output schedulable");
    assert_eq!(
        selected.observation.key, candidate.observation.key,
        "REGRESSION: a transient Additional-output role discarded fresh exact-output Product completion evidence and stranded mature TCP acquisition",
    );
}

#[test]
fn product_only_completion_fallback_remains_eligible_on_an_additional_tcp_path() {
    let mux_limits = MuxLimits::default();
    let owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        80.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    let mut candidate = response_target(1, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, false);
    let startup_flight =
        reliable_bulk_unproven_exploration_limit_bytes(candidate.observation.snapshot, mux_limits);
    candidate.observation.original_data_in_flight_bytes = startup_flight;
    candidate.observation.snapshot.bytes_in_flight = startup_flight;
    candidate.observation.snapshot.data_level_bytes_in_flight = startup_flight;
    candidate.observation.snapshot.carrier_delivery_rate_bps = None;
    candidate.observation.snapshot.delivery_rate_bps = 500_000_000.0;
    candidate.observation.snapshot.rate_scope = PathRateScope::PerFlowGoodput;
    candidate.observation.snapshot.product_progress_rate_bps = Some(500_000_000.0);
    candidate.observation.snapshot.has_durable_product_progress = true;
    candidate.observation.has_bulk_rate_evidence = true;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    let selected = select_response_data_path(
        &[owner, candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        (64 * 1024) + startup_flight as usize,
    )
    .expect("the Product-only completion fallback remains schedulable");
    assert_eq!(
        selected.observation.key, candidate.observation.key,
        "a missing native observation must not disable the RFC Product fallback",
    );
}

#[test]
fn product_raised_tcp_floor_remains_effective_for_the_contiguous_frontier() {
    let mux_limits = MuxLimits::default();
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        20.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.carrier_delivery_rate_bps = Some(1_000_000.0);
    owner.observation.snapshot.delivery_rate_bps = 500_000_000.0;
    owner.observation.snapshot.product_progress_rate_bps = Some(500_000_000.0);
    let mut candidate = response_target(1, UnderlayProtocol::Tcp, 80.0, 0, 16 * 1024 * 1024, false);
    let startup_flight =
        reliable_bulk_unproven_exploration_limit_bytes(candidate.observation.snapshot, mux_limits);
    candidate.observation.original_data_in_flight_bytes = startup_flight;
    candidate.observation.snapshot.bytes_in_flight = startup_flight;
    candidate.observation.snapshot.data_level_bytes_in_flight = startup_flight;
    candidate.observation.snapshot.carrier_delivery_rate_bps = Some(100_000_000.0);
    candidate.observation.snapshot.delivery_rate_bps = 100_000_000.0;
    candidate.observation.snapshot.product_progress_rate_bps = None;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];
    let ordering_debt = (64 * 1024) + startup_flight as usize;

    let mut native_only_owner = owner.clone();
    native_only_owner.observation.snapshot.delivery_rate_bps = 1_000_000.0;
    native_only_owner
        .observation
        .snapshot
        .product_progress_rate_bps = None;
    assert_eq!(
        select(
            &[native_only_owner, candidate.clone()],
            &lower,
            ordering_debt,
        ),
        Some(candidate.observation.key),
        "the faster candidate wins when the frontier has only its low native estimate",
    );
    assert_eq!(
        select(&[owner.clone(), candidate], &lower, ordering_debt),
        Some(owner.observation.key),
        "the current frontier retains its demonstrated Product completion floor",
    );
}

#[test]
fn queue_growth_moves_bulk_data_to_the_earlier_completion_path() {
    let mut left = response_target(0, UnderlayProtocol::Tcp, 10.0, 0, 16 * 1024 * 1024, true);
    let mut right = response_target(1, UnderlayProtocol::Tcp, 10.0, 0, 16 * 1024 * 1024, false);
    left.observation.snapshot.queue_bytes = 4 * 1024 * 1024;

    assert_eq!(
        select(&[left.clone(), right.clone()], &[], 0),
        Some(right.observation.key)
    );

    left.observation.snapshot.queue_bytes = 0;
    right.observation.snapshot.queue_bytes = 4 * 1024 * 1024;
    assert_eq!(
        select(&[left.clone(), right], &[], 0),
        Some(left.observation.key)
    );
}

#[test]
fn blocked_frontier_owner_allows_only_bounded_cold_path_startup() {
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        115.0,
        2 * 1024 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.product_assignment_qualified = false;
    block_data_queue(&mut owner);
    let mut cold = response_target(1, UnderlayProtocol::Tcp, 333.0, 0, 16 * 1024 * 1024, false);
    cold.observation.snapshot.delivery_rate_bps = 351_000.0;
    cold.observation.snapshot.pacing_rate_bps = 351_000.0;
    cold.observation.snapshot.confidence = 0.0;
    cold.observation.snapshot.app_limited = true;
    cold.observation.product_assignment_qualified = false;
    cold.observation.snapshot.has_durable_product_progress = false;
    cold.observation.has_bulk_rate_evidence = false;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 2 * 1024 * 1024,
    }];

    assert_eq!(
        select(&[owner.clone(), cold.clone()], &lower, 2 * 1024 * 1024),
        Some(cold.observation.key),
        "an unmeasured path can acquire a bounded exploration service flight",
    );
    let exploration = reliable_bulk_unproven_exploration_limit_bytes(
        cold.observation.snapshot,
        MuxLimits::default(),
    );
    cold.observation.original_data_in_flight_bytes = exploration;
    cold.observation.snapshot.data_level_bytes_in_flight = exploration;
    assert_eq!(
        select(&[owner, cold], &lower, 2 * 1024 * 1024),
        None,
        "cold-path exploration stops at its RFC 15.1 E_i envelope",
    );
}

#[test]
fn unqualified_fallback_rate_remains_completion_ranked_against_live_frontier() {
    let owner_flight = 16 * 1024 * 1024;
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        115.0,
        owner_flight,
        owner_flight,
        true,
    );
    owner.observation.snapshot.data_level_limit_bytes = owner_flight + 64 * 1024;

    let mut cold = response_target(1, UnderlayProtocol::Tcp, 333.0, 0, 16 * 1024 * 1024, false);
    cold.observation.snapshot.delivery_rate_bps = 351_000.0;
    cold.observation.snapshot.pacing_rate_bps = 351_000.0;
    cold.observation.snapshot.confidence = 1.0;
    cold.observation.snapshot.app_limited = false;
    cold.observation.snapshot.has_durable_product_progress = false;
    cold.observation.has_bulk_rate_evidence = false;

    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: owner_flight,
    }];

    assert_eq!(
        select(
            &[owner.clone(), cold.clone()],
            &lower,
            owner_flight as usize
        ),
        Some(owner.observation.key),
        "bounded acquisition is not priority over a lower-completion live frontier",
    );
}

#[test]
fn unmeasured_path_uses_completion_ranking_without_losing_bounded_liveness() {
    let mut measured = response_target(0, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, true);
    measured.observation.snapshot.product_progress_rate_bps = Some(500_000_000.0);
    let mut unmeasured =
        response_target(1, UnderlayProtocol::Tcp, 800.0, 0, 16 * 1024 * 1024, false);
    unmeasured.observation.has_bulk_rate_evidence = false;
    unmeasured.observation.snapshot.has_durable_product_progress = false;
    unmeasured.observation.snapshot.product_progress_rate_bps = None;
    unmeasured.observation.snapshot.delivery_rate_bps = 351_000.0;
    unmeasured.observation.snapshot.pacing_rate_bps = 351_000.0;
    let payload_bytes = 64 * 1024;

    assert_eq!(
        select(&[measured.clone(), unmeasured.clone()], &[], 0),
        Some(measured.observation.key),
        "lack of Product evidence does not override ordinary completion ranking"
    );

    let mut unavailable_measured = measured.clone();
    block_data_queue(&mut unavailable_measured);
    assert_eq!(
        select(&[unavailable_measured, unmeasured.clone()], &[], 0),
        Some(unmeasured.observation.key),
        "an unmeasured output remains a bounded liveness fallback when the qualified output cannot enqueue",
    );

    let mut faster_unmeasured = unmeasured.clone();
    faster_unmeasured.observation.snapshot.set_rtt_for_test(1.0);
    faster_unmeasured.observation.snapshot.delivery_rate_bps = 1_000_000_000.0;
    faster_unmeasured.observation.snapshot.pacing_rate_bps = 1_000_000_000.0;
    assert_eq!(
        select(&[measured.clone(), faster_unmeasured.clone()], &[], 0),
        Some(faster_unmeasured.observation.key),
        "an unmeasured output that genuinely has the lower modeled completion remains discoverable",
    );

    unmeasured.observation.original_data_in_flight_bytes = payload_bytes as u64;
    unmeasured.observation.snapshot.data_level_bytes_in_flight = payload_bytes as u64;
    assert_eq!(
        select(&[measured.clone(), unmeasured.clone()], &[], 0),
        Some(measured.observation.key),
        "the bounded startup cap does not grant another acquisition priority"
    );

    unmeasured.observation.original_data_in_flight_bytes = 0;
    unmeasured.observation.snapshot.data_level_bytes_in_flight = 0;
    unmeasured.observation.snapshot.product_progress_rate_bps = Some(351_000.0);
    assert_eq!(
        select(&[measured.clone(), unmeasured], &[], 0),
        Some(measured.observation.key),
        "after the first product sample, ordinary completion-time ranking resumes"
    );
}

#[test]
fn slow_unmeasured_acquisition_cannot_own_the_first_dsn_ahead_of_qualified_quic() {
    const OBJECT_BYTES: usize = 100_000;
    const FIRST_QUANTUM_BYTES: usize = 64 * 1024;

    let mut qualified_quic =
        response_target(0, UnderlayProtocol::Udp, 20.0, 0, 16 * 1024 * 1024, true);
    qualified_quic
        .observation
        .snapshot
        .product_progress_rate_bps = Some(500_000_000.0);

    // This is the exact post-idle/direction-switch state at issue: the TCP
    // attachment remains established but its directional Product evidence has
    // expired, so only the conservative startup prior remains.
    let mut unmeasured_tcp =
        response_target(1, UnderlayProtocol::Tcp, 800.0, 0, 16 * 1024 * 1024, false);
    unmeasured_tcp.observation.has_bulk_rate_evidence = false;
    unmeasured_tcp
        .observation
        .snapshot
        .has_durable_product_progress = false;
    unmeasured_tcp
        .observation
        .snapshot
        .product_progress_rate_bps = None;
    unmeasured_tcp.observation.snapshot.delivery_rate_bps = 351_000.0;
    unmeasured_tcp.observation.snapshot.pacing_rate_bps = 351_000.0;

    let selected = select_response_data_path(
        &[qualified_quic.clone(), unmeasured_tcp.clone()],
        TrafficClass::Throughput,
        FIRST_QUANTUM_BYTES,
        MuxLimits::default(),
        &[],
        0,
    )
    .expect("the qualified QUIC output is schedulable");

    // Committing this decision assigns offset zero to the selected exact
    // output. Any faster suffix then remains above this owner in Data-ACK order.
    let lower = [CarrierPathFlightDebt {
        key: selected.observation.key,
        output_incarnation: selected.observation.incarnation,
        bytes: FIRST_QUANTUM_BYTES as u64,
    }];
    assert_eq!(
        response_oldest_lower_flight_owner(&lower),
        Some((selected.observation.key, selected.observation.incarnation)),
    );

    let tcp_prefix_eta_ms = crate::scheduler::score_path(
        response_completion_snapshot(&unmeasured_tcp),
        TrafficClass::Throughput,
        FIRST_QUANTUM_BYTES,
    )
    .expect("unmeasured TCP startup prior is scoreable")
    .eta_ms;
    let qualified_only_object_eta_ms = crate::scheduler::score_path(
        response_completion_snapshot(&qualified_quic),
        TrafficClass::Throughput,
        OBJECT_BYTES,
    )
    .expect("qualified QUIC control is scoreable")
    .eta_ms;

    assert!(
        selected.observation.key != unmeasured_tcp.observation.key
            || tcp_prefix_eta_ms <= qualified_only_object_eta_ms,
        "unique offset-zero acquisition creates deterministic HOL: the unmeasured TCP prefix completes in {tcp_prefix_eta_ms:.3} ms, after the qualified-only QUIC control's whole 100 kB object in {qualified_only_object_eta_ms:.3} ms",
    );
    assert_eq!(
        selected.observation.key, qualified_quic.observation.key,
        "lack of directional evidence is an acquisition state, not authority to preempt a qualified lower-completion output",
    );
}

#[test]
fn backup_path_is_used_only_without_a_schedulable_regular_path() {
    let mut regular = response_target(0, UnderlayProtocol::Tcp, 50.0, 0, 16 * 1024 * 1024, true);
    let mut backup = response_target(1, UnderlayProtocol::Udp, 1.0, 0, 16 * 1024 * 1024, false);
    backup.observation.snapshot.policy.backup = true;

    assert_eq!(
        select(&[regular.clone(), backup.clone()], &[], 0),
        Some(regular.observation.key)
    );

    regular.observation.snapshot.state = PathState::Failed;
    assert_eq!(
        select(&[regular, backup.clone()], &[], 0),
        Some(backup.observation.key)
    );
}

#[test]
fn peer_backup_preference_is_directional_and_available_first() {
    let available = response_target(0, UnderlayProtocol::Tcp, 50.0, 0, 16 * 1024 * 1024, true);
    let mut peer_backup =
        response_target(1, UnderlayProtocol::Udp, 1.0, 0, 16 * 1024 * 1024, false);
    peer_backup.observation.snapshot.peer_usage = Some(PathUsage::Backup);

    assert_eq!(
        select(&[available.clone(), peer_backup.clone()], &[], 0),
        Some(available.observation.key)
    );

    let mut failed = available;
    failed.observation.snapshot.state = PathState::Failed;
    assert_eq!(
        select(&[failed, peer_backup.clone()], &[], 0),
        Some(peer_backup.observation.key)
    );
}

#[test]
fn ack_gap_reinjection_uses_distinct_repair_headroom_when_fresh_data_is_full() {
    let available = response_target(0, UnderlayProtocol::Tcp, 50.0, 0, 16 * 1024 * 1024, true);
    let mut backup = response_target(1, UnderlayProtocol::Udp, 1.0, 0, 16 * 1024 * 1024, false);
    backup.observation.snapshot.peer_usage = Some(PathUsage::Backup);
    block_data_queue(&mut backup);
    let frame = Frame::StreamData {
        stream_id: StreamId(9),
        offset: 0,
        payload: Bytes::from_static(b"repair"),
    };

    let selected = select_response_frame_path(
        &[available.clone(), backup.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[(available.observation.key, available.observation.incarnation)],
        Some(RelaySendCause::AckGapReinjection),
    )
    .expect("distinct reinjection path with repair headroom");
    assert_eq!(
        selected.observation.key, backup.observation.key,
        "connection-level gap reinjection may use Backup when the Available path owns the missing range",
    );

    let selected = select_response_frame_path(
        &[available.clone(), backup.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[(available.observation.key, available.observation.incarnation)],
        Some(RelaySendCause::TailReinjection),
    )
    .expect("distinct tail reinjection path");
    assert_eq!(
        selected.observation.key, backup.observation.key,
        "strict tail reinjection may use Backup only because same-path duplication is forbidden",
    );

    backup.observation.writer_pending_bytes = 1;
    let selected = select_response_frame_path(
        &[available.clone(), backup.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[(available.observation.key, available.observation.incarnation)],
        Some(RelaySendCause::AckGapReinjection),
    )
    .expect("sampled writer backlog does not revoke exact repair authority");
    assert_eq!(selected.observation.key, backup.observation.key);
    let selected = select_response_frame_path(
        &[available.clone(), backup.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[(available.observation.key, available.observation.incarnation)],
        Some(RelaySendCause::TailReinjection),
    )
    .expect("bounded tail recovery survives unrelated shared-carrier work");
    assert_eq!(selected.observation.key, backup.observation.key);
}

#[test]
fn persistent_ack_gap_model_requires_progress_but_bounded_repair_does_not() {
    let mut unproven = response_target(0, UnderlayProtocol::Tcp, 1.0, 0, 16 * 1024 * 1024, true);
    unproven.observation.has_bulk_rate_evidence = false;
    unproven.observation.snapshot.has_durable_product_progress = false;
    let proven = response_target(1, UnderlayProtocol::Udp, 40.0, 0, 16 * 1024 * 1024, false);
    let mut durable_only =
        response_target(2, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, false);
    durable_only.observation.has_bulk_rate_evidence = false;
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };

    let selected = select_response_frame_path(
        &[unproven.clone(), proven.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[],
        Some(RelaySendCause::PersistentAckGapReinjection),
    )
    .expect("measured persistent reinjection target");
    assert_eq!(selected.observation.key, proven.observation.key);
    assert!(
        select_response_frame_path(
            &[unproven.clone()],
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::StreamOrdered,
            &[],
            Some(RelaySendCause::PersistentAckGapReinjection),
        )
        .is_none(),
        "an output without observed delivery progress cannot take ownership of a persistent Data ACK gap",
    );
    assert!(
        select_response_frame_path(
            &[unproven.clone()],
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::StreamOrdered,
            &[],
            Some(RelaySendCause::AckGapReinjection),
        )
        .is_some(),
        "one bounded repair quantum needs a live carrier, not a mature rate sample",
    );
    let selected = select_response_frame_path(
        &[durable_only.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[],
        Some(RelaySendCause::PersistentAckGapReinjection),
    )
    .expect("Data ACK progress is sufficient reinjection eligibility");
    assert_eq!(selected.observation.key, durable_only.observation.key);
    assert!(
        select_response_frame_path(
            &[durable_only],
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::StreamOrdered,
            &[],
            Some(RelaySendCause::AckGapReinjection),
        )
        .is_some(),
        "the bounded recovery event must not depend on ACK sample timing once product delivery is proven",
    );

    let mut alternate = response_target(2, UnderlayProtocol::Udp, 1.0, 0, 16 * 1024 * 1024, false);
    alternate.observation.has_bulk_rate_evidence = false;
    alternate.observation.snapshot.has_durable_product_progress = false;
    assert!(
        select_response_frame_path(
            &[proven.clone(), alternate],
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::StreamOrdered,
            &[(proven.observation.key, proven.observation.incarnation)],
            Some(RelaySendCause::PersistentAckGapReinjection),
        )
        .is_none(),
        "native recovery retains a live original output until an alternate proves delivery progress",
    );
}

#[test]
fn ack_gap_reinjection_can_use_a_replacement_of_the_original_path_key() {
    let replacement = response_target(0, UnderlayProtocol::Tcp, 5.0, 0, 16 * 1024 * 1024, true);
    let old_incarnation = replacement.observation.incarnation.wrapping_add(1);
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };

    let selected = select_response_frame_path(
        std::slice::from_ref(&replacement),
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[(replacement.observation.key, old_incarnation)],
        Some(RelaySendCause::AckGapReinjection),
    )
    .expect("a replacement carrier is not the original output instance");

    assert_eq!(
        (selected.observation.key, selected.observation.incarnation),
        (
            replacement.observation.key,
            replacement.observation.incarnation
        )
    );
}

#[test]
fn ordinary_reinjection_ranks_native_backlog_without_turning_it_into_authority() {
    let original = response_target(0, UnderlayProtocol::Udp, 20.0, 0, 16 * 1024 * 1024, true);
    let mut busy_tcp = response_target(1, UnderlayProtocol::Tcp, 5.0, 0, 16 * 1024 * 1024, false);
    busy_tcp.observation.snapshot.queue_bytes = 8 * 1024 * 1024;
    busy_tcp.observation.native_queue_bytes = 8 * 1024 * 1024;
    busy_tcp.observation.native_drain_observed = true;
    let idle_tcp = response_target(2, UnderlayProtocol::Tcp, 15.0, 0, 16 * 1024 * 1024, false);
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };
    let avoid_original = [(original.observation.key, original.observation.incarnation)];

    let selected = select_response_frame_path(
        &[busy_tcp.clone(), idle_tcp.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &avoid_original,
        Some(RelaySendCause::AckGapReinjection),
    )
    .expect("idle TCP repair carrier");

    assert_eq!(
        (selected.observation.key, selected.observation.incarnation),
        (idle_tcp.observation.key, idle_tcp.observation.incarnation),
        "large native backlog remains completion-time evidence",
    );

    let mut fast_busy_tcp = busy_tcp.clone();
    fast_busy_tcp.observation.snapshot.queue_bytes = 64 * 1024;
    fast_busy_tcp.observation.native_queue_bytes = 64 * 1024;
    let slow_idle_tcp =
        response_target(3, UnderlayProtocol::Tcp, 800.0, 0, 16 * 1024 * 1024, false);
    let selected = select_response_frame_path(
        &[fast_busy_tcp.clone(), slow_idle_tcp.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &avoid_original,
        Some(RelaySendCause::AckGapReinjection),
    )
    .expect("drained TCP repair carrier");
    assert_eq!(
        selected.observation.key, fast_busy_tcp.observation.key,
        "the lower completion-time target wins without a sampled-idleness veto",
    );

    let selected = select_response_frame_path(
        std::slice::from_ref(&fast_busy_tcp),
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &avoid_original,
        Some(RelaySendCause::AckGapReinjection),
    )
    .expect("native backlog alone cannot veto the sole exact repair target");
    assert_eq!(selected.observation.key, fast_busy_tcp.observation.key);

    let selected = select_response_frame_path(
        std::slice::from_ref(&fast_busy_tcp),
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &avoid_original,
        Some(RelaySendCause::PersistentAckGapReinjection),
    )
    .expect("a measured earlier completion admits bounded busy-carrier repair");
    assert_eq!(selected.observation.key, fast_busy_tcp.observation.key);

    let bound = RelaySendCause::persistent_server_ack_gap_reinjection(
        crate::runtime::sender::ServerReinjectionOutputIdentity {
            key: fast_busy_tcp.observation.key,
            incarnation: fast_busy_tcp.observation.incarnation,
        },
        fast_busy_tcp.observation.snapshot,
    );
    let selected = select_response_frame_path(
        std::slice::from_ref(&fast_busy_tcp),
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &avoid_original,
        Some(bound),
    )
    .expect("the bound recovery target remains eligible until dispatch");
    assert_eq!(selected.observation.key, fast_busy_tcp.observation.key);
}

#[test]
fn ordinary_tcp_reinjection_does_not_require_sampled_native_sender_idleness() {
    let original = response_target(0, UnderlayProtocol::Udp, 20.0, 0, 16 * 1024 * 1024, true);
    let busy_tcp = response_target(
        1,
        UnderlayProtocol::Tcp,
        5.0,
        64 * 1024,
        16 * 1024 * 1024,
        false,
    );
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };

    let mut busy_tcp = busy_tcp;
    busy_tcp.observation.original_data_in_flight_bytes = 0;
    busy_tcp.observation.snapshot.data_level_bytes_in_flight = 0;
    busy_tcp.observation.native_drain_observed = true;
    busy_tcp.observation.native_queue_bytes = 1;
    busy_tcp.observation.writer_pending_bytes = 1;
    assert!(
        select_response_frame_path(
            &[busy_tcp],
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::StreamOrdered,
            &[(original.observation.key, original.observation.incarnation)],
            Some(RelaySendCause::AckGapReinjection),
        )
        .is_some(),
        "sampled native flight, native queue, and writer backlog are ranking evidence, not repair authority",
    );
}

#[test]
fn portable_tcp_reinjection_waits_for_exact_product_flight() {
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };

    for carrier_limit in [0, 16 * 1024 * 1024] {
        let mut tcp = response_target(1, UnderlayProtocol::Tcp, 5.0, 0, carrier_limit, false);
        tcp.observation.original_data_in_flight_bytes = 64 * 1024;
        tcp.observation.snapshot.data_level_bytes_in_flight = 64 * 1024;

        assert!(
            select_response_frame_path(
                std::slice::from_ref(&tcp),
                TrafficClass::Throughput,
                &frame,
                CarrierEmitMode::StreamOrdered,
                &[],
                Some(RelaySendCause::AckGapReinjection),
            )
            .is_none(),
            "without native drain evidence, exact product flight is the portable repair-readiness authority",
        );
        tcp.observation.original_data_in_flight_bytes = 0;
        tcp.observation.snapshot.data_level_bytes_in_flight = 0;
        assert!(
            select_response_frame_path(
                &[tcp],
                TrafficClass::Throughput,
                &frame,
                CarrierEmitMode::StreamOrdered,
                &[],
                Some(RelaySendCause::AckGapReinjection),
            )
            .is_some(),
            "TCP repair becomes eligible after exact product flight drains",
        );
    }
}

#[test]
fn quic_reinjection_retains_product_authority_without_sampled_native_idleness_gate() {
    let mut quic = response_target(1, UnderlayProtocol::Udp, 5.0, 0, 16 * 1024 * 1024, false);
    quic.observation.original_data_in_flight_bytes = 64 * 1024;
    quic.observation.snapshot.data_level_bytes_in_flight = 64 * 1024;
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };
    let select = |target: &ResponseSenderPathTarget| {
        select_response_frame_path(
            std::slice::from_ref(target),
            TrafficClass::Throughput,
            &frame,
            CarrierEmitMode::StreamOrdered,
            &[],
            Some(RelaySendCause::AckGapReinjection),
        )
    };

    assert!(select(&quic).is_none());
    quic.observation.original_data_in_flight_bytes = 0;
    quic.observation.snapshot.data_level_bytes_in_flight = 0;
    quic.observation.native_queue_bytes = 1;
    assert!(
        select(&quic).is_some(),
        "sampled native queue occupancy cannot veto exact repair authority",
    );
    quic.observation.native_queue_bytes = 0;
    quic.observation.writer_pending_bytes = 1;
    assert!(
        select(&quic).is_some(),
        "sampled writer backlog cannot veto exact repair authority",
    );
    quic.observation.writer_pending_bytes = 0;
    assert!(
        select(&quic).is_some(),
        "QUIC repair remains eligible after sampled writer backlog changes",
    );
}

#[test]
fn path_failure_prefers_measured_survivor_but_preserves_liveness_fallback() {
    let mut unproven = response_target(0, UnderlayProtocol::Tcp, 1.0, 0, 16 * 1024 * 1024, true);
    unproven.observation.has_bulk_rate_evidence = false;
    unproven.observation.snapshot.has_durable_product_progress = false;
    let proven = response_target(1, UnderlayProtocol::Udp, 40.0, 0, 16 * 1024 * 1024, false);
    let frame = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };

    let selected = select_response_frame_path(
        &[unproven.clone(), proven.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[],
        Some(RelaySendCause::PathFailureReinjection),
    )
    .expect("measured failed-path survivor");
    assert_eq!(selected.observation.key, proven.observation.key);

    let mut busy_unproven = unproven.clone();
    busy_unproven.observation.writer_pending_bytes = 1;
    busy_unproven.observation.native_queue_bytes = 1;
    let selected = select_response_frame_path(
        &[busy_unproven.clone()],
        TrafficClass::Throughput,
        &frame,
        CarrierEmitMode::StreamOrdered,
        &[],
        Some(RelaySendCause::PathFailureReinjection),
    )
    .expect("live unmeasured fallback");
    assert_eq!(selected.observation.key, busy_unproven.observation.key);
}

#[test]
fn terminal_fin_replay_prefers_an_output_other_than_the_first_fin() {
    let quic = response_target(0, UnderlayProtocol::Udp, 20.0, 0, 16 * 1024 * 1024, false);
    let other_quic = response_target(2, UnderlayProtocol::Udp, 25.0, 0, 16 * 1024 * 1024, false);
    let ingress = response_target(1, UnderlayProtocol::Tcp, 60.0, 0, 16 * 1024 * 1024, true);
    let fin = Frame::StreamFin {
        stream_id: StreamId(9),
        final_offset: 1024,
    };
    let select_fin = |targets: &[ResponseSenderPathTarget], avoid: &[ResponseOutputIdentity]| {
        select_response_frame_path(
            targets,
            TrafficClass::Latency,
            &fin,
            CarrierEmitMode::StreamOrdered,
            avoid,
            None,
        )
        .map(|target| target.observation.key)
    };
    let identity = |target: &ResponseSenderPathTarget| {
        [(target.observation.key, target.observation.incarnation)]
    };
    let all = [quic.clone(), other_quic.clone(), ingress.clone()];

    assert_eq!(
        select_fin(&all, &[]),
        Some(quic.observation.key),
        "the first FIN follows completion time"
    );
    assert_eq!(
        select_fin(&all, &identity(&quic)),
        Some(ingress.observation.key),
        "the replay answers on the requester's latest ingress, not the next fastest output"
    );
    assert_eq!(
        select_fin(&all, &identity(&ingress)),
        Some(quic.observation.key),
        "when the first FIN used that ingress, the replay takes the fastest other output"
    );
    assert_eq!(
        select_fin(std::slice::from_ref(&quic), &identity(&quic)),
        Some(quic.observation.key),
        "a sole live output still carries the replay"
    );
}

#[test]
fn terminal_fin_alternate_uses_forward_service_and_keeps_feedback_and_fallback() {
    for proven_underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let first = response_target(0, UnderlayProtocol::Udp, 5.0, 0, 16 * 1024 * 1024, false);
        let mut ingress =
            response_target(1, UnderlayProtocol::Udp, 10.0, 0, 16 * 1024 * 1024, true);
        ingress.observation.product_assignment_qualified = false;
        let mut proven = response_target(2, proven_underlay, 60.0, 0, 16 * 1024 * 1024, false);
        let fin = Frame::StreamFin {
            stream_id: StreamId(9),
            final_offset: 1024,
        };
        let maximum = Frame::StreamMaxData {
            stream_id: StreamId(9),
            max_offset: 2048,
        };
        let avoid = [(first.observation.key, first.observation.incarnation)];
        let choose =
            |proven: &ResponseSenderPathTarget, frame: &Frame, avoid: &[ResponseOutputIdentity]| {
                select_response_frame_path_for_extent(
                    [&first, &ingress, proven].into_iter(),
                    TrafficClass::Latency,
                    frame,
                    CarrierEmitMode::StreamOrdered,
                    avoid,
                    None,
                    0,
                )
                .map(|t| t.observation.key)
            };
        assert_eq!(choose(&proven, &fin, &[]), Some(first.observation.key));
        assert_eq!(
            choose(&proven, &maximum, &[]),
            Some(ingress.observation.key)
        );
        assert_eq!(choose(&proven, &fin, &avoid), Some(proven.observation.key));
        proven.observation.stale_for_original_data = true;
        assert_eq!(choose(&proven, &fin, &avoid), Some(ingress.observation.key));
        proven.observation.stale_for_original_data = false;
        proven.product_admission_active = false;
        assert_eq!(choose(&proven, &fin, &avoid), Some(ingress.observation.key));
    }
}

#[test]
fn tcp_and_quic_paths_share_one_completion_time_decision() {
    let tcp = response_target(0, UnderlayProtocol::Tcp, 80.0, 0, 16 * 1024 * 1024, true);
    let quic = response_target(1, UnderlayProtocol::Udp, 5.0, 0, 16 * 1024 * 1024, false);

    assert_eq!(
        select(&[tcp, quic.clone()], &[], 0),
        Some(quic.observation.key)
    );
}

#[test]
fn cross_underlay_path_can_add_capacity_with_bounded_ordering_debt() {
    let tcp = response_target(
        0,
        UnderlayProtocol::Tcp,
        80.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    let quic = response_target(1, UnderlayProtocol::Udp, 5.0, 0, 16 * 1024 * 1024, false);
    let lower = [CarrierPathFlightDebt {
        key: tcp.observation.key,
        output_incarnation: tcp.observation.incarnation,
        bytes: 64 * 1024,
    }];

    let selected = select_response_data_path(
        &[tcp, quic.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        MuxLimits::default(),
        &lower,
        64 * 1024,
    )
    .expect("bounded cross-underlay work has completion gain");
    assert_eq!(selected.observation.key, quic.observation.key);
}

#[test]
fn exact_lower_flight_owner_continues_within_measured_hysteresis() {
    let mut owner = response_target(
        0,
        UnderlayProtocol::Udp,
        10.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.set_rttvar_for_test(3.0);
    let mut challenger = response_target(1, UnderlayProtocol::Tcp, 9.0, 0, 16 * 1024 * 1024, false);
    challenger.observation.snapshot.set_rttvar_for_test(3.0);
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    let selected = select_response_data_path(
        &[owner.clone(), challenger],
        TrafficClass::Throughput,
        64 * 1024,
        MuxLimits::default(),
        &lower,
        64 * 1024,
    )
    .expect("both qualified carriers remain schedulable");
    assert_eq!(
        selected.observation.key, owner.observation.key,
        "the exact lower-flight owner must not flap on a sub-jitter completion difference",
    );
}

#[test]
fn response_owner_hysteresis_does_not_activate_unused_quic_credit() {
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        100.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.set_rttvar_for_test(3.0);
    let mut underfed = response_target(1, UnderlayProtocol::Udp, 103.0, 0, 16 * 1024 * 1024, false);
    underfed.observation.snapshot.set_rttvar_for_test(3.0);
    underfed.observation.snapshot.app_limited = true;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    let owner_eta = scheduler::score_path(
        owner.observation.snapshot,
        TrafficClass::Throughput,
        64 * 1024,
    )
    .expect("owner score")
    .eta_ms;
    let underfed_eta = scheduler::score_path(
        underfed.observation.snapshot,
        TrafficClass::Throughput,
        64 * 1024,
    )
    .expect("underfed score")
    .eta_ms;
    assert!(
        underfed_eta > owner_eta
            && underfed_eta
                <= owner_eta + owner.observation.snapshot.transport_timing().rttvar_ms(),
        "the fixture must keep acquisition inside measured completion uncertainty",
    );
    assert_eq!(
        select(&[owner.clone(), underfed.clone()], &lower, 64 * 1024),
        Some(owner.observation.key),
        "response placement must not activate a path merely because its QUIC controller is app-limited",
    );
    assert_eq!(
        select_response_data_path(
            &[owner.clone(), underfed.clone()],
            TrafficClass::Latency,
            64 * 1024,
            MuxLimits::default(),
            &lower,
            64 * 1024,
        )
        .map(|target| target.observation.key),
        Some(owner.observation.key),
        "QUIC-window acquisition must not change latency placement",
    );
}

#[test]
fn tcp_delivery_sample_app_limited_flag_does_not_preempt_response_owner() {
    let mut owner = response_target(
        0,
        UnderlayProtocol::Udp,
        100.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.set_rttvar_for_test(3.0);
    let mut sampled_tcp =
        response_target(1, UnderlayProtocol::Tcp, 103.0, 0, 16 * 1024 * 1024, false);
    sampled_tcp.observation.snapshot.set_rttvar_for_test(3.0);
    sampled_tcp.observation.snapshot.app_limited = true;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    assert_eq!(
        select(&[owner.clone(), sampled_tcp], &lower, 64 * 1024),
        Some(owner.observation.key),
        "TCP_INFO delivery-sample classification cannot override lower-owner hysteresis",
    );
}

#[test]
fn materially_slower_underfed_native_credit_cannot_preempt_the_live_frontier() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let owner_underlay = match underlay {
            UnderlayProtocol::Tcp => UnderlayProtocol::Udp,
            UnderlayProtocol::Udp => UnderlayProtocol::Tcp,
        };
        let mut owner = response_target(0, owner_underlay, 80.0, 64 * 1024, 16 * 1024 * 1024, true);
        owner.observation.snapshot.set_rttvar_for_test(20.0);
        owner.observation.snapshot.delivery_rate_bps = 555_000_000.0;
        owner.observation.snapshot.pacing_rate_bps = 555_000_000.0;

        let mut underfed = response_target(1, underlay, 100.0, 0, 16 * 1024 * 1024, false);
        underfed.observation.snapshot.set_rttvar_for_test(20.0);
        underfed.observation.snapshot.delivery_rate_bps = 351_000.0;
        underfed.observation.snapshot.pacing_rate_bps = 351_000.0;
        underfed.observation.snapshot.app_limited = true;
        underfed.observation.has_bulk_rate_evidence = false;
        let lower = [CarrierPathFlightDebt {
            key: owner.observation.key,
            output_incarnation: owner.observation.incarnation,
            bytes: 4 * 1024 * 1024,
        }];

        let owner_eta = scheduler::score_path(
            owner.observation.snapshot,
            TrafficClass::Throughput,
            64 * 1024,
        )
        .expect("owner score")
        .eta_ms;
        let underfed_eta = scheduler::score_path(
            underfed.observation.snapshot,
            TrafficClass::Throughput,
            64 * 1024,
        )
        .expect("underfed score")
        .eta_ms;
        assert!(
            underfed_eta > owner_eta + owner.observation.snapshot.transport_timing().rttvar_ms(),
            "the fixture must reproduce a materially later underfed carrier: owner={owner_eta:.3} ms underfed={underfed_eta:.3} ms",
        );
        assert_eq!(
            select(&[owner.clone(), underfed], &lower, 4 * 1024 * 1024),
            Some(owner.observation.key),
            "current native starvation is acquisition evidence, not authority to put a materially later {underlay:?} range below the live frontier",
        );
    }
}

#[test]
fn material_completion_gain_preempts_lower_flight_owner_hysteresis() {
    let mut owner = response_target(
        0,
        UnderlayProtocol::Udp,
        40.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.set_rttvar_for_test(3.0);
    let mut challenger = response_target(1, UnderlayProtocol::Tcp, 9.0, 0, 16 * 1024 * 1024, false);
    challenger.observation.snapshot.set_rttvar_for_test(3.0);
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    assert_eq!(
        select(&[owner, challenger.clone()], &lower, 64 * 1024),
        Some(challenger.observation.key),
        "measured hysteresis must not preserve a materially slower frontier owner",
    );
}

#[test]
fn queue_growth_beyond_one_quantum_preempts_lower_flight_owner_hysteresis() {
    let mut owner = response_target(
        0,
        UnderlayProtocol::Udp,
        10.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.snapshot.set_rttvar_for_test(100.0);
    owner.observation.snapshot.queue_bytes = 2 * 64 * 1024;
    let mut challenger = response_target(1, UnderlayProtocol::Tcp, 9.0, 0, 16 * 1024 * 1024, false);
    challenger.observation.snapshot.set_rttvar_for_test(100.0);
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    assert_eq!(
        select(&[owner, challenger.clone()], &lower, 64 * 1024),
        Some(challenger.observation.key),
        "hysteresis must not hide more than one scheduling quantum of queue growth",
    );
}

#[test]
fn replacement_path_gets_bounded_credit_without_inheriting_old_incarnation() {
    let replacement = response_target(0, UnderlayProtocol::Tcp, 100.0, 0, 64 * 1024 * 1024, true);
    let lower = [CarrierPathFlightDebt {
        key: replacement.observation.key,
        output_incarnation: replacement.observation.incarnation.saturating_add(1),
        bytes: 16 * 1024 * 1024,
    }];

    assert!(
        select_response_data_path(
            &[replacement],
            TrafficClass::Throughput,
            64 * 1024,
            MuxLimits::default(),
            &lower,
            16 * 1024 * 1024,
        )
        .is_some(),
        "a replacement remains a bounded failover candidate without inheriting the old range",
    );
}

#[test]
fn shared_product_queue_does_not_become_path_assigned_work() {
    let mut left = response_target(0, UnderlayProtocol::Tcp, 10.0, 0, 16 * 1024 * 1024, true);
    let mut right = response_target(1, UnderlayProtocol::Tcp, 10.0, 0, 16 * 1024 * 1024, false);
    left.observation.snapshot.data_level_queue_bytes = 32 * 1024 * 1024;
    right.observation.snapshot.data_level_queue_bytes = 32 * 1024 * 1024;
    right.observation.snapshot.queue_bytes = 1024 * 1024;

    assert_eq!(
        select(&[left.clone(), right], &[], 0),
        Some(left.observation.key)
    );
}

#[test]
fn shared_reorder_envelope_allows_metric_selection_within_the_limit() {
    let mux_limits = MuxLimits {
        max_reorder_bytes: 128 * 1024,
        max_stream_window_bytes: 128 * 1024,
        ..MuxLimits::default()
    };
    let owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        20.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    let alternate = response_target(1, UnderlayProtocol::Udp, 1.0, 0, 16 * 1024 * 1024, false);
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    let selected = select_response_data_path(
        &[owner.clone(), alternate],
        TrafficClass::Throughput,
        64 * 1024,
        mux_limits,
        &lower,
        64 * 1024,
    )
    .expect("one more quantum fits the shared reorder envelope");
    assert_eq!(
        selected.observation.key,
        CarrierPathKey {
            underlay: UnderlayProtocol::Udp,
            path_id: PathId(1),
        },
        "path metrics, not the carrier family of the lower range, choose among candidates inside the shared envelope",
    );
}

#[test]
fn inferred_pipe_does_not_stop_offsets_inside_configured_product_resources() {
    let payload = 64 * 1024;
    let owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        100.0,
        1024 * 1024,
        64 * 1024 * 1024,
        true,
    );
    let alternate = response_target(
        1,
        UnderlayProtocol::Tcp,
        100.0,
        16 * 1024 * 1024,
        64 * 1024 * 1024,
        false,
    );
    let lower = [
        CarrierPathFlightDebt {
            key: owner.observation.key,
            output_incarnation: owner.observation.incarnation,
            bytes: 1024 * 1024,
        },
        CarrierPathFlightDebt {
            key: alternate.observation.key,
            output_incarnation: alternate.observation.incarnation,
            bytes: 16 * 1024 * 1024,
        },
    ];

    assert!(
        select_response_data_path(
            &[owner, alternate],
            TrafficClass::Throughput,
            payload,
            MuxLimits::default(),
            &lower,
            17 * 1024 * 1024,
        )
        .is_some(),
        "inferred BDP may affect ordering but cannot replace configured W/P admission",
    );
}

#[test]
fn failed_paths_do_not_receive_new_data() {
    let mut tcp = response_target(0, UnderlayProtocol::Tcp, 1.0, 0, 16 * 1024 * 1024, true);
    let mut quic = response_target(1, UnderlayProtocol::Udp, 1.0, 0, 16 * 1024 * 1024, false);
    tcp.observation.snapshot.state = PathState::Failed;
    quic.observation.snapshot.state = PathState::Failed;

    assert_eq!(select(&[tcp, quic], &[], 0), None);
}

#[test]
fn unqualified_lower_owner_cannot_exceed_qualification_floor_when_qualified_regular_peer_exists() {
    let limits = MuxLimits::default();
    let floor = crate::model::capacity::reliable_path_startup_sample_limit_bytes(limits);
    let mut healthy = response_target(0, UnderlayProtocol::Tcp, 30.0, 0, 16 * 1024 * 1024, true);
    healthy.observation.product_assignment_qualified = true;
    block_data_queue(&mut healthy);

    // Unqualified impaired path holds the lowest offset (e.g. after healthy
    // already ACKed earlier bytes) and already has `floor` bytes in flight.
    let mut impaired = response_target(
        1,
        UnderlayProtocol::Udp,
        200.0,
        floor,
        16 * 1024 * 1024,
        false,
    );
    impaired.observation.product_assignment_qualified = false;
    impaired.observation.snapshot.has_durable_product_progress = false;
    let lower = [CarrierPathFlightDebt {
        key: impaired.observation.key,
        output_incarnation: impaired.observation.incarnation,
        bytes: floor,
    }];

    assert!(
        select_response_data_path(
            &[healthy, impaired.clone()],
            TrafficClass::Throughput,
            64 * 1024,
            limits,
            &lower,
            floor as usize,
        )
        .is_none(),
        "an unqualified lower owner must not bypass the qualification floor when a qualified regular peer exists"
    );

    // Sole-survivor preserves full work-conserving headroom even while unqualified.
    assert!(
        select_response_data_path(
            &[impaired],
            TrafficClass::Throughput,
            64 * 1024,
            limits,
            &lower,
            floor as usize,
        )
        .is_some(),
        "sole survivor must retain work-conserving headroom"
    );
}

const FRONTIER_CAP_QUANTUM_BYTES: usize = 64 * 1024;

/// A qualified regular peer whose queue is full beside an unqualified owner
/// of the lowest outstanding range, so the owner is the only output that can
/// take the next quantum. A selection therefore shows the unqualified-frontier
/// floor cap did not refuse it.
struct ResponseFrontierCapScenario {
    peer: ResponseSenderPathTarget,
    owner: ResponseSenderPathTarget,
}

impl ResponseFrontierCapScenario {
    fn new(owner_flight_bytes: u64) -> Self {
        let mut peer = response_target(0, UnderlayProtocol::Tcp, 30.0, 0, 16 * 1024 * 1024, true);
        // Momentary queue capacity is not part of the cap premise.
        block_data_queue(&mut peer);
        let mut owner = response_target(
            1,
            UnderlayProtocol::Udp,
            200.0,
            owner_flight_bytes,
            16 * 1024 * 1024,
            false,
        );
        owner.observation.product_assignment_qualified = false;
        owner.observation.snapshot.has_durable_product_progress = false;
        Self { peer, owner }
    }

    fn select(&self) -> Option<ResponseDataPathSelection> {
        let flight = self.owner.observation.original_data_in_flight_bytes;
        let lower = [CarrierPathFlightDebt {
            key: self.owner.observation.key,
            output_incarnation: self.owner.observation.incarnation,
            bytes: flight,
        }];
        select_response_data_path_with_payload(
            &[self.peer.clone(), self.owner.clone()],
            TrafficClass::Throughput,
            FRONTIER_CAP_QUANTUM_BYTES,
            MuxLimits::default(),
            if flight == 0 { &[] } else { &lower },
            flight as usize,
            ReliableDataAckFrontierState::Live,
        )
    }

    fn selects_owner(&self) -> bool {
        self.select()
            .is_some_and(|selection| selection.target.observation.key == self.owner.observation.key)
    }
}

fn response_qualification_floor_bytes() -> u64 {
    crate::model::capacity::reliable_path_startup_sample_limit_bytes(MuxLimits::default())
}

#[test]
fn unqualified_response_owner_is_capped_at_the_floor_beside_a_qualified_regular_peer() {
    let floor = response_qualification_floor_bytes();
    assert_eq!(floor, 262_144);
    let quantum = FRONTIER_CAP_QUANTUM_BYTES as u64;

    // The complete quantum must fit: a flight of exactly `F` after placement
    // is admitted, one byte more is not.
    let fits = ResponseFrontierCapScenario::new(floor - quantum);
    let selection = fits
        .select()
        .expect("an unqualified owner may hold exactly F");
    assert_eq!(selection.target.observation.key, fits.owner.observation.key);
    assert_eq!(selection.payload_bytes, FRONTIER_CAP_QUANTUM_BYTES);
    assert_eq!(
        selection.position,
        BulkCandidatePosition::AdditionalPath,
        "a capped output is placed as an additional output even while it owns the frontier"
    );
    let exceeds = ResponseFrontierCapScenario::new(floor - quantum + 1);
    assert!(
        exceeds.select().is_none(),
        "an unqualified owner is not admitted beyond F while a qualified regular peer exists"
    );

    // The cap is the complete admission rule for a capped output. No other
    // progress observation enlarges it.
    let mut other_progress = ResponseFrontierCapScenario::new(floor);
    other_progress
        .owner
        .observation
        .snapshot
        .has_durable_product_progress = true;
    assert!(other_progress.select().is_none());

    // Qualification ends the cap and restores the frontier position.
    let mut qualified = ResponseFrontierCapScenario::new(floor);
    qualified.owner.observation.product_assignment_qualified = true;
    qualified
        .owner
        .observation
        .snapshot
        .has_durable_product_progress = true;
    let selection = qualified.select().expect("a qualified owner is not capped");
    assert_eq!(
        selection.target.observation.key,
        qualified.owner.observation.key
    );
    assert_eq!(
        selection.position,
        BulkCandidatePosition::ContiguousFrontier
    );
}

#[test]
fn response_frontier_cap_ignores_peers_that_cannot_take_the_withheld_bytes() {
    let floor = response_qualification_floor_bytes();
    let uncapped = |name: &str, scenario: &ResponseFrontierCapScenario| {
        assert!(
            scenario.selects_owner(),
            "{name} peer must not cap the unqualified owner"
        );
    };

    let mut unqualified = ResponseFrontierCapScenario::new(floor);
    unqualified.peer.observation.product_assignment_qualified = false;
    uncapped("unqualified", &unqualified);

    let mut backup = ResponseFrontierCapScenario::new(floor);
    backup.peer.observation.snapshot.policy.backup = true;
    uncapped("locally backup", &backup);

    let mut peer_backup = ResponseFrontierCapScenario::new(floor);
    peer_backup.peer.observation.snapshot.peer_usage = Some(PathUsage::Backup);
    uncapped("peer-declared backup", &peer_backup);

    let mut expensive = ResponseFrontierCapScenario::new(floor);
    expensive.peer.observation.snapshot.policy.expensive = true;
    uncapped("expensive", &expensive);

    let mut stale = ResponseFrontierCapScenario::new(floor);
    stale.peer.observation.stale_for_original_data = true;
    uncapped("stale", &stale);

    let mut closed = ResponseFrontierCapScenario::new(floor);
    closed.peer.product_admission_active = false;
    uncapped("admission-closed", &closed);

    for state in [PathState::Failed, PathState::Draining] {
        let mut unschedulable = ResponseFrontierCapScenario::new(floor);
        unschedulable.peer.observation.snapshot.state = state;
        uncapped("unschedulable", &unschedulable);
    }

    let mut bulk_forbidden = ResponseFrontierCapScenario::new(floor);
    bulk_forbidden.peer.observation.snapshot.policy.bulk_allowed = false;
    uncapped("lane-ineligible", &bulk_forbidden);

    // Control: the same scenario with nothing changed is capped.
    assert!(ResponseFrontierCapScenario::new(floor).select().is_none());
}

#[test]
fn unqualified_response_output_is_not_first_owner_beside_a_qualified_regular_peer() {
    // No output owns a lower range (`O = 0`).
    let capped = ResponseFrontierCapScenario::new(0);
    let selection = capped
        .select()
        .expect("an unqualified output still explores up to F");
    assert_eq!(
        selection.target.observation.key,
        capped.owner.observation.key
    );
    assert_eq!(selection.position, BulkCandidatePosition::AdditionalPath);

    let mut no_qualified_peer = ResponseFrontierCapScenario::new(0);
    no_qualified_peer
        .peer
        .observation
        .product_assignment_qualified = false;
    let selection = no_qualified_peer
        .select()
        .expect("without a qualified regular peer the first-owner rule is unchanged");
    assert_eq!(
        selection.target.observation.key,
        no_qualified_peer.owner.observation.key
    );
    assert_eq!(selection.position, BulkCandidatePosition::FirstPath);
}

#[test]
fn sole_live_response_output_is_exempt_from_the_frontier_cap() {
    let floor = response_qualification_floor_bytes();
    // The same unqualified owner, already holding `F`, with no other output:
    // the premise needs a different output, so nothing bounds it at `F`.
    let scenario = ResponseFrontierCapScenario::new(floor);
    let lower = [CarrierPathFlightDebt {
        key: scenario.owner.observation.key,
        output_incarnation: scenario.owner.observation.incarnation,
        bytes: floor,
    }];
    let selection = select_response_data_path_with_payload(
        std::slice::from_ref(&scenario.owner),
        TrafficClass::Throughput,
        FRONTIER_CAP_QUANTUM_BYTES,
        MuxLimits::default(),
        &lower,
        floor as usize,
        ReliableDataAckFrontierState::Live,
    )
    .expect("a sole live output keeps its frontier envelope beyond F");
    assert_eq!(
        selection.target.observation.key,
        scenario.owner.observation.key
    );
    assert_eq!(
        selection.position,
        BulkCandidatePosition::ContiguousFrontier
    );
}

#[test]
fn unqualified_additional_response_output_is_bounded_by_the_floor_not_the_startup_flight() {
    let limits = MuxLimits::default();
    let floor = response_qualification_floor_bytes();
    let mut scenario = ResponseFrontierCapScenario::new(floor);
    let exploration =
        reliable_bulk_unproven_exploration_limit_bytes(scenario.owner.observation.snapshot, limits);
    assert!(
        floor + FRONTIER_CAP_QUANTUM_BYTES as u64 <= exploration,
        "the ordinary RFC 15.1 exploration envelope E_i would admit this quantum"
    );
    // Here the qualified peer owns the lower range, so the unqualified output
    // is an additional output by position as well.
    let select = |scenario: &ResponseFrontierCapScenario| {
        let lower = [CarrierPathFlightDebt {
            key: scenario.peer.observation.key,
            output_incarnation: scenario.peer.observation.incarnation,
            bytes: FRONTIER_CAP_QUANTUM_BYTES as u64,
        }];
        select_response_data_path(
            &[scenario.peer.clone(), scenario.owner.clone()],
            TrafficClass::Throughput,
            FRONTIER_CAP_QUANTUM_BYTES,
            limits,
            &lower,
            FRONTIER_CAP_QUANTUM_BYTES + floor as usize,
        )
        .map(|target| target.observation.key)
    };
    scenario.peer.observation.original_data_in_flight_bytes = FRONTIER_CAP_QUANTUM_BYTES as u64;

    assert_eq!(
        select(&scenario),
        None,
        "beside a qualified regular peer the unqualified output stops at F"
    );
    scenario.peer.observation.product_assignment_qualified = false;
    assert_eq!(
        select(&scenario),
        Some(scenario.owner.observation.key),
        "without one it keeps the ordinary startup flight"
    );
}

#[test]
fn response_frontier_cap_does_not_apply_to_latency_sensitive_placement() {
    let limits = MuxLimits::default();
    let floor = response_qualification_floor_bytes();
    // Both outputs can enqueue. The unqualified owner is the faster output, so
    // ordinary ranking selects it and the result exposes its position.
    let peer = response_target(0, UnderlayProtocol::Tcp, 200.0, 0, 16 * 1024 * 1024, true);
    let mut owner = response_target(
        1,
        UnderlayProtocol::Udp,
        10.0,
        floor,
        16 * 1024 * 1024,
        false,
    );
    owner.observation.product_assignment_qualified = false;
    owner.observation.snapshot.has_durable_product_progress = false;
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: floor,
    }];

    let selection = select_response_data_path_with_payload(
        &[peer, owner.clone()],
        TrafficClass::Latency,
        FRONTIER_CAP_QUANTUM_BYTES,
        limits,
        &lower,
        floor as usize,
        ReliableDataAckFrontierState::Live,
    )
    .expect("latency-sensitive placement is not flight-capped");
    assert_eq!(selection.target.observation.key, owner.observation.key);
    assert_eq!(
        selection.position,
        BulkCandidatePosition::ContiguousFrontier,
        "latency-sensitive placement keeps the frontier position"
    );
}

#[test]
fn first_unqualified_response_path_admits_quantum_above_legacy_512k_under_custom_limits() {
    let limits = MuxLimits {
        max_reliable_relay_chunk_bytes: 1024 * 1024,
        max_payload_bytes: 1024 * 1024,
        ..Default::default()
    };

    let mut first = response_target(0, UnderlayProtocol::Tcp, 10.0, 0, 16 * 1024 * 1024, true);
    first.observation.product_assignment_qualified = false;
    first.observation.snapshot.has_durable_product_progress = false;
    let mut second = response_target(1, UnderlayProtocol::Udp, 80.0, 0, 16 * 1024 * 1024, false);
    second.observation.product_assignment_qualified = false;
    second.observation.snapshot.has_durable_product_progress = false;

    let selection = select_response_data_path_with_payload(
        &[first.clone(), second],
        TrafficClass::Throughput,
        1024 * 1024,
        limits,
        &[],
        0,
        ReliableDataAckFrontierState::Live,
    )
    .expect("FirstPath must admit a full quantum within P (Invariant 33), not fail at 512 KiB");
    assert_eq!(selection.target.observation.key, first.observation.key);
    assert_eq!(selection.position, BulkCandidatePosition::FirstPath);
}

#[test]
fn unqualified_additional_response_path_uses_rfc_exploration_envelope_without_qualified_peer() {
    let limits = MuxLimits::default();
    let mut owner = response_target(
        0,
        UnderlayProtocol::Tcp,
        80.0,
        64 * 1024,
        16 * 1024 * 1024,
        true,
    );
    owner.observation.product_assignment_qualified = false;
    let mut candidate = response_target(1, UnderlayProtocol::Tcp, 5.0, 0, 16 * 1024 * 1024, false);
    candidate.observation.product_assignment_qualified = false;
    candidate.observation.snapshot.has_durable_product_progress = false;
    let exploration =
        reliable_bulk_unproven_exploration_limit_bytes(candidate.observation.snapshot, limits);
    assert_eq!(
        exploration, 327_680,
        "default RFC 15.1 E_i is 327,680 B (F + 64 KiB service quantum)"
    );
    let lower = [CarrierPathFlightDebt {
        key: owner.observation.key,
        output_incarnation: owner.observation.incarnation,
        bytes: 64 * 1024,
    }];

    // Up to E_i = 327,680 B (F + 64 KiB), the unqualified additional
    // response path MUST be admitted when no qualified regular peer exists.
    let at_floor = 256 * 1024_u64;
    candidate.observation.original_data_in_flight_bytes = at_floor;
    candidate.observation.snapshot.bytes_in_flight = at_floor;
    candidate.observation.snapshot.data_level_bytes_in_flight = at_floor;
    let admitted = select_response_data_path(
        &[owner.clone(), candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        (64 * 1024) + at_floor as usize,
    )
    .expect("unqualified additional response path must admit bytes from F up to E_i");
    assert_eq!(admitted.observation.key, candidate.observation.key);

    // At exactly E_i - 64 KiB, one more 64 KiB quantum fits; at E_i, it stops.
    let one_quantum_left = exploration - 64 * 1024;
    candidate.observation.original_data_in_flight_bytes = one_quantum_left;
    candidate.observation.snapshot.bytes_in_flight = one_quantum_left;
    candidate.observation.snapshot.data_level_bytes_in_flight = one_quantum_left;
    let exact_fit = select_response_data_path(
        &[owner.clone(), candidate.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        (64 * 1024) + one_quantum_left as usize,
    )
    .expect("final quantum fitting exactly inside E_i must be admitted");
    assert_eq!(exact_fit.observation.key, candidate.observation.key);

    candidate.observation.original_data_in_flight_bytes = exploration;
    candidate.observation.snapshot.bytes_in_flight = exploration;
    candidate.observation.snapshot.data_level_bytes_in_flight = exploration;
    let capped = select_response_data_path(
        &[owner.clone(), candidate],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        (64 * 1024) + exploration as usize,
    )
    .expect("frontier owner remains eligible once additional path reaches E_i");
    assert_eq!(capped.observation.key, owner.observation.key);
}

#[test]
fn response_ecf_suppresses_slow_regular_without_spilling_to_backup_and_fails_over_on_silence() {
    use crate::model::response::OutputCustodyLiveness;
    use std::time::Duration;

    let now = Instant::now();
    let limits = MuxLimits::default();

    let mut fast = response_target(
        0,
        UnderlayProtocol::Tcp,
        30.0,
        512 * 1024,
        16 * 1024 * 1024,
        true,
    );
    fast.observation.snapshot.delivery_rate_bps = 150_000_000.0;
    fast.observation.snapshot.pacing_rate_bps = 150_000_000.0;
    fast.observation.custody = OutputCustodyLiveness {
        outstanding_bytes: 512 * 1024,
        progress_at: Some(now),
        min_rtt: Some(Duration::from_millis(30)),
    };
    block_data_queue(&mut fast);

    let mut slow = response_target(1, UnderlayProtocol::Udp, 200.0, 0, 16 * 1024 * 1024, false);
    slow.observation.snapshot.delivery_rate_bps = 5_000_000.0;
    slow.observation.snapshot.pacing_rate_bps = 5_000_000.0;
    slow.observation.snapshot.loss_rate = 0.08;

    let mut backup = response_target(2, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, false);
    backup.observation.snapshot.policy.backup = true;

    let lower = [CarrierPathFlightDebt {
        key: fast.observation.key,
        output_incarnation: fast.observation.incarnation,
        bytes: 512 * 1024,
    }];

    // While fast regular peer is actively progressing, slow regular is
    // suppressed by ECF and backup MUST NOT be spilled onto.
    let mut ecf_wake = None;
    let blocked = select_response_data_path_with_ecf(
        &[fast.clone(), slow.clone(), backup.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        512 * 1024,
        ReliableDataAckFrontierState::Live,
        ResponseEcfContext {
            staged_backlog_bytes: 2 * 1024 * 1024,
            now,
        },
        &mut ecf_wake,
    );
    assert!(
        blocked.is_none(),
        "expected ECF block with crossing wake, got selected {:?}",
        blocked.map(|sel| sel.target.observation.key)
    );
    let wake = ecf_wake.expect("expected finite ECF crossing wake deadline");
    assert!(wake > now);

    // At the exact crossing deadline after silence, slow regular is admitted.
    let mut after_wake = None;
    let admitted = select_response_data_path_with_ecf(
        &[fast, slow.clone(), backup],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        512 * 1024,
        ReliableDataAckFrontierState::Live,
        ResponseEcfContext {
            staged_backlog_bytes: 2 * 1024 * 1024,
            now: wake,
        },
        &mut after_wake,
    )
    .expect("slow regular path must be admitted once fast peer silence crosses ECF bound");
    assert_eq!(admitted.target.observation.key, slow.observation.key);
}

#[test]
fn response_cold_quic_unqualified_quantum_fits_single_rtt_beside_fast_tcp() {
    let limits = MuxLimits::default();
    let mut fast_tcp = response_target(
        0,
        UnderlayProtocol::Tcp,
        30.0,
        256 * 1024,
        16 * 1024 * 1024,
        true,
    );
    fast_tcp.observation.snapshot.delivery_rate_bps = 150_000_000.0;
    fast_tcp.observation.snapshot.pacing_rate_bps = 150_000_000.0;
    block_data_queue(&mut fast_tcp);

    let mut cold_quic = response_target(1, UnderlayProtocol::Udp, 40.0, 0, 14_520, false);
    cold_quic.observation.product_assignment_qualified = false;
    cold_quic.observation.snapshot.has_durable_product_progress = false;
    cold_quic.observation.has_bulk_rate_evidence = false;

    let lower = [CarrierPathFlightDebt {
        key: fast_tcp.observation.key,
        output_incarnation: fast_tcp.observation.incarnation,
        bytes: 256 * 1024,
    }];
    let first = select_response_data_path_with_payload(
        &[fast_tcp.clone(), cold_quic.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        256 * 1024,
        ReliableDataAckFrontierState::Live,
    )
    .expect("cold QUIC must receive a single-RTT exploration quantum");
    assert_eq!(first.target.observation.key, cold_quic.observation.key);
    assert_eq!(first.payload_bytes, 13_068);

    // Once that single-RTT chunk is in flight, cold QUIC waits for its ACK.
    cold_quic.observation.original_data_in_flight_bytes = first.payload_bytes as u64;
    cold_quic.observation.snapshot.data_level_bytes_in_flight = first.payload_bytes as u64;
    cold_quic.observation.snapshot.bytes_in_flight = first.payload_bytes as u64;
    assert!(
        select_response_data_path_with_payload(
            &[fast_tcp, cold_quic],
            TrafficClass::Throughput,
            64 * 1024,
            limits,
            &lower,
            256 * 1024 + first.payload_bytes,
            ReliableDataAckFrontierState::Live,
        )
        .is_none(),
        "narrow cold QUIC must not pile up multi-RTT frames before its first RTT ACKs"
    );
}

#[test]
fn unqualified_app_limited_cold_quic_is_not_starved_by_ecf_handshake_rate_sample() {
    use crate::model::response::OutputCustodyLiveness;
    use std::time::Duration;

    let limits = MuxLimits::default();
    let now = Instant::now();

    // Qualified 100 Mbps / 100 ms TCP path momentarily busy with active custody.
    let mut fast_tcp = response_target(
        0,
        UnderlayProtocol::Tcp,
        100.0,
        512 * 1024,
        16 * 1024 * 1024,
        true,
    );
    fast_tcp.observation.snapshot.delivery_rate_bps = 100_000_000.0;
    fast_tcp.observation.snapshot.pacing_rate_bps = 100_000_000.0;
    fast_tcp.observation.snapshot.has_durable_product_progress = true;
    fast_tcp.observation.product_assignment_qualified = true;
    fast_tcp.observation.has_bulk_rate_evidence = true;
    fast_tcp.observation.custody = OutputCustodyLiveness {
        outstanding_bytes: 512 * 1024,
        progress_at: Some(now),
        min_rtt: Some(Duration::from_millis(100)),
    };
    block_data_queue(&mut fast_tcp);

    // Cold unqualified 100 ms QUIC path whose only carrier delivery sample is a
    // tiny app-limited 130 kbps handshake/control observation.
    let mut cold_quic = response_target(1, UnderlayProtocol::Udp, 100.0, 0, 19_336, false);
    cold_quic.observation.product_assignment_qualified = false;
    cold_quic.observation.snapshot.has_durable_product_progress = false;
    cold_quic.observation.snapshot.app_limited = true;
    cold_quic.observation.snapshot.delivery_rate_bps = 130_000.0;
    cold_quic.observation.snapshot.carrier_delivery_rate_bps = Some(130_000.0);
    cold_quic.observation.has_bulk_rate_evidence = true;

    let lower = [CarrierPathFlightDebt {
        key: fast_tcp.observation.key,
        output_incarnation: fast_tcp.observation.incarnation,
        bytes: 512 * 1024,
    }];
    let mut ecf_wake = None;
    let selected = select_response_data_path_with_ecf(
        &[fast_tcp, cold_quic.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        512 * 1024,
        ReliableDataAckFrontierState::Live,
        ResponseEcfContext {
            staged_backlog_bytes: 2 * 1024 * 1024,
            now,
        },
        &mut ecf_wake,
    )
    .expect("cold unqualified equal-RTT QUIC must not be starved by app-limited handshake rate");
    assert_eq!(selected.target.observation.key, cold_quic.observation.key);
    assert_eq!(selected.payload_bytes, (19_336 * 9) / 10);
}

#[test]
fn lone_regular_unqualified_quic_with_backup_is_not_capped_to_single_rtt_or_spilled() {
    let limits = MuxLimits::default();

    // Sole live regular QUIC path (unqualified, cold 14_520 B cwnd) paired
    // with an attached backup TCP path. Per RFC Section 15.1, multipath
    // Guard 1 applies only when multiple live non-stale regular outputs exist:
    // the lone regular QUIC output must keep the full 64 KiB quantum and must
    // not spill ordinary bulk traffic onto the backup path.
    let mut cold_quic = response_target(0, UnderlayProtocol::Udp, 40.0, 0, 14_520, false);
    cold_quic.observation.product_assignment_qualified = false;
    cold_quic.observation.snapshot.has_durable_product_progress = false;
    cold_quic.observation.has_bulk_rate_evidence = false;

    let mut backup_tcp = response_target(1, UnderlayProtocol::Tcp, 20.0, 0, 16 * 1024 * 1024, true);
    backup_tcp.observation.snapshot.policy.backup = true;

    let first = select_response_data_path_with_payload(
        &[cold_quic.clone(), backup_tcp.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &[],
        0,
        ReliableDataAckFrontierState::Live,
    )
    .expect("lone regular QUIC must be selected over backup");
    assert_eq!(first.target.observation.key, cold_quic.observation.key);
    assert_eq!(
        first.payload_bytes,
        64 * 1024,
        "lone regular QUIC with attached backup must not be capped to 0.9*cwnd"
    );

    // Even with 14_520 B already in flight, Guard 1 must not refuse the lone
    // regular QUIC path or spill bulk traffic onto the attached backup path.
    cold_quic.observation.original_data_in_flight_bytes = 14_520;
    cold_quic.observation.snapshot.data_level_bytes_in_flight = 14_520;
    cold_quic.observation.snapshot.bytes_in_flight = 14_520;
    let lower = [CarrierPathFlightDebt {
        key: cold_quic.observation.key,
        output_incarnation: cold_quic.observation.incarnation,
        bytes: 14_520,
    }];
    let second = select_response_data_path_with_payload(
        &[cold_quic.clone(), backup_tcp],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &lower,
        14_520,
        ReliableDataAckFrontierState::Live,
    )
    .expect("lone regular QUIC must remain selected without spilling onto backup");
    assert_eq!(second.target.observation.key, cold_quic.observation.key);
    assert_eq!(second.payload_bytes, 64 * 1024);
}

#[test]
fn prepared_ecf_suppression_only_parks_suppressed_invoking_writer_and_preserves_backup_guard() {
    use crate::model::response::OutputCustodyLiveness;
    use crate::runtime::stream::response::{ResponseAcquisitionOutputId, ResponseDebtProjection};
    use std::time::{Duration, Instant};

    let limits = MuxLimits::default();
    let now = Instant::now();

    let mut fast_quic =
        response_target(0, UnderlayProtocol::Udp, 20.0, 64 * 1024, 512 * 1024, false);
    // A qualified rate may also come from a timed Product or local ACK
    // sample. This source expires before the custody crossing and lapse.
    let rate_end = now + Duration::from_millis(4);
    fast_quic.observation.ecf_rate_expires_at = Some(rate_end);
    fast_quic.observation.snapshot.delivery_rate_bps = 100_000_000.0;
    fast_quic.observation.snapshot.pacing_rate_bps = 100_000_000.0;
    fast_quic.observation.custody = OutputCustodyLiveness {
        outstanding_bytes: 64 * 1024,
        progress_at: Some(now),
        min_rtt: Some(Duration::from_millis(20)),
    };

    let mut slow_tcp = response_target(1, UnderlayProtocol::Tcp, 200.0, 0, 16 * 1024 * 1024, true);
    slow_tcp.observation.snapshot.delivery_rate_bps = 5_000_000.0;
    slow_tcp.observation.snapshot.pacing_rate_bps = 5_000_000.0;

    let mut backup_tcp =
        response_target(2, UnderlayProtocol::Tcp, 10.0, 0, 16 * 1024 * 1024, false);
    backup_tcp.observation.snapshot.policy.backup = true;

    let fast_id = ResponseAcquisitionOutputId::from(&fast_quic);
    let slow_id = ResponseAcquisitionOutputId::from(&slow_tcp);
    let backup_id = ResponseAcquisitionOutputId::from(&backup_tcp);

    let lower = [CarrierPathFlightDebt {
        key: fast_quic.observation.key,
        output_incarnation: fast_quic.observation.incarnation,
        bytes: 64 * 1024,
    }];
    let projection =
        ResponseDebtProjection::from_ordered_debts(vec![fast_quic, slow_tcp, backup_tcp], &lower);
    let ecf = ResponseEcfContext {
        staged_backlog_bytes: 128 * 1024,
        now,
    };

    // Fast QUIC is NOT in `ready` (e.g. waiting on `commitment_waits`); slow TCP
    // and backup TCP ARE in `ready`.
    let ready = [slow_id, backup_id];

    // 1. Slow TCP calling: itself ECF-suppressed -> receives suppression and does NOT spill to backup.
    let mut slow_suppression = None;
    let res_slow = select_prepared_response_data_path(
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &projection,
        64 * 1024,
        ReliableDataAckFrontierState::Live,
        &ready,
        ecf,
        slow_id,
        &mut slow_suppression,
    );
    assert!(
        res_slow.is_none(),
        "slow TCP must be ECF-suppressed without spilling to backup"
    );
    assert!(
        slow_suppression.is_some(),
        "invoking writer that was itself ECF-suppressed must receive suppression metadata"
    );

    assert_eq!(
        slow_suppression.unwrap().wake_deadline,
        rate_end,
        "an ordinary placement wait cannot outlive timed proof on a QUIC output",
    );

    // 2. Fast QUIC calling while not ready: slow TCP is ECF-suppressed behind
    //    fast QUIC, so backup spill stays forbidden, YET fast QUIC itself was NOT
    //    ECF-suppressed -> `ecf_suppression` MUST be `None` so fast QUIC keeps its
    //    normal `commitment_waits` / `work_changed` / `tcp_service` wakes!
    let mut fast_suppression = None;
    let res_fast = select_prepared_response_data_path(
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &projection,
        64 * 1024,
        ReliableDataAckFrontierState::Live,
        &ready,
        ecf,
        fast_id,
        &mut fast_suppression,
    );
    assert!(
        res_fast.is_none(),
        "must still not spill onto backup while slow regular peer waits on fast QUIC"
    );
    assert_eq!(
        fast_suppression, None,
        "non-ECF-suppressed invoking writer (fast QUIC) must NEVER enter ECF-suppressed wait"
    );
}

#[test]
fn unobserved_tcp_prior_is_not_throttled_by_slower_observed_peer() {
    use crate::model::timing::{PathTiming, PeerTiming, TransportTiming};

    let limits = MuxLimits::default();

    // Observed slow QUIC (200 ms, busy) + unobserved cold TCP (333 ms prior):
    // Guard 1 must ignore unobserved priors (`!is_observed()`) so fast TCP is
    // never falsely throttled to 14,600 B before its first RTT sample.
    let mut slow_quic = response_target(0, UnderlayProtocol::Udp, 200.0, 0, 128 * 1024, false);
    slow_quic
        .observation
        .snapshot
        .set_timing(PathTiming::quic(TransportTiming::new(200.0, 5.0)));
    block_data_queue(&mut slow_quic);

    let mut unobserved_tcp =
        response_target(1, UnderlayProtocol::Tcp, 333.0, 0, 16 * 1024 * 1024, true);
    unobserved_tcp.observation.product_assignment_qualified = false;
    unobserved_tcp.observation.has_sustained_tcp_peer_rate = false;
    unobserved_tcp.observation.has_bulk_rate_evidence = false;
    unobserved_tcp
        .observation
        .snapshot
        .set_timing(PathTiming::tcp(
            TransportTiming::prior(333.0, 0.0),
            PeerTiming::prior(333.0, 0.0),
        ));

    let sel_prior = select_response_data_path_with_payload(
        &[slow_quic, unobserved_tcp.clone()],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &[],
        0,
        ReliableDataAckFrontierState::Live,
    )
    .expect("unobserved TCP must admit full 64 KiB quantum");
    assert_eq!(sel_prior.payload_bytes, 64 * 1024);
    assert!(!sel_prior.guard1_capped);

    // Once both peers are observed and QUIC (20 ms) is strictly lower RTT than
    // TCP (200 ms), Guard 1 caps TCP's initial probe to 13,140 B and flags
    // `guard1_capped = true` so TcpPeerService is not poisoned.
    let mut fast_quic = response_target(0, UnderlayProtocol::Udp, 20.0, 0, 512 * 1024, false);
    fast_quic.observation.product_assignment_qualified = false;
    fast_quic.observation.has_bulk_rate_evidence = false;
    fast_quic
        .observation
        .snapshot
        .set_timing(PathTiming::quic(TransportTiming::new(20.0, 1.0)));
    block_data_queue(&mut fast_quic);

    unobserved_tcp
        .observation
        .snapshot
        .set_timing(PathTiming::tcp(
            TransportTiming::new(200.0, 5.0),
            PeerTiming::new(200.0, 5.0),
        ));
    let sel_observed = select_response_data_path_with_payload(
        &[fast_quic, unobserved_tcp],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &[],
        0,
        ReliableDataAckFrontierState::Live,
    )
    .expect("observed slower TCP must admit 13,140 B Guard-1 initial probe");
    assert_eq!(sel_observed.payload_bytes, 13_140);
    assert!(sel_observed.guard1_capped);
}

#[test]
fn repair_target_selection_and_app_limited_tcp_ecf_reference_avoid_lossy_quic() {
    use crate::model::timing::{PathTiming, PeerTiming, TransportTiming};
    use std::time::Duration;

    let limits = MuxLimits::default();
    let now = Instant::now();

    // 1. Ver2-F4: Under PersistentAckGapReinjection, an idle 200 ms 8%-loss QUIC
    //    carrier (`carrier_loss_rate = Some(0.08)`) MUST include ordered-quantum
    //    loss delay (~+206 ms for 14.6 KB) and lose to a clean 40 ms TCP sibling
    //    even when TCP carries a moderate 200 ms in-flight queue.
    let mut clean_tcp_sibling =
        response_target(1, UnderlayProtocol::Tcp, 40.0, 128 * 1024, 512 * 1024, true);
    clean_tcp_sibling.observation.snapshot.delivery_rate_bps = 15_000_000.0; // ~68 ms queue + 20 ms prop = ~96 ms
    clean_tcp_sibling
        .observation
        .snapshot
        .set_timing(PathTiming::tcp(
            TransportTiming::new(40.0, 2.0),
            PeerTiming::new(40.0, 2.0),
        ));
    let mut lossy_quic = response_target(0, UnderlayProtocol::Udp, 200.0, 0, 512 * 1024, false);
    lossy_quic.observation.snapshot.delivery_rate_bps = 20_000_000.0;
    lossy_quic.observation.snapshot.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: now + Duration::from_secs(1),
        ppm: 80_000,
    });
    lossy_quic.observation.snapshot.carrier_loss_rate = Some(0.08);
    lossy_quic
        .observation
        .snapshot
        .set_timing(PathTiming::quic(TransportTiming::new(200.0, 10.0)));
    let repair_frame = Frame::StreamData {
        stream_id: StreamId(1),
        offset: 0,
        payload: Bytes::from(vec![0u8; 14_600]),
    };
    let chosen_repair = select_response_frame_path_for_extent(
        [&lossy_quic, &clean_tcp_sibling].into_iter(),
        TrafficClass::Throughput,
        &repair_frame,
        CarrierEmitMode::Classified,
        &[],
        Some(RelaySendCause::PersistentAckGapReinjection),
        14_600,
    )
    .expect("clean TCP sibling must be selected for repair");
    assert_eq!(
        chosen_repair.observation.key.underlay,
        UnderlayProtocol::Tcp,
        "8%-loss QUIC carrier must not beat clean 40 ms TCP for duplicate repair"
    );

    // 2. Ver2-F5: A paced/app-limited qualified fast TCP carrier with a fresh
    //    `TcpPeerService` lower-bound rate (`has_fresh_tcp_peer_rate = true`,
    //    `has_sustained_tcp_peer_rate = false`) MUST still serve as an ECF
    //    suppressing reference against 200 ms 8%-loss QUIC.
    let mut paced_fast_tcp =
        response_target(2, UnderlayProtocol::Tcp, 30.0, 32 * 1024, 512 * 1024, true);
    paced_fast_tcp.observation.snapshot.delivery_rate_bps = 80_000_000.0;
    paced_fast_tcp
        .observation
        .snapshot
        .tcp_peer_unconfirmed_bytes = Some(32 * 1024);
    paced_fast_tcp.observation.product_assignment_qualified = true;
    paced_fast_tcp.observation.has_fresh_tcp_peer_rate = true;
    paced_fast_tcp.observation.has_sustained_tcp_peer_rate = false;
    paced_fast_tcp.observation.custody.outstanding_bytes = 32 * 1024;
    paced_fast_tcp.observation.custody.progress_at = Some(now);
    paced_fast_tcp.observation.custody.min_rtt = Some(Duration::from_millis(30));
    paced_fast_tcp
        .observation
        .snapshot
        .set_timing(PathTiming::tcp(
            TransportTiming::new(30.0, 2.0),
            PeerTiming::new(30.0, 2.0),
        ));
    block_data_queue(&mut paced_fast_tcp);

    let mut ecf_wake_deadline = None;
    let selected = select_response_data_path_with_ecf(
        &[paced_fast_tcp, lossy_quic],
        TrafficClass::Throughput,
        64 * 1024,
        limits,
        &[],
        0,
        ReliableDataAckFrontierState::Live,
        ResponseEcfContext {
            staged_backlog_bytes: 256 * 1024,
            now,
        },
        &mut ecf_wake_deadline,
    );
    assert!(
        selected.is_none() && ecf_wake_deadline.is_some(),
        "paced app-limited fresh fast TCP must suppress 8%-loss 200 ms QUIC via ECF"
    );
}

#[test]
fn ready_ramping_quic_peers_cannot_simultaneously_withhold_the_same_small_tail() {
    use crate::runtime::stream::response::{ResponseAcquisitionOutputId, ResponseDebtProjection};
    let now = Instant::now();
    for bytes in [1, 1024, 1460, 8192, 65_536] {
        for loss in [0.0, 0.02, 0.08] {
            let peers = [0, 1].map(|id| {
                let mut path =
                    response_target(id, UnderlayProtocol::Udp, 100.0, 0, 512 * 1024, id == 0);
                let o = &mut path.observation;
                o.original_data_acked_bytes = 512 * 1024;
                o.snapshot.set_rttvar_for_test(1.0);
                o.snapshot.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
                    expires_at: now + std::time::Duration::from_secs(1),
                    ppm: (loss * 1_000_000.0) as u32,
                });
                o.snapshot.carrier_loss_rate = Some(loss);
                o.snapshot.quic_in_startup = true;
                o.snapshot.delivery_rate_bps = 40_000_000.0;
                o.snapshot.carrier_delivery_rate_bps = Some(o.snapshot.delivery_rate_bps);
                assert!(o.product_assignment_qualified && o.has_bulk_rate_evidence);
                path
            });
            let ready = peers.each_ref().map(ResponseAcquisitionOutputId::from);
            let projection = ResponseDebtProjection::from_ordered_debts(peers.to_vec(), &[]);
            for id in ready {
                let mut blocked = None;
                let selection = select_prepared_response_data_path(
                    TrafficClass::Throughput,
                    bytes,
                    MuxLimits::default(),
                    &projection,
                    0,
                    ReliableDataAckFrontierState::Live,
                    &ready,
                    ResponseEcfContext {
                        staged_backlog_bytes: bytes as u64,
                        now,
                    },
                    id,
                    &mut blocked,
                );
                assert!(
                    selection.is_some(),
                    "both ready peers withheld {bytes} B at loss {loss}: {blocked:?}"
                );
                assert!(blocked.is_none());
            }
        }
    }
}

#[test]
fn ready_response_pays_actual_work_without_waiting_for_an_unrelated_receipt() {
    use crate::scheduler;
    let mut fast = response_target(0, UnderlayProtocol::Tcp, 40., 0, 16 * 1024 * 1024, true);
    let alternative = response_target(1, UnderlayProtocol::Udp, 200., 0, 16 * 1024 * 1024, false);
    let s = &mut fast.observation.snapshot;
    s.active_flows = 3;
    s.active_latency_sensitive_flows = 2;
    let lane = TrafficClass::Throughput;
    let regular = scheduler::score_path(*s, lane, 65536).unwrap();
    let ready = scheduler::score_ready_response(*s, lane, 65536).unwrap();
    let other = scheduler::score_path(alternative.observation.snapshot, lane, 65536).unwrap();
    assert!(regular.eta_ms > other.eta_ms);
    assert!(ready.eta_ms < other.eta_ms);
    assert_eq!(
        scheduler::score_path(*s, TrafficClass::Latency, 64),
        scheduler::score_ready_response(*s, TrafficClass::Latency, 64)
    );
    let before = *s;
    assert_eq!(
        select(&[fast.clone(), alternative.clone()], &[], 0),
        Some(fast.observation.key)
    );
    fast.observation.snapshot.queue_bytes = 8 * 1024 * 1024;
    assert_eq!(
        select(&[fast.clone(), alternative.clone()], &[], 0),
        Some(alternative.observation.key)
    );
    fast.observation.snapshot = before;
    fast.product_admission_active = false;
    assert_eq!(
        select(&[fast, alternative.clone()], &[], 0),
        Some(alternative.observation.key)
    );
}

#[test]
fn response_expensive_writer_waits_for_a_real_fallback() {
    let mut fast = response_target(0, UnderlayProtocol::Tcp, 5., 0, 16 * 1024 * 1024, true);
    let mut slow = response_target(1, UnderlayProtocol::Tcp, 200., 0, 16 * 1024 * 1024, true);
    fast.observation.snapshot.policy.expensive = true;
    assert_eq!(
        select(&[fast.clone(), slow.clone()], &[], 0),
        Some(slow.observation.key)
    );
    block_data_queue(&mut slow);
    assert_eq!(
        select(&[fast.clone(), slow], &[], 0),
        Some(fast.observation.key)
    );
}
