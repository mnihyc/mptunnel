use super::{
    FixedNativeRateEpoch, FixedProductRateEpoch, FixedReliablePathOutput, ReliablePathStream,
    ReliablePathStreamHandle, ReliablePathStreamInput, ReliablePathStreamOutput,
    RequalificationAttempt, ServerFeedbackBatch, ServerReliableStreamEvent,
    TargetCarrierCapacityWait,
};
use crate::model::capacity::{
    MIN_RATE_SAMPLE_BYTES, PATH_OPEN_SCORE_BYTES, RELIABLE_INITIAL_WINDOW_PACKETS,
    reliable_bulk_product_windows,
};
use crate::model::carrier_rate_authority::{CarrierRateAuthorityBasis, CarrierRateAuthorityScope};
use crate::model::path::{CarrierPathInstanceId, CarrierPathKey};
use crate::model::service_rate::{DirectionalServiceRate, DirectionalServiceRateScope};
use crate::model::work::CarrierWorkKind;
use crate::mux::MuxLimits;
use crate::mux::stream::ReliableSendStream;
use crate::protocol::PathMetricDirection;
use crate::protocol::frame::{reliable_stream_frame_accounted_bytes, reliable_stream_frame_extent};
use crate::protocol::{Frame, OffsetRange, PathId, ResetReason, StreamId, UnderlayProtocol};
use crate::runtime::RuntimeError;
use crate::runtime::path::CarrierNativeWindowSample;
use crate::runtime::path::authority::NativeCarrierRateAuthorityHandle;
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, reliable_path_command_channels,
    try_recv_reliable_path_command, try_recv_reliable_path_priority_command,
};
use crate::runtime::stream::reliable_stream_recv_progress_interval;
use crate::scheduler::{PathRateScope, PathSnapshot, TrafficClass};
use crate::transport::RateHint;
use bytes::Bytes;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc};

fn stream_data_frame(payload_len: usize) -> Frame {
    stream_data_frame_at(0, payload_len)
}

fn stream_data_frame_at(offset: u64, payload_len: usize) -> Frame {
    Frame::StreamData {
        stream_id: StreamId(7),
        offset,
        payload: Bytes::from(vec![0x5a; payload_len]),
    }
}

fn refresh_native_shape(
    authority: &NativeCarrierRateAuthorityHandle,
    scope: CarrierRateAuthorityScope,
    activation: u64,
    operational_rate_bps: Option<u64>,
) {
    let _ = authority
        .refresh_scheduling_shape_for_test(
            scope,
            activation,
            7,
            operational_rate_bps.map(u128::from),
            Duration::from_millis(80),
            Duration::from_millis(12),
            2 * 1024 * 1024,
            256 * 1024,
            1400,
            Some(100_000_000),
            false,
        )
        .expect("matching native scheduling shape fixture");
}

fn native_fixed_output(
    output_instance: u64,
    authority_instance: u64,
    activation: u64,
    native_rate_bps: u64,
) -> (
    Arc<FixedReliablePathOutput>,
    Arc<NativeCarrierRateAuthorityHandle>,
) {
    let mux_limits = MuxLimits::default();
    let scope = CarrierRateAuthorityScope::new(
        CarrierPathInstanceId::from_raw(authority_instance),
        PathMetricDirection::ClientToServer,
    );
    let authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope,
        25_000_000,
        activation,
        7,
        Some(u128::from(native_rate_bps)),
    )
    .expect("checked native authority fixture");
    refresh_native_shape(&authority, scope, activation, Some(native_rate_bps));
    let (commands, _receivers) = reliable_path_command_channels(8);
    let commands = commands.with_native_rate_authority(authority.clone());
    let mut startup = PathSnapshot::new(PathId(14), UnderlayProtocol::Udp, 100.0, 900_000_000.0);
    startup.carrier_delivery_rate_bps = Some(900_000_000.0);
    startup.carrier_inflight_limit_bytes = 4 * 1024 * 1024;
    let observed_at = Instant::now();
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup,
        startup,
        CarrierPathInstanceId::from_raw(output_instance),
        Some(CarrierNativeWindowSample {
            inflight_limit_bytes: startup.carrier_inflight_limit_bytes,
            observed_at,
            expires_at: observed_at + Duration::from_secs(60),
        }),
        Some(FixedNativeRateEpoch {
            rate_bps: 900_000_000.0,
            observed_at,
            expires_at: observed_at + Duration::from_secs(60),
        }),
        commands,
        mux_limits,
    );
    (fixed, authority)
}

fn native_fixed_output_transaction(
    instance: u64,
    activation: u64,
    native_rate_bps: Option<u64>,
    queue: usize,
) -> (
    Arc<FixedReliablePathOutput>,
    Arc<NativeCarrierRateAuthorityHandle>,
    ReliablePathCommandReceivers,
) {
    let mux_limits = MuxLimits::default();
    let carrier_instance = CarrierPathInstanceId::from_raw(instance);
    let scope =
        CarrierRateAuthorityScope::new(carrier_instance, PathMetricDirection::ClientToServer);
    let authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope,
        25_000_000,
        activation,
        7,
        native_rate_bps.map(u128::from),
    )
    .expect("checked native transaction fixture");
    refresh_native_shape(&authority, scope, activation, native_rate_bps);
    let (commands, receivers) = reliable_path_command_channels(queue);
    let commands = commands.with_native_rate_authority(authority.clone());
    let startup = PathSnapshot::new(PathId(49), UnderlayProtocol::Udp, 100.0, 900_000_000.0);
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup,
        startup,
        carrier_instance,
        None,
        None,
        commands,
        mux_limits,
    );
    (fixed, authority, receivers)
}

fn assert_fixed_output_has_no_flight(fixed: &FixedReliablePathOutput) {
    let model = fixed.model.lock().expect("fixed output model lock");
    assert_eq!(model.original_data_in_flight_bytes, 0);
    assert_eq!(model.carrier_work_in_flight_bytes, 0);
    assert!(model.flights.is_empty());
}

fn assert_reserved_original_capacity_refunded(fixed: &FixedReliablePathOutput, frame: &Frame) {
    let reservation = fixed
        .commands()
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("rejected transaction refunds the one-slot original queue");
    assert!(fixed.commands().pending_bytes() > 0);
    drop(reservation);
    assert_eq!(fixed.commands().pending_bytes(), 0);
}

fn assert_reserved_reinjection_capacity_refunded(fixed: &FixedReliablePathOutput, frame: &Frame) {
    let reservation = fixed
        .commands()
        .try_reserve_reinjection_frame(frame.clone(), TrafficClass::Throughput)
        .expect("rejected transaction refunds the one-slot reinjection queue");
    assert!(fixed.commands().pending_bytes() > 0);
    drop(reservation);
    assert_eq!(fixed.commands().pending_bytes(), 0);
}

#[test]
fn native_original_precommit_rejects_stale_activation_and_refunds_reservation() {
    let (fixed, authority, mut receivers) =
        native_fixed_output_transaction(50, 1, Some(120_000_000), 1);
    let frame = stream_data_frame(4096);
    let original_stamp = authority.stamp().expect("initial native authority stamp");
    let (offset, end, bytes) = reliable_stream_frame_extent(&frame).expect("stream-data extent");
    let command = fixed
        .commands()
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("reserve the exact writer slot first");
    let decision = fixed
        .current_rate_decision()
        .expect("capture the current Bop decision");
    assert!(fixed.commands().pending_bytes() > 0);
    authority
        .advance_transport_activation_for_test(2)
        .expect("advance only the Quinn activation fence");

    let result = fixed.commit_reserved_original_data_frame(
        command,
        decision,
        offset,
        end,
        bytes,
        TrafficClass::Throughput,
    );

    assert!(matches!(result, Err(RuntimeError::SenderServiceBlocked)));
    assert_eq!(
        authority
            .stamp()
            .expect("coordinator stamp remains readable"),
        original_stamp,
        "changing A at the Quinn fence must invalidate an otherwise unchanged central stamp",
    );
    assert_eq!(fixed.commands().pending_bytes(), 0);
    assert_fixed_output_has_no_flight(&fixed);
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_reserved_original_capacity_refunded(&fixed, &frame);
}

#[test]
fn native_reinjection_precommit_rejects_c0_to_bop_and_refunds_reservation() {
    let (fixed, authority, mut receivers) = native_fixed_output_transaction(51, 1, None, 1);
    let frame = stream_data_frame(4096);
    let scope = CarrierRateAuthorityScope::new(
        CarrierPathInstanceId::from_raw(51),
        PathMetricDirection::ClientToServer,
    );
    let c0_stamp = authority.stamp().expect("initial C0 stamp");
    assert_eq!(
        authority
            .decision_snapshot(scope)
            .expect("fenced C0 decision")
            .basis(),
        CarrierRateAuthorityBasis::StartupPrior,
    );
    let (offset, end, bytes) = reliable_stream_frame_extent(&frame).expect("stream-data extent");
    let command = fixed
        .commands()
        .try_reserve_reinjection_frame(frame.clone(), TrafficClass::Throughput)
        .expect("reserve the exact reinjection writer slot first");
    let decision = fixed
        .current_rate_decision()
        .expect("capture the current C0 decision");
    assert!(fixed.commands().pending_bytes() > 0);
    authority
        .publish_observation_for_test(1, 7, Some(120_000_000))
        .expect("same-activation C0 to Bop publication");

    let result = fixed.commit_reserved_reinjected_frame(
        command,
        decision,
        offset,
        end,
        bytes,
        TrafficClass::Throughput,
        0,
        reliable_stream_frame_accounted_bytes(&frame),
    );

    assert!(matches!(result, Err(RuntimeError::SenderServiceBlocked)));
    assert_ne!(
        authority.stamp().expect("current Bop stamp"),
        c0_stamp,
        "C0 to Bop changes G even while A and I remain unchanged",
    );
    assert_eq!(
        authority
            .decision_snapshot(scope)
            .expect("current Bop decision")
            .basis(),
        CarrierRateAuthorityBasis::NativeOperational,
    );
    assert_eq!(fixed.commands().pending_bytes(), 0);
    assert_fixed_output_has_no_flight(&fixed);
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_reserved_reinjection_capacity_refunded(&fixed, &frame);
}

#[test]
fn native_fixed_reinjection_precommit_uses_current_same_stamp_recovery_clock() {
    let (fixed, authority, mut receivers) =
        native_fixed_output_transaction(54, 1, Some(120_000_000), 1);
    let frame = stream_data_frame(4_096);
    let scope = CarrierRateAuthorityScope::new(
        CarrierPathInstanceId::from_raw(54),
        PathMetricDirection::ClientToServer,
    );
    let expected_stamp = authority.stamp().expect("initial native authority stamp");
    let (offset, end, bytes) = reliable_stream_frame_extent(&frame).expect("stream-data extent");
    let command = fixed
        .commands()
        .try_reserve_reinjection_frame(frame.clone(), TrafficClass::Throughput)
        .expect("reserve the exact reinjection writer slot first");
    let decision = fixed
        .current_rate_decision()
        .expect("capture the advisory Native shape");
    let refreshed = authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            7,
            Some(120_000_000),
            Duration::from_secs(5),
            Duration::from_secs(1),
            2 * 1024 * 1024,
            256 * 1024,
            1_400,
            Some(100_000_000),
            false,
        )
        .expect("refresh only Quinn timing shape after reservation");
    assert_eq!(refreshed.stamp(), expected_stamp);
    assert_eq!(
        authority.stamp().expect("unchanged central stamp"),
        expected_stamp
    );
    let before = Instant::now();

    let deadline = fixed
        .commit_reserved_reinjected_frame(
            command,
            decision,
            offset,
            end,
            bytes,
            TrafficClass::Throughput,
            0,
            bytes,
        )
        .expect("current same-stamp shape still permits reinjection");

    assert!(
        deadline.duration_since(before) >= Duration::from_secs(8),
        "the committed repair clock must come from current 5s/1s Quinn timing",
    );
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(received)) if received == frame
    ));
}

#[test]
fn native_original_product_rejection_refunds_reserved_queue_without_flight() {
    let (fixed, _authority, mut receivers) =
        native_fixed_output_transaction(52, 1, Some(120_000_000), 1);
    let frame = stream_data_frame(4096);
    let product_limit =
        reliable_bulk_product_windows(MuxLimits::default()).per_output_product_limit_bytes;
    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model.original_data_in_flight_bytes = product_limit;
    }
    let (offset, end, bytes) = reliable_stream_frame_extent(&frame).expect("stream-data extent");
    let command = fixed
        .commands()
        .try_reserve_admitted_frame(frame.clone(), TrafficClass::Throughput)
        .expect("reserve the exact writer slot before Product revalidation");
    let decision = fixed
        .current_rate_decision()
        .expect("capture the current Bop decision");
    assert!(
        fixed.commands().pending_bytes() > 0,
        "the actual writer slot must be reserved before Product revalidation",
    );
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());

    let result = fixed.commit_reserved_original_data_frame(
        command,
        decision,
        offset,
        end,
        bytes,
        TrafficClass::Throughput,
    );

    assert!(matches!(result, Err(RuntimeError::SenderServiceBlocked)));
    assert_eq!(fixed.commands().pending_bytes(), 0);
    {
        let model = fixed.model.lock().expect("fixed output model lock");
        assert_eq!(model.original_data_in_flight_bytes, product_limit);
        assert_eq!(model.carrier_work_in_flight_bytes, 0);
        assert!(model.flights.is_empty());
    }
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_reserved_original_capacity_refunded(&fixed, &frame);
}

#[test]
fn native_c0_success_records_product_flight_before_command_publication() {
    let (fixed, authority, mut receivers) = native_fixed_output_transaction(53, 1, None, 1);
    let frame = stream_data_frame(4096);
    let expected_bytes = reliable_stream_frame_accounted_bytes(&frame) as u64;
    let scope = CarrierRateAuthorityScope::new(
        CarrierPathInstanceId::from_raw(53),
        PathMetricDirection::ClientToServer,
    );
    assert_eq!(
        authority
            .decision_snapshot(scope)
            .expect("current fenced C0 decision")
            .basis(),
        CarrierRateAuthorityBasis::StartupPrior,
    );

    fixed
        .try_enqueue_original_data_frame(&frame, TrafficClass::Throughput)
        .expect("current fenced C0 is bootstrap authority");

    {
        let model = fixed.model.lock().expect("fixed output model lock");
        assert_eq!(model.original_data_in_flight_bytes, expected_bytes);
        assert_eq!(model.carrier_work_in_flight_bytes, expected_bytes);
        assert_eq!(model.flights.len(), 1);
    }
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(received)) if received == frame
    ));
}

#[test]
fn tcp_original_precommit_preserves_unfenced_legacy_transaction() {
    let mux_limits = MuxLimits::default();
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let output =
        ReliablePathStreamOutput::fixed(UnderlayProtocol::Tcp, PathId(54), commands, mux_limits);
    let ReliablePathStreamOutput::Fixed(fixed) = output else {
        panic!("expected fixed TCP output");
    };
    let frame = stream_data_frame(4096);
    let expected_bytes = reliable_stream_frame_accounted_bytes(&frame) as u64;

    fixed
        .try_enqueue_original_data_frame(&frame, TrafficClass::Throughput)
        .expect("TCP legacy admission remains valid without a native authority handle");

    {
        let model = fixed.model.lock().expect("fixed output model lock");
        assert_eq!(model.original_data_in_flight_bytes, expected_bytes);
        assert_eq!(model.carrier_work_in_flight_bytes, expected_bytes);
        assert_eq!(model.flights.len(), 1);
    }
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(received)) if received == frame
    ));
}

#[test]
fn tcp_reinjection_precommit_preserves_unfenced_legacy_transaction() {
    let mux_limits = MuxLimits::default();
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let output =
        ReliablePathStreamOutput::fixed(UnderlayProtocol::Tcp, PathId(55), commands, mux_limits);
    let ReliablePathStreamOutput::Fixed(fixed) = output else {
        panic!("expected fixed TCP output");
    };
    assert!(
        fixed.commands().native_rate_authority().is_none(),
        "TCP Legacy has no Quinn activation fence",
    );
    let frame = stream_data_frame(4096);
    let expected_bytes = reliable_stream_frame_accounted_bytes(&frame) as u64;

    fixed
        .try_enqueue_reinjected_frame(&frame, TrafficClass::Throughput, 0, expected_bytes as usize)
        .expect("TCP Legacy reinjection requires no native authority handle");

    {
        let model = fixed.model.lock().expect("fixed output model lock");
        assert_eq!(
            model.original_data_in_flight_bytes, 0,
            "a repair copy cannot mint unique OriginalData debt",
        );
        assert_eq!(model.carrier_work_in_flight_bytes, expected_bytes);
        assert_eq!(model.flights.len(), 1);
        assert_eq!(
            model
                .flights
                .values()
                .flatten()
                .filter_map(|flight| flight.reinjected_data_bytes())
                .sum::<usize>() as u64,
            expected_bytes,
        );
    }
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(received)) if received == frame
    ));
}

#[tokio::test]
async fn target_local_requalification_wait_retains_release_before_actor_poll() {
    let notify = Arc::new(Notify::new());
    let attempt = RequalificationAttempt::CapacityBlocked {
        targets: vec![TargetCarrierCapacityWait::arm(7u8, notify.clone())],
    };
    let wait = attempt
        .into_capacity_wait()
        .expect("target-local capacity wait");

    // The writer release races after the capacity check but before the actor
    // reaches select. An armed OwnedNotified must retain that edge.
    notify.notify_waiters();
    tokio::time::timeout(Duration::from_millis(100), wait)
        .await
        .expect("pre-armed exact target wake was lost");
}

#[test]
fn fixed_priority_path_proof_preserves_attachment_liveness_ordering() {
    let mux_limits = MuxLimits::default();
    let path_id = PathId(4);
    let (commands, mut receivers) = reliable_path_command_channels(4);
    commands
        .try_enqueue_admitted_frame(stream_data_frame(32), TrafficClass::Throughput)
        .expect("queue earlier stream data");
    let stream = ReliablePathStreamHandle {
        stream_id: StreamId(7),
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: mux_limits.max_payload_bytes,
        output: ReliablePathStreamOutput::fixed(
            UnderlayProtocol::Tcp,
            path_id,
            commands,
            mux_limits,
        ),
    };

    let proof_id = stream
        .enqueue_path_proof()
        .expect("queue priority path proof")
        .expect("fixed output has a carrier path");

    match try_recv_reliable_path_priority_command(&mut receivers) {
        Some(ReliablePathCommand::SendFrame(Frame::PathProofData {
            path_id: queued_path_id,
            proof_id: queued_proof_id,
            payload,
        })) => {
            assert_eq!(queued_path_id, path_id);
            assert_eq!(queued_proof_id, proof_id);
            assert_eq!(payload.len(), 8, "validation uses one challenge token");
        }
        _ => panic!("attachment-liveness proof must retain priority ordering"),
    }
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData { .. }))
    ));
}

#[tokio::test]
async fn fixed_output_publishes_terminal_reset_as_one_ordered_transaction() {
    let mux_limits = MuxLimits::default();
    let stream_id = StreamId(8);
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let output =
        ReliablePathStreamOutput::fixed(UnderlayProtocol::Tcp, PathId(4), commands, mux_limits);

    output
        .reset_and_close_stream_ordered(
            stream_id,
            ResetReason::RemoteClosed,
            TrafficClass::Throughput,
        )
        .await;

    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::ResetAndCloseStream {
            stream_id: received,
            reason: ResetReason::RemoteClosed,
        }) if received == stream_id
    ));
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[test]
fn tcp_fixed_output_product_lower_bound_cannot_downshift_startup_prior() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(64);
    let startup_rate = 500_000_000.0;
    let startup = PathSnapshot::new(PathId(8), UnderlayProtocol::Tcp, 20.0, startup_rate);
    let output = ReliablePathStreamOutput::fixed_with_snapshot(startup, commands, mux_limits);
    let ReliablePathStreamOutput::Fixed(fixed) = &output else {
        panic!("expected fixed output");
    };
    assert_eq!(
        fixed.send_path_snapshot().rate_scope,
        PathRateScope::PathCapacity
    );
    let mut offset = 0_u64;
    // These assertions require one fresh epoch. Host scheduling delays must
    // not expire it between acceptance, ACK, and projection.
    let mut observed_at = Instant::now();

    for _ in 0..RELIABLE_INITIAL_WINDOW_PACKETS {
        let frame = stream_data_frame_at(offset, MIN_RATE_SAMPLE_BYTES as usize);
        let (start, end, bytes) =
            reliable_stream_frame_extent(&frame).expect("original data has a flight extent");
        {
            let mut model = fixed.model.lock().expect("fixed output model lock");
            let _ = fixed.record_product_flight_with_model(
                &mut model,
                start,
                end,
                bytes,
                observed_at,
                CarrierWorkKind::OriginalData,
                None,
            );
        }
        observed_at += Duration::from_millis(20);
        fixed.release_normalized_acked_ranges_at(&[OffsetRange { start, end }], observed_at);
        offset = end;
    }

    let epoch = fixed
        .model
        .lock()
        .expect("fixed output model lock")
        .product_rate_epoch
        .expect("persistent samples produce a delivery model");
    assert_eq!(epoch.sample_count, RELIABLE_INITIAL_WINDOW_PACKETS as u32);
    assert_eq!(epoch.observed_at, observed_at);
    let learned_rate = epoch
        .fresh_rate_at(observed_at)
        .expect("the exact ACK epoch is fresh at projection");
    assert!(learned_rate < startup_rate * 0.5);

    let snapshot = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(
        snapshot.product_progress_rate_bps,
        Some(learned_rate),
        "the fresh exact Product interval remains visible as a lower bound",
    );
    assert_eq!(
        snapshot.delivery_rate_bps, startup_rate,
        "a placement- and feedback-limited Product lower bound cannot downshift the configured baseline",
    );
    assert_eq!(snapshot.rate_scope, PathRateScope::PathCapacity);
}

#[test]
fn tcp_fixed_output_fresh_exact_carrier_rate_overrides_scalar_startup_only() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let instance = CarrierPathInstanceId::from_raw(81);
    let service_rate = DirectionalServiceRate::from_startup_hint(
        DirectionalServiceRateScope::new(instance, PathMetricDirection::ClientToServer),
        RateHint::BitsPerSecond(500_000_000),
    )
    .expect("configured TCP startup rate");
    let startup = PathSnapshot::new(PathId(81), UnderlayProtocol::Tcp, 20.0, 500_000_000.0)
        .with_scheduling_service_rate(service_rate);
    let observed_at = Instant::now();
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup,
        startup,
        instance,
        None,
        Some(FixedNativeRateEpoch {
            rate_bps: 100_000_000.0,
            observed_at,
            expires_at: observed_at + Duration::from_secs(1),
        }),
        commands,
        mux_limits,
    );

    let snapshot = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(snapshot.delivery_rate_bps, 100_000_000.0);
    assert_eq!(snapshot.scheduling_service_rate(), Some(service_rate));
    assert_eq!(snapshot.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(snapshot.carrier_delivery_rate_bps, Some(100_000_000.0));
}

#[test]
fn tcp_fixed_output_unlimited_restores_only_the_legacy_scalar_sentinel() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let instance = CarrierPathInstanceId::from_raw(82);
    let service_rate = DirectionalServiceRate::from_startup_hint(
        DirectionalServiceRateScope::new(instance, PathMetricDirection::ClientToServer),
        RateHint::Unlimited,
    )
    .expect("Unlimited TCP startup rate");
    let startup = PathSnapshot::new(PathId(82), UnderlayProtocol::Tcp, 20.0, 1_000_000_000_000.0)
        .with_scheduling_service_rate(service_rate);
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup, startup, instance, None, None, commands, mux_limits,
    );

    let snapshot = fixed.send_path_snapshot_at(TrafficClass::Throughput, Instant::now());
    assert_eq!(snapshot.delivery_rate_bps, 1_000_000_000_000.0);
    assert_eq!(snapshot.scheduling_service_rate(), Some(service_rate));
    assert_eq!(service_rate.finite_rate_bps(), None);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
}

#[test]
fn native_fixed_output_reads_every_same_activation_rate_and_product_cannot_override_bop() {
    let (fixed, authority) = native_fixed_output(41, 41, 1, 80_000_000);
    let observed_at = Instant::now();
    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model.product_progress_bytes =
            crate::model::capacity::reliable_path_startup_sample_limit_bytes(fixed.mux_limits);
        model.product_rate_epoch = Some(FixedProductRateEpoch {
            rate_bps: 800_000_000.0,
            sample_count: RELIABLE_INITIAL_WINDOW_PACKETS as u32,
            sample_bytes: model.product_progress_bytes,
            observed_at,
            expires_at: observed_at + Duration::from_secs(1),
        });
        model.srtt_ms = Some(900.0);
    }

    let initial = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(initial.delivery_rate_bps, 80_000_000.0);
    assert_eq!(initial.carrier_delivery_rate_bps, Some(80_000_000.0));
    assert_eq!(initial.product_progress_rate_bps, None);
    assert_eq!(initial.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(initial.carrier_inflight_limit_bytes, 2 * 1024 * 1024);
    assert_eq!(initial.bytes_in_flight, 256 * 1024);
    assert_eq!(initial.pacing_rate_bps, 100_000_000.0);
    assert_eq!(
        initial.transport_timing().srtt_ms(),
        80.0,
        "native timing must come from the matching activation, not Product timing"
    );

    authority
        .publish_observation_for_test(1, 7, Some(160_000_000))
        .expect("same-A native increase");
    refresh_native_shape(
        &authority,
        authority.stamp().unwrap().scope(),
        1,
        Some(160_000_000),
    );
    let raised = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(raised.delivery_rate_bps, 160_000_000.0);

    authority
        .publish_observation_for_test(1, 7, Some(40_000_000))
        .expect("same-A native decrease");
    refresh_native_shape(
        &authority,
        authority.stamp().unwrap().scope(),
        1,
        Some(40_000_000),
    );
    let lowered = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(lowered.delivery_rate_bps, 40_000_000.0);
    assert_eq!(lowered.product_progress_rate_bps, None);
    assert_eq!(
        authority
            .decision_snapshot(CarrierRateAuthorityScope::new(
                CarrierPathInstanceId::from_raw(41),
                PathMetricDirection::ClientToServer,
            ))
            .expect("live scoped decision")
            .basis(),
        CarrierRateAuthorityBasis::NativeOperational
    );
}

#[test]
fn native_fixed_output_has_no_clock_expiry_back_to_startup_prior() {
    let (fixed, _authority) = native_fixed_output(42, 42, 1, 120_000_000);
    let far_future = Instant::now() + Duration::from_secs(24 * 60 * 60);

    let snapshot = fixed.send_path_snapshot_at(TrafficClass::Throughput, far_future);

    assert_eq!(snapshot.delivery_rate_bps, 120_000_000.0);
    assert_eq!(snapshot.carrier_delivery_rate_bps, Some(120_000_000.0));
    assert_eq!(snapshot.product_progress_rate_bps, None);
    assert_eq!(snapshot.carrier_inflight_limit_bytes, 2 * 1024 * 1024);
}

#[test]
fn native_fixed_output_current_fenced_startup_prior_bootstraps_until_bop() {
    let mux_limits = MuxLimits::default();
    let instance = CarrierPathInstanceId::from_raw(48);
    let scope = CarrierRateAuthorityScope::new(instance, PathMetricDirection::ClientToServer);
    let authority =
        NativeCarrierRateAuthorityHandle::from_observation_for_test(scope, 25_000_000, 1, 7, None)
            .expect("absent native observation retains central C0");
    refresh_native_shape(&authority, scope, 1, None);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let commands = commands.with_native_rate_authority(authority.clone());
    let startup = PathSnapshot::new(PathId(48), UnderlayProtocol::Udp, 100.0, 900_000_000.0);
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup, startup, instance, None, None, commands, mux_limits,
    );

    let bootstrap = fixed
        .try_send_path_snapshot_at(TrafficClass::Throughput, Instant::now())
        .expect("current fenced NativeMode C0 bootstraps scheduling");
    assert_eq!(bootstrap.delivery_rate_bps, 25_000_000.0);
    assert_eq!(bootstrap.carrier_delivery_rate_bps, Some(25_000_000.0));
    assert_eq!(bootstrap.product_progress_rate_bps, None);
    assert_eq!(
        authority
            .decision_snapshot(scope)
            .expect("current fenced C0 decision")
            .basis(),
        CarrierRateAuthorityBasis::StartupPrior
    );

    authority
        .publish_observation_for_test(1, 7, Some(120_000_000))
        .expect("first valid Bop replaces C0");
    refresh_native_shape(&authority, scope, 1, Some(120_000_000));
    let operational = fixed
        .try_send_path_snapshot_at(TrafficClass::Throughput, Instant::now())
        .expect("current fenced Bop decision");
    assert_eq!(operational.delivery_rate_bps, 120_000_000.0);
    assert_eq!(
        authority
            .decision_snapshot(scope)
            .expect("current fenced Bop authority")
            .basis(),
        CarrierRateAuthorityBasis::NativeOperational
    );
}

#[test]
fn native_fixed_output_invalid_authority_states_fail_closed() {
    let (wrong_scope, _authority) = native_fixed_output(43, 44, 1, 80_000_000);
    assert!(
        wrong_scope
            .try_send_path_snapshot_at(TrafficClass::Throughput, Instant::now())
            .is_none(),
        "a foreign carrier-direction scope cannot project scheduling capacity"
    );

    let (terminal, authority) = native_fixed_output(45, 45, u64::MAX - 2, 80_000_000);
    authority
        .terminate_exhaustion_for_test()
        .expect("terminal authority fixture");
    assert!(
        terminal
            .try_send_path_snapshot_at(TrafficClass::Throughput, Instant::now())
            .is_none(),
        "terminal authority cannot fall back to a frozen rate"
    );

    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let missing = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        PathSnapshot::new(PathId(46), UnderlayProtocol::Udp, 100.0, 25_000_000.0),
        PathSnapshot::new(PathId(46), UnderlayProtocol::Udp, 100.0, 25_000_000.0),
        CarrierPathInstanceId::from_raw(46),
        None,
        None,
        commands,
        mux_limits,
    );
    assert!(
        missing
            .try_send_path_snapshot_at(TrafficClass::Throughput, Instant::now())
            .is_none(),
        "QUIC without its native handle cannot use the legacy startup scalar"
    );
}

#[test]
fn tcp_fixed_output_exact_carrier_expiry_restores_scalar_startup() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let instance = CarrierPathInstanceId::from_raw(47);
    let service_rate = DirectionalServiceRate::from_startup_hint(
        DirectionalServiceRateScope::new(instance, PathMetricDirection::ClientToServer),
        RateHint::BitsPerSecond(500_000_000),
    )
    .expect("configured TCP startup rate");
    let startup = PathSnapshot::new(PathId(47), UnderlayProtocol::Tcp, 20.0, 500_000_000.0)
        .with_scheduling_service_rate(service_rate);
    let observed_at = Instant::now();
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup,
        startup,
        instance,
        None,
        Some(FixedNativeRateEpoch {
            rate_bps: 100_000_000.0,
            observed_at,
            expires_at: observed_at + Duration::from_millis(10),
        }),
        commands,
        mux_limits,
    );

    assert_eq!(
        fixed
            .send_path_snapshot_at(TrafficClass::Throughput, observed_at)
            .delivery_rate_bps,
        100_000_000.0
    );
    assert_eq!(
        fixed
            .send_path_snapshot_at(TrafficClass::Throughput, observed_at)
            .carrier_delivery_rate_bps,
        Some(100_000_000.0),
    );
    let expired = fixed.send_path_snapshot_at(
        TrafficClass::Throughput,
        observed_at + Duration::from_millis(11),
    );
    assert_eq!(expired.delivery_rate_bps, 500_000_000.0);
    assert_eq!(expired.carrier_delivery_rate_bps, None);
    assert_eq!(expired.scheduling_service_rate(), Some(service_rate));
}

#[test]
fn fixed_output_request_feedback_snapshot_preserves_send_path_timing() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let startup = PathSnapshot::new(PathId(9), UnderlayProtocol::Tcp, 123.0, 8_000_000.0);
    let output = ReliablePathStreamOutput::fixed_with_snapshot(startup, commands, mux_limits);
    let send_snapshot = output
        .send_path_snapshot(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES)
        .expect("fixed output has a send path snapshot");
    let request_feedback_snapshot = output
        .request_feedback_path_snapshot(TrafficClass::Latency)
        .expect("fixed output has a request-feedback path snapshot");

    assert_eq!(request_feedback_snapshot.id, send_snapshot.id);
    assert_eq!(request_feedback_snapshot.underlay, send_snapshot.underlay);
    assert_eq!(
        request_feedback_snapshot.transport_timing().srtt_ms(),
        send_snapshot.transport_timing().srtt_ms()
    );
    assert_eq!(
        reliable_stream_recv_progress_interval(Some(request_feedback_snapshot)),
        reliable_stream_recv_progress_interval(Some(send_snapshot)),
        "fixed-path replay cadence must remain unchanged"
    );
}

#[test]
fn fixed_reinjection_does_not_increase_unique_original_product_debt() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let output =
        ReliablePathStreamOutput::fixed(UnderlayProtocol::Tcp, PathId(10), commands, mux_limits);
    let ReliablePathStreamOutput::Fixed(fixed) = &output else {
        panic!("expected fixed output");
    };
    let frame = stream_data_frame_at(4096, 4096);

    assert_eq!(fixed.send_path_snapshot().data_level_bytes_in_flight, 0);
    fixed.record_reinjected_flight(&frame);
    assert_eq!(
        fixed.send_path_snapshot().data_level_bytes_in_flight,
        0,
        "a repair copy consumes carrier work but cannot mint unique OriginalData debt",
    );
}

#[test]
fn fixed_ambiguous_data_ack_releases_original_debt_without_minting_evidence() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let output =
        ReliablePathStreamOutput::fixed(UnderlayProtocol::Tcp, PathId(12), commands, mux_limits);
    let ReliablePathStreamOutput::Fixed(fixed) = &output else {
        panic!("expected fixed output");
    };
    let frame = stream_data_frame_at(0, 4096);
    let acked = OffsetRange {
        start: 0,
        end: reliable_stream_frame_accounted_bytes(&frame) as u64,
    };

    fixed.record_original_flight(&frame);
    fixed.record_reinjected_flight(&frame);
    assert_eq!(
        fixed.send_path_snapshot().data_level_bytes_in_flight,
        4096,
        "only the unique original copy owns Product debt",
    );

    output.release_normalized_acked_ranges(&[acked]);

    let snapshot = fixed.send_path_snapshot();
    assert_eq!(
        snapshot.data_level_bytes_in_flight, 0,
        "Data ACK releases unique Product debt even when a repair copy makes path evidence ambiguous",
    );
    let model = fixed.model.lock().expect("fixed output model lock");
    assert_eq!(model.carrier_work_in_flight_bytes, 0);
    assert_eq!(
        model.product_progress_bytes, 0,
        "ambiguous ACK coverage must not become path-proving delivery evidence",
    );
    assert_eq!(model.delivery_samples, 0);
    assert!(model.product_rate_epoch.is_none());
}

#[test]
fn fixed_product_ledger_retains_partial_ack_fragments_until_final_ack() {
    const TOTAL_BYTES: usize = 4096;
    const COPY_BYTES: usize = 2048;

    let (commands, _receivers) = reliable_path_command_channels(8);
    let output = ReliablePathStreamOutput::fixed(
        UnderlayProtocol::Tcp,
        PathId(13),
        commands,
        MuxLimits::default(),
    );
    let ReliablePathStreamOutput::Fixed(fixed) = &output else {
        panic!("expected fixed output");
    };

    fixed.record_original_flight(&stream_data_frame_at(0, TOTAL_BYTES));
    fixed.record_reinjected_flight(&stream_data_frame_at(0, COPY_BYTES));

    let partial_ack = OffsetRange {
        start: 1024,
        end: 3072,
    };
    output.release_normalized_acked_ranges(&[partial_ack]);

    {
        let model = fixed.model.lock().expect("fixed output model lock");
        let retained = model.flights.retained_geometry_for_test();
        assert_eq!(
            retained,
            vec![
                (0, 1024, 1024, CarrierWorkKind::OriginalData),
                (0, 1024, 1024, CarrierWorkKind::ReinjectedData),
                (3072, 4096, 1024, CarrierWorkKind::OriginalData),
            ],
            "partial Product ACK retains exact left/right fragments and same-start order",
        );
        assert_eq!(model.original_data_in_flight_bytes, 2048);
        assert_eq!(model.carrier_work_in_flight_bytes, 3072);
        assert_eq!(
            model.product_progress_bytes, 1024,
            "only the unambiguous OriginalData portion of the partial ACK proves progress",
        );
    }

    output.release_normalized_acked_ranges(&[OffsetRange {
        start: 0,
        end: TOTAL_BYTES as u64,
    }]);

    let model = fixed.model.lock().expect("fixed output model lock");
    assert!(model.flights.is_empty());
    assert_eq!(model.original_data_in_flight_bytes, 0);
    assert_eq!(model.carrier_work_in_flight_bytes, 0);
    assert_eq!(
        model.product_progress_bytes, 2048,
        "final ACK settles the remaining unique OriginalData range exactly once",
    );
}

#[test]
fn fixed_partial_copy_combined_ack_counts_one_rate_observation() {
    const TOTAL_BYTES: u64 = 4 * MIN_RATE_SAMPLE_BYTES;
    const COPY_BYTES: u64 = MIN_RATE_SAMPLE_BYTES;
    const UNIQUE_BYTES: u64 = 3 * MIN_RATE_SAMPLE_BYTES;

    // Keep each unique side large enough for the production sample floor;
    // this tests observation counting, not subfloor sample rejection.
    for original_frame_bytes in [TOTAL_BYTES as usize, COPY_BYTES as usize] {
        let (commands, _receivers) = reliable_path_command_channels(8);
        let output = ReliablePathStreamOutput::fixed(
            UnderlayProtocol::Tcp,
            PathId(12),
            commands,
            MuxLimits::default(),
        );
        let ReliablePathStreamOutput::Fixed(fixed) = &output else {
            panic!("expected fixed output");
        };
        for offset in (0..TOTAL_BYTES).step_by(original_frame_bytes) {
            fixed.record_original_flight(&stream_data_frame_at(offset, original_frame_bytes));
        }
        fixed.record_reinjected_flight(&stream_data_frame_at(COPY_BYTES, COPY_BYTES as usize));
        {
            let model = fixed.model.lock().expect("fixed output model lock");
            assert_eq!(model.original_data_in_flight_bytes, TOTAL_BYTES);
            assert_eq!(model.carrier_work_in_flight_bytes, TOTAL_BYTES + COPY_BYTES);
            assert_eq!(model.product_progress_bytes, 0);
            assert_eq!(model.delivery_samples, 0);
            assert!(model.product_rate_epoch.is_none());
        }

        // One ACK observation covers both unique sides of the copied middle,
        // regardless of whether those sides share an original frame record.
        let acked = OffsetRange {
            start: 0,
            end: TOTAL_BYTES,
        };
        let acked_at = std::time::Instant::now() + Duration::from_millis(20);
        fixed.release_normalized_acked_ranges_at(&[acked], acked_at);
        let epoch = {
            let model = fixed.model.lock().expect("fixed output model lock");
            assert!(model.flights.is_empty());
            assert_eq!(model.original_data_in_flight_bytes, 0);
            assert_eq!(model.carrier_work_in_flight_bytes, 0);
            assert_eq!(
                model.product_progress_bytes, UNIQUE_BYTES,
                "frame_bytes={original_frame_bytes}: only the copied middle is ambiguous"
            );
            let epoch = model
                .product_rate_epoch
                .expect("one actual ACK rate sample");
            assert_eq!(epoch.sample_bytes, UNIQUE_BYTES);
            assert_eq!(
                epoch.sample_count, 1,
                "frame_bytes={original_frame_bytes}: release atoms are not independent rate observations"
            );
            assert_eq!(model.delivery_samples, 1);
            assert_eq!(epoch.observed_at, acked_at);
            epoch
        };

        fixed.release_normalized_acked_ranges_at(&[acked], acked_at + Duration::from_millis(20));
        let model = fixed.model.lock().expect("fixed output model lock");
        assert!(model.flights.is_empty());
        assert_eq!(model.original_data_in_flight_bytes, 0);
        assert_eq!(model.carrier_work_in_flight_bytes, 0);
        assert_eq!(model.product_progress_bytes, UNIQUE_BYTES);
        assert_eq!(model.delivery_samples, 1);
        let replay_epoch = model.product_rate_epoch.expect("existing ACK rate sample");
        assert_eq!(replay_epoch.sample_bytes, epoch.sample_bytes);
        assert_eq!(replay_epoch.sample_count, epoch.sample_count);
        assert_eq!(replay_epoch.rate_bps, epoch.rate_bps);
        assert_eq!(replay_epoch.observed_at, epoch.observed_at);
        assert_eq!(replay_epoch.expires_at, epoch.expires_at);
    }
}

#[test]
fn receiving_a_late_tcp_grant_does_not_restart_the_carrier_clock() {
    let mux = MuxLimits::default();
    let (commands, _rx) = reliable_path_command_channels(1);
    let at = std::time::Instant::now() - Duration::from_secs(1);
    let expires = at + Duration::from_millis(10);
    let mut startup = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 100., 100_000_000.);
    let prior = startup;
    startup.carrier_delivery_rate_bps = Some(100_000_000.);
    startup.carrier_inflight_limit_bytes = 128_000;
    let sample = CarrierNativeWindowSample {
        observed_at: at,
        expires_at: expires,
        inflight_limit_bytes: 128_000,
    };
    for (window, rate) in [(Some(sample), Some((at, expires))), (None, None)] {
        let ReliablePathStreamOutput::Fixed(output) =
            ReliablePathStreamOutput::fixed_with_snapshot_and_path_instance(
                startup,
                prior,
                CarrierPathInstanceId::from_raw(1),
                window,
                rate,
                commands.clone(),
                mux,
            )
        else {
            unreachable!()
        };
        assert_eq!(output.native_window_epoch, window);
        assert_eq!(
            output
                .native_rate_epoch
                .map(|x| (x.observed_at, x.expires_at)),
            rate
        );
        let view =
            output.send_path_snapshot_at(TrafficClass::Throughput, std::time::Instant::now());
        assert_eq!(view.carrier_inflight_limit_bytes, 0);
        assert_eq!(view.carrier_delivery_rate_bps, None);
    }
}

#[test]
fn fixed_native_window_and_rate_evidence_expire_without_rewriting_product_authority() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut startup = PathSnapshot::new(PathId(11), UnderlayProtocol::Tcp, 100.0, 400_000_000.0);
    startup.carrier_delivery_rate_bps = Some(400_000_000.0);
    startup.carrier_inflight_limit_bytes = 14_600;
    let portable_startup =
        PathSnapshot::new(PathId(11), UnderlayProtocol::Tcp, 100.0, 25_000_000.0);
    let observed_at = std::time::Instant::now();
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup,
        portable_startup,
        CarrierPathInstanceId::from_raw(11),
        Some(CarrierNativeWindowSample {
            inflight_limit_bytes: startup.carrier_inflight_limit_bytes,
            observed_at,
            expires_at: observed_at + Duration::from_millis(10),
        }),
        Some(FixedNativeRateEpoch {
            rate_bps: 400_000_000.0,
            observed_at,
            expires_at: observed_at + Duration::from_millis(20),
        }),
        commands,
        mux_limits,
    );
    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model.product_progress_bytes =
            crate::model::capacity::reliable_path_startup_sample_limit_bytes(mux_limits);
        model.product_rate_epoch = Some(FixedProductRateEpoch {
            rate_bps: 500_000_000.0,
            sample_count: 1,
            sample_bytes: model.product_progress_bytes,
            observed_at,
            expires_at: observed_at + Duration::from_millis(30),
        });
    }

    let both_fresh = fixed.send_path_snapshot_at(
        TrafficClass::Throughput,
        observed_at + Duration::from_millis(5),
    );
    let rates_fresh_without_native_window = fixed.send_path_snapshot_at(
        TrafficClass::Throughput,
        observed_at + Duration::from_millis(15),
    );
    let product_rate_only = fixed.send_path_snapshot_at(
        TrafficClass::Throughput,
        observed_at + Duration::from_millis(25),
    );
    let all_expired = fixed.send_path_snapshot_at(
        TrafficClass::Throughput,
        observed_at + Duration::from_millis(35),
    );
    assert!(both_fresh.carrier_delivery_rate_bps.is_some());
    assert!(both_fresh.product_progress_rate_bps.is_some());
    assert_eq!(both_fresh.delivery_rate_bps, 500_000_000.0);
    assert_eq!(both_fresh.rate_scope, PathRateScope::PerFlowGoodput);
    assert!(
        rates_fresh_without_native_window
            .carrier_delivery_rate_bps
            .is_some()
    );
    assert_eq!(
        rates_fresh_without_native_window.carrier_inflight_limit_bytes,
        0
    );
    assert!(
        rates_fresh_without_native_window
            .product_progress_rate_bps
            .is_some()
    );
    assert_eq!(
        rates_fresh_without_native_window.delivery_rate_bps,
        500_000_000.0,
    );
    assert_eq!(
        rates_fresh_without_native_window.rate_scope,
        PathRateScope::PerFlowGoodput,
    );
    let product_limit = reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;
    for snapshot in [
        both_fresh,
        rates_fresh_without_native_window,
        product_rate_only,
        all_expired,
    ] {
        assert_eq!(
            snapshot.data_level_limit_bytes, product_limit,
            "freshness changes native diagnostics and completion ranking, never configured Product authority",
        );
    }
    assert_eq!(product_rate_only.carrier_delivery_rate_bps, None);
    assert!(product_rate_only.product_progress_rate_bps.is_some());
    assert_eq!(product_rate_only.delivery_rate_bps, 500_000_000.0);
    assert_eq!(product_rate_only.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(all_expired.carrier_delivery_rate_bps, None);
    assert_eq!(all_expired.product_progress_rate_bps, None);
    assert_eq!(all_expired.delivery_rate_bps, 25_000_000.0);
    assert_eq!(all_expired.pacing_rate_bps, 25_000_000.0);
    assert_eq!(all_expired.confidence, portable_startup.confidence);
    assert!(
        all_expired.has_durable_product_progress,
        "numeric rate expiry cannot erase exact historical Product progress"
    );
    assert_eq!(
        all_expired.data_level_limit_bytes, product_limit,
        "expired C/R leave the configured Product envelope intact",
    );

    // An expired low-QoS scalar is diagnostic only. The next exact ACK starts
    // a new epoch from its own bytes/time instead of EWMA-blending the stale R.
    let reacquired_at = observed_at + Duration::from_millis(40);
    let sample_bytes = 64 * 1024;
    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model.product_rate_epoch = Some(FixedProductRateEpoch {
            rate_bps: 1_000_000.0,
            sample_count: 1,
            sample_bytes,
            observed_at,
            expires_at: observed_at + Duration::from_millis(30),
        });
        fixed.record_product_flight_with_model(
            &mut model,
            0,
            sample_bytes,
            sample_bytes as usize,
            reacquired_at - Duration::from_millis(10),
            CarrierWorkKind::OriginalData,
            None,
        );
    }
    fixed.release_normalized_acked_ranges_at(
        &[OffsetRange {
            start: 0,
            end: sample_bytes,
        }],
        reacquired_at,
    );
    let reacquired = fixed
        .model
        .lock()
        .expect("fixed output model lock")
        .product_rate_epoch
        .expect("new exact Product epoch");
    let expected_rate = sample_bytes as f64 * 8.0 / 0.010;
    assert_eq!(reacquired.rate_bps, expected_rate);
    assert_eq!(reacquired.sample_count, 1);
    assert_eq!(reacquired.sample_bytes, sample_bytes);
    let reacquired_snapshot = fixed.send_path_snapshot_at(TrafficClass::Throughput, reacquired_at);
    assert_eq!(reacquired_snapshot.product_progress_rate_bps, None);
    assert_eq!(reacquired_snapshot.delivery_rate_bps, 25_000_000.0);
    assert!(
        reacquired_snapshot.has_durable_product_progress,
        "a partial successor rate epoch cannot revoke historical Product qualification"
    );
}

#[test]
fn t02_fixed_qualified_product_promotes_legacy_scalar_without_rewriting_typed_rate() {
    let mux_limits = MuxLimits {
        max_repair_bytes: 32 * 1024 * 1024,
        max_reorder_bytes: 32 * 1024 * 1024,
        max_stream_window_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let instance = CarrierPathInstanceId::from_raw(12);
    let startup_service_rate = DirectionalServiceRate::from_startup_hint(
        DirectionalServiceRateScope::new(instance, PathMetricDirection::ClientToServer),
        RateHint::BitsPerSecond(80_000_000),
    )
    .expect("configured startup service rate");
    let mut startup = PathSnapshot::new(PathId(12), UnderlayProtocol::Tcp, 100.0, 80_000_000.0)
        .with_scheduling_service_rate(startup_service_rate);
    startup.carrier_inflight_limit_bytes = 1024 * 1024;
    let observed_at = Instant::now() - Duration::from_millis(20);
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup,
        startup,
        instance,
        Some(CarrierNativeWindowSample {
            inflight_limit_bytes: startup.carrier_inflight_limit_bytes,
            observed_at,
            expires_at: observed_at + Duration::from_secs(1),
        }),
        None,
        commands,
        mux_limits,
    );
    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model.product_progress_bytes =
            crate::model::capacity::reliable_path_startup_sample_limit_bytes(mux_limits);
        model.product_rate_epoch = Some(FixedProductRateEpoch {
            rate_bps: 500_000_000.0,
            sample_count: 1,
            sample_bytes: model.product_progress_bytes,
            observed_at: observed_at + Duration::from_millis(10),
            expires_at: observed_at + Duration::from_secs(1),
        });
    }

    let snapshot = fixed.send_path_snapshot_at(
        TrafficClass::Throughput,
        observed_at + Duration::from_millis(20),
    );
    let expected = reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;

    assert_eq!(snapshot.carrier_inflight_limit_bytes, 1024 * 1024);
    assert_eq!(snapshot.delivery_rate_bps, 500_000_000.0);
    assert_eq!(
        snapshot.scheduling_service_rate(),
        Some(startup_service_rate)
    );
    assert_eq!(snapshot.product_progress_rate_bps, Some(500_000_000.0));
    assert_eq!(snapshot.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(
        snapshot.data_level_limit_bytes, expected,
        "Product completion may rank the legacy scalar without replacing configured Product authority",
    );
    let output = ReliablePathStreamOutput::Fixed(fixed);
    let (_, source_window) = output
        .send_path_snapshot_and_source_window(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES);
    assert_eq!(
        source_window as u64, expected,
        "fixed response source staging uses the same configured Product authority",
    );
}

#[test]
fn fixed_product_rate_requires_the_exact_epoch_byte_boundary() {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let instance = CarrierPathInstanceId::from_raw(13);
    let service_rate = DirectionalServiceRate::from_startup_hint(
        DirectionalServiceRateScope::new(instance, PathMetricDirection::ClientToServer),
        RateHint::BitsPerSecond(25_000_000),
    )
    .expect("configured TCP startup rate");
    let startup = PathSnapshot::new(PathId(13), UnderlayProtocol::Tcp, 100.0, 25_000_000.0)
        .with_scheduling_service_rate(service_rate);
    let fixed = FixedReliablePathOutput::new_with_snapshot_and_path_instance(
        startup, startup, instance, None, None, commands, mux_limits,
    );
    let observed_at = Instant::now();
    let sample_floor = crate::model::capacity::reliable_path_startup_sample_limit_bytes(mux_limits);
    let raw_rate = 900_000_000.0;
    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model.product_progress_bytes = sample_floor;
        model.product_rate_epoch = Some(FixedProductRateEpoch {
            rate_bps: raw_rate,
            sample_count: 1,
            sample_bytes: sample_floor - 1,
            observed_at,
            expires_at: observed_at + Duration::from_secs(1),
        });
    }

    let partial = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(partial.delivery_rate_bps, 25_000_000.0);
    assert_eq!(partial.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(partial.product_progress_rate_bps, None);
    assert!(
        partial.has_durable_product_progress,
        "the exact Product volume threshold is independent of numeric rate qualification"
    );

    {
        let mut model = fixed.model.lock().expect("fixed output model lock");
        model
            .product_rate_epoch
            .as_mut()
            .expect("raw epoch")
            .sample_bytes = sample_floor;
    }
    let qualified = fixed.send_path_snapshot_at(TrafficClass::Throughput, observed_at);
    assert_eq!(qualified.delivery_rate_bps, raw_rate);
    assert_eq!(qualified.scheduling_service_rate(), Some(service_rate));
    assert_eq!(qualified.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(qualified.product_progress_rate_bps, Some(raw_rate));
    assert!(qualified.has_durable_product_progress);
}

fn server_stream_with_events(
    events: mpsc::Receiver<ServerReliableStreamEvent>,
) -> ReliablePathStream {
    let mux_limits = MuxLimits::default();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let startup = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, 100_000_000.0);
    ReliablePathStream {
        stream_id: StreamId(7),
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: mux_limits.max_payload_bytes,
        output: ReliablePathStreamOutput::fixed_with_snapshot(startup, commands, mux_limits),
        frames: ReliablePathStreamInput::server(events),
    }
}

#[tokio::test]
async fn server_input_coalesces_only_the_contiguous_feedback_backlog() {
    let stream_id = StreamId(7);
    let (events, events_rx) = mpsc::channel(16);
    for event in [
        ServerReliableStreamEvent::Frame(Frame::StreamAck {
            stream_id,
            scope_start: Some(0),
            ranges: vec![
                OffsetRange { start: 0, end: 100 },
                OffsetRange {
                    start: 120,
                    end: 130,
                },
            ],
        }),
        ServerReliableStreamEvent::Frame(Frame::StreamMaxData {
            stream_id,
            max_offset: 1_000,
        }),
        // A complete snapshot from another carrier may be older. Received
        // coverage is monotonic, so the actor must union rather than replace.
        ServerReliableStreamEvent::Frame(Frame::StreamAck {
            stream_id,
            scope_start: Some(0),
            ranges: vec![OffsetRange { start: 0, end: 80 }],
        }),
        ServerReliableStreamEvent::Frame(Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange {
                start: 100,
                end: 120,
            }],
        }),
        ServerReliableStreamEvent::Frame(Frame::StreamMaxData {
            stream_id,
            max_offset: 2_000,
        }),
        ServerReliableStreamEvent::Frame(Frame::StreamMaxData {
            stream_id,
            max_offset: 1_500,
        }),
        ServerReliableStreamEvent::Frame(Frame::StreamFin {
            stream_id,
            final_offset: 140,
        }),
    ] {
        events.try_send(event).expect("queue server stream event");
    }

    let mut stream = server_stream_with_events(events_rx);
    assert_eq!(
        stream
            .recv_frame()
            .await
            .expect("all merged positive ACK coverage"),
        Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange { start: 0, end: 130 }],
        }
    );
    assert_eq!(
        stream.recv_frame().await.expect("greatest receive window"),
        Frame::StreamMaxData {
            stream_id,
            max_offset: 2_000,
        }
    );
    assert_eq!(
        stream
            .recv_frame()
            .await
            .expect("terminal ordering boundary"),
        Frame::StreamFin {
            stream_id,
            final_offset: 140,
        }
    );
}

#[tokio::test]
async fn server_input_retains_an_empty_positive_only_ack_snapshot() {
    let stream_id = StreamId(7);
    let (events, events_rx) = mpsc::channel(2);
    events
        .try_send(ServerReliableStreamEvent::Frame(Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: Vec::new(),
        }))
        .expect("queue empty ACK snapshot");

    let mut stream = server_stream_with_events(events_rx);
    assert_eq!(
        stream.recv_frame().await.expect("empty positive-only ACK"),
        Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: Vec::new(),
        }
    );
}

#[test]
fn server_feedback_batch_preserves_disconnected_negative_scopes() {
    use crate::runtime::relay::io::{
        AuthoritativeStreamAckSnapshot, begin_reliable_stream_ack,
        update_reinjection_authoritative_ack_snapshot,
    };
    let stream_id = StreamId(7);
    let mut batch = ServerFeedbackBatch::default();
    for (scope_start, start, end) in [(Some(100), 140, 160), (Some(200), 240, 260), (None, 80, 90)]
    {
        batch.push(Frame::StreamAck {
            stream_id,
            scope_start,
            ranges: vec![OffsetRange { start, end }],
        });
    }
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    send_stream
        .send_data(Bytes::from(vec![1; 300]))
        .expect("assigned Product coverage");
    let mut evidence = AuthoritativeStreamAckSnapshot::default();
    let frames = batch.into_frames();
    assert_eq!(frames.len(), 3);
    for frame in frames {
        let Frame::StreamAck {
            scope_start,
            ranges,
            ..
        } = frame
        else {
            panic!("ACK batch");
        };
        let ack = begin_reliable_stream_ack(&send_stream, scope_start, ranges)
            .expect("valid independent evidence");
        send_stream
            .apply_validated_ack(&ack)
            .expect("positive release");
        update_reinjection_authoritative_ack_snapshot(&mut evidence, &ack, &send_stream);
    }
    assert_eq!(
        evidence.gaps(),
        &[
            OffsetRange {
                start: 100,
                end: 140
            },
            OffsetRange {
                start: 200,
                end: 240
            },
        ]
    );
    assert!(
        evidence.gap_at(170).is_none(),
        "batching must not fill the unknown region between scopes"
    );
    assert_eq!(send_stream.reinjection_bytes(), 250);
}

#[test]
fn server_feedback_batch_validates_all_original_positive_endpoints_before_release() {
    use crate::runtime::relay::io::begin_reliable_stream_ack;
    let stream_id = StreamId(7);
    let mut batch = ServerFeedbackBatch::default();
    let original = Frame::StreamAck {
        stream_id,
        scope_start: Some(5),
        ranges: vec![
            OffsetRange { start: 0, end: 1 },
            OffsetRange { start: 9, end: 11 },
        ],
    };
    assert!(ServerFeedbackBatch::accepts(&original));
    batch.push(original);
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    send_stream
        .send_data(Bytes::from_static(b"0123456789"))
        .expect("assigned ten bytes");
    let before = send_stream.clone();
    let Frame::StreamAck {
        scope_start,
        ranges,
        ..
    } = batch
        .into_frames()
        .pop_front()
        .expect("first ACK transaction")
    else {
        panic!("ACK transaction");
    };
    assert!(
        begin_reliable_stream_ack(&send_stream, scope_start, ranges).is_err(),
        "the first transaction must include endpoint 11; it cannot release byte zero first"
    );
    assert_eq!(send_stream, before);
    assert!(
        !ServerFeedbackBatch::accepts(&Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![
                OffsetRange { start: 0, end: 1 },
                OffsetRange { start: 9, end: 8 }
            ],
        }),
        "malformed original ranges remain intact for rejection, not normalized away"
    );
}

#[tokio::test]
async fn server_input_does_not_coalesce_feedback_across_path_detach() {
    let stream_id = StreamId(7);
    let (events, events_rx) = mpsc::channel(4);
    let first_ack = Frame::StreamAck {
        stream_id,
        scope_start: Some(0),
        ranges: vec![OffsetRange { start: 0, end: 64 }],
    };
    let second_ack = Frame::StreamAck {
        stream_id,
        scope_start: Some(0),
        ranges: vec![OffsetRange { start: 0, end: 128 }],
    };
    for event in [
        ServerReliableStreamEvent::Frame(first_ack.clone()),
        ServerReliableStreamEvent::PathDetached {
            key: CarrierPathKey {
                underlay: UnderlayProtocol::Tcp,
                path_id: PathId(0),
            },
            path_instance_id: CarrierPathInstanceId::from_raw(1),
            output_incarnation: 1,
        },
        ServerReliableStreamEvent::Frame(second_ack.clone()),
    ] {
        events.try_send(event).expect("queue server stream event");
    }

    let mut stream = server_stream_with_events(events_rx);
    assert_eq!(
        stream.recv_frame().await.expect("ACK before detach"),
        Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange { start: 0, end: 64 }]
        }
    );
    assert_eq!(
        stream.recv_frame().await.expect("ACK after detach"),
        Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange { start: 0, end: 128 }]
        }
    );
}

#[tokio::test]
async fn server_feedback_probe_is_an_ordered_applied_state_boundary() {
    use crate::runtime::path::commands::reliable_path_command_pending_bytes;
    use crate::runtime::stream::response::ResponseStreamBinding;
    let stream_id = StreamId(7);
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut replies) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        crate::protocol::SessionId(7),
        key.underlay,
        key.path_id,
        commands,
        TrafficClass::Throughput,
        MuxLimits::default(),
    );
    let instance = binding.sender_path_targets(TrafficClass::Control, 1)[0]
        .observation
        .path_instance_id;
    let captured = binding.feedback_reply_output(key, instance).unwrap();
    let probe = Frame::StreamFeedbackProbe {
        stream_id,
        token: 9,
        max_offset: 32,
    };
    assert!(!ServerFeedbackBatch::accepts(&probe));
    let (events, input) = mpsc::channel(4);
    for event in [
        ServerReliableStreamEvent::Frame(Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange { start: 0, end: 8 }],
        }),
        ServerReliableStreamEvent::Frame(Frame::StreamMaxData {
            stream_id,
            max_offset: 32,
        }),
        ServerReliableStreamEvent::FeedbackProbe {
            frame: probe.clone(),
            reply_output: Some(captured),
        },
        ServerReliableStreamEvent::Frame(Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange { start: 0, end: 16 }],
        }),
    ] {
        events.try_send(event).unwrap();
    }
    let mut stream = server_stream_with_events(input);
    stream.output = ReliablePathStreamOutput::Switchable(binding.clone());
    let mut peer =
        ReliableSendStream::new_with_initial_max_offset(stream_id, MuxLimits::default(), 16);
    peer.send_data(Bytes::from_static(b"0123456789abcdef"))
        .unwrap();
    let Frame::StreamAck { ranges, .. } = stream.recv_frame().await.unwrap() else {
        panic!("preceding ACK")
    };
    assert_eq!(ranges, vec![OffsetRange { start: 0, end: 8 }]);
    peer.apply_ack(&ranges).unwrap();
    let Frame::StreamMaxData { max_offset, .. } = stream.recv_frame().await.unwrap() else {
        panic!("preceding MAX")
    };
    assert!(
        stream.try_recv_frame().is_none(),
        "ready DATA drains cannot swallow Probe metadata"
    );
    assert_eq!(stream.recv_frame().await.unwrap(), probe);
    assert_eq!(
        peer.reinjection_bytes(),
        8,
        "following ACK cannot overtake the Probe cut"
    );
    stream.service_feedback_replies(peer.peer_max_offset());
    assert!(
        try_recv_reliable_path_command(&mut replies).is_none(),
        "required MAX is not probe-provided credit"
    );
    peer.update_max_offset(max_offset);
    stream.service_feedback_replies(peer.peer_max_offset());
    let command = try_recv_reliable_path_command(&mut replies).expect("owner-applied receipt");
    replies.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    assert!(matches!(
        command,
        ReliablePathCommand::SendFrame(Frame::StreamFeedbackReceipt { token: 9, .. })
    ));
    assert!(try_recv_reliable_path_command(&mut replies).is_none());
    let Frame::StreamAck { ranges, .. } = stream.recv_frame().await.unwrap() else {
        panic!("following ACK")
    };
    peer.apply_ack(&ranges).unwrap();
    assert_eq!(peer.reinjection_bytes(), 0);

    drop(replies);
    let (replacement, mut replacement_rx) = reliable_path_command_channels(8);
    binding.attach(
        key.underlay,
        key.path_id,
        replacement,
        TrafficClass::Throughput,
    );
    binding.record_feedback_probe(stream_id, captured, 10, 32);
    stream.service_feedback_replies(peer.peer_max_offset());
    assert!(
        try_recv_reliable_path_command(&mut replacement_rx).is_none(),
        "captured old output cannot retarget its reply after replacement"
    );
}

#[tokio::test]
async fn ready_server_input_never_crosses_a_path_detach_lifecycle_boundary() {
    let first_data = stream_data_frame_at(0, 16);
    let second_data = stream_data_frame_at(16, 16);
    let (events, events_rx) = mpsc::channel(4);
    for event in [
        ServerReliableStreamEvent::Frame(first_data.clone()),
        ServerReliableStreamEvent::PathDetached {
            key: CarrierPathKey {
                underlay: UnderlayProtocol::Tcp,
                path_id: PathId(0),
            },
            path_instance_id: CarrierPathInstanceId::from_raw(5),
            output_incarnation: 5,
        },
        ServerReliableStreamEvent::Frame(second_data.clone()),
    ] {
        events.try_send(event).expect("queue server stream event");
    }

    let mut stream = server_stream_with_events(events_rx);
    assert_eq!(stream.ready_frame_count(), 3);
    assert_eq!(
        stream
            .try_recv_frame()
            .expect("first data is already queued")
            .expect("first data frame"),
        first_data
    );
    assert!(
        stream.try_recv_frame().is_none(),
        "ready-only drain must stop with path detach still ordered"
    );
    assert_eq!(
        stream
            .recv_frame()
            .await
            .expect("ordinary receive processes detach before later data"),
        second_data
    );
}

#[test]
fn fixed_tcp_response_uses_exact_peer_exchange_for_recovery() {
    use crate::model::timing::{PeerTiming, reliable_data_ack_loss_delay};
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    let now = Instant::now();
    let timing = Arc::new(PeerRoundTrip::new(
        Duration::from_secs(10),
        Duration::from_secs(30),
        PeerTiming::new(333.0, 0.0),
    ));
    let (commands, _receivers) = reliable_path_command_channels(8);
    let startup = PathSnapshot::new(PathId(8), UnderlayProtocol::Tcp, 0.1, 100_000_000.0);
    let output = ReliablePathStreamOutput::fixed_with_snapshot(
        startup,
        commands.with_peer_timing(timing.reader()),
        MuxLimits::default(),
    );
    let ReliablePathStreamOutput::Fixed(fixed) = output else {
        panic!("fixed output");
    };
    timing.record(
        Duration::from_millis(160),
        now,
        PeerRoundTripSource::Heartbeat,
    );
    let snapshot = fixed.send_path_snapshot_at(TrafficClass::Throughput, now);
    assert_eq!(snapshot.transport_timing().srtt_ms(), 0.1);
    assert_eq!(
        reliable_data_ack_loss_delay(Some(UnderlayProtocol::Tcp), Some(snapshot)),
        Some(Duration::from_millis(200))
    );
    fixed.record_original_flight(&stream_data_frame_at(0, MIN_RATE_SAMPLE_BYTES as usize));
    let acked_at = Instant::now() + Duration::from_millis(20);
    fixed.release_normalized_acked_ranges_at(
        &[OffsetRange {
            start: 0,
            end: MIN_RATE_SAMPLE_BYTES,
        }],
        acked_at,
    );
    let expires_at = fixed
        .model
        .lock()
        .unwrap()
        .product_rate_epoch
        .unwrap()
        .expires_at;
    assert_eq!(
        expires_at,
        acked_at + snapshot.peer_timing().rate_freshness_horizon()
    );
    timing.record(
        Duration::from_millis(1),
        acked_at,
        PeerRoundTripSource::Heartbeat,
    );
    assert_eq!(
        fixed
            .model
            .lock()
            .unwrap()
            .product_rate_epoch
            .unwrap()
            .expires_at,
        expires_at
    );
}

#[tokio::test]
async fn lazy_carrier_capacity_wait_preserves_edges_before_and_after_arm() {
    use super::LazyCarrierCapacityWait;
    use crate::runtime::path::prepared::VersionedNotify;
    use futures::FutureExt;

    assert!(LazyCarrierCapacityWait::new().arm().is_none());

    let n1 = VersionedNotify::new();
    let n2 = VersionedNotify::new();
    let mut lazy = LazyCarrierCapacityWait::new();
    lazy.push_unique(n1.clone());
    lazy.push_unique(n1.clone());
    lazy.push_unique(n2.clone());
    // Edge occurring between snapshot and arm must resolve immediately.
    n1.notify_waiters();
    let mut armed = lazy.arm().expect("non-empty lazy capacity wait");
    assert!(armed.as_mut().now_or_never().is_some());

    // Edge occurring after arm must wake the armed future.
    let mut lazy2 = LazyCarrierCapacityWait::new();
    lazy2.push_unique(n1.clone());
    lazy2.push_unique(n2.clone());
    let mut armed2 = lazy2.arm().expect("armed capacity wait");
    assert!(armed2.as_mut().now_or_never().is_none());
    n2.notify_waiters();
    assert!(armed2.as_mut().now_or_never().is_some());
}

#[tokio::test]
async fn server_stream_recv_skips_redundant_applied_ack_and_max_data_but_keeps_gaps() {
    use super::{ReliablePathStreamInput, ResponseStreamBinding, ServerReliableStreamEvent};

    let stream_id = StreamId(11);
    let (commands, _rx) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        crate::protocol::SessionId(9101),
        UnderlayProtocol::Tcp,
        PathId(0),
        commands,
        TrafficClass::Throughput,
    );
    let (tx, rx) = mpsc::channel(16);
    let mut stream = ReliablePathStream {
        stream_id,
        max_offset: 65_536,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: 16_384,
        output: ReliablePathStreamOutput::Switchable(binding),
        frames: ReliablePathStreamInput::Server {
            events: rx,
            pending: std::collections::VecDeque::new(),
            applied_max_data: 0,
            applied_cumulative_ack: 0,
        },
    };
    stream.observe_applied_max_data(4096);
    stream.observe_applied_cumulative_ack(2048);

    // Redundant MAX_DATA and cumulative ACK at or below applied frontier are skipped.
    tx.send(ServerReliableStreamEvent::Frame(Frame::StreamMaxData {
        stream_id,
        max_offset: 4096,
    }))
    .await
    .unwrap();
    tx.send(ServerReliableStreamEvent::Frame(Frame::StreamAck {
        stream_id,
        scope_start: Some(0),
        ranges: vec![OffsetRange {
            start: 0,
            end: 2048,
        }],
    }))
    .await
    .unwrap();
    // Non-redundant gap ACK and higher MAX_DATA MUST be delivered in order.
    let gap_ack = Frame::StreamAck {
        stream_id,
        scope_start: Some(0),
        ranges: vec![
            OffsetRange {
                start: 0,
                end: 1024,
            },
            OffsetRange {
                start: 2048,
                end: 3072,
            },
        ],
    };
    tx.send(ServerReliableStreamEvent::Frame(gap_ack.clone()))
        .await
        .unwrap();
    let higher_max = Frame::StreamMaxData {
        stream_id,
        max_offset: 8192,
    };
    tx.send(ServerReliableStreamEvent::Frame(higher_max.clone()))
        .await
        .unwrap();

    // Non-redundant gap ACK and higher MAX_DATA MUST be delivered in order
    // (ServerFeedbackBatch splits scoped gap ACKs into positive + scoped frames).
    let expected_positive = Frame::StreamAck {
        stream_id,
        scope_start: None,
        ranges: vec![
            OffsetRange {
                start: 0,
                end: 1024,
            },
            OffsetRange {
                start: 2048,
                end: 3072,
            },
        ],
    };
    assert_eq!(stream.recv_frame().await.unwrap(), expected_positive);
    assert_eq!(stream.recv_frame().await.unwrap(), gap_ack);
    assert_eq!(stream.recv_frame().await.unwrap(), higher_max);
}
