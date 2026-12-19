use super::super::ResponseStreamBinding;
use super::super::ack_clock::{
    ResponseAckClockRateEvidence, apply_response_ack_clock_release_samples,
};
use super::super::attachment::{
    ResponseProductRateEpoch, ResponseStreamOutputEntry, ResponseStreamOutputs,
};
use super::super::evidence::{
    ServerPathMetricsEntry, ServerPathMetricsSource, server_output_has_bulk_rate_evidence,
    server_output_has_bulk_rate_evidence_at, server_output_product_rate_epoch_has_bulk_evidence_at,
};
use super::super::next_server_carrier_path_instance_id;
use super::super::test_support::{
    native_response_binding_fixture, qualify_product_assignment, stream_data_frame,
    stream_data_frame_at, with_output_entry_for_key_mut,
};
use super::{
    confidence_sample_denominator, server_bulk_output_snapshot, server_bulk_output_snapshot_at,
    server_output_confidence, server_output_confidence_at,
};
use crate::model::capacity::{
    PATH_OPEN_SCORE_BYTES, RELIABLE_INITIAL_WINDOW_PACKETS,
    reliable_bulk_carrier_feed_quantum_bytes, reliable_bulk_product_windows,
    reliable_bulk_unproven_exploration_limit_bytes, reliable_path_startup_sample_limit_bytes,
    reliable_product_feedback_window_bytes,
};
use crate::model::carrier_rate_authority::CarrierRateAuthorityScope;
use crate::model::path::{CarrierPathInstanceId, CarrierPathKey, PathPolicy};
use crate::model::requalification::StreamPathQualification;
use crate::model::service_rate::{ServiceRateBasis, ServiceRateValue};
use crate::mux::MuxLimits;
use crate::protocol::{
    ConfiguredMemberSlot, PathId, PathMetricDirection, PathMetrics, PathUsage, SessionId,
    UnderlayProtocol,
};
use crate::runtime::path::authority::NativeCarrierRateAuthorityHandle;
use crate::runtime::path::commands::{
    ReliablePathCommandSender, reliable_path_command_channels, reliable_path_command_pending_bytes,
    try_recv_reliable_path_command,
};
use crate::runtime::path::{
    CarrierDeliveryRateSample, CarrierNativeWindowSample, PathProofObservation,
};
use crate::scheduler::{PathRateScope, TrafficClass};
use crate::transport::RateHint;
use std::time::{Duration, Instant};

fn output_entry(
    key: CarrierPathKey,
    commands: ReliablePathCommandSender,
) -> ResponseStreamOutputEntry {
    let load_registration = commands.register_inactive_flow(TrafficClass::Throughput);
    ResponseStreamOutputEntry {
        key,
        path_instance_id: next_server_carrier_path_instance_id(),
        configured_slot: ConfiguredMemberSlot(key.path_id.0),
        local_policy: PathPolicy::default(),
        startup_rate_prior: RateHint::Unknown,
        incarnation: 1,
        commands,
        load_registration,
        original_data_in_flight_bytes: 0,
        qualification: StreamPathQualification::Qualified,
        product_qualification: Default::default(),
        bytes_in_flight: 0,
        product_rate_epoch: None,
        tcp_product_rate_evidence: None,
        srtt_ms: None,
        delivery_samples: 0,
        original_data_acked_bytes: 0,
        published_max_data_offset: 0,
        ack_publication: Default::default(),
        pending_feedback_receipt: None,
        local_path_metrics: None,
        peer_path_metrics: None,
        local_structural_srtt_us: None,
        peer_structural_srtt_us: None,
        native_scheduling_shape: None,
        peer_usage: None,
        peer_usage_sequence: None,
        path_proof: None,
    }
}

fn install_product_rate(entry: &mut ResponseStreamOutputEntry, rate_bps: f64) {
    let sample_floor = reliable_path_startup_sample_limit_bytes(MuxLimits::default());
    entry.product_rate_epoch = ResponseProductRateEpoch::new(
        rate_bps,
        1,
        sample_floor,
        Instant::now(),
        Duration::from_secs(60),
    );
    entry.original_data_acked_bytes = sample_floor;
}

fn install_raw_product_point_rate(entry: &mut ResponseStreamOutputEntry, rate_bps: f64) {
    entry.product_rate_epoch = ResponseProductRateEpoch::new(
        rate_bps,
        1,
        reliable_path_startup_sample_limit_bytes(MuxLimits::default()),
        Instant::now(),
        Duration::from_secs(60),
    );
}

fn portable_startup_rate_bps() -> f64 {
    crate::runtime::path::model::startup_rate_prediction_bps(RateHint::Unknown)
}

#[test]
fn t02b_response_tcp_qualified_product_promotes_scalar_without_rewriting_typed_rate() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(61),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = RateHint::BitsPerSecond(25_000_000);
    install_product_rate(&mut entry, 900_000_000.0);
    entry.local_path_metrics = Some(path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        40_000,
        117_000_000,
        130_000_000,
    ));

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    let service_rate = snapshot
        .scheduling_service_rate()
        .expect("an exact response action must carry its scoped service rate");

    assert_eq!(
        service_rate.scope().carrier_instance_id(),
        entry.path_instance_id,
    );
    assert_eq!(
        service_rate.scope().direction(),
        PathMetricDirection::ServerToClient,
    );
    assert_eq!(service_rate.basis(), ServiceRateBasis::ConfiguredStartup);
    assert_eq!(service_rate.finite_rate_bps(), Some(25_000_000));
    assert_eq!(
        snapshot.delivery_rate_bps, 900_000_000.0,
        "qualified Product goodput remains the legacy scalar completion lower bound",
    );
    assert_eq!(snapshot.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(snapshot.product_progress_rate_bps, Some(900_000_000.0));
    assert_eq!(snapshot.carrier_delivery_rate_bps, Some(117_000_000.0));
}

#[test]
fn response_product_assignment_qualification_does_not_require_a_rate_epoch() {
    let mux_limits = MuxLimits::default();
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(16),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        SessionId(41),
        key.underlay,
        key.path_id,
        commands,
        TrafficClass::Throughput,
        mux_limits,
    );
    {
        let mut outputs = binding.outputs.lock().expect("response outputs");
        let entry = outputs.entries.first_mut().expect("initial output");
        entry.original_data_acked_bytes = reliable_path_startup_sample_limit_bytes(mux_limits);
        entry.product_rate_epoch = None;
    }

    assert!(
        !binding
            .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
            .into_iter()
            .next()
            .expect("live response target")
            .observation
            .product_assignment_qualified,
        "uncapped ACK diagnostics cannot substitute for exact tagged qualification",
    );
    {
        let mut outputs = binding.outputs.lock().expect("response outputs");
        qualify_product_assignment(
            outputs.entries.first_mut().expect("initial output"),
            mux_limits,
        );
    }

    let target = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target");
    assert!(
        target.observation.product_assignment_qualified,
        "exact Product-volume qualification must not depend on numeric rate validity",
    );
    assert_eq!(
        target.observation.snapshot.delivery_rate_bps,
        portable_startup_rate_bps(),
    );
    assert_eq!(target.observation.snapshot.product_progress_rate_bps, None);
}

#[test]
fn product_epoch_scalar_and_bulk_eligibility_share_the_exact_deadline() {
    let mux_limits = MuxLimits::default();
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(17),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let observed_at = Instant::now() - Duration::from_millis(20);
    let expires_at = observed_at + Duration::from_millis(100);
    entry.product_rate_epoch = Some(ResponseProductRateEpoch {
        rate_bps: 90_000_000.0,
        sample_count: 1,
        sample_bytes: reliable_path_startup_sample_limit_bytes(mux_limits),
        observed_at,
        expires_at,
    });
    entry.original_data_acked_bytes = reliable_path_startup_sample_limit_bytes(mux_limits);

    let fresh_at = expires_at - Duration::from_nanos(1);
    let fresh =
        server_bulk_output_snapshot_at(&entry, 0, TrafficClass::Throughput, mux_limits, fresh_at);
    assert_eq!(fresh.delivery_rate_bps, 90_000_000.0);
    assert_eq!(fresh.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(fresh.product_progress_rate_bps, Some(90_000_000.0));
    assert!(server_output_has_bulk_rate_evidence_at(
        &entry, mux_limits, fresh_at,
    ));
    let product_limit = reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;
    assert_eq!(
        crate::model::admission::bulk_original_data_assignment_authority(
            fresh,
            PATH_OPEN_SCORE_BYTES,
            mux_limits,
            crate::model::admission::BulkCandidatePosition::AdditionalPath,
            server_output_product_rate_epoch_has_bulk_evidence_at(&entry, mux_limits, fresh_at),
        )
        .assignment_limit_bytes,
        product_limit,
        "the exact Product startup floor, not generic confidence, qualifies P",
    );

    let expired =
        server_bulk_output_snapshot_at(&entry, 0, TrafficClass::Throughput, mux_limits, expires_at);
    assert_eq!(expired.delivery_rate_bps, portable_startup_rate_bps());
    assert_eq!(expired.product_progress_rate_bps, None);
    assert!(!server_output_has_bulk_rate_evidence_at(
        &entry, mux_limits, expires_at,
    ));
    assert!(!server_output_product_rate_epoch_has_bulk_evidence_at(
        &entry, mux_limits, expires_at,
    ));
}

#[test]
fn fresh_product_point_rate_requires_epoch_and_lifetime_floors_for_completion_authority() {
    let mux_limits = MuxLimits::default();
    let sample_floor = reliable_path_startup_sample_limit_bytes(mux_limits);
    let fallback_rate = portable_startup_rate_bps();
    let raw_rate = 900_000_000.0;

    for (ordinal, underlay) in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp]
        .into_iter()
        .enumerate()
    {
        let key = CarrierPathKey {
            underlay,
            path_id: PathId(40 + ordinal as u16),
        };
        let (commands, _receivers) = reliable_path_command_channels(8);
        let mut entry = output_entry(key, commands);
        let observed_at = Instant::now();
        let expires_at = observed_at + Duration::from_secs(1);

        entry.product_rate_epoch = Some(ResponseProductRateEpoch {
            rate_bps: raw_rate,
            sample_count: 1,
            sample_bytes: sample_floor - 1,
            observed_at,
            expires_at,
        });
        entry.original_data_acked_bytes = sample_floor;
        let partial_epoch = server_bulk_output_snapshot_at(
            &entry,
            0,
            TrafficClass::Throughput,
            mux_limits,
            observed_at,
        );
        assert_eq!(
            partial_epoch.delivery_rate_bps, fallback_rate,
            "{underlay:?}"
        );
        assert_eq!(partial_epoch.rate_scope, PathRateScope::PathCapacity);
        assert_eq!(partial_epoch.product_progress_rate_bps, None);
        assert!(!partial_epoch.has_durable_product_progress);

        entry.product_rate_epoch = Some(ResponseProductRateEpoch {
            rate_bps: raw_rate,
            sample_count: 1,
            sample_bytes: sample_floor,
            observed_at,
            expires_at,
        });
        entry.original_data_acked_bytes = sample_floor - 1;
        let partial_lifetime = server_bulk_output_snapshot_at(
            &entry,
            0,
            TrafficClass::Throughput,
            mux_limits,
            observed_at,
        );
        assert_eq!(
            partial_lifetime.delivery_rate_bps, fallback_rate,
            "{underlay:?}"
        );
        assert_eq!(partial_lifetime.rate_scope, PathRateScope::PathCapacity);
        assert_eq!(partial_lifetime.product_progress_rate_bps, None);
        assert!(!partial_lifetime.has_durable_product_progress);

        entry.original_data_acked_bytes = sample_floor;
        qualify_product_assignment(&mut entry, mux_limits);
        let qualified = server_bulk_output_snapshot_at(
            &entry,
            0,
            TrafficClass::Throughput,
            mux_limits,
            observed_at,
        );
        assert_eq!(qualified.delivery_rate_bps, raw_rate, "{underlay:?}");
        assert_eq!(qualified.rate_scope, PathRateScope::PerFlowGoodput);
        assert_eq!(qualified.product_progress_rate_bps, Some(raw_rate));
        assert!(qualified.has_durable_product_progress);

        let low_product_rate = fallback_rate / 2.0;
        entry.product_rate_epoch = Some(ResponseProductRateEpoch {
            rate_bps: low_product_rate,
            sample_count: 1,
            sample_bytes: sample_floor,
            observed_at,
            expires_at,
        });
        let lower_bound = server_bulk_output_snapshot_at(
            &entry,
            0,
            TrafficClass::Throughput,
            mux_limits,
            observed_at,
        );
        assert_eq!(
            lower_bound.delivery_rate_bps, fallback_rate,
            "{underlay:?}: a Product lower bound cannot downshift the configured baseline",
        );
        assert_eq!(lower_bound.rate_scope, PathRateScope::PathCapacity);
        assert_eq!(
            lower_bound.product_progress_rate_bps,
            Some(low_product_rate)
        );
        assert!(lower_bound.has_durable_product_progress);
    }
}

fn path_metrics(
    key: CarrierPathKey,
    source: ServerPathMetricsSource,
    srtt_us: u32,
    delivery_rate_bps: u64,
    pacing_rate_bps: u64,
) -> ServerPathMetricsEntry {
    let recorded_at = Instant::now();
    let metrics = PathMetrics {
        path_id: key.path_id,
        underlay: key.underlay,
        direction: PathMetricDirection::ServerToClient,
        metric_epoch: 1,
        metric_age_us: 0,
        rate_valid_for_us: 1_000_000,
        rate_observed: true,
        srtt_us,
        rttvar_us: srtt_us / 4,
        jitter_us: srtt_us / 10,
        delivery_rate_bps,
        pacing_rate_bps,
        pacing_rate_observed: true,
        loss_ppm: 0,
        ecn_ppm: 0,
        loss_observed: false,
        ecn_observed: false,
        bytes_in_flight_observed: true,
        queue_observed: true,
        bytes_in_flight: PATH_OPEN_SCORE_BYTES as u64,
        queue_bytes: 0,
        inflight_limit_bytes: (PATH_OPEN_SCORE_BYTES * 4) as u64,
        inflight_hi_bytes: (PATH_OPEN_SCORE_BYTES * 4) as u64,
        confidence_ppm: 1_000_000,
        app_limited: false,
        has_ack_derived_data_sample: true,
        data_sample_count: RELIABLE_INITIAL_WINDOW_PACKETS as u32,
        data_sample_bytes: (PATH_OPEN_SCORE_BYTES * 4) as u64,
        approximate_metrics: 0,
    };
    let mut entry = ServerPathMetricsEntry {
        metrics,
        source,
        native_drain_observed: false,
        carrier_native_window_sample: None,
        carrier_delivery_rate_sample: None,
        recorded_at,
    };
    refresh_native_window_sample(&mut entry);
    entry
}

fn refresh_native_window_sample(entry: &mut ServerPathMetricsEntry) {
    entry.carrier_native_window_sample = (entry.source == ServerPathMetricsSource::LocalSender)
        .then(|| CarrierNativeWindowSample::from_path_metrics_at(entry.metrics, entry.recorded_at))
        .flatten();
}

#[test]
fn configured_tcp_startup_prior_survives_response_projection_without_becoming_evidence() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(61),
    };
    let path = "tcp://127.0.0.1:14661?initial-rate-mbps=500"
        .parse::<crate::transport::PathSpec>()
        .expect("TCP path with explicit startup prior");
    let startup_metrics = crate::runtime::path::model::path_startup_metrics(
        &path,
        key.path_id,
        PathMetricDirection::ServerToClient,
    );
    assert_eq!(
        startup_metrics.delivery_rate_bps,
        crate::model::service_rate::portable_startup_rate()
            .expect("portable PATH_METRICS placeholder")
            .get(),
        "endpoint-local configured startup policy must not be serialized to the peer",
    );
    assert!(!startup_metrics.rate_observed);
    assert_eq!(startup_metrics.rate_valid_for_us, 0);
    assert!(!startup_metrics.has_ack_derived_data_sample);

    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = path.metadata.initial_rate;
    entry.local_path_metrics = Some(ServerPathMetricsEntry {
        metrics: startup_metrics,
        source: ServerPathMetricsSource::LocalSender,
        native_drain_observed: false,
        carrier_native_window_sample: None,
        carrier_delivery_rate_sample: None,
        recorded_at: Instant::now(),
    });

    assert!(!server_output_has_bulk_rate_evidence(
        &entry,
        MuxLimits::default(),
    ));
    assert!(!entry.product_qualification.qualified());
    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
    assert_eq!(snapshot.product_progress_rate_bps, None);
    assert!(!snapshot.has_durable_product_progress);
    assert_eq!(snapshot.confidence, 0.0);
    assert_eq!(snapshot.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(snapshot.delivery_rate_bps, 500_000_000.0);
}

#[test]
fn tcp_kernel_and_peer_rates_remain_diagnostics_outside_receipt_authority() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(62),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = RateHint::BitsPerSecond(500_000_000);

    for rate_bps in [5_000_000, 900_000_000] {
        entry.local_path_metrics = Some(path_metrics(
            key,
            ServerPathMetricsSource::LocalSender,
            80_000,
            rate_bps,
            rate_bps.saturating_add(1_000_000),
        ));
        entry.peer_path_metrics = None;
        let local =
            server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
        assert_eq!(local.delivery_rate_bps, 500_000_000.0);
        assert_eq!(local.carrier_delivery_rate_bps, Some(rate_bps as f64));
        assert_eq!(local.rate_scope, PathRateScope::PathCapacity);
        assert!(!server_output_has_bulk_rate_evidence(
            &entry,
            MuxLimits::default(),
        ));

        entry.local_path_metrics = None;
        entry.peer_path_metrics = Some(path_metrics(
            key,
            ServerPathMetricsSource::PeerHint,
            80_000,
            rate_bps,
            rate_bps.saturating_add(1_000_000),
        ));
        let peer =
            server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
        assert_eq!(peer.delivery_rate_bps, 500_000_000.0);
        assert_eq!(peer.carrier_delivery_rate_bps, None);
        assert_eq!(peer.rate_scope, PathRateScope::PathCapacity);
        assert!(!server_output_has_bulk_rate_evidence(
            &entry,
            MuxLimits::default(),
        ));
    }
}

#[test]
fn snapshot_projects_exact_command_product_queue_and_data_flight_bytes() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(42),
        key.underlay,
        key.path_id,
        commands.clone(),
        TrafficClass::Throughput,
    );
    let frame = stream_data_frame_at(0, 4_096);
    binding.record_original_flight(key, &frame);
    commands
        .try_enqueue_stream_ordered_frame(frame, TrafficClass::Throughput)
        .expect("test carrier queue accepts data");
    binding.set_sender_queue_bytes(2_048);

    let target = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target");
    assert_eq!(target.observation.original_data_in_flight_bytes, 4_096);
    assert_eq!(target.observation.snapshot.queue_bytes, 4_096);
    assert_eq!(target.observation.snapshot.data_level_queue_bytes, 2_048);
    assert_eq!(
        target.observation.snapshot.data_level_bytes_in_flight,
        4_096
    );

    let command = try_recv_reliable_path_command(&mut receivers).expect("dequeue carrier frame");
    let target = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target");
    assert_eq!(target.observation.snapshot.queue_bytes, 4_096);

    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    let target = binding
        .sender_path_targets(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .into_iter()
        .next()
        .expect("live response target");
    assert_eq!(target.observation.snapshot.queue_bytes, 0);
}

#[test]
fn reinjection_flight_cannot_mint_new_original_data_credit() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(0),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mux_limits = MuxLimits::default();
    let original_flight = reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;
    let reinjection_flight = 64 * 1024_u64;
    let native_window = 1024 * 1024_u64;
    entry.original_data_in_flight_bytes = original_flight;
    entry.bytes_in_flight = original_flight + reinjection_flight;
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        100_000,
        500_000_000,
        500_000_000,
    );
    metrics.metrics.inflight_limit_bytes = native_window;
    metrics.metrics.inflight_hi_bytes = native_window;
    refresh_native_window_sample(&mut metrics);
    entry.local_path_metrics = Some(metrics);

    let snapshot = server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, mux_limits);
    let product_window = reliable_product_feedback_window_bytes(
        Some(snapshot),
        TrafficClass::Throughput,
        mux_limits,
    ) as u64;

    assert_eq!(
        snapshot.data_level_bytes_in_flight, original_flight,
        "the Product debt view contains unique OriginalData only",
    );
    assert_eq!(
        snapshot.data_level_limit_bytes, product_window,
        "the snapshot publishes configured Product authority rather than converting retained repair debt into new authority",
    );
    assert!(
        entry.original_data_in_flight_bytes >= snapshot.data_level_limit_bytes,
        "existing OriginalData debt must block fresh placement until Data ACKs lower it below the current forward ceiling",
    );
}

#[test]
fn newer_switchable_product_rate_changes_scalar_ranking_without_rewriting_authorities() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(29),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mux_limits = MuxLimits {
        max_repair_bytes: 32 * 1024 * 1024,
        max_reorder_bytes: 32 * 1024 * 1024,
        max_stream_window_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let observed_at = Instant::now() - Duration::from_millis(20);
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        100_000,
        80_000_000,
        80_000_000,
    );
    metrics.recorded_at = observed_at;
    metrics.metrics.inflight_limit_bytes = 1024 * 1024;
    metrics.metrics.inflight_hi_bytes = 1024 * 1024;
    refresh_native_window_sample(&mut metrics);
    entry.local_path_metrics = Some(metrics);
    entry.original_data_acked_bytes = reliable_path_startup_sample_limit_bytes(mux_limits);
    entry.product_rate_epoch = Some(ResponseProductRateEpoch {
        rate_bps: 500_000_000.0,
        sample_count: 1,
        sample_bytes: entry.original_data_acked_bytes,
        observed_at: observed_at + Duration::from_millis(10),
        expires_at: observed_at + Duration::from_secs(1),
    });

    let snapshot = server_bulk_output_snapshot_at(
        &entry,
        0,
        TrafficClass::Throughput,
        mux_limits,
        observed_at + Duration::from_millis(20),
    );
    let expected = reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;

    assert_eq!(snapshot.carrier_inflight_limit_bytes, 1024 * 1024);
    assert_eq!(snapshot.delivery_rate_bps, 500_000_000.0);
    assert_eq!(snapshot.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(snapshot.product_progress_rate_bps, Some(500_000_000.0));
    let service_rate = snapshot
        .scheduling_service_rate()
        .expect("portable startup sidecar");
    assert_eq!(service_rate.basis(), ServiceRateBasis::PortableStartup);
    assert_eq!(
        service_rate.finite_rate_bps(),
        Some(
            crate::model::service_rate::portable_startup_rate()
                .expect("typed portable startup rate")
                .get(),
        ),
    );
    assert_eq!(
        snapshot.data_level_limit_bytes, expected,
        "newer exact Product completion changes scalar ranking but not configured P",
    );
    let outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries: vec![entry],
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };
    assert_eq!(
        outputs
            .source_admission(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES, mux_limits)
            .window_bytes as u64,
        expected,
        "switchable response source staging uses the same configured Product authority",
    );
}

#[test]
fn expired_switchable_native_shape_cannot_block_no_c_product_portability() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(36),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mux_limits = MuxLimits::default();
    let observed_at = Instant::now();
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        100_000,
        20_000_000,
        20_000_000,
    );
    metrics.recorded_at = observed_at;
    metrics.metrics.rate_valid_for_us = 10_000;
    metrics.metrics.inflight_limit_bytes = 1024 * 1024;
    metrics.metrics.inflight_hi_bytes = 1024 * 1024;
    metrics.carrier_native_window_sample = Some(CarrierNativeWindowSample {
        inflight_limit_bytes: 1024 * 1024,
        observed_at,
        expires_at: observed_at + Duration::from_millis(10),
    });
    entry.local_path_metrics = Some(metrics);
    entry.original_data_acked_bytes = reliable_path_startup_sample_limit_bytes(mux_limits);
    entry.product_rate_epoch = Some(ResponseProductRateEpoch {
        rate_bps: 1_000_000.0,
        sample_count: 1,
        sample_bytes: entry.original_data_acked_bytes,
        observed_at: observed_at + Duration::from_millis(15),
        expires_at: observed_at + Duration::from_secs(1),
    });

    let snapshot = server_bulk_output_snapshot_at(
        &entry,
        0,
        TrafficClass::Throughput,
        mux_limits,
        observed_at + Duration::from_millis(20),
    );

    assert_eq!(snapshot.carrier_inflight_limit_bytes, 0);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
    assert_eq!(
        snapshot.data_level_limit_bytes, mux_limits.max_path_flight_bytes as u64,
        "durable exact Product progress without fresh C restores the configured writer-bounded Product cap instead of self-clocking through stale native geometry",
    );
    assert_eq!(
        entry
            .local_path_metrics
            .expect("stale metrics remain diagnostic")
            .metrics
            .inflight_limit_bytes,
        1024 * 1024,
    );
}

#[test]
fn snapshot_projects_only_flows_sharing_the_ordered_writer_queue() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (shared_commands, _shared_receivers) = reliable_path_command_channels(8);
    let bulk = ResponseStreamBinding::new(
        SessionId(1),
        key.underlay,
        key.path_id,
        shared_commands.clone(),
        TrafficClass::Throughput,
    );
    let latency = ResponseStreamBinding::new(
        SessionId(2),
        key.underlay,
        key.path_id,
        shared_commands,
        TrafficClass::Latency,
    );

    let idle_shared = bulk
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("shared TCP writer snapshot");
    assert_eq!(idle_shared.active_flows, 1);
    assert_eq!(idle_shared.active_latency_sensitive_flows, 0);

    latency.record_original_flight(key, &stream_data_frame_at(0, 4_096));
    let shared = bulk
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("shared TCP writer snapshot with latency demand");
    assert_eq!(shared.active_flows, 2);
    assert_eq!(shared.active_latency_sensitive_flows, 1);

    let (independent_commands, _independent_receivers) = reliable_path_command_channels(8);
    let independent_latency = ResponseStreamBinding::new(
        SessionId(3),
        UnderlayProtocol::Udp,
        PathId(1),
        independent_commands,
        TrafficClass::Latency,
    );
    let still_shared = bulk
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("TCP writer snapshot after independent QUIC stream");
    assert_eq!(still_shared.active_flows, 2);
    assert_eq!(still_shared.active_latency_sensitive_flows, 1);

    drop(independent_latency);
    drop(latency);
    let bulk_only = bulk
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("bulk-only TCP writer snapshot");
    assert_eq!(bulk_only.active_flows, 1);
    assert_eq!(bulk_only.active_latency_sensitive_flows, 0);
}

#[test]
fn idle_response_attachments_do_not_divide_current_bulk_capacity() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (shared_commands, _shared_receivers) = reliable_path_command_channels(128);
    let current = ResponseStreamBinding::new(
        SessionId(101),
        key.underlay,
        key.path_id,
        shared_commands.clone(),
        TrafficClass::Throughput,
    );
    let baseline = current
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("current TCP writer snapshot before idle attachments");
    let mut idle = Vec::new();
    for session_id in 1..=100 {
        idle.push(ResponseStreamBinding::new(
            SessionId(session_id),
            key.underlay,
            key.path_id,
            shared_commands.clone(),
            TrafficClass::Throughput,
        ));
    }

    let snapshot = current
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("current TCP writer snapshot");
    assert_eq!(
        snapshot.active_flows, 1,
        "the evaluated flow counts once, but idle attachments are not bulk demand"
    );
    assert_eq!(snapshot.active_latency_sensitive_flows, 0);
    assert_eq!(
        crate::scheduler::score_path(baseline, TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES,)
            .expect("baseline path score")
            .eta_ms,
        crate::scheduler::score_path(snapshot, TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES,)
            .expect("path score with idle attachments")
            .eta_ms,
        "idle attachment count alone cannot change multipath ranking"
    );
    assert_eq!(shared_commands.active_flow_counts(), (0, 0));
    drop(idle);
}

#[test]
fn original_flight_demand_divides_capacity_until_its_unique_ack() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (shared_commands, _shared_receivers) = reliable_path_command_channels(8);
    let first = ResponseStreamBinding::new(
        SessionId(1),
        key.underlay,
        key.path_id,
        shared_commands.clone(),
        TrafficClass::Throughput,
    );
    let second = ResponseStreamBinding::new(
        SessionId(2),
        key.underlay,
        key.path_id,
        shared_commands.clone(),
        TrafficClass::Throughput,
    );
    assert_eq!(shared_commands.active_flow_counts(), (0, 0));

    first.record_original_flight(key, &stream_data_frame_at(0, 8_192));
    first.record_reinjected_flight(key, &stream_data_frame_at(0, 8_192));
    second.record_original_flight(key, &stream_data_frame_at(0, 4_096));
    assert_eq!(
        shared_commands.active_flow_counts(),
        (2, 0),
        "only two unique-original owners publish bulk demand; the repair copy does not"
    );
    let shared = first
        .send_path_snapshot(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES)
        .expect("two-flow TCP writer snapshot");
    assert_eq!(shared.active_flows, 2);

    first.release_normalized_acked_ranges(&[crate::protocol::OffsetRange {
        start: 0,
        end: 4_096,
    }]);
    assert_eq!(
        shared_commands.active_flow_counts(),
        (2, 0),
        "a partial ACK retains demand while unique OriginalData remains in flight"
    );
    first.release_normalized_acked_ranges(&[crate::protocol::OffsetRange {
        start: 4_096,
        end: 8_192,
    }]);
    assert_eq!(
        shared_commands.active_flow_counts(),
        (1, 0),
        "the final unique OriginalData ACK withdraws only that flow's demand"
    );
    second.release_normalized_acked_ranges(&[crate::protocol::OffsetRange {
        start: 0,
        end: 4_096,
    }]);
    assert_eq!(shared_commands.active_flow_counts(), (0, 0));

    drop(first);
    drop(second);
    assert_eq!(
        shared_commands.active_flow_counts(),
        (0, 0),
        "dropping inactive registrations cannot underflow the queue count"
    );
}

#[test]
fn tcp_response_uses_startup_plus_product_while_kernel_rate_stays_diagnostic() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = RateHint::BitsPerSecond(500_000_000);
    install_raw_product_point_rate(&mut entry, 80_000_000.0);
    let mut local_metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        12_000,
        6_000_000,
        7_000_000,
    );
    local_metrics.metrics.app_limited = true;
    local_metrics.metrics.has_ack_derived_data_sample = false;
    local_metrics.metrics.data_sample_count = 0;
    local_metrics.metrics.data_sample_bytes = 0;
    local_metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: 100_000_000,
        pacing_rate_bps: Some(600_000_000),
        sample_count: 8,
        sample_bytes: 512 * 1024,
        delivery_window_covered: true,
        observed_at: Instant::now(),
        expires_at: Instant::now() + Duration::from_secs(1),
    });
    entry.local_path_metrics = Some(local_metrics);

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(snapshot.delivery_rate_bps, 500_000_000.0);
    assert_eq!(snapshot.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(snapshot.carrier_delivery_rate_bps, Some(100_000_000.0));
    let service_rate = snapshot
        .scheduling_service_rate()
        .expect("configured TCP startup sidecar");
    assert_eq!(service_rate.basis(), ServiceRateBasis::ConfiguredStartup);
    assert_eq!(service_rate.finite_rate_bps(), Some(500_000_000));
    assert!(!snapshot.has_durable_product_progress);
    assert_eq!(snapshot.pacing_rate_bps, 600_000_000.0);
    assert!(
        snapshot.app_limited,
        "retained qualified delivery evidence must not overwrite current carrier state",
    );
    assert_eq!(snapshot.bytes_in_flight, PATH_OPEN_SCORE_BYTES as u64);

    install_product_rate(&mut entry, 80_000_000.0);
    let lower_product =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(lower_product.delivery_rate_bps, 500_000_000.0);
    assert_eq!(lower_product.product_progress_rate_bps, Some(80_000_000.0));
    assert_eq!(lower_product.rate_scope, PathRateScope::PathCapacity);

    install_product_rate(&mut entry, 800_000_000.0);
    let higher_product =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(higher_product.delivery_rate_bps, 800_000_000.0);
    assert_eq!(
        higher_product.product_progress_rate_bps,
        Some(800_000_000.0),
    );
    assert_eq!(higher_product.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(higher_product.scheduling_service_rate(), Some(service_rate));
}

#[test]
fn expired_product_rate_retains_durable_product_progress() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(52),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mux_limits = MuxLimits::default();
    let sample_floor = reliable_path_startup_sample_limit_bytes(mux_limits);
    let observed_at = Instant::now();
    let expires_at = observed_at + Duration::from_secs(1);
    entry.product_rate_epoch = Some(ResponseProductRateEpoch {
        rate_bps: 10_000_000.0,
        sample_count: 1,
        sample_bytes: sample_floor,
        observed_at,
        expires_at,
    });
    qualify_product_assignment(&mut entry, mux_limits);

    let expired =
        server_bulk_output_snapshot_at(&entry, 0, TrafficClass::Throughput, mux_limits, expires_at);
    assert_eq!(expired.product_progress_rate_bps, None);
    assert!(
        expired.has_durable_product_progress,
        "numeric freshness expiry cannot erase exact historical Product progress",
    );
}

#[test]
fn native_response_snapshot_preserves_product_qualification_without_borrowing_its_rate() {
    let fixture = native_response_binding_fixture(8, Some(200_000_000));
    let snapshot = || {
        fixture
            .binding
            .sender_path_targets(TrafficClass::Throughput, 65_536)
            .into_iter()
            .find(|target| target.observation.key == fixture.key)
            .expect("live native output")
            .observation
    };
    let unqualified = snapshot();
    assert!(!unqualified.product_assignment_qualified);
    assert!(!unqualified.snapshot.has_durable_product_progress);
    with_output_entry_for_key_mut(&fixture.binding, fixture.key, |entry| {
        qualify_product_assignment(entry, MuxLimits::default());
        install_product_rate(entry, 900_000_000.0);
    });
    let qualified = snapshot();
    assert!(qualified.product_assignment_qualified);
    assert!(
        qualified.snapshot.has_durable_product_progress,
        "native rate projection must not demote a Product-qualified additional output to startup",
    );
    assert_eq!(qualified.snapshot.delivery_rate_bps, 200_000_000.0);
    assert_eq!(qualified.snapshot.product_progress_rate_bps, None);
    assert_eq!(
        qualified.snapshot.scheduling_service_rate(),
        unqualified.snapshot.scheduling_service_rate(),
    );
    with_output_entry_for_key_mut(&fixture.binding, fixture.key, |entry| {
        entry.product_rate_epoch = None;
    });
    assert!(
        snapshot().snapshot.has_durable_product_progress,
        "numeric Product evidence expiry is not qualification revocation",
    );
    with_output_entry_for_key_mut(&fixture.binding, fixture.key, |entry| {
        entry.product_qualification.revoke();
    });
    let revoked = snapshot();
    assert!(!revoked.product_assignment_qualified);
    assert!(!revoked.snapshot.has_durable_product_progress);
}

#[test]
fn udp_native_snapshot_fails_closed_without_an_exact_carrier_direction_shape() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(48),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let expected_scope =
        CarrierRateAuthorityScope::new(entry.path_instance_id, PathMetricDirection::ServerToClient);
    let authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        expected_scope,
        25_000_000,
        5,
        73,
        Some(200_000_000),
    )
    .expect("valid output authority");
    entry.commands = entry.commands.clone().with_native_rate_authority(authority);

    let missing =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(missing.state, crate::scheduler::PathState::Failed);
    assert_eq!(missing.carrier_delivery_rate_bps, None);
    assert_eq!(missing.confidence, 0.0);

    let wrong_instance_scope = CarrierRateAuthorityScope::new(
        CarrierPathInstanceId::from_raw(entry.path_instance_id.as_u64() + 1),
        PathMetricDirection::ServerToClient,
    );
    let wrong_instance_authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        wrong_instance_scope,
        25_000_000,
        5,
        73,
        Some(400_000_000),
    )
    .expect("foreign-instance authority fixture");
    entry.native_scheduling_shape = Some(
        wrong_instance_authority
            .refresh_scheduling_shape_for_test(
                wrong_instance_scope,
                5,
                73,
                Some(400_000_000),
                Duration::from_millis(40),
                Duration::from_millis(4),
                4_000_000,
                400_000,
                1_400,
                Some(500_000_000),
                false,
            )
            .expect("foreign-instance shape fixture"),
    );
    let wrong_instance =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(
        wrong_instance.state,
        crate::scheduler::PathState::Failed,
        "a stamped shape from another physical carrier cannot schedule this output",
    );
    assert_eq!(wrong_instance.carrier_delivery_rate_bps, None);

    let wrong_direction_scope =
        CarrierRateAuthorityScope::new(entry.path_instance_id, PathMetricDirection::ClientToServer);
    let wrong_direction_authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        wrong_direction_scope,
        25_000_000,
        5,
        73,
        Some(600_000_000),
    )
    .expect("opposite-direction authority fixture");
    entry.native_scheduling_shape = Some(
        wrong_direction_authority
            .refresh_scheduling_shape_for_test(
                wrong_direction_scope,
                5,
                73,
                Some(600_000_000),
                Duration::from_millis(30),
                Duration::from_millis(3),
                6_000_000,
                600_000,
                1_420,
                Some(700_000_000),
                false,
            )
            .expect("opposite-direction shape fixture"),
    );
    let wrong_direction =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(
        wrong_direction.state,
        crate::scheduler::PathState::Failed,
        "request-direction native evidence cannot schedule a response output",
    );
    assert_eq!(wrong_direction.carrier_delivery_rate_bps, None);
}

#[test]
fn t02_response_quic_exact_native_shape_replaces_startup_but_product_does_not() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(62),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = RateHint::BitsPerSecond(25_000_000);
    install_product_rate(&mut entry, 900_000_000.0);
    let scope =
        CarrierRateAuthorityScope::new(entry.path_instance_id, PathMetricDirection::ServerToClient);
    let authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope,
        25_000_000,
        7,
        79,
        Some(200_000_000),
    )
    .expect("valid response authority");
    entry.commands = entry
        .commands
        .clone()
        .with_native_rate_authority(authority.clone());
    entry.native_scheduling_shape = Some(
        authority
            .refresh_scheduling_shape_for_test(
                scope,
                7,
                79,
                Some(200_000_000),
                Duration::from_millis(80),
                Duration::from_millis(8),
                4_000_000,
                400_000,
                1_400,
                Some(210_000_000),
                false,
            )
            .expect("exact response shape"),
    );

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    let service_rate = snapshot
        .scheduling_service_rate()
        .expect("exact QUIC response service rate");
    assert_eq!(service_rate.scope(), scope);
    assert_eq!(
        service_rate.basis(),
        ServiceRateBasis::QuinnBbr3NativeOperationalV1,
    );
    assert_eq!(service_rate.finite_rate_bps(), Some(200_000_000));
    assert_eq!(snapshot.delivery_rate_bps, 200_000_000.0);
    assert_eq!(snapshot.product_progress_rate_bps, None);
    assert_eq!(snapshot.carrier_delivery_rate_bps, Some(200_000_000.0));
}

#[test]
fn t02_response_quic_unlimited_startup_remains_nonnumeric() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(63),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = RateHint::Unlimited;
    let scope =
        CarrierRateAuthorityScope::new(entry.path_instance_id, PathMetricDirection::ServerToClient);
    let authority = NativeCarrierRateAuthorityHandle::from_startup_hint_for_test(
        scope,
        RateHint::Unlimited,
        11,
        83,
        None,
    )
    .expect("valid Unlimited response authority");
    entry.commands = entry
        .commands
        .clone()
        .with_native_rate_authority(authority.clone());
    entry.native_scheduling_shape = Some(
        authority
            .refresh_scheduling_shape_for_test(
                scope,
                11,
                83,
                None,
                Duration::from_millis(80),
                Duration::from_millis(8),
                4_000_000,
                0,
                1_400,
                None,
                true,
            )
            .expect("exact Unlimited response shape"),
    );

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    let service_rate = snapshot
        .scheduling_service_rate()
        .expect("Unlimited remains a typed response authority");
    assert_eq!(service_rate.scope(), scope);
    assert_eq!(service_rate.basis(), ServiceRateBasis::UnlimitedStartup);
    assert_eq!(service_rate.value(), ServiceRateValue::UnlimitedStartup);
    assert_eq!(service_rate.finite_rate_bps(), None);
    assert_eq!(snapshot.delivery_rate_bps, 1_000_000_000_000.0);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
    assert_eq!(snapshot.state, crate::scheduler::PathState::Active);
}

#[test]
fn t02b_response_tcp_unlimited_restores_only_the_legacy_scalar_sentinel() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(64),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.startup_rate_prior = RateHint::Unlimited;

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    let service_rate = snapshot
        .scheduling_service_rate()
        .expect("Unlimited remains a typed TCP response authority");
    assert_eq!(service_rate.basis(), ServiceRateBasis::UnlimitedStartup);
    assert_eq!(service_rate.value(), ServiceRateValue::UnlimitedStartup);
    assert_eq!(service_rate.finite_rate_bps(), None);
    assert_eq!(snapshot.delivery_rate_bps, 1_000_000_000_000.0);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
}

#[test]
fn expired_tcp_sample_cannot_reenter_rate_pacing_confidence_or_absent_native_debt() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let now = Instant::now();
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        2_000_000,
        900_000_000,
        950_000_000,
    );
    // A later app-limited shape refresh may keep the registry record fresh and
    // retain old numeric fields, but the frozen ACK epoch remains authoritative.
    metrics.metrics.app_limited = true;
    metrics.metrics.bytes_in_flight_observed = false;
    metrics.metrics.queue_observed = false;
    metrics.metrics.bytes_in_flight = 8 * 1024 * 1024;
    metrics.metrics.queue_bytes = 4 * 1024 * 1024;
    metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: 800_000_000,
        pacing_rate_bps: Some(850_000_000),
        sample_count: 8,
        sample_bytes: 512 * 1024,
        delivery_window_covered: true,
        observed_at: now - Duration::from_secs(2),
        expires_at: now - Duration::from_secs(1),
    });
    entry.local_path_metrics = Some(metrics);

    assert!(!server_output_has_bulk_rate_evidence(
        &entry,
        MuxLimits::default()
    ));
    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    let default_rate = portable_startup_rate_bps();
    assert_eq!(snapshot.delivery_rate_bps, default_rate);
    assert_eq!(snapshot.pacing_rate_bps, default_rate);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
    assert_eq!(snapshot.bytes_in_flight, 0);
    assert_eq!(snapshot.queue_bytes, 0);
    assert_eq!(
        snapshot.carrier_inflight_limit_bytes,
        (PATH_OPEN_SCORE_BYTES * 4) as u64,
        "a current independently observed carrier window survives unavailable exact flight"
    );
    assert_eq!(server_output_confidence(&entry), 0.0);
}

#[test]
fn fresh_post_expiry_tcp_epoch_rebuilds_confidence_from_its_own_acks() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let now = Instant::now();
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        20_000,
        900_000_000,
        1_000_000_000,
    );
    metrics.metrics.has_ack_derived_data_sample = false;
    metrics.metrics.confidence_ppm = 1_000_000;
    metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: 40_000_000,
        pacing_rate_bps: Some(50_000_000),
        sample_count: 1,
        sample_bytes: 512 * 1024,
        delivery_window_covered: true,
        observed_at: now,
        expires_at: now + Duration::from_secs(1),
    });
    entry.local_path_metrics = Some(metrics);

    let one_ack_confidence = server_output_confidence_at(&entry, now);
    assert_eq!(
        one_ack_confidence,
        1.0 / confidence_sample_denominator(),
        "cumulative socket-epoch PathMetrics confidence cannot restore a fresh sidecar epoch to 1.0"
    );
    entry
        .local_path_metrics
        .as_mut()
        .expect("local metrics")
        .carrier_delivery_rate_sample
        .as_mut()
        .expect("fresh sidecar")
        .sample_count = 2;
    assert_eq!(
        server_output_confidence_at(&entry, now),
        2.0 / confidence_sample_denominator(),
        "confidence grows only with ACKs in the new frozen sidecar epoch"
    );
    assert_eq!(
        server_output_confidence_at(&entry, now + Duration::from_secs(1)),
        0.0,
        "the exact frozen deadline revokes sidecar confidence"
    );
}

#[test]
fn tcp_recent_product_goodput_promotes_scalar_beside_startup_service_rate() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let sampled_at = Instant::now();
    let started_at = sampled_at - Duration::from_millis(100);
    let mut evidence = ResponseAckClockRateEvidence::new(started_at);
    let _ = evidence.observe(64 * 1024, started_at, started_at, started_at);
    let _ = evidence.observe(8 * 1024 * 1024, started_at, started_at, sampled_at);
    let product_rate = evidence
        .goodput_sample()
        .expect("qualified product ACK sample")
        .rate_bps();
    install_product_rate(&mut entry, product_rate);
    entry.tcp_product_rate_evidence = Some(evidence);
    entry.original_data_acked_bytes =
        reliable_path_startup_sample_limit_bytes(MuxLimits::default());
    entry.local_path_metrics = Some(path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        12_000,
        500_000_000,
        600_000_000,
    ));

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(snapshot.delivery_rate_bps, product_rate);
    assert_eq!(snapshot.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(snapshot.product_progress_rate_bps, Some(product_rate));
    assert_eq!(snapshot.carrier_delivery_rate_bps, Some(500_000_000.0));
}

#[test]
fn timed_response_rate_and_the_earlier_product_raise_both_bound_ecf() {
    use std::time::Duration;
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(2),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    install_product_rate(&mut entry, 800_000_000.0);
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        14_000,
        500_000_000,
        600_000_000,
    );
    let now = metrics.recorded_at;
    metrics.metrics.rate_valid_for_us = 8_000;
    entry.local_path_metrics = Some(metrics);
    let limits = MuxLimits::default();
    let lane = TrafficClass::Throughput;
    let mut snap = server_bulk_output_snapshot(&entry, 0, lane, limits);
    let target = |e: &super::ResponseStreamOutputEntry, s| {
        super::server_sender_path_target_at(e, s, None, false, lane, limits, None, now).observation
    };
    snap.rate_scope = PathRateScope::PathCapacity;
    let native = target(&entry, snap);
    assert!(native.has_bulk_rate_evidence);
    assert_eq!(
        native.ecf_rate_expires_at,
        Some(now + Duration::from_millis(8))
    );

    snap.rate_scope = PathRateScope::PerFlowGoodput;
    for (product_ms, expected_ms) in [(4, 4), (12, 8)] {
        entry.product_rate_epoch.as_mut().unwrap().expires_at =
            now + Duration::from_millis(product_ms);
        assert_eq!(
            target(&entry, snap).ecf_rate_expires_at,
            Some(now + Duration::from_millis(expected_ms)),
        );
    }
}

#[test]
fn non_native_udp_uses_qualified_local_then_higher_product_for_scalar_rate() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(2),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    install_product_rate(&mut entry, 80_000_000.0);
    entry.local_path_metrics = Some(path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        14_000,
        500_000_000,
        600_000_000,
    ));

    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(snapshot.delivery_rate_bps, 500_000_000.0);
    assert_eq!(snapshot.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(snapshot.pacing_rate_bps, 600_000_000.0);
    assert_eq!(
        snapshot.data_level_limit_bytes,
        reliable_bulk_product_windows(MuxLimits::default()).per_output_product_limit_bytes,
        "legacy UDP telemetry may rank completion but cannot rewrite configured Product authority",
    );

    install_product_rate(&mut entry, 800_000_000.0);
    let raised =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(raised.delivery_rate_bps, 800_000_000.0);
    assert_eq!(raised.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(raised.product_progress_rate_bps, Some(800_000_000.0));
    assert_eq!(raised.carrier_delivery_rate_bps, Some(500_000_000.0));
}

#[test]
fn unqualified_tcp_native_pacing_never_becomes_completion_rate() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(2),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let now = Instant::now();
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        80_000,
        5_000_000,
        280_458_000,
    );
    metrics.metrics.inflight_limit_bytes = 2_012_844;
    metrics.metrics.inflight_hi_bytes = 2_012_844;
    metrics.metrics.has_ack_derived_data_sample = false;
    metrics.metrics.data_sample_count = 0;
    metrics.metrics.data_sample_bytes = 0;
    metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: 5_000_000,
        pacing_rate_bps: Some(280_458_000),
        sample_count: 1,
        sample_bytes: PATH_OPEN_SCORE_BYTES as u64,
        delivery_window_covered: false,
        observed_at: now,
        expires_at: now + Duration::from_secs(1),
    });
    refresh_native_window_sample(&mut metrics);
    entry.local_path_metrics = Some(metrics);

    assert!(!server_output_has_bulk_rate_evidence(
        &entry,
        MuxLimits::default()
    ));
    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(
        snapshot.delivery_rate_bps,
        portable_startup_rate_bps(),
        "unqualified native pacing is send intent, not achieved completion service",
    );
    assert_eq!(snapshot.pacing_rate_bps, 280_458_000.0);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
    assert_eq!(snapshot.rate_scope, PathRateScope::PathCapacity);
}

#[test]
fn unqualified_sidecar_without_same_epoch_pacing_grants_no_startup_rate() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(2),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    install_product_rate(&mut entry, 80_000_000.0);
    let now = Instant::now();
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        180_000,
        900_000_000,
        950_000_000,
    );
    metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: 700_000_000,
        pacing_rate_bps: None,
        sample_count: 1,
        sample_bytes: PATH_OPEN_SCORE_BYTES as u64,
        delivery_window_covered: false,
        observed_at: now,
        expires_at: now + Duration::from_secs(1),
    });
    entry.local_path_metrics = Some(metrics);

    assert!(!server_output_has_bulk_rate_evidence(
        &entry,
        MuxLimits::default()
    ));
    let snapshot =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(snapshot.delivery_rate_bps, 80_000_000.0);
    assert_eq!(snapshot.pacing_rate_bps, 80_000_000.0);
    assert_eq!(snapshot.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(snapshot.product_progress_rate_bps, Some(80_000_000.0));
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
}

#[test]
fn quic_app_limited_snapshot_preserves_native_window_without_rewriting_product_or_exploration_limits()
 {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(2),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        425_000,
        25_000_000,
        175_000_000,
    );
    metrics.metrics.inflight_limit_bytes = 32 * 1024 * 1024;
    metrics.metrics.inflight_hi_bytes = metrics.metrics.inflight_limit_bytes;
    metrics.metrics.app_limited = true;
    refresh_native_window_sample(&mut metrics);
    entry.local_path_metrics = Some(metrics);

    let mux_limits = MuxLimits::default();
    let snapshot = server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, mux_limits);
    assert_eq!(
        snapshot.carrier_inflight_limit_bytes,
        32 * 1024 * 1024,
        "an app-limited delivery sample must not erase Quinn's fresh exact native window",
    );
    let expected_exploration = reliable_path_startup_sample_limit_bytes(mux_limits)
        .saturating_add(reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes);
    assert_eq!(
        reliable_bulk_unproven_exploration_limit_bytes(snapshot, mux_limits),
        expected_exploration,
        "native C remains preserved for writer admission without enlarging RFC 15.1 E_i",
    );
    assert_eq!(
        snapshot.data_level_limit_bytes,
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
        "app-limited C/R cannot rewrite configured Product authority",
    );
}

#[test]
fn sole_quic_output_preserves_native_window_after_rate_expiry_without_shrinking_product_authority()
{
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(22),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    install_product_rate(&mut entry, 2_000_000.0);
    let now = Instant::now();
    let live_cwnd = 4 * 1024 * 1024_u64;
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        100_000,
        100_000_000,
        150_000_000,
    );
    metrics.metrics.rate_valid_for_us = 1_000_000;
    metrics.metrics.inflight_limit_bytes = live_cwnd;
    metrics.metrics.inflight_hi_bytes = live_cwnd;
    metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: 100_000_000,
        pacing_rate_bps: Some(150_000_000),
        sample_count: RELIABLE_INITIAL_WINDOW_PACKETS as u32,
        sample_bytes: 256 * 1024,
        delivery_window_covered: true,
        observed_at: now - Duration::from_secs(1),
        expires_at: now - Duration::from_nanos(1),
    });
    refresh_native_window_sample(&mut metrics);
    entry.local_path_metrics = Some(metrics);
    let mux_limits = MuxLimits::default();
    let outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries: vec![entry],
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };

    let admission =
        outputs.source_admission(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES, mux_limits);
    let snapshot = admission.selected_path.expect("sole live QUIC output");
    let expected_exploration = reliable_path_startup_sample_limit_bytes(mux_limits)
        .saturating_add(reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes);
    assert_eq!(snapshot.carrier_delivery_rate_bps, None);
    assert_eq!(snapshot.delivery_rate_bps, 2_000_000.0);
    assert_eq!(snapshot.carrier_inflight_limit_bytes, live_cwnd);
    assert_eq!(
        reliable_bulk_unproven_exploration_limit_bytes(snapshot, mux_limits),
        expected_exploration,
        "fresh C remains visible on the snapshot while RFC 15.1 E_i bounds Product exploration",
    );
    let product_windows = reliable_bulk_product_windows(mux_limits);
    assert_eq!(
        admission.window_bytes as u64,
        product_windows.stream_resource_limit_bytes,
    );
    assert_eq!(
        snapshot.data_level_limit_bytes,
        product_windows.per_output_product_limit_bytes,
    );
}

#[test]
fn partial_udp_product_epoch_survives_for_diagnostics_without_becoming_completion_authority() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(23),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mux_limits = MuxLimits::default();
    let now = Instant::now();
    let base = now - Duration::from_millis(500);
    let native_expires_at = base + Duration::from_millis(250);
    let live_cwnd = 4 * 1024 * 1024_u64;
    let native_rate_bps = 100_000_000_u64;
    let product_rate_bps = 2_000_000_u64;
    let product_ack_bytes = product_rate_bps / 8 / 10;
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        100_000,
        native_rate_bps,
        150_000_000,
    );
    metrics.recorded_at = base;
    metrics.metrics.rate_valid_for_us = 1_000_000;
    metrics.metrics.inflight_limit_bytes = live_cwnd;
    metrics.metrics.inflight_hi_bytes = live_cwnd;
    metrics.carrier_delivery_rate_sample = Some(CarrierDeliveryRateSample {
        delivery_rate_bps: native_rate_bps,
        pacing_rate_bps: Some(150_000_000),
        sample_count: RELIABLE_INITIAL_WINDOW_PACKETS as u32,
        sample_bytes: 256 * 1024,
        delivery_window_covered: true,
        observed_at: base,
        expires_at: native_expires_at,
    });
    refresh_native_window_sample(&mut metrics);
    entry.local_path_metrics = Some(metrics);
    let incarnation = entry.incarnation;
    let mut outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries: vec![entry],
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };

    for offset_ms in [100_u64, 200, 300, 400] {
        let acked_at = base + Duration::from_millis(offset_ms);
        let first_sent_at = acked_at - Duration::from_millis(100);
        apply_response_ack_clock_release_samples(
            &mut outputs,
            std::collections::HashMap::from([(
                (key, incarnation),
                (
                    product_ack_bytes,
                    product_ack_bytes,
                    first_sent_at,
                    first_sent_at,
                ),
            )]),
            acked_at,
        );
    }

    let before_expiry = server_bulk_output_snapshot_at(
        &outputs.entries[0],
        0,
        TrafficClass::Throughput,
        mux_limits,
        native_expires_at - Duration::from_nanos(1),
    );
    assert_eq!(before_expiry.delivery_rate_bps, native_rate_bps as f64);
    assert_eq!(
        before_expiry.carrier_delivery_rate_bps,
        Some(native_rate_bps as f64),
    );

    let product_epoch = outputs.entries[0]
        .product_rate_epoch
        .expect("continuous UDP Product ACK epoch");
    assert_eq!(product_epoch.sample_count, 4);
    assert_eq!(product_epoch.sample_bytes, product_ack_bytes * 4);
    assert_eq!(product_epoch.rate_bps, product_rate_bps as f64);
    assert!(product_epoch.fresh_rate_at(now).is_some());

    let admission =
        outputs.source_admission(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES, mux_limits);
    let after_expiry = admission.selected_path.expect("sole live QUIC output");
    let expected_exploration = reliable_path_startup_sample_limit_bytes(mux_limits)
        .saturating_add(reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes);
    assert_eq!(after_expiry.carrier_delivery_rate_bps, None);
    assert_eq!(
        after_expiry.delivery_rate_bps,
        portable_startup_rate_bps(),
        "the retained partial Product point must not become ECF completion service",
    );
    assert_eq!(after_expiry.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(after_expiry.product_progress_rate_bps, None);
    assert!(!after_expiry.has_durable_product_progress);
    assert_eq!(after_expiry.carrier_inflight_limit_bytes, live_cwnd);
    assert_eq!(
        reliable_bulk_unproven_exploration_limit_bytes(after_expiry, mux_limits),
        expected_exploration,
        "fresh C remains visible while RFC 15.1 E_i bounds Product exploration",
    );
    let product_windows = reliable_bulk_product_windows(mux_limits);
    assert_eq!(
        admission.window_bytes as u64,
        product_windows.stream_resource_limit_bytes,
    );
    assert_eq!(
        after_expiry.data_level_limit_bytes,
        product_windows.per_output_product_limit_bytes,
    );
}

#[test]
fn non_native_udp_scalar_prefers_local_then_fresh_peer_then_startup() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(3),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.peer_path_metrics = Some(path_metrics(
        key,
        ServerPathMetricsSource::PeerHint,
        9_000,
        330_000_000,
        440_000_000,
    ));

    let hinted =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(hinted.transport_timing().srtt_ms(), 9.0);
    assert_eq!(hinted.delivery_rate_bps, 330_000_000.0);
    let service_rate = hinted
        .scheduling_service_rate()
        .expect("portable startup sidecar");
    assert_eq!(service_rate.basis(), ServiceRateBasis::PortableStartup);
    assert_eq!(
        service_rate.finite_rate_bps(),
        Some(
            crate::model::service_rate::portable_startup_rate()
                .expect("typed portable startup rate")
                .get(),
        ),
    );
    assert_eq!(
        service_rate.scope().carrier_instance_id(),
        entry.path_instance_id
    );
    assert_eq!(
        service_rate.scope().direction(),
        PathMetricDirection::ServerToClient,
    );

    let peer_metrics = entry.peer_path_metrics.as_mut().expect("peer metrics");
    peer_metrics.metrics.app_limited = true;
    peer_metrics.recorded_at = Instant::now();
    let app_limited_hint =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(
        app_limited_hint.delivery_rate_bps,
        portable_startup_rate_bps()
    );
    assert_eq!(
        app_limited_hint.scheduling_service_rate(),
        Some(service_rate)
    );

    let peer_metrics = entry.peer_path_metrics.as_mut().expect("peer metrics");
    peer_metrics.metrics.app_limited = false;
    peer_metrics.recorded_at = Instant::now() - Duration::from_secs(2);
    let stale_hint =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(
        stale_hint.delivery_rate_bps,
        portable_startup_rate_bps(),
        "expired peer advisory rate has no placement authority",
    );
    assert_eq!(stale_hint.scheduling_service_rate(), Some(service_rate));

    entry.local_path_metrics = Some(path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        35_000,
        110_000_000,
        120_000_000,
    ));
    let local =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(local.transport_timing().srtt_ms(), 35.0);
    assert_eq!(local.delivery_rate_bps, 110_000_000.0);
    assert_eq!(local.carrier_delivery_rate_bps, Some(110_000_000.0));
    assert_eq!(local.scheduling_service_rate(), Some(service_rate));

    entry.local_path_metrics = None;
    entry.delivery_samples = 1;
    install_product_rate(&mut entry, 77_000_000.0);
    entry.srtt_ms = Some(55.0);
    let learned =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(
        learned.transport_timing().srtt_ms(),
        crate::runtime::path::model::default_path_srtt_ms(),
        "Product elapsed time cannot manufacture a native transport observation"
    );
    assert_eq!(learned.delivery_rate_bps, 77_000_000.0);
    assert_eq!(learned.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(learned.product_progress_rate_bps, Some(77_000_000.0));
    assert_eq!(learned.scheduling_service_rate(), Some(service_rate));
}

#[test]
fn opposite_direction_peer_hint_is_not_response_rate_authority() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(8),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    let mut request_direction_hint = path_metrics(
        key,
        ServerPathMetricsSource::PeerHint,
        9_000,
        330_000_000,
        440_000_000,
    );
    request_direction_hint.metrics.direction = PathMetricDirection::ClientToServer;
    entry.peer_path_metrics = Some(request_direction_hint);

    let response =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());

    assert_eq!(
        response.delivery_rate_bps,
        portable_startup_rate_bps(),
        "client-to-server peer evidence cannot authorize server-to-client response completion",
    );
}

#[test]
fn path_proof_peer_timing_survives_newer_independent_transport_evidence() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(4),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    entry.commands = entry.commands.with_peer_timing(
        crate::runtime::path::peer_round_trip::PeerRoundTrip::for_test(20.0, 10.0).reader(),
    );
    let now = Instant::now();
    let sent_at = now
        .checked_sub(Duration::from_millis(30))
        .expect("test instant subtraction");
    let mut native = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        35_000,
        500_000_000,
        600_000_000,
    );
    native.recorded_at = sent_at;
    entry.local_path_metrics = Some(native);
    entry.path_proof = Some(PathProofObservation {
        proof_id: 7,
        elapsed: Duration::from_millis(20),
        sent_at,
    });

    let proof_rtt =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(proof_rtt.transport_timing().srtt_ms(), 35.0);
    assert_eq!(proof_rtt.peer_timing().srtt_ms(), 20.0);
    assert_eq!(proof_rtt.delivery_rate_bps, portable_startup_rate_bps(),);
    assert_eq!(proof_rtt.carrier_delivery_rate_bps, Some(500_000_000.0));
    assert_eq!(proof_rtt.pacing_rate_bps, 600_000_000.0);
    assert_eq!(proof_rtt.bytes_in_flight, PATH_OPEN_SCORE_BYTES as u64);
    assert_eq!(
        proof_rtt.carrier_inflight_limit_bytes,
        (PATH_OPEN_SCORE_BYTES * 4) as u64,
        "validation must not replace native congestion state",
    );

    entry
        .local_path_metrics
        .as_mut()
        .expect("local transport evidence")
        .recorded_at = now;
    let newer_native =
        server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, MuxLimits::default());
    assert_eq!(newer_native.transport_timing().srtt_ms(), 35.0);
    assert_eq!(newer_native.peer_timing().srtt_ms(), 20.0);
    assert_eq!(newer_native.delivery_rate_bps, portable_startup_rate_bps(),);
    assert_eq!(newer_native.carrier_delivery_rate_bps, Some(500_000_000.0));
}

#[test]
fn best_live_path_uses_completion_score_including_command_queue() {
    let queued_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(4),
    };
    let clear_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(5),
    };
    let (queued_commands, _queued_receivers) = reliable_path_command_channels(8);
    let (clear_commands, _clear_receivers) = reliable_path_command_channels(8);
    let mut queued = output_entry(queued_key, queued_commands.clone());
    install_product_rate(&mut queued, 400_000_000.0);
    queued.srtt_ms = Some(5.0);
    queued.delivery_samples = RELIABLE_INITIAL_WINDOW_PACKETS as u32;
    queued_commands
        .try_enqueue_stream_ordered_frame(
            stream_data_frame(2 * 1024 * 1024),
            TrafficClass::Throughput,
        )
        .expect("test carrier queue accepts data");
    let mut clear = output_entry(clear_key, clear_commands);
    install_product_rate(&mut clear, 100_000_000.0);
    clear.srtt_ms = Some(25.0);
    clear.delivery_samples = RELIABLE_INITIAL_WINDOW_PACKETS as u32;
    let outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries: vec![queued, clear],
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };

    let best = outputs
        .best_live_path_snapshot(
            TrafficClass::Throughput,
            PATH_OPEN_SCORE_BYTES,
            MuxLimits::default(),
        )
        .expect("one path is schedulable");
    assert_eq!(best.id, clear_key.path_id);
}

#[test]
fn best_live_path_uses_peer_available_before_faster_backup() {
    let available_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(9),
    };
    let backup_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(10),
    };
    let (available_commands, _available_receivers) = reliable_path_command_channels(8);
    let (backup_commands, _backup_receivers) = reliable_path_command_channels(8);
    let mut available = output_entry(available_key, available_commands);
    install_product_rate(&mut available, 10_000_000.0);
    available.srtt_ms = Some(100.0);
    let mut backup = output_entry(backup_key, backup_commands);
    install_product_rate(&mut backup, 1_000_000_000.0);
    backup.srtt_ms = Some(1.0);
    backup.peer_usage = Some(PathUsage::Backup);
    let outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries: vec![backup, available],
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };

    let best = outputs
        .best_live_path_snapshot(
            TrafficClass::Throughput,
            PATH_OPEN_SCORE_BYTES,
            MuxLimits::default(),
        )
        .expect("one available path");
    assert_eq!(best.id, available_key.path_id);
}

#[test]
fn response_source_admission_sums_only_the_exact_preferred_output_tier() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 2 * 1024 * 1024,
        max_repair_bytes: 8 * 1024 * 1024,
        max_reorder_bytes: 8 * 1024 * 1024,
        max_stream_window_bytes: 8 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut entries = Vec::new();
    let mut receivers = Vec::new();
    for path_id in 30..35 {
        let key = CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(path_id),
        };
        let (commands, output_receivers) = reliable_path_command_channels(8);
        let mut entry = output_entry(key, commands);
        install_product_rate(&mut entry, 500_000_000.0);
        qualify_product_assignment(&mut entry, mux_limits);
        entries.push(entry);
        receivers.push(output_receivers);
    }
    entries[2].local_policy.backup = true;
    entries[3].qualification = StreamPathQualification::Stale {
        retry_at: Instant::now(),
    };
    entries[4].commands.begin_path_drain();

    let first_window = reliable_product_feedback_window_bytes(
        Some(server_bulk_output_snapshot(
            &entries[0],
            0,
            TrafficClass::Throughput,
            mux_limits,
        )),
        TrafficClass::Throughput,
        mux_limits,
    );
    let second_window = reliable_product_feedback_window_bytes(
        Some(server_bulk_output_snapshot(
            &entries[1],
            0,
            TrafficClass::Throughput,
            mux_limits,
        )),
        TrafficClass::Throughput,
        mux_limits,
    );
    let outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries,
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };
    let admission =
        outputs.source_admission(TrafficClass::Throughput, PATH_OPEN_SCORE_BYTES, mux_limits);

    assert_eq!(
        admission.window_bytes,
        first_window.saturating_add(second_window),
        "fresh regular outputs aggregate; backup, stale, and draining outputs cannot enlarge the chosen tier",
    );
    assert!(admission.window_bytes > first_window);
    drop(receivers);
}

#[test]
fn confidence_and_durable_progress_use_explicit_sample_thresholds() {
    let mux_limits = MuxLimits::default();
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(6),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let mut entry = output_entry(key, commands);
    install_product_rate(&mut entry, 100_000_000.0);
    entry.delivery_samples = (RELIABLE_INITIAL_WINDOW_PACKETS as u32).saturating_sub(1);
    assert!(server_output_confidence(&entry) < 1.0);
    entry.delivery_samples = RELIABLE_INITIAL_WINDOW_PACKETS as u32;
    assert_eq!(server_output_confidence(&entry), 1.0);

    let sample_floor = reliable_path_startup_sample_limit_bytes(mux_limits);
    entry.original_data_acked_bytes = sample_floor - 1;
    let immature = server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, mux_limits);
    assert!(!immature.has_durable_product_progress);
    assert!(!server_output_has_bulk_rate_evidence(&entry, mux_limits));

    entry.original_data_acked_bytes = sample_floor;
    let mature = server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, mux_limits);
    assert!(
        !mature.has_durable_product_progress,
        "a numeric rate sample cannot substitute for exact Product qualification"
    );
    assert!(server_output_has_bulk_rate_evidence(&entry, mux_limits));

    qualify_product_assignment(&mut entry, mux_limits);
    let qualified = server_bulk_output_snapshot(&entry, 0, TrafficClass::Throughput, mux_limits);
    assert!(qualified.has_durable_product_progress);
    assert!(server_output_has_bulk_rate_evidence(&entry, mux_limits));
}

#[test]
fn closed_and_draining_outputs_are_excluded_from_new_product_selection() {
    let closed_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(7),
    };
    let live_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(8),
    };
    let draining_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(11),
    };
    let (closed_commands, closed_receivers) = reliable_path_command_channels(8);
    let (live_commands, _live_receivers) = reliable_path_command_channels(8);
    let (draining_commands, _draining_receivers) = reliable_path_command_channels(8);
    let mut closed = output_entry(closed_key, closed_commands);
    install_product_rate(&mut closed, 1_000_000_000.0);
    closed.srtt_ms = Some(1.0);
    let mut live = output_entry(live_key, live_commands);
    install_product_rate(&mut live, 10_000_000.0);
    live.srtt_ms = Some(100.0);
    let mut draining = output_entry(draining_key, draining_commands.clone());
    install_product_rate(&mut draining, 2_000_000_000.0);
    draining.srtt_ms = Some(1.0);
    draining_commands.begin_path_drain();
    drop(closed_receivers);
    let outputs = ResponseStreamOutputs {
        prepared_membership: None,
        next_output_incarnation: Some(2),
        detaching: Vec::new(),
        entries: vec![closed, draining, live],
        original_data_in_flight_bytes: 0,
        data_level_queue_bytes: 0,
        feedback: Default::default(),

        applied_peer_max_offset: 0,
        admitted_max_data_offset: 0,
        next_requalification_probe_id: Some(1),
        next_requalification_candidate_index: 0,
    };

    assert!(
        outputs
            .snapshot_for_key(closed_key, TrafficClass::Throughput, MuxLimits::default())
            .is_none()
    );
    let best = outputs
        .best_live_path_snapshot(
            TrafficClass::Throughput,
            PATH_OPEN_SCORE_BYTES,
            MuxLimits::default(),
        )
        .expect("remaining live path");
    assert_eq!(best.id, live_key.path_id);
    let source = outputs.source_admission(
        TrafficClass::Throughput,
        PATH_OPEN_SCORE_BYTES,
        MuxLimits::default(),
    );
    assert_eq!(
        source.selected_path.map(|path| path.id),
        Some(live_key.path_id)
    );
}

#[test]
fn response_peer_timing_is_shared_across_outputs_and_independent_of_native_metrics() {
    use crate::model::timing::PeerTiming;
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    let now = Instant::now();
    let timing = std::sync::Arc::new(PeerRoundTrip::new(
        Duration::from_secs(10),
        Duration::from_secs(30),
        PeerTiming::new(333.0, 0.0),
    ));
    let (commands, _receivers) = reliable_path_command_channels(8);
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(61),
    };
    let mut entry = output_entry(key, commands.with_peer_timing(timing.reader()));
    let sibling = output_entry(key, entry.commands.clone());
    entry.local_path_metrics = Some(path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        100,
        100_000_000,
        100_000_000,
    ));
    timing.record(
        Duration::from_millis(160),
        now,
        PeerRoundTripSource::Heartbeat,
    );
    let snapshot = server_bulk_output_snapshot_at(
        &entry,
        0,
        TrafficClass::Throughput,
        MuxLimits::default(),
        now,
    );
    assert_eq!(snapshot.transport_timing().srtt_ms(), 0.1);
    assert_eq!(snapshot.peer_timing().srtt_ms(), 160.0);
    assert_eq!(
        server_bulk_output_snapshot_at(
            &sibling,
            0,
            TrafficClass::Throughput,
            MuxLimits::default(),
            now
        )
        .peer_timing(),
        snapshot.peer_timing()
    );
    let expired = server_bulk_output_snapshot_at(
        &entry,
        0,
        TrafficClass::Throughput,
        MuxLimits::default(),
        now + Duration::from_secs(41),
    );
    assert_eq!(expired.peer_timing().srtt_ms(), 333.0);
    assert_eq!(timing.last().unwrap().observed_at, now);
}

// R3 diagnostic fixtures: use real owner/queue/snapshot transitions and the
// unchanged completion projection/scorer. These are not transport benchmarks.

fn r3_binding_on_exact_carrier(
    key: CarrierPathKey,
    instance: CarrierPathInstanceId,
    commands: ReliablePathCommandSender,
    lane: TrafficClass,
    prior: RateHint,
) -> std::sync::Arc<ResponseStreamBinding> {
    use crate::runtime::stream::response::ServerSessionTracker;
    let tracker = std::sync::Arc::new(ServerSessionTracker::default());
    let session_id = SessionId(731);
    tracker
        .attach_authenticated_session(
            session_id,
            &crate::product::PrincipalPermit::for_test("r3-producer-peer"),
        )
        .expect("authenticated test carrier");
    let binding = ResponseStreamBinding::new_with_limits_tracker_path_instance_and_return_plan(
        session_id,
        key.underlay,
        key.path_id,
        commands,
        lane,
        MuxLimits::default(),
        tracker.clone(),
        instance,
        ConfiguredMemberSlot(key.path_id.0),
        PathPolicy::default(),
        prior,
        crate::protocol::StreamReturnPlan {
            trigger_bytes: 0,
            candidate_total: 1,
            candidate_tier: PathUsage::Available,
            phase: crate::protocol::StreamAttachmentPhase::Startup,
            candidate_ordinal: 0,
        },
    )
    .expect("exact response output");
    tracker.detach_session(session_id);
    binding
}

fn r3_frame(stream: u64, offset: u64, bytes: usize) -> crate::protocol::Frame {
    crate::protocol::Frame::StreamData {
        stream_id: crate::protocol::StreamId(stream),
        offset,
        payload: bytes::Bytes::from(vec![0x73; bytes]),
    }
}

fn r3_capture(
    phase: &str,
    source_stream: u64,
    binding: &ResponseStreamBinding,
    commands: &ReliablePathCommandSender,
    decision_at: Instant,
) -> crate::scheduler::PathSnapshot {
    // Same real producers as sender_path_targets, with an explicit time so
    // test logging or a descheduled test thread cannot expire the sample.
    let target = {
        let outputs = binding.outputs.lock().expect("fixture output lock");
        assert_eq!(outputs.entries.len(), 1);
        let ingress = *binding
            .request_feedback_ingress
            .lock()
            .expect("fixture ingress lock");
        let entry = &outputs.entries[0];
        let snapshot = server_bulk_output_snapshot_at(
            entry,
            outputs.data_level_queue_bytes,
            TrafficClass::Throughput,
            MuxLimits::default(),
            decision_at,
        );
        let peer_service = (entry.key.underlay == crate::protocol::UnderlayProtocol::Tcp)
            .then(|| entry.commands.tcp_peer_service(entry.path_instance_id))
            .flatten();
        super::server_sender_path_target_at(
            entry,
            snapshot,
            peer_service,
            outputs.entries.len() > 1,
            TrafficClass::Throughput,
            MuxLimits::default(),
            ingress,
            decision_at,
        )
    };
    let raw = target.observation.snapshot;
    let projected = crate::runtime::sender::r3_completion_snapshot_for_test(&target);
    let score = crate::scheduler::score_path(projected, TrafficClass::Throughput, 65_536)
        .expect("fixture output is rankable");
    let presence = crate::runtime::stream::response::test_support::with_output_entry_for_key(
        binding,
        target.observation.key,
        |entry| {
            let metrics = entry.local_path_metrics;
            serde_json::json!({
                "local_metrics_present": metrics.is_some(),
                "native_queue_observed": metrics.map(|m| m.metrics.queue_observed),
                "native_flight_observed": metrics.map(|m| m.metrics.bytes_in_flight_observed),
                "native_rate_observed": metrics.map(|m| m.metrics.rate_observed),
                "raw_product_epoch": format!("{:?}", entry.product_rate_epoch),
            })
        },
    );
    println!(
        "R3_PRODUCER {}",
        serde_json::json!({
            "phase": phase,
            "session_id": binding.session_id().0,
            "stream_id": source_stream,
            "underlay": format!("{:?}", target.observation.key.underlay),
            "path_id": target.observation.key.path_id.0,
            "carrier_instance": target.observation.path_instance_id.as_u64(),
            "output_incarnation": target.observation.incarnation,
            "direction": "ServerToClient",
            "native_stamp": format!("{:?}", target.native_authority_stamp),
            "raw_source_queue_bytes": raw.data_level_queue_bytes,
            "projected_source_queue_bytes": projected.data_level_queue_bytes,
            "command_pending_bytes": commands.pending_bytes(),
            "writer_pending_bytes": target.observation.writer_pending_bytes,
            "native_queue_floor_bytes": target.observation.native_queue_bytes,
            "native_drain_observed": target.observation.native_drain_observed,
            "rank_queue_bytes": projected.queue_bytes,
            "native_flight_bytes": projected.bytes_in_flight,
            "original_product_flight_bytes": projected.data_level_bytes_in_flight,
            "active_flows": projected.active_flows,
            "active_latency_flows": projected.active_latency_sensitive_flows,
            "legacy_rate_bps": projected.delivery_rate_bps,
            "legacy_rate_scope": format!("{:?}", projected.rate_scope),
            "diagnostic_carrier_rate_bps": projected.carrier_delivery_rate_bps,
            "qualified_product_rate_bps": projected.product_progress_rate_bps,
            "typed_service_sidecar": format!("{:?}", projected.scheduling_service_rate()),
            "peer_srtt_ms": projected.peer_timing().srtt_ms(),
            "native_srtt_ms": projected.transport_timing().srtt_ms(),
            "payload_bytes": 65_536,
            "legacy_payload_service_ms": crate::scheduler::payload_tx_ms(projected, 65_536),
            "legacy_full_eta_ms": score.eta_ms,
            "product_assignment_qualified": target.observation.product_assignment_qualified,
            "presence": presence,
        })
    );
    projected
}

#[test]
fn r3_producer_two_bulk_tcp_owners_share_queue_and_rate_divisor() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(731),
    };
    let instance = next_server_carrier_path_instance_id();
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let make = |lane| {
        r3_binding_on_exact_carrier(
            key,
            instance,
            commands.clone(),
            lane,
            RateHint::BitsPerSecond(80_000_000),
        )
    };
    let first = make(TrafficClass::Throughput);
    let second = make(TrafficClass::Throughput);
    let latency = make(TrafficClass::Latency);
    // Both sources see one physical carrier sample; no private per-flow copy
    // of native flight is fabricated from the Original ledger.
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        10_000,
        600_000_000,
        700_000_000,
    );
    metrics.metrics.bytes_in_flight = 65_536;
    let decision_at = metrics.recorded_at;
    for binding in [&first, &second] {
        binding.install_stored_path_metrics_for_instance(key, instance, metrics);
        binding.set_sender_queue_bytes(2_048);
    }
    let idle = r3_capture("tcp-idle-prospective", 731, &first, &commands, decision_at);
    assert_eq!(
        (idle.active_flows, idle.active_latency_sensitive_flows),
        (1, 0)
    );
    first.record_original_flight(key, &r3_frame(731, 0, 65_536));
    commands
        .try_enqueue_stream_ordered_frame(r3_frame(731, 32_768, 32_768), TrafficClass::Throughput)
        .expect("first accepted command");
    let one = r3_capture("tcp-one-bulk", 731, &first, &commands, decision_at);
    second.record_original_flight(key, &r3_frame(732, 0, 65_536));
    commands
        .try_enqueue_stream_ordered_frame(r3_frame(732, 32_768, 32_768), TrafficClass::Throughput)
        .expect("second accepted command");
    let two = r3_capture("tcp-two-bulk", 731, &first, &commands, decision_at);
    let sibling = r3_capture("tcp-second-source", 732, &second, &commands, decision_at);
    assert_eq!(commands.active_flow_counts(), (2, 0));
    assert_eq!(two.active_flows, 2);
    assert_eq!(two.queue_bytes, 65_536);
    assert_eq!(two.bytes_in_flight, 65_536);
    assert_eq!(two.data_level_bytes_in_flight, 65_536);
    assert_eq!(
        two.data_level_queue_bytes, 0,
        "real completion projection clears common source queue"
    );
    assert_eq!(two.queue_bytes, sibling.queue_bytes);
    assert_eq!(two.bytes_in_flight, sibling.bytes_in_flight);
    assert_eq!(two.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(two.delivery_rate_bps, 80_000_000.0);
    assert_eq!(two.carrier_delivery_rate_bps, Some(600_000_000.0));
    assert_eq!(two.product_progress_rate_bps, None);
    assert_eq!(
        crate::scheduler::payload_tx_ms(two, 65_536),
        2.0 * crate::scheduler::payload_tx_ms(one, 65_536)
    );

    latency.record_original_flight(key, &r3_frame(733, 0, 64));
    let interactive = r3_capture(
        "tcp-two-bulk-plus-latency",
        731,
        &first,
        &commands,
        decision_at,
    );
    assert_eq!(
        (
            interactive.active_flows,
            interactive.active_latency_sensitive_flows
        ),
        (3, 1)
    );
    assert_eq!(
        crate::scheduler::payload_tx_ms(interactive, 65_536),
        crate::scheduler::payload_tx_ms(two, 65_536)
    );
    let (other_commands, _other_receivers) = reliable_path_command_channels(8);
    let other_key = CarrierPathKey {
        path_id: PathId(732),
        ..key
    };
    let unrelated = r3_binding_on_exact_carrier(
        other_key,
        next_server_carrier_path_instance_id(),
        other_commands.clone(),
        TrafficClass::Throughput,
        RateHint::BitsPerSecond(80_000_000),
    );
    unrelated.record_original_flight(other_key, &r3_frame(734, 0, 65_536));
    let extra_carrier = r3_capture(
        "tcp-independent-carrier-negative-control",
        731,
        &first,
        &commands,
        decision_at,
    );
    assert_eq!(
        extra_carrier.active_flows, 3,
        "carrier count does not become writer owner count"
    );
    assert_eq!(other_commands.active_flow_counts(), (1, 0));

    // Writer charge and Product ownership terminate at different real APIs.
    for _ in 0..2 {
        let command = try_recv_reliable_path_command(&mut receivers).expect("queued command");
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.active_flow_counts(), (3, 1));
    second.release_normalized_acked_ranges(&[crate::protocol::OffsetRange {
        start: 0,
        end: 65_536,
    }]);
    let released = r3_capture(
        "tcp-second-product-release",
        731,
        &first,
        &commands,
        decision_at,
    );
    assert_eq!(
        (
            released.active_flows,
            released.active_latency_sensitive_flows
        ),
        (2, 1)
    );
    assert_eq!(released.data_level_bytes_in_flight, 65_536);
    assert_eq!(
        crate::scheduler::payload_tx_ms(released, 65_536),
        crate::scheduler::payload_tx_ms(one, 65_536)
    );
}

#[test]
fn r3_producer_two_native_quic_stream_writers_keep_independent_load_on_one_carrier() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(741),
    };
    let instance = next_server_carrier_path_instance_id();
    let scope = CarrierRateAuthorityScope::new(instance, PathMetricDirection::ServerToClient);
    let authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope,
        25_000_000,
        1,
        7,
        Some(80_000_000),
    )
    .expect("exact native carrier authority");
    let shape = authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            7,
            Some(80_000_000),
            Duration::from_millis(80),
            Duration::from_millis(8),
            1_048_576,
            65_536,
            1_400,
            Some(100_000_000),
            false,
        )
        .expect("coherent carrier shape");
    let (first_commands, _first_receivers) = reliable_path_command_channels(8);
    let (second_commands, _second_receivers) = reliable_path_command_channels(8);
    let first_commands = first_commands.with_native_rate_authority(authority.clone());
    let second_commands = second_commands.with_native_rate_authority(authority.clone());
    let first = r3_binding_on_exact_carrier(
        key,
        instance,
        first_commands.clone(),
        TrafficClass::Throughput,
        RateHint::BitsPerSecond(25_000_000),
    );
    let second = r3_binding_on_exact_carrier(
        key,
        instance,
        second_commands.clone(),
        TrafficClass::Throughput,
        RateHint::BitsPerSecond(25_000_000),
    );
    let decision_at = Instant::now();
    for binding in [&first, &second] {
        assert!(binding.install_native_scheduling_shape_for_instance(key, instance, shape));
        with_output_entry_for_key_mut(binding, key, |entry| {
            let floor = reliable_path_startup_sample_limit_bytes(MuxLimits::default());
            entry.product_rate_epoch = ResponseProductRateEpoch::new(
                900_000_000.0,
                1,
                floor,
                decision_at,
                Duration::from_secs(60),
            );
            entry.original_data_acked_bytes = floor;
        });
    }
    for (binding, commands, stream) in [
        (&first, &first_commands, 741),
        (&second, &second_commands, 742),
    ] {
        binding.record_original_flight(key, &r3_frame(stream, 0, 65_536));
        commands
            .try_enqueue_stream_ordered_frame(
                r3_frame(stream, 32_768, 32_768),
                TrafficClass::Throughput,
            )
            .expect("independent native stream command");
    }
    let a = r3_capture(
        "quic-two-streams-first",
        741,
        &first,
        &first_commands,
        decision_at,
    );
    let b = r3_capture(
        "quic-two-streams-second",
        742,
        &second,
        &second_commands,
        decision_at,
    );
    assert_eq!(first_commands.active_flow_counts(), (1, 0));
    assert_eq!(second_commands.active_flow_counts(), (1, 0));
    assert_eq!(a.active_flows, 1);
    assert_eq!(b.active_flows, 1);
    assert_eq!(a.scheduling_service_rate(), b.scheduling_service_rate());
    assert_eq!(a.bytes_in_flight, 65_536);
    assert_eq!(b.bytes_in_flight, a.bytes_in_flight);
    assert_eq!(a.queue_bytes, 32_768);
    assert_eq!(a.data_level_bytes_in_flight, 65_536);
    assert_eq!(a.delivery_rate_bps, 80_000_000.0);
    assert_eq!(a.rate_scope, PathRateScope::PathCapacity);
    assert_eq!(
        a.product_progress_rate_bps, None,
        "Product sample does not replace exact Native authority"
    );
    assert!((crate::scheduler::payload_tx_ms(a, 65_536) - 6.5536).abs() < 1e-12);
    second.record_original_flight(key, &r3_frame(742, 65_536, 32_768));
    second_commands
        .try_enqueue_stream_ordered_frame(r3_frame(742, 65_536, 32_768), TrafficClass::Throughput)
        .expect("second stream extra command");
    let unchanged = r3_capture(
        "quic-sibling-only-queue-growth",
        741,
        &first,
        &first_commands,
        decision_at,
    );
    let grown = r3_capture(
        "quic-sibling-grown",
        742,
        &second,
        &second_commands,
        decision_at,
    );
    assert_eq!(unchanged.queue_bytes, a.queue_bytes);
    assert_eq!(unchanged.active_flows, 1);
    assert_eq!(grown.queue_bytes, 65_536);
    assert_eq!(grown.data_level_bytes_in_flight, 98_304);
    assert_eq!(
        grown.bytes_in_flight, unchanged.bytes_in_flight,
        "this controlled native publication is common carrier evidence, not current source debt"
    );
}

#[test]
fn r3_producer_tcp_product_rate_and_native_presence_keep_separate_provenance() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(751),
    };
    let instance = next_server_carrier_path_instance_id();
    let (commands, _receivers) = reliable_path_command_channels(8);
    let binding = r3_binding_on_exact_carrier(
        key,
        instance,
        commands.clone(),
        TrafficClass::Throughput,
        RateHint::BitsPerSecond(20_000_000),
    );
    let mut metrics = path_metrics(
        key,
        ServerPathMetricsSource::LocalSender,
        10_000,
        600_000_000,
        700_000_000,
    );
    metrics.metrics.bytes_in_flight = 0;
    metrics.metrics.queue_bytes = 0;
    let decision_at = metrics.recorded_at;
    crate::runtime::stream::response::test_support::with_output_entry_for_key(
        &binding,
        key,
        |entry| assert!(entry.local_path_metrics.is_none()),
    );
    let absent = r3_capture(
        "tcp-native-observation-absent",
        751,
        &binding,
        &commands,
        decision_at,
    );
    binding.install_stored_path_metrics_for_instance(key, instance, metrics);
    crate::runtime::stream::response::test_support::with_output_entry_for_key(
        &binding,
        key,
        |entry| {
            let observed = entry.local_path_metrics.expect("present native metrics");
            assert!(observed.metrics.queue_observed);
            assert!(observed.metrics.bytes_in_flight_observed);
            assert_eq!(
                (
                    observed.metrics.queue_bytes,
                    observed.metrics.bytes_in_flight
                ),
                (0, 0)
            );
        },
    );
    let zero = r3_capture(
        "tcp-native-observed-zero",
        751,
        &binding,
        &commands,
        decision_at,
    );
    assert_eq!(absent.queue_bytes, zero.queue_bytes);
    assert_eq!(absent.bytes_in_flight, zero.bytes_in_flight);
    assert_eq!(absent.peer_timing(), zero.peer_timing());
    assert_ne!(
        absent.transport_timing().srtt_ms(),
        zero.transport_timing().srtt_ms()
    );
    assert_eq!(zero.delivery_rate_bps, 20_000_000.0);
    assert_eq!(zero.carrier_delivery_rate_bps, Some(600_000_000.0));
    with_output_entry_for_key_mut(&binding, key, |entry| {
        let floor = reliable_path_startup_sample_limit_bytes(MuxLimits::default());
        entry.product_rate_epoch = ResponseProductRateEpoch::new(
            80_000_000.0,
            1,
            floor,
            decision_at,
            Duration::from_secs(60),
        );
        entry.original_data_acked_bytes = floor;
    });
    let product = r3_capture(
        "tcp-qualified-product-above-startup",
        751,
        &binding,
        &commands,
        decision_at,
    );
    assert_eq!(product.rate_scope, PathRateScope::PerFlowGoodput);
    assert_eq!(product.delivery_rate_bps, 80_000_000.0);
    assert_eq!(product.product_progress_rate_bps, Some(80_000_000.0));
    assert_eq!(product.carrier_delivery_rate_bps, Some(600_000_000.0));
    assert_eq!(
        product
            .scheduling_service_rate()
            .and_then(|r| r.finite_rate_bps()),
        Some(20_000_000)
    );
    assert!((crate::scheduler::payload_tx_ms(product, 65_536) - 6.5536).abs() < 1e-12);
    assert_eq!(
        product.peer_timing(),
        zero.peer_timing(),
        "near-leg telemetry does not train peer timing"
    );
}

#[test]
fn native_quic_snapshot_projects_carrier_loss_rate_and_gates_bulk_evidence_on_operational_basis() {
    use crate::model::carrier_rate_authority::CarrierRateAuthorityBasis;
    use crate::runtime::stream::response::snapshot::server_native_bulk_output_snapshot_at;

    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(7),
    };
    let instance = next_server_carrier_path_instance_id();
    let scope = CarrierRateAuthorityScope::new(instance, PathMetricDirection::ServerToClient);
    let authority = NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope, 8_000_000, 1, 1, None, // StartupPrior (no operational rate yet)
    )
    .expect("startup native authority");
    let (commands, _rx) = reliable_path_command_channels(8);
    let commands = commands.with_native_rate_authority(authority.clone());
    let mut entry = output_entry(key, commands);
    entry.path_instance_id = instance;
    let startup_shape = authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            1,
            None,
            Duration::from_millis(200),
            Duration::from_millis(10),
            20_000,
            10_000,
            1_400,
            None,
            true,
        )
        .expect("startup shape");
    assert_eq!(
        startup_shape.basis(),
        CarrierRateAuthorityBasis::StartupPrior
    );

    let mut metrics = path_metrics(key, ServerPathMetricsSource::LocalSender, 200_000, 0, 0);
    metrics.metrics.rate_observed = false;
    metrics.metrics.pacing_rate_observed = false;
    metrics.metrics.loss_ppm = 80_000;
    metrics.metrics.loss_observed = true;
    let now = metrics.recorded_at;
    entry.native_scheduling_shape = Some(startup_shape);
    entry.local_path_metrics = Some(metrics);

    assert!(
        !server_output_has_bulk_rate_evidence_at(&entry, MuxLimits::default(), now),
        "Native QUIC in StartupPrior must NOT claim bulk rate evidence"
    );
    let snap = server_native_bulk_output_snapshot_at(
        &entry,
        0,
        TrafficClass::Throughput,
        MuxLimits::default(),
        Some(startup_shape),
    );
    assert_eq!(snap.loss_rate, 0.0, "datagram loss_rate remains isolated");
    assert!(
        snap.carrier_loss_rate
            .is_some_and(|loss| (loss - 0.08).abs() < 1e-6),
        "Native QUIC snapshot must project carrier_loss_rate=0.08, got {:?}",
        snap.carrier_loss_rate
    );

    // Once operational rate is published, has_bulk_rate_evidence becomes true.
    authority
        .publish_observation_for_test(1, 1, Some(20_000_000))
        .expect("publish operational native rate");
    let op_shape = authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            1,
            Some(20_000_000),
            Duration::from_millis(200),
            Duration::from_millis(10),
            200_000,
            100_000,
            1_400,
            Some(20_000_000),
            false,
        )
        .expect("operational shape");
    assert_eq!(
        op_shape.basis(),
        CarrierRateAuthorityBasis::NativeOperational
    );
    entry.native_scheduling_shape = Some(op_shape);
    assert!(
        server_output_has_bulk_rate_evidence_at(&entry, MuxLimits::default(), now),
        "Native QUIC in NativeOperational with finite rate must claim bulk rate evidence"
    );
}
