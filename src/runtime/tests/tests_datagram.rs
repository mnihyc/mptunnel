use super::*;
use crate::config::ResourceLimits;
use crate::protocol::{PathMetricDirection, PathUsage};
use crate::runtime::path::PathProofObservation;
#[cfg(feature = "lab-diagnostics")]
use crate::runtime::path::quic::metrics::QuicAckPollDiagnostics;
use crate::runtime::path::quic::metrics::UdpPathMetrics;

#[test]
fn mixed_bulk_striping_includes_unmeasured_endpoint_only_udp() {
    let tcp_path = "tcp://127.0.0.1:10142?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("tcp path");
    let udp_path = "quic://127.0.0.1:10143"
        .parse::<PathSpec>()
        .expect("udp path");
    let context = ClientPathContext::new(
        vec![tcp_path, udp_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_udp_path_probe_success(0, Duration::from_millis(1));

    assert!(
        context
            .ordered_reliable_bulk_striping_path_keys(
                MuxLimits::default().max_reliable_relay_chunk_bytes
            )
            .contains(&RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            })
    );
}

#[test]
fn measured_udp_delivery_rate_updates_next_datagram_order() {
    let hinted_slow_path = "quic://127.0.0.1:10019?initial-srtt-s=0.02&initial-rate-mbps=10"
        .parse::<PathSpec>()
        .expect("hinted slow path");
    let hinted_fast_path = "quic://127.0.0.1:10020?initial-srtt-s=0.02&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("hinted fast path");
    let context = ClientPathContext::new(
        vec![hinted_slow_path, hinted_fast_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        udp_candidate_indices(&context, 1024 * 1024, DEFAULT_SOCKS5_UDP_TTL_MS)
            .first()
            .copied(),
        Some(1)
    );

    context.mark_udp_datagram_path_delivery(
        0,
        PathDeliveryStats {
            payload_bytes: 1024 * 1024,
            first_payload_at: Some(Instant::now()),
            last_payload_at: Some(Instant::now() + Duration::from_millis(10)),
        },
    );

    assert_eq!(
        udp_candidate_indices(&context, 1024 * 1024, DEFAULT_SOCKS5_UDP_TTL_MS)
            .first()
            .copied(),
        Some(0)
    );
    let observation = context
        .health()
        .lock()
        .expect("client path health lock")
        .udp[0]
        .observation_at(Instant::now());
    let reliable_snapshot = path_snapshot(&context.udp_paths[0], 0, observation);
    assert!(observation.measured_rate_bps.is_some());
    assert!(observation.product_delivery_rate_bps.is_none());
    assert_eq!(observation.product_delivery_sample_bytes, 0);
    assert!(reliable_snapshot.product_progress_rate_bps.is_none());
    assert!(!reliable_snapshot.has_durable_product_progress);
}

#[test]
fn udp_datagram_feedback_updates_scheduler_health() {
    let lagging_path = "quic://127.0.0.1:10021?initial-srtt-s=0.25&initial-rate-mbps=1"
        .parse::<PathSpec>()
        .expect("lagging path");
    let observed_path = "quic://127.0.0.1:10022?initial-srtt-s=0.25&initial-rate-mbps=1"
        .parse::<PathSpec>()
        .expect("observed path");
    let context = ClientPathContext::new(
        vec![lagging_path, observed_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_udp_path_feedback(
        1,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(8),
            jitter: Duration::from_millis(1),
            loss_rate: Some(0.02),
            rate_sample: PathRateSample::new(1024 * 1024, Duration::from_millis(20)),
            rate_sample_expires_at: None,
        },
    );

    assert_eq!(
        udp_candidate_indices(&context, 4096, DEFAULT_SOCKS5_UDP_TTL_MS)
            .first()
            .copied(),
        Some(1)
    );
    let health = context.health().lock().expect("health lock");
    assert_eq!(health.udp[1].state, SchedulerPathState::Active);
    assert!(health.udp[1].measured_srtt_ms.is_some());
    assert!(health.udp[1].measured_jitter_ms.is_some());
    assert!(health.udp[1].measured_rate_bps.is_some());
    assert_eq!(health.udp[1].measured_loss_rate, Some(0.02));
}

#[test]
fn realtime_udp_datagram_feedback_beats_probe_only_paths() {
    let feedback_path = "quic://127.0.0.1:10144"
        .parse::<PathSpec>()
        .expect("feedback path");
    let probe_only_path = "quic://127.0.0.1:10145"
        .parse::<PathSpec>()
        .expect("control-only path");
    let context = ClientPathContext::new(
        vec![feedback_path, probe_only_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_udp_path_feedback(
        0,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(40),
            jitter: Duration::from_millis(4),
            loss_rate: Some(0.0),
            rate_sample: PathRateSample::new(1024 * 1024, Duration::from_millis(10)),
            rate_sample_expires_at: None,
        },
    );
    context.mark_udp_path_probe_success(1, Duration::from_millis(1));

    let association = UdpDatagramClientAssociation::new(context.clone());
    let candidates = context.ordered_udp_path_candidates_for_ttl(512, DEFAULT_SOCKS5_UDP_TTL_MS);
    assert_eq!(
        association.select_path_candidate(
            &candidates,
            &HashSet::new(),
            512,
            DEFAULT_SOCKS5_UDP_TTL_MS,
        ),
        Some(0)
    );
    assert_eq!(
        association.select_path_candidate(
            &candidates,
            &HashSet::from([0]),
            512,
            DEFAULT_SOCKS5_UDP_TTL_MS,
        ),
        Some(1)
    );
}

#[test]
fn endpoint_only_udp_datagram_uses_measured_eta_after_feedback() {
    let first_path = "quic://127.0.0.1:10146"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "quic://127.0.0.1:10147"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_udp_path_feedback(
        0,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(80),
            jitter: Duration::from_millis(4),
            loss_rate: Some(0.0),
            rate_sample: PathRateSample::new(1024 * 1024, Duration::from_millis(20)),
            rate_sample_expires_at: None,
        },
    );
    context.mark_udp_path_feedback(
        1,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(20),
            jitter: Duration::from_millis(2),
            loss_rate: Some(0.0),
            rate_sample: PathRateSample::new(1024 * 1024, Duration::from_millis(10)),
            rate_sample_expires_at: None,
        },
    );

    let association = UdpDatagramClientAssociation::new(context.clone());
    let candidates = context.ordered_udp_path_candidates_for_ttl(512, DEFAULT_SOCKS5_UDP_TTL_MS);
    assert_eq!(
        association.select_path_candidate(
            &candidates,
            &HashSet::new(),
            512,
            DEFAULT_SOCKS5_UDP_TTL_MS,
        ),
        Some(1),
        "endpoint-only startup order must stop dominating after path-scoped datagram feedback exists"
    );
}

#[test]
fn mixed_datagram_underlay_uses_tcp_when_tcp_eta_is_better() {
    let slow_udp = "quic://127.0.0.1:10148?initial-srtt-s=0.09&initial-rate-mbps=20"
        .parse::<PathSpec>()
        .expect("udp path");
    let fast_tcp =
        "tcp://127.0.0.1:10149?initial-srtt-s=0.015&initial-rate-mbps=100&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("tcp path");
    let context = ClientPathContext::new(
        vec![slow_udp, fast_tcp],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        DatagramClientAssociation::select_underlay(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS),
        Some(UnderlayProtocol::Tcp),
        "datagram underlay selection must be ETA/evidence driven, not UDP-first"
    );
}

#[test]
fn mixed_datagram_underlay_uses_udp_when_udp_eta_is_better() {
    let fast_udp = "quic://127.0.0.1:10150?initial-srtt-s=0.015&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("udp path");
    let slow_tcp =
        "tcp://127.0.0.1:10151?initial-srtt-s=0.09&initial-rate-mbps=20&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("tcp path");
    let context = ClientPathContext::new(
        vec![fast_udp, slow_tcp],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        DatagramClientAssociation::select_underlay(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS),
        Some(UnderlayProtocol::Udp)
    );
}

#[test]
fn realtime_underlay_scoring_uses_the_actual_datagram_size() {
    let low_latency_udp = "quic://127.0.0.1:10152?initial-srtt-s=0.02&initial-rate-mbps=1"
        .parse::<PathSpec>()
        .expect("udp path");
    let bulk_capacity_tcp =
        "tcp://127.0.0.1:10153?initial-srtt-s=0.08&initial-rate-mbps=100&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("tcp path");
    let context = ClientPathContext::new(
        vec![low_latency_udp, bulk_capacity_tcp],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        DatagramClientAssociation::select_underlay(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS),
        Some(UnderlayProtocol::Udp),
        "completion scoring must not replace a realtime packet with a bulk probe quantum"
    );
}

#[test]
fn udp_freshness_filter_rejects_paths_that_cannot_fit_ttl() {
    let high_latency_path = "quic://127.0.0.1:10023?initial-srtt-s=1&initial-rate-mbps=1"
        .parse::<PathSpec>()
        .expect("high latency path");
    let context = ClientPathContext::new(
        vec![high_latency_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert!(udp_candidate_indices(&context, 1024, 10).is_empty());
}

#[test]
fn realtime_udp_prefers_measured_model_before_unmeasured_startup_paths() {
    let first_path = "quic://127.0.0.1:10024"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "quic://127.0.0.1:10025"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        udp_candidate_indices(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS),
        vec![0, 1]
    );

    context.mark_udp_path_probe_success(0, Duration::from_millis(20));

    assert_eq!(
        udp_candidate_indices(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS),
        vec![0, 1]
    );
}

#[test]
fn cold_udp_acquisition_inventory_preserves_startup_order_and_unattempted_peer() {
    let context = ClientPathContext::new(
        vec![
            "quic://127.0.0.1:16210".parse().expect("first cold path"),
            "quic://127.0.0.1:16211".parse().expect("second cold path"),
        ],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");
    // A probe RTT alone did not end configured endpoint startup ordering.
    context.mark_udp_path_probe_success(1, Duration::from_millis(1));
    let candidates = context.ordered_udp_path_candidates_for_ttl(512, 30_000);
    assert_eq!(
        candidates
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    let mut association = UdpDatagramClientAssociation::new(context);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 30_000),
        Some(0)
    );
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::from([0]), 512, 30_000),
        Some(1)
    );
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::from([0, 1]), 512, 30_000),
        None
    );
    assert_eq!(
        association
            .ranked_path_candidates(512, 30_000)
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
}

#[test]
fn cold_udp_acquisition_inventory_keeps_backup_when_regular_cannot_fit_ttl() {
    let regular = "quic://127.0.0.1:16217".parse().expect("cold regular");
    let mut backup: PathSpec = "quic://127.0.0.1:16218".parse().expect("cold backup");
    backup.metadata.policy.backup = true;
    let context =
        ClientPathContext::new(vec![regular, backup], security(), ResourceLimits::default())
            .expect("context");
    // Native RTT evidence leaves configuration endpoint-only and supplies the
    // scheduler's transport timing. Product/probe elapsed time is diagnostic
    // and must not be relabeled as native RTT just to make this test pass.
    // The old configured helper removed backups before testing regular TTL.
    {
        let mut health = context.health().lock().expect("native timing fixture");
        health.udp[0].carrier_srtt_ms = Some(120_000.0);
        health.udp[0].carrier_rttvar_ms = Some(0.0);
        health.udp[1].carrier_srtt_ms = Some(1.0);
        health.udp[1].carrier_rttvar_ms = Some(0.0);
    }
    let candidates = context.ordered_udp_path_candidates_for_ttl(512, 1_000);
    assert_eq!(
        candidates
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![1]
    );
    let association = UdpDatagramClientAssociation::new(context);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1_000),
        Some(1)
    );
}

#[test]
fn udp_acquisition_inventory_preserves_each_model_preference_without_erasing_cold_peer() {
    for evidence in ["hint", "feedback", "probe_model"] {
        let cold = "quic://127.0.0.1:16212"
            .parse::<PathSpec>()
            .expect("cold peer");
        let mut preferred = "quic://127.0.0.1:16213"
            .parse::<PathSpec>()
            .expect("preferred path");
        if evidence == "hint" {
            preferred.metadata.initial_srtt_ms = Some(4_000);
        }
        let mut paths = vec![cold, preferred];
        if evidence == "probe_model" {
            // A non-endpoint-only configured entry selects the existing model
            // ranking branch, but is itself forbidden to carry datagrams.
            let mut control = "quic://127.0.0.1:16214"
                .parse::<PathSpec>()
                .expect("control path");
            control.metadata.policy.probe_only = true;
            paths.push(control);
        }
        let context =
            ClientPathContext::new(paths, security(), ResourceLimits::default()).expect("context");
        if evidence == "feedback" {
            context.mark_udp_path_feedback(
                1,
                UdpDatagramPathObservation {
                    rtt: Duration::from_secs(4),
                    jitter: Duration::ZERO,
                    loss_rate: Some(0.0),
                    rate_sample: PathRateSample::new(1024 * 1024, Duration::from_millis(10)),
                    rate_sample_expires_at: None,
                },
            );
        } else if evidence == "probe_model" {
            context.mark_udp_path_probe_success(1, Duration::from_secs(4));
        }
        let candidates = context.ordered_udp_path_candidates_for_ttl(512, 30_000);
        assert_eq!(
            candidates
                .iter()
                .map(|path| path.path_index)
                .collect::<Vec<_>>(),
            vec![1, 0],
            "{evidence}"
        );
        let mut association = UdpDatagramClientAssociation::new(context);
        assert_eq!(
            association.select_path_candidate(&candidates, &HashSet::new(), 512, 30_000),
            Some(1),
            "{evidence}"
        );
        assert_eq!(
            association.select_path_candidate(&candidates, &HashSet::from([1]), 512, 30_000),
            Some(0),
            "{evidence}"
        );
        assert_eq!(
            association
                .ranked_path_candidates(512, 30_000)
                .iter()
                .map(|path| path.path_index)
                .collect::<Vec<_>>(),
            vec![1, 0],
            "{evidence}"
        );
    }
}

#[test]
fn udp_acquisition_inventory_keeps_cold_regular_before_evidenced_backup() {
    let mut backup = "quic://127.0.0.1:16215?initial-srtt-s=0.01&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("evidenced backup");
    backup.metadata.policy.backup = true;
    let cold = "quic://127.0.0.1:16216".parse().expect("cold regular");
    let context = ClientPathContext::new(vec![backup, cold], security(), ResourceLimits::default())
        .expect("context");
    let candidates = context.ordered_udp_path_candidates_for_ttl(512, 30_000);
    assert_eq!(
        candidates
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![1, 0]
    );
    let mut association = UdpDatagramClientAssociation::new(context);
    association.last_successful_path = Some(0);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 30_000),
        Some(1)
    );
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::from([1]), 512, 30_000),
        Some(0)
    );
    assert_eq!(
        association
            .ranked_path_candidates(512, 30_000)
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![1, 0]
    );
}

#[test]
fn udp_acquisition_inventory_retains_policy_payload_and_ttl_fences() {
    let mut paths = (0..8)
        .map(|index| {
            format!("quic://127.0.0.1:{}", 16220 + index)
                .parse::<PathSpec>()
                .expect("candidate path")
        })
        .collect::<Vec<_>>();
    paths[1].metadata.policy.no_udp = true;
    paths[2].metadata.policy.probe_only = true;
    paths[5].metadata.max_datagram_payload_bytes = Some(512);
    paths[6].metadata.initial_srtt_ms = Some(120_000);
    paths[7].metadata.policy.backup = true;
    let context =
        ClientPathContext::new(paths, security(), ResourceLimits::default()).expect("context");
    {
        let mut health = context.health().lock().expect("health");
        health.udp[3].state = SchedulerPathState::Failed;
        health.udp[4].state = SchedulerPathState::Draining;
    }
    let candidates = context.ordered_udp_path_candidates_for_ttl(1024, 30_000);
    assert_eq!(
        candidates
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![0, 5, 7]
    );
    let mut association = UdpDatagramClientAssociation::new(context.clone());
    // Native/model payload capability remains an acquisition viability check.
    assert_eq!(
        association
            .ranked_path_candidates(1024, 30_000)
            .iter()
            .map(|path| path.path_index)
            .collect::<Vec<_>>(),
        vec![0, 7]
    );
    assert!(
        context
            .ordered_udp_path_candidates_for_ttl(1024, 0)
            .is_empty()
    );
}

#[test]
fn udp_association_suppression_prefers_survivor_without_dead_ending() {
    let blackhole_path = "quic://127.0.0.1:10026?initial-srtt-s=0.005&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("blackhole path");
    let survivor_path = "quic://127.0.0.1:10027?initial-srtt-s=0.02&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("survivor path");
    let context = ClientPathContext::new(
        vec![blackhole_path, survivor_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("ctx");
    let mut association = UdpDatagramClientAssociation::new(context);
    let candidates = [
        UdpPathCandidate {
            path_index: 0,
            eta_ms: 5.0,
            preferred: true,
        },
        UdpPathCandidate {
            path_index: 1,
            eta_ms: 20.0,
            preferred: true,
        },
    ];

    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1000),
        Some(0)
    );

    association.suppress_path_after_carrier_failure(0, Duration::from_millis(250), 1000);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1000),
        Some(1)
    );

    association.suppress_path_after_carrier_failure(1, Duration::from_millis(250), 1000);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1000),
        Some(0)
    );
}

#[test]
fn udp_association_keeps_successful_path_within_hysteresis_until_suppressed() {
    let steady_path = "quic://127.0.0.1:10031?initial-srtt-s=0.02&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("steady path");
    let peer_path = "quic://127.0.0.1:10032?initial-srtt-s=0.02&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("peer path");
    let context = ClientPathContext::new(
        vec![steady_path, peer_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("ctx");
    let mut association = UdpDatagramClientAssociation::new(context);
    let candidates = [
        UdpPathCandidate {
            path_index: 1,
            eta_ms: 20.0,
            preferred: true,
        },
        UdpPathCandidate {
            path_index: 0,
            eta_ms: 20.0,
            preferred: true,
        },
    ];

    association.last_successful_path = Some(0);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1000),
        Some(0)
    );

    association.suppress_path_after_carrier_failure(0, Duration::from_millis(250), 1000);
    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1000),
        Some(1)
    );
}

#[test]
fn udp_association_last_successful_path_is_only_hysteresis_hint() {
    let stale_path = "quic://127.0.0.1:10033?initial-srtt-s=0.02&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("stale path");
    let better_path = "quic://127.0.0.1:10034?initial-srtt-s=0.02&initial-rate-mbps=100"
        .parse::<PathSpec>()
        .expect("better path");
    let context = ClientPathContext::new(
        vec![stale_path, better_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("ctx");
    let mut association = UdpDatagramClientAssociation::new(context.clone());

    context.mark_udp_path_feedback(
        0,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(180),
            jitter: Duration::from_millis(5),
            loss_rate: Some(0.25),
            rate_sample: PathRateSample::new(512, Duration::from_millis(180)),
            rate_sample_expires_at: None,
        },
    );
    context.mark_udp_path_feedback(
        1,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(25),
            jitter: Duration::from_millis(2),
            loss_rate: Some(0.0),
            rate_sample: PathRateSample::new(512, Duration::from_millis(25)),
            rate_sample_expires_at: None,
        },
    );

    association.last_successful_path = Some(0);
    let candidates = context.ordered_udp_path_candidates_for_ttl(512, DEFAULT_SOCKS5_UDP_TTL_MS);

    assert_eq!(
        association.select_path_candidate(&candidates, &HashSet::new(), 512, 1000),
        Some(1),
        "last successful realtime datagram path is a hysteresis hint, not a sticky override over a substantially better live candidate"
    );
}

#[test]
fn datagram_response_timeout_is_terminal_product_expiry() {
    assert!(!datagram_underlay_error_is_retryable(
        &RuntimeError::DatagramResponseTimedOut
    ));
    assert!(!udp_datagram_error_is_path_retryable(
        &RuntimeError::DatagramResponseTimedOut
    ));

    assert!(runtime_error_is_datagram_response_timeout(
        &RuntimeError::DatagramResponseTimedOut
    ));
    assert!(!runtime_error_is_datagram_response_timeout(
        &RuntimeError::Protocol("other datagram protocol error")
    ));
    assert!(datagram_underlay_error_is_retryable(
        &RuntimeError::PathOpenTimedOut
    ));
}

#[test]
fn tcp_datagram_open_budget_is_ttl_bounded_and_reserves_an_alternative() {
    let ttl = Duration::from_millis(DEFAULT_SOCKS5_UDP_TTL_MS.into());
    let initial_pto = path_open_pto(None, false);
    assert_eq!(
        tcp_datagram_path_open_timeout(None, false, ttl),
        initial_pto
            .saturating_mul(path_open_pto_multiplier(None))
            .min(ttl)
    );
    assert_eq!(
        tcp_datagram_path_open_timeout(None, true, ttl),
        initial_pto
            .saturating_mul(path_open_serialized_exchanges(None))
            .min(ttl / 2)
    );

    let tight_ttl = Duration::from_millis(250);
    assert_eq!(
        tcp_datagram_path_open_timeout(None, false, tight_ttl),
        tight_ttl
    );
    assert_eq!(
        tcp_datagram_path_open_timeout(None, true, tight_ttl),
        tight_ttl / 2
    );
}

#[test]
fn fresh_tcp_datagram_carrier_keeps_initial_pto_floor_after_live_probe() {
    let path = "tcp://127.0.0.1:10130?initial-srtt-s=0.02&initial-rttvar-s=0.001&initial-rate-mbps=100&max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("TCP path");
    let context =
        ClientPathContext::new(vec![path], security(), ResourceLimits::default()).expect("context");
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    context.mark_tcp_path_probe_success(0, Duration::from_millis(20));
    context.health().lock().unwrap().tcp[0].set_peer_timing_for_test(20.0, 1.0);
    assert!(context.reliable_path_rtt_is_observed(key));
    assert!(path_open_pto(context.tcp_path_snapshot(0), true) < default_transport_pto());

    let ttl = Duration::from_secs(30);
    assert_eq!(
        tcp_datagram_path_open_timeout(context.tcp_path_snapshot(0), true, ttl),
        path_open_pto(context.tcp_path_snapshot(0), false)
            .saturating_mul(path_open_serialized_exchanges(context.tcp_path_snapshot(0))),
    );
    assert_eq!(
        tcp_datagram_path_open_timeout(context.tcp_path_snapshot(0), false, ttl),
        path_open_pto(context.tcp_path_snapshot(0), false)
            .saturating_mul(path_open_pto_multiplier(context.tcp_path_snapshot(0))),
    );
}

#[test]
fn udp_path_open_timeout_uses_adaptive_multipath_startup_budget() {
    let mut model = UdpPathRuntimeModel {
        response_timeout: Duration::from_millis(300),
        max_payload_bytes: MAX_PRODUCT_DATAGRAM_PAYLOAD_BYTES,
    };

    assert_eq!(
        udp_datagram_path_open_timeout(false, false, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        UDP_PATH_HANDSHAKE_TIMEOUT
    );
    assert_eq!(
        udp_datagram_path_open_timeout(true, true, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        Duration::from_millis(300)
    );
    assert_eq!(
        udp_datagram_path_open_timeout(false, true, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        Duration::from_millis(300)
    );

    model.response_timeout = Duration::from_millis(1);
    assert_eq!(
        udp_datagram_path_open_timeout(true, true, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        QUIC_TIMER_GRANULARITY
    );
    assert_eq!(
        udp_datagram_path_open_timeout(false, true, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        QUIC_TIMER_GRANULARITY
    );

    model.response_timeout = Duration::from_millis(65);
    assert_eq!(
        udp_datagram_path_open_timeout(false, true, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        Duration::from_millis(65)
    );

    model.response_timeout = UDP_PATH_HANDSHAKE_TIMEOUT + Duration::from_secs(1);
    assert_eq!(
        udp_datagram_path_open_timeout(true, true, model, DEFAULT_SOCKS5_UDP_TTL_MS),
        UDP_PATH_HANDSHAKE_TIMEOUT
    );
    assert_eq!(
        udp_datagram_path_open_timeout(false, false, model, 250),
        Duration::from_millis(250)
    );
}

#[test]
fn udp_runtime_model_backs_off_response_timeout_after_loss() {
    let stable = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 80.0, 30_000_000.0);
    let mut lossy = stable;
    lossy.loss_rate = 0.5;

    let stable_model = UdpPathRuntimeModel::from_snapshot(
        stable,
        DEFAULT_SOCKS5_UDP_TTL_MS,
        MAX_PRODUCT_DATAGRAM_PAYLOAD_BYTES,
    );
    let lossy_model = UdpPathRuntimeModel::from_snapshot(
        lossy,
        DEFAULT_SOCKS5_UDP_TTL_MS,
        MAX_PRODUCT_DATAGRAM_PAYLOAD_BYTES,
    );

    assert!(lossy_model.response_timeout > stable_model.response_timeout);
    assert!(
        lossy_model.response_timeout <= Duration::from_millis(DEFAULT_SOCKS5_UDP_TTL_MS.into())
    );
}

#[test]
fn udp_response_budget_tracks_live_loss_model() {
    let path = "quic://127.0.0.1:10036?initial-srtt-s=0.08&initial-rate-mbps=30"
        .parse::<PathSpec>()
        .expect("path");
    let context =
        ClientPathContext::new(vec![path], security(), ResourceLimits::default()).expect("ctx");
    let stable_model = context
        .udp_path_runtime_model(0, DEFAULT_SOCKS5_UDP_TTL_MS)
        .expect("stable model");
    let stable_budget = datagram_feedback_retry_budget(
        stable_model.response_timeout,
        DEFAULT_SOCKS5_UDP_TTL_MS,
        false,
    );
    assert!(stable_budget >= QUIC_TIMER_GRANULARITY);

    context.mark_udp_path_feedback(
        0,
        UdpDatagramPathObservation {
            rtt: Duration::from_millis(120),
            jitter: Duration::from_millis(0),
            loss_rate: Some(1.0),
            rate_sample: None,
            rate_sample_expires_at: None,
        },
    );

    let lossy_model = context
        .udp_path_runtime_model(0, DEFAULT_SOCKS5_UDP_TTL_MS)
        .expect("lossy model");
    let lossy_budget = datagram_feedback_retry_budget(
        lossy_model.response_timeout,
        DEFAULT_SOCKS5_UDP_TTL_MS,
        false,
    );
    assert!(lossy_budget > stable_budget);
    assert!(lossy_budget > Duration::from_millis(500));
}

#[test]
fn datagram_feedback_retry_budget_scales_from_ttl_slack_and_path_model() {
    let high_rtt_timeout = Duration::from_millis(900);
    let budget = datagram_feedback_retry_budget(high_rtt_timeout, DEFAULT_SOCKS5_UDP_TTL_MS, false);
    let low_rtt_budget =
        datagram_feedback_retry_budget(Duration::from_millis(50), DEFAULT_SOCKS5_UDP_TTL_MS, false);
    assert_eq!(budget, Duration::from_millis(2_700));
    assert_eq!(low_rtt_budget, Duration::from_millis(150));
    assert!(budget < Duration::from_millis(DEFAULT_SOCKS5_UDP_TTL_MS.into()));

    let tight_ttl_budget = datagram_feedback_retry_budget(high_rtt_timeout, 1_000, false);
    assert_eq!(tight_ttl_budget, Duration::from_millis(1_000));

    let alternative_budget =
        datagram_feedback_retry_budget(high_rtt_timeout, DEFAULT_SOCKS5_UDP_TTL_MS, true);
    assert_eq!(alternative_budget, high_rtt_timeout);
}

#[test]
fn tcp_datagram_response_timeout_uses_tcp_path_response_model() {
    let mut high_rtt_tcp =
        PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 250.0, 200_000_000.0);
    high_rtt_tcp.set_rttvar_for_test(20.0);

    let startup_timeout =
        tcp_datagram_response_timeout(high_rtt_tcp, None, None, DEFAULT_SOCKS5_UDP_TTL_MS);
    assert!(startup_timeout >= transport_pto_from_snapshot(Some(high_rtt_tcp)));
    assert!(startup_timeout <= Duration::from_millis(DEFAULT_SOCKS5_UDP_TTL_MS.into()));

    let tight_ttl_timeout = tcp_datagram_response_timeout(high_rtt_tcp, None, None, 500);
    assert!(tight_ttl_timeout <= Duration::from_millis(500));

    let observed_timeout = tcp_datagram_response_timeout(
        high_rtt_tcp,
        Some(Duration::from_millis(300)),
        Some(Duration::from_millis(80)),
        DEFAULT_SOCKS5_UDP_TTL_MS,
    );
    assert_eq!(observed_timeout, Duration::from_millis(645));
}

#[test]
fn udp_edge_live_target_limit_stays_bounded_by_codec_sized_responses() {
    let path = "quic://127.0.0.1:10183".parse().expect("path");
    let resources = ResourceLimits {
        max_datagram_queue_bytes: ResourceLimits::default().max_payload_bytes * 3,
        ..ResourceLimits::default()
    };
    let context = ClientPathContext::new(vec![path], security(), resources).expect("context");

    assert_eq!(udp_edge_lane_limit(context.mux_limits), 3);
}

#[test]
fn prospective_tcp_open_load_spreads_new_streams_and_releases_on_drop() {
    let first_path =
        "tcp://127.0.0.1:10021?initial-srtt-s=0.01&initial-rate-mbps=10&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("first path");
    let second_path =
        "tcp://127.0.0.1:10022?initial-srtt-s=0.01&initial-rate-mbps=10&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let load = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Latency,
        )
        .expect("prospective TCP open load");
    assert_eq!(
        context
            .ordered_tcp_path_indices(TrafficClass::Latency, 512)
            .first()
            .copied(),
        Some(1)
    );

    drop(load);
    assert_eq!(
        context
            .ordered_tcp_path_indices(TrafficClass::Latency, 512)
            .first()
            .copied(),
        Some(0)
    );
    let health = context.health().lock().expect("health lock");
    assert_eq!(health.tcp[0].active_flows, 0);
    assert_eq!(health.tcp[0].relay_bytes_in_flight, 0);
}

#[test]
fn prospective_interactive_tcp_open_pushes_bulk_to_other_path() {
    let low_latency_path =
        "tcp://127.0.0.1:10123?initial-srtt-s=0.02&initial-rate-mbps=100&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("low latency path");
    let bulk_candidate_path =
        "tcp://127.0.0.1:10124?initial-srtt-s=0.18&initial-rate-mbps=100&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("bulk candidate path");
    let context = ClientPathContext::new(
        vec![low_latency_path, bulk_candidate_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let _interactive_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Latency,
        )
        .expect("prospective interactive TCP open");
    context.mark_tcp_path_delivery(
        1,
        PathDeliveryStats {
            payload_bytes: 4 * 1024 * 1024,
            first_payload_at: Some(Instant::now()),
            last_payload_at: Some(Instant::now() + Duration::from_millis(40)),
        },
    );

    assert_eq!(
        context
            .ordered_tcp_path_indices(TrafficClass::Throughput, 4 * 1024 * 1024)
            .first()
            .copied(),
        Some(1)
    );
    assert_eq!(
        context
            .ordered_tcp_path_indices(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES)
            .first()
            .copied(),
        Some(0)
    );
}

#[test]
fn endpoint_only_tcp_startup_preserves_configured_order_on_equal_scores() {
    let first_path = "tcp://127.0.0.1:10121?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10122?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        context
            .ordered_tcp_path_indices(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES)
            .first()
            .copied(),
        Some(0)
    );
}

#[test]
fn endpoint_only_tcp_realtime_datagrams_preserve_configured_order() {
    let first_path = "tcp://127.0.0.1:10135?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10136?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_tcp_path_failure(0);
    context.mark_tcp_path_probe_success(1, Duration::from_millis(1));

    assert_eq!(
        context.ordered_tcp_path_indices(TrafficClass::RealtimeDatagram, PATH_OPEN_SCORE_BYTES),
        vec![0, 1]
    );

    // A repeated failure fences path 0 only beside a live alternative carrier;
    // the probe sample above is not authenticated carrier readiness.
    context.health().lock().expect("health lock").tcp[1].mutate_eligibility(|record| {
        record.install_tcp_peer_usage(
            PathId(1),
            next_carrier_path_instance_id(),
            0,
            PathUsage::Available,
        );
    });
    context.mark_tcp_path_failure(0);
    assert_eq!(
        context.ordered_tcp_path_indices(TrafficClass::RealtimeDatagram, PATH_OPEN_SCORE_BYTES),
        vec![1]
    );
}

#[test]
fn endpoint_only_tcp_startup_validates_order_before_noisy_probe_scores() {
    let first_path = "tcp://127.0.0.1:10125?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10126?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_tcp_path_failure(0);
    context.mark_tcp_path_probe_success(1, Duration::from_millis(1));

    assert_eq!(
        context.ordered_tcp_path_indices(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES),
        vec![0, 1]
    );

    // A repeated failure fences path 0 only beside a live alternative carrier;
    // the probe sample above is not authenticated carrier readiness.
    context.health().lock().expect("health lock").tcp[1].mutate_eligibility(|record| {
        record.install_tcp_peer_usage(
            PathId(1),
            next_carrier_path_instance_id(),
            0,
            PathUsage::Available,
        );
    });
    context.mark_tcp_path_failure(0);
    assert_eq!(
        context.ordered_tcp_path_indices(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES),
        vec![1]
    );
}

#[test]
fn endpoint_only_tcp_interactive_opens_spread_active_load_without_probe_noise() {
    let low_latency_path = "tcp://127.0.0.1:10129?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("low latency path");
    let high_latency_path = "tcp://127.0.0.1:10130?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("high latency path");
    let poor_path = "tcp://127.0.0.1:10131?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("poor path");
    let context = ClientPathContext::new(
        vec![low_latency_path, high_latency_path, poor_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let _interactive_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Latency,
        )
        .expect("prospective interactive TCP open");
    context.mark_tcp_path_probe_success(2, Duration::from_millis(1));

    assert_eq!(
        context.ordered_tcp_path_indices(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES),
        vec![1, 2, 0]
    );
}

#[test]
fn endpoint_only_tcp_open_reservations_prefer_authenticated_readiness_timing() {
    let first_path = "tcp://127.0.0.1:10162?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10163?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let probe_noisy_path = "tcp://127.0.0.1:10164?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("probe noisy path");
    let context = ClientPathContext::new(
        vec![first_path, second_path, probe_noisy_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    {
        let mut health = context.health().lock().expect("health lock");
        for (index, readiness_rtt) in [(0, 20), (1, 80)] {
            health.tcp[index].install_tcp_peer_usage(
                PathId(index as u16),
                next_carrier_path_instance_id(),
                0,
                PathUsage::Available,
            );
            health.tcp[index]
                .set_peer_timing_for_test(readiness_rtt as f64, readiness_rtt as f64 / 8.0);
        }
    }
    // A generic probe is not authenticated carrier readiness and must not
    // displace either exact carrier despite its lower sample.
    context.mark_tcp_path_probe_success(2, Duration::from_millis(1));

    let first = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("first reservation");
    let second = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("second reservation");

    assert_eq!(first.key().underlay, UnderlayProtocol::Tcp);
    assert_eq!(first.key().index, 0);
    assert_eq!(second.key().underlay, UnderlayProtocol::Tcp);
    assert_eq!(second.key().index, 0);

    context.mark_tcp_path_reserved_open_success(first.key().index, Duration::from_millis(20));
    context.mark_tcp_path_reserved_open_success(second.key().index, Duration::from_millis(80));
    drop(first);
    drop(second);

    let health = context.health().lock().expect("health lock");
    assert_eq!(health.tcp[0].active_flows, 0);
    assert_eq!(health.tcp[1].active_flows, 0);
    assert_eq!(health.tcp[0].relay_bytes_in_flight, 0);
    assert_eq!(health.tcp[1].relay_bytes_in_flight, 0);
}

#[test]
fn endpoint_only_mixed_reservation_prefers_proven_low_rtt_over_unproven_idle_path() {
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:10173?max-tcp-carriers=1"
                .parse::<PathSpec>()
                .expect("TCP path"),
            "quic://127.0.0.1:10174"
                .parse::<PathSpec>()
                .expect("UDP path"),
        ],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");
    let first_path_instance_id = crate::model::path::next_carrier_path_instance_id();
    context.health().lock().expect("client path health").tcp[0].mutate_eligibility(|record| {
        record.install_tcp_peer_usage(PathId(0), first_path_instance_id, 0, PathUsage::Available);
    });

    let first = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("first reservation");
    assert_eq!(first.key().underlay, UnderlayProtocol::Tcp);
    context.mark_relay_path_proof_observation(
        UnderlayProtocol::Tcp,
        0,
        first_path_instance_id,
        PathProofObservation {
            proof_id: 1,
            elapsed: Duration::from_millis(40),
            sent_at: Instant::now(),
        },
    );

    context.health().lock().expect("health lock").tcp[0].set_peer_timing_for_test(40.0, 5.0);
    let second = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("second reservation");
    assert_eq!(second.key().underlay, UnderlayProtocol::Tcp);
}

#[test]
fn endpoint_only_tcp_bulk_load_spreads_replacement_without_realtime_work() {
    let first_path = "tcp://127.0.0.1:10166?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10167?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let _bulk_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Throughput,
        )
        .expect("prospective bulk TCP open");

    let reserved = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("interactive reservation");
    assert_eq!(reserved.key().underlay, UnderlayProtocol::Tcp);
    assert_eq!(reserved.key().index, 1);
}

#[test]
fn endpoint_only_tcp_bulk_load_keeps_new_interactive_streams_latency_first_with_realtime_work() {
    let first_path = "tcp://127.0.0.1:10168?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10169?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let udp_path = "quic://127.0.0.1:10170"
        .parse::<PathSpec>()
        .expect("udp path");
    let context = ClientPathContext::new(
        vec![first_path, second_path, udp_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let _bulk_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Throughput,
        )
        .expect("prospective bulk TCP open");
    let _realtime_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
            TrafficClass::RealtimeDatagram,
        )
        .expect("prospective realtime QUIC open");

    let reserved = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("interactive reservation");
    assert_eq!(reserved.key().underlay, UnderlayProtocol::Tcp);
    assert_eq!(reserved.key().index, 1);
}

#[test]
fn endpoint_only_tcp_bulk_and_interactive_load_keep_new_interactive_streams_latency_first() {
    let first_path = "tcp://127.0.0.1:10171?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "tcp://127.0.0.1:10172?max-tcp-carriers=1"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let _bulk_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Throughput,
        )
        .expect("prospective bulk TCP open");
    let _interactive_open = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            TrafficClass::Latency,
        )
        .expect("prospective interactive TCP open");

    let reserved = context
        .reserve_reliable_stream_path(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES, &[])
        .expect("interactive reservation");
    assert_eq!(reserved.key().underlay, UnderlayProtocol::Tcp);
    assert_eq!(reserved.key().index, 1);
}

#[test]
fn hinted_tcp_startup_uses_configured_metrics_before_order() {
    let high_latency_path =
        "tcp://127.0.0.1:10127?initial-srtt-s=0.2&initial-rate-mbps=100&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("high latency path");
    let low_latency_path =
        "tcp://127.0.0.1:10128?initial-srtt-s=0.01&initial-rate-mbps=100&max-tcp-carriers=1"
            .parse::<PathSpec>()
            .expect("low latency path");
    let context = ClientPathContext::new(
        vec![high_latency_path, low_latency_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    assert_eq!(
        context
            .ordered_tcp_path_indices(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES)
            .first()
            .copied(),
        Some(1)
    );
}

#[test]
fn quic_path_metrics_feed_path_model_without_fake_bulk_evidence() {
    let path = "quic://127.0.0.1:10129"
        .parse::<PathSpec>()
        .expect("udp path");
    let context =
        ClientPathContext::new(vec![path], security(), ResourceLimits::default()).expect("context");
    let now = Instant::now();
    let path_instance_id = crate::model::path::next_carrier_path_instance_id();

    {
        let mut health = context.health().lock().expect("health lock");
        health.udp[0].install_peer_usage(path_instance_id, 0, PathUsage::Available);
        health.udp[0].mark_quic_path_metrics(
            path_instance_id,
            UdpPathMetrics {
                feedback_totals: Default::default(),
                native_delivery: None,
                controller_path_epoch: 1,
                direction: PathMetricDirection::ClientToServer,
                srtt: Duration::from_millis(42),
                rttvar: Duration::from_millis(7),
                rtt_observed: true,
                delivery_rate_bps: 300_000_000.0,
                pacing_rate_bps: 300_000_000.0,
                controller_bandwidth_bps: None,
                inflight_hi: 512 * 1024,
                bytes_in_flight: 48 * 1024,
                pending_bytes: 64 * 1024,
                loss_ppm: None,
                ecn_ppm: None,
                app_limited: true,
                ack_derived_data_seen: false,
                delivery_sample_count: 0,
                delivery_sample_bytes: 0,
                last_delivery_sample_at: None,
                bulk_proof_expires_at: None,
                latest_delivery_sample_bytes: 0,
                latest_delivery_sample_count: 0,
                latest_carrier_ack_elapsed: None,
                latest_rate_sample_elapsed: None,
                #[cfg(feature = "lab-diagnostics")]
                ack_poll: QuicAckPollDiagnostics::default(),
            },
        );
    }

    let snapshot = context.udp_path_snapshot(0).expect("snapshot");
    assert_eq!(snapshot.transport_timing().srtt_ms(), 42.0);
    assert_eq!(snapshot.transport_timing().rttvar_ms(), 7.0);
    assert_eq!(snapshot.bytes_in_flight, 48 * 1024);
    assert_eq!(snapshot.queue_bytes, 16 * 1024);
    assert_eq!(snapshot.carrier_inflight_limit_bytes, 512 * 1024);
    assert!(
        !context.relay_path_has_bulk_model_evidence(UnderlayProtocol::Udp, 0),
        "carrier RTT/liveness alone must not promote a UDP path for ordinary bulk"
    );

    {
        let mut health = context.health().lock().expect("health lock");
        health.udp[0].mark_quic_path_metrics(
            path_instance_id,
            UdpPathMetrics {
                feedback_totals: Default::default(),
                native_delivery: None,
                controller_path_epoch: 1,
                direction: PathMetricDirection::ClientToServer,
                srtt: Duration::from_millis(42),
                rttvar: Duration::from_millis(7),
                rtt_observed: true,
                delivery_rate_bps: 300_000_000.0,
                pacing_rate_bps: 300_000_000.0,
                controller_bandwidth_bps: None,
                inflight_hi: 512 * 1024,
                bytes_in_flight: 48 * 1024,
                pending_bytes: 64 * 1024,
                loss_ppm: Some(0),
                ecn_ppm: None,
                app_limited: false,
                ack_derived_data_seen: true,
                delivery_sample_count: 2,
                delivery_sample_bytes: 512 * 1024,
                last_delivery_sample_at: Some(now),
                bulk_proof_expires_at: Some(now + Duration::from_secs(1)),
                latest_delivery_sample_bytes: 512 * 1024,
                latest_delivery_sample_count: 2,
                latest_carrier_ack_elapsed: Some(Duration::from_millis(20)),
                latest_rate_sample_elapsed: Some(Duration::from_millis(20)),
                #[cfg(feature = "lab-diagnostics")]
                ack_poll: QuicAckPollDiagnostics::default(),
            },
        );
    }

    let snapshot = context.udp_path_snapshot(0).expect("snapshot");
    assert_eq!(snapshot.delivery_rate_bps, 300_000_000.0);
    assert!(
        context.relay_path_has_bulk_model_evidence(UnderlayProtocol::Udp, 0),
        "ACK-derived carrier delivery samples should become bulk model evidence"
    );
}

#[test]
fn prospective_udp_open_load_spreads_new_associations_and_releases_on_drop() {
    let first_path = "quic://127.0.0.1:10031?initial-srtt-s=0.01&initial-rate-mbps=10"
        .parse::<PathSpec>()
        .expect("first path");
    let second_path = "quic://127.0.0.1:10032?initial-srtt-s=0.01&initial-rate-mbps=10"
        .parse::<PathSpec>()
        .expect("second path");
    let context = ClientPathContext::new(
        vec![first_path, second_path],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    context.mark_udp_path_probe_success(1, Duration::from_millis(1));
    let load = context
        .reserve_relay_path_load(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
            TrafficClass::RealtimeDatagram,
        )
        .expect("prospective UDP open load");
    assert_eq!(
        udp_candidate_indices(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS)
            .first()
            .copied(),
        Some(1)
    );

    drop(load);
    assert!(udp_candidate_indices(&context, 512, DEFAULT_SOCKS5_UDP_TTL_MS).contains(&0));
    let health = context.health().lock().expect("health lock");
    assert_eq!(health.udp[0].active_flows, 0);
    assert_eq!(health.udp[0].relay_bytes_in_flight, 0);
}
