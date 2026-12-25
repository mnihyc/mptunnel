use super::*;

fn bulk_evidence(qualified: bool) -> BulkAdmissionEvidence {
    BulkAdmissionEvidence {
        product_assignment_qualified: qualified,
        fresh_completion_rate: qualified,
    }
}
use crate::model::capacity::{
    PATH_OPEN_SCORE_BYTES, reliable_bulk_carrier_feed_quantum_bytes,
    reliable_path_startup_sample_limit_bytes,
};
use crate::protocol::{PathId, PathUsage, UnderlayProtocol};

fn mbps(value: f64) -> f64 {
    value * 1_000_000.0
}

fn publish_configured_product(snapshot: &mut PathSnapshot, mux_limits: MuxLimits) {
    snapshot.data_level_limit_bytes =
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;
}

fn candidate(index: usize, eta_ms: f64, srtt_ms: f64, rate_mbps: f64) -> BulkPathCandidate {
    let mut snapshot = PathSnapshot::new(
        PathId(index as u16),
        UnderlayProtocol::Udp,
        srtt_ms,
        mbps(rate_mbps),
    );
    snapshot.data_level_limit_bytes =
        reliable_bulk_product_windows(MuxLimits::default()).per_output_product_limit_bytes;
    BulkPathCandidate {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index,
        },
        eta_ms,
        has_liveness_evidence: true,
        has_path_proof_evidence: false,
        has_ack_data_evidence: true,
        has_bulk_rate_evidence: true,
        has_sender_delivery_evidence: true,
        snapshot,
    }
}

#[test]
fn bulk_striping_excludes_backup_while_available_candidate_is_schedulable() {
    let available = candidate(0, 100.0, 80.0, 100.0);
    let mut faster_backup = candidate(1, 10.0, 10.0, 1_000.0);
    faster_backup.snapshot.peer_usage = Some(PathUsage::Backup);

    let admitted = bulk_striping_admitted_candidates(
        [faster_backup, available],
        64 * 1024,
        MuxLimits::default(),
        |left, right| left.index.cmp(&right.index),
    );

    assert_eq!(
        admitted
            .iter()
            .map(|candidate| candidate.key.index)
            .collect::<Vec<_>>(),
        vec![0]
    );
}

#[test]
fn validated_quic_path_remains_available_before_rate_matures() {
    let proven = candidate(0, 100.0, 180.0, 200.0);
    let mut validated = candidate(1, 200.0, 180.0, 1.0);
    validated.has_path_proof_evidence = true;
    validated.has_ack_data_evidence = false;
    validated.has_bulk_rate_evidence = false;
    validated.has_sender_delivery_evidence = false;

    let admitted = bulk_striping_admitted_candidates(
        [proven, validated],
        64 * 1024,
        MuxLimits::default(),
        |left, right| left.index.cmp(&right.index),
    );

    assert_eq!(
        admitted
            .iter()
            .map(|candidate| candidate.key.index)
            .collect::<Vec<_>>(),
        vec![0, 1],
        "QUIC path validation permits ordinary startup data while native congestion control and the MPP reorder window bound flight"
    );
}

#[test]
fn validated_tcp_path_remains_available_before_rate_matures() {
    let mut proven = candidate(0, 100.0, 180.0, 200.0);
    proven.key.underlay = UnderlayProtocol::Tcp;
    proven.snapshot.underlay = UnderlayProtocol::Tcp;
    let mut validated = candidate(1, 200.0, 180.0, 1.0);
    validated.key.underlay = UnderlayProtocol::Tcp;
    validated.snapshot.underlay = UnderlayProtocol::Tcp;
    validated.has_path_proof_evidence = true;
    validated.has_ack_data_evidence = false;
    validated.has_bulk_rate_evidence = false;
    validated.has_sender_delivery_evidence = false;

    let admitted = bulk_striping_admitted_candidates(
        [proven, validated],
        64 * 1024,
        MuxLimits::default(),
        |left, right| left.index.cmp(&right.index),
    );

    assert_eq!(
        admitted
            .iter()
            .map(|candidate| candidate.key.index)
            .collect::<Vec<_>>(),
        vec![0, 1],
        "TCP path validation permits bounded product startup while native TCP owns congestion and recovery"
    );
}

#[test]
fn validated_quic_path_remains_available_beside_active_unmeasured_work() {
    let mut active = candidate(0, 100.0, 180.0, 1.0);
    active.key.underlay = UnderlayProtocol::Tcp;
    active.snapshot.underlay = UnderlayProtocol::Tcp;
    active.has_bulk_rate_evidence = false;
    active.has_sender_delivery_evidence = false;
    active.snapshot.active_flows = 1;

    let mut validated = candidate(1, 200.0, 180.0, 1.0);
    validated.has_path_proof_evidence = true;
    validated.has_ack_data_evidence = false;
    validated.has_bulk_rate_evidence = false;
    validated.has_sender_delivery_evidence = false;

    let admitted = bulk_striping_admitted_candidates(
        [active, validated],
        64 * 1024,
        MuxLimits::default(),
        |left, right| left.index.cmp(&right.index),
    );

    assert_eq!(
        admitted
            .iter()
            .map(|candidate| candidate.key)
            .collect::<Vec<_>>(),
        vec![active.key, validated.key],
    );
}

#[test]
fn global_discovery_keeps_second_same_underlay_structural_candidate() {
    let admitted = bulk_striping_admitted_paths(
        vec![
            candidate(0, 1000.0, 250.0, 100.0),
            candidate(1, 1004.0, 260.0, 100.0),
        ],
        64 * 1024,
        MuxLimits::default(),
    );

    assert_eq!(admitted.len(), 2);
    assert_eq!(admitted[1].key.index, 1);
}

#[test]
fn same_underlay_candidate_with_sub_quantum_debt_still_gets_one_service_quantum() {
    let payload_bytes = 64 * 1024;
    let best = candidate(0, 1000.0, 80.0, 200.0);
    let mut alternate = candidate(1, 1001.0, 80.0, 200.0);
    alternate.snapshot.carrier_inflight_limit_bytes = payload_bytes as u64;
    alternate.snapshot.bytes_in_flight = 34;
    alternate.snapshot.data_level_bytes_in_flight = 34;

    let admitted =
        bulk_striping_admitted_paths(vec![best, alternate], payload_bytes, MuxLimits::default());

    assert_eq!(
        admitted
            .iter()
            .map(|candidate| candidate.key.index)
            .collect::<Vec<_>>(),
        vec![0, 1],
        "same-underlay admission is quantum-granular: tiny existing product debt should not suppress one otherwise-admissible service quantum"
    );
}

#[test]
fn global_discovery_keeps_optional_measurement_completion_policy_separate() {
    let mut best = candidate(0, 1000.0, 250.0, 300.0);
    best.snapshot.confidence = 1.0;
    let mut cross_underlay = candidate(1, 5000.0, 260.0, 250.0);
    cross_underlay.key.underlay = UnderlayProtocol::Tcp;
    cross_underlay.snapshot.underlay = UnderlayProtocol::Tcp;
    cross_underlay.snapshot.confidence = 1.0;
    let admitted =
        bulk_striping_admitted_paths(vec![best, cross_underlay], 64 * 1024, MuxLimits::default());

    assert_eq!(admitted.len(), 2);
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(
            BulkAdmissionCheck {
                best_snapshot: best.snapshot,
                best_eta_ms: best.eta_ms,
                candidate_snapshot: cross_underlay.snapshot,
                candidate_eta_ms: cross_underlay.eta_ms,
                payload_bytes: 64 * 1024,
                mux_limits: MuxLimits::default(),
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 0,
            },
            0,
            bulk_evidence(true),
        ),
        Some("ecf_no_completion_gain"),
        "the optional measurement owner may still decline an inferred-late annotation",
    );
}

#[test]
fn qualified_first_path_uses_published_product_p_not_native_bdp() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 50.0, mbps(50.0));
    candidate.carrier_delivery_rate_bps = Some(mbps(50.0));
    publish_configured_product(&mut candidate, mux_limits);
    let limit = bulk_product_inflight_limit_bytes(
        candidate,
        64 * 1024,
        mux_limits,
        BulkCandidatePosition::FirstPath,
        true,
    );

    assert_eq!(
        limit,
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
    );
}

#[test]
fn explicit_data_level_service_window_preserves_bounded_carrier_feed_headroom() {
    let mut candidate = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 80.0, mbps(1.0));
    candidate.has_durable_product_progress = true;
    candidate.data_level_limit_bytes = 1_000_000;

    let limit = bulk_product_inflight_limit_bytes(
        candidate,
        64 * 1024,
        MuxLimits::default(),
        BulkCandidatePosition::AdditionalPath,
        true,
    );

    assert_eq!(
        limit, 1_000_000,
        "admission must honor the capacity model's already-bounded carrier feed window"
    );
}

#[test]
fn first_ranked_tcp_candidate_obeys_data_sequence_service_window() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        max_stream_window_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut active = candidate(0, 10.0, 50.0, 80.0);
    active.key.underlay = UnderlayProtocol::Tcp;
    active.snapshot.underlay = UnderlayProtocol::Tcp;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.bytes_in_flight = 256 * 1024;
    active.snapshot.queue_bytes = 256 * 1024;
    let service_window = 1024 * 1024_u64;
    active.snapshot.has_durable_product_progress = true;
    active.snapshot.data_level_limit_bytes = service_window;
    active.snapshot.data_level_bytes_in_flight = service_window - payload as u64;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "the first-ranked TCP candidate remains schedulable within measured service credit"
    );

    active.snapshot.data_level_bytes_in_flight = service_window;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 0,
        }),
        Some("inflight_limit"),
        "ranking cannot mint Data Sequence credit beyond the service window"
    );

    active.snapshot.data_level_bytes_in_flight = service_window;
    active.snapshot.data_level_limit_bytes = service_window * 2;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "measured Data ACK service growth must reopen placement without reclassifying the path"
    );
}

#[test]
fn first_ranked_quic_candidate_obeys_data_sequence_service_window() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        max_stream_window_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut active = candidate(0, 10.0, 50.0, 80.0);
    let service_window = 1024 * 1024_u64;
    active.snapshot.has_durable_product_progress = true;
    active.snapshot.data_level_limit_bytes = service_window;
    active.snapshot.data_level_bytes_in_flight = service_window - payload as u64;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "the first-ranked QUIC candidate may feed within its data-level service window"
    );

    active.snapshot.data_level_bytes_in_flight = service_window;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 0,
        }),
        Some("inflight_limit"),
        "native QUIC backpressure and ranked Data Sequence admission remain separate resources"
    );

    active.snapshot.data_level_limit_bytes = service_window * 2;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "measured Data ACK service growth must reopen QUIC placement without fixed path classification"
    );
}

#[test]
fn sampled_native_shape_does_not_rewrite_product_credit_or_gate_assignment() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        max_stream_window_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let mut active = candidate(0, 10.0, 50.0, 80.0);
        active.key.underlay = underlay;
        active.snapshot.underlay = underlay;
        active.snapshot.has_durable_product_progress = true;
        active.snapshot.carrier_inflight_limit_bytes = 64 * 1024;
        active.snapshot.queue_bytes = 8 * 1024 * 1024;
        active.snapshot.bytes_in_flight = 8 * 1024 * 1024;
        active.snapshot.data_level_limit_bytes = 64 * 1024 * 1024;
        active.snapshot.data_level_bytes_in_flight = 0;

        assert_eq!(
            bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
                best_snapshot: active.snapshot,
                best_eta_ms: active.eta_ms,
                candidate_snapshot: active.snapshot,
                candidate_eta_ms: active.eta_ms,
                payload_bytes: payload,
                mux_limits,
                position: BulkCandidatePosition::ContiguousFrontier,
                stream_ordering_debt_bytes: 0,
            }),
            None,
            "sampled native queue and flight cannot install a second Product admission controller",
        );
    }
}

#[test]
fn tcp_frontier_exhausts_fixed_product_window_until_data_ack_reopens_it() {
    let mux_limits = MuxLimits::default();
    let payload = 64 * 1024;
    let mut active = candidate(0, 10.0, 50.0, 80.0);
    active.key.underlay = UnderlayProtocol::Tcp;
    active.snapshot.underlay = UnderlayProtocol::Tcp;
    active.snapshot.has_durable_product_progress = true;
    active.snapshot.carrier_inflight_limit_bytes = 0;
    active.snapshot.data_level_limit_bytes = payload as u64;
    active.snapshot.data_level_bytes_in_flight = payload as u64 - 1;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: 0,
        }),
        Some("inflight_limit"),
        "a hard Product envelope rejects a command quantum that would cross P"
    );

    active.snapshot.data_level_bytes_in_flight = payload as u64;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: 0,
        }),
        Some("inflight_limit"),
        "native writer progress cannot renew Product credit before MPP DataACK lowers exact debt",
    );

    active.snapshot.data_level_bytes_in_flight = 0;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "an exact Product release that makes one complete command quantum available reopens the fixed total window",
    );
}

#[test]
fn quic_contiguous_frontier_uses_product_authority_and_writer_native_backpressure() {
    let mux_limits = MuxLimits::default();
    let payload = 64 * 1024;
    let native_window = 1024 * 1024_u64;
    let product_window = 2 * 1024 * 1024_u64;
    let mut active = candidate(0, 10.0, 100.0, 80.0);
    active.snapshot.carrier_inflight_limit_bytes = native_window;
    active.snapshot.data_level_limit_bytes = product_window;
    active.snapshot.data_level_bytes_in_flight = product_window - payload as u64;
    active.snapshot.bytes_in_flight = native_window;

    let suppression = |snapshot| {
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: 0,
        })
    };

    assert_eq!(suppression(active.snapshot), None);

    let mut product_full = active.snapshot;
    product_full.data_level_bytes_in_flight = product_window;
    assert_eq!(
        suppression(product_full),
        Some("inflight_limit"),
        "native ACK progress cannot recycle N into Product credit while unique debt equals P",
    );

    let mut native_full = active.snapshot;
    native_full.queue_bytes = payload as u64;
    assert_eq!(
        suppression(native_full),
        None,
        "sampled carrier queue and flight remain advisory after Product authority is established",
    );

    let mut reopened = product_full;
    reopened.data_level_bytes_in_flight = product_window - payload as u64;
    reopened.bytes_in_flight = native_window;
    assert_eq!(
        suppression(reopened),
        None,
        "DataACK release and native drain together restore contiguous work conservation",
    );
}

#[test]
fn additional_quic_path_keeps_hol_authority_beside_product_window() {
    let mux_limits = MuxLimits::default();
    let payload = 64 * 1024;
    let best = candidate(0, 500.0, 100.0, 20.0);
    let mut extra = candidate(1, 10.0, 100.0, 500.0);
    extra.snapshot.carrier_inflight_limit_bytes = 1024 * 1024;
    extra.snapshot.data_level_limit_bytes = 8 * 1024 * 1024;
    extra.snapshot.bytes_in_flight = 1024 * 1024 + payload as u64;
    let mut check = BulkAdmissionCheck {
        best_snapshot: best.snapshot,
        best_eta_ms: best.eta_ms,
        candidate_snapshot: extra.snapshot,
        candidate_eta_ms: extra.eta_ms,
        payload_bytes: payload,
        mux_limits,
        position: BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes: 0,
    };

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(check),
        None,
        "sampled native flight cannot install a second admission gate beside Product and HOL authority",
    );

    check.candidate_snapshot.bytes_in_flight = 0;
    check.stream_ordering_debt_bytes = mux_limits.max_reorder_bytes as u64;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(check),
        Some("reorder_budget"),
        "Product headroom does not authorize extending the connection-wide ordered receive hole",
    );
}

#[test]
fn quic_frontier_without_native_telemetry_retains_the_product_fallback() {
    let mux_limits = MuxLimits::default();
    let payload = 64 * 1024;
    let mut active = candidate(0, 10.0, 50.0, 80.0);
    active.key.underlay = UnderlayProtocol::Udp;
    active.snapshot.underlay = UnderlayProtocol::Udp;
    active.snapshot.has_durable_product_progress = true;
    active.snapshot.carrier_inflight_limit_bytes = 0;
    active.snapshot.data_level_limit_bytes = 8 * 1024 * 1024;
    active.snapshot.data_level_bytes_in_flight = mux_limits.max_path_flight_bytes as u64;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: 0,
        }),
        Some("inflight_limit"),
        "QUIC retains the transport-neutral Product fallback until its bounded native writer head is established"
    );
}

#[test]
fn contiguous_frontier_retains_shared_reorder_bounds_without_latency_rewriting_product() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 1024 * 1024,
        max_stream_window_bytes: 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut active = candidate(0, 10.0, 50.0, 80.0);
    active.snapshot.has_durable_product_progress = true;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.data_level_limit_bytes = 1024 * 1024;
    active.snapshot.data_level_bytes_in_flight = 512 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: mux_limits.max_reorder_bytes as u64,
        }),
        Some("reorder_budget"),
        "frontier ownership cannot extend the shared receive-hole envelope"
    );

    active.snapshot.active_latency_sensitive_flows = 1;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::ContiguousFrontier,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "with no cross-path ordering debt, latency demand cannot rewrite Product assignment authority"
    );
}

#[test]
fn same_path_latency_demand_keeps_configured_product_p() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 672.0, mbps(100.0));
    candidate.carrier_delivery_rate_bps = Some(mbps(100.0));
    candidate.active_latency_sensitive_flows = 1;
    publish_configured_product(&mut candidate, mux_limits);
    let payload = 64 * 1024;
    let limit = bulk_product_inflight_limit_bytes(
        candidate,
        payload,
        mux_limits,
        BulkCandidatePosition::FirstPath,
        true,
    );

    assert_eq!(
        limit,
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
        "qualified C/R remains carrier evidence and cannot become Product authority"
    );
}

#[test]
fn latency_demand_does_not_turn_sampled_rate_into_product_assignment_authority() {
    let mux_limits = MuxLimits::default();
    let payload = 64 * 1024;
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 100.0, mbps(4.0));
    candidate.carrier_delivery_rate_bps = Some(mbps(4.0));
    candidate.active_latency_sensitive_flows = 1;
    publish_configured_product(&mut candidate, mux_limits);

    let authority = bulk_original_data_assignment_authority(
        candidate,
        payload,
        mux_limits,
        BulkCandidatePosition::FirstPath,
        true,
    );

    assert_eq!(
        authority.assignment_limit_bytes, authority.product_limit_bytes,
        "traffic-class service ordering must protect latency; sampled carrier rate must not become a second Product congestion window",
    );
}

#[test]
fn qualified_additional_path_latency_demand_keeps_product_p() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 40.0, mbps(80.0));
    candidate.active_latency_sensitive_flows = 1;
    publish_configured_product(&mut candidate, mux_limits);
    let payload = 64 * 1024;

    assert_eq!(
        bulk_product_inflight_limit_bytes(
            candidate,
            payload,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            true,
        ),
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
        "qualified additional paths use P; traffic-class arbitration protects latency below assignment"
    );
}

#[test]
fn latency_demand_cannot_select_either_carrier_or_product_sample_as_p() {
    let mux_limits = MuxLimits::default();
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 40.0, mbps(8.0));
    candidate.rate_scope = crate::scheduler::PathRateScope::PerFlowGoodput;
    candidate.carrier_delivery_rate_bps = Some(mbps(80.0));
    candidate.product_progress_rate_bps = Some(mbps(8.0));
    candidate.active_latency_sensitive_flows = 1;
    publish_configured_product(&mut candidate, mux_limits);
    let payload = 64 * 1024;

    assert_eq!(
        bulk_product_inflight_limit_bytes(
            candidate,
            payload,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            true,
        ),
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
        "neither shared-carrier nor app-limited per-flow rate may define Product P"
    );
}

#[test]
fn unqualified_additional_path_keeps_bounded_exploration_until_rate_is_qualified() {
    let mux_limits = MuxLimits::default();
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 40.0, mbps(1.0));
    publish_configured_product(&mut candidate, mux_limits);
    let payload = 64 * 1024;

    let expected_exploration = reliable_path_startup_sample_limit_bytes(mux_limits)
        .saturating_add(reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes);
    assert_eq!(
        bulk_product_inflight_limit_bytes(
            candidate,
            payload,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            false,
        ),
        expected_exploration,
        "an immature point rate cannot expand or collapse RFC 15.1 exploration E_i"
    );
}

#[test]
fn session_latency_demand_does_not_shrink_product_reservoir() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 672.0, mbps(100.0));
    candidate.carrier_delivery_rate_bps = Some(mbps(100.0));
    candidate.session_active_latency_sensitive_flows = 1;
    publish_configured_product(&mut candidate, mux_limits);
    let payload = 64 * 1024;
    let limit = bulk_product_inflight_limit_bytes(
        candidate,
        payload,
        mux_limits,
        BulkCandidatePosition::FirstPath,
        true,
    );

    assert!(
        limit > bulk_scheduling_horizon_bytes(payload, mux_limits) as u64,
        "latency work on other paths must not shrink this leading path owner to the preemptible horizon"
    );
}

#[test]
fn bulk_service_horizon_is_geometric_mean_not_full_envelope() {
    let payload = 64 * 1024;
    let mux_limits = MuxLimits::default();

    assert_eq!(
        bulk_scheduling_horizon_bytes(payload, mux_limits),
        2 * 1024 * 1024,
        "the service horizon is a preemptible scoring window, not the full product envelope"
    );
}

#[test]
fn same_path_latency_demand_leaves_native_command_backlog_to_writer_backpressure() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 672.0, mbps(100.0));
    publish_configured_product(&mut active, MuxLimits::default());
    active.queue_bytes = 9 * 1024 * 1024;
    active.data_level_bytes_in_flight = 9 * 1024 * 1024;
    active.product_progress_rate_bps = Some(mbps(10.0));
    active.active_latency_sensitive_flows = 1;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active,
            100.0,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "native command backlog is writer/backpressure state; only exact Product debt consumes P"
    );
}

#[test]
fn active_service_product_debt_is_not_replaced_by_shared_command_queue() {
    let payload = 64 * 1024;
    let envelope = 512 * 1024;
    let mux_limits = MuxLimits {
        max_path_flight_bytes: envelope,
        max_reorder_bytes: envelope,
        max_stream_window_bytes: envelope as u64,
        ..MuxLimits::default()
    };
    let best = candidate(0, 10.0, 20.0, 500.0);
    let mut active = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, mbps(500.0));
    publish_configured_product(&mut active, mux_limits);
    active.data_level_bytes_in_flight = (envelope - payload) as u64;
    active.queue_bytes = (envelope - payload) as u64;

    assert_eq!(
        bulk_assigned_product_debt_bytes(active),
        (envelope - payload) as u64
    );
    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active,
            10.0,
            payload,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "carrier-pending OriginalData is already represented in product flight"
    );

    active.data_level_bytes_in_flight = 0;
    active.queue_bytes = envelope as u64;
    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active,
            10.0,
            payload,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "a carrier-wide TCP queue may contain other flows and cannot replace exact per-flow Product debt"
    );
}

#[test]
fn active_service_same_path_backlog_is_not_reorder_debt() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut active = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 333.0, mbps(0.351));
    active.pacing_rate_bps = mbps(0.351);
    active.product_progress_rate_bps = Some(mbps(0.322));
    active.data_level_bytes_in_flight = 8_912_896;
    active.data_level_queue_bytes = 512 * 1024;
    active.queue_bytes = 2 * 1024 * 1024;
    active.session_active_latency_sensitive_flows = 1;
    active.confidence = 1.0;
    active.app_limited = true;

    assert!(
        bulk_candidate_within_stream_product_resource(active, payload, mux_limits, 0),
        "same-path queued bytes are feed/backpressure debt, not cross-path reorder debt"
    );
    assert_ne!(
        bulk_candidate_admission_suppression(
            active,
            117_551.370,
            active,
            117_551.370,
            payload,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        Some("reorder_budget"),
        "the active leading path may be allowed or backpressured, but same-path backlog must not be reported as cross-path reorder debt"
    );
}

#[test]
fn active_tcp_service_with_clear_frontier_uses_product_envelope_for_reorder_budget() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut active = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 333.0, mbps(0.351));
    publish_configured_product(&mut active, mux_limits);
    active.pacing_rate_bps = mbps(0.351);
    active.product_progress_rate_bps = Some(mbps(0.351));
    active.queue_bytes = payload as u64;
    active.data_level_bytes_in_flight = 341_200;
    active.app_limited = true;

    let check = BulkAdmissionCheck {
        best_snapshot: active,
        best_eta_ms: 50_018.062,
        candidate_snapshot: active,
        candidate_eta_ms: 50_018.062,
        payload_bytes: payload,
        mux_limits,
        position: BulkCandidatePosition::FirstPath,
        stream_ordering_debt_bytes: 0,
    };

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        None,
        "a clear-frontier owner without a window-qualified sample retains bounded acquisition credit"
    );
}

#[test]
fn active_tcp_latency_demand_does_not_cap_total_owner_credit_by_sampled_rate() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut active = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 333.0, mbps(0.369));
    publish_configured_product(&mut active, mux_limits);
    active.pacing_rate_bps = mbps(0.369);
    active.product_progress_rate_bps = Some(mbps(0.369));
    active.data_level_bytes_in_flight = 8 * 1024 * 1024;
    active.active_latency_sensitive_flows = 1;
    active.app_limited = true;

    assert_eq!(
        bulk_candidate_admission_suppression(
            active,
            50_286.929,
            active,
            50_286.929,
            payload,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "traffic-class service and native writer arbitration protect latency without converting sampled rate into Product credit"
    );
}

#[test]
fn active_udp_owner_with_clear_frontier_uses_product_envelope_not_carrier_cwnd() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 80.0, mbps(500.0));
    publish_configured_product(&mut candidate, mux_limits);
    candidate.carrier_inflight_limit_bytes = 128 * 1024;
    candidate.data_level_bytes_in_flight = 96 * 1024;
    candidate.queue_bytes = 16 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            32 * 1024,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "active QUIC owner must not use current carrier cwnd as a product admission ceiling"
    );
}

#[test]
fn active_udp_clear_frontier_uses_product_service_envelope() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 60.0, mbps(200.0));
    publish_configured_product(&mut candidate, mux_limits);
    candidate.carrier_inflight_limit_bytes = 512 * 1024;
    candidate.data_level_bytes_in_flight = 512 * 1024;
    candidate.product_progress_rate_bps = Some(mbps(200.0));
    candidate.queue_bytes = 0;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "active service owner should be fed through the product service envelope when the ordered frontier is clear"
    );
}

#[test]
fn raw_sender_queue_does_not_consume_active_service_owner_envelope() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 512 * 1024,
        max_reorder_bytes: 512 * 1024,
        max_stream_window_bytes: 512 * 1024,
        ..MuxLimits::default()
    };
    let payload = 64 * 1024;
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, mbps(500.0));
    publish_configured_product(&mut candidate, mux_limits);
    candidate.data_level_queue_bytes = 512 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            payload,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "raw staged bytes have no offset or path owner and must not block their own dispatch"
    );
}

#[test]
fn active_udp_with_product_progress_debt_uses_product_envelope() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 1000.0, mbps(500.0));
    publish_configured_product(&mut candidate, mux_limits);
    candidate.pacing_rate_bps = mbps(2_000.0);
    candidate.product_progress_rate_bps = Some(mbps(10.0));
    candidate.has_durable_product_progress = true;
    candidate.data_level_bytes_in_flight = 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "active QUIC leading path ownership is bounded by product resource envelopes; carrier pacing and additional path admission own lower-layer limits"
    );
}

#[test]
fn active_udp_latency_demand_does_not_cap_total_owner_credit_by_sampled_rate() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 40.0, mbps(500.0));
    publish_configured_product(&mut candidate, mux_limits);
    candidate.pacing_rate_bps = mbps(2_000.0);
    candidate.product_progress_rate_bps = Some(mbps(10.0));
    candidate.data_level_bytes_in_flight = 8 * 1024 * 1024;
    candidate.active_latency_sensitive_flows = 1;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "QUIC writer pacing and traffic-class service protect latency; sampled rate cannot revoke Product P"
    );
}

#[test]
fn active_udp_without_product_progress_uses_product_envelope() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 80.0, mbps(500.0));
    candidate.pacing_rate_bps = mbps(2_000.0);
    candidate.data_level_bytes_in_flight = 8 * 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        Some("inflight_limit"),
        "an unqualified point rate cannot renew eight MiB of Product debt, even for the current ordered owner"
    );
}

#[test]
fn active_tcp_without_product_progress_uses_product_envelope() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 80.0, mbps(500.0));
    candidate.pacing_rate_bps = mbps(2_000.0);
    candidate.data_level_bytes_in_flight = 8 * 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            candidate,
            10.0,
            candidate,
            10.0,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::FirstPath,
        ),
        Some("inflight_limit"),
        "an unqualified point rate cannot renew eight MiB of Product debt on TCP"
    );
}

#[test]
fn qualified_additional_path_uses_published_product_p_not_native_bdp() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 32 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 50.0, mbps(50.0));
    candidate.carrier_delivery_rate_bps = Some(mbps(50.0));
    publish_configured_product(&mut candidate, mux_limits);
    let limit = bulk_product_inflight_limit_bytes(
        candidate,
        64 * 1024,
        mux_limits,
        BulkCandidatePosition::AdditionalPath,
        true,
    );

    assert_eq!(
        limit,
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
    );
}

#[test]
fn qualified_product_p_is_independent_of_delivery_and_pacing_rates() {
    let mux_limits = MuxLimits::default();
    let mut candidate = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 360.0, mbps(20.0));
    candidate.pacing_rate_bps = mbps(700.0);
    candidate.carrier_delivery_rate_bps = Some(mbps(20.0));
    publish_configured_product(&mut candidate, mux_limits);

    assert_eq!(
        bulk_product_inflight_limit_bytes(
            candidate,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            true,
        ),
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes,
    );
}

#[test]
fn ordinary_same_underlay_admission_keeps_completion_in_ranking() {
    let mut best = candidate(0, 2958.0, 80.0, 180.0);
    let mut alternate = candidate(1, 3202.0, 180.0, 220.0);
    best.snapshot.confidence = 1.0;
    alternate.snapshot.confidence = 1.0;
    let admitted =
        bulk_striping_admitted_paths(vec![best, alternate], 64 * 1024, MuxLimits::default());

    assert_eq!(admitted.len(), 2);
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: alternate.snapshot,
            candidate_eta_ms: alternate.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "completion inference may rank the candidate last but cannot revoke its Product resources",
    );
}

#[test]
fn bulk_admission_does_not_treat_native_packet_flight_as_product_debt() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut saturated = candidate(1, 110.0, 50.0, 500.0);
    saturated.snapshot.carrier_inflight_limit_bytes = 64 * 1024;
    saturated.snapshot.bytes_in_flight = MuxLimits::default().max_path_flight_bytes as u64;

    let admitted =
        bulk_striping_admitted_paths(vec![best, saturated], 16 * 1024, MuxLimits::default());

    assert_eq!(admitted.len(), 2);
    assert_eq!(admitted[0].key.index, 0);
    assert_eq!(admitted[1].key.index, 1);
}

#[test]
fn additional_path_uses_the_configured_stream_product_envelope() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut extra = candidate(1, 100.0, 50.0, 50.0);
    extra.snapshot.confidence = 0.1;
    extra.snapshot.carrier_inflight_limit_bytes = MuxLimits::default().max_path_flight_bytes as u64;
    extra.snapshot.bytes_in_flight = 128 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            extra.snapshot,
            extra.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::AdditionalPath,
        ),
        None,
        "bounded additional-path Product debt fits configured W",
    );
}

#[test]
fn same_underlay_data_ack_debt_does_not_reconsume_released_carrier_credit() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        max_stream_window_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let payload_bytes = 64 * 1024;
    let best = candidate(0, 100.0, 180.0, 500.0);
    let mut extra = candidate(1, 200.0, 180.0, 18.3);
    extra.snapshot.confidence = 0.2;
    extra.snapshot.app_limited = true;
    extra.snapshot.carrier_inflight_limit_bytes = 244_376;
    extra.snapshot.bytes_in_flight = 0;
    extra.snapshot.queue_bytes = 0;
    extra.snapshot.data_level_bytes_in_flight = 262_144;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes,
            mux_limits,
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "Data-ACK-pending bytes must not consume a congestion window already released by native ACKs"
    );

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes,
            mux_limits,
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: mux_limits.max_reorder_bytes as u64,
        }),
        Some("reorder_budget"),
        "released carrier credit cannot exceed the connection-wide receive-hole envelope"
    );
}

#[test]
fn stale_tcp_send_window_cannot_mint_additional_path_exploration_credit() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = candidate(0, 100.0, 50.0, 0.35);
    active.snapshot.underlay = UnderlayProtocol::Tcp;
    active.snapshot.confidence = 0.1;
    active.snapshot.app_limited = true;
    // The freshness owner represents an expired native C as unavailable.
    active.snapshot.carrier_inflight_limit_bytes = 0;
    active.snapshot.bytes_in_flight = 256 * 1024;
    active.snapshot.queue_bytes = 256 * 1024;
    active.snapshot.data_level_bytes_in_flight = 8 * 1024 * 1024;
    active.snapshot.product_progress_rate_bps = None;

    assert_eq!(
        bulk_product_candidate_resource_suppression(
            BulkAdmissionCheck {
                best_snapshot: best.snapshot,
                best_eta_ms: best.eta_ms,
                candidate_snapshot: active.snapshot,
                candidate_eta_ms: active.eta_ms,
                payload_bytes: 64 * 1024,
                mux_limits: MuxLimits::default(),
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 0,
            }
            .product_resource_check(false),
        ),
        Some("inflight_limit"),
        "an unqualified additional output cannot exceed its exact E authority"
    );
}

#[test]
fn exact_zero_product_authority_cannot_be_reconstructed_by_admission() {
    let mux_limits = MuxLimits::default();
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 100.0, mbps(500.0));
    path.carrier_inflight_limit_bytes = 6_250_000;
    path.carrier_delivery_rate_bps = Some(mbps(500.0));
    path.product_progress_rate_bps = Some(mbps(500.0));
    path.has_durable_product_progress = true;
    path.data_level_limit_bytes = 0;

    assert!(!bulk_contiguous_frontier_can_accept_enqueue(
        path,
        64 * 1024,
        mux_limits,
    ));
    assert_eq!(
        bulk_original_data_assignment_authority(
            path,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            true,
        ),
        BulkOriginalDataAssignmentAuthority {
            product_limit_bytes: 0,
            exploration_limit_bytes: 0,
            assignment_limit_bytes: 0,
            assignment_payload_bytes: 64 * 1024,
        },
    );
}

#[test]
fn bulk_assignment_uses_p_except_unqualified_additional_path_uses_e() {
    let mux_limits = MuxLimits::default();
    let product = reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 100.0, mbps(500.0));
    path.data_level_limit_bytes = product;
    path.carrier_inflight_limit_bytes = 2 * 1024 * 1024;
    path.confidence = 1.0;
    let exploration = reliable_bulk_unproven_exploration_limit_bytes(path, mux_limits);

    for position in [
        BulkCandidatePosition::FirstPath,
        BulkCandidatePosition::ContiguousFrontier,
    ] {
        let authority =
            bulk_original_data_assignment_authority(path, 64 * 1024, mux_limits, position, false);
        assert_eq!(authority.product_limit_bytes, product);
        assert_eq!(authority.exploration_limit_bytes, exploration);
        assert_eq!(authority.assignment_limit_bytes, product);
    }

    let unqualified = bulk_original_data_assignment_authority(
        path,
        64 * 1024,
        mux_limits,
        BulkCandidatePosition::AdditionalPath,
        false,
    );
    let qualified = bulk_original_data_assignment_authority(
        path,
        64 * 1024,
        mux_limits,
        BulkCandidatePosition::AdditionalPath,
        true,
    );
    assert_eq!(unqualified.assignment_limit_bytes, exploration);
    assert_eq!(qualified.assignment_limit_bytes, product);

    path.data_level_bytes_in_flight = exploration;
    assert!(
        !bulk_original_data_assignment_authority(
            path,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            false,
        )
        .has_headroom(path.data_level_bytes_in_flight)
    );
    assert!(
        bulk_original_data_assignment_authority(
            path,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            true,
        )
        .has_headroom(path.data_level_bytes_in_flight)
    );
    assert!(
        !bulk_original_data_assignment_authority(
            path,
            64 * 1024,
            mux_limits,
            BulkCandidatePosition::AdditionalPath,
            false,
        )
        .has_headroom(path.data_level_bytes_in_flight),
        "when fresh qualification expires, the same outstanding Product debt returns to E without mutating P",
    );

    let low_limits = MuxLimits {
        max_stream_window_bytes: 12 * 1024,
        max_repair_bytes: 10 * 1024,
        max_reorder_bytes: 8 * 1024,
        max_path_flight_bytes: 4 * 1024,
        ..MuxLimits::default()
    };
    path.data_level_limit_bytes = 64 * 1024;
    let low = bulk_original_data_assignment_authority(
        path,
        1024,
        low_limits,
        BulkCandidatePosition::AdditionalPath,
        false,
    );
    assert_eq!(low.product_limit_bytes, 4 * 1024);
    assert_eq!(low.exploration_limit_bytes, 4 * 1024);
    assert_eq!(low.assignment_limit_bytes, 4 * 1024);
}

#[test]
fn tcp_active_service_is_not_starved_by_session_latency_demand() {
    let mut active = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 333.0, mbps(0.351));
    publish_configured_product(&mut active, MuxLimits::default());
    active.pacing_rate_bps = mbps(0.351);
    active.data_level_bytes_in_flight = 380_304;
    active.data_level_queue_bytes = 395_112;
    active.product_progress_rate_bps = Some(mbps(0.351));
    active.session_active_latency_sensitive_flows = 1;
    active.confidence = 0.1;
    active.app_limited = true;

    assert_eq!(
        bulk_candidate_admission_suppression(
            active,
            57_482.654,
            active,
            57_482.654,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "latency-first startup state must not shrink an active bulk leading path owner to a tiny startup-rate BDP while the ordered frontier is clear"
    );
}

#[test]
fn tcp_active_service_app_limited_progress_does_not_shrink_below_startup_headroom() {
    let payload = 64 * 1024;
    let mut active = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 333.0, mbps(9.522));
    publish_configured_product(&mut active, MuxLimits::default());
    active.pacing_rate_bps = mbps(9.522);
    active.delivery_rate_bps = mbps(9.522);
    active.product_progress_rate_bps = Some(mbps(9.522));
    active.has_durable_product_progress = true;
    active.data_level_bytes_in_flight = 655_360;
    active.data_level_queue_bytes = 327_680;
    active.confidence = 1.0;
    active.app_limited = true;

    assert_eq!(
        bulk_candidate_admission_suppression(
            active,
            2_203.842,
            active,
            2_203.842,
            payload,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "app-limited progress on the leading path owner is ACK-clock visibility, not a reason to shrink the leading path feed below startup headroom"
    );
}

#[test]
fn tcp_active_path_with_ordering_debt_uses_configured_product_resources() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = candidate(0, 100.0, 50.0, 50.0);
    active.snapshot.underlay = UnderlayProtocol::Tcp;
    active.snapshot.confidence = 1.0;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.bytes_in_flight = 1024 * 1024;
    active.snapshot.data_level_bytes_in_flight = 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 1024 * 1024,
        }),
        None,
        "inferred BDP cannot shrink configured W/P while the exact debt fits"
    );
}

#[test]
fn lagging_active_path_remains_admissible_inside_configured_stream_window() {
    let best = candidate(1, 100.0, 170.0, 180.0);
    let mut lagging_active = candidate(0, 1900.0, 1800.0, 1.0);
    lagging_active.snapshot.underlay = UnderlayProtocol::Tcp;
    lagging_active.snapshot.confidence = 1.0;
    lagging_active.snapshot.carrier_inflight_limit_bytes =
        MuxLimits::default().max_path_flight_bytes as u64;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: lagging_active.snapshot,
            candidate_eta_ms: lagging_active.eta_ms,
            payload_bytes: 16 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: 15 * 1024 * 1024,
        },),
        None,
        "a low inferred BDP changes rank, not configured stream authority"
    );
}

#[test]
fn best_active_path_can_continue_across_small_existing_hole() {
    let active = candidate(0, 100.0, 170.0, 180.0);
    let payload = 16 * 1024;
    let stream_ordering_debt_bytes = 64 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes,
        },),
        None
    );
}

#[test]
fn active_lower_frontier_owner_uses_configured_stream_product_window() {
    let active = candidate(0, 100.0, 170.0, 500.0);
    let payload = 64 * 1024;
    let mux_limits = MuxLimits::default();
    let service_horizon = bulk_scheduling_horizon_bytes(payload, mux_limits) as u64;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: service_horizon.saturating_add(payload as u64),
        },),
        None,
        "inferred BDP cannot shrink the configured stream Product window"
    );
}

#[test]
fn other_latency_flow_does_not_shrink_configured_lower_frontier_resources() {
    let mut active = candidate(0, 100.0, 170.0, 500.0);
    active.snapshot.active_latency_sensitive_flows = 1;
    let payload = 64 * 1024;
    let mux_limits = MuxLimits::default();
    let service_horizon = bulk_scheduling_horizon_bytes(payload, mux_limits) as u64;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: active.snapshot,
            best_eta_ms: active.eta_ms,
            candidate_snapshot: active.snapshot,
            candidate_eta_ms: active.eta_ms,
            payload_bytes: payload,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: service_horizon.saturating_add(payload as u64),
        },),
        None,
        "cross-stream latency demand cannot rewrite configured Product resources"
    );
}

#[test]
fn lead_path_cannot_exceed_configured_stream_resource_window() {
    let lead = candidate(0, 100.0, 170.0, 180.0);
    let mux_limits = MuxLimits::default();
    let stream_limit = reliable_bulk_product_windows(mux_limits).stream_resource_limit_bytes;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: lead.snapshot,
            candidate_eta_ms: lead.eta_ms,
            payload_bytes: 16 * 1024,
            mux_limits,
            position: BulkCandidatePosition::FirstPath,
            stream_ordering_debt_bytes: stream_limit,
        },),
        Some("reorder_budget"),
        "the complete next quantum must fit configured W"
    );
}

#[test]
fn unproven_product_inflight_limit_is_modeled_limit_capped_by_configured_ceiling() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut constrained = candidate(1, 100.1, 50.0, 10.0);
    constrained.snapshot.confidence = 1.0;
    constrained.snapshot.carrier_inflight_limit_bytes = 64 * 1024;
    constrained.snapshot.bytes_in_flight = 1024 * 1024;
    constrained.snapshot.data_level_bytes_in_flight = 1024 * 1024;

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(
            BulkAdmissionCheck {
                best_snapshot: best.snapshot,
                best_eta_ms: best.eta_ms,
                candidate_snapshot: constrained.snapshot,
                candidate_eta_ms: constrained.eta_ms,
                payload_bytes: 16 * 1024,
                mux_limits: MuxLimits::default(),
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 0,
            },
            0,
            bulk_evidence(false),
        ),
        Some("inflight_limit")
    );
}

#[test]
fn udp_multipath_active_path_ignores_carrier_flight_as_product_stop() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = candidate(0, 100.0, 50.0, 500.0);
    active.snapshot.confidence = 1.0;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.bytes_in_flight = 512 * 1024;
    active.snapshot.data_level_bytes_in_flight = 0;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active.snapshot,
            active.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None
    );
}

#[test]
fn udp_active_ordered_owner_uses_product_envelope_not_carrier_cwnd_gate() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = candidate(0, 100.0, 50.0, 500.0);
    active.snapshot.confidence = 1.0;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.bytes_in_flight = 512 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active.snapshot,
            active.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None,
        "QUIC carrier cwnd/in-flight is carrier-owned pacing evidence; the product active owner must be bounded by product flight and carrier writer backpressure, not a duplicate hard cwnd gate"
    );
}

#[test]
fn udp_single_carrier_lead_uses_product_budget_not_duplicate_carrier_cwnd() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = candidate(0, 100.0, 50.0, 500.0);
    active.snapshot.confidence = 1.0;
    active.snapshot.active_flows = 2;
    active.snapshot.active_latency_sensitive_flows = 1;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.bytes_in_flight = 512 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active.snapshot,
            active.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None
    );
}

#[test]
fn udp_single_flow_lead_uses_product_gate_not_carrier_queue_gate() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut active = candidate(0, 100.0, 50.0, 500.0);
    active.snapshot.confidence = 1.0;
    active.snapshot.active_flows = 1;
    active.snapshot.active_latency_sensitive_flows = 0;
    active.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    active.snapshot.bytes_in_flight = 512 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            active.snapshot,
            active.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None
    );
}

#[test]
fn udp_cross_underlay_does_not_reuse_cached_native_credit_as_data_level_gate() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut extra = candidate(1, 100.0, 50.0, 500.0);
    extra.snapshot.confidence = 1.0;
    extra.snapshot.carrier_inflight_limit_bytes = 512 * 1024;
    extra.snapshot.bytes_in_flight = 512 * 1024;
    extra.snapshot.data_level_bytes_in_flight = 64 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            extra.snapshot,
            extra.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::AdditionalPath,
        ),
        None,
        "a cached congestion window is feed geometry, not MPP Data Sequence authority"
    );
}

#[test]
fn udp_active_path_without_carrier_limit_uses_modeled_credit() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut startup = candidate(0, 100.1, 50.0, 10.0);
    startup.snapshot.confidence = 0.1;
    startup.snapshot.active_flows = 2;
    startup.snapshot.active_latency_sensitive_flows = 1;
    startup.snapshot.bytes_in_flight = 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            startup.snapshot,
            startup.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::FirstPath,
        ),
        None
    );
    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            startup.snapshot,
            startup.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::AdditionalPath,
        ),
        None,
        "without a current native window, native packet flight cannot masquerade as Product debt"
    );
}

#[test]
fn additional_path_product_resources_do_not_depend_on_probe_confidence() {
    let best = candidate(0, 100.0, 50.0, 500.0);
    let mut extra = candidate(1, 50.0, 50.0, 50.0);
    extra.snapshot.confidence = 0.1;
    extra.snapshot.bytes_in_flight = 384 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            extra.snapshot,
            extra.eta_ms,
            64 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::AdditionalPath,
        ),
        None,
        "confidence affects completion ranking, not configured Product resources",
    );
}

#[test]
fn exact_low_product_p_caps_unqualified_and_qualified_assignment() {
    let best = candidate(0, 700.0, 50.0, 80.0);
    let mut extra = candidate(1, 100.0, 180.0, 0.351);
    extra.snapshot.has_durable_product_progress = true;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = false;
    extra.snapshot.data_level_limit_bytes = 64 * 1024;
    extra.snapshot.data_level_bytes_in_flight = 448 * 1024;
    let check = BulkAdmissionCheck {
        best_snapshot: best.snapshot,
        best_eta_ms: best.eta_ms,
        candidate_snapshot: extra.snapshot,
        candidate_eta_ms: extra.eta_ms,
        payload_bytes: 64 * 1024,
        mux_limits: MuxLimits::default(),
        position: BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes: 0,
    };

    assert_eq!(
        bulk_product_candidate_resource_suppression(check.product_resource_check(false)),
        Some("inflight_limit"),
        "E cannot exceed the exact published Product P"
    );
    assert_eq!(
        bulk_product_candidate_resource_suppression(check.product_resource_check(true)),
        Some("inflight_limit"),
        "qualification cannot replace an exact low Product P"
    );
}

#[test]
fn unqualified_path_can_fill_exploration_envelope_without_completion_authority() {
    let mux_limits = MuxLimits::default();
    let rfc_e = reliable_path_startup_sample_limit_bytes(mux_limits)
        .saturating_add(reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes);
    let lead = candidate(0, 100.0, 20.0, 80.0);
    let mut extra = candidate(1, 2_000.0, 180.0, 0.351);
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = false;
    extra.snapshot.carrier_inflight_limit_bytes = 2 * 1024 * 1024;
    extra.snapshot.data_level_limit_bytes = 2 * 1024 * 1024;
    extra.snapshot.data_level_bytes_in_flight = rfc_e - 64 * 1024;
    let mut check = BulkAdmissionCheck {
        best_snapshot: lead.snapshot,
        best_eta_ms: lead.eta_ms,
        candidate_snapshot: extra.snapshot,
        candidate_eta_ms: extra.eta_ms,
        payload_bytes: 64 * 1024,
        mux_limits,
        position: BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes: 0,
    };

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        None,
        "an unqualified path may fill its RFC 15.1 exploration envelope E_i to qualify"
    );
    check.candidate_snapshot.data_level_bytes_in_flight = rfc_e;
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        Some("inflight_limit"),
        "native congestion credit cannot enlarge unqualified exploration beyond RFC 15.1 E_i"
    );
}

#[test]
fn app_limited_rate_does_not_reclamp_the_product_service_window() {
    let lead = candidate(0, 2_000.0, 180.0, 200.0);
    let mut extra = candidate(1, 500.0, 400.0, 5.0);
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = true;
    extra.snapshot.has_durable_product_progress = true;
    extra.snapshot.carrier_inflight_limit_bytes = 2 * 1024 * 1024;
    extra.snapshot.data_level_limit_bytes = 2 * 1024 * 1024;
    extra.snapshot.data_level_bytes_in_flight = 1024 * 1024;

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(
            BulkAdmissionCheck {
                best_snapshot: lead.snapshot,
                best_eta_ms: lead.eta_ms,
                candidate_snapshot: extra.snapshot,
                candidate_eta_ms: extra.eta_ms,
                payload_bytes: 64 * 1024,
                mux_limits: MuxLimits::default(),
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 8 * 1024 * 1024,
            },
            16 * 1024 * 1024,
            bulk_evidence(true),
        ),
        None,
        "an app-limited delivery sample is not a second congestion window",
    );
}

#[test]
fn optional_measurement_uses_retained_completion_evidence_when_app_limited() {
    let lead = candidate(0, 400.0, 40.0, 400.0);
    let mut extra = candidate(1, 800.0, 180.0, 20.0);
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = true;
    extra.snapshot.carrier_inflight_limit_bytes = 2 * 1024 * 1024;
    let check = BulkAdmissionCheck {
        best_snapshot: lead.snapshot,
        best_eta_ms: lead.eta_ms,
        candidate_snapshot: extra.snapshot,
        candidate_eta_ms: extra.eta_ms,
        payload_bytes: 64 * 1024,
        mux_limits: MuxLimits::default(),
        position: BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes: 0,
    };

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        None,
        "an immature rate sample must leave bounded acquisition available"
    );
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(true),),
        Some("ecf_no_completion_gain"),
        "retained completion evidence may decline a later inferred-late optional annotation"
    );

    let mut latency_check = check;
    latency_check.candidate_snapshot.active_flows = 2;
    latency_check
        .candidate_snapshot
        .active_latency_sensitive_flows = 1;
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(
            latency_check,
            0,
            bulk_evidence(true),
        ),
        Some("ecf_no_completion_gain"),
        "latency demand does not erase the optional measurement completion boundary"
    );
}

#[test]
fn unqualified_native_acquisition_cannot_reuse_a_larger_product_window() {
    let mux_limits = MuxLimits::default();
    let rfc_e = reliable_path_startup_sample_limit_bytes(mux_limits)
        .saturating_add(reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes);
    let lead = candidate(0, 900.0, 20.0, 30.0);
    let mut extra = candidate(1, 2_300.0, 900.0, 70.0);
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = true;
    extra.snapshot.has_durable_product_progress = true;
    extra.snapshot.carrier_inflight_limit_bytes = 4 * 1024 * 1024;
    extra.snapshot.data_level_limit_bytes = 48 * 1024 * 1024;
    extra.snapshot.data_level_bytes_in_flight = rfc_e - 64 * 1024;
    let mut check = BulkAdmissionCheck {
        best_snapshot: lead.snapshot,
        best_eta_ms: lead.eta_ms,
        candidate_snapshot: extra.snapshot,
        candidate_eta_ms: extra.eta_ms,
        payload_bytes: 64 * 1024,
        mux_limits,
        position: BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes: 15 * 1024 * 1024,
    };

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        None,
        "an output without qualified completion evidence may fill RFC 15.1 E_i"
    );
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(true),),
        Some("ecf_no_completion_gain"),
        "current app-limited state cannot revoke retained completion evidence"
    );
    check.candidate_snapshot.data_level_bytes_in_flight = rfc_e;
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        Some("inflight_limit"),
        "neither a larger Product window nor native cwnd can enlarge RFC 15.1 E_i"
    );
    check.candidate_snapshot.app_limited = false;
    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(check, 0, bulk_evidence(false),),
        Some("inflight_limit"),
        "current non-app-limited state is not rate qualification and cannot revive the old Product window",
    );
}

#[test]
fn tcp_path_uses_product_service_and_connection_reorder_windows() {
    let mux_limits = MuxLimits {
        max_path_flight_bytes: 64 * 1024 * 1024,
        max_reorder_bytes: 64 * 1024 * 1024,
        max_stream_window_bytes: 64 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let best = candidate(0, 700.0, 180.0, 400.0);
    let mut extra = candidate(1, 100.0, 180.0, 500.0);
    extra.key.underlay = UnderlayProtocol::Tcp;
    extra.snapshot.underlay = UnderlayProtocol::Tcp;
    extra.snapshot.confidence = 0.5;
    extra.snapshot.app_limited = true;
    extra.snapshot.has_durable_product_progress = true;
    let payload_bytes = 64 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes,
            mux_limits,
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 40 * 1024 * 1024,
        }),
        None,
        "candidate and foreign Product debt together remain inside configured W"
    );

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes,
            mux_limits,
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 4 * 1024 * 1024,
        }),
        None,
        "a smaller exact Product debt remains inside configured W"
    );

    extra.snapshot.data_level_bytes_in_flight = 24 * 1024 * 1024;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes,
            mux_limits,
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        None,
        "qualified candidate-local Product debt remains inside the exact published P"
    );

    extra.snapshot.data_level_limit_bytes = 64 * 1024 * 1024;
    assert_eq!(
        bulk_product_candidate_resource_suppression(
            BulkAdmissionCheck {
                best_snapshot: best.snapshot,
                best_eta_ms: best.eta_ms,
                candidate_snapshot: extra.snapshot,
                candidate_eta_ms: extra.eta_ms,
                payload_bytes,
                mux_limits,
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 0,
            }
            .product_resource_check(false),
        ),
        Some("inflight_limit"),
        "an unqualified additional TCP output cannot use P in place of E"
    );

    assert_eq!(
        bulk_product_candidate_resource_suppression(
            BulkAdmissionCheck {
                best_snapshot: best.snapshot,
                best_eta_ms: best.eta_ms,
                candidate_snapshot: extra.snapshot,
                candidate_eta_ms: extra.eta_ms,
                payload_bytes,
                mux_limits,
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 0,
            }
            .product_resource_check(true),
        ),
        None,
        "exact Product qualification selects the published P independently of confidence"
    );

    extra.snapshot.data_level_bytes_in_flight = 1024 * 1024;
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes,
            mux_limits,
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 64 * 1024 * 1024,
        }),
        Some("reorder_budget"),
        "candidate flight plus foreign debt must still fit the aggregate stream envelope"
    );
}

#[test]
fn cold_tcp_same_underlay_candidate_uses_bounded_startup_flight_with_an_existing_hole() {
    let mut lead = candidate(0, 1_530_000.0, 50.0, 0.35);
    let mut extra = candidate(1, 3_060_000.0, 50.0, 0.35);
    lead.snapshot.underlay = UnderlayProtocol::Tcp;
    extra.snapshot.underlay = UnderlayProtocol::Tcp;
    lead.snapshot.confidence = 0.1;
    lead.snapshot.app_limited = true;
    extra.snapshot.confidence = 0.1;
    extra.snapshot.app_limited = true;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 512 * 1024,
        }),
        None,
        "an unmeasured candidate can acquire only its separately bounded startup service"
    );
}

#[test]
fn app_limited_tcp_path_uses_configured_stream_authority_not_completion_eta() {
    let mut lead = candidate(0, 1_061.5, 180.0, 192.5);
    let mut extra = candidate(1, 1_094.8, 180.0, 23.0);
    lead.snapshot.underlay = UnderlayProtocol::Tcp;
    extra.snapshot.underlay = UnderlayProtocol::Tcp;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = true;
    extra.snapshot.has_durable_product_progress = true;
    extra.snapshot.data_level_limit_bytes = 3 * 1024 * 1024;
    extra.snapshot.data_level_bytes_in_flight = 2 * 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 28 * 1024 * 1024,
        }),
        None,
        "completion ranking cannot deny Product debt that remains inside configured W/P",
    );
}

#[test]
fn cold_quic_same_underlay_candidate_uses_bounded_startup_flight_with_an_existing_hole() {
    let mut lead = candidate(0, 1_530_000.0, 50.0, 0.35);
    let mut extra = candidate(1, 3_060_000.0, 50.0, 0.35);
    lead.snapshot.confidence = 0.1;
    lead.snapshot.app_limited = true;
    extra.snapshot.confidence = 0.1;
    extra.snapshot.app_limited = true;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 512 * 1024,
        }),
        None,
        "QUIC startup service remains bounded while Quinn owns native congestion"
    );
}

#[test]
fn additional_quic_path_cannot_exceed_measured_data_level_service_window() {
    let lead = candidate(0, 100.0, 360.0, 100.0);
    let mut extra = candidate(1, 110.0, 360.0, 20.0);
    extra.snapshot.pacing_rate_bps = mbps(700.0);
    extra.snapshot.app_limited = true;
    extra.snapshot.data_level_limit_bytes = 1_800_000;
    extra.snapshot.data_level_bytes_in_flight = 1_800_000;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        Some("inflight_limit"),
        "transient QUIC pacing gain must not mint unbounded Data Sequence ownership",
    );
}

#[test]
fn same_underlay_low_confidence_sender_samples_remain_startup_admissible() {
    let mut lead = candidate(0, 98_000.0, 80.0, 1.0);
    let mut extra = candidate(1, 1_500_000.0, 80.0, 1.0);
    lead.snapshot.confidence = 0.1;
    extra.snapshot.confidence = 0.1;
    extra.snapshot.carrier_inflight_limit_bytes = 256 * 1024;
    extra.snapshot.data_level_bytes_in_flight = 128 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        None
    );
}

#[test]
fn same_underlay_clear_frontier_keeps_completion_gain_advisory_after_bulk_proof() {
    let mut lead = candidate(0, 98_000.0, 80.0, 500.0);
    let mut extra = candidate(1, 1_500_000.0, 80.0, 500.0);
    lead.snapshot.confidence = 1.0;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.carrier_inflight_limit_bytes = 16 * 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        None
    );
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 512 * 1024,
        }),
        None
    );
}

#[test]
fn request_ordering_debt_does_not_turn_completion_prediction_into_admission() {
    let mut lead = candidate(0, 400.0, 360.0, 400.0);
    let mut extra = candidate(1, 410.0, 360.0, 200.0);
    lead.snapshot.confidence = 1.0;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = false;
    let check = BulkAdmissionCheck {
        best_snapshot: lead.snapshot,
        best_eta_ms: lead.eta_ms,
        candidate_snapshot: extra.snapshot,
        candidate_eta_ms: extra.eta_ms,
        payload_bytes: 64 * 1024,
        mux_limits: MuxLimits::default(),
        position: BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes: 8 * 1024 * 1024,
    };
    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(check),
        None,
        "the configured Product envelope bounds the hole while completion remains advisory"
    );
}

#[test]
fn bulk_rate_proven_same_underlay_path_remains_structurally_admissible() {
    let mut lead = candidate(0, 100_000_000.0, 50.0, 100.0);
    let mut extra = candidate(1, 500_000_000.0, 700.0, 500.0);
    lead.snapshot.confidence = 1.0;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = false;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: lead.snapshot,
            best_eta_ms: lead.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 0,
        }),
        None
    );
}

#[test]
fn optional_measurement_admits_path_that_finishes_before_service_tail() {
    let mut lead = candidate(0, 400.0, 360.0, 400.0);
    let mut extra = candidate(1, 800.0, 360.0, 200.0);
    lead.snapshot.confidence = 1.0;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = false;

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(
            BulkAdmissionCheck {
                best_snapshot: lead.snapshot,
                best_eta_ms: lead.eta_ms,
                candidate_snapshot: extra.snapshot,
                candidate_eta_ms: extra.eta_ms,
                payload_bytes: 64 * 1024,
                mux_limits: MuxLimits::default(),
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 512 * 1024,
            },
            32 * 1024 * 1024,
            bulk_evidence(true),
        ),
        None,
        "a proven path that completes before the lower leading path backlog adds bulk capacity without extending the existing hole"
    );
}

#[test]
fn optional_measurement_does_not_double_count_service_carrier_flight() {
    let mut lead = candidate(0, 735.0, 360.0, 400.0);
    let mut extra = candidate(1, 1_100.0, 360.0, 200.0);
    lead.snapshot.confidence = 1.0;
    lead.snapshot.bytes_in_flight = 16 * 1024 * 1024;
    extra.snapshot.confidence = 1.0;
    extra.snapshot.app_limited = false;

    assert_eq!(
        bulk_measurement_start_suppression_with_completion_backlog(
            BulkAdmissionCheck {
                best_snapshot: lead.snapshot,
                best_eta_ms: lead.eta_ms,
                candidate_snapshot: extra.snapshot,
                candidate_eta_ms: extra.eta_ms,
                payload_bytes: 64 * 1024,
                mux_limits: MuxLimits::default(),
                position: BulkCandidatePosition::AdditionalPath,
                stream_ordering_debt_bytes: 0,
            },
            32 * 1024 * 1024,
            bulk_evidence(true),
        ),
        Some("ecf_no_completion_gain"),
        "carrier flight already present in leading path ETA cannot extend the completion deadline twice"
    );
}

#[test]
fn cross_underlay_path_inside_product_resources_is_admissible_with_favorable_eta() {
    let best = candidate(0, 500.0, 50.0, 500.0);
    let mut extra = candidate(1, 504.0, 250.0, 500.0);
    extra.snapshot.confidence = 1.0;
    extra.snapshot.has_durable_product_progress = true;
    extra.snapshot.bytes_in_flight = 8 * 1024 * 1024;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            extra.snapshot,
            extra.eta_ms,
            512 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::AdditionalPath,
        ),
        None
    );
}

#[test]
fn cross_underlay_path_inside_product_resources_is_not_rejected_by_eta() {
    let mut best = candidate(0, 500.0, 50.0, 500.0);
    best.snapshot.confidence = 1.0;
    let mut extra = candidate(1, 620.0, 250.0, 500.0);
    extra.snapshot.confidence = 1.0;

    assert_eq!(
        bulk_candidate_admission_suppression(
            best.snapshot,
            best.eta_ms,
            extra.snapshot,
            extra.eta_ms,
            512 * 1024,
            MuxLimits::default(),
            BulkCandidatePosition::AdditionalPath,
        ),
        None
    );
}

#[test]
fn bounded_stream_ordering_debt_uses_configured_product_window() {
    let best = candidate(0, 80.0, 50.0, 500.0);
    let mut extra = candidate(1, 80.5, 50.0, 500.0);
    extra.snapshot.confidence = 1.0;

    assert_eq!(
        bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
            best_snapshot: best.snapshot,
            best_eta_ms: best.eta_ms,
            candidate_snapshot: extra.snapshot,
            candidate_eta_ms: extra.eta_ms,
            payload_bytes: 64 * 1024,
            mux_limits: MuxLimits::default(),
            position: BulkCandidatePosition::AdditionalPath,
            stream_ordering_debt_bytes: 4 * 1024 * 1024,
        },),
        None
    );
}

#[test]
fn bulk_admission_rejects_saturated_best_candidate() {
    let mut saturated_best = candidate(0, 100.0, 50.0, 500.0);
    saturated_best.snapshot.carrier_inflight_limit_bytes = 64 * 1024;
    saturated_best.snapshot.data_level_bytes_in_flight =
        MuxLimits::default().max_path_flight_bytes as u64;
    let backup = candidate(1, 130.0, 50.0, 500.0);

    let admitted = bulk_striping_admitted_paths(
        vec![saturated_best, backup],
        16 * 1024,
        MuxLimits::default(),
    );

    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].key.index, 1);
}

#[test]
fn low_confidence_additional_path_remains_a_bounded_startup_candidate() {
    let mut best = candidate(0, 1000.0, 180.0, 500.0);
    best.snapshot.confidence = 1.0;
    let mut uncertain = candidate(1, 1350.0, 180.0, 500.0);
    uncertain.key.underlay = UnderlayProtocol::Tcp;
    uncertain.snapshot.underlay = UnderlayProtocol::Tcp;
    uncertain.snapshot.confidence = 0.1;

    let admitted =
        bulk_striping_admitted_paths(vec![best, uncertain], 64 * 1024, MuxLimits::default());

    assert_eq!(admitted.len(), 2);
    assert_eq!(admitted[1].key.index, 1);
}

#[test]
fn unqualified_additional_path_exploration_matches_rfc_15_1_independently_of_native_window() {
    let mux = MuxLimits::default();
    let product = reliable_bulk_product_windows(mux).per_output_product_limit_bytes;
    let quantum = reliable_bulk_carrier_feed_quantum_bytes(mux);
    let floor = reliable_path_startup_sample_limit_bytes(mux);
    let max_quantum = reliable_bulk_carrier_feed_quantum_bytes(mux) as u64;
    let rfc_e = product.min(
        floor
            .saturating_add(max_quantum)
            .max(PATH_OPEN_SCORE_BYTES as u64),
    );
    assert_eq!(
        (product, quantum, floor, max_quantum, rfc_e),
        (67_108_864, 65_536, 262_144, 65_536, 327_680)
    );
    for protocol in [UnderlayProtocol::Udp, UnderlayProtocol::Tcp] {
        let mut path = PathSnapshot::new(PathId(0), protocol, 100.0, mbps(500.0));
        path.data_level_limit_bytes = product;
        for native in [0, 1_400, 2 * 1024 * 1024, 32 * 1024 * 1024] {
            path.carrier_inflight_limit_bytes = native;
            let position = BulkCandidatePosition::AdditionalPath;

            // At O_i == E_i, an extra quantum is always refused regardless of
            // native cwnd or send credit.
            path.data_level_bytes_in_flight = rfc_e;
            let assignment =
                bulk_original_data_assignment_authority(path, quantum, mux, position, false);
            assert_eq!(assignment.assignment_limit_bytes, rfc_e);
            assert!(!assignment.has_headroom(rfc_e));
            let suppressed = bulk_product_candidate_resource_suppression(
                BulkAdmissionCheck {
                    best_snapshot: path,
                    best_eta_ms: 100.0,
                    candidate_snapshot: path,
                    candidate_eta_ms: 100.0,
                    payload_bytes: quantum,
                    mux_limits: mux,
                    position,
                    stream_ordering_debt_bytes: 0,
                }
                .product_resource_check(false),
            );
            assert!(
                suppressed.is_some(),
                "native window {native} must not admit beyond RFC 15.1 E_i for {protocol:?}"
            );

            // At O_i == E_i - quantum, the completing quantum fits regardless
            // of whether native cwnd is absent or large.
            path.data_level_bytes_in_flight = rfc_e - quantum as u64;
            assert!(assignment.has_headroom(path.data_level_bytes_in_flight));
            let admitted = bulk_product_candidate_resource_suppression(
                BulkAdmissionCheck {
                    best_snapshot: path,
                    best_eta_ms: 100.0,
                    candidate_snapshot: path,
                    candidate_eta_ms: 100.0,
                    payload_bytes: quantum,
                    mux_limits: mux,
                    position,
                    stream_ordering_debt_bytes: 0,
                }
                .product_resource_check(false),
            );
            assert_eq!(
                admitted, None,
                "exact RFC 15.1 headroom admits the completing quantum for {protocol:?} native={native}"
            );
        }
    }
}

#[test]
fn ecf_suppresses_impaired_slow_path_and_ages_silently_to_crossing_deadline() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // Fast path: 150 Mbps, 30 ms RTT, momentarily busy (!is_ready) with active
    // progressing carrier custody.
    let mut fast = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 30.0, mbps(150.0));
    fast.data_level_bytes_in_flight = 512 * 1024;
    let fast_peer = BulkEcfPeer {
        snapshot: fast,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 512 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };

    // Slow impaired path: 200 ms RTT, 8% loss, 5 Mbps measured, ready now.
    let mut slow = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 200.0, mbps(5.0));
    slow.loss_rate = 0.08;
    let slow_candidate = BulkEcfPeer {
        snapshot: slow,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };

    // Even with a full 2 MiB staged backlog, the fast path drains far faster
    // than the slow path delivers one 64 KiB quantum.
    let suppressed = bulk_ecf_candidate_decision(
        slow_candidate,
        quantum,
        &[fast_peer],
        2 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        suppressed.suppressed,
        "slow impaired path must be suppressed while fast path is actively progressing"
    );
    let crossing = suppressed
        .crossing_deadline
        .expect("busy progressing fast peer must provide a finite crossing wake");
    assert!(crossing > now);

    // Once silence reaches the exact crossing deadline, failover admits `slow`.
    let failover = bulk_ecf_candidate_decision(
        slow_candidate,
        quantum,
        &[fast_peer],
        2 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        crossing,
    );
    assert!(
        !failover.suppressed,
        "at or past the exact crossing deadline, ECF must admit the alternate path"
    );

    // An unmonitored non-ready peer without custody can never suppress a ready path.
    let unmonitored_fast = BulkEcfPeer {
        is_ready: false,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        ..fast_peer
    };
    let no_deadlock = bulk_ecf_candidate_decision(
        slow_candidate,
        quantum,
        &[unmonitored_fast],
        2 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !no_deadlock.suppressed,
        "non-ready peer without an active custody clock must not suppress a ready path"
    );
}

#[test]
fn ecf_admits_high_bdp_asymmetric_rtt_clean_path_for_sustained_aggregation() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // 100 Mbps / 20 ms fast path at 1 BDP in flight.
    let mut fast = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, mbps(100.0));
    fast.data_level_bytes_in_flight = 250 * 1024;
    let fast_peer = BulkEcfPeer {
        snapshot: fast,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 250 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };

    // 100 Mbps / 120 ms clean high-RTT path already holding 1 BDP (1.5 MiB) in flight.
    let mut high_rtt = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 120.0, mbps(100.0));
    high_rtt.data_level_bytes_in_flight = 1_500 * 1024;
    let high_rtt_candidate = BulkEcfPeer {
        snapshot: high_rtt,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 1_500 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(120)),
    };

    // With 2 MiB staged during sustained download, both paths aggregate at full rate.
    let sustained = bulk_ecf_candidate_decision(
        high_rtt_candidate,
        quantum,
        &[fast_peer],
        2 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !sustained.suppressed,
        "clean 100M/120ms path at 1 BDP in flight must aggregate during sustained bulk transfer"
    );

    // With only a small 128 KiB tail staged, fast path finishes in ~20 ms vs ~80 ms.
    let small_tail = bulk_ecf_candidate_decision(
        high_rtt_candidate,
        quantum,
        &[fast_peer],
        128 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        small_tail.suppressed,
        "small tail must stay on the 20 ms path instead of stalling on the 120 ms path"
    );
}

#[test]
fn unqualified_native_single_rtt_quantum_bounds_cold_quic_without_affecting_sole_or_wide_paths() {
    let mux = MuxLimits::default();
    let mut cold_quic = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 40.0, mbps(10.0));
    cold_quic.carrier_inflight_limit_bytes = 14_520;

    let q = |bytes, guard1_ramp_limited| {
        Some(UnqualifiedSingleRttQuantum {
            payload_bytes: bytes,
            guard1_ramp_limited,
        })
    };

    // Multi-path unqualified cold QUIC gets one 1-RTT chunk (~90% of cwnd = 13,068 B).
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            0,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        q(13_068, false)
    );
    // While that 1-RTT chunk is in flight unacknowledged, wait for its ACK.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            13_068,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        None
    );
    // Native QUIC ACK clears native flight while delayed MPP Data-ACK still
    // leaves 13,068 B in original flight and cwnd doubles to 29,040 B:
    // effective flight = min(13_068, 0) = 0 -> full RTT-2 doubling (26,136 B)!
    let mut rtt2_quic = cold_quic;
    rtt2_quic.carrier_inflight_limit_bytes = 29_040;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            rtt2_quic,
            13_068,
            Some(0),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        q(26_136, false),
        "native QUIC ACK must immediately unlock RTT-2 slow-start growth even while MPP Data-ACK is delayed"
    );
    // While native QUIC flight still matches original flight, hold back.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            13_068,
            Some(13_068),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        None
    );
    // Physical QUIC backlog/queue exceeding budget on a single flow (`active_flows <= 1`)
    // must withhold new waves even when logical `original_data_in_flight` is 0 or
    // partially cleared by `head_race` (preventing stacking onto congested slow QUIC).
    let mut congested_quic = cold_quic;
    congested_quic.active_flows = 1;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            congested_quic,
            0,
            Some(43_800),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        None,
        "sole-flow unqualified QUIC with 43.8 KiB physically queued must withhold stacking"
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            congested_quic,
            5_456,
            Some(61_935),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        None,
        "sole-flow unqualified QUIC with head_race-cleared logical flight must still respect physical flight"
    );
    // Concurrent multi-stream QUIC (`active_flows > 1`) keeps per-stream flight so
    // a sibling stream's queued bytes cannot starve a newly-opened stream.
    let mut multistream_quic = cold_quic;
    multistream_quic.active_flows = 2;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            multistream_quic,
            0,
            Some(43_800),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        q(13_068, false),
        "multi-stream unqualified QUIC must keep per-stream flight so sibling load never starves a new stream"
    );
    // Sole live path is never capped.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            13_068,
            None,
            0,
            65_536,
            true,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        q(65_536, false)
    );
    // Qualified output is never capped.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            13_068,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            true,
            false,
            false,
            mux,
        ),
        q(65_536, false)
    );
    // Once cwnd grows to 96 KiB (budget = 88,473 B), a fresh 64 KiB quantum
    // fits cleanly, remaining 1-RTT room slices the next quantum, and once
    // 1-RTT budget is filled it withholds further stacking until ACKed.
    cold_quic.carrier_inflight_limit_bytes = 96 * 1024;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            0,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        q(65_536, false)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            65_536,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        q(22_937, false)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_quic,
            88_473,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        None
    );
}

#[test]
fn ecf_does_not_starve_startup_ramping_high_bdp_path_during_large_backlog() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // 100 Mbps / 20 ms fast TCP peer actively draining a 16 MiB upload backlog.
    let mut fast = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, mbps(100.0));
    fast.data_level_bytes_in_flight = 640 * 1024;
    let fast_peer = BulkEcfPeer {
        snapshot: fast,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 640 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };

    // 100 Mbps / 120 ms clean QUIC peer that just qualified in BBR startup at
    // 11.2 Mbps (marginal ETA ~107 ms > 1 MiB / 100 Mbps, which previously
    // starved QUIC forever when ECF clamped staged backlog to 1 MiB).
    let ramping_quic = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 120.0, mbps(11.2));
    let ramping_candidate = BulkEcfPeer {
        snapshot: ramping_quic,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(120)),
    };

    let bulk_decision = bulk_ecf_candidate_decision(
        ramping_candidate,
        quantum,
        &[fast_peer],
        16 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !bulk_decision.suppressed,
        "startup-ramping 120 ms clean path must not be starved during a 16 MiB backlog"
    );

    // Also verify high-speed scaling: 500 Mbps / 10 ms + 500 Mbps / 40 ms
    // (1 MiB / 500 Mbps = 16.8 ms < 20 ms owd, so a 1 MiB cap starved 500 Mbps!).
    let fast_500m = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 10.0, mbps(500.0));
    let fast_500m_peer = BulkEcfPeer {
        snapshot: fast_500m,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 625 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(10)),
    };
    let peer_500m_40ms = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 40.0, mbps(500.0));
    let candidate_500m_40ms = BulkEcfPeer {
        snapshot: peer_500m_40ms,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(40)),
    };
    let high_bw_bulk = bulk_ecf_candidate_decision(
        candidate_500m_40ms,
        quantum,
        &[fast_500m_peer],
        16 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !high_bw_bulk.suppressed,
        "500 Mbps / 40 ms clean peer must aggregate alongside 500 Mbps / 10 ms during sustained bulk"
    );
    let high_bw_tail = bulk_ecf_candidate_decision(
        candidate_500m_40ms,
        quantum,
        &[fast_500m_peer],
        512 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        high_bw_tail.suppressed,
        "512 KiB tail (~8 ms at 500 Mbps) must stay on the 10 ms path instead of stalling on 40 ms"
    );
}

#[test]
fn ecf_prices_ordered_quantum_packet_loss_without_penalizing_clean_paths() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // 150 Mbps / 30 ms clean primary path.
    let fast = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 30.0, mbps(150.0));
    let fast_peer = BulkEcfPeer {
        snapshot: fast,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 560 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };

    // Severely lossy 20 Mbps / 200 ms / 8% loss path: a 64 KiB ordered frame
    // spans ~55 packets, so expected recovery adds >1 full PTO (~340 ms),
    // keeping it off an 8 MiB video segment that the 150 Mbps path finishes in ~460 ms.
    let mut lossy = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 200.0, mbps(20.0));
    lossy.set_timing(crate::model::timing::PathTiming::startup(200.0, 10.0));
    lossy.loss_rate = 0.08;
    let lossy_candidate = BulkEcfPeer {
        snapshot: lossy,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };
    let seg_decision = bulk_ecf_candidate_decision(
        lossy_candidate,
        quantum,
        &[fast_peer],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        seg_decision.suppressed,
        "severely lossy 20M/200ms/8% path must be suppressed on an 8 MiB segment vs 150M/30ms"
    );

    // Mild 1% loss / 50 Mbps / 100 ms path still aggregates during sustained 16 MiB bulk.
    let mut mild = PathSnapshot::new(PathId(2), UnderlayProtocol::Udp, 100.0, mbps(50.0));
    mild.set_timing(crate::model::timing::PathTiming::startup(100.0, 5.0));
    mild.loss_rate = 0.01;
    let mild_candidate = BulkEcfPeer {
        snapshot: mild,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(100)),
    };
    let mild_bulk = bulk_ecf_candidate_decision(
        mild_candidate,
        quantum,
        &[fast_peer],
        16 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !mild_bulk.suppressed,
        "50M/100ms/1% path should still aggregate during sustained 16 MiB bulk transfer"
    );

    // Verify N=1 packet identity: ordered-quantum floor on 1 MSS equals single-packet p/(1-p)*PTO.
    let floor_1pkt =
        crate::scheduler::ecf_latency_floor_ms(lossy, TrafficClass::Throughput, 1200).unwrap();
    let floor_64k =
        crate::scheduler::ecf_latency_floor_ms(lossy, TrafficClass::Throughput, quantum).unwrap();
    assert!(
        floor_64k > floor_1pkt + 200.0,
        "64 KiB (~55 packets) at 8% loss must price multi-packet recovery delay far above 1 packet: 1pkt={floor_1pkt:.1}ms, 64k={floor_64k:.1}ms"
    );
    let clean = PathSnapshot::new(PathId(3), UnderlayProtocol::Udp, 200.0, mbps(20.0));
    let clean_1pkt =
        crate::scheduler::ecf_latency_floor_ms(clean, TrafficClass::Throughput, 1200).unwrap();
    let clean_64k =
        crate::scheduler::ecf_latency_floor_ms(clean, TrafficClass::Throughput, quantum).unwrap();
    assert!(
        (clean_64k - clean_1pkt).abs() < 1e-9,
        "zero-loss path must incur zero ordered-quantum loss penalty"
    );
}

#[test]
fn ecf_unmeasured_faster_peer_never_suppresses_ready_candidate_during_large_backlog() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // Low-RTT peer with NO measured bulk rate evidence (e.g. startup prior or
    // expired Product epoch without tcp_peer_service): cannot prove it drains
    // a 22 MiB backlog faster than a ready 120 ms peer.
    let unmeasured_fast = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 25.0, mbps(0.35));
    let unmeasured_peer = BulkEcfPeer {
        snapshot: unmeasured_fast,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 512 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(25)),
    };
    let clean_120ms = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 120.0, mbps(3.3));
    let candidate = BulkEcfPeer {
        snapshot: clean_120ms,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(120)),
    };
    let decision = bulk_ecf_candidate_decision(
        candidate,
        quantum,
        &[unmeasured_peer],
        22 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !decision.suppressed,
        "an unmeasured peer with unknown rate must never suppress a ready candidate on a 22 MiB backlog"
    );
}

fn longer_tcp_round() -> PathSnapshot {
    use crate::model::timing::{PathTiming, PeerTiming};
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 5., mbps(8.));
    path.set_timing(PathTiming::tcp(
        path.transport_timing(),
        PeerTiming::new(100., 20.).with_round_support_ms(650.),
    ));
    path.data_level_bytes_in_flight = 600_000;
    path.tcp_peer_unconfirmed_bytes = Some(600_000);
    path
}

#[test]
fn a_longer_tcp_round_accounts_for_propagation_physical_flight_and_real_queues() {
    let ms = Duration::from_millis;
    let eta = |p, m| {
        crate::scheduler::ecf_marginal_completion_ms(p, TrafficClass::Throughput, 1000, m).unwrap()
    };
    let mut p = longer_tcp_round();
    let sample = p.peer_timing();
    // At one MB/s, 600 kB is a normal flight on a 600 ms path.
    // 100 ms of history would price 475 kB as excess queue.
    assert_eq!(eta(p, None), 546.);
    assert_eq!(eta(p, Some(ms(50))), 546.);
    assert_eq!(eta(p, Some(ms(600))), 321.);
    assert_eq!(eta(p, Some(ms(800))), 346.); // capped by measured support
    // Four active shares with the same per-flow and carrier occupancy.
    p.active_flows = 4;
    p.delivery_rate_bps = mbps(32.);
    p.tcp_peer_unconfirmed_bytes = Some(2_400_000);
    assert_eq!(eta(p, Some(ms(600))), 321.);
    p.data_level_queue_bytes = 100_000;
    p.queue_bytes = 200_000;
    assert_eq!(eta(p, Some(ms(600))), 421.); // max(100,50) ms, never hidden
    p.queue_bytes = 600_000;
    assert_eq!(eta(p, Some(ms(600))), 471.);
    assert_eq!(p.peer_timing(), sample);
    p.state = crate::scheduler::PathState::Suspect;
    assert_eq!(eta(p, Some(ms(600))), eta(p, None));
    let prior = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 10., mbps(8.));
    assert_eq!(eta(prior, Some(ms(600))), eta(prior, None));
    let mut quic = p;
    quic.state = crate::scheduler::PathState::Active;
    quic.underlay = UnderlayProtocol::Udp;
    assert_eq!(eta(quic, Some(ms(600))), eta(quic, None));
}

#[test]
fn real_pipeline_delay_cannot_withhold_a_ready_measured_member_as_queued_work() {
    let ms = Duration::from_millis;
    let now = Instant::now();
    let peer = |snapshot, minimum| BulkEcfPeer {
        snapshot,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: Some(now + ms(1000)),
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: minimum,
    };
    let other = [
        peer(
            PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 100., mbps(80.)),
            Some(ms(100)),
        ),
        peer(
            PathSnapshot::new(PathId(2), UnderlayProtocol::Udp, 140., mbps(80.)),
            Some(ms(140)),
        ),
    ];
    let price = |candidate| {
        bulk_ecf_candidate_decision(
            candidate,
            1000,
            &other,
            16 * 1024 * 1024,
            TrafficClass::Throughput,
            MuxLimits::default(),
            now,
        )
    };
    assert!(price(peer(longer_tcp_round(), None)).suppressed);
    let supported = peer(longer_tcp_round(), Some(ms(600)));
    assert!(!price(supported).suppressed);
    let mut queued = supported;
    queued.snapshot.data_level_queue_bytes = 600_000;
    assert!(price(queued).suppressed, "a real queue can still lose");
    let tied = bulk_ecf_candidate_decision(
        supported,
        1000,
        &[supported],
        1000,
        TrafficClass::Throughput,
        MuxLimits::default(),
        now,
    );
    assert!(
        !tied.suppressed,
        "equal marginal prices cannot suppress each other"
    );
}

#[test]
fn ecf_marginal_completion_ms_shared_carrier_does_not_fabricate_queue_delay() {
    // 100 Mbps / 50 ms shared carrier holding 1 full carrier BDP (625 KB) across 4 active bulk flows.
    let mut shared = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 50.0, mbps(100.0));
    shared.rate_scope = crate::scheduler::PathRateScope::PathCapacity;
    shared.active_flows = 4;
    shared.bytes_in_flight = 625_000;
    shared.data_level_bytes_in_flight = 156_250; // 1/4 of carrier BDP = 1 flow BDP

    let eta =
        crate::scheduler::ecf_marginal_completion_ms(shared, TrafficClass::Throughput, 1024, None)
            .expect("finite marginal ETA");
    // Expected: owd (25 ms) + 1 KiB / 25 Mbps (0.33 ms) ≈ 25.33 ms — NOT 25 + 150 ms fabricated queue!
    assert!(
        eta < 30.0,
        "shared carrier at 1 carrier BDP across 4 flows must not fabricate (K-1)*SRTT queue delay: got {eta:.2}ms"
    );
}

#[test]
fn ecf_handles_nan_inf_and_carrier_loss_rate_cleanly() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // NaN loss_rate must never trigger IEEE minNum(NaN, 0.9) = 0.9 penalty.
    let mut nan_loss = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 50.0, mbps(100.0));
    nan_loss.loss_rate = f64::NAN;
    let floor_nan =
        crate::scheduler::ecf_latency_floor_ms(nan_loss, TrafficClass::Throughput, quantum)
            .expect("NaN loss must be ignored cleanly");
    assert!(
        (floor_nan - 25.0).abs() < 1e-6,
        "NaN loss must add 0 ms penalty, got {floor_nan}"
    );

    // Native QUIC carrier_loss_rate (8%) with datagram loss_rate == 0.0 must still price multi-packet loss.
    let mut quic_carrier_loss =
        PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 200.0, mbps(20.0));
    quic_carrier_loss.loss_rate = 0.0;
    quic_carrier_loss.carrier_loss_rate = Some(0.08);
    let floor_quic = crate::scheduler::ecf_latency_floor_ms(
        quic_carrier_loss,
        TrafficClass::Throughput,
        quantum,
    )
    .expect("carrier_loss_rate floor");
    assert!(
        floor_quic > 350.0,
        "8% QUIC carrier_loss_rate on 64 KiB frame must price multi-round recovery (>350ms), got {floor_quic:.1}ms"
    );

    // Infinite srtt_ms on a peer must never panic `Duration::from_secs_f64`.
    let mut inf_peer_snap = PathSnapshot::new(PathId(2), UnderlayProtocol::Tcp, 20.0, mbps(100.0));
    inf_peer_snap.set_timing(crate::model::timing::PathTiming::startup(
        f64::INFINITY,
        0.0,
    ));
    let inf_peer = BulkEcfPeer {
        snapshot: inf_peer_snap,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let clean = PathSnapshot::new(PathId(3), UnderlayProtocol::Udp, 100.0, mbps(50.0));
    let cand = BulkEcfPeer {
        snapshot: clean,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(100)),
    };
    let decision = bulk_ecf_candidate_decision(
        cand,
        quantum,
        &[inf_peer],
        1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(!decision.suppressed);
}

#[test]
fn unqualified_native_single_rtt_quantum_never_throttles_cold_tcp_iw10() {
    let mux = MuxLimits::default();
    let mut cold_tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 50.0, mbps(100.0));
    cold_tcp.carrier_inflight_limit_bytes = 14_480;
    // Without a qualified regular peer (e.g. cold TCP starting first), TCP must
    // never be throttled below kernel slow-start.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_tcp,
            0,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        Some(UnqualifiedSingleRttQuantum {
            payload_bytes: 65_536,
            guard1_ramp_limited: false,
        }),
        "cold TCP IW10 sockets must not be throttled below kernel slow-start"
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            cold_tcp,
            14_480,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            false,
            false,
            mux,
        ),
        Some(UnqualifiedSingleRttQuantum {
            payload_bytes: 65_536,
            guard1_ramp_limited: false,
        }),
        "cold TCP with in-flight IW10 bytes must still accept full bulk quantum"
    );
}

#[test]
fn ecf_excludes_stalled_custody_even_when_ready_and_folds_secondary_peer_deadline() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // Stalled peer (custody lapsed 5s ago) marked `is_ready = true` must NOT
    // suppress a ready candidate or cause a 1ms busy-spin livelock.
    let stalled_fast = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 20.0, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 64 * 1024,
        custody_progress_at: Some(now - Duration::from_secs(5)),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };
    let slow = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 120.0, mbps(50.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(120)),
    };
    let stalled_decision = bulk_ecf_candidate_decision(
        slow,
        quantum,
        &[stalled_fast],
        256 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !stalled_decision.suppressed,
        "peer whose custody has already lapsed must be excluded even if is_ready=true"
    );

    // Multi-peer: best_ref has long remaining silence, while secondary faster
    // peer is 5 ms away from lapsing. crossing_deadline must fold in the
    // secondary peer's earlier lapse so failover is not delayed.
    let primary_fast = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(2), UnderlayProtocol::Tcp, 20.0, mbps(50.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 128 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };
    let secondary_near_lapse = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(3), UnderlayProtocol::Tcp, 30.0, mbps(200.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 128 * 1024,
        custody_progress_at: Some(now - Duration::from_millis(45)),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let slow_200ms = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(4), UnderlayProtocol::Udp, 200.0, mbps(20.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };
    let single_ref = bulk_ecf_candidate_decision(
        slow_200ms,
        quantum,
        &[primary_fast],
        512 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    let dual_ref = bulk_ecf_candidate_decision(
        slow_200ms,
        quantum,
        &[primary_fast, secondary_near_lapse],
        512 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(dual_ref.suppressed);
    if let (Some(d1), Some(d2)) = (single_ref.crossing_deadline, dual_ref.crossing_deadline) {
        assert!(
            d2 <= d1,
            "secondary near-lapse peer must tighten crossing_deadline: dual={d2:?} vs single={d1:?}"
        );
    }
}

#[test]
fn ecf_per_flow_goodput_shared_carrier_and_interactive_penalty_and_symmetric_hysteresis() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // 1. PerFlowGoodput on a shared carrier (K = 4 flows, 25 Mbps/flow,
    //    100 Mbps carrier_delivery_rate_bps) holding 1 carrier BDP (625 KB)
    //    must price carrier_work against carrier capacity, not single-flow rate.
    let mut shared_pfg = PathSnapshot::new(PathId(10), UnderlayProtocol::Udp, 50.0, mbps(25.0));
    shared_pfg.rate_scope = crate::scheduler::PathRateScope::PerFlowGoodput;
    shared_pfg.carrier_delivery_rate_bps = Some(mbps(100.0));
    shared_pfg.active_flows = 4;
    shared_pfg.bytes_in_flight = 625_000;
    shared_pfg.data_level_bytes_in_flight = 156_250;
    let pfg_eta = crate::scheduler::ecf_marginal_completion_ms(
        shared_pfg,
        TrafficClass::Throughput,
        1024,
        None,
    )
    .expect("finite PerFlowGoodput marginal ETA");
    assert!(
        pfg_eta < 30.0,
        "PerFlowGoodput shared carrier at 1 carrier BDP must not fabricate (K-1)*SRTT queue delay: got {pfg_eta:.2}ms"
    );

    // 2. Concurrent interactive latency probe on fast TCP (`active_latency_sensitive_flows = 1`)
    //    must NOT add a PTO penalty to ECF latency floor and suppress TCP onto QUIC.
    let mut tcp_with_interactive =
        PathSnapshot::new(PathId(11), UnderlayProtocol::Tcp, 30.0, mbps(100.0));
    tcp_with_interactive.active_flows = 2;
    tcp_with_interactive.active_latency_sensitive_flows = 1;
    let mut clean_quic = PathSnapshot::new(PathId(12), UnderlayProtocol::Udp, 30.0, mbps(100.0));
    clean_quic.active_flows = 1;
    let tcp_cand = BulkEcfPeer {
        snapshot: tcp_with_interactive,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let quic_ref = BulkEcfPeer {
        snapshot: clean_quic,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 64 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let interactive_decision = bulk_ecf_candidate_decision(
        tcp_cand,
        quantum,
        &[quic_ref],
        64 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !interactive_decision.suppressed,
        "interactive probe on fast TCP must not cause ECF to suppress bulk TCP onto QUIC"
    );

    // 3. Equal-speed 30 ms dual links must NEVER false-suppress each other when
    //    staged backlog dips to a single quantum, while a genuinely slow 200 ms
    //    peer IS suppressed and reports a finite unblock_backlog_bytes threshold.
    let peer_a = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(13), UnderlayProtocol::Tcp, 30.0, mbps(150.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 64 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let mut snap_b = PathSnapshot::new(PathId(14), UnderlayProtocol::Tcp, 34.0, mbps(140.0));
    snap_b.set_timing(crate::model::timing::PathTiming::startup(34.0, 2.0));
    let peer_b = BulkEcfPeer {
        snapshot: snap_b,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(34)),
    };
    let sym_decision = bulk_ecf_candidate_decision(
        peer_b,
        quantum,
        &[peer_a],
        quantum as u64,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !sym_decision.suppressed,
        "comparable 30ms vs 34ms peers must not false-suppress on low backlog"
    );

    let slow_200 = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(15), UnderlayProtocol::Tcp, 200.0, mbps(20.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };
    let asym_decision = bulk_ecf_candidate_decision(
        slow_200,
        quantum,
        &[peer_a],
        256 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(asym_decision.suppressed);
    let threshold = asym_decision
        .unblock_backlog_bytes
        .expect("clean 200ms path vs 150M/30ms has a finite backlog unblock threshold within 16 MiB reorder window");
    assert!(
        threshold > 256 * 1024,
        "unblock threshold {threshold} must exceed current 256 KiB backlog"
    );
    let unblocked = bulk_ecf_candidate_decision(
        slow_200,
        quantum,
        &[peer_a],
        threshold,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !unblocked.suppressed,
        "staged backlog reaching unblock_backlog_bytes ({threshold}) must immediately unblock candidate"
    );
}

#[test]
fn unqualified_additional_tcp_bounds_initial_probe_until_measured() {
    let mux = MuxLimits::default();

    let q = |bytes, guard1_ramp_limited| {
        Some(UnqualifiedSingleRttQuantum {
            payload_bytes: bytes,
            guard1_ramp_limited,
        })
    };

    // 1. A higher-RTT TCP output with ample native room. This fixture
    //    acknowledges each complete allowance before the next offer.
    //    The first three offers (`ramp_budget < bulk_quantum`
    //    AND `ramp_budget < 0.9 * cwnd`) sets `guard1_ramp_limited = true`, even
    //    when a smaller chunk (e.g., 8 KiB) fits uncut; once Round 4 reaches a
    //    full bulk service quantum (`105,120 >= 65,536`), `guard1_ramp_limited`
    //    clears so `TcpPeerService` measures real delivery capacity and BBR
    //    `full_bw` plateau detection separates clean slow-start doubling from
    //    bufferbloated/loopback slow links.
    let mut pep_tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 200.0, mbps(0.35));
    pep_tcp.carrier_inflight_limit_bytes = 1_048_576;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            0,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(13_140, true)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            0,
            None,
            0,
            8_192,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(8_192, true),
        "small 8 KiB frame inside Guard-1-throttled Round 1 must still report guard1_ramp_limited = true"
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            13_140,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        None,
        "unproven additional TCP carrier must wait for first ACK after 1 IW10 probe"
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            0,
            Some(13_140),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        None,
        "sole-flow raced TCP probe cleared logically by head_race must still wait while TcpPeerService physical flight stays unconfirmed"
    );
    // Concurrent multi-stream TCP (`active_flows > 1`): carrier-wide physical
    // flight from an unsustained/app-limited sibling stream must NEVER starve
    // a newly-opened unqualified bulk stream (`original_data_in_flight == 0`).
    let mut shared_tcp = pep_tcp;
    shared_tcp.active_flows = 2;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            shared_tcp,
            0,
            Some(65_536),
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(13_140, true),
        "concurrent multi-stream TCP must use per-stream original flight so sibling stream flight never starves a new stream"
    );
    // Exponential slow-start ramp on delivered bytes:
    // 13.1 -> 26.3 -> 52.6 -> 105.1 KB (64 KiB + 39,584 B in Round 4),
    // fitting strictly inside 10/20/40/80 MSS per RTT with zero spilled segments.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            0,
            None,
            13_140,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(26_280, true)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            0,
            None,
            39_420,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(52_560, true)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            0,
            None,
            91_980,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(65_536, false),
        "Round 4 (ramp_budget=105,120 >= 64 KiB bulk quantum) clears guard1_ramp_limited so TcpPeerService tracks real capacity and full_bw plateau"
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            65_536,
            None,
            91_980,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(13_140 + 91_980 - 65_536, false),
        "Round 4 (105,120 B budget) must admit remaining 39,584 B after first 64 KiB frame"
    );

    // 2. Realistic 1500-MTU WAN cold IW10 / loss-congested narrow-cwnd TCP:
    //    when native `0.9 * cwnd <= ramp_budget`, native TCP congestion control
    //    is the binding limit (NOT Guard 1), so `guard1_ramp_limited = false`
    //    and `TcpPeerService` stays backlogged to track congestion & full_bw!
    let mut wan_tcp = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 200.0, mbps(0.35));
    wan_tcp.carrier_inflight_limit_bytes = 14_480;
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            wan_tcp,
            0,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(13_032, false)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            wan_tcp,
            13_032,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        None
    );

    // 3. Once sustained non-app-limited TCP peer service arrives, or on a
    //    sole live TCP path, full bulk quanta are immediately allowed again.
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            65_536,
            None,
            0,
            65_536,
            false,
            TrafficClass::Throughput,
            false,
            true,
            true,
            mux,
        ),
        q(65_536, false)
    );
    assert_eq!(
        unqualified_native_single_rtt_quantum_bytes(
            pep_tcp,
            65_536,
            None,
            0,
            65_536,
            true,
            TrafficClass::Throughput,
            false,
            true,
            false,
            mux,
        ),
        q(65_536, false)
    );
}

#[test]
fn ecf_does_not_starve_high_bw_higher_rtt_tcp_on_round1_iw10_rate() {
    // Regression test for S2-CRITICAL-2:
    // 100 Mbps / 120 ms TCP + 100 Mbps / 20 ms QUIC during a large bulk transfer.
    // On Round 1, TCP's IW10 probe delivers 14,600 B in 120 ms = 0.973 Mbps,
    // which is NOT sustained (`candidate_has_measured_rate = false`). ECF MUST
    // evaluate TCP's latency floor (120 ms) rather than the fake 0.973 Mbps
    // IW10 rate (which would give 648 ms ETA and permanently starve TCP!), so
    // a 2 MiB backlog on 100 Mbps QUIC (20 ms + 167 ms = 187 ms > 120 ms)
    // admits TCP cleanly so it ramps exponentially to full 100 Mbps capacity.
    let mux = MuxLimits::default();
    let now = Instant::now();
    let fast_quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 20.0, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 256 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };
    let mut high_bw_tcp_snap =
        PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 120.0, mbps(0.973));
    high_bw_tcp_snap.carrier_inflight_limit_bytes = 29_200;
    let tcp_round1 = BulkEcfPeer {
        snapshot: high_bw_tcp_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None, // Not sustained yet (Round 1 IW10)
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let decision = bulk_ecf_candidate_decision(
        tcp_round1,
        29_200,
        &[fast_quic],
        2 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !decision.suppressed,
        "100M/120ms TCP must NOT be starved by its Round-1 IW10 rate when 100M/20ms QUIC has 2 MiB backlog"
    );

    // Same for 1 Gbps / 30 ms TCP + 1 Gbps / 20 ms QUIC with 4 MiB backlog.
    let gbps_quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 20.0, mbps(1000.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 2_500_000,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };
    let gbps_tcp = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 30.0, mbps(3.89)),
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let gbps_decision = bulk_ecf_candidate_decision(
        gbps_tcp,
        29_200,
        &[gbps_quic],
        4 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !gbps_decision.suppressed,
        "1G/30ms TCP must NOT be starved by its Round-1 IW10 rate when 1G/20ms QUIC has 4 MiB backlog"
    );

    // A 350 ms spike on a previously clean TCP link does not by itself
    // justify withholding a new trial. Two 100 Mbps / 20 ms reference
    // pipes are smaller than the default 2 MiB scheduling horizon.
    let mut spiked_tcp = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 350.0, mbps(100.0));
    spiked_tcp.set_timing(crate::model::timing::PathTiming::tcp(
        crate::model::timing::TransportTiming::new(350.0, 100.0),
        crate::model::timing::PeerTiming::new(350.0, 100.0),
    ));
    let spiked_peer = BulkEcfPeer {
        snapshot: spiked_tcp,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let spiked_decision = bulk_ecf_candidate_decision(
        spiked_peer,
        65_536,
        &[fast_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !spiked_decision.suppressed,
        "clean 0%-loss TCP with transient RTT spike must not deadlock behind 100M/20ms QUIC when 8 MiB is staged"
    );

    // Conversely, an impaired 8%-loss 200 ms QUIC path behind 100 Mbps / 30 ms
    // TCP MUST remain suppressed even with 16 MiB staged because its ordered-
    // quantum loss penalty (~693 ms) far exceeds one cross-path RTT (200 ms).
    let fast_tcp = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 30.0, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 384 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let mut lossy_quic = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 200.0, mbps(20.0));
    lossy_quic.loss_rate = 0.08;
    lossy_quic.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: now + Duration::from_secs(1),
        ppm: 80_000,
    });
    lossy_quic.carrier_loss_rate = Some(0.08);
    let lossy_peer = BulkEcfPeer {
        snapshot: lossy_quic,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let lossy_decision = bulk_ecf_candidate_decision(
        lossy_peer,
        13_068,
        &[fast_tcp],
        16 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        lossy_decision.suppressed,
        "8%-loss 200 ms QUIC must remain ECF-suppressed behind 100M/30ms TCP even under 16 MiB staged backlog"
    );
}

#[test]
fn ecf_uses_unqualified_candidate_measured_rate_without_granting_reference_authority() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // Fast qualified primary peer: 150 Mbps, 40 ms RTT.
    let fast_peer = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 40.0, mbps(150.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 512 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(40)),
    };

    // Unqualified slow candidate (has_bulk_rate_evidence = false) that already
    // observed a real non-app-limited 0.8 Mbps delivery rate (e.g. slow lossy
    // QUIC after its 1st 17.7 KiB probe, or slow TCP after 1st 64 KiB ACK).
    let mut slow_unqualified_snap =
        PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 200.0, mbps(0.8));
    slow_unqualified_snap.app_limited = false;
    let slow_unqualified = BulkEcfPeer {
        snapshot: slow_unqualified_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };

    // As a CANDIDATE: ECF must use its measured 0.8 Mbps marginal completion
    // (~755 ms for 64 KiB, ~277 ms for 17.7 KiB) rather than pretending it has
    // infinite bandwidth (100 ms RTT/2), suppressing it even with 4 MiB staged.
    let decision = bulk_ecf_candidate_decision(
        slow_unqualified,
        quantum,
        &[fast_peer],
        4 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        decision.suppressed,
        "unqualified candidate with non-app-limited measured slow rate must be suppressed by ECF"
    );

    // As a REFERENCE PEER: an unqualified peer (has_bulk_rate_evidence = false)
    // must STILL never suppress another candidate even if candidate_has_measured_rate = true.
    let fast_unqualified_ref = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(2), UnderlayProtocol::Tcp, 10.0, mbps(500.0)),
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 64 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(10)),
    };
    let clean_cand = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(3), UnderlayProtocol::Udp, 120.0, mbps(50.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(120)),
    };
    let ref_decision = bulk_ecf_candidate_decision(
        clean_cand,
        quantum,
        &[fast_unqualified_ref],
        512 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !ref_decision.suppressed,
        "unqualified peer must never act as a suppressing ECF reference"
    );

    // The full 24 MiB backlog cannot be charged against the fast
    // carrier. Here the scheduling horizon exceeds two fast pipes and
    // the slow candidate's one-way BDP. No more backlog can lift the
    // refusal. A clock or new observation still can.
    let fast_100 = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(4), UnderlayProtocol::Tcp, 30.0, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 512 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let mut severely_lossy_snap =
        PathSnapshot::new(PathId(5), UnderlayProtocol::Udp, 200.0, mbps(0.6));
    severely_lossy_snap.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: now + Duration::from_secs(1),
        ppm: 80_000,
    });
    severely_lossy_snap.carrier_loss_rate = Some(0.08);
    let severely_lossy = BulkEcfPeer {
        snapshot: severely_lossy_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };
    let large_ul = bulk_ecf_candidate_decision(
        severely_lossy,
        28_670,
        &[fast_100],
        24 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        large_ul.suppressed,
        "severely lossy 200ms/8%/0.6Mbps path must remain suppressed even on a 24 MiB staged upload"
    );
    assert_eq!(
        large_ul.unblock_backlog_bytes, None,
        "unreachable backlog threshold past the scale-invariant ECF horizon must return None"
    );

    // Fix G1: an app-limited fast TCP carrier (e.g. 64 B handshake giving 0.017 Mbps
    // before bulk data starts) has candidate_has_measured_rate = false, so a slower
    // 20 Mbps / 100 ms / 8% loss QUIC peer MUST NEVER starve it via its app-limited rate.
    let mut impaired_ref_snap =
        PathSnapshot::new(PathId(6), UnderlayProtocol::Udp, 100.0, mbps(20.0));
    impaired_ref_snap.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: now + Duration::from_secs(1),
        ppm: 80_000,
    });
    impaired_ref_snap.carrier_loss_rate = Some(0.08);
    let impaired_ref = BulkEcfPeer {
        snapshot: impaired_ref_snap,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 256 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(100)),
    };
    let mut fast_tcp_app_limited_snap =
        PathSnapshot::new(PathId(7), UnderlayProtocol::Tcp, 30.0, mbps(0.017));
    fast_tcp_app_limited_snap.app_limited = true;
    let fast_tcp_app_limited = BulkEcfPeer {
        snapshot: fast_tcp_app_limited_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let fast_tcp_decision = bulk_ecf_candidate_decision(
        fast_tcp_app_limited,
        14_600,
        &[impaired_ref],
        24 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !fast_tcp_decision.suppressed,
        "fast 30 ms TCP with app-limited handshake rate must NEVER be starved by 100 ms 8% loss QUIC"
    );

    // Fix G2: Guard 1 shrinking an app-limited 8%-loss QUIC probe to 13 KiB must NOT
    // mask its full-quantum ordered-bulk loss cost against 150 Mbps / 30 ms TCP.
    let fast_150 = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(8), UnderlayProtocol::Tcp, 30.0, mbps(150.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 512 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(30)),
    };
    let mut lossy_100_snap = PathSnapshot::new(PathId(9), UnderlayProtocol::Udp, 100.0, mbps(20.0));
    lossy_100_snap.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: now + Duration::from_secs(1),
        ppm: 80_000,
    });
    lossy_100_snap.carrier_loss_rate = Some(0.08);
    lossy_100_snap.app_limited = true;
    let lossy_100 = BulkEcfPeer {
        snapshot: lossy_100_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(100)),
    };
    let shrunk_probe = bulk_ecf_candidate_decision(
        lossy_100,
        13_068,
        &[fast_150],
        24 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        shrunk_probe.suppressed,
        "13 KiB Guard-1 probe on 100 ms / 8% loss QUIC must still be suppressed via full-quantum loss floor"
    );
}

#[test]
fn ecf_ramping_qualified_tcp_and_local_tcp_info_retrans_do_not_self_suppress_or_deadlock() {
    let mux = MuxLimits::default();
    let now = Instant::now();
    let quantum = 64 * 1024;

    // Fast 100 Mbps / 20 ms QUIC reference peer.
    let fast_quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 20.0, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 256 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(20)),
    };

    // Case 1: Newly Product-qualified 120 ms TCP carrier still ramping out of
    // IW10 slow start (`has_bulk_rate_evidence = true`, `candidate_has_measured_rate = false`,
    // early ramp rate = 8.5 Mbps, standing flight = 256 KiB). ECF must use its
    // latency floor (60 ms) rather than dividing 256 KiB by the early 8.5 Mbps
    // slow-start rate (~385 ms), so it aggregates cleanly during sustained bulk.
    let mut ramping_tcp_snap =
        PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 120.0, mbps(8.5));
    ramping_tcp_snap.tcp_peer_unconfirmed_bytes = Some(256 * 1024);
    ramping_tcp_snap.data_level_bytes_in_flight = 256 * 1024;
    let ramping_tcp = BulkEcfPeer {
        snapshot: ramping_tcp_snap,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 256 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(120)),
    };
    let ramp_decision = bulk_ecf_candidate_decision(
        ramping_tcp,
        quantum,
        &[fast_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !ramp_decision.suppressed,
        "newly qualified TCP with candidate_has_measured_rate=false must use latency floor instead of slow-start rate"
    );

    // Case 2: Cold 120 ms TCP socket sees a single local-hop `TCP_INFO` TLP
    // (`1 / 10` segments -> cumulative `loss_rate = 0.10`). Ordered-quantum
    // loss penalty applies only to end-to-end UDP/QUIC loss telemetry, so
    // TCP's cumulative local retransmit counter must never deadlock ECF.
    let mut tlp_tcp_snap = PathSnapshot::new(PathId(2), UnderlayProtocol::Tcp, 120.0, mbps(100.0));
    tlp_tcp_snap.set_timing(crate::model::timing::PathTiming::startup(120.0, 10.0));
    tlp_tcp_snap.loss_rate = 0.10;
    let tlp_tcp = BulkEcfPeer {
        snapshot: tlp_tcp_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(120)),
    };
    let tlp_floor =
        crate::scheduler::ecf_latency_floor_ms(tlp_tcp_snap, TrafficClass::Throughput, quantum)
            .unwrap();
    assert!(
        (tlp_floor - 70.0).abs() < 1e-6,
        "TCP ECF floor must ignore cumulative local TCP_INFO loss_rate: expected 70.0 ms, got {tlp_floor:.2} ms"
    );
    let tlp_decision = bulk_ecf_candidate_decision(
        tlp_tcp,
        quantum,
        &[fast_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !tlp_decision.suppressed,
        "single local TCP_INFO TLP (loss_rate=0.10) must not deadlock 120 ms TCP under ECF"
    );

    // Control: the identical 10% loss on end-to-end UDP/QUIC MUST remain suppressed.
    let mut lossy_quic_snap =
        PathSnapshot::new(PathId(3), UnderlayProtocol::Udp, 120.0, mbps(100.0));
    lossy_quic_snap.set_timing(crate::model::timing::PathTiming::startup(120.0, 10.0));
    lossy_quic_snap.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: now + Duration::from_secs(1),
        ppm: 100_000,
    });
    lossy_quic_snap.carrier_loss_rate = Some(0.10);
    let lossy_quic = BulkEcfPeer {
        snapshot: lossy_quic_snap,
        has_bulk_rate_evidence: false,
        candidate_has_measured_rate: false,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(120)),
    };
    let lossy_quic_decision = bulk_ecf_candidate_decision(
        lossy_quic,
        quantum,
        &[fast_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        lossy_quic_decision.suppressed,
        "end-to-end 10% UDP/QUIC packet loss must remain suppressed by ordered-quantum loss delay"
    );

    // Candidate measured-rate wall-clock expiry must bound ECF crossing_deadline
    // so a recovered TCP carrier automatically wakes and re-probes even during
    // a continuous faster-peer transfer.
    let mut dipped_tcp_snap = PathSnapshot::new(PathId(4), UnderlayProtocol::Tcp, 40.0, mbps(2.0));
    dipped_tcp_snap.set_timing(crate::model::timing::PathTiming::startup(40.0, 2.0));
    let rate_exp = now + Duration::from_millis(50);
    let dipped_tcp = BulkEcfPeer {
        snapshot: dipped_tcp_snap,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: Some(rate_exp),
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(40)),
    };
    let mut busy_quic = fast_quic;
    busy_quic.is_ready = false;
    busy_quic.custody_outstanding_bytes = 64 * 1024;
    busy_quic.custody_progress_at = Some(now);
    let exp_decision = bulk_ecf_candidate_decision(
        dipped_tcp,
        quantum,
        &[busy_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(exp_decision.suppressed);
    assert!(
        exp_decision
            .crossing_deadline
            .is_some_and(|deadline| deadline <= rate_exp),
        "ECF crossing deadline must be capped by candidate_rate_expires_at so stale low-rate TCP re-probes"
    );

    // Matched one-way horizon (`R_fast * SRTT_cand / 2`): a sustained slow
    // 6.7 Mbps / 200 ms TCP carrier behind a 150 Mbps / 40 ms fast QUIC path
    // (one-way 100 ms + 78 ms = 178 ms > fast 20 + 3.5 + 100 + 20 = 143.5 ms)
    // is cleanly suppressed instead of receiving +0.5*SRTT_cand phantom margin.
    let fast_150m_quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(5), UnderlayProtocol::Udp, 40.0, mbps(150.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 256 * 1024,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(40)),
    };
    let slow_200m_tcp = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(6), UnderlayProtocol::Tcp, 200.0, mbps(6.7)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };
    let slow_decision = bulk_ecf_candidate_decision(
        slow_200m_tcp,
        quantum,
        &[fast_150m_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        slow_decision.suppressed,
        "sustained 6.7 Mbps / 200 ms TCP carrier behind 150 Mbps / 40 ms QUIC must be suppressed under matched one-way ECF horizon"
    );
}

#[test]
fn equal_rtt_healthy_tcp_at_125pct_bdp_with_rttvar_is_not_false_suppressed_by_ecf() {
    let mux = MuxLimits::default();
    let quantum = reliable_bulk_carrier_feed_quantum_bytes(mux);
    let now = Instant::now();

    // Exact trace shape from interactive-clean-1tcp-1quic:
    // Tcp:0 (min_rtt=42 ms, rttvar=14.5 ms, 67 Mbps) operating cleanly at its
    // 1.25x BDP pipe window (440 KB in flight) alongside equal-RTT Udp:0
    // (srtt=47.3 ms, rttvar=2.0 ms, 60.4 Mbps) on a 16 KB staged backlog.
    let mut tcp_snap = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 42.0, mbps(67.0));
    tcp_snap.set_timing(crate::model::timing::PathTiming::startup(42.0, 14.5));
    tcp_snap.delivery_rate_bps = mbps(67.0);
    tcp_snap.product_progress_rate_bps = Some(mbps(67.0));
    tcp_snap.data_level_bytes_in_flight = 439_000;
    tcp_snap.tcp_peer_unconfirmed_bytes = Some(439_000);
    tcp_snap.has_durable_product_progress = true;
    tcp_snap.confidence = 1.0;

    let mut quic_snap = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 47.3, mbps(60.4));
    quic_snap.set_timing(crate::model::timing::PathTiming::startup(47.3, 2.0));
    quic_snap.delivery_rate_bps = mbps(60.4);
    quic_snap.product_progress_rate_bps = Some(mbps(60.4));
    quic_snap.has_durable_product_progress = true;
    quic_snap.confidence = 1.0;

    let tcp_peer = BulkEcfPeer {
        snapshot: tcp_snap,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 439_000,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(42)),
    };
    let quic_peer = BulkEcfPeer {
        snapshot: quic_snap,
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 256_000,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(42)),
    };

    let decision = bulk_ecf_candidate_decision(
        tcp_peer,
        quantum,
        &[quic_peer],
        16 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !decision.suppressed,
        "healthy equal-RTT TCP running at 1.25x BDP with transient rttvar must not be false-suppressed behind equal-RTT QUIC (decision={decision:?})"
    );
}

#[test]
fn unqualified_udp_guard1_respects_physical_bytes_in_flight_above_custody_outstanding() {
    let mux = MuxLimits::default();
    // Exact trace shape from wan1500-asym-fasttcp-slowquic-yt:
    // 8%-loss 200 ms QUIC has cwnd=22,262 B and physical bytes_in_flight=22,098 B
    // (including repairs/retransmits) while single-stream original_flight=2,822 B.
    let mut lossy_quic = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 200.0, mbps(1.0));
    lossy_quic.carrier_inflight_limit_bytes = 22_262;
    lossy_quic.bytes_in_flight = 22_098;
    lossy_quic.carrier_loss_rate = Some(0.08);

    let sized = unqualified_native_single_rtt_quantum_bytes(
        lossy_quic,
        2_822,
        Some(22_098),
        64 * 1024,
        64 * 1024,
        false,
        TrafficClass::Throughput,
        false,
        true,
        false,
        mux,
    );
    assert!(
        sized.is_none(),
        "when physical UDP bytes_in_flight (22,098 B) already fills cwnd (22,262 B), Guard 1 must block stacking another frame (got {sized:?})"
    );
}

#[test]
fn ecf_candidate_one_way_bdp_suppresses_solo_20m_200ms_while_admitting_1g_100ms_aggregation() {
    let mux = MuxLimits::default();
    let quantum = reliable_bulk_carrier_feed_quantum_bytes(mux);
    let now = Instant::now();

    // The 250 kB candidate one-way BDP and the 2 MiB horizon are both
    // below the two faster pipes (3 MB). The 8 MiB segment cannot
    // justify a slow assignment by charging the complete service tail.
    let fast_quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 40.0, mbps(300.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 1_500_000,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(40)),
    };
    let solo_slow_tcp = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 200.0, mbps(20.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(200)),
    };
    let slow_decision = bulk_ecf_candidate_decision(
        solo_slow_tcp,
        quantum,
        &[fast_quic],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        slow_decision.suppressed,
        "solo sustained 20 Mbps / 200 ms TCP behind 300 Mbps / 40 ms QUIC must be suppressed without SRTT_cand/2 cancellation (decision={slow_decision:?})"
    );

    // 2. Scale-invariance: 1 Gbps / 100 ms clean peer alongside 1 Gbps / 10 ms
    //    fast peer has candidate_one_way_bdp = 6.25 MB, so it aggregates cleanly
    //    when 8 MiB backlog is staged.
    let fast_1g = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(2), UnderlayProtocol::Udp, 10.0, mbps(1000.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: false,
        custody_outstanding_bytes: 1_250_000,
        custody_progress_at: Some(now),
        custody_min_rtt: Some(Duration::from_millis(10)),
    };
    let high_rtt_1g = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(3), UnderlayProtocol::Tcp, 100.0, mbps(1000.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: Some(Duration::from_millis(100)),
    };
    let gigabit_decision = bulk_ecf_candidate_decision(
        high_rtt_1g,
        quantum,
        &[fast_1g],
        8 * 1024 * 1024,
        TrafficClass::Throughput,
        mux,
        now,
    );
    assert!(
        !gigabit_decision.suppressed,
        "1 Gbps / 100 ms clean peer alongside 1 Gbps / 10 ms fast peer must aggregate during sustained bulk"
    );
}

#[test]
fn ecf_wait_ends_when_any_contributing_reference_rate_expires() {
    let now = Instant::now();
    let exp = now + Duration::from_millis(4);
    let peer = |id, rtt, expiry| BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(id), UnderlayProtocol::Tcp, rtt, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: expiry,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let candidate = peer(0, 300.0, None);
    let first = peer(1, 30.0, None);
    let other = peer(2, 40.0, Some(exp));
    let lane = TrafficClass::Throughput;
    let limits = MuxLimits::default();
    let d = bulk_ecf_candidate_decision(candidate, 1024, &[first, other], 1024, lane, limits, now);
    assert!(d.suppressed);
    assert_eq!(d.crossing_deadline, Some(exp));
    let stale = bulk_ecf_candidate_decision(candidate, 1024, &[other], 1024, lane, limits, exp);
    assert!(
        !stale.suppressed,
        "expired reference cannot keep blocking fresh service"
    );
}

#[test]
fn ecf_rechecks_a_switch_in_the_leading_reference_before_either_exits() {
    let now = Instant::now();
    let peer = |id, rtt, ready| BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(id), UnderlayProtocol::Tcp, rtt, mbps(100.0)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: ready,
        custody_outstanding_bytes: 1,
        custody_progress_at: Some(now),
        custody_min_rtt: None,
    };
    let candidate = peer(0, 1000.0, true);
    let mut a = peer(1, 200.0, false);
    a.snapshot.set_rttvar_for_test(75.0);
    let b = peer(2, 600.0, false);
    let evaluate = |refs: &[BulkEcfPeer], ms| {
        bulk_ecf_candidate_decision(
            candidate,
            1460,
            refs,
            1460,
            TrafficClass::Throughput,
            MuxLimits::default(),
            now + Duration::from_millis(ms),
        )
    };
    // A starts at 175 ms and ages after 200 ms. B remains at 300 ms
    // through the switch, then supplies a 300 ms margin instead of 100.
    for refs in [[a, b], [b, a]] {
        assert_eq!(
            evaluate(&refs, 0).crossing_deadline,
            Some(now + Duration::from_millis(325))
        );
        assert!(evaluate(&refs, 324).suppressed);
        assert!(!evaluate(&refs, 326).suppressed);
    }
    assert_eq!(
        evaluate(&[a], 0).crossing_deadline,
        Some(now + Duration::from_millis(425))
    );
}

#[test]
fn bulk_loss_cannot_wait_for_the_traffic_it_suppresses() {
    let now = Instant::now();
    let end = now + Duration::from_millis(4);
    let tcp = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 40., mbps(75.)),
        has_bulk_rate_evidence: true,
        candidate_has_measured_rate: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let mut quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(2), UnderlayProtocol::Udp, 200., mbps(75.)),
        ..tcp
    };
    quic.snapshot.carrier_loss_rate = Some(0.08);
    quic.snapshot.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: end,
        ppm: 80_000,
    });
    let offer = |data, at| {
        bulk_ecf_candidate_decision(
            data,
            65536,
            &[tcp],
            8 * 1024 * 1024,
            TrafficClass::Throughput,
            MuxLimits::default(),
            at,
        )
    };
    for known in [true, false] {
        quic.candidate_has_measured_rate = known;
        quic.has_bulk_rate_evidence = known;
        let live = offer(quic, now);
        assert!(live.suppressed);
        assert_eq!(live.crossing_deadline, Some(end));
        let mut unrelated = quic;
        unrelated.snapshot.carrier_loss_rate = Some(0.0);
        assert!(
            offer(unrelated, now).suppressed,
            "a detached metric cannot erase a loss event"
        );
        assert!(!offer(quic, end).suppressed);
        let mut detached = quic;
        detached.snapshot.bulk_quic_loss = None;
        assert!(!offer(detached, now).suppressed);
        detached.snapshot.loss_rate = 0.08;
        assert!(
            offer(detached, end).suppressed,
            "application feedback is independent"
        );
        assert_eq!(quic.snapshot.carrier_loss_rate, Some(0.08));
    }
}

#[test]
fn loss_expiry_reprices_both_roles_without_promoting_a_probe() {
    let now = Instant::now();
    let end = now + Duration::from_millis(5);
    let tcp = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(4), UnderlayProtocol::Tcp, 200., mbps(80.)),
        candidate_has_measured_rate: true,
        has_bulk_rate_evidence: true,
        candidate_rate_expires_at: None,
        is_ready: true,
        custody_outstanding_bytes: 0,
        custody_progress_at: None,
        custody_min_rtt: None,
    };
    let mut quic = BulkEcfPeer {
        snapshot: PathSnapshot::new(PathId(3), UnderlayProtocol::Udp, 80., mbps(80.)),
        ..tcp
    };
    quic.snapshot.carrier_loss_rate = Some(0.08);
    quic.snapshot.bulk_quic_loss = Some(crate::model::timing::QuicBulkLoss {
        expires_at: end,
        ppm: 80_000,
    });
    let wait = |a, b, at| {
        bulk_ecf_candidate_decision(
            a,
            65536,
            &[b],
            65536,
            TrafficClass::Throughput,
            MuxLimits::default(),
            at,
        )
        .suppressed
    };
    assert!(!wait(tcp, quic, now));
    assert!(wait(tcp, quic, end));
    assert!(!wait(quic, tcp, end));
    quic.has_bulk_rate_evidence = false;
    assert!(!wait(tcp, quic, end));
    quic.has_bulk_rate_evidence = true;
    quic.candidate_rate_expires_at = Some(end);
    assert!(!wait(tcp, quic, end));
}

#[test]
fn ecf_refreshes_only_observed_delay_without_changing_the_rejection() {
    use crate::model::timing::{PathTiming, PeerTiming, TransportTiming};
    let now = Instant::now();
    let candidate = |underlay, srtt, rate, min: Option<u64>| {
        let mut snapshot = PathSnapshot::new(PathId(1), underlay, srtt, mbps(rate));
        let transport = TransportTiming::new(srtt, 0.0);
        snapshot.set_timing(match underlay {
            UnderlayProtocol::Udp => PathTiming::quic(transport),
            UnderlayProtocol::Tcp => PathTiming::tcp(transport, PeerTiming::new(srtt, 0.0)),
        });
        BulkEcfPeer {
            snapshot,
            has_bulk_rate_evidence: true,
            candidate_has_measured_rate: true,
            candidate_rate_expires_at: None,
            is_ready: true,
            custody_outstanding_bytes: 0,
            custody_progress_at: None,
            custody_min_rtt: min.map(Duration::from_millis),
        }
    };
    let mut reference = candidate(UnderlayProtocol::Tcp, 20.0, 100.0, Some(20));
    reference.snapshot.id = PathId(0);
    let price = |offer| {
        bulk_ecf_candidate_decision(
            offer,
            64 * 1024,
            &[reference],
            64 * 1024,
            TrafficClass::Throughput,
            MuxLimits::default(),
            now,
        )
    };
    let mut delayed = candidate(UnderlayProtocol::Udp, 200.0, 100.0, Some(20));
    let mut measured = price(delayed);
    assert!(measured.suppressed && measured.refresh_idle_rtt);
    let mut blocked = None;
    BulkEcfSuppression::merge(&mut blocked, measured);
    assert!(blocked.unwrap().refresh_idle_rtt);
    measured.refresh_idle_rtt = false;
    for min in [None, Some(0), Some(200)] {
        assert_eq!(
            price(candidate(UnderlayProtocol::Udp, 200.0, 100.0, min)),
            measured
        );
    }
    // The latency component alone cannot explain this rejection.
    // Pricing those same loss rounds at minimum RTT can.
    let mut recovery = delayed;
    recovery.snapshot.loss_rate = 0.001;
    recovery
        .snapshot
        .set_timing(PathTiming::quic(TransportTiming::new(200.0, 100.0)));
    let costly = price(recovery);
    assert!(costly.suppressed && costly.refresh_idle_rtt);
    recovery.snapshot.loss_rate = 0.50;
    let damaged = price(recovery);
    assert!(damaged.suppressed && !damaged.refresh_idle_rtt);

    delayed.snapshot.set_rtt_for_test(200.0);
    assert_eq!(price(delayed), measured);
    assert!(!price(candidate(UnderlayProtocol::Tcp, 200.0, 100.0, Some(20))).refresh_idle_rtt);
    let slow = price(candidate(UnderlayProtocol::Udp, 200.0, 1.0, Some(20)));
    assert!(slow.suppressed && !slow.refresh_idle_rtt);
    let admitted = price(candidate(UnderlayProtocol::Udp, 30.0, 100.0, Some(20)));
    assert!(!admitted.suppressed && !admitted.refresh_idle_rtt);
}
