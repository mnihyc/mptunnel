use super::*;
use crate::config::{ClientSecurityConfig, ResourceLimits, SharedSecret};
use crate::model::capacity::{MAX_RELIABLE_SERVICE_QUANTUM_BYTES, reliable_bulk_product_windows};
use crate::model::path::next_carrier_path_instance_id;
use crate::protocol::{PathId, PathUsage};
use crate::runtime::path::{PacketPathAttachment, PacketPathSelectionInput};
use crate::transport::PathSpec;
use std::time::{Duration, Instant};

fn packet_path_context(paths: &[&str]) -> ClientPathContext {
    let paths = paths
        .iter()
        .map(|path| path.parse::<PathSpec>().expect("packet test path"))
        .collect();
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
            .expect("packet test secret"),
    );
    ClientPathContext::new(paths, security, ResourceLimits::default()).expect("packet path context")
}

fn install_packet_attachment(
    context: &ClientPathContext,
    key: RelayPathKey,
    usage: PathUsage,
) -> PacketPathAttachment {
    let path_instance_id = next_carrier_path_instance_id();
    let mut health = context.state.health().lock().expect("path health");
    let record = health.path_record_mut(key).expect("packet path record");
    match key.underlay {
        UnderlayProtocol::Tcp => record.install_tcp_peer_usage(
            PathId(u16::try_from(key.index).expect("test path ID")),
            path_instance_id,
            0,
            usage,
        ),
        UnderlayProtocol::Udp => record.install_peer_usage(path_instance_id, 0, usage),
    }
    PacketPathAttachment {
        key,
        path_instance_id,
    }
}

fn seed_native_packet_evidence(
    context: &ClientPathContext,
    attachment: PacketPathAttachment,
    rate_bps: u64,
    srtt_ms: f64,
) -> crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot {
    let mut health = context.state.health().lock().expect("path health");
    let record = health
        .path_record_mut(attachment.key)
        .expect("packet path record");
    record.carrier_srtt_ms = Some(srtt_ms);
    record.carrier_rttvar_ms = Some(srtt_ms / 8.0);
    record.carrier_delivery_rate_bps = Some(rate_bps as f64);
    record.carrier_pacing_rate_bps = Some(rate_bps as f64);
    record.carrier_delivery_samples = 10;
    record.carrier_delivery_sample_bytes = MAX_RELIABLE_SERVICE_QUANTUM_BYTES as u64;
    record.carrier_delivery_window_covered = true;
    let now = Instant::now();
    record.carrier_last_delivery_at = Some(now);
    record.carrier_bulk_proof_expires_at = Some(now + Duration::from_secs(60));
    record.carrier_app_limited = false;
    record.carrier_ack_derived_data_seen = true;
    drop(health);

    let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
        attachment.path_instance_id,
        PathMetricDirection::ClientToServer,
    );
    let authority =
        crate::runtime::path::authority::NativeCarrierRateAuthorityHandle::from_observation_for_test(
            scope,
            rate_bps,
            1,
            attachment.path_instance_id.as_u64(),
            Some(u128::from(rate_bps)),
        )
        .expect("packet-test native authority");
    authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            attachment.path_instance_id.as_u64(),
            Some(u128::from(rate_bps)),
            Duration::from_secs_f64(srtt_ms / 1_000.0),
            Duration::from_secs_f64(srtt_ms / 8_000.0),
            512 * 1_024,
            0,
            1_400,
            Some(rate_bps),
            false,
        )
        .expect("packet-test coherent native shape")
}

#[test]
fn request_bulk_discovery_publishes_only_the_configured_planning_product_window() {
    let context = packet_path_context(&["tcp://127.0.0.1:12701", "quic://127.0.0.1:12702"]);
    let instances = [
        RelayPathInstance {
            key: RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 1,
        },
        RelayPathInstance {
            key: RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 2,
        },
    ];
    for instance in instances {
        context.install_relay_path_instance_for_test(instance);
    }

    let observation = context.observe_reliable_request_paths(
        instances.map(|instance| (instance, None, ReliableRequestNativeShape::NotApplicable)),
        RequestPathEvidenceScope::BulkAdmission(PATH_OPEN_SCORE_BYTES),
    );
    let recovery = context.observe_reliable_request_paths(
        instances.map(|instance| (instance, None, ReliableRequestNativeShape::NotApplicable)),
        RequestPathEvidenceScope::PreparedRecovery,
    );
    assert!(recovery.bulk_candidates.is_empty());
    assert_eq!(recovery.paths.len(), observation.paths.len());
    for (exact, full) in recovery.paths.iter().zip(&observation.paths) {
        assert_eq!(exact.instance, full.instance);
        assert_eq!(exact.has_bulk_model_evidence, full.has_bulk_model_evidence);
        assert_eq!(
            exact.native_rate_proof_expires_at,
            full.native_rate_proof_expires_at
        );
        assert_eq!(exact.fresh_proof, full.fresh_proof);
        assert_eq!(
            exact.shared_snapshot.map(|s| s.id),
            full.shared_snapshot.map(|s| s.id)
        );
    }
    let planning_product_limit =
        reliable_bulk_product_windows(context.mux_limits).per_output_product_limit_bytes;
    assert!(!observation.bulk_candidates.is_empty());
    assert!(
        [UnderlayProtocol::Tcp, UnderlayProtocol::Udp]
            .into_iter()
            .all(|underlay| observation
                .bulk_candidates
                .iter()
                .any(|candidate| candidate.key.underlay == underlay))
    );
    assert!(observation.bulk_candidates.iter().all(|candidate| {
        candidate.snapshot.data_level_limit_bytes == planning_product_limit
            && candidate.snapshot.data_level_bytes_in_flight == 0
    }));
    assert!(observation.paths.iter().all(|path| {
        path.shared_snapshot
            .is_some_and(|snapshot| snapshot.data_level_limit_bytes == 0)
    }));
}

#[test]
fn physical_replacement_clears_predecessor_load_and_stale_drop_cannot_release_successor() {
    let context = packet_path_context(&["tcp://127.0.0.1:12710"]);
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let predecessor = RelayPathInstance {
        key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 1,
    };
    context.install_relay_path_instance_for_test(predecessor);
    let mut predecessor_lease = context
        .try_reserve_relay_path_load_if_unchanged(predecessor, TrafficClass::Throughput, 0, 0)
        .expect("predecessor path load reservation");
    let successor = RelayPathInstance {
        key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 2,
    };
    context.install_relay_path_instance_for_test(successor);

    assert!(
        context
            .reliable_path_snapshot_for_instance(predecessor)
            .is_none()
    );
    let successor_snapshot = context
        .reliable_path_snapshot_for_instance(successor)
        .expect("successor exact health");
    assert_eq!(successor_snapshot.active_flows, 0);
    let observation = context.observe_reliable_request_paths(
        [(successor, None, ReliableRequestNativeShape::NotApplicable)],
        RequestPathEvidenceScope::Attached,
    );
    assert_eq!(observation.paths[0].instance, successor);
    assert_eq!(
        observation.paths[0]
            .shared_snapshot
            .expect("exact successor observation")
            .active_flows,
        0,
    );
    assert!(
        !predecessor_lease.bind_to_instance(successor.path_instance_id),
        "an exact predecessor lease cannot rebind to a successor",
    );
    assert_eq!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .expect("failed rebind leaves successor unchanged")
            .active_flows,
        0,
    );

    let successor_lease = context
        .try_reserve_relay_path_load_if_unchanged(successor, TrafficClass::Throughput, 0, 0)
        .expect("successor path load reservation");
    assert_eq!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .expect("successor owns its own load")
            .active_flows,
        1,
    );

    predecessor_lease.set_recorded_lane(TrafficClass::Latency);
    assert_eq!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .expect("successor lane load remains exact")
            .active_latency_sensitive_flows,
        0,
        "a predecessor lane change must not reclassify successor load",
    );

    drop(predecessor_lease);
    assert_eq!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .expect("successor remains current")
            .active_flows,
        1,
        "dropping a predecessor lease must not release successor load",
    );

    drop(successor_lease);
    assert_eq!(
        context
            .reliable_path_snapshot_for_instance(successor)
            .expect("successor remains current")
            .active_flows,
        0,
    );
}

#[test]
fn packet_candidates_require_the_current_instance_and_do_not_consume_product_state() {
    let context = packet_path_context(&["quic://127.0.0.1:12720?initial-rate-mbps=80"]);
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let stale = PacketPathAttachment {
        key,
        path_instance_id: next_carrier_path_instance_id(),
    };
    let current = install_packet_attachment(&context, key, PathUsage::Available);
    {
        let mut health = context.state.health().lock().expect("path health");
        let record = health.path_record_mut(key).expect("packet path record");
        record.measured_rate_bps = Some(8_000_000_000.0);
        record.delivery_samples = 100;
        record.product_delivery_rate_bps = Some(9_000_000_000.0);
        record.product_delivery_samples = 100;
        record.product_delivery_sample_bytes =
            (MAX_RELIABLE_SERVICE_QUANTUM_BYTES as u64).saturating_mul(2);
        let sample_at = Instant::now();
        record.last_delivery_at = Some(sample_at);
        record.delivery_rate_expires_at = Some(sample_at + Duration::from_secs(1));
        record.product_last_delivery_at = Some(sample_at);
        record.product_delivery_rate_expires_at = Some(sample_at + Duration::from_secs(1));
        record.active_flows = 7;
        record.active_latency_sensitive_flows = 3;
        record.relay_queue_bytes = 64 * 1024;
        record.relay_bytes_in_flight = 128 * 1024;
        record.carrier_queue_bytes = 1_200;
        record.carrier_queue_bytes_observed = true;
        record.carrier_bytes_in_flight = 2_400;
        record.carrier_bytes_in_flight_observed = true;
        record.measured_loss_rate = Some(0.02);
    }

    let candidates = context.ordered_packet_path_candidates(
        &[
            PacketPathSelectionInput {
                attachment: stale,
                active_flows: 0,
                native_scheduling_shape: None,
            },
            PacketPathSelectionInput {
                attachment: current,
                active_flows: 0,
                native_scheduling_shape: None,
            },
        ],
        1_400,
    );
    assert_eq!(candidates.len(), 1);
    let candidate = candidates[0];
    assert_eq!(candidate.attachment, current);
    assert_eq!(candidate.snapshot.delivery_rate_bps, 80_000_000.0);
    assert_eq!(candidate.snapshot.product_progress_rate_bps, None);
    assert!(!candidate.snapshot.has_durable_product_progress);
    assert_eq!(candidate.snapshot.data_level_queue_bytes, 0);
    assert_eq!(candidate.snapshot.data_level_bytes_in_flight, 0);
    assert_eq!(candidate.snapshot.active_flows, 0);
    assert_eq!(candidate.snapshot.active_latency_sensitive_flows, 0);
    assert_eq!(candidate.snapshot.queue_bytes, 1_200);
    assert_eq!(candidate.snapshot.bytes_in_flight, 2_400);
    assert_eq!(candidate.snapshot.loss_rate, 0.02);

    let health = context.state.health().lock().expect("path health");
    let record = health.path_record(key).expect("packet path record");
    assert_eq!(record.active_flows, 7);
    assert_eq!(record.active_latency_sensitive_flows, 3);
    assert_eq!(record.relay_queue_bytes, 64 * 1024);
    assert_eq!(record.relay_bytes_in_flight, 128 * 1024);
    assert_eq!(record.product_delivery_rate_bps, Some(9_000_000_000.0));
}

#[test]
fn packet_candidates_use_native_evidence_with_regular_before_backup() {
    let context = packet_path_context(&[
        "quic://127.0.0.1:12730",
        "quic://127.0.0.1:12731",
        "quic://127.0.0.1:12732?backup=true",
        "quic://127.0.0.1:12733?control-only=true",
    ]);
    let attachments = (0..4)
        .map(|index| {
            install_packet_attachment(
                &context,
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                PathUsage::Available,
            )
        })
        .collect::<Vec<_>>();
    let native_shapes = [
        seed_native_packet_evidence(&context, attachments[0], 50_000_000, 40.0),
        seed_native_packet_evidence(&context, attachments[1], 500_000_000, 10.0),
        seed_native_packet_evidence(&context, attachments[2], 10_000_000_000, 1.0),
        seed_native_packet_evidence(&context, attachments[3], 10_000_000_000, 1.0),
    ];

    let inputs = attachments
        .iter()
        .copied()
        .zip(native_shapes)
        .map(
            |(attachment, native_scheduling_shape)| PacketPathSelectionInput {
                attachment,
                active_flows: 0,
                native_scheduling_shape: Some(native_scheduling_shape),
            },
        )
        .collect::<Vec<_>>();
    let candidates = context.ordered_packet_path_candidates(&inputs, 1_400);
    assert_eq!(
        candidates.len(),
        3,
        "control-only paths are not packet outputs"
    );
    assert_eq!(candidates[0].attachment, attachments[1]);
    assert_eq!(
        candidates[0].native_authority_stamp,
        Some(native_shapes[1].stamp()),
        "packet candidate retains the exact attachment-owned authority token",
    );
    assert_eq!(candidates[1].attachment, attachments[0]);
    assert_eq!(
        candidates[2].attachment, attachments[2],
        "backup remains behind every schedulable regular attachment"
    );
    assert_eq!(candidates[0].snapshot.delivery_rate_bps, 500_000_000.0);
    assert!(candidates[0].eta_ms < candidates[1].eta_ms);
    assert!(candidates[2].eta_ms < candidates[0].eta_ms);
}

#[test]
fn packet_candidates_balance_equal_paths_with_packet_plane_load() {
    let context = packet_path_context(&[
        "quic://127.0.0.1:12740?initial-rate-mbps=500",
        "quic://127.0.0.1:12741?initial-rate-mbps=500",
    ]);
    let attachments = (0..2)
        .map(|index| {
            install_packet_attachment(
                &context,
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                PathUsage::Available,
            )
        })
        .collect::<Vec<_>>();
    let candidates = context.ordered_packet_path_candidates(
        &[
            PacketPathSelectionInput {
                attachment: attachments[0],
                active_flows: 8,
                native_scheduling_shape: None,
            },
            PacketPathSelectionInput {
                attachment: attachments[1],
                active_flows: 0,
                native_scheduling_shape: None,
            },
        ],
        1_400,
    );
    assert_eq!(candidates[0].attachment, attachments[1]);
}

#[test]
fn request_rate_prior_does_not_restore_missing_or_unavailable_native_authority() {
    let context = packet_path_context(&["quic://127.0.0.1:12703"]);
    let instance = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 1,
    };
    context.install_relay_path_instance_for_test(instance);
    let stale = RelayPathInstance {
        path_instance_id: next_carrier_path_instance_id(),
        ..instance
    };
    for (id, native, expected, unavailable) in [
        (
            instance,
            ReliableRequestNativeShape::NotApplicable,
            Some(RateHint::Unknown),
            false,
        ),
        (
            instance,
            ReliableRequestNativeShape::Unavailable,
            None,
            true,
        ),
        (
            stale,
            ReliableRequestNativeShape::NotApplicable,
            None,
            false,
        ),
    ] {
        let observation = context.observe_reliable_request_paths(
            [(id, None, native)],
            RequestPathEvidenceScope::PreparedRecovery,
        );
        let evidence = &observation.paths[0];
        assert_eq!(evidence.initial_rate, expected);
        assert_eq!(evidence.shared_snapshot.is_some(), expected.is_some());
        assert_eq!(evidence.native_authority_unavailable, unavailable);
    }
}

#[test]
fn throughput_startup_prefers_authenticated_carrier_over_unjoined_path() {
    let context = packet_path_context(&["tcp://127.0.0.1:12740", "quic://127.0.0.1:12741"]);
    let quic_key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let _ = install_packet_attachment(&context, quic_key, PathUsage::Available);
    let ordered = context.ordered_reliable_path_keys(TrafficClass::Throughput, 64 * 1024);
    assert_eq!(
        ordered.first().copied(),
        Some(quic_key),
        "authenticated carrier must precede unjoined/establishing paths on throughput opens"
    );
}

#[test]
fn initial_open_uses_rtt_equivalence_tier_without_one_sample_rttvar_or_handshake_rate_bias() {
    let setup = |tcp_srtt_ms: f64, quic_srtt_ms: f64| -> RelayPathKey {
        let context = packet_path_context(&[
            "tcp://127.0.0.1:12750?max-tcp-carriers=1",
            "quic://127.0.0.1:12751",
        ]);
        let tcp_key = RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        };
        let quic_key = RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        };
        let tcp_inst = next_carrier_path_instance_id();
        let quic_inst = next_carrier_path_instance_id();
        context.install_relay_path_instance_for_test(RelayPathInstance {
            key: tcp_key,
            path_instance_id: tcp_inst,
            attachment_id: 0,
        });
        context.install_relay_path_instance_for_test(RelayPathInstance {
            key: quic_key,
            path_instance_id: quic_inst,
            attachment_id: 0,
        });
        {
            let mut health = context.health().lock().expect("health lock");
            // TCP: single readiness RTT sample (RFC 9002 rttvar = srtt / 2).
            let _ = health
                .path_record_mut(tcp_key)
                .expect("tcp record")
                .set_peer_timing_for_test(tcp_srtt_ms, tcp_srtt_ms / 2.0);

            // QUIC: 4 handshake ACKs (low rttvar, 230 kbps app-limited rate).
            let quic_rec = health.path_record_mut(quic_key).expect("quic record");
            quic_rec.carrier_srtt_ms = Some(quic_srtt_ms);
            quic_rec.carrier_rttvar_ms = Some(quic_srtt_ms / 6.0);
            quic_rec.carrier_delivery_rate_bps = Some(230_464.0);
            quic_rec.carrier_delivery_samples = 1;
            quic_rec.carrier_delivery_sample_bytes = 4_107;
            quic_rec.carrier_app_limited = true;
            quic_rec.carrier_current_app_limited = Some(true);
            quic_rec.carrier_ack_derived_data_seen = true;
        }
        context.ordered_reliable_path_keys(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES)[0]
    };

    // Equal RTT (101 ms TCP vs 100 ms QUIC): stays in fastest equivalence tier
    // and preserves configured order (TCP first), avoiding 1-sample rttvar bias.
    assert_eq!(
        setup(101.0, 100.0).underlay,
        UnderlayProtocol::Tcp,
        "equal-RTT TCP must not lose initial open to QUIC due to 1-sample rttvar/handshake confidence bias"
    );
    // Asymmetric fast QUIC (41 ms QUIC vs 200 ms TCP): QUIC wins cleanly.
    assert_eq!(
        setup(200.0, 41.2).underlay,
        UnderlayProtocol::Udp,
        "live 41 ms QUIC must beat 200 ms TCP on initial stream open"
    );
    // Asymmetric fast TCP (40 ms TCP vs 200 ms QUIC): TCP wins cleanly.
    assert_eq!(
        setup(40.0, 200.0).underlay,
        UnderlayProtocol::Tcp,
        "live 40 ms TCP must beat 200 ms QUIC on initial stream open"
    );
}

#[test]
fn quic_open_loss_changes_a_live_exchange_without_changing_eligibility() {
    let context = packet_path_context(&[
        "tcp://127.0.0.1:12750?max-tcp-carriers=1",
        "quic://127.0.0.1:12751",
    ]);
    let tcp = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let quic = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    for key in [tcp, quic] {
        context.install_relay_path_instance_for_test(RelayPathInstance {
            key,
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        });
    }
    {
        let mut health = context.health().lock().unwrap();
        let _ = health
            .path_record_mut(tcp)
            .unwrap()
            .set_peer_timing_for_test(80., 40.);
        let q = health.path_record_mut(quic).unwrap();
        q.carrier_srtt_ms = Some(50.);
        q.carrier_rttvar_ms = Some(10.);
    }
    let order = || context.ordered_reliable_path_keys(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES);
    let record = |p, at| {
        context
            .health()
            .lock()
            .unwrap()
            .path_record_mut(quic)
            .unwrap()
            .set_quic_loss_for_test(p, at)
    };
    assert_eq!(order(), vec![quic, tcp]);
    record(500_000, Instant::now());
    assert_eq!(order(), vec![tcp, quic]);
    record(0, Instant::now());
    assert_eq!(order(), vec![quic, tcp]);
    record(500_000, Instant::now() - Duration::from_secs(2));
    assert_eq!(order(), vec![quic, tcp]);
}

/// A real CREATE election. Scheduling data on an existing attachment
/// still prices committed bytes separately from opening a new exchange.
struct ExchangePair {
    paths: ClientPathContext,
    tcp: PacketPathAttachment,
    quic: PacketPathAttachment,
}

impl ExchangePair {
    fn new(tcp_ms: f64, quic_ms: f64) -> Self {
        let paths = packet_path_context(&[
            "tcp://127.0.0.1:12750?max-tcp-carriers=1",
            "quic://127.0.0.1:12751",
        ]);
        let install = |underlay| {
            install_packet_attachment(
                &paths,
                RelayPathKey { underlay, index: 0 },
                PathUsage::Available,
            )
        };
        let tcp = install(UnderlayProtocol::Tcp);
        let quic = install(UnderlayProtocol::Udp);
        {
            let mut health = paths.health().lock().unwrap();
            health.tcp[0].set_peer_timing_for_test(tcp_ms, tcp_ms / 8.);
            health.udp[0].carrier_srtt_ms = Some(quic_ms);
            health.udp[0].carrier_rttvar_ms = Some(quic_ms / 8.);
        }
        Self { paths, tcp, quic }
    }

    fn first(&self) -> RelayPathKey {
        let candidate = |p: PacketPathAttachment, ordinal| ReliableRelayReturnCandidate {
            key: p.key,
            path_instance_id: Some(p.path_instance_id),
            ordinal,
        };
        let frozen = [candidate(self.tcp, 0), candidate(self.quic, 1)];
        let order = self
            .paths
            .initial_open_order(&frozen, TrafficClass::Latency);
        assert!(order == frozen || order == [frozen[1], frozen[0]]);
        order[0].key
    }

    fn seed(&self, path: PacketPathAttachment, rtt: f64) {
        let _ = seed_native_packet_evidence(&self.paths, path, 40_000_000, rtt);
    }

    fn expire(&self, path: PacketPathAttachment) {
        self.paths
            .health()
            .lock()
            .unwrap()
            .path_record_mut(path.key)
            .unwrap()
            .carrier_bulk_proof_expires_at = Some(Instant::now());
    }
}

#[test]
fn interactive_create_keeps_an_idle_fast_peer_across_competing_rate_epochs() {
    // All admission, policy, timing, load and flight facts remain fixed.
    for tcp_faster in [true, false] {
        let c = if tcp_faster {
            ExchangePair::new(40., 200.)
        } else {
            ExchangePair::new(200., 40.)
        };
        let (fast, slow) = if tcp_faster {
            (c.tcp, c.quic)
        } else {
            (c.quic, c.tcp)
        };
        assert_eq!(c.first(), fast.key);
        c.seed(slow, 200.);
        assert_eq!(c.first(), fast.key);
        c.seed(fast, 40.);
        assert_eq!(c.first(), fast.key);
        c.expire(fast);
        assert_eq!(c.first(), fast.key);
        c.expire(slow);
        assert_eq!(c.first(), fast.key);
    }
}

#[test]
fn datagram_interest_binds_once_and_does_not_follow_a_replacement() {
    use TrafficClass::{Latency, RealtimeDatagram, Throughput};
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let c = packet_path_context(&[
            "tcp://127.0.0.1:4122?max-tcp-carriers=1",
            "quic://127.0.0.1:4123",
        ]);
        let key = RelayPathKey { underlay, index: 0 };
        let check = |all, priority, only| {
            let h = c.health().lock().unwrap();
            let x = h.path_record(key).unwrap();
            assert_eq!(
                (
                    x.active_flows,
                    x.active_latency_sensitive_flows,
                    x.datagram_load_only()
                ),
                (all, priority, only)
            );
        };
        let mut pending = c.reserve_relay_path_load(key, RealtimeDatagram).unwrap();
        check(1, 1, false);
        let first = install_packet_attachment(&c, key, PathUsage::Available);
        check(1, 1, false);
        assert!(pending.bind_to_instance(first.path_instance_id));
        assert!(pending.bind_to_instance(first.path_instance_id));
        check(1, 1, true);
        let second = c.reserve_relay_path_load(key, RealtimeDatagram).unwrap();
        check(2, 2, true);
        pending.set_recorded_lane(Latency);
        check(2, 2, false);
        pending.set_recorded_lane(Throughput);
        check(2, 1, false);
        pending.set_recorded_lane(RealtimeDatagram);
        check(2, 2, true);
        let _next = install_packet_attachment(&c, key, PathUsage::Available);
        check(0, 0, false);
        let current = c.reserve_relay_path_load(key, RealtimeDatagram).unwrap();
        pending.set_recorded_lane(Latency);
        drop((pending, second));
        check(1, 1, true);
        drop(current);
        check(0, 0, false);
    }
}

#[test]
fn shared_unproven_services_keep_their_turn_behind_established_members() {
    for occupying_tcp in [true, false] {
        let c = ExchangePair::new(40., 200.);
        let (occupied, measured) = if occupying_tcp {
            (c.tcp, c.quic)
        } else {
            (c.quic, c.tcp)
        };
        c.seed(measured, 80.);
        let lease = c
            .paths
            .reserve_relay_path_load(occupied.key, TrafficClass::RealtimeDatagram)
            .unwrap();
        let check = || c.paths.reliable_bulk_invitations();
        assert_eq!(
            check(),
            (
                vec![measured.key],
                vec![(occupied.key, occupied.path_instance_id)]
            )
        );
        let (_, second) = check();
        let reserve = || {
            c.paths.reserve_reliable_invitation(
                second[0].0,
                TrafficClass::Throughput,
                Some(second[0].1),
            )
        };
        let first = reserve().unwrap();
        assert!(
            reserve().is_none(),
            "a second preselected proposal lost the same position"
        );
        drop(first);
        // A peer backup, a disabled path and an already verified service
        // cannot use the unmeasured, occupied slot to bypass other rules.
        let update = |usage, disabled, proof| {
            let mut health = c.paths.health().lock().unwrap();
            let entry = health.path_record_mut(occupied.key).unwrap();
            entry.peer_usage = Some(usage);
            entry.manual_disabled = disabled;
            entry.path_proof_success = proof;
        };
        update(PathUsage::Backup, false, false);
        assert_eq!(check(), (vec![measured.key], vec![]));
        update(PathUsage::Available, true, false);
        assert_eq!(check(), (vec![measured.key], vec![]));
        update(PathUsage::Available, false, true);
        let (ranked, tail) = check();
        assert!(tail.is_empty());
        assert_eq!(
            ranked,
            c.paths
                .ordered_reliable_bulk_striping_path_keys(PATH_OPEN_SCORE_BYTES)
        );
        update(PathUsage::Available, false, false);
        drop(lease);
        assert_eq!(check(), (vec![occupied.key, measured.key], vec![]));
        let _replacement = install_packet_attachment(&c.paths, occupied.key, PathUsage::Available);
        let _on_new = c
            .paths
            .reserve_relay_path_load(occupied.key, TrafficClass::RealtimeDatagram)
            .unwrap();
        assert!(
            reserve().is_none(),
            "a replacement cannot inherit the earlier invitation"
        );
    }
}

#[test]
fn interactive_create_still_prices_real_backlog_and_respects_peer_reserve() {
    let c = ExchangePair::new(40., 200.);
    c.seed(c.quic, 200.);
    // The unknown-capacity path actually owes a scoring flight here.
    {
        let mut h = c.paths.health().lock().unwrap();
        h.tcp[0].carrier_queue_bytes_observed = true;
        h.tcp[0].carrier_queue_bytes = PATH_OPEN_SCORE_BYTES as u64;
    }
    assert_eq!(c.first(), c.quic.key);
    c.paths.health().lock().unwrap().tcp[0].carrier_queue_bytes = 0;
    assert_eq!(c.first(), c.tcp.key);
    c.paths.health().lock().unwrap().tcp[0].peer_usage = Some(PathUsage::Backup);
    assert_eq!(c.first(), c.quic.key);
}

#[test]
fn interactive_create_uses_an_actual_peer_exchange_in_both_directions_of_a_delay_change() {
    use crate::model::timing::PeerTiming;
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    let c = ExchangePair::new(40., 200.);
    let start = Instant::now() - Duration::from_secs(14);
    let peer = std::sync::Arc::new(PeerRoundTrip::new(
        Duration::from_secs(10),
        Duration::from_secs(30),
        PeerTiming::prior(333., 0.),
    ));
    let heartbeat = |t, rtt| {
        peer.record(
            Duration::from_millis(rtt),
            start + Duration::from_secs(t),
            PeerRoundTripSource::Heartbeat,
        )
    };
    heartbeat(0, 40);
    // The local TCP hop stays at one millisecond throughout the peer changes.
    {
        let mut h = c.paths.health().lock().unwrap();
        h.tcp[0].carrier_srtt_ms = Some(1.);
        h.tcp[0].peer_timing = Some(peer.clone());
    }
    c.seed(c.quic, 200.);
    assert_eq!(c.first(), c.tcp.key);
    heartbeat(1, 600);
    assert!(peer.timing_at(Instant::now()).unwrap().srtt_ms() < 200.);
    assert_eq!(c.first(), c.quic.key);
    // A long bad interval followed by recovery is the opposite case.
    for sample in 2..12 {
        heartbeat(sample, 600);
    }
    heartbeat(12, 40);
    assert!(peer.timing_at(Instant::now()).unwrap().srtt_ms() > 200.);
    assert_eq!(c.first(), c.tcp.key);
}

#[test]
fn interactive_create_keeps_current_ordered_loss_risk_on_a_priced_offer() {
    let c = ExchangePair::new(120., 40.);
    c.seed(c.quic, 40.);
    assert_eq!(c.first(), c.quic.key);
    // A lone packet would have a 0.25 PTO surcharge. A full ordered
    // flight has a substantially larger chance of needing recovery.
    c.paths.health().lock().unwrap().udp[0].set_quic_loss_for_test(200_000, Instant::now());
    assert_eq!(c.first(), c.tcp.key);
    c.paths.health().lock().unwrap().udp[0].set_quic_loss_for_test(0, Instant::now());
    assert_eq!(c.first(), c.quic.key);
}

#[test]
fn interactive_create_keeps_queue_bytes_and_only_discounts_a_measured_pipe() {
    use crate::runtime::path::model::opening_projection;
    let c = ExchangePair::new(40., 200.);
    let observe = |flight, queue| {
        let mut h = c.paths.health().lock().unwrap();
        let r = &mut h.tcp[0];
        r.carrier_bytes_in_flight_observed = true;
        r.carrier_bytes_in_flight = flight;
        r.carrier_queue_bytes_observed = true;
        r.carrier_queue_bytes = queue;
        opening_projection(&c.paths.tcp_paths[0], 0, r.observation_at(Instant::now()))
    };
    let (unpriced, n) = observe(60_000, 9_000);
    assert_eq!(
        (unpriced.bytes_in_flight, unpriced.queue_bytes, n),
        (60_000, 9_000, 0)
    );
    // 40 Mbps, 10 ms local hop. A 40 ms peer does not provide 200 kB
    // of physical credit on this socket. A queue is never in the pipe.
    c.seed(c.tcp, 10.);
    let (priced, n) = observe(60_000, 9_000);
    assert_eq!(n, PATH_OPEN_SCORE_BYTES);
    assert_eq!(
        (priced.bytes_in_flight, priced.queue_bytes),
        (10_000, 9_000)
    );
    assert_eq!(priced.peer_timing().srtt_ms(), 40.);
    assert_eq!(observe(10_000, 9_000).0.bytes_in_flight, 0);
    c.expire(c.tcp);
    assert_eq!(observe(60_000, 9_000).0.bytes_in_flight, 60_000);
}

#[test]
fn interactive_create_does_not_promote_a_replacement_for_a_frozen_identity() {
    let c = ExchangePair::new(40., 200.);
    let slot = |p: PacketPathAttachment, ordinal| ReliableRelayReturnCandidate {
        key: p.key,
        path_instance_id: Some(p.path_instance_id),
        ordinal,
    };
    let frozen = [slot(c.tcp, 0), slot(c.quic, 1)];
    let _next = install_packet_attachment(&c.paths, c.tcp.key, PathUsage::Available);
    c.paths.health().lock().unwrap().tcp[0].set_peer_timing_for_test(1., 0.1);
    let order = c.paths.initial_open_order(&frozen, TrafficClass::Latency);
    assert_eq!(order, [frozen[1], frozen[0]]);
}

#[test]
fn interactive_create_cannot_use_an_expired_or_superseded_exchange() {
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    let clock = PeerRoundTrip::for_test(200., 25.);
    let last = clock.last().unwrap().observed_at;
    let peer = clock.timing_at(last).unwrap();
    let sample = |at, paired| clock.opening_exchange(at, paired).0;
    assert_eq!(clock.opening_exchange(last, peer), (Some(200.), Some(last)));
    assert_eq!(
        clock.opening_exchange(last - Duration::from_nanos(1), peer),
        (None, None)
    );
    assert_eq!(sample(last + Duration::from_secs(86_400), peer), None);
    let next = last + Duration::from_millis(100);
    clock.record(
        Duration::from_millis(40),
        next,
        PeerRoundTripSource::Heartbeat,
    );
    assert_eq!(clock.opening_exchange(next, peer), (None, None));
    let updated = clock.timing_at(next).unwrap();
    assert_eq!(sample(next, updated), Some(40.));
    assert_eq!(updated.srtt_ms(), 180.);
}

#[test]
fn silent_stream_reservations_cannot_invent_a_queue_on_an_idle_carrier() {
    // A cold 40 ms service and a 200 ms competitor in either direction.
    // Eleven simultaneous holders used to add 11 * PTO/10 to a new
    // opening even with no admitted bytes in flight.
    for tcp_faster in [true, false] {
        let c = if tcp_faster {
            ExchangePair::new(40., 200.)
        } else {
            ExchangePair::new(200., 40.)
        };
        let (fast, slow) = if tcp_faster {
            (c.tcp, c.quic)
        } else {
            (c.quic, c.tcp)
        };
        {
            let mut health = c.paths.health().lock().unwrap();
            let entry = health.path_record_mut(fast.key).unwrap();
            entry.active_flows = 11;
            entry.active_latency_sensitive_flows = 11;
        }
        assert_eq!(c.first(), fast.key);
        // Capacity-independent selection must still pay for an actual
        // undelivered command. A lower propagation estimate cannot clear it.
        {
            let mut health = c.paths.health().lock().unwrap();
            let entry = health.path_record_mut(fast.key).unwrap();
            entry.carrier_queue_bytes_observed = true;
            entry.carrier_queue_bytes = PATH_OPEN_SCORE_BYTES as u64;
        }
        assert_eq!(c.first(), slow.key);
    }
}

#[test]
fn cold_open_retains_the_less_loaded_peer_for_equal_costs() {
    let c = ExchangePair::new(60., 60.);
    let first = c.first();
    {
        let mut health = c.paths.health().lock().unwrap();
        let r = health.path_record_mut(first).unwrap();
        r.active_flows = 1;
        r.active_latency_sensitive_flows = 1;
    }
    assert_ne!(c.first(), first);
}

#[test]
fn elected_latency_exchange_uses_cost_before_load_for_nearby_clocks() {
    // Ordinary discovery keeps its own bootstrap tier. Only this
    // transaction compares the cost of the live exchange directly.
    let equal = ExchangePair::new(100., 100.);
    assert_eq!(equal.first(), equal.tcp.key);
    let quicker = ExchangePair::new(101., 100.);
    assert_eq!(quicker.first(), quicker.quic.key);
    assert_eq!(
        quicker
            .paths
            .ordered_reliable_path_keys(TrafficClass::Latency, PATH_OPEN_SCORE_BYTES)[0],
        quicker.tcp.key
    );
}

#[test]
fn acquisition_keeps_cold_backup_routes_until_the_attempt() {
    let c = packet_path_context(&[
        "tcp://127.0.0.1:11151?max-tcp-carriers=1",
        "tcp://127.0.0.1:11152?max-tcp-carriers=1&backup=true",
        "quic://127.0.0.1:11153",
        "quic://127.0.0.1:11154?backup=true",
    ]);
    for lane in [TrafficClass::Latency, TrafficClass::RealtimeDatagram] {
        assert_eq!(c.ordered_tcp_path_indices(lane, 64), [0, 1]);
        assert_eq!(
            c.ordered_udp_stream_reinjection_path_indices(Some(0), lane, 64),
            [1]
        );
    }
}

#[test]
fn initial_open_tiers_precede_a_discovery_rank_even_when_both_members_are_live() {
    let c = packet_path_context(&[
        "tcp://127.0.0.1:11251?max-tcp-carriers=1",
        "tcp://127.0.0.1:11252?max-tcp-carriers=1&expensive=true",
    ]);
    let members = [PathUsage::Backup, PathUsage::Available]
        .into_iter()
        .enumerate()
        .map(|(index, usage)| {
            let key = RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            };
            let attachment = install_packet_attachment(&c, key, usage);
            ReliableRelayReturnCandidate {
                key,
                path_instance_id: Some(attachment.path_instance_id),
                ordinal: index as u8,
            }
        })
        .collect::<Vec<_>>();
    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        let chosen = c.initial_open_order(&members, lane);
        assert_eq!(chosen, [members[1], members[0]]);
    }
}

#[test]
fn quic_open_diagnostics_are_scoped_to_the_actual_carrier() {
    let c = packet_path_context(&["quic://127.0.0.1:52100"]);
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let first = RelayPathInstance {
        key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 1,
    };
    let next = RelayPathInstance {
        key,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 2,
    };
    assert!(
        c.opened_quic_path_metrics(0, first.path_instance_id)
            .is_none()
    );
    c.install_relay_path_instance_for_test(first);
    let m = c
        .opened_quic_path_metrics(0, first.path_instance_id)
        .unwrap();
    assert_eq!(m.direction, PathMetricDirection::ClientToServer);
    c.install_relay_path_instance_for_test(next);
    assert!(
        c.opened_quic_path_metrics(0, first.path_instance_id)
            .is_none()
    );
    assert!(
        c.opened_quic_path_metrics(0, next.path_instance_id)
            .is_some()
    );
}

#[test]
fn busy_exchange_requires_a_current_chronological_receipt() {
    use crate::runtime::path::custody::CarrierCustody;
    let now = Instant::now();
    let tick = Duration::from_nanos(1);
    let received = now - Duration::from_millis(10);
    let busy = CarrierCustody {
        delivered_bytes: 100,
        sent_bytes: 200,
        progress_at: Some(received),
        confirmed_marker_at: Some(received - Duration::from_millis(90)),
        ..Default::default()
    };
    assert_eq!(busy.busy_exchange_ms(received, now), Some(90.));
    assert_eq!(busy.busy_exchange_ms(received + tick, now), None);
    assert_eq!(busy.busy_exchange_ms(received, received - tick), None);
    for marker in [None, Some(received), Some(received + tick)] {
        let invalid = CarrierCustody {
            confirmed_marker_at: marker,
            ..busy
        };
        assert_eq!(invalid.busy_exchange_ms(received, now), None);
    }
}

#[test]
fn native_flight_can_overlap_a_measured_quic_round_without_an_offer_forecast() {
    use crate::model::carrier_rate_authority::CarrierRateAuthorityBasis;
    use crate::runtime::path::model::{ClientPathObservation, opening_projection};
    let c = ExchangePair::new(40., 200.);
    let path = &c.paths.udp_paths[0];
    let mut observation = ClientPathObservation {
        carrier_srtt_ms: Some(200.),
        native_carrier_authority_basis: Some(CarrierRateAuthorityBasis::NativeOperational),
        carrier_current_app_limited: Some(true),
        carrier_delivery_rate_bps: Some(8_000_000.),
        carrier_bytes_in_flight_observed: true,
        carrier_bytes_in_flight: 260_000,
        carrier_queue_bytes_observed: true,
        carrier_queue_bytes: 8192,
        ..Default::default()
    };
    // Marked operational service on this pipe, with no durable delivery
    // window to price the prospective body. A real queue remains payable.
    let (priced, bytes) = opening_projection(path, 0, observation);
    assert_eq!(
        (bytes, priced.bytes_in_flight, priced.queue_bytes),
        (0, 60_000, 8192)
    );
    observation.native_carrier_authority_basis = None;
    let (unknown, bytes) = opening_projection(path, 0, observation);
    assert_eq!(
        (bytes, unknown.bytes_in_flight, unknown.queue_bytes),
        (0, 260_000, 8192)
    );
    observation.carrier_srtt_ms = None;
    observation.native_carrier_authority_basis = Some(CarrierRateAuthorityBasis::NativeOperational);
    assert_eq!(
        opening_projection(path, 0, observation).0.bytes_in_flight,
        260_000
    );
}

#[test]
fn interactive_recovery_excludes_a_failed_instance_without_changing_create() {
    let c = ExchangePair::new(40., 200.);
    {
        let mut h = c.paths.health().lock().unwrap();
        assert!(h.tcp[0].mark_data_plane_failure(c.tcp.path_instance_id, Instant::now(), false));
        h.udp[0].peer_usage = Some(PathUsage::Backup);
    }
    assert!(
        c.paths
            .reserve_relay_path_load(c.tcp.key, TrafficClass::Latency)
            .is_none()
    );
    let keys = c.paths.ordered_reliable_reinjection_path_keys(
        None,
        None,
        TrafficClass::Latency,
        PATH_OPEN_SCORE_BYTES,
    );
    assert_eq!(keys, [c.quic.key]);
    // The helper verifies an exact permutation of both frozen ordinals.
    let _ = c.first();
}

#[test]
fn discovery_rechecks_the_current_peer_backup_set_when_charging_the_last_slot() {
    for active_tcp in [true, false] {
        let c = ExchangePair::new(40., 200.);
        let (measured, occupied) = if active_tcp {
            (c.tcp, c.quic)
        } else {
            (c.quic, c.tcp)
        };
        c.seed(measured, 80.);
        let _bound = c
            .paths
            .reserve_relay_path_load(occupied.key, TrafficClass::RealtimeDatagram)
            .unwrap();
        let change = |key, usage| {
            c.paths
                .health()
                .lock()
                .unwrap()
                .path_record_mut(key)
                .unwrap()
                .peer_usage = Some(usage);
        };
        change(occupied.key, PathUsage::Backup);
        let reserve = || {
            c.paths.reserve_reliable_invitation(
                occupied.key,
                TrafficClass::Throughput,
                Some(occupied.path_instance_id),
            )
        };
        assert!(reserve().is_none(), "regular service still present");
        change(measured.key, PathUsage::Backup);
        let (_, spare) = c.paths.reliable_bulk_invitations();
        assert_eq!(spare, [(occupied.key, occupied.path_instance_id)]);
        let claim = reserve().expect("an all-peer-backup inventory must admit its own choice");
        assert!(reserve().is_none(), "one reliable claimant at most");
        drop(claim);
        change(measured.key, PathUsage::Available);
        assert!(
            reserve().is_none(),
            "a regular service returned before reservation"
        );
    }
}

#[test]
fn bulk_recovery_preserves_a_reservable_backup_when_the_regular_instance_has_failed() {
    let c = ExchangePair::new(40., 200.);
    {
        let mut h = c.paths.health().lock().unwrap();
        assert!(h.tcp[0].mark_data_plane_failure(c.tcp.path_instance_id, Instant::now(), false));
        h.udp[0].peer_usage = Some(PathUsage::Backup);
    }
    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        assert!(c.paths.reserve_relay_path_load(c.tcp.key, lane).is_none());
        let keys =
            c.paths
                .ordered_reliable_reinjection_path_keys(None, None, lane, PATH_OPEN_SCORE_BYTES);
        assert_eq!(keys, [c.quic.key], "{lane:?}");
        assert!(c.paths.reserve_relay_path_load(keys[0], lane).is_some());
    }
    let _ = c.first();
}
