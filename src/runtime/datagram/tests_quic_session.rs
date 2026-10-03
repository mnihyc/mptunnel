use super::*;
use crate::model::path::next_carrier_path_instance_id;
use crate::runtime::path::{ClientPathHealth, ClientPathHealthRecord};

#[test]
fn quic_datagram_status_uses_the_spawning_carrier_instance_fence() {
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let stale_instance_id = next_carrier_path_instance_id();
    let current_instance_id = next_carrier_path_instance_id();
    state.install_peer_path_usage(
        UnderlayProtocol::Udp,
        0,
        current_instance_id,
        0,
        PathUsage::Available,
    );

    assert!(
        !apply_client_udp_datagram_path_status(
            &state,
            0,
            stale_instance_id,
            PathId(0),
            PathId(0),
            99,
            PathUsage::Backup,
        )
        .expect("matching wire path ID")
    );
    assert!(
        apply_client_udp_datagram_path_status(
            &state,
            0,
            current_instance_id,
            PathId(0),
            PathId(0),
            1,
            PathUsage::Backup,
        )
        .expect("matching wire path ID")
    );
    assert!(
        !apply_client_udp_datagram_path_status(
            &state,
            0,
            current_instance_id,
            PathId(0),
            PathId(0),
            1,
            PathUsage::Available,
        )
        .expect("matching wire path ID")
    );
    assert_eq!(
        state.peer_path_usage(UnderlayProtocol::Udp, 0),
        Some(PathUsage::Backup)
    );
}

#[test]
fn quic_datagram_status_rejects_a_different_wire_path_id() {
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let path_instance_id = next_carrier_path_instance_id();
    state.install_peer_path_usage(
        UnderlayProtocol::Udp,
        0,
        path_instance_id,
        0,
        PathUsage::Available,
    );

    assert!(
        apply_client_udp_datagram_path_status(
            &state,
            0,
            path_instance_id,
            PathId(0),
            PathId(1),
            1,
            PathUsage::Backup,
        )
        .is_err()
    );
}

#[test]
fn datagram_receipt_batch_retires_all_covered_ids_with_one_deterministic_elapsed_sample() {
    let now = Instant::now();
    let records = [
        (1, 1, 200, 100, true, 1_000),
        (1, 2, 20, 200, true, 1_000),
        (1, 3, 20, 65_000, true, 1_000),
        (1, 4, 1, 100, false, 1_000), // ambiguous newer copy cannot win timing
        (2, 1, 5, 100, true, 1_000),  // independent live flow
        (3, 1, 300, 100, true, 100),  // unrelated expiry is not native loss
    ];
    for reverse_records in [false, true] {
        for reverse_ranges in [false, true] {
            let mut evidence = SentDatagramEvidence::new(MuxLimits::default());
            let mut inputs = records.to_vec();
            if reverse_records {
                inputs.reverse();
            }
            for (flow, id, age_ms, bytes, sample_rtt, ttl_ms) in inputs {
                evidence.insert(
                    (DatagramFlowId(flow), DatagramId(id)),
                    SentDatagram {
                        sent_at: now - Duration::from_millis(age_ms),
                        bytes,
                        ttl: Duration::from_millis(ttl_ms),
                        sample_rtt,
                    },
                );
            }
            let mut ranges = vec![
                OffsetRange { start: 1, end: 3 },
                OffsetRange { start: 2, end: 5 }, // overlapping coverage is still once
            ];
            if reverse_ranges {
                ranges.reverse();
            }
            let mut previous = Some(Duration::from_millis(40));
            let observation = retire_datagram_feedback_observation(
                &mut evidence,
                &mut previous,
                DatagramFlowId(1),
                &ranges,
                now,
            )
            .expect("unambiguous positive receipt");
            assert_eq!(observation.rtt, Duration::from_millis(20));
            assert_eq!(observation.jitter, Duration::from_millis(20));
            assert_eq!(previous, Some(Duration::from_millis(20)));
            assert_eq!(observation.loss_rate, None);
            assert!(observation.rate_sample.is_none());
            assert_eq!(observation.rate_sample_expires_at, None);
            assert_eq!(
                evidence.keys().copied().collect::<Vec<_>>(),
                vec![(DatagramFlowId(2), DatagramId(1))],
                "all covered identities retire, including ambiguous copies; unrelated live work remains"
            );
            assert_eq!(evidence.bytes, 100);
            assert!(
                retire_datagram_feedback_observation(
                    &mut evidence,
                    &mut previous,
                    DatagramFlowId(1),
                    &ranges,
                    now + Duration::from_millis(1),
                )
                .is_none()
            );
            assert_eq!(
                previous,
                Some(Duration::from_millis(20)),
                "duplicate ACK has no new timing"
            );
        }
    }
}

#[test]
fn ambiguous_or_expired_datagram_receipt_retires_evidence_without_inventing_a_sample() {
    let now = Instant::now();
    let mut evidence = SentDatagramEvidence::new(MuxLimits::default());
    for (id, sample_rtt, ttl) in [
        (1, false, Duration::from_secs(1)),
        (2, true, Duration::from_millis(10)),
    ] {
        evidence.insert(
            (DatagramFlowId(1), DatagramId(id)),
            SentDatagram {
                sent_at: now - Duration::from_millis(10),
                bytes: 7,
                ttl,
                sample_rtt,
            },
        );
    }
    let mut previous = Some(Duration::from_millis(40));
    assert!(
        retire_datagram_feedback_observation(
            &mut evidence,
            &mut previous,
            DatagramFlowId(1),
            &[OffsetRange { start: 1, end: 3 }],
            now,
        )
        .is_none()
    );
    assert_eq!(evidence.keys().count(), 0);
    assert_eq!(evidence.bytes, 0);
    assert_eq!(previous, Some(Duration::from_millis(40)));
    // The session still returns DatagramSessionEvent::Feedback irrespective of
    // this optional sample; association logical retirement is not gated on RTT.
}

#[test]
fn empty_datagram_positive_receipt_keeps_submillisecond_elapsed_and_current_instance_liveness() {
    let now = Instant::now();
    let mut evidence = SentDatagramEvidence::new(MuxLimits::default());
    evidence.insert(
        (DatagramFlowId(1), DatagramId(1)),
        SentDatagram {
            sent_at: now - Duration::from_micros(25),
            bytes: 0,
            ttl: Duration::from_secs(1),
            sample_rtt: true,
        },
    );
    let observation = retire_datagram_feedback_observation(
        &mut evidence,
        &mut None,
        DatagramFlowId(1),
        &[OffsetRange { start: 1, end: 2 }],
        now,
    )
    .unwrap();
    assert_eq!(observation.rtt, Duration::from_micros(25));
    assert_eq!(observation.loss_rate, None);
    assert!(observation.rate_sample.is_none());
    let original = next_carrier_path_instance_id();
    let replacement = next_carrier_path_instance_id();
    let mut health = ClientPathHealthRecord::default();
    health.install_peer_usage(original, 0, PathUsage::Available);
    health.install_peer_usage(replacement, 0, PathUsage::Available);
    assert!(!health.mark_udp_datagram_feedback_for_instance(original, observation));
    assert_eq!(health.measured_srtt_ms, None);
    assert!(health.mark_udp_datagram_feedback_for_instance(replacement, observation));
    assert_eq!(health.measured_srtt_ms, Some(0.025));
    assert!(health.measured_jitter_ms.is_some());
    assert_eq!(health.measured_rate_bps, None);
    assert_eq!(health.measured_loss_rate, None);
}
