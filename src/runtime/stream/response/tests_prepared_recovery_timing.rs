use super::super::test_support::{binding_for_underlay, stream_data_frame_at};
use super::*;

#[test]
fn prepared_recovery_clock_survives_sparse_ack_and_later_rtt_growth() {
    let (binding, owner, _receivers) = binding_for_underlay(UnderlayProtocol::Tcp);
    binding.record_original_flight(owner, &stream_data_frame_at(0, 4096));
    binding.age_original_flights_for_test(Duration::from_secs(10));
    let snapshot = binding.sender_path_targets(TrafficClass::Throughput, 1)[0]
        .observation
        .snapshot;
    let (first, boundary) = binding
        .observe_prepared_recovery_timing(
            OffsetRange {
                start: 0,
                end: 4096,
            },
            |_| Some(snapshot),
        )
        .unwrap();
    assert_eq!(boundary, 4096);
    binding.release_normalized_acked_ranges(&[OffsetRange {
        start: 1024,
        end: 2048,
    }]);
    let mut slower = snapshot;
    slower.set_rtt_for_test(5_000.0);
    slower.set_rttvar_for_test(1_000.0);
    let (fragment, boundary) = binding
        .observe_prepared_recovery_timing(
            OffsetRange {
                start: 2048,
                end: 4096,
            },
            |_| Some(slower),
        )
        .unwrap();
    assert_eq!(
        fragment, first,
        "a surviving fragment keeps its accepted assignment clock"
    );
    assert_eq!(boundary, 4096);
    binding.record_original_flight(owner, &stream_data_frame_at(4096, 4096));
    let (with_young_suffix, boundary) = binding
        .observe_prepared_recovery_timing(
            OffsetRange {
                start: 2048,
                end: 8192,
            },
            |_| Some(slower),
        )
        .unwrap();
    assert_eq!(
        boundary, 4096,
        "a due prefix can be reconsidered at the real assignment boundary"
    );
    assert!(with_young_suffix.assignment_at > first.assignment_at);
    assert!(with_young_suffix.fallback_at > first.fallback_at);
    assert_eq!(
        binding.observe_prepared_recovery_timing(
            OffsetRange {
                start: 0,
                end: 4096
            },
            |_| Some(snapshot)
        ),
        None,
        "the sparse ACK hole is not retained Original authority"
    );
}

#[test]
fn completion_copy_opportunity_survives_expiry_detach_and_sparse_ack() {
    let (binding, owner, _receivers) = binding_for_underlay(UnderlayProtocol::Tcp);
    let (commands, _copy_receivers) =
        crate::runtime::path::commands::reliable_path_command_channels(8);
    let alternate = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: crate::protocol::PathId(8),
    };
    binding.attach(
        alternate.underlay,
        alternate.path_id,
        commands.clone(),
        TrafficClass::Latency,
    );
    binding.record_original_flight(owner, &stream_data_frame_at(0, 4096));
    binding.record_reinjected_flight(alternate, &stream_data_frame_at(1024, 1024));
    let range = OffsetRange {
        start: 0,
        end: 4096,
    };
    assert_eq!(
        binding.uncopied_completion_prefix(range),
        Some(OffsetRange {
            start: 0,
            end: 1024
        })
    );
    // Expiry restores normal recovery only. Detach does not erase wire debt.
    binding
        .flights
        .lock()
        .unwrap()
        .expire_reinjection_suppression_for_test();
    binding.detach(alternate, &commands);
    assert!(
        binding
            .prepared_recovery_coverage(Instant::now())
            .0
            .is_empty()
    );
    assert_eq!(
        binding.uncopied_completion_prefix(OffsetRange {
            start: 1024,
            end: 4096
        }),
        None
    );
    binding.release_normalized_acked_ranges(&[OffsetRange {
        start: 1280,
        end: 1536,
    }]);
    for range in [
        OffsetRange {
            start: 1024,
            end: 1280,
        },
        OffsetRange {
            start: 1536,
            end: 2048,
        },
    ] {
        assert_eq!(binding.uncopied_completion_prefix(range), None);
    }
    assert_eq!(
        binding.uncopied_completion_prefix(OffsetRange {
            start: 2048,
            end: 4096
        }),
        Some(OffsetRange {
            start: 2048,
            end: 4096
        })
    );
}

#[test]
fn queued_native_prefix_uses_the_mature_extents_clock_separately_from_the_head_wake() {
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};

    let (binding, owner, mut receivers) = binding_for_underlay(UnderlayProtocol::Udp);
    let (commitment, native) = native_fixture();
    receivers
        .bind_native_commitment(commitment.clone())
        .unwrap();
    let first = stream_data_frame_at(0, 4096);
    let second = stream_data_frame_at(4096, 4096);
    let lane = TrafficClass::Throughput;
    let snapshot = binding.sender_path_targets(lane, 4096)[0]
        .observation
        .snapshot;
    let period = crate::model::timing::reliable_data_retransmission_interval(
        Some(UnderlayProtocol::Udp),
        Some(snapshot),
    );
    binding.record_original_flight(owner, &first);
    binding.age_original_flights_for_test(period * 2);
    binding.record_original_flight(owner, &second);
    for (pos, frame) in [(4160, &first), (8320, &second)] {
        native.publish(Ok(SendStreamProgress {
            accepted_end: pos,
            first_unpacketized: pos,
        }));
        commitment.record_written(std::slice::from_ref(frame));
    }
    binding.mark_original_custody_for_test(OrderedCarrierCustodyMark {
        instance: binding.output_path_instance_for_test(owner).unwrap(),
        fifo_end: 8192,
    });
    let range = OffsetRange {
        start: 0,
        end: 8192,
    };
    let (combined, _, _) = binding
        .observe_prepared_recovery_clock(range, |_| Some(snapshot))
        .unwrap();
    let now = combined.fallback_at + period / 4;
    let candidate = binding
        .observe_live_owner_retained_frontier(range, lane, now)
        .unwrap();
    let quoted = candidate.mature_frontier.unwrap().range;
    assert_eq!(quoted, range);
    assert!(candidate.owner_fallback_deadline < combined.assignment_at);
    let (clock, _, _) = binding
        .observe_prepared_recovery_clock(quoted, |_| Some(snapshot))
        .unwrap();
    let advance = clock.fallback_at - period / 8;
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            accepted_end: 8320,
            acked_end: 512,
            acked_at: Some(advance),
            prefix_acked_at: Some(advance),
            lost_at: Some(advance),
        },
        min_rtt: period / 4,
    });
    let queue = QueuedRepair::new(lane, 4096, now).with_credit(1);
    let expected = advance + (clock.fallback_at - clock.assignment_at);
    assert!(expected > now);
    assert_eq!(
        binding.queued_repair_hold_until(range, queue),
        Some(expected)
    );
    assert_eq!(
        binding.queued_repair_hold_until(
            OffsetRange {
                start: 0,
                end: 4096
            },
            queue
        ),
        None
    );
    assert_eq!(
        binding.queued_repair_hold_until(
            OffsetRange {
                start: 4096,
                end: 8192
            },
            queue
        ),
        Some(expected)
    );
}
