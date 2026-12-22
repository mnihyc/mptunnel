//! Exact lookup and work-bound tests through the production scored-query API.
use super::*;

#[test]
fn recovery_dominated_deadline_keeps_all_clocks_and_refuses_earlier_work() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let owner = path(underlay, 0, 6955);
        let mut ledger = RequestFlightLedger::default();
        for start in [16, 0, 32] {
            ledger.record_original_frame_instance(owner, &data_frame(start, 16));
        }
        ledger.release_normalized_acked_ranges(&[OffsetRange { start: 4, end: 12 }]);
        let range = OffsetRange { start: 12, end: 48 };
        let at = Instant::now();
        let snapshot = Some(recovery_timing_snapshot(owner, 2_000.0));
        let mut ordinary = ledger.clone();
        let established = [
            OffsetRange { start: 12, end: 16 },
            OffsetRange { start: 16, end: 32 },
            OffsetRange { start: 32, end: 48 },
        ]
        .into_iter()
        .map(|query| {
            let timing = ordinary
                .observe_original_recovery_timing_for_range(query, |_| snapshot)
                .unwrap();
            timing
                .loss_at
                .map_or(timing.fallback_at, |loss| loss.min(timing.fallback_at))
        })
        .min()
        .unwrap();
        assert!(established > at);
        let view = ledger.recovery_ownership_view(48);
        let mut index = ledger
            .recovery_clock_index(range, owner, snapshot, &view)
            .unwrap();
        let before = request_flight_state(&ledger.flights);
        let revision = ledger.clock_revision;
        for (boundaries, now, deadline) in [
            (vec![16, 48], at, established),
            (vec![16, 32, 48], at, established + Duration::from_nanos(1)),
            (vec![16, 32, 48], established, established),
        ] {
            assert!(
                ledger
                    .observe_dominated_recovery_clock_index(&mut index, &boundaries, now, deadline,)
                    .is_none()
            );
            assert_eq!(before, request_flight_state(&ledger.flights));
            assert_eq!(revision, ledger.clock_revision);
        }
        let mut partly_due = ledger.clone();
        partly_due
            .observe_original_recovery_timing_for_range(OffsetRange { start: 16, end: 32 }, |_| {
                Some(recovery_timing_snapshot(owner, 1.0))
            });
        let view = partly_due.recovery_ownership_view(48);
        let mut partial_index = partly_due
            .recovery_clock_index(range, owner, snapshot, &view)
            .unwrap();
        let partial_before = request_flight_state(&partly_due.flights);
        let partial_revision = partly_due.clock_revision;
        assert!(
            partly_due
                .observe_dominated_recovery_clock_index(
                    &mut partial_index,
                    &[16, 32, 48],
                    at + Duration::from_secs(1),
                    established,
                )
                .is_none(),
            "a future prefix cannot hide an earlier/due middle assignment"
        );
        assert_eq!(partial_before, request_flight_state(&partly_due.flights));
        assert_eq!(partial_revision, partly_due.clock_revision);
        assert_eq!(
            ledger.observe_dominated_recovery_clock_index(
                &mut index,
                &[16, 32, 48],
                at,
                established,
            ),
            Some(())
        );
        assert_eq!(
            request_flight_state(&ledger.flights),
            request_flight_state(&ordinary.flights)
        );
        assert_eq!(ledger.clock_revision, ordinary.clock_revision);
        assert!(ledger.flights[&0][0].original_recovery_timing.is_some());
    }
}

#[test]
fn recovery_future_fallback_summary_keeps_clocks_and_refuses_due_or_missing_boundaries() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let owner = path(underlay, 0, 6954);
        let mut ledger = RequestFlightLedger::default();
        for start in [16, 0, 32] {
            ledger.record_original_frame_instance(owner, &data_frame(start, 16));
        }
        ledger.release_normalized_acked_ranges(&[OffsetRange { start: 4, end: 12 }]);
        let range = OffsetRange { start: 12, end: 48 };
        let at = Instant::now();
        let view = ledger.recovery_ownership_view(48);
        let snapshot = Some(recovery_timing_snapshot(owner, 2_000.0));
        let mut partly_due = ledger.clone();
        partly_due
            .observe_original_recovery_timing_for_range(OffsetRange { start: 16, end: 32 }, |_| {
                Some(recovery_timing_snapshot(owner, 1.0))
            });
        let partial_view = partly_due.recovery_ownership_view(48);
        let mut partial_index = partly_due
            .recovery_clock_index(range, owner, snapshot, &partial_view)
            .unwrap();
        let partial_before = request_flight_state(&partly_due.flights);
        let partial_revision = partly_due.clock_revision;
        assert!(
            partly_due
                .observe_future_fallback_recovery_clock_index(
                    &mut partial_index,
                    &[16, 32, 48],
                    at + Duration::from_secs(1),
                )
                .is_none(),
            "future prefix must not hide a due middle assignment"
        );
        assert_eq!(partial_before, request_flight_state(&partly_due.flights));
        assert_eq!(partial_revision, partly_due.clock_revision);
        let mut index = ledger
            .recovery_clock_index(range, owner, snapshot, &view)
            .unwrap();
        let before = request_flight_state(&ledger.flights);
        let revision = ledger.clock_revision;
        for (boundaries, observed_at) in [
            (vec![16, 48], at),
            (vec![16, 32, 48], at + Duration::from_secs(60)),
        ] {
            assert!(
                ledger
                    .observe_future_fallback_recovery_clock_index(
                        &mut index,
                        &boundaries,
                        observed_at
                    )
                    .is_none()
            );
            assert_eq!(before, request_flight_state(&ledger.flights));
            assert_eq!(
                revision, ledger.clock_revision,
                "refusal cannot observe later clocks"
            );
        }
        let mut ordinary = ledger.clone();
        let expected = [
            OffsetRange { start: 12, end: 16 },
            OffsetRange { start: 16, end: 32 },
            OffsetRange { start: 32, end: 48 },
        ]
        .into_iter()
        .map(|range| {
            ordinary
                .observe_original_recovery_timing_for_range(range, |_| snapshot)
                .unwrap()
                .fallback_at
        })
        .min();
        assert_eq!(
            ledger.observe_future_fallback_recovery_clock_index(&mut index, &[16, 32, 48], at),
            expected
        );
        assert_eq!(
            request_flight_state(&ledger.flights),
            request_flight_state(&ordinary.flights)
        );
        assert_eq!(ledger.clock_revision, ordinary.clock_revision);
        assert!(
            ledger.flights[&0][0].original_recovery_timing.is_some(),
            "sibling outside the region"
        );
    }
}

#[test]
fn recovery_occupied_summary_matches_scanned_obligations_and_all_clock_effects() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let owner = path(underlay, 0, 6951);
        for snapshot in [None, Some(recovery_timing_snapshot(owner, 80.0))] {
            for quantum in [1, 7, 16, 64] {
                for elapsed in [0, 20, 200, 2_000] {
                    let mut ledger = RequestFlightLedger::default();
                    for (start, len) in [(16, 16), (0, 8), (8, 8)] {
                        ledger.record_original_frame_instance(owner, &data_frame(start, len));
                    }
                    ledger.observe_original_recovery_timing_for_range(
                        OffsetRange { start: 0, end: 8 },
                        |_| Some(recovery_timing_snapshot(owner, 1.0)),
                    );
                    let mut ordinary = ledger.clone();
                    let range = OffsetRange { start: 0, end: 32 };
                    let boundaries = [0, 3, 8, 16, 23, 32];
                    let at = Instant::now() + Duration::from_millis(elapsed);
                    let view = ledger.recovery_ownership_view(32);
                    let mut index = ledger
                        .recovery_clock_index(range, owner, snapshot, &view)
                        .unwrap();
                    let actual = ledger
                        .observe_occupied_recovery_clock_index(&mut index, &boundaries, at)
                        .unwrap();
                    let mut expected = (false, None::<Instant>);
                    let mut cursor = 0;
                    while cursor < 32 {
                        let boundary = *boundaries.iter().find(|end| **end > cursor).unwrap();
                        let mut end = 32.min(cursor + quantum);
                        loop {
                            let timing = ordinary
                                .observe_original_recovery_timing_for_range(
                                    OffsetRange { start: cursor, end },
                                    |_| snapshot,
                                )
                                .unwrap();
                            if timing.fallback_at <= at {
                                expected.0 = true;
                            } else {
                                expected.1 =
                                    Some(expected.1.map_or(timing.fallback_at, |old| {
                                        old.min(timing.fallback_at)
                                    }));
                            }
                            if timing.fallback_at > at && boundary < end {
                                end = boundary;
                                continue;
                            }
                            break;
                        }
                        cursor = boundary;
                    }
                    assert_eq!(actual, expected, "{underlay:?}/{quantum}/{elapsed}");
                    assert_eq!(
                        request_flight_state(&ledger.flights),
                        request_flight_state(&ordinary.flights)
                    );
                    assert_eq!(ledger.clock_revision, ordinary.clock_revision);
                }
            }
        }
    }
}

#[test]
fn recovery_occupied_summary_refuses_missing_boundary_without_effects() {
    let owner = path(UnderlayProtocol::Udp, 0, 6952);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(0, 8));
    ledger.record_original_frame_instance(owner, &data_frame(8, 8));
    let view = ledger.recovery_ownership_view(16);
    let mut index = ledger
        .recovery_clock_index(OffsetRange { start: 0, end: 16 }, owner, None, &view)
        .unwrap();
    let before = request_flight_state(&ledger.flights);
    assert!(
        ledger
            .observe_occupied_recovery_clock_index(&mut index, &[16], Instant::now())
            .is_none()
    );
    assert_eq!(before, request_flight_state(&ledger.flights));
    assert!(
        ledger
            .observe_occupied_recovery_clock_index(&mut index, &[8, 16], Instant::now())
            .is_some()
    );
    assert!(
        ledger
            .flights
            .values()
            .flatten()
            .all(|flight| flight.original_recovery_timing.is_some())
    );
}

#[test]
fn recovery_occupied_summary_observes_siblings_outside_its_region() {
    let owner = path(UnderlayProtocol::Tcp, 0, 6953);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(0, 16));
    ledger.record_original_frame_instance(owner, &data_frame(16, 16));
    ledger.record_original_frame_instance(owner, &data_frame(32, 16));
    ledger.release_normalized_acked_ranges(&[OffsetRange { start: 4, end: 12 }]);
    let mut ordinary = ledger.clone();
    let view = ledger.recovery_ownership_view(48);
    let mut index = ledger
        .recovery_clock_index(OffsetRange { start: 12, end: 32 }, owner, None, &view)
        .unwrap();
    ledger
        .observe_occupied_recovery_clock_index(&mut index, &[16, 32], Instant::now())
        .unwrap();
    ordinary
        .observe_original_recovery_timing_for_range(OffsetRange { start: 12, end: 16 }, |_| None)
        .unwrap();
    ordinary
        .observe_original_recovery_timing_for_range(OffsetRange { start: 16, end: 32 }, |_| None)
        .unwrap();
    assert_eq!(
        request_flight_state(&ledger.flights),
        request_flight_state(&ordinary.flights)
    );
    assert_eq!(
        ledger.flights[&0][0].original_recovery_timing,
        ledger.flights[&12][0].original_recovery_timing
    );
    assert!(
        ledger.flights[&32][0].original_recovery_timing.is_none(),
        "later unvisited region"
    );
}

#[test]
fn recovery_clock_index_matches_live_queries_and_retained_nonmonotone_clocks() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let owner = path(underlay, 0, 6901);
        for snapshot in [None, Some(recovery_timing_snapshot(owner, 100.0))] {
            let mut indexed = RequestFlightLedger::default();
            for start in [32, 0, 48, 16] {
                indexed.record_original_frame_instance(owner, &data_frame(start, 16));
            }
            // Different retained intervals and nonmonotone assignment times:
            // selecting the final offset's timestamp is not a range maximum.
            for (range, rtt) in [
                (OffsetRange { start: 0, end: 16 }, 1_000.0),
                (OffsetRange { start: 16, end: 32 }, 1.0),
            ] {
                indexed.observe_original_recovery_timing_for_range(range, |_| {
                    Some(recovery_timing_snapshot(owner, rtt))
                });
            }
            let mut ordinary = indexed.clone();
            let view = indexed.recovery_ownership_view(64);
            let before = request_flight_state(&indexed.flights);
            let mut cache = indexed
                .recovery_clock_index(OffsetRange { start: 0, end: 64 }, owner, snapshot, &view)
                .unwrap();
            assert_eq!(
                before,
                request_flight_state(&indexed.flights),
                "construction is pure"
            );
            // Wide then short, clipped, overlapping and backwards queries.
            for range in [
                OffsetRange { start: 6, end: 26 },
                OffsetRange { start: 4, end: 12 },
                OffsetRange { start: 28, end: 50 },
                OffsetRange { start: 18, end: 22 },
                OffsetRange { start: 0, end: 64 },
            ] {
                let actual = indexed.observe_recovery_clock_index(range, &mut cache);
                let expected =
                    ordinary.observe_original_recovery_timing_for_range(range, |_| snapshot);
                assert_eq!(actual, expected, "{underlay:?} {range:?}");
                assert_eq!(
                    request_flight_state(&indexed.flights),
                    request_flight_state(&ordinary.flights)
                );
                assert_eq!(indexed.clock_revision, ordinary.clock_revision);
            }
            // A fresh worse RTT cannot postpone the clocks just established.
            let later = Some(recovery_timing_snapshot(owner, 2_000.0));
            let mut cache = indexed
                .recovery_clock_index(OffsetRange { start: 0, end: 64 }, owner, later, &view)
                .unwrap();
            for start in 0..64 {
                for end in start + 1..=64 {
                    let range = OffsetRange { start, end };
                    assert_eq!(
                        indexed.observe_recovery_clock_index(range, &mut cache),
                        ordinary.observe_original_recovery_timing_for_range(range, |_| later)
                    );
                }
            }
            assert_eq!(
                request_flight_state(&indexed.flights),
                request_flight_state(&ordinary.flights)
            );
        }
    }
}

#[test]
fn recovery_clock_index_only_observes_queried_assignments_and_their_siblings() {
    let owner = path(UnderlayProtocol::Udp, 0, 6902);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(0, 16));
    ledger.record_original_frame_instance(owner, &data_frame(16, 16));
    ledger.release_normalized_acked_ranges(&[OffsetRange { start: 4, end: 12 }]);
    let view = ledger.recovery_ownership_view(32);
    let mut cache = ledger
        .recovery_clock_index(OffsetRange { start: 12, end: 32 }, owner, None, &view)
        .unwrap();
    assert!(
        ledger
            .flights
            .values()
            .flatten()
            .all(|f| f.original_recovery_timing.is_none())
    );
    let timing = ledger
        .observe_recovery_clock_index(OffsetRange { start: 13, end: 14 }, &mut cache)
        .unwrap();
    assert_eq!(
        ledger.flights[&0][0].original_recovery_timing,
        Some(timing),
        "sibling outside index"
    );
    assert_eq!(
        ledger.flights[&12][0].original_recovery_timing,
        Some(timing)
    );
    assert!(
        ledger.flights[&16][0].original_recovery_timing.is_none(),
        "unvisited later Original"
    );
    assert!(
        ledger
            .observe_recovery_clock_index(OffsetRange { start: 0, end: 4 }, &mut cache)
            .is_none()
    );
}

#[test]
fn recovery_clock_index_refuses_changed_identity_geometry_or_clock() {
    let owner = path(UnderlayProtocol::Udp, 0, 6903);
    let copy = path(UnderlayProtocol::Tcp, 1, 6904);
    let range = OffsetRange { start: 0, end: 32 };
    for mutation in ["move", "append", "ack", "clock", "drain"] {
        let mut ledger = RequestFlightLedger::default();
        ledger.record_original_frame_instance(owner, &data_frame(0, 16));
        ledger.record_original_frame_instance(owner, &data_frame(16, 16));
        let view = ledger.recovery_ownership_view(32);
        let mut cache = ledger
            .recovery_clock_index(
                range,
                owner,
                Some(recovery_timing_snapshot(owner, 100.0)),
                &view,
            )
            .unwrap();
        match mutation {
            "move" => {
                let mut moved = ledger.clone();
                assert!(
                    moved
                        .observe_recovery_clock_index(range, &mut cache)
                        .is_none()
                );
                assert!(
                    moved
                        .observe_occupied_recovery_clock_index(
                            &mut cache,
                            &[0, 16, 32],
                            Instant::now()
                        )
                        .is_none()
                );
                continue;
            }
            "append" => {
                ledger.record_reinjection_frame_instance(copy, &data_frame(0, 32));
            }
            "ack" => {
                ledger.release_normalized_acked_ranges(&[OffsetRange { start: 4, end: 8 }]);
            }
            "clock" => {
                ledger.observe_original_recovery_timing_for_range(range, |_| {
                    Some(recovery_timing_snapshot(owner, 1.0))
                });
            }
            "drain" => {
                ledger.drain_all();
            }
            _ => unreachable!(),
        }
        let before = request_flight_state(&ledger.flights);
        assert!(
            ledger
                .observe_recovery_clock_index(range, &mut cache)
                .is_none(),
            "{mutation}"
        );
        assert!(
            ledger
                .observe_occupied_recovery_clock_index(&mut cache, &[0, 16, 32], Instant::now())
                .is_none()
        );
        assert_eq!(
            before,
            request_flight_state(&ledger.flights),
            "invalid index has no effects"
        );
    }
}

#[test]
fn recovery_clock_index_refuses_holes_overlaps_and_other_exact_owners() {
    let owner = path(UnderlayProtocol::Udp, 0, 6905);
    let other = path(UnderlayProtocol::Udp, 0, 6906);
    let range = OffsetRange { start: 0, end: 32 };
    for case in ["hole", "overlap", "detached", "narrow"] {
        let mut ledger = RequestFlightLedger::default();
        ledger.record_original_frame_instance(owner, &data_frame(0, 32));
        match case {
            "hole" => {
                ledger.release_normalized_acked_ranges(&[OffsetRange { start: 4, end: 8 }]);
            }
            "overlap" => {
                ledger.record_original_frame_instance(owner, &data_frame(8, 16));
            }
            "detached" => {
                ledger.record_original_frame_instance(other, &data_frame(8, 16));
            }
            "narrow" => {}
            _ => unreachable!(),
        }
        let view = ledger.recovery_ownership_view(if case == "narrow" { 16 } else { 32 });
        assert!(
            ledger
                .recovery_clock_index(range, owner, None, &view)
                .is_none(),
            "{case}"
        );
        assert!(
            ledger
                .flights
                .values()
                .flatten()
                .all(|f| f.original_recovery_timing.is_none())
        );
    }
}

fn duplicate_ledger(source: &RequestFlightLedger) -> RequestFlightLedger {
    RequestFlightLedger {
        flights: source.flights.clone(),
        overlap: source.overlap.clone(),
        geometry_revision: source.geometry_revision,
        clock_revision: source.clock_revision,
        original_data_in_flight_bytes: source.original_data_in_flight_bytes,
        original_data_in_flight_bytes_by_instance: source
            .original_data_in_flight_bytes_by_instance
            .clone(),
        reinjected_data_in_flight_bytes_by_instance: source
            .reinjected_data_in_flight_bytes_by_instance
            .clone(),
    }
}

#[test]
fn occupied_assignment_fact_matches_canonical_clipped_owner_history() {
    let a = path(UnderlayProtocol::Tcp, 0, 6601);
    let b = path(UnderlayProtocol::Udp, 1, 6602);
    let copy = path(UnderlayProtocol::Tcp, 2, 6603);
    let old_a = path(UnderlayProtocol::Tcp, 0, 6604);
    let instances = [a, b, copy, old_a];
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(a, &data_frame(0, 8));
    ledger.record_original_frame_instance(a, &data_frame(8, 8));
    ledger.record_original_frame_instance(a, &data_frame(4, 12));
    ledger.record_original_frame_instance(b, &data_frame(16, 8));
    ledger.record_original_frame_instance(old_a, &data_frame(0, 32));
    ledger.record_reinjection_frame_instance(copy, &data_frame(0, 32));
    ledger.record_reinjection_frame_instance(b, &data_frame(5, 14));
    // Deliberately nonmonotone assignment times: maximum is not simply the
    // last intersecting start bucket. Copies must not contribute their time.
    let now = Instant::now();
    for (i, flight) in ledger.flights.values_mut().flatten().enumerate() {
        flight.sent_at = now - Duration::from_millis((i % 3) as u64 * 10);
    }
    for phase in 0..2 {
        if phase == 1 {
            ledger.release_normalized_acked_ranges(&[
                OffsetRange { start: 3, end: 5 },
                OffsetRange { start: 20, end: 22 },
            ]);
        }
        let view = ledger.recovery_ownership_view(32);
        for mask in 1..16 {
            let attached = instances
                .iter()
                .enumerate()
                .filter_map(|(i, p)| (mask & (1 << i) != 0).then_some(*p))
                .collect::<Vec<_>>();
            for start in 0..32 {
                for end in start + 1..=32 {
                    let range = OffsetRange { start, end };
                    let Some(uniform) = view.uniform_frontier(range, &attached) else {
                        continue;
                    };
                    if uniform.owners.len() != 1 {
                        continue;
                    }
                    let exact = ledger
                        .live_owner_uniform_frontier(uniform.range, &attached)
                        .unwrap();
                    assert_eq!(exact.range, uniform.range);
                    assert_eq!(exact.owners, uniform.owners);
                    assert_eq!(
                        ledger.latest_original_assignment_in_view(
                            uniform.range,
                            uniform.owners[0],
                            &view,
                        ),
                        exact.owner_assignments.iter().map(|(_, at)| *at).max(),
                        "phase={phase} range={range:?} attached={attached:?}",
                    );
                }
            }
        }
    }
}

#[test]
fn occupied_assignment_fact_refuses_invalid_proof_and_reads_live_records() {
    let owner = path(UnderlayProtocol::Tcp, 0, 6701);
    let copy = path(UnderlayProtocol::Udp, 1, 6702);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(0, 16));
    let range = OffsetRange { start: 4, end: 12 };
    let view = ledger.recovery_ownership_view(16);
    let original = ledger.latest_original_assignment_in_view(range, owner, &view);
    assert!(original.is_some());
    // Recovery-clock tightening does not invalidate geometry or cache timing.
    ledger.observe_original_recovery_timing_for_range(range, |p| {
        Some(recovery_timing_snapshot(p, 20.0))
    });
    assert_eq!(
        ledger.latest_original_assignment_in_view(range, owner, &view),
        original
    );
    assert!(
        ledger
            .latest_original_assignment_in_view(range, copy, &view)
            .is_none()
    );
    assert!(
        ledger
            .latest_original_assignment_in_view(OffsetRange { start: 8, end: 17 }, owner, &view)
            .is_none()
    );
    let moved = duplicate_ledger(&ledger);
    assert!(
        moved
            .latest_original_assignment_in_view(range, owner, &view)
            .is_none()
    );
    ledger.record_reinjection_frame_instance(copy, &data_frame(0, 16));
    assert!(
        ledger
            .latest_original_assignment_in_view(range, owner, &view)
            .is_none()
    );
    let current = ledger.recovery_ownership_view(16);
    assert_eq!(
        ledger.latest_original_assignment_in_view(range, owner, &current),
        original
    );
    ledger.release_normalized_acked_ranges(&[range]);
    assert!(
        ledger
            .latest_original_assignment_in_view(range, owner, &current)
            .is_none()
    );
}

#[test]
fn occupied_region_proof_requires_global_original_owner_and_current_geometry() {
    let owner = path(UnderlayProtocol::Tcp, 0, 6801);
    let copy = path(UnderlayProtocol::Udp, 1, 6802);
    let old = path(UnderlayProtocol::Tcp, 0, 6803);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(0, 16));
    ledger.record_original_frame_instance(owner, &data_frame(16, 16));
    ledger.record_reinjection_frame_instance(copy, &data_frame(0, 32));
    let range = OffsetRange { start: 0, end: 32 };
    let view = ledger.recovery_ownership_view(32);
    assert!(ledger.original_owner_covers_in_view(range, owner, &view));
    assert!(!ledger.original_owner_covers_in_view(range, copy, &view));
    ledger.observe_original_recovery_timing_in_view(range, &view, |p| {
        Some(recovery_timing_snapshot(p, 20.0))
    });
    assert!(ledger.original_owner_covers_in_view(range, owner, &view));
    assert!(!duplicate_ledger(&ledger).original_owner_covers_in_view(range, owner, &view));
    let narrow = ledger.recovery_ownership_view(16);
    assert!(!ledger.original_owner_covers_in_view(range, owner, &narrow));
    ledger.record_original_frame_instance(old, &data_frame(0, 16));
    assert!(!ledger.original_owner_covers_in_view(range, owner, &view));
    let view = ledger.recovery_ownership_view(32);
    assert_eq!(
        view.uniform_frontier(range, &[owner, copy]).unwrap().owners,
        [owner]
    );
    assert!(
        !ledger.original_owner_covers_in_view(range, owner, &view),
        "detached exact owner still counts"
    );
    assert!(ledger.original_owner_covers_in_view(OffsetRange { start: 16, end: 32 }, owner, &view));
    ledger.release_normalized_acked_ranges(&[OffsetRange { start: 20, end: 24 }]);
    let view = ledger.recovery_ownership_view(32);
    assert!(
        !ledger.original_owner_covers_in_view(OffsetRange { start: 16, end: 32 }, owner, &view),
        "positive ACK hole is not complete coverage"
    );
}

#[test]
fn recovery_index_reads_live_timing_and_updates_exact_assignment_siblings() {
    let a = path(UnderlayProtocol::Tcp, 0, 6201);
    let b = path(UnderlayProtocol::Udp, 1, 6202);
    let copy = path(UnderlayProtocol::Tcp, 2, 6203);
    let mut fast = RequestFlightLedger::default();
    fast.record_original_frame_instance(a, &data_frame(0, 16));
    fast.record_original_frame_instance(b, &data_frame(16, 16));
    fast.record_reinjection_frame_instance(copy, &data_frame(2, 28));
    fast.release_normalized_acked_ranges(&[
        OffsetRange { start: 4, end: 7 },
        OffsetRange { start: 21, end: 24 },
    ]);
    let mut slow = duplicate_ledger(&fast);
    let view = fast.recovery_ownership_view(32);
    // A single immutable geometry view survives repeated timing tightening.
    // A sibling outside the exact queried range must still inherit the minima.
    for rtt in [300.0, 50.0, 500.0, 20.0] {
        for range in [
            OffsetRange { start: 0, end: 4 },
            OffsetRange { start: 7, end: 12 },
            OffsetRange { start: 12, end: 16 },
            OffsetRange { start: 16, end: 21 },
            OffsetRange { start: 24, end: 32 },
            OffsetRange { start: 3, end: 8 },
            OffsetRange { start: 12, end: 19 },
        ] {
            let expected = slow.observe_original_recovery_timing_for_range(range, |owner| {
                Some(recovery_timing_snapshot(owner, rtt))
            });
            let actual = fast.observe_original_recovery_timing_in_view(range, &view, |owner| {
                Some(recovery_timing_snapshot(owner, rtt))
            });
            assert_eq!(actual, expected, "range={range:?} rtt={rtt}");
            assert_eq!(
                format!("{:?}", fast.flights),
                format!("{:?}", slow.flights),
                "all live records including nonqueried siblings and copy deadlines"
            );
        }
    }
}

#[test]
fn recovery_index_frame_facts_keep_whole_frame_and_adjacent_coverage_distinct() {
    let a = path(UnderlayProtocol::Tcp, 0, 6301);
    let b = path(UnderlayProtocol::Udp, 1, 6302);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(a, &data_frame(0, 8));
    ledger.record_original_frame_instance(a, &data_frame(8, 8));
    ledger.record_original_frame_instance(b, &data_frame(4, 8));
    ledger.record_reinjection_frame_instance(b, &data_frame(0, 20));
    for phase in 0..2 {
        if phase == 1 {
            ledger.release_normalized_acked_ranges(&[OffsetRange { start: 5, end: 7 }]);
        }
        let view = ledger.recovery_ownership_view(24);
        for start in 0..24 {
            for end in start + 1..=24 {
                let frame = data_frame(start, (end - start) as usize);
                let expected = (
                    ledger.unique_original_flight_for_frame(&frame),
                    ledger.original_transmission_underlay_for_frame(&frame),
                );
                assert_eq!(
                    ledger.original_frame_facts_with_view(&frame, Some(&view)),
                    expected,
                    "phase={phase} [{start},{end})"
                );
                assert_eq!(
                    ledger.original_frame_facts_with_view(&frame, None),
                    expected
                );
            }
        }
    }
}

#[test]
fn recovery_index_stale_geometry_and_moved_ledger_fall_back_without_false_absence() {
    let owner = path(UnderlayProtocol::Tcp, 0, 6401);
    let other = path(UnderlayProtocol::Udp, 1, 6402);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(0, 16));
    let view = ledger.recovery_ownership_view(16);
    ledger.record_reinjection_frame_instance(other, &data_frame(4, 10));
    for range in [
        OffsetRange { start: 3, end: 10 },
        OffsetRange { start: 6, end: 12 },
    ] {
        let a = ledger
            .live_owner_uniform_frontier(range, &[owner, other])
            .unwrap();
        let b = ledger
            .live_owner_uniform_frontier_in_view(range, &[owner, other], &view)
            .unwrap();
        assert_eq!(
            (a.range, a.owners, a.avoid, a.owner_assignments),
            (b.range, b.owners, b.avoid, b.owner_assignments)
        );
    }
    ledger.release_normalized_acked_ranges(&[OffsetRange { start: 6, end: 9 }]);
    assert!(
        ledger
            .live_owner_uniform_frontier_in_view(
                OffsetRange { start: 6, end: 9 },
                &[owner, other],
                &view
            )
            .is_none()
    );
    let moved = duplicate_ledger(&ledger);
    let frame = data_frame(9, 5);
    assert_eq!(
        moved.original_frame_facts_with_view(&frame, Some(&view)),
        moved.original_frame_facts_with_view(&frame, None)
    );
    ledger.drain_all();
    assert!(
        ledger
            .live_owner_uniform_frontier_in_view(
                OffsetRange { start: 0, end: 16 },
                &[owner, other],
                &view
            )
            .is_none()
    );
}

#[test]
fn recovery_index_preserves_degenerate_saturated_frame_facts() {
    let owner = path(UnderlayProtocol::Tcp, 0, 6501);
    let mut ledger = RequestFlightLedger::default();
    ledger.record_original_frame_instance(owner, &data_frame(u64::MAX - 8, 8));
    let view = ledger.recovery_ownership_view(u64::MAX);
    // Runtime assignment rejects overflow, but a storage optimization need
    // not change this existing helper's saturated-input behavior either.
    for frame in [
        data_frame(u64::MAX, 1),
        data_frame(u64::MAX - 1, 1),
        data_frame(u64::MAX - 4, 8),
    ] {
        assert_eq!(
            ledger.original_frame_facts_with_view(&frame, Some(&view)),
            ledger.original_frame_facts_with_view(&frame, None)
        );
    }
}

#[test]
fn held_gap_custody_uses_the_same_range_view() {
    // All originals can be held through one recovery walk. Re-read every
    // individual position, retaining the canonical ledger as the oracle.
    const N: usize = 1024;
    let owner = path(UnderlayProtocol::Tcp, 0, 6002);
    let mut ledger = RequestFlightLedger::default();
    for i in 0..N as u64 {
        ledger.record_original_frame_instance_with_custody(
            owner,
            &data_frame(4 * i, 4),
            true,
            None,
            Some(crate::model::timing::OrderedCarrierCustodyMark {
                instance: owner.path_instance_id,
                fifo_end: 4 * (i + 1),
            }),
        );
    }
    let extent = 4 * N as u64;
    let ranges = (0..N as u64)
        .map(|i| OffsetRange {
            start: 4 * i,
            end: 4 * i + 4,
        })
        .collect::<Vec<_>>();
    RequestFlightLedger::take_recovery_lookup_work_for_test();
    let expected = ranges
        .iter()
        .map(|&range| ledger.original_custody_for_range(range, None).unwrap())
        .collect::<Vec<_>>();
    let scan = RequestFlightLedger::take_recovery_lookup_work_for_test();
    assert_eq!(scan, N * (N + 1) / 2);
    let view = ledger.recovery_ownership_view(extent);
    for (&range, expected) in ranges.iter().zip(expected) {
        assert_eq!(
            ledger.original_custody_for_range(range, Some(&view)),
            Some(expected)
        );
    }
    let indexed = RequestFlightLedger::take_recovery_lookup_work_for_test();
    eprintln!("held custody {N} adjacent queries, {scan} canonical and {indexed} indexed visits");
    // A branch pair per tree level plus the exact bucket and index construction.
    assert!(indexed <= N * (2 * N.ilog2() as usize + 4));
    let gone = ranges[N / 2];
    ledger.release_normalized_acked_ranges(&[gone]);
    assert!(
        ledger
            .original_custody_for_range(gone, Some(&view))
            .is_none()
    );
    let suffix = ranges[N - 1];
    assert_eq!(
        ledger.original_custody_for_range(suffix, Some(&view)),
        ledger.original_custody_for_range(suffix, None)
    );
}

#[test]
fn recovery_index_does_not_rescan_unrelated_prefix_per_boundary() {
    const N: usize = 2048;
    let owner = path(UnderlayProtocol::Udp, 0, 6001);
    let mut ledger = RequestFlightLedger::default();
    for i in 0..N {
        ledger.record_original_frame_instance(owner, &data_frame((i * 4) as u64, 4));
    }
    RequestFlightLedger::take_recovery_lookup_work_for_test();
    let view = ledger.recovery_ownership_view((N * 4) as u64);
    for i in 0..N {
        let range = OffsetRange {
            start: (i * 4) as u64,
            end: ((i + 1) * 4) as u64,
        };
        let actual = ledger
            .live_owner_uniform_frontier_in_view(range, &[owner], &view)
            .unwrap();
        assert_eq!(actual.range, range);
        assert_eq!(actual.owners, vec![owner]);
    }
    let visits = RequestFlightLedger::take_recovery_lookup_work_for_test();
    eprintln!("recovery_index_work buckets={N} queries={N} visits={visits}");
    // For this adjacent geometry: linear index construction, a depth-11 tree
    // lookup plus one exact bucket per query. 32*N leaves room for both branch
    // tests; it is a computational fixture bound, not a runtime service cap.
    assert!(
        visits <= 32 * N,
        "unrelated-prefix work: {visits} > {}",
        32 * N
    );
}

#[test]
fn recovery_index_preserves_exact_order_assignment_clocks_and_crossing_copies() {
    let a = path(UnderlayProtocol::Tcp, 0, 6101);
    let b = path(UnderlayProtocol::Udp, 1, 6102);
    let c = path(UnderlayProtocol::Tcp, 2, 6103);
    let replacement = path(UnderlayProtocol::Tcp, 0, 6104);
    let instances = [a, b, c, replacement];
    let mut ledger = RequestFlightLedger::default();
    // Copies may start much earlier than the queried bucket and cross holes.
    ledger.record_reinjection_frame_instance(c, &data_frame(0, 31));
    ledger.record_original_frame_instance(a, &data_frame(0, 8));
    ledger.record_original_frame_instance(a, &data_frame(8, 8));
    ledger.record_original_frame_instance(b, &data_frame(16, 8));
    ledger.record_original_frame_instance(replacement, &data_frame(26, 6));
    ledger.record_reinjection_frame_instance(a, &data_frame(17, 14));
    ledger.record_reinjection_frame_instance(b, &data_frame(6, 13));
    for phase in 0..3 {
        if phase == 1 {
            ledger.release_normalized_acked_ranges(&[
                OffsetRange { start: 3, end: 5 },
                OffsetRange { start: 20, end: 23 },
            ]);
        }
        if phase == 2 {
            ledger.record_reinjection_frame_instance(replacement, &data_frame(1, 29));
        }
        let view = ledger.recovery_ownership_view(32);
        for mask in 0..16usize {
            let live = instances
                .iter()
                .enumerate()
                .filter_map(|(i, p)| (mask & (1 << i) != 0).then_some(*p))
                .collect::<Vec<_>>();
            for start in 0..=32 {
                for end in start..=32 {
                    let range = OffsetRange { start, end };
                    let expected = ledger.live_owner_uniform_frontier(range, &live);
                    let actual = ledger.live_owner_uniform_frontier_in_view(range, &live, &view);
                    let exact =
                        |v: crate::model::work::ReliableLiveOwnerFrontier<RelayPathInstance>| {
                            (v.range, v.owners, v.avoid, v.owner_assignments)
                        };
                    assert_eq!(
                        actual.map(exact),
                        expected.map(exact),
                        "phase={phase} range={range:?} mask={mask}"
                    );
                }
            }
        }
    }
}
