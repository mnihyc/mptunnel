//! Exact peer-prefix custody, supply and sampling lifecycle.

use super::*;
use crate::model::timing::OrderedCarrierCustody;
use crate::protocol::StreamId;
use bytes::Bytes;

fn write_window(service: &mut TcpPeerService, at: Instant) -> Vec<Frame> {
    let mut markers = Vec::new();
    while service.allows_handoff() {
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(0),
                offset: 0,
                payload: Bytes::from(vec![1; service.quantum as usize]),
            },
            at,
        );
        if let Some(marker) = service.take_marker(PathId(1), at) {
            markers.push(marker);
        }
    }
    markers
}

#[test]
fn copies_remain_charged_until_exact_ordered_receipt() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut service, now);
    assert!(!service.allows_handoff());
    let Frame::PathProofData {
        path_id,
        proof_id,
        payload,
    } = markers.last().unwrap()
    else {
        panic!()
    };
    // Every frame above used the same DSN. Physical service counts copies.
    assert_eq!(service.sent, service.startup_floor);
    assert!(
        service
            .acknowledge(
                PathId(2),
                *proof_id,
                payload.len() as u32,
                now + Duration::from_millis(60)
            )
            .is_none()
    );
    assert!(
        service
            .acknowledge(
                *path_id,
                *proof_id,
                payload.len() as u32 + 1,
                now + Duration::from_millis(60)
            )
            .is_none()
    );
    assert_eq!(service.delivered, 0);
    assert!(
        service
            .acknowledge(
                *path_id,
                *proof_id,
                payload.len() as u32,
                now + Duration::from_millis(60)
            )
            .is_some()
    );
    assert_eq!(service.delivered, service.sent);
    assert!(service.allows_handoff());
    assert!(service.markers.is_empty());
    assert!(
        service
            .acknowledge(
                *path_id,
                *proof_id,
                payload.len() as u32,
                now + Duration::from_millis(61)
            )
            .is_none()
    );
}

#[test]
fn silence_cannot_mint_commitment_or_inherit_a_predecessor_receipt() {
    let mut old = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut old, now);
    let Frame::PathProofData {
        path_id,
        proof_id,
        payload,
    } = &markers[0]
    else {
        panic!()
    };
    let mut successor = TcpPeerService::new(MuxLimits::default());
    assert!(
        successor
            .acknowledge(
                *path_id,
                *proof_id,
                payload.len() as u32,
                now + Duration::from_secs(3600)
            )
            .is_none()
    );
    assert_eq!(old.delivered, 0);
    assert!(!old.allows_handoff());
    assert!(old.snapshot().is_none());
    assert_eq!(successor.sent, 0);
}

fn confirm(service: &mut TcpPeerService, marker: &Frame, at: Instant) {
    let Frame::PathProofData {
        path_id,
        proof_id,
        payload,
    } = marker
    else {
        panic!()
    };
    assert!(
        service
            .acknowledge(*path_id, *proof_id, payload.len() as u32, at)
            .is_some()
    );
}

/// Custody projects only sustained backlog; model that horizon directly.
fn sustain(service: &mut TcpPeerService) {
    service.busy_round_start = 0;
    service.round_count = service.round_count.max(SUSTAINED_BUSY_ROUNDS);
}

fn write_quantum(service: &mut TcpPeerService, at: Instant) -> Frame {
    service.record_original_source_backlog(true);
    service.record_written(
        &Frame::StreamData {
            stream_id: StreamId(0),
            offset: service.sent,
            payload: Bytes::from(vec![1; service.quantum as usize]),
        },
        at,
    );
    service.take_marker(PathId(1), at).unwrap()
}

#[test]
fn unusable_receipt_time_releases_a_full_prefix_without_fabricating_service() {
    for backwards in [Duration::ZERO, Duration::from_millis(1)] {
        let mut service = TcpPeerService::new(MuxLimits::default());
        let now = Instant::now();
        let markers = write_window(&mut service, now);
        assert!(!service.allows_handoff());
        confirm(&mut service, markers.last().unwrap(), now - backwards);
        assert_eq!(service.sent, service.delivered);
        assert!(service.markers.is_empty());
        assert!(service.allows_handoff());
        assert_eq!(service.window, service.startup_floor);
        assert_eq!(service.rate_bps, 0.0);
        assert!(service.min_rtt.is_none());
        assert!(service.rounds.is_empty());
        assert!(service.snapshot().is_none());
        let Frame::PathProofData {
            path_id,
            proof_id,
            payload,
        } = markers.last().unwrap()
        else {
            panic!()
        };
        assert!(
            service
                .acknowledge(*path_id, *proof_id, payload.len() as u32, now)
                .is_none()
        );
        let next = write_quantum(&mut service, now + Duration::from_secs(1));
        confirm(&mut service, &next, now + Duration::from_millis(1060));
        assert_eq!(service.min_rtt, Some(Duration::from_millis(60)));
        assert!(service.rate_bps > 0.0);
    }
}

#[test]
fn unusable_probe_time_ends_refresh_without_stranding_custody_or_promoting_rtt() {
    for sampling in [false, true] {
        let mut service = TcpPeerService::new(MuxLimits::default());
        let now = Instant::now();
        let markers = write_window(&mut service, now);
        confirm(&mut service, &markers[0], now + Duration::from_millis(60));
        let later = now + MIN_RTT_REFRESH_INTERVAL + Duration::from_secs(1);
        confirm(&mut service, &markers[1], later);
        assert!(matches!(
            service.rtt_refresh,
            Some(RttRefresh::Draining { .. })
        ));
        let (receipt, invalid_at, confirmed_end) = if sampling {
            confirm(
                &mut service,
                markers.last().unwrap(),
                later + Duration::from_millis(1),
            );
            let at = later + Duration::from_millis(2);
            let probe = write_quantum(&mut service, at);
            let confirmed_end = service.sent;
            assert!(!write_window(&mut service, at + Duration::from_millis(1)).is_empty());
            (probe, at, confirmed_end)
        } else {
            (markers.last().unwrap().clone(), now, service.sent)
        };
        let before = (
            service.min_rtt,
            service.rate_bps,
            service.window,
            service.round_count,
        );
        let attempted_at = service.rtt_refresh_attempted_at.unwrap();
        assert!(!service.allows_handoff());
        confirm(&mut service, &receipt, invalid_at);
        assert_eq!(service.delivered, confirmed_end);
        assert_eq!(service.sent > service.delivered, sampling);
        assert!(service.rtt_refresh.is_none());
        assert!(service.rtt_refresh_attempted_at.unwrap() >= attempted_at);
        assert!(service.allows_handoff());
        assert_eq!(
            (
                service.min_rtt,
                service.rate_bps,
                service.window,
                service.round_count
            ),
            before
        );
        assert_eq!(service.aggregation_bytes, 0);
    }
}

#[test]
fn higher_delay_requires_owned_drain_and_a_clean_sample_not_expiry() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut service, now);
    confirm(&mut service, &markers[0], now + Duration::from_millis(60));
    let baseline = service.min_rtt;
    let capacity = service.rate_bps;

    // This receipt spent a long time behind owned work. Age cannot promote it
    // to propagation and enlarge the same queue that produced the observation.
    let later = now + MIN_RTT_REFRESH_INTERVAL + Duration::from_secs(1);
    confirm(&mut service, &markers[1], later);
    assert_eq!(service.min_rtt, baseline);
    assert!(matches!(
        service.rtt_refresh,
        Some(RttRefresh::Draining { .. })
    ));
    assert!(!service.allows_handoff());
    assert!(service.delivered < service.sent);

    confirm(
        &mut service,
        markers.last().unwrap(),
        later + Duration::from_millis(1),
    );
    assert_eq!(service.sent, service.delivered);
    assert!(service.allows_handoff());
    let probe = write_quantum(&mut service, later + Duration::from_millis(2));
    assert!(service.markers.back().unwrap().unloaded);
    assert!(service.markers.back().unwrap().app_limited);
    assert!(
        service.allows_handoff(),
        "following transactions cannot precede the clean probe marker"
    );
    confirm(&mut service, &probe, later + Duration::from_millis(222));
    assert_eq!(service.min_rtt, Some(Duration::from_millis(220)));
    assert_eq!(
        service.rate_bps, capacity,
        "a deliberate probe is not a capacity decrease"
    );
    assert!(service.rtt_refresh.is_none());
    assert!(service.allows_handoff());

    // A route becoming faster is learned immediately, without another expiry.
    let fast = write_quantum(&mut service, later + Duration::from_millis(223));
    confirm(&mut service, &fast, later + Duration::from_millis(283));
    assert_eq!(service.min_rtt, baseline);
}

#[test]
fn idle_restart_can_refresh_delay_without_forcing_another_drain() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let first = write_quantum(&mut service, now);
    confirm(&mut service, &first, now + Duration::from_millis(60));
    let later = now + MIN_RTT_REFRESH_INTERVAL + Duration::from_secs(1);
    let restart = write_quantum(&mut service, later);
    confirm(&mut service, &restart, later + Duration::from_millis(220));
    assert_eq!(service.min_rtt, Some(Duration::from_millis(220)));
    assert!(service.rtt_refresh.is_none());
    assert!(service.allows_handoff());
}

#[test]
fn probe_marker_keeps_clean_provenance_with_later_payload_still_owned() {
    for correlations in [1, 2, 256] {
        let mut service = TcpPeerService::new(MuxLimits::default());
        let now = Instant::now();
        let old = write_window(&mut service, now);
        confirm(&mut service, &old[0], now + Duration::from_millis(60));
        let later = now + MIN_RTT_REFRESH_INTERVAL + Duration::from_secs(1);
        confirm(&mut service, &old[1], later);
        confirm(
            &mut service,
            old.last().unwrap(),
            later + Duration::from_millis(1),
        );
        assert!(matches!(
            service.rtt_refresh,
            Some(RttRefresh::Sampling { .. })
        ));
        service.limits.max_ack_ranges = correlations;
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(0),
                offset: 0,
                payload: Bytes::from(vec![1; service.quantum as usize]),
            },
            later + Duration::from_millis(2),
        );
        assert!(
            !service.allows_handoff(),
            "no second quantum before its marker"
        );
        let probe = service
            .take_marker(PathId(1), later + Duration::from_millis(2))
            .unwrap();
        let probe_end = service.sent;
        assert!(service.markers.front().unwrap().unloaded);
        assert_eq!(service.allows_handoff(), correlations > 1);
        let following = write_window(&mut service, later + Duration::from_millis(3));
        assert_eq!(following.is_empty(), correlations == 1);
        assert!(service.markers.len() <= correlations);
        assert!(
            service.owns_marker(&probe),
            "tail replacement preserves the first correlation"
        );
        let pending = service.sent - probe_end;
        confirm(&mut service, &probe, later + Duration::from_millis(222));
        assert_eq!(service.min_rtt, Some(Duration::from_millis(220)));
        assert_eq!(service.sent - service.delivered, pending);
        assert_eq!(pending > 0, correlations > 1);
        assert!(service.rtt_refresh.is_none());
        if let Some(tail) = following.last() {
            confirm(&mut service, tail, later + Duration::from_millis(603));
            assert_eq!(
                service.min_rtt,
                Some(Duration::from_millis(220)),
                "later loaded receipt cannot raise the baseline"
            );
            assert_eq!(service.sent, service.delivered);
        }
    }
}

#[test]
fn recovery_during_drain_ends_the_attempt_without_refunding_or_promoting_queue() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut service, now);
    confirm(&mut service, &markers[0], now + Duration::from_millis(60));
    let later = now + MIN_RTT_REFRESH_INTERVAL + Duration::from_secs(1);
    confirm(&mut service, &markers[1], later);
    let captured_end = service.sent;
    assert!(!service.allows_handoff());
    // Separate recovery authority remains executable while Originals drain.
    let recovery = write_quantum(&mut service, later + Duration::from_millis(1));
    confirm(
        &mut service,
        markers.last().unwrap(),
        later + Duration::from_millis(2),
    );
    assert!(service.rtt_refresh.is_none());
    assert_eq!(service.delivered, captured_end);
    assert_eq!(service.sent - service.delivered, service.quantum);
    assert_eq!(service.min_rtt, Some(Duration::from_millis(60)));
    assert!(
        service.allows_handoff(),
        "continued repair cannot perpetually drain Originals"
    );
    confirm(&mut service, &recovery, later + Duration::from_millis(221));
    assert!(
        service.rtt_refresh.is_none(),
        "a failed attempt must not immediately retry"
    );
    assert_eq!(service.min_rtt, Some(Duration::from_millis(60)));
    assert_eq!(service.sent, service.delivered);
}

#[test]
fn evicted_clean_probe_ends_on_later_prefix_without_claiming_its_provenance() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut service, now);
    confirm(&mut service, &markers[0], now + Duration::from_millis(60));
    let later = now + MIN_RTT_REFRESH_INTERVAL + Duration::from_secs(1);
    confirm(&mut service, &markers[1], later);
    confirm(
        &mut service,
        markers.last().unwrap(),
        later + Duration::from_millis(1),
    );
    service.limits.max_ack_ranges = 1;
    let clean = write_quantum(&mut service, later + Duration::from_millis(2));
    let replacement = write_quantum(&mut service, later + Duration::from_millis(3));
    assert!(!service.owns_marker(&clean));
    assert!(!service.markers.back().unwrap().unloaded);
    confirm(
        &mut service,
        &replacement,
        later + Duration::from_millis(223),
    );
    assert!(service.rtt_refresh.is_none());
    assert_eq!(service.min_rtt, Some(Duration::from_millis(60)));
    assert_eq!(service.delivered, service.sent);
    assert!(service.allows_handoff());
}

#[test]
fn delayed_receipt_burst_adds_bounded_supply_and_old_peaks_age_by_flight() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut service, now);
    for (index, marker) in markers.iter().enumerate() {
        confirm(
            &mut service,
            marker,
            now + Duration::from_millis(100 + index as u64),
        );
    }
    let peak_window = service.window;
    let peak_rate = service.rate_bps;
    let gain = service.pipe_gain();
    let pipe = (peak_rate * service.min_rtt.unwrap().as_secs_f64() / 8.0 * gain).ceil() as u64;
    assert!(
        peak_window > pipe,
        "ordered receipt bursts require supply beyond propagation BDP"
    );
    assert!(peak_window <= service.ceiling);
    assert_eq!(service.sent, service.delivered);

    for index in 1..=SERVICE_HISTORY_ROUNDS + 1 {
        let sent_at = now + Duration::from_secs(index as u64 * 2);
        service.record_original_source_backlog(true);
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(0),
                offset: 0,
                payload: Bytes::from(vec![1; service.quantum as usize]),
            },
            sent_at,
        );
        let marker = service.take_marker(PathId(1), sent_at).unwrap();
        let state = service.markers.back().unwrap();
        assert_eq!(
            state.first_sent_at, sent_at,
            "idle duration is not sending time"
        );
        assert_eq!(
            state.delivered_at, sent_at,
            "idle duration is not receipt service time"
        );
        confirm(&mut service, &marker, sent_at + Duration::from_millis(100));
        assert!(service.rounds.len() <= SERVICE_HISTORY_ROUNDS);
    }
    assert!(
        service.rate_bps < peak_rate,
        "recent lower service eventually replaces the peak"
    );
    assert!(
        service.window < peak_window,
        "aggregation allowance is not a lifetime high-water mark"
    );
}

#[test]
fn discarded_correlations_cannot_turn_spaced_receipts_into_an_arrival_burst() {
    let now = Instant::now();
    let mut observations = Vec::new();
    for capacity in [2, 64] {
        let mut service = TcpPeerService::new(MuxLimits {
            max_ack_ranges: capacity,
            ..MuxLimits::default()
        });
        let markers = write_window(&mut service, now);
        let sent = service.sent;
        for (index, marker) in markers.iter().enumerate() {
            let Frame::PathProofData {
                path_id,
                proof_id,
                payload,
            } = marker
            else {
                panic!()
            };
            let correlated = service.owns_marker(marker);
            assert_eq!(
                service
                    .acknowledge(
                        *path_id,
                        *proof_id,
                        payload.len() as u32,
                        now + Duration::from_millis(60 + index as u64 * 140),
                    )
                    .is_some(),
                correlated,
            );
        }
        assert_eq!(
            service.delivered, sent,
            "sparse correlation still confirms every byte"
        );
        assert_eq!(
            service.sent, sent,
            "lost metadata neither retransmits nor refunds a write"
        );
        assert!(service.markers.is_empty());
        let extra = service.rounds.iter().map(|r| r.extra_acked).max().unwrap();
        assert!(
            extra <= service.quantum,
            "only the current transaction arrived in this observation"
        );
        observations.push((service.rate_bps, service.window, extra));
    }
    assert_eq!(
        observations[0], observations[1],
        "lost timing cannot fabricate additional supply"
    );
}

#[test]
fn final_prefix_remains_confirmable_after_marker_saturation_and_small_tail() {
    for limit in [1, 2] {
        let mut service = TcpPeerService::new(MuxLimits {
            max_ack_ranges: limit,
            ..MuxLimits::default()
        });
        let now = Instant::now();
        let mut last = None;
        // Already accepted recovery can exceed Original supply. Correlation
        // pressure must not leave its final physical prefix unmarked.
        for _ in 0..20 {
            service.record_written(
                &Frame::StreamData {
                    stream_id: StreamId(0),
                    offset: 0,
                    payload: Bytes::from(vec![1; service.quantum as usize]),
                },
                now,
            );
            last = service.take_marker(PathId(1), now);
            assert!(last.is_some());
            assert!(service.markers.len() <= limit);
        }
        assert!(!service.allows_handoff());
        confirm(
            &mut service,
            &last.unwrap(),
            now + Duration::from_millis(60),
        );
        assert_eq!(service.sent, service.delivered);
        assert!(service.allows_handoff());
        let later = now + Duration::from_secs(10);
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: 0,
                payload: Bytes::from_static(b"x"),
            },
            later,
        );
        let tail = service
            .take_marker(PathId(1), later)
            .expect("one-byte final payload has a receipt");
        confirm(&mut service, &tail, later + Duration::from_millis(60));
        assert_eq!(service.sent, service.delivered);
        assert!(service.markers.is_empty());
    }
}

#[test]
fn small_idle_exchanges_do_not_erase_capacity_but_backlogged_lower_service_does() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let markers = write_window(&mut service, now);
    confirm(
        &mut service,
        markers.last().unwrap(),
        now + Duration::from_millis(60),
    );
    let peak = service.rate_bps;
    for index in 1..=SERVICE_HISTORY_ROUNDS + 1 {
        let at = now + Duration::from_secs(index as u64);
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: index as u64,
                payload: Bytes::from_static(b"x"),
            },
            at,
        );
        let marker = service.take_marker(PathId(1), at).unwrap();
        assert!(service.markers.back().unwrap().app_limited);
        confirm(&mut service, &marker, at + Duration::from_millis(60));
        assert_eq!(service.rate_bps, peak);
        assert!(service.rate_rounds.len() <= SERVICE_HISTORY_ROUNDS);
    }
    let at = now + Duration::from_secs(20);
    service.record_original_source_backlog(true);
    service.record_written(
        &Frame::StreamData {
            stream_id: StreamId(2),
            offset: 0,
            payload: Bytes::from(vec![1; service.quantum as usize]),
        },
        at,
    );
    let marker = service.take_marker(PathId(1), at).unwrap();
    assert!(!service.markers.back().unwrap().app_limited);
    confirm(&mut service, &marker, at + Duration::from_millis(100));
    assert!(
        service.rate_bps < peak,
        "fresh constrained supply replaces the stale peak"
    );
}

#[test]
fn carrier_supply_does_not_borrow_one_streams_receive_window() {
    let limits = MuxLimits {
        max_stream_window_bytes: 32 * 1024,
        ..MuxLimits::default()
    };
    let mut service = TcpPeerService::new(limits);
    let now = Instant::now();
    for stream_id in [StreamId(1), StreamId(2)] {
        assert!(
            service.allows_handoff(),
            "independent stream can use remaining carrier supply"
        );
        service.record_written(
            &Frame::StreamData {
                stream_id,
                offset: 0,
                payload: Bytes::from(vec![1; limits.max_stream_window_bytes as usize]),
            },
            now,
        );
        assert!(service.take_marker(PathId(1), now).is_some());
    }
    assert_eq!(service.sent, 2 * limits.max_stream_window_bytes);
    assert_eq!(
        service.delivered, 0,
        "neither stream refunded physical work"
    );
    assert_eq!(
        crate::model::capacity::reliable_bulk_product_windows(limits)
            .per_output_product_limit_bytes,
        limits.max_stream_window_bytes,
        "logical stream admission remains independently bounded",
    );
}

#[test]
fn custody_vouches_for_queued_bytes_and_lapses_only_on_silence() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    let first = write_quantum(&mut service, start);
    assert_eq!(service.custody().confirmed_marker_at, None);
    let claimed_at = start + Duration::from_millis(1);
    let fifo_end = service.sent + service.quantum;
    let second = write_quantum(&mut service, claimed_at + Duration::from_micros(10));
    let interval = Duration::from_millis(300);
    assert_eq!(
        service
            .custody()
            .project(claimed_at, fifo_end, interval, claimed_at),
        None,
        "before a timed receipt legacy timing remains in force",
    );
    let receipt_at = start + Duration::from_millis(60);
    confirm(&mut service, &first, receipt_at);
    assert_eq!(
        service
            .custody()
            .project(claimed_at, fifo_end, interval, receipt_at),
        None,
        "a burst after idleness keeps the speculative race"
    );
    sustain(&mut service);
    let custody = service.custody();
    assert_eq!(custody.confirmed_marker_at, Some(start));
    assert_eq!(custody.progress_at, Some(receipt_at));
    assert!(custody.pace_bps > 0.0 && custody.pace_bps <= service.rate_bps);
    let now = start + Duration::from_millis(70);
    let Some(OrderedCarrierCustody::Progressing {
        base,
        progress_at,
        grace,
        lapses_at,
    }) = custody.project(claimed_at, fifo_end, interval, now)
    else {
        panic!("a progressing FIFO vouches for its queued Original");
    };
    assert_eq!(progress_at, receipt_at);
    assert_eq!(grace, custody.min_rtt.unwrap());
    assert_eq!(lapses_at, receipt_at + interval);
    let drain = Duration::from_secs_f64(service.quantum as f64 * 8.0 / custody.pace_bps);
    let floor = (claimed_at + grace).saturating_duration_since(now);
    assert_eq!(base, drain.max(floor));
    assert_eq!(
        custody.project(claimed_at, fifo_end, interval, receipt_at + interval),
        Some(OrderedCarrierCustody::Stalled),
        "silence for the recovery interval revokes custody",
    );
    confirm(&mut service, &second, start + Duration::from_millis(80));
    assert_eq!(
        service.custody().project(
            claimed_at,
            fifo_end,
            interval,
            start + Duration::from_millis(81)
        ),
        Some(OrderedCarrierCustody::Delivered),
        "a marker taken after the claim proves the peer read the Original",
    );
}

#[test]
fn custody_abstains_while_the_socket_repairs_native_loss() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    let first = write_quantum(&mut service, start);
    let claimed_at = start + Duration::from_millis(1);
    let fifo_end = service.sent + service.quantum;
    write_quantum(&mut service, claimed_at + Duration::from_micros(10));
    confirm(&mut service, &first, start + Duration::from_millis(60));
    sustain(&mut service);
    let interval = Duration::from_millis(300);
    let now = start + Duration::from_millis(70);
    assert!(matches!(
        service
            .custody()
            .project(claimed_at, fifo_end, interval, now),
        Some(OrderedCarrierCustody::Progressing { .. })
    ));
    service.record_native_repair(start + Duration::from_millis(65));
    assert_eq!(
        service
            .custody()
            .project(claimed_at, fifo_end, interval, now),
        None,
        "receipts cannot project bytes queued behind a loss repair"
    );
    assert!(matches!(
        service.custody().project(
            claimed_at,
            fifo_end,
            interval,
            start + Duration::from_millis(65) + interval
        ),
        Some(OrderedCarrierCustody::Stalled)
    ));
    service.record_native_repair(start + Duration::from_millis(355));
    assert_eq!(
        service.custody().project(
            claimed_at,
            fifo_end,
            interval,
            start + Duration::from_millis(361)
        ),
        Some(OrderedCarrierCustody::Stalled),
        "a stall during repair still restores the epochs promptly"
    );
}

#[test]
fn custody_needs_fresh_service_after_an_idle_restart() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    let first = write_quantum(&mut service, start);
    confirm(&mut service, &first, start + Duration::from_millis(60));
    assert!(service.custody().pace_bps > 0.0);
    // A brief catch-up keeps the measured pace.
    write_quantum(&mut service, start + Duration::from_millis(61));
    assert!(service.custody().pace_bps > 0.0);
    let mut idle = TcpPeerService::new(MuxLimits::default());
    let marker = write_quantum(&mut idle, start);
    confirm(&mut idle, &marker, start + Duration::from_millis(60));
    let restart = start + Duration::from_secs(2);
    let claimed_at = restart + Duration::from_micros(1);
    let fifo_end = idle.sent + idle.quantum;
    write_quantum(&mut idle, claimed_at + Duration::from_micros(1));
    assert_eq!(idle.custody().pace_bps, 0.0);
    assert_eq!(
        idle.custody().project(
            claimed_at,
            fifo_end,
            Duration::from_millis(300),
            restart + Duration::from_millis(5)
        ),
        None,
        "a restarted window is not served at the previous burst's pace"
    );
}

#[test]
fn snapshot_marks_small_idle_handshake_app_limited_until_backlogged_receipt() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    // Small demand-limited exchange (e.g. SOCKS/HTTP header before bulk starts)
    // sets an initial low rate_bps but MUST report app_limited = true so ECF
    // never starves a fast TCP carrier behind an impaired peer.
    service.record_written(
        &Frame::StreamData {
            stream_id: StreamId(1),
            offset: 0,
            payload: Bytes::from(vec![0u8; 64]),
        },
        start,
    );
    let marker = service.take_marker(PathId(0), start).expect("marker");
    confirm(&mut service, &marker, start + Duration::from_millis(30));
    let idle_snap = service.snapshot().expect("snapshot after handshake");
    assert!(
        idle_snap.app_limited,
        "demand-limited handshake sample must remain app_limited"
    );

    // Three additional app-limited Guard-1 probe rounds must NOT advance
    // `sustained` even though `round_count` crosses SUSTAINED_BUSY_ROUNDS = 4.
    let mut probe_at = start + Duration::from_millis(30);
    for i in 1..=3u64 {
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: i * 13_140,
                payload: Bytes::from(vec![0u8; 13_140]),
            },
            probe_at,
        );
        let m = service
            .take_marker(PathId(0), probe_at)
            .expect("probe marker");
        probe_at += Duration::from_millis(30);
        confirm(&mut service, &m, probe_at);
    }
    let after_probes = service
        .snapshot()
        .expect("snapshot after app-limited probes");
    assert!(after_probes.app_limited);
    assert!(!after_probes.sustained);

    // First non-app-limited bulk round clears `app_limited` and initializes
    // BBR `full_bw` baseline, yet MUST NOT promote `sustained` until
    // FULL_BW_PLATEAU_ROUNDS (3) additional non-growing rounds complete
    // (4th constant-rate round overall).
    let bulk_at = probe_at;
    service.record_original_source_backlog(true);
    let bulk_marker = write_quantum(&mut service, bulk_at);
    confirm(
        &mut service,
        &bulk_marker,
        bulk_at + Duration::from_millis(30),
    );
    let bulk_snap = service
        .snapshot()
        .expect("snapshot after first backlogged bulk");
    assert!(
        !bulk_snap.app_limited,
        "backlogged bulk receipt must clear app_limited"
    );
    assert!(
        !bulk_snap.sustained,
        "first non-app-limited round after app-limited probes must not yet report sustained capacity"
    );

    let mut t = bulk_at + Duration::from_millis(30);
    for round in 2..=4 {
        service.record_original_source_backlog(true);
        let m = write_quantum(&mut service, t);
        t += Duration::from_millis(30);
        confirm(&mut service, &m, t);
        let snap = service.snapshot().expect("snapshot");
        assert_eq!(
            snap.sustained,
            round >= 4,
            "sustained must promote on exact 4th non-app-limited round (round={round})"
        );
    }

    // An idle pause between bursts (e.g. seek or segment boundary) resets
    // burst-gain pacing but MUST preserve settled `sustained` capacity maturity
    // alongside `rate_bps` so ECF does not forget the carrier's measured rate.
    let after_idle = t + Duration::from_secs(2);
    service.record_original_source_backlog(false);
    let post_idle = write_quantum(&mut service, after_idle);
    let snap_idle = service.snapshot().expect("snapshot after idle write");
    assert!(
        snap_idle.sustained,
        "settled sustained capacity maturity must persist across idle gaps"
    );
    confirm(
        &mut service,
        &post_idle,
        after_idle + Duration::from_millis(30),
    );
    assert!(service.snapshot().unwrap().sustained);

    // Exponential slow-start doubling (13.1 -> 26.3 -> 52.6 -> 105.1 -> 210.2 KB
    // per RTT, as on 1500-MTU WAN TCP) MUST NOT trigger `sustained` prematurely
    // while bandwidth is still growing >= 25% per round; once capacity plateaus
    // across 3 consecutive non-app-limited rounds, `sustained` promotes cleanly.
    let mut ramping = TcpPeerService::new(MuxLimits::default());
    let mut rt = start;
    for bytes in [13_140usize, 26_280, 52_560, 105_120, 210_240] {
        ramping.record_original_source_backlog(true);
        ramping.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: ramping.sent,
                payload: Bytes::from(vec![0u8; bytes]),
            },
            rt,
        );
        let m = ramping.take_marker(PathId(1), rt).expect("ramp marker");
        rt += Duration::from_millis(120);
        confirm(&mut ramping, &m, rt);
        assert!(
            !ramping.snapshot().unwrap().sustained,
            "slow-start doubling ({bytes} B/RTT) must not prematurely mark carrier sustained"
        );
    }
    for plateau_round in 1..=3 {
        ramping.record_original_source_backlog(true);
        ramping.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: ramping.sent,
                payload: Bytes::from(vec![0u8; 210_240]),
            },
            rt,
        );
        let m = ramping.take_marker(PathId(1), rt).expect("plateau marker");
        rt += Duration::from_millis(120);
        confirm(&mut ramping, &m, rt);
        assert_eq!(
            ramping.snapshot().unwrap().sustained,
            plateau_round >= 3,
            "plateau must promote sustained on exact 3rd non-growing round (round={plateau_round})"
        );
    }

    // Wall-clock freshness horizon (10 s): a carrier that dipped to a low
    // sustained rate and later recovered MUST expire its stale capacity after
    // `TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON` rather than staying blackholed.
    let stale_snap = ramping.snapshot().unwrap();
    assert!(stale_snap.is_rate_fresh_at(rt + Duration::from_secs(9)));
    assert!(!stale_snap.is_rate_fresh_at(rt + TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON));
    let recovered_at = rt + TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON;
    ramping.record_original_source_backlog(true);
    ramping.record_written(
        &Frame::StreamData {
            stream_id: StreamId(1),
            offset: ramping.sent,
            payload: Bytes::from(vec![0u8; 65_536]),
        },
        recovered_at,
    );
    assert!(
        !ramping.snapshot().unwrap().is_rate_fresh_at(recovered_at),
        "snapshot must report stale past 10 s expiry so scheduler/ECF ignore stale low rate before re-probe"
    );
    let m_rec = ramping
        .take_marker(PathId(1), recovered_at)
        .expect("recovery probe");
    confirm(
        &mut ramping,
        &m_rec,
        recovered_at + Duration::from_millis(5),
    );
    let rec_snap = ramping.snapshot().expect("fresh recovered snapshot");
    assert!(rec_snap.is_rate_fresh_at(recovered_at + Duration::from_millis(5)));
    assert!(!rec_snap.sustained);
    assert!(
        rec_snap.rate_bps > 100_000_000.0,
        "recovered carrier must immediately report its new higher rate, got {}",
        rec_snap.rate_bps
    );
}

#[test]
fn multiframe_packet_timed_full_bw_never_double_counts_or_traps_pre_expiry_recovery() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    let rtt = Duration::from_millis(120);

    // 1. Multi-frame slow-start doubling across 64 KiB production chunks:
    //    Round 1: 2 x 64 KiB, Round 2: 2 x 64 KiB (flat -> plateau = 1),
    //    Round 3: 4 x 64 KiB (doubles +100% -> plateau resets 1 -> 0).
    //    Multiple markers arriving 0.1 ms apart in the same RTT must NEVER
    //    double-count rounds or trip `sustained = true` on the first chunk
    //    of a doubling flight.
    let write_chunks = |svc: &mut TcpPeerService, n: usize, at: Instant| -> Vec<Frame> {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            svc.record_original_source_backlog(true);
            let ts = at + Duration::from_micros(i as u64 * 100);
            svc.record_written(
                &Frame::StreamData {
                    stream_id: StreamId(1),
                    offset: svc.sent,
                    payload: Bytes::from(vec![0u8; 65_536]),
                },
                ts,
            );
            out.push(svc.take_marker(PathId(1), ts).expect("chunk marker"));
        }
        out
    };

    // Baseline Round 1 (2 chunks)
    let r1 = write_chunks(&mut service, 2, start);
    let mut t = start + rtt;
    for (i, m) in r1.iter().enumerate() {
        confirm(&mut service, m, t + Duration::from_micros(i as u64 * 100));
        assert!(!service.snapshot().unwrap().sustained);
    }

    // Flat Round 2 (2 chunks -> exactly 1 plateau round, NOT 2)
    t += Duration::from_millis(1);
    let r2 = write_chunks(&mut service, 2, t);
    t += rtt;
    for (i, m) in r2.iter().enumerate() {
        confirm(&mut service, m, t + Duration::from_micros(i as u64 * 100));
        assert!(
            !service.snapshot().unwrap().sustained,
            "single flat multi-frame round must not double-count into sustained"
        );
    }
    assert_eq!(service.full_bw_plateau_rounds, 1);

    // Doubling Round 3 (4 chunks -> first chunk has lower partial rate, yet
    // must NOT trip plateau=2/3; round closes once with +100% peak -> plateau=0)
    t += Duration::from_millis(1);
    let r3 = write_chunks(&mut service, 4, t);
    t += rtt;
    for (i, m) in r3.iter().enumerate() {
        confirm(&mut service, m, t + Duration::from_micros(i as u64 * 100));
        assert!(
            !service.snapshot().unwrap().sustained,
            "doubling 4-frame round must not trip sustained at chunk {i}"
        );
    }
    assert_eq!(
        service.full_bw_plateau_rounds, 0,
        "doubling round peak must reset plateau count to 0"
    );

    // Three consecutive flat ACK-clocked pipelined multi-frame rounds (4 x 64 KiB
    // in flight continuously, writing 1 chunk as each chunk confirms) promote
    // `sustained = true` on exact Round +3 while exercising the packet-timed
    // `marker.delivered >= full_bw_next_round_delivered` boundary with `sent > marker.end`.
    let mut next_flight = write_chunks(&mut service, 4, t + Duration::from_millis(1));
    for plateau_idx in 1..=3 {
        t += rtt + Duration::from_millis(1);
        let mut upcoming = Vec::new();
        for (i, m) in next_flight.iter().enumerate() {
            let ack_at = t + Duration::from_micros(i as u64 * 100);
            confirm(&mut service, m, ack_at);
            if plateau_idx < 3 {
                upcoming.extend(write_chunks(
                    &mut service,
                    1,
                    ack_at + Duration::from_micros(10),
                ));
            }
        }
        if plateau_idx < 3 {
            assert!(
                !service.snapshot().unwrap().sustained,
                "must stay unsustained before 3 completed flat rounds (idx={plateau_idx})"
            );
        }
        next_flight = upcoming;
    }
    assert!(
        service.snapshot().unwrap().sustained,
        "3 completed multi-frame flat rounds must promote sustained = true"
    );

    // 2. Pre-expiry app-limited recovery breakout (MEDIUM-3):
    //    Carrier settled at `sustained = true` (~17 Mbps); 8 s later (< 10 s
    //    freshness horizon), an app-limited probe delivers 64 KiB in 10 ms
    //    (~52 Mbps >= 1.25x plateau). Updating `rate_observed_at` MUST also
    //    clear `sustained = false` immediately instead of prolonging stale
    //    ECF suppression for another 10 s.
    let pre_expiry_at = t + Duration::from_secs(8);
    service.record_original_source_backlog(false);
    service.record_written(
        &Frame::StreamData {
            stream_id: StreamId(1),
            offset: service.sent,
            payload: Bytes::from(vec![0u8; 65_536]),
        },
        pre_expiry_at,
    );
    let m_probe = service
        .take_marker(PathId(1), pre_expiry_at)
        .expect("pre-expiry recovery probe");
    confirm(
        &mut service,
        &m_probe,
        pre_expiry_at + Duration::from_millis(10),
    );
    let breakout_snap = service.snapshot().expect("breakout snapshot");
    assert!(
        !breakout_snap.sustained,
        "pre-expiry app-limited probe exceeding 1.25x old full_bw must clear sustained immediately"
    );
    assert!(breakout_snap.rate_bps > 50_000_000.0);
}

#[test]
fn app_limited_probes_anchor_supply_burst_pipe_gain_on_first_backlogged_delivery() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    let rtt = Duration::from_millis(120);
    let mut t = start;

    // 1. Four app-limited Guard-1 probe rounds advance `sustained()` so
    //    `custody().sustained` protects the active FIFO from duplicate
    //    `head_race` copies, while the very first backlogged startup receipt
    //    re-anchors `supply_busy_round_start` so startup doubling immediately
    //    uses `PEER_BURST_PIPE_GAIN` (2.0x) instead of strangling at 1.25x.
    let write_probe = |svc: &mut TcpPeerService, bytes: usize, at: Instant| -> Frame {
        svc.record_original_source_backlog(false);
        svc.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: svc.sent,
                payload: Bytes::from(vec![0u8; bytes]),
            },
            at,
        );
        svc.take_marker(PathId(1), at).expect("probe marker")
    };
    let mut pending = write_probe(&mut service, 13_140, t);
    for _ in 0..SUSTAINED_BUSY_ROUNDS {
        // Overlap next probe before confirming previous so `sent > delivered`.
        let next = write_probe(&mut service, 13_140, t + Duration::from_millis(60));
        t += rtt;
        confirm(&mut service, &pending, t);
        pending = next;
    }
    t += Duration::from_millis(60);
    confirm(&mut service, &pending, t);
    assert!(
        service.sustained(),
        "continuous rounds still arm custody().sustained against duplicate head_race"
    );

    // 2. Backlogged startup receives `SUSTAINED_BUSY_ROUNDS` (4) `round_count`
    //    advances of `PEER_BURST_PIPE_GAIN` (2.0x) anchored at the first
    //    non-app-limited delivery, then steps down promptly on round 4 to
    //    `PEER_SUSTAINED_PIPE_GAIN` (1.25x) so steady-state and paced traffic
    //    cannot accumulate standing FIFO queues beyond 1.25x BDP.
    let write_backlogged_one = |svc: &mut TcpPeerService, bytes: usize, at: Instant| -> Frame {
        svc.record_original_source_backlog(true);
        svc.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: svc.sent,
                payload: Bytes::from(vec![0u8; bytes]),
            },
            at,
        );
        svc.take_marker(PathId(1), at).expect("backlogged marker")
    };
    for (idx, &bytes) in [131_072usize, 262_144, 524_288].iter().enumerate() {
        let send_at = t + Duration::from_millis(1);
        let marker = write_backlogged_one(&mut service, bytes, send_at);
        t = send_at + rtt;
        confirm(&mut service, &marker, t);
        assert_eq!(
            service.pipe_gain(),
            PEER_BURST_PIPE_GAIN,
            "backlogged round {} (< SUSTAINED_BUSY_ROUNDS) must retain 2.0x pipe gain",
            idx + 1
        );
    }
    let startup_window = service.window;
    let bdp = (service.rate_bps * rtt.as_secs_f64() / 8.0).ceil() as u64;
    assert!(
        startup_window >= bdp * 2,
        "2.0x startup gain must open window >= 2*BDP (window={startup_window}, bdp={bdp})"
    );

    // 3. Round 4 reaches `SUSTAINED_BUSY_ROUNDS` (even if the 4th round is
    //    app-limited/paced, matching steady-state interactive-under-load) and
    //    steps `pipe_gain` down cleanly to 1.25x (`PEER_SUSTAINED_PIPE_GAIN`).
    let send_at = t + Duration::from_millis(1);
    let paced_marker = write_probe(&mut service, 65_536, send_at);
    t = send_at + rtt;
    confirm(&mut service, &paced_marker, t);
    assert_eq!(
        service.pipe_gain(),
        PEER_SUSTAINED_PIPE_GAIN,
        "round 4 (including paced/app-limited traffic) must step down cleanly to 1.25x pipe gain"
    );
}

#[test]
fn round_minimum_delay_inflation_exits_startup_while_transient_in_round_burst_does_not() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let mut t = Instant::now();
    let min_rtt = Duration::from_millis(200);

    let write_frame = |svc: &mut TcpPeerService, bytes: usize, backlogged: bool, at: Instant| {
        svc.record_original_source_backlog(backlogged);
        svc.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: svc.sent,
                payload: Bytes::from(vec![0u8; bytes]),
            },
            at,
        );
        svc.take_marker(PathId(1), at).expect("marker")
    };

    // Round 1 (clean 200 ms RTT, backlogged): establishes full_bw_bps > 0 and min_rtt = 200 ms.
    let m1 = write_frame(&mut service, 65_536, true, t);
    t += min_rtt;
    confirm(&mut service, &m1, t);
    assert!(
        !service.snapshot().expect("snapshot").sustained,
        "first backlogged round must not exit startup"
    );

    // Round 2 (clean start + transient mid-round burst spike):
    // First marker sees clean 205 ms RTT, second marker in the SAME round sees
    // 280 ms (1.40x min_rtt) burst queueing. Because the round's MINIMUM RTT is
    // 205 ms (< 250 ms), local round-minimum delay test must NOT false-trigger.
    let send_a = t + Duration::from_millis(1);
    let m2a = write_frame(&mut service, 65_536, true, send_a);
    let m2b = write_frame(
        &mut service,
        65_536,
        true,
        send_a + Duration::from_millis(2),
    );
    confirm(&mut service, &m2a, send_a + Duration::from_millis(205));
    confirm(&mut service, &m2b, send_a + Duration::from_millis(282));
    t = send_a + Duration::from_millis(282);
    assert!(
        !service.snapshot().expect("snapshot").sustained,
        "transient in-round burst spike with clean round-min RTT must not false-exit startup"
    );

    // Round 3 (genuine bottleneck saturation): EVERY non-app-limited marker in
    // the round experiences >= 1.25x min_rtt (290..310 ms vs 200 ms min_rtt).
    // Even if delivery rate grows >= 1.25x (e.g. a sibling draining on a shared
    // 20 Mbps bottleneck), sustained must flip true immediately on round close.
    let send_b = t + Duration::from_millis(1);
    let m3a = write_frame(&mut service, 131_072, true, send_b);
    let m3b = write_frame(
        &mut service,
        131_072,
        true,
        send_b + Duration::from_millis(2),
    );
    confirm(&mut service, &m3a, send_b + Duration::from_millis(290));
    confirm(&mut service, &m3b, send_b + Duration::from_millis(312));
    t = send_b + Duration::from_millis(312);
    assert!(
        service.snapshot().expect("snapshot").sustained,
        "round whose minimum RTT stays >= min_rtt + max(min_rtt/4, 10 ms) must mark sustained"
    );

    // An app-limited high-rate sample while RTT is still bottleneck-inflated
    // must NOT clear sustained.
    let send_c = t + Duration::from_millis(1);
    let m4 = write_frame(&mut service, 524_288, false, send_c);
    t = send_c + Duration::from_millis(290);
    confirm(&mut service, &m4, t);
    assert!(
        service.snapshot().expect("snapshot").sustained,
        "app-limited sample with bottleneck-inflated RTT must not clear sustained"
    );

    // Once the link genuinely recovers (clean unloaded RTT + >= 1.25x rate breakout),
    // sustained clears so the carrier can ramp again.
    let send_d = t + Duration::from_millis(1);
    let m5 = write_frame(&mut service, 1_048_576, true, send_d);
    t = send_d + Duration::from_millis(205);
    confirm(&mut service, &m5, t);
    assert!(
        !service.snapshot().expect("snapshot").sustained,
        "clean-RTT >= 1.25x capacity breakout must clear stale sustained plateau"
    );
}

#[test]
fn paced_sub_quantum_writes_stay_app_limited_and_never_promote_sustained() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();

    // Reproduces t12_light1024: paced 1 KiB..12 KiB chunks with another small
    // chunk still staged (`source_backlogged = true`) on a clean 20 ms link
    // (`outstanding << window = 512 KiB` and `outstanding < quantum = 64 KiB`).
    // Even across 6 consecutive rounds and transient +12 ms scheduling jitter,
    // sub-quantum paced writes must stay `app_limited` and never promote
    // `sustained = true` at sub-Mbps rates.
    let mut t = start;
    for round in 0..6u64 {
        let rtt = if round == 2 {
            Duration::from_millis(32) // transient jitter > min_rtt + 10 ms
        } else {
            Duration::from_millis(20)
        };
        service.record_original_source_backlog(true);
        service.record_written(
            &Frame::StreamData {
                stream_id: StreamId(1),
                offset: service.sent,
                payload: Bytes::from(vec![0x5au8; 12 * 1024]),
            },
            t,
        );
        let marker = service.take_marker(PathId(2), t).expect("paced marker");
        t += rtt;
        confirm(&mut service, &marker, t);
        let snap = service.snapshot().expect("snapshot after paced write");
        assert!(
            snap.app_limited,
            "sub-quantum paced write (round={round}) must remain app_limited"
        );
        assert!(
            !snap.sustained,
            "sub-quantum paced write (round={round}) must never promote sustained capacity"
        );
        t += Duration::from_millis(5);
    }
}

#[test]
fn drained_idle_retires_only_old_aggregation_credit() {
    let now = Instant::now();
    for restart in [false, true] {
        let mut service = TcpPeerService::new(MuxLimits::default());
        let marks = write_window(&mut service, now);
        for (i, marker) in marks.iter().enumerate() {
            confirm(
                &mut service,
                marker,
                now + Duration::from_millis(100 + i as u64),
            );
        }
        let current = service.snapshot().unwrap();
        let last = service.delivered_at.unwrap();
        let rtt = service.min_rtt.unwrap();
        let pipe = service.supply_window(0, last);
        let before = service.window;
        let clock = service.round_count;
        let stored = service.rate_rounds.clone();
        assert_eq!(service.sent, service.delivered);
        assert!(before > pipe);
        let at = if restart {
            last + rtt
        } else {
            last + rtt - Duration::from_nanos(1)
        };
        let mark = write_quantum(&mut service, at);
        assert_eq!(service.rounds.is_empty(), restart);
        assert_eq!(service.window, if restart { pipe } else { before });
        assert_eq!(service.round_count, clock);
        assert_eq!(service.rate_rounds, stored);
        assert_eq!(service.rate_observed_at, Some(current.rate_observed_at));
        assert_eq!(service.snapshot().unwrap().rate_bps, current.rate_bps);
        assert_eq!(service.sent - service.delivered, service.quantum);
        assert!(service.custody().confirmed_marker_at.is_none());
        confirm(&mut service, &mark, at + rtt);
        assert_eq!(service.round_count, clock + 1);
        assert_eq!(service.rounds.back().unwrap().extra_acked, service.quantum);
    }
}

#[test]
fn delayed_outstanding_prefix_and_clipped_pipe_preserve_their_allowance() {
    let mut service = TcpPeerService::new(MuxLimits::default());
    let now = Instant::now();
    let rtt = Duration::from_millis(100);
    let marks = write_window(&mut service, now);
    for marker in &marks {
        confirm(&mut service, marker, now + rtt);
    }
    let before = service.window;
    let mark = write_quantum(&mut service, now + rtt);
    let next = write_quantum(&mut service, now + rtt * 4);
    assert_eq!(service.window, before);
    assert!(!service.rounds.is_empty());
    assert_eq!(service.sent - service.delivered, 2 * service.quantum);
    confirm(&mut service, &mark, now + rtt * 5);
    confirm(&mut service, &next, now + rtt * 6);
    // Previous excess may be partly or completely hidden by the ceiling.
    // The restart must keep every byte the pipe itself still warrants.
    service.ceiling = service.supply_window(0, now + rtt * 6);
    service.window = service.ceiling;
    let _ = write_quantum(&mut service, now + rtt * 7);
    assert_eq!(service.window, service.ceiling);
    assert!(service.rounds.is_empty());
}

#[test]
fn only_an_exact_unloaded_prefix_can_supply_request_peer_timing() {
    fn receive(s: &mut TcpPeerService, frame: &Frame, now: Instant) -> Option<TcpPrefixReceipt> {
        let Frame::PathProofData {
            path_id,
            proof_id,
            payload,
        } = frame
        else {
            panic!()
        };
        s.acknowledge(*path_id, *proof_id, payload.len() as u32, now)
    }

    let mut service = TcpPeerService::new(MuxLimits::default());
    let start = Instant::now();
    let elapsed = Duration::from_millis(40);
    let at = start + elapsed;
    let first = write_quantum(&mut service, start);
    let second = write_quantum(&mut service, start);
    // Subsequent payload cannot invalidate the first exchange or inherit
    // its provenance. Correlation is consumed even when timing is unusable.
    assert_eq!(
        receive(&mut service, &first, at).unwrap().unloaded_rtt,
        Some(elapsed)
    );
    assert!(receive(&mut service, &first, at).is_none());
    assert_eq!(
        receive(&mut service, &second, at).unwrap().unloaded_rtt,
        None
    );
    let third = write_quantum(&mut service, at);
    assert_eq!(
        receive(&mut service, &third, at).unwrap().unloaded_rtt,
        None
    );
    assert_eq!(service.sent, service.delivered);

    // One marker for a transaction larger than one service quantum still
    // acknowledges bytes. It cannot supply an unloaded exchange.
    let large = Frame::StreamData {
        stream_id: StreamId(0),
        offset: service.sent,
        payload: Bytes::from(vec![0; service.quantum as usize]),
    };
    service.record_written(&large, at);
    service.record_written(&large, at);
    let merged = service.take_marker(PathId(1), at).unwrap();
    assert_eq!(
        receive(&mut service, &merged, at + elapsed)
            .unwrap()
            .unloaded_rtt,
        None
    );
    assert_eq!(service.sent, service.delivered);
    let fresh = write_quantum(&mut service, at + elapsed);
    assert_eq!(
        receive(&mut service, &fresh, at + elapsed + elapsed)
            .unwrap()
            .unloaded_rtt,
        Some(elapsed)
    );
}

#[test]
fn a_zero_time_receipt_retires_bytes_without_lending_an_earlier_pace() {
    let now = Instant::now();
    let mut service = TcpPeerService::new(MuxLimits::default());
    let initial = write_quantum(&mut service, now);
    confirm(&mut service, &initial, now + Duration::from_millis(40));
    let resume = now + Duration::from_millis(41);
    let first = write_quantum(&mut service, resume);
    let second = write_quantum(&mut service, resume);
    confirm(&mut service, &first, resume);
    assert_eq!(service.custody().outstanding_bytes(), service.quantum);
    assert!(
        !service
            .custody()
            .has_tcp_progress(resume, || Duration::ZERO)
    );
    confirm(&mut service, &second, resume + Duration::from_millis(40));
    assert_eq!(service.custody().outstanding_bytes(), 0);
}

#[test]
fn measured_supply_releases_the_startup_allowance_without_revoking_custody() {
    let now = Instant::now();
    for q in [4096, 32768, 65536] {
        let mut service = TcpPeerService::new(MuxLimits {
            max_payload_bytes: q,
            ..MuxLimits::default()
        });
        let reserve = service.quantum;
        assert_eq!(reserve, q as u64);
        service.min_rtt = Some(Duration::from_millis(125));
        service.rate_bps = reserve as f64 * 64.;
        service.rate_observed_at = Some(now);
        // The observed pipe holds exactly one maximum turn. Even a
        // perfectly timed but source-limited receipt cannot shrink it.
        assert_eq!(service.supply_window(0, now), service.startup_floor);
        service.has_non_app_limited_rate = true;
        let old = service.startup_floor;
        service.sent = old;
        service.window = service.supply_window(0, now);
        assert_eq!(service.window, 3 * reserve);
        assert!(!service.allows_handoff());
        assert_eq!(service.sent, old);
        service.delivered = old - 2 * reserve;
        assert!(service.allows_handoff());
        service.delivered -= 1;
        assert!(!service.allows_handoff());
        assert_eq!(service.supply_window(2 * reserve, now), 4 * reserve);
        assert_eq!(service.supply_window(u64::MAX, now), service.ceiling);
        assert_eq!(
            service.supply_window(0, now + TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON),
            old
        );
        assert_eq!(service.supply_window(0, now - Duration::from_nanos(1)), old);
        service.rate_bps = (old * 64) as f64;
        assert_eq!(service.supply_window(0, now), old * 2);
        service.round_count = SUSTAINED_BUSY_ROUNDS;
        assert_eq!(service.supply_window(0, now), old * 5 / 4);
    }
}

#[test]
fn small_path_ceilings_remain_the_limit_after_service_is_learned() {
    let now = Instant::now();
    let mut service = TcpPeerService::new(MuxLimits {
        max_path_flight_bytes: 4096,
        ..MuxLimits::default()
    });
    service.min_rtt = Some(Duration::from_millis(25));
    service.rate_bps = 1.;
    service.rate_observed_at = Some(now);
    service.has_non_app_limited_rate = true;
    service.window = service.supply_window(0, now);
    assert_eq!(service.window, 4096);
    assert!(service.allows_handoff());
}
