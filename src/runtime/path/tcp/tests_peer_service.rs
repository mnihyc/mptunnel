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
    assert_eq!(service.sent, service.floor);
    assert!(!service.acknowledge(
        PathId(2),
        *proof_id,
        payload.len() as u32,
        now + Duration::from_millis(60)
    ));
    assert!(!service.acknowledge(
        *path_id,
        *proof_id,
        payload.len() as u32 + 1,
        now + Duration::from_millis(60)
    ));
    assert_eq!(service.delivered, 0);
    assert!(service.acknowledge(
        *path_id,
        *proof_id,
        payload.len() as u32,
        now + Duration::from_millis(60)
    ));
    assert_eq!(service.delivered, service.sent);
    assert!(service.allows_handoff());
    assert!(service.markers.is_empty());
    assert!(!service.acknowledge(
        *path_id,
        *proof_id,
        payload.len() as u32,
        now + Duration::from_millis(61)
    ));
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
    assert!(!successor.acknowledge(
        *path_id,
        *proof_id,
        payload.len() as u32,
        now + Duration::from_secs(3600)
    ));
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
    assert!(service.acknowledge(*path_id, *proof_id, payload.len() as u32, at));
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
        assert_eq!(service.window, service.floor);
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
        assert!(!service.acknowledge(*path_id, *proof_id, payload.len() as u32, now));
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
    let gain = if service.sustained() {
        PEER_SUSTAINED_PIPE_GAIN
    } else {
        PEER_BURST_PIPE_GAIN
    };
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
                service.acknowledge(
                    *path_id,
                    *proof_id,
                    payload.len() as u32,
                    now + Duration::from_millis(60 + index as u64 * 140),
                ),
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
