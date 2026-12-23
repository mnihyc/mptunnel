use super::*;
use bytes::Bytes;
use quinn::SendStreamDelivery;

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

fn data(bytes: usize) -> Frame {
    Frame::StreamData {
        stream_id: crate::protocol::StreamId(1),
        offset: 0,
        payload: Bytes::from(vec![0; bytes]),
    }
}

fn control() -> Frame {
    Frame::StreamMaxData {
        stream_id: crate::protocol::StreamId(1),
        max_offset: 1 << 20,
    }
}

fn native(acked_end: u64, acked_at: Option<Instant>) -> SendStreamCustody {
    SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: 0,
            acked_end,
            acked_at,
            lost_at: None,
        },
        min_rtt: ms(40),
    }
}

#[test]
fn staged_payload_positions_a_claim_inside_the_imminent_transaction() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    fifo.stage(&data(1000), start);
    fifo.stage(&control(), start);
    assert_eq!(
        fifo.fifo_position(),
        1000,
        "control frames carry no payload"
    );
    fifo.record_written(&[data(1000), control()], 1100, start);
    fifo.stage(&data(500), start);
    assert_eq!(fifo.fifo_position(), 1500);
    let custody = fifo.observe(native(0, None));
    assert_eq!(custody.sent_bytes, 1500);
    assert_eq!(custody.delivered_bytes, 0);
    assert_eq!(
        custody.progress_at,
        Some(start),
        "busy since the first payload"
    );
}

#[test]
fn native_acknowledgement_of_a_transaction_end_confirms_its_payload() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    fifo.record_written(&[data(1000)], 1040, start);
    fifo.record_written(&[data(1000)], 2080, start);
    // Adapter headers make native offsets larger; a transaction counts only
    // once its native end is acknowledged.
    assert_eq!(fifo.observe(native(1039, Some(start))).delivered_bytes, 0);
    let custody = fifo.observe(native(1040, Some(start + ms(5))));
    assert_eq!(custody.delivered_bytes, 1000);
    assert_eq!(custody.progress_at, Some(start + ms(5)));
    assert_eq!(
        custody
            .project(start, 1000, ms(100), start + ms(5))
            .expect("delivered"),
        OrderedCarrierCustody::Delivered
    );
    let idle = fifo.observe(native(2080, Some(start + ms(9))));
    assert_eq!(idle.outstanding_bytes(), 0);
}

#[test]
fn delivery_pace_samples_span_at_least_one_minimum_rtt() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=10u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    assert_eq!(fifo.observe(native(10_000, Some(start))).pace_bps, 0.0);
    assert_eq!(
        fifo.observe(native(20_000, Some(start + ms(10)))).pace_bps,
        0.0,
        "a sample shorter than the minimum RTT is not a rate"
    );
    let early = fifo.observe(native(30_000, Some(start + ms(50))));
    assert!((early.pace_bps - 20_000.0 * 8.0 / 0.05).abs() < 1.0);
    assert!(
        early.sustained,
        "a stream's pause restarts no native window"
    );
    let custody = fifo.observe(native(60_000, Some(start + ms(200))));
    assert!((custody.pace_bps - 30_000.0 * 8.0 / 0.15).abs() < 1.0);
}

#[test]
fn backlogged_native_stream_projects_progressing_custody() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=20u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start + ms(100))));
    let now = start + ms(200);
    let custody = fifo.observe(native(60_000, Some(now)));
    // 50 kB per 100 ms = 4 Mbit/s; an Original ending at 160 kB has 100 kB
    // ahead of it: 200 ms of ordered service.
    match custody.project(start + ms(150), 160_000, ms(100), now) {
        Some(OrderedCarrierCustody::Progressing {
            base, progress_at, ..
        }) => {
            assert_eq!(progress_at, now);
            assert!((base.as_secs_f64() - 0.2).abs() < 1e-6, "{base:?}");
        }
        other => panic!("expected progressing custody, got {other:?}"),
    }
    let silent = now + ms(100);
    assert_eq!(
        custody.project(start + ms(150), 160_000, ms(100), silent),
        Some(OrderedCarrierCustody::Stalled),
        "a recovery interval without native acknowledgement lapses custody"
    );
}

#[test]
fn native_loss_repair_abstains_from_projection() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=20u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start + ms(100))));
    let now = start + ms(200);
    let mut observation = native(60_000, Some(now));
    observation.delivery.lost_at = Some(now - ms(10));
    let custody = fifo.observe(observation);
    assert_eq!(
        custody.project(start + ms(150), 160_000, ms(100), now),
        None
    );
}

#[test]
fn a_paused_stream_keeps_its_pace_and_restarts_its_sample() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=10u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start)));
    // Leave the last 10 kB and 5 ms below the minimum sample window.
    let complete = fifo.observe(native(90_000, Some(start + ms(195))));
    let drained = fifo.observe(native(100_000, Some(start + ms(200))));
    assert!(drained.pace_bps > 0.0);
    assert_eq!(drained.pace_bps, complete.pace_bps);
    let restart = start + ms(5_000);
    fifo.stage(&data(1000), restart);
    let custody = fifo.observe(native(100_000, Some(start + ms(200))));
    assert_eq!(custody.progress_at, Some(restart), "a new busy period");
    assert_eq!(
        custody.pace_bps, drained.pace_bps,
        "the connection kept serving siblings; the stream's share carries over"
    );
    assert!(custody.sustained);
    // The pause is not counted as slow service.
    fifo.record_written(&[data(1000)], 101_100, restart);
    fifo.record_written(&[data(1000)], 102_200, restart);
    fifo.observe(native(101_100, Some(restart + ms(10))));
    let resumed = fifo.observe(native(102_200, Some(restart + ms(60))));
    // Busy time runs from the restart, not from the previous confirmation:
    // 2 kB over 60 ms of service.
    assert!((resumed.pace_bps - 2000.0 * 8.0 / 0.06).abs() < 1.0);
}

#[test]
fn an_appended_copy_completes_behind_its_fifo() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=10u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start)));
    let custody = fifo.observe(native(60_000, Some(start + ms(100))));
    // 50 kB per 100 ms = 4 Mbit/s with 40 kB still outstanding.
    let copy = custody.append_completion(10_000).expect("paced FIFO");
    assert!((copy.as_secs_f64() - 0.1).abs() < 1e-6, "{copy:?}");
    assert_eq!(
        custody.append_completion(0).map(|at| at >= ms(40)),
        Some(true),
        "never sooner than one base round trip"
    );
    assert_eq!(CarrierCustody::default().append_completion(1), None);
}

#[test]
fn tcp_prefix_projects_only_measured_progress_and_never_extends_the_owner_clock() {
    use crate::model::timing::ReliableDataAckGapTiming;

    let start = Instant::now();
    let now = start + ms(150);
    let timing = ReliableDataAckGapTiming {
        assignment_at: start,
        loss_at: Some(start + ms(125)),
        fallback_at: start + ms(200),
    };
    let live = CarrierCustody {
        sent_bytes: 4096,
        delivered_bytes: 1024,
        pace_bps: 1_024_000.0,
        progress_at: Some(now - ms(10)),
        confirmed_marker_at: Some(start),
        min_rtt: Some(ms(100)),
        ..Default::default()
    };
    let check = |carrier: CarrierCustody, end, eta| {
        carrier.tcp_prefix_recheck(end, timing, ms(200), ms(eta), now)
    };
    // 1,024 B before the marker take 8 ms. Bytes appended behind
    // this range cannot delay the marker. Faster alternatives still race.
    assert_eq!(check(live, 2048, 8), Some(timing.fallback_at));
    assert_eq!(check(live, 2048, 7), None);
    assert_eq!(check(live, 3072, 8), None);
    assert_eq!(check(live, 4096, 100), None);
    assert_eq!(check(live, 1024, 100), None);
    let aging = CarrierCustody {
        progress_at: Some(start + ms(60)),
        ..live
    };
    assert_eq!(check(aging, 2048, 30), Some(start + ms(160)));
    assert_eq!(
        aging.tcp_prefix_recheck(2048, timing, ms(200), ms(30), start + ms(160)),
        None
    );
    assert_eq!(
        live.tcp_prefix_recheck(2048, timing, ms(200), ms(30), timing.fallback_at),
        None
    );
    for unavailable in [
        CarrierCustody {
            pace_bps: f64::NAN,
            ..live
        },
        CarrierCustody {
            pace_bps: 0.0,
            ..live
        },
        CarrierCustody {
            confirmed_marker_at: None,
            ..live
        },
        CarrierCustody {
            progress_at: Some(start),
            ..live
        },
        CarrierCustody {
            progress_at: Some(now + ms(1)),
            ..live
        },
        CarrierCustody {
            min_rtt: None,
            ..live
        },
        CarrierCustody {
            native_repair_at: Some(now),
            ..live
        },
    ] {
        assert_eq!(check(unavailable, 2048, 100), None);
    }
}

#[test]
fn queued_tcp_gap_prices_only_backlogged_live_service_before_fallback() {
    let start = Instant::now();
    let review_at = start + ms(130);
    let timing = ReliableDataAckGapTiming {
        assignment_at: start,
        loss_at: Some(start + ms(120)),
        fallback_at: start + ms(200),
    };
    let tcp = UnderlayProtocol::Tcp;
    let bulk = TrafficClass::Throughput;
    let fifo = CarrierCustody {
        sent_bytes: 4096,
        delivered_bytes: 1024,
        pace_bps: 1_024_000.0,
        confirmed_marker_at: Some(start),
        progress_at: Some(start + ms(110)),
        min_rtt: Some(ms(40)),
        sustained: true,
        ..Default::default()
    };
    let price = |at, lane, bytes, credit, eta| {
        QueuedRepair::new(lane, bytes, at).priced_gap(timing, ms(eta), credit)
    };
    let paid = price(review_at, bulk, 1024, 1, 8);
    let check = |review: QueuedRepair, service, end, claim| {
        let interval = review.interval(tcp, |_| panic!("TCP must use the retained owner clock"))?;
        assert_eq!(interval, ms(200));
        review.hold_until(tcp, service, end, claim, interval)
    };
    // 1024 B at 1.024 Mbit/s take exactly 8 ms. The two KiB
    // accepted behind this position cannot interfere with it.
    assert_eq!(check(paid, fifo, 2048, start), Some(start + ms(150)));
    assert_eq!(
        check(price(review_at, bulk, 1024, 1, 7), fifo, 2048, start),
        None
    );
    assert_eq!(check(paid, fifo, 2048, start + ms(1)), None);
    assert_eq!(check(paid, fifo, 4097, start), None);
    assert_eq!(check(paid, fifo, 4096, start), None);
    assert_eq!(check(paid, fifo, 0, start), None);
    let delivered = CarrierCustody {
        delivered_bytes: 2048,
        ..fifo
    };
    assert_eq!(
        check(paid, delivered, 2048, start),
        Some(timing.fallback_at)
    );
    for skip in [
        price(review_at, TrafficClass::Latency, 1024, 1, 8),
        price(review_at, bulk, 0, 1, 8),
        price(review_at, bulk, 1024, 0, 8),
        price(timing.fallback_at, bulk, 1024, 1, 8),
        QueuedRepair::new(bulk, 1024, review_at),
    ] {
        for state in [fifo, delivered] {
            assert_eq!(check(skip, state, 2048, start), None);
        }
    }
    for abstain in [
        CarrierCustody {
            sustained: false,
            ..fifo
        },
        CarrierCustody {
            confirmed_marker_at: None,
            ..fifo
        },
        CarrierCustody {
            progress_at: Some(start + ms(90)),
            ..fifo
        },
        CarrierCustody {
            progress_at: Some(review_at + ms(1)),
            ..fifo
        },
        CarrierCustody {
            native_repair_at: Some(review_at),
            ..fifo
        },
    ] {
        assert_eq!(check(paid, abstain, 2048, start), None);
    }
    // A series of receipts cannot move the queue's original fallback.
    for n in 131..200 {
        let past = start + ms(n);
        let q = price(past, bulk, 1024, 1, 8);
        let update = CarrierCustody {
            progress_at: Some(past),
            ..fifo
        };
        assert_eq!(
            check(q, update, 2048, start),
            Some((past + ms(40)).min(timing.fallback_at))
        );
    }
}

#[test]
fn partial_native_receipt_needs_a_credited_backlogged_source() {
    let claim = Instant::now();
    let interval = ms(60);
    let at = claim + ms(50);
    let now = claim + ms(81);
    let mut fifo = NativeFifoCustody::default();
    fifo.record_written(&[data(1000)], 1040, claim);
    let mut observation = native(300, Some(at));
    observation.delivery.prefix_acked_at = Some(at);
    let service = fifo.observe(observation);
    assert_eq!(service.delivered_bytes, 0);
    let timing = ReliableDataAckGapTiming {
        assignment_at: claim,
        loss_at: None,
        fallback_at: claim + interval,
    };
    let due = |state: CarrierCustody, at: Instant, waiting, credit| {
        let queue = QueuedRepair::new(TrafficClass::Throughput, waiting, at)
            .credited(credit, timing.fallback_at);
        let queued = queue.hold_until(UnderlayProtocol::Udp, state, 1000, claim, interval);
        let observed = state.recovery_state(claim, 1000, interval, at, queue.prefix_fallback());
        let prepared = CarrierCustody::unreported_bulk_deadline(timing, observed, waiting, at);
        assert_eq!(queued, (prepared > at).then_some(prepared));
        queued
    };
    assert_eq!(due(service, now, 1, 1), Some(at + interval));
    assert_eq!(due(service, now, 0, 1), None);
    assert_eq!(due(service, now, 1, 0), None);
    assert_eq!(due(service, at + interval, 1, 1), None);
    // A later disjoint ACK cannot renew the prefix observation.
    observation.delivery.acked_at = Some(now);
    let selective = fifo.observe(observation);
    assert_eq!(due(selective, at + interval, 1, 1), None);
    assert_eq!(
        due(
            CarrierCustody {
                native_repair_at: Some(at),
                ..service
            },
            now,
            1,
            1
        ),
        Some(at + interval)
    );
    assert_eq!(
        due(
            CarrierCustody {
                native_prefix: Some(NativePrefix {
                    at: claim,
                    ..service.native_prefix.unwrap()
                }),
                ..service
            },
            now,
            1,
            1
        ),
        None
    );
    assert_eq!(
        due(
            CarrierCustody {
                native_prefix: Some(NativePrefix {
                    at: now + ms(1),
                    ..service.native_prefix.unwrap()
                }),
                ..service
            },
            now,
            1,
            1
        ),
        None
    );
    assert_eq!(
        QueuedRepair::new(TrafficClass::Throughput, 100, now).hold_until(
            UnderlayProtocol::Udp,
            service,
            1000,
            claim,
            interval
        ),
        None
    );
}

#[test]
fn prefix_deadline_is_independent_of_later_rtt_or_disjoint_ack() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    fifo.record_written(&[data(1024)], 1088, start);
    let sample = fifo.observe(native(1088, Some(start + ms(40))));
    assert!(sample.pace_bps > 0.0);
    let claim = start + ms(60);
    fifo.record_written(&[data(1024)], 2176, claim);
    let interval = ms(80);
    let fallback = claim + interval;
    let advance = claim + ms(60);
    let mut record = native(1300, Some(advance));
    record.delivery.prefix_acked_at = Some(advance);
    record.delivery.lost_at = Some(advance);
    let service = fifo.observe(record);
    let until = advance + interval;
    let price = |state: CarrierCustody, now: Instant, period: Duration| {
        let queued = QueuedRepair::new(TrafficClass::Throughput, 1024, now).credited(1, fallback);
        let decision = state.recovery_state(claim, 2048, period, now, queued.prefix_fallback());
        (
            decision,
            queued.hold_until(UnderlayProtocol::Udp, state, 2048, claim, period),
        )
    };
    assert_eq!(
        price(service, fallback, interval),
        (
            Some(OrderedCarrierCustody::Advancing { until }),
            Some(until)
        )
    );
    // A changed timer and later selective ACK make the old throughput
    // projection appear live without changing the oldest unresolved byte.
    record.delivery.acked_at = Some(until - ms(1));
    record.delivery.lost_at = None;
    let selective = fifo.observe(record);
    assert!(matches!(
        selective.project(claim, 2048, ms(300), until),
        Some(OrderedCarrierCustody::Progressing { .. })
    ));
    assert_eq!(
        price(selective, until, ms(300)),
        (Some(OrderedCarrierCustody::Stalled), None)
    );
    // Staging the next transaction must neither clear nor restart
    // service of this earlier, fully written position.
    fifo.stage(&data(256), until - ms(1));
    let staged = fifo.observe(record);
    assert_eq!(price(staged, until - ms(1), ms(300)).1, Some(until));
    assert_eq!(
        price(staged, until, ms(300)),
        (Some(OrderedCarrierCustody::Stalled), None)
    );
    assert_eq!(
        staged.recovery_state(claim, 2304, ms(300), until - ms(1), Some(fallback)),
        None
    );
    let mut confirmed = native(2176, Some(until));
    confirmed.delivery.prefix_acked_at = Some(until);
    let delivered = fifo.observe(confirmed);
    let timing = ReliableDataAckGapTiming {
        assignment_at: claim,
        loss_at: None,
        fallback_at: fallback,
    };
    let backstop = timing.custody_deadline(None, OrderedCarrierCustody::Delivered, true, until);
    for credit in [0, 1] {
        for waiting in [0, 256] {
            for at in [backstop - ms(1), backstop, backstop + ms(1)] {
                let queue = QueuedRepair::new(TrafficClass::Throughput, waiting, at)
                    .credited(credit, fallback);
                assert_eq!(
                    queue.hold_until(UnderlayProtocol::Udp, delivered, 2048, claim, ms(300)),
                    (at < backstop).then_some(backstop)
                );
            }
        }
    }
    // The same-clock event cannot defer a genuine earlier rescue.
    assert_eq!(
        service.recovery_state(claim, 2048, interval, fallback, None),
        None
    );
    assert_eq!(price(service, advance - ms(1), interval), (None, None));
}

#[test]
fn a_new_receipt_does_not_restart_the_submitted_positions_outer_deadline() {
    let claim = Instant::now();
    let interval = ms(80);
    let fallback = claim + interval;
    let backstop = fallback + interval;
    let service = CarrierCustody {
        sent_bytes: 2048,
        delivered_bytes: 1024,
        native_prefix: Some(NativePrefix {
            at: backstop - ms(1),
            written: 2048,
            packetizing_at: None,
        }),
        ..Default::default()
    };
    let state = |now| service.recovery_state(claim, 2048, ms(300), now, Some(fallback));
    assert_eq!(
        state(backstop - ms(1)),
        Some(OrderedCarrierCustody::Advancing { until: backstop })
    );
    assert_eq!(state(backstop), Some(OrderedCarrierCustody::Stalled));
    assert_eq!(
        service.recovery_state(claim, 2049, interval, backstop, Some(fallback)),
        None
    );
    assert_eq!(
        service.recovery_state(claim, 1024, interval, backstop, Some(fallback)),
        Some(OrderedCarrierCustody::Delivered)
    );
}

#[test]
fn pending_first_transaction_keeps_only_earned_prefix_service() {
    let claim = Instant::now();
    let period = ms(80);
    let fallback = claim + period;
    let mut fifo = NativeFifoCustody::default();
    fifo.record_written(&[data(1000)], 1040, claim);
    let late = claim + period * 3;
    let mut sample = native(300, Some(late));
    sample.delivery.prefix_acked_at = Some(late);
    let state = fifo.observe_at_cursor(sample, 400);
    let service = |snapshot: CarrierCustody, now: Instant| {
        snapshot.recovery_state(claim, 1000, period, now, Some(fallback))
    };
    let until = late + period;
    assert_eq!(
        service(state, late),
        Some(OrderedCarrierCustody::Advancing { until })
    );
    // Handing off the rest does not revoke a real ACK that arrived
    // during packetization, or start a fresh grace for the same head.
    sample.delivery.acked_at = Some(late + ms(10));
    let handed = fifo.observe_at_cursor(sample, 1040);
    assert_eq!(
        service(handed, late + ms(10)),
        Some(OrderedCarrierCustody::Advancing { until })
    );
    fifo.record_written(&[data(1000)], 2080, late + ms(15));
    sample.delivery.acked_end = 800;
    sample.delivery.acked_at = Some(until - ms(1));
    sample.delivery.prefix_acked_at = sample.delivery.acked_at;
    let later = fifo.observe_at_cursor(sample, 1500);
    assert_eq!(
        service(later, until),
        Some(OrderedCarrierCustody::Stalled),
        "pending later work cannot extend the older transaction"
    );
    sample.delivery.acked_end = 2080;
    sample.delivery.acked_at = Some(until);
    sample.delivery.prefix_acked_at = Some(until);
    let delivered = fifo.observe_at_cursor(sample, 2080);
    assert_eq!(delivered.native_prefix, None);
    assert_eq!(
        service(delivered, until),
        Some(OrderedCarrierCustody::Delivered)
    );
}

#[test]
fn local_packetization_without_a_peer_prefix_earns_no_service_interval() {
    let mut fifo = NativeFifoCustody::default();
    let claim = Instant::now();
    fifo.record_written(&[data(1000)], 1040, claim);
    let later = claim + ms(300);
    let sample = native(0, Some(later));
    for cursor in [0, 50, 1000, 1040] {
        let v = fifo.observe_at_cursor(sample, cursor);
        assert_eq!(v.native_prefix, None);
        assert!(!matches!(
            v.recovery_state(claim, 1000, ms(60), later, Some(claim + ms(60))),
            Some(OrderedCarrierCustody::Advancing { .. })
        ));
    }
}

#[test]
fn an_established_native_head_needs_real_queue_delay_and_time_to_win() {
    use crate::model::timing::{PathTiming, ReportedHeadRace, TransportTiming};
    use crate::protocol::PathId;
    let claim = Instant::now();
    let fallback = claim + ms(500);
    let timing = ReliableDataAckGapTiming {
        assignment_at: claim,
        loss_at: Some(claim + ms(350)),
        fallback_at: fallback,
    };
    let mut path = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 300., 1e8);
    let fifo = CarrierCustody {
        sent_bytes: 4096,
        delivered_bytes: 1024,
        min_rtt: Some(ms(40)),
        ..Default::default()
    };
    let offer = |p, end, eta, at| {
        fifo.delayed_native_head(end, timing, p, ms(eta), fallback, claim + ms(at))
    };
    assert!(
        offer(path, 4096, 30, 50).is_none(),
        "a prior cannot prove congestion"
    );
    path.set_timing(PathTiming::quic(TransportTiming::new(300., 30.)));
    assert_eq!(
        offer(path, 4096, 30, 39),
        Some(ReportedHeadRace::Pending {
            ready_at: claim + ms(40)
        })
    );
    assert_eq!(
        offer(path, 4096, 60, 55),
        Some(ReportedHeadRace::Pending {
            ready_at: claim + ms(60)
        })
    );
    assert_eq!(
        offer(path, 4096, 60, 60),
        Some(ReportedHeadRace::Ready {
            expires_at: claim + ms(440)
        })
    );
    assert_eq!(offer(path, 4096, 60, 440), None);
    assert_eq!(
        offer(path, 4096, 130, 131),
        None,
        "a tie confers no early opportunity"
    );
    assert_eq!(offer(path, 1024, 30, 50), None);
    assert_eq!(offer(path, 4097, 30, 50), None);
    assert_eq!(
        CarrierCustody {
            min_rtt: Some(ms(300)),
            ..fifo
        }
        .delayed_native_head(4096, timing, path, ms(30), fallback, claim + ms(300)),
        None,
        "long propagation alone does not justify a copy"
    );
    path.underlay = UnderlayProtocol::Tcp;
    assert!(offer(path, 4096, 30, 50).is_none());
}

#[test]
fn separated_sub_round_bursts_do_not_combine_into_a_native_rate() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for i in 1..=4 {
        let issued = start + ms(i * 100);
        fifo.record_written(&[data(1000)], i * 1010, issued);
        let snapshot = fifo.observe(native(i * 1010, Some(issued + ms(20))));
        assert_eq!(snapshot.delivered_bytes, i * 1000);
        assert_eq!(snapshot.pace_bps, 0.0);
    }
    fifo.record_written(&[data(3000)], 7500, start + ms(600));
    let sampled = fifo.observe(native(7500, Some(start + ms(660))));
    assert!((sampled.pace_bps - 3000.0 * 8.0 / 0.06).abs() < 1.0);
}
