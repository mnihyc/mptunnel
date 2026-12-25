use super::*;
use crate::protocol::{PathId, UnderlayProtocol};
use crate::scheduler::PathSnapshot;
use std::time::Instant;

#[test]
fn data_ack_loss_delay_uses_rack_and_quic_time_thresholds() {
    let tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 100.0, 1.0);
    let quic = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 100.0, 1.0);

    assert_eq!(
        reliable_data_ack_loss_delay(Some(UnderlayProtocol::Tcp), Some(tcp)),
        Some(Duration::from_millis(125)),
    );
    assert_eq!(
        reliable_data_ack_loss_delay(Some(UnderlayProtocol::Udp), Some(quic)),
        Some(Duration::from_micros(112_500)),
    );
    assert_eq!(reliable_data_ack_loss_delay(None, None), None);
}

#[test]
fn data_ack_gap_repair_uses_absolute_completion_and_owner_fallback() {
    let mut tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 80.0, 1.0);
    tcp.set_timing(crate::model::timing::PathTiming::startup(
        tcp.peer_timing().srtt_ms(),
        10.0,
    ));
    let assignment_at = Instant::now();
    let loss_at = assignment_at + Duration::from_millis(100);
    let recovery_at = assignment_at + Duration::from_millis(200);

    assert_eq!(
        reliable_data_ack_gap_reinjection_deadline(
            Some(assignment_at),
            Some(UnderlayProtocol::Tcp),
            Some(tcp),
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(200)),
            assignment_at,
        ),
        Some(loss_at),
    );
    assert_eq!(
        reliable_data_ack_gap_reinjection_deadline(
            Some(assignment_at),
            Some(UnderlayProtocol::Tcp),
            Some(tcp),
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(25)),
            assignment_at + Duration::from_millis(175),
        ),
        Some(recovery_at),
        "a current completion estimate starts at observation time, not assignment time",
    );

    assert!(!reliable_data_ack_gap_reinjection_ready(
        Some(assignment_at),
        Some(UnderlayProtocol::Tcp),
        Some(tcp),
        Some(Duration::from_millis(50)),
        Some(Duration::from_millis(200)),
        assignment_at + Duration::from_millis(99),
    ));
    assert!(reliable_data_ack_gap_reinjection_ready(
        Some(assignment_at),
        Some(UnderlayProtocol::Tcp),
        Some(tcp),
        Some(Duration::from_millis(50)),
        Some(Duration::from_millis(200)),
        loss_at,
    ));

    // A 150 ms copy launched at the 100 ms loss threshold loses to the owner's
    // current 100 ms completion projection. Retain the independent fallback
    // authority rather than treating its timer as a delivery estimate.
    assert_eq!(
        reliable_data_ack_gap_reinjection_deadline(
            Some(assignment_at),
            Some(UnderlayProtocol::Tcp),
            Some(tcp),
            Some(Duration::from_millis(150)),
            Some(Duration::from_millis(100)),
            assignment_at,
        ),
        Some(recovery_at),
    );
    assert!(!reliable_data_ack_gap_reinjection_ready(
        Some(assignment_at),
        Some(UnderlayProtocol::Tcp),
        Some(tcp),
        Some(Duration::from_millis(150)),
        Some(Duration::from_millis(100)),
        loss_at,
    ));
    assert!(reliable_data_ack_gap_reinjection_ready(
        Some(assignment_at),
        Some(UnderlayProtocol::Tcp),
        Some(tcp),
        Some(Duration::from_millis(500)),
        Some(Duration::from_millis(1)),
        recovery_at,
    ));
}

#[test]
fn data_ack_gap_repair_races_owner_delivery_not_fallback_firing() {
    let assignment_at = Instant::now();
    let loss_at = assignment_at + Duration::from_millis(1_170);
    let fallback_at = assignment_at + Duration::from_millis(1_407);
    let observed_at = assignment_at + Duration::from_millis(1_318);
    let timing = ReliableDataAckGapTiming {
        assignment_at,
        loss_at: Some(loss_at),
        fallback_at,
    };

    assert_eq!(
        timing.target_deadline(
            Some(Duration::from_millis(781)),
            Some(Duration::from_millis(1_378)),
            observed_at,
        ),
        Some(loss_at),
        "a measured alternate that completes before the owner must not wait for the owner's fallback timer",
    );
    assert_eq!(
        timing.target_deadline(
            Some(Duration::from_millis(1_378)),
            Some(Duration::from_millis(1_378)),
            observed_at,
        ),
        Some(fallback_at),
        "an alternate without a strict completion advantage retains the fallback evaluation",
    );
    assert_eq!(
        timing.target_deadline(Some(Duration::from_millis(1)), None, observed_at,),
        Some(fallback_at),
        "a target without a comparable owner projection cannot manufacture an early race",
    );
    assert_eq!(
        timing.target_deadline(
            Some(Duration::from_millis(100)),
            Some(Duration::from_millis(50)),
            assignment_at + Duration::from_millis(1_100),
        ),
        Some(fallback_at),
        "before loss_at the alternate launch epoch must still be loss_at",
    );
    assert_eq!(
        timing.target_deadline(
            Some(Duration::from_secs(10)),
            Some(Duration::from_millis(1)),
            fallback_at,
        ),
        Some(fallback_at),
        "fallback authority remains immediately due after its absolute epoch",
    );
}

#[test]
fn data_ack_silence_waits_for_the_owner_recovery_interval() {
    let mut tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 80.0, 1.0);
    tcp.set_timing(crate::model::timing::PathTiming::startup(
        tcp.peer_timing().srtt_ms(),
        10.0,
    ));
    let assigned_at = Instant::now();

    assert_eq!(
        reliable_data_ack_recovery_deadline(
            Some(assigned_at),
            Some(UnderlayProtocol::Tcp),
            Some(tcp),
            Some(Duration::from_millis(150)),
        ),
        Some(assigned_at + Duration::from_millis(200)),
    );
    assert_eq!(
        reliable_data_ack_recovery_deadline(
            Some(assigned_at),
            Some(UnderlayProtocol::Tcp),
            Some(tcp),
            Some(Duration::from_millis(200)),
        ),
        Some(assigned_at + Duration::from_millis(200)),
    );
}

#[test]
fn tcp_data_retransmission_uses_rto_without_quic_ack_delay() {
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 80.0, 1.0);
    path.set_timing(crate::model::timing::PathTiming::startup(
        path.peer_timing().srtt_ms(),
        10.0,
    ));

    assert_eq!(
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Tcp), Some(path)),
        Duration::from_millis(200),
    );

    path.set_timing(crate::model::timing::PathTiming::startup(
        500.0,
        path.peer_timing().rttvar_ms(),
    ));
    path.set_timing(crate::model::timing::PathTiming::startup(
        path.peer_timing().srtt_ms(),
        60.0,
    ));
    assert_eq!(
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Tcp), Some(path)),
        Duration::from_millis(750),
    );
}

#[test]
fn quic_data_retransmission_uses_pto() {
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 500.0, 1.0);
    path.set_timing(crate::model::timing::PathTiming::startup(
        path.peer_timing().srtt_ms(),
        60.0,
    ));

    assert_eq!(
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Udp), Some(path)),
        Duration::from_millis(775),
    );
}

#[test]
fn stale_path_threshold_is_later_than_data_retransmission() {
    let mut tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 80.0, 1.0);
    tcp.set_timing(crate::model::timing::PathTiming::startup(
        tcp.peer_timing().srtt_ms(),
        10.0,
    ));
    assert_eq!(
        reliable_path_stale_interval(Some(UnderlayProtocol::Tcp), Some(tcp)),
        Duration::from_millis(800),
    );

    let mut quic = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 80.0, 1.0);
    quic.set_timing(crate::model::timing::PathTiming::startup(
        quic.peer_timing().srtt_ms(),
        10.0,
    ));
    let pto = transport_pto_from_snapshot(Some(quic));
    assert_eq!(
        reliable_path_stale_interval(Some(UnderlayProtocol::Udp), Some(quic)),
        pto.saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD),
    );
}

#[test]
fn cold_reliable_path_open_counts_transport_join_and_stream_acceptance() {
    let tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 80.0, 1.0);
    let quic = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 80.0, 1.0);

    assert_eq!(path_open_serialized_exchanges(Some(tcp)), 3);
    assert_eq!(path_open_serialized_exchanges(Some(quic)), 3);
}

#[test]
fn split_tcp_data_ack_clock_reaches_the_mpp_peer_but_native_rto_stays_local() {
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 0.1, 1.0);
    path.set_timing(crate::model::timing::PathTiming::tcp(
        path.transport_timing(),
        PeerTiming::new(160.0, 40.0),
    ));
    let assigned = Instant::now();
    let gap = reliable_data_ack_gap_timing(Some(assigned), Some(UnderlayProtocol::Tcp), Some(path))
        .unwrap();
    assert_eq!(gap.assignment_at, assigned);
    assert_eq!(gap.loss_at, Some(assigned + Duration::from_millis(200)));
    assert_eq!(gap.fallback_at, assigned + Duration::from_millis(320));
    assert_eq!(
        tcp_retransmission_timeout_from_snapshot(Some(path)),
        Duration::from_millis(200)
    );
    assert_eq!(path_open_pto(Some(path), true), Duration::from_millis(345));
}

#[test]
fn native_startup_does_not_remove_peer_establishment_floor() {
    let mut path = PathSnapshot::new(PathId(0), UnderlayProtocol::Udp, 10.0, 1.0);
    path.set_timing(PathTiming::quic(TransportTiming::from_native_or_prior(
        Duration::ZERO,
        Duration::from_millis(50),
        path.transport_timing(),
    )));
    assert!(!path.peer_timing().is_observed());
    assert_eq!(path.peer_timing().rttvar_ms(), 0.0);
    assert_eq!(path_open_pto(Some(path), true), default_transport_pto());

    path.set_timing(PathTiming::quic(TransportTiming::from_native_or_prior(
        Duration::from_millis(20),
        Duration::from_millis(5),
        path.transport_timing(),
    )));
    assert!(path.peer_timing().is_observed());
    assert_eq!(path_open_pto(Some(path), true), Duration::from_millis(65));
}

#[test]
fn datagram_response_opportunity_uses_mpp_peer_not_split_tcp_near_leg() {
    let tcp = PathTiming::tcp(
        TransportTiming::new(10.0, 1.0),
        PeerTiming::new(100.0, 10.0),
    );
    assert_eq!(
        datagram_response_opportunity(tcp.peer()),
        Duration::from_millis(150) + DATAGRAM_FEEDBACK_DELAY_BUDGET,
    );
    // Only an endpoint-coincident QUIC path can project this native pair to
    // PeerTiming. The TCP near leg would open the opportunity much earlier.
    let near_leg = PathTiming::quic(tcp.transport());
    assert_eq!(
        datagram_response_opportunity(near_leg.peer()),
        Duration::from_millis(15) + DATAGRAM_FEEDBACK_DELAY_BUDGET,
    );
    assert!(
        datagram_response_opportunity(tcp.peer()) > datagram_response_opportunity(near_leg.peer())
    );
}

#[test]
fn response_order_requires_a_faster_peer_and_a_strict_service_margin() {
    let measured = |rtt, var| DatagramResponsePrice::measured(PeerTiming::new(rtt, var)).unwrap();
    assert!(DatagramResponsePrice::measured(PeerTiming::prior(30.0, 0.0)).is_none());
    let alternate = measured(60.0, 0.0);
    // 60 + 4*(60/8) + 25 = 115 ms. At 90 ms with variation
    // of 22.5 ms, 115 + 90 exactly fills the incumbent's 205 ms.
    assert_eq!(alternate.opportunity, Duration::from_millis(115));
    assert!(!alternate.precedes(measured(90.0, 22.5)));
    assert!(alternate.precedes(measured(90.0, 23.0)));
    assert!(!alternate.precedes(measured(59.0, 300.0)));
    assert!(!alternate.precedes(measured(60.0, 300.0)));
    // Even very different retry costs cannot order overlapping
    // ordinary feedback windows. Equality preserves the live route.
    assert!(!alternate.precedes(measured(85.0, 300.0)));
    assert!(alternate.precedes(measured(86.0, 300.0)));
    assert!(alternate.precedes(measured(120.0, 0.0)));

    // For fixed observations, the two routes cannot both win. An
    // earlier strict full-turn win is still a win.
    for a in [measured(15.0, 0.0), alternate, measured(400.0, 390.0)] {
        for b in [
            measured(15.0, 9.0),
            measured(90.0, 23.0),
            measured(1800.0, 100.0),
        ] {
            if a.opportunity < b.round {
                assert!(a.precedes(b));
            }
            assert!(!(a.precedes(b) && b.precedes(a)));
        }
    }
}

#[test]
fn datagram_response_opportunity_preserves_startup_pair_and_existing_floors() {
    let prior = TransportTiming::prior(80.0, 40.0);
    let native =
        TransportTiming::from_native_or_prior(Duration::ZERO, Duration::from_secs(9), prior);
    let peer = PathTiming::quic(native).peer();
    assert!(!peer.is_observed());
    assert_eq!(peer, PeerTiming::prior(80.0, 40.0));
    assert_eq!(
        datagram_response_opportunity(peer),
        Duration::from_millis(240) + DATAGRAM_FEEDBACK_DELAY_BUDGET
    );
    assert_eq!(
        datagram_response_opportunity(PeerTiming::new(80.0, 0.0)),
        Duration::from_millis(120) + DATAGRAM_FEEDBACK_DELAY_BUDGET,
        "zero observed variation retains the existing srtt/8 floor"
    );
    assert_eq!(
        datagram_response_opportunity(PeerTiming::prior(0.0, 0.0)),
        Duration::from_millis(1) + TRANSPORT_TIMER_GRANULARITY + DATAGRAM_FEEDBACK_DELAY_BUDGET,
        "tiny pairs retain the existing 1ms SRTT and timer granularity floors"
    );
}

fn custody_timing(assignment_at: Instant) -> ReliableDataAckGapTiming {
    ReliableDataAckGapTiming {
        assignment_at,
        loss_at: Some(assignment_at + Duration::from_millis(250)),
        fallback_at: assignment_at + Duration::from_millis(350),
    }
}

#[test]
fn progressing_ordered_owner_keeps_reordered_bytes_past_both_epochs() {
    let assignment_at = Instant::now();
    let timing = custody_timing(assignment_at);
    let progress_at = assignment_at + Duration::from_millis(390);
    let custody = OrderedCarrierCustody::Progressing {
        base: Duration::from_millis(20),
        progress_at,
        grace: Duration::from_millis(60),
        lapses_at: progress_at + Duration::from_millis(350),
    };
    let now = assignment_at + Duration::from_millis(400);
    // A loaded alternate cannot beat a FIFO that confirms this range next,
    // even after the reorder threshold and the owner's age-based fallback.
    let deadline = timing.custody_deadline(Some(Duration::from_millis(150)), custody, true, now);
    assert!(deadline > now, "no repair while custody is progressing");
    assert_eq!(
        deadline,
        progress_at + Duration::from_millis(60 + 150 - 20),
        "re-evaluate when continued silence would let the alternate win",
    );
    assert_eq!(
        timing.custody_deadline(Some(Duration::from_millis(150)), custody, false, now),
        deadline,
        "without a later ACK the same custody authority applies",
    );
    assert_eq!(
        timing.custody_deadline(None, custody, true, now),
        progress_at + Duration::from_millis(350),
        "no target: only a custody lapse can change the decision",
    );
}

#[test]
fn ordered_owner_silence_or_slow_projection_restores_repair() {
    let assignment_at = Instant::now();
    let timing = custody_timing(assignment_at);
    let progress_at = assignment_at + Duration::from_millis(10);
    let slow = OrderedCarrierCustody::Progressing {
        base: Duration::from_millis(900),
        progress_at,
        grace: Duration::from_millis(40),
        lapses_at: progress_at + Duration::from_millis(350),
    };
    let early = assignment_at + Duration::from_millis(100);
    assert_eq!(
        timing.custody_deadline(Some(Duration::from_millis(150)), slow, true, early),
        timing.loss_at.unwrap(),
        "a slow owner pace still lets the faster alternate race at the loss boundary",
    );
    assert_eq!(
        timing.custody_deadline(Some(Duration::from_millis(150)), slow, false, early),
        timing.fallback_at,
        "without a later ACK the race starts at the owner fallback",
    );
    let quiet = OrderedCarrierCustody::Progressing {
        base: Duration::from_millis(20),
        progress_at,
        grace: Duration::from_millis(40),
        lapses_at: progress_at + Duration::from_millis(350),
    };
    let silent_for = assignment_at + Duration::from_millis(260);
    assert_eq!(
        timing.custody_deadline(Some(Duration::from_millis(150)), quiet, true, silent_for),
        timing.loss_at.unwrap(),
        "silence beyond the receipt grace grows the owner projection",
    );
    assert_eq!(
        timing.custody_deadline(
            Some(Duration::from_millis(150)),
            OrderedCarrierCustody::Stalled,
            true,
            early
        ),
        timing.loss_at.unwrap(),
    );
    assert_eq!(
        timing.custody_deadline(
            Some(Duration::from_millis(150)),
            OrderedCarrierCustody::Stalled,
            false,
            early
        ),
        timing.fallback_at,
        "stalled custody restores exactly the time-threshold epochs",
    );
}

#[test]
fn delivered_ordered_custody_waits_one_interval_for_its_data_ack() {
    let assignment_at = Instant::now();
    let timing = custody_timing(assignment_at);
    let now = assignment_at + Duration::from_millis(300);
    assert_eq!(
        timing.custody_deadline(
            Some(Duration::ZERO),
            OrderedCarrierCustody::Delivered,
            true,
            now
        ),
        assignment_at + Duration::from_millis(700),
    );
}

#[test]
fn custody_bulk_regime_needs_the_bulk_lane_and_waiting_source() {
    use crate::scheduler::TrafficClass;
    assert!(ordered_custody_bulk_regime(TrafficClass::Throughput, 1));
    assert!(
        !ordered_custody_bulk_regime(TrafficClass::Throughput, 0),
        "a drained source is completing"
    );
    assert!(
        !ordered_custody_bulk_regime(TrafficClass::Latency, 1 << 20),
        "interactive transfers keep their completion race"
    );
}

#[test]
fn custody_holds_repair_only_for_exact_native_owners() {
    assert!(ordered_custody_owns_repair(UnderlayProtocol::Udp));
    assert!(!ordered_custody_owns_repair(UnderlayProtocol::Tcp));
    let claimed_at = Instant::now();
    let interval = Duration::from_millis(100);
    let now = claimed_at + Duration::from_millis(50);
    assert_eq!(
        ordered_custody_hold_until(
            OrderedCarrierCustody::Delivered,
            claimed_at,
            interval,
            false,
            now
        ),
        Some(claimed_at + interval * 2),
        "delivered bytes wait one interval past the fallback"
    );
    let progressing = OrderedCarrierCustody::Progressing {
        base: Duration::from_millis(30),
        progress_at: now,
        grace: Duration::from_millis(10),
        lapses_at: now + interval,
    };
    assert_eq!(
        ordered_custody_hold_until(progressing, claimed_at, interval, true, now),
        Some(now + interval)
    );
    assert_eq!(
        ordered_custody_hold_until(progressing, claimed_at, interval, false, now),
        None,
        "outside the bulk regime the time thresholds race"
    );
    assert_eq!(
        ordered_custody_hold_until(
            OrderedCarrierCustody::Stalled,
            claimed_at,
            interval,
            true,
            now
        ),
        None
    );
}

#[test]
fn request_clock_requires_the_tcp_floor_and_a_current_loss_observation() {
    let first = Instant::now();
    let tcp = |rtt: f64| {
        let mut path = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, rtt, 1.0);
        path.set_timing(PathTiming::startup(rtt, rtt / 8.0));
        path
    };
    let timing = |path| {
        reliable_data_ack_gap_timing(Some(first), Some(UnderlayProtocol::Tcp), Some(path)).unwrap()
    };
    let early = timing(tcp(60.0));
    assert_eq!(early.fallback_at, first + TCP_MIN_RETRANSMISSION_TIMEOUT);
    assert!(early.at_tcp_fallback_floor(tcp(60.0)));
    assert!(early.at_tcp_fallback_floor(tcp(120.0)));
    assert!(
        !early.at_tcp_fallback_floor(tcp(20.0)),
        "a newly shorter loss clock must remain observable"
    );
    assert!(!timing(tcp(300.0)).at_tcp_fallback_floor(tcp(300.0)));
    assert!(!early.at_tcp_fallback_floor(PathSnapshot::new(
        PathId(1),
        UnderlayProtocol::Udp,
        60.0,
        1.0
    )));
    assert!(
        !ReliableDataAckGapTiming {
            loss_at: None,
            ..early
        }
        .at_tcp_fallback_floor(tcp(60.0))
    );
}

#[test]
fn a_silent_owner_can_fall_behind_before_ordinary_repair() {
    let now = Instant::now();
    let ms = Duration::from_millis;
    let timing = ReliableDataAckGapTiming {
        assignment_at: now - ms(40),
        loss_at: Some(now + ms(185)),
        fallback_at: now + ms(360),
    };
    let active = Some(OrderedCarrierCustody::Progressing {
        base: ms(10),
        progress_at: now,
        grace: ms(40),
        lapses_at: now + ms(400),
    });
    let assess = |at| reported_head_window(timing, None, active, active, ms(40), ms(25), at);
    assert_eq!(
        assess(now),
        Some(ReportedHeadRace::Pending {
            ready_at: now + ms(80)
        })
    );
    assert_eq!(
        assess(now + ms(80)),
        Some(ReportedHeadRace::Ready {
            expires_at: now + ms(160)
        })
    );
}

#[test]
fn a_present_startup_pair_is_distinct_from_a_missing_owner_snapshot() {
    for (underlay, missing, present_us) in [
        (UnderlayProtocol::Tcp, Duration::from_secs(1), 499_500),
        (UnderlayProtocol::Udp, Duration::from_millis(1024), 524_500),
    ] {
        let mut path = PathSnapshot::new(PathId(0), underlay, 333.0, 1_000_000.0);
        path.set_timing(PathTiming::startup(333.0, 0.0));
        assert!(!path.peer_timing().is_observed());
        assert_eq!(
            reliable_data_retransmission_interval(Some(underlay), None),
            missing
        );
        assert_eq!(
            reliable_data_retransmission_interval(Some(underlay), Some(path)),
            Duration::from_micros(present_us)
        );
    }
}

#[test]
fn checking_a_datagram_choice_leaves_one_complete_feedback_turn() {
    let ms = Duration::from_millis;
    let price = |r| DatagramResponsePrice::measured(PeerTiming::new(r, 0.)).unwrap();
    let fast = price(40.);
    let slow = price(140.);
    // A close pair is still a real choice. A volatile earlier peer
    // cannot spend more than the other peer's complete opportunity.
    assert_eq!(
        fast.validation_budget(slow, ms(1000)),
        Some(fast.opportunity)
    );
    assert_eq!(
        fast.validation_budget(price(55.), ms(1000)),
        Some(fast.opportunity)
    );
    assert_eq!(
        fast.validation_budget(fast, ms(1000)),
        Some(fast.opportunity)
    );
    let volatile = DatagramResponsePrice::measured(PeerTiming::new(30., 100.)).unwrap();
    assert_eq!(
        volatile.validation_budget(fast, ms(1000)),
        Some(fast.opportunity)
    );
    assert_eq!(slow.validation_budget(fast, ms(1000)), None);
    let at = fast.opportunity + slow.opportunity;
    assert_eq!(fast.validation_budget(slow, at), None);
    assert_eq!(
        fast.validation_budget(slow, at + ms(1)),
        Some(fast.opportunity)
    );
}
