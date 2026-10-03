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
