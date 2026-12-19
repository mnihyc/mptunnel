use super::super::ack_clock::{
    reliable_data_ack_rate_coverage_floor_bytes,
    reliable_request_ack_clock_measurement_target_bytes,
};
use super::super::capacity::PATH_OPEN_SCORE_BYTES;
use super::*;
use crate::mux::MuxLimits;
use crate::protocol::UnderlayProtocol;
use std::time::{Duration, Instant};

#[test]
fn request_product_rate_epoch_has_one_frozen_half_open_authority_interval() {
    let observed_at = Instant::now();
    let horizon = Duration::from_millis(750);
    let epoch = RequestProductRateEpoch::new(500_000_000.0, 10, observed_at, horizon)
        .expect("valid Product epoch");

    assert_eq!(epoch.observed_at, observed_at);
    assert_eq!(epoch.expires_at, observed_at + horizon);
    assert_eq!(epoch.fresh_rate_at(observed_at), Some(500_000_000.0));
    assert_eq!(
        epoch.fresh_rate_at(epoch.expires_at - Duration::from_nanos(1)),
        Some(500_000_000.0)
    );
    assert_eq!(epoch.fresh_rate_at(epoch.expires_at), None);
    assert_eq!(
        RequestProductRateEpoch::new(f64::NAN, 1, observed_at, horizon),
        None
    );
    assert_eq!(
        RequestProductRateEpoch::new(0.0, 1, observed_at, horizon),
        None
    );
}

#[test]
fn request_rate_coverage_uses_transport_evidence_requirements() {
    let mux_limits = MuxLimits::default();
    let tcp_measurement_target = reliable_request_ack_clock_measurement_target_bytes(mux_limits);

    assert_eq!(
        request_path_rate_coverage_floor_bytes(UnderlayProtocol::Tcp, None, mux_limits),
        reliable_data_ack_rate_coverage_floor_bytes(mux_limits)
    );
    assert_eq!(
        request_path_rate_coverage_floor_bytes(
            UnderlayProtocol::Tcp,
            Some(tcp_measurement_target),
            mux_limits,
        ),
        tcp_measurement_target
    );
    assert_eq!(
        request_path_rate_coverage_floor_bytes(
            UnderlayProtocol::Udp,
            Some(tcp_measurement_target),
            mux_limits,
        ),
        PATH_OPEN_SCORE_BYTES as u64
    );
}

#[test]
fn exact_path_provenance_counts_attributed_bytes_before_rate_coverage() {
    let started = Instant::now();
    let provenance_bytes = PATH_OPEN_SCORE_BYTES as u64;
    let rate_coverage_bytes = provenance_bytes * 2;
    let mut evidence = RequestPathRateEvidence::new(started);

    assert!(!evidence.has_exact_path_provenance());
    assert!(matches!(
        evidence.observe(
            provenance_bytes - 1,
            started,
            started,
            started + Duration::from_millis(10),
            rate_coverage_bytes,
            true,
        ),
        RequestPathRateEvidenceUpdate::Pending
    ));
    assert!(!evidence.has_exact_path_provenance());

    assert!(matches!(
        evidence.observe(
            1,
            started,
            started,
            started + Duration::from_millis(20),
            rate_coverage_bytes,
            true,
        ),
        RequestPathRateEvidenceUpdate::Pending
    ));
    assert!(evidence.has_exact_path_provenance());
}

#[test]
fn request_rate_samples_use_causal_ack_windows_and_the_slower_clock() {
    let started = Instant::now();
    let bytes = PATH_OPEN_SCORE_BYTES as u64;
    let first_acked_at = started + Duration::from_millis(100);
    let mut evidence = RequestPathRateEvidence::new(started);

    let first = match evidence.observe(bytes, started, started, first_acked_at, bytes, true) {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: true,
        } => sample,
        _ => panic!("the first covered ACK window must produce a path-rate sample"),
    };
    assert_eq!(first.elapsed(), Duration::from_millis(100));

    let second = match evidence.observe(
        bytes,
        first_acked_at,
        started + Duration::from_millis(140),
        started + Duration::from_millis(141),
        bytes,
        true,
    ) {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => sample,
        _ => panic!("a causal post-ACK window must produce a path-rate sample"),
    };
    assert_eq!(second.elapsed(), Duration::from_millis(41));
    assert_eq!(second.rate_bps(), bytes as f64 * 8.0 / 0.041);

    assert!(matches!(
        evidence.observe(
            bytes,
            started + Duration::from_millis(130),
            started + Duration::from_millis(150),
            started + Duration::from_millis(200),
            bytes,
            true,
        ),
        RequestPathRateEvidenceUpdate::Proven { sample: None, .. }
    ));
}

#[test]
fn request_rate_evidence_continuous_pipelined_uploads_do_not_self_poison() {
    let started = Instant::now();
    let floor = 256 * 1024u64;
    let chunk = 64 * 1024u64;
    let mut evidence = RequestPathRateEvidence::new(started);

    // Window 1: 4 x 64 KiB sent at t=0..15ms, ACKed at t=32..52ms -> emits sample 1
    // with boundary = 52ms.
    for i in 0..3u64 {
        assert!(matches!(
            evidence.observe(
                chunk,
                started + Duration::from_millis(i * 5),
                started + Duration::from_millis(i * 5),
                started + Duration::from_millis(32 + i * 5),
                floor,
                true,
            ),
            RequestPathRateEvidenceUpdate::Pending
        ));
    }
    let w1 = evidence.observe(
        chunk,
        started + Duration::from_millis(15),
        started + Duration::from_millis(15),
        started + Duration::from_millis(52),
        floor,
        true,
    );
    assert!(matches!(
        w1,
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(_),
            first_window: true
        }
    ));

    // Continuous pipelining: bytes sent at t=20..45ms (< 52ms boundary) drain
    // via ACKs at t=55..80ms. They must NOT poison `pending_first_sent_at` or
    // advance `previous_window_acked_at` past the frames sent at t=52..72ms.
    for i in 0..6u64 {
        let res = evidence.observe(
            chunk,
            started + Duration::from_millis(20 + i * 5),
            started + Duration::from_millis(20 + i * 5),
            started + Duration::from_millis(55 + i * 5),
            floor,
            true,
        );
        assert!(matches!(res, RequestPathRateEvidenceUpdate::Pending));
    }

    // Now post-boundary frames sent at t=55..70ms (>= 52ms) arrive at t=85..100ms
    // and MUST emit a fresh causal Window 2 rate sample.
    for i in 0..3u64 {
        assert!(matches!(
            evidence.observe(
                chunk,
                started + Duration::from_millis(55 + i * 5),
                started + Duration::from_millis(55 + i * 5),
                started + Duration::from_millis(85 + i * 5),
                floor,
                true,
            ),
            RequestPathRateEvidenceUpdate::Pending
        ));
    }
    let w2 = evidence.observe(
        chunk,
        started + Duration::from_millis(70),
        started + Duration::from_millis(70),
        started + Duration::from_millis(100),
        floor,
        true,
    );
    match w2 {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => {
            // Total bytes delivered during [52ms, 100ms]: 6 pre-boundary chunks
            // + 4 post-boundary chunks = 10 * 64 KiB = 640 KiB, spanning 48 ms
            // ACK-to-ACK and 50 ms send elapsed -> exact 104.86 Mbps pipeline rate.
            assert_eq!(sample.bytes(), 10 * chunk);
            assert_eq!(sample.elapsed(), Duration::from_millis(50));
            assert!((sample.rate_bps() - 104_857_600.0).abs() < 1_000.0);
        }
        _ => {
            panic!("continuous pipelined upload must emit fresh post-boundary Window 2 rate sample")
        }
    }
}

#[test]
fn request_rate_evidence_loss_repair_and_burst_cannot_inflate_above_causal_bound() {
    let started = Instant::now();
    let chunk = 64 * 1024u64;

    // Case 1 (UDP/QUIC): pre-boundary frame P repaired at t=200.0ms immediately
    // before post-boundary frame Q (sent at t=52ms) delivered at t=200.1ms.
    // Must never compute ack_elapsed=0.1ms -> 524 Mbps.
    let udp_floor = PATH_OPEN_SCORE_BYTES as u64;
    let mut udp_ev = RequestPathRateEvidence::new(started);
    let _ = udp_ev.observe(
        chunk,
        started,
        started,
        started + Duration::from_millis(52),
        udp_floor,
        true,
    );
    let _ = udp_ev.observe(
        chunk,
        started + Duration::from_millis(51),
        started + Duration::from_millis(51),
        started + Duration::from_millis(200),
        udp_floor,
        true,
    );
    let udp_w2 = udp_ev.observe(
        chunk,
        started + Duration::from_millis(52),
        started + Duration::from_millis(52),
        started + Duration::from_micros(200_100),
        udp_floor,
        true,
    );
    match udp_w2 {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => {
            assert_eq!(sample.elapsed(), Duration::from_micros(148_100));
            assert!(
                sample.rate_bps() < 10_000_000.0,
                "loss-repaired UDP window must stay bounded by causal RTT elapsed, got {}",
                sample.rate_bps()
            );
        }
        _ => panic!("expected causal post-boundary UDP sample"),
    }

    // Case 2 (TCP): 8 x 64 KiB socket-buffer burst (sent at t=52.0..52.2ms)
    // delivered immediately behind repaired pre-boundary frame P at t=370.0..370.1ms.
    // Must never compute ack_elapsed=0.1ms / send_elapsed=0.2ms -> 4.19 Gbps.
    let tcp_floor = 512 * 1024u64;
    let mut tcp_ev = RequestPathRateEvidence::new(started);
    let _ = tcp_ev.observe(
        tcp_floor,
        started,
        started + Duration::from_millis(20),
        started + Duration::from_millis(52),
        tcp_floor,
        true,
    );
    let _ = tcp_ev.observe(
        chunk,
        started + Duration::from_micros(51_900),
        started + Duration::from_micros(51_900),
        started + Duration::from_millis(370),
        tcp_floor,
        true,
    );
    let tcp_w2 = tcp_ev.observe(
        tcp_floor,
        started + Duration::from_millis(52),
        started + Duration::from_micros(52_200),
        started + Duration::from_micros(370_100),
        tcp_floor,
        true,
    );
    match tcp_w2 {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => {
            assert_eq!(sample.elapsed(), Duration::from_micros(318_100));
            assert!(
                sample.rate_bps() < 20_000_000.0,
                "loss-repaired TCP burst must stay bounded by causal RTT elapsed, got {}",
                sample.rate_bps()
            );
        }
        _ => panic!("expected causal post-boundary TCP sample"),
    }

    // Case 3 (Idle gap): after a 10 s idle gap with no pre-boundary ACKs, the
    // first post-idle flight uses its send start (keeping elapsed >= RTT without
    // charging the 10 s idle silence).
    let mut idle_ev = RequestPathRateEvidence::new(started);
    let _ = idle_ev.observe(
        chunk,
        started,
        started,
        started + Duration::from_millis(40),
        chunk,
        true,
    );
    let idle_w2 = idle_ev.observe(
        chunk,
        started + Duration::from_secs(10),
        started + Duration::from_secs(10) + Duration::from_millis(5),
        started + Duration::from_secs(10) + Duration::from_millis(45),
        chunk,
        true,
    );
    match idle_w2 {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => {
            assert_eq!(sample.elapsed(), Duration::from_millis(45));
        }
        _ => panic!("expected post-idle causal sample"),
    }

    // Case 4 (Trailing pre-boundary ACK before idle gap — short AND multi-minute
    // past expired epoch): trailing pre-boundary frames draining after window 1
    // finishes MUST NOT poison a subsequent burst sent after an idle gap, even
    // when `seed_successor_epoch_boundary` already ran for that expired epoch.
    let mut trailing_ev = RequestPathRateEvidence::new(started);
    let _ = trailing_ev.observe(
        chunk,
        started,
        started,
        started + Duration::from_millis(40),
        chunk,
        true,
    );
    // Trailing pipelined frame sent at t=10ms (< boundary 40ms), ACKed at t=50ms.
    let trailing_pre = trailing_ev.observe(
        chunk / 2,
        started + Duration::from_millis(10),
        started + Duration::from_millis(10),
        started + Duration::from_millis(50),
        chunk,
        true,
    );
    assert!(matches!(
        trailing_pre,
        RequestPathRateEvidenceUpdate::Pending
    ));
    // Short 500 ms idle gap (< 3*PTO), then Burst 2 sent at t=550ms, ACKed at t=590ms.
    let burst2 = trailing_ev.observe(
        chunk,
        started + Duration::from_millis(550),
        started + Duration::from_millis(550),
        started + Duration::from_millis(590),
        chunk,
        true,
    );
    match burst2 {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => {
            assert_eq!(sample.bytes(), chunk);
            assert_eq!(
                sample.elapsed(),
                Duration::from_millis(40),
                "trailing pre-boundary ACK before 500 ms idle gap must not charge idle time into Burst 2"
            );
        }
        _ => panic!("expected clean post-idle Burst 2 sample"),
    }

    // Multi-minute (60 s) idle gap after `seed_successor_epoch_boundary` + trailing ACK:
    let expired_epoch = RequestProductRateEpoch::new(
        100_000_000.0,
        4,
        started + Duration::from_millis(590),
        Duration::from_secs(1),
    )
    .expect("epoch");
    trailing_ev.seed_successor_epoch_boundary(expired_epoch);
    // Trailing frame sent before expires_at (1590ms) arrives at 1610ms.
    let _ = trailing_ev.observe(
        chunk / 2,
        started + Duration::from_millis(1500),
        started + Duration::from_millis(1500),
        started + Duration::from_millis(1610),
        chunk,
        true,
    );
    // Repeated `seed_successor_epoch_boundary` with same expired epoch is a no-op;
    // 60 s later, Burst 3 starts at t=61_610ms and ACKs at t=61_650ms.
    trailing_ev.seed_successor_epoch_boundary(expired_epoch);
    let burst3 = trailing_ev.observe(
        chunk,
        started + Duration::from_millis(61_610),
        started + Duration::from_millis(61_610),
        started + Duration::from_millis(61_650),
        chunk,
        true,
    );
    match burst3 {
        RequestPathRateEvidenceUpdate::Proven {
            sample: Some(sample),
            first_window: false,
        } => {
            assert_eq!(sample.bytes(), chunk);
            assert_eq!(
                sample.elapsed(),
                Duration::from_millis(40),
                "60 s idle gap after trailing ACK must not poison Burst 3 rate"
            );
        }
        _ => panic!("expected clean post-60s-idle Burst 3 sample"),
    }
}
