//! Acquisition pacing is separate from the decision to leave Startup.
use super::test::max_bw_epoch_sample;
use super::*;

fn controller(compensation: f64) -> Bbr3 {
    let mut config = Bbr3Config::default();
    config.loss_compensation_floor(compensation);
    let mut b = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
    b.inflight_rtt = Duration::from_millis(100);
    b.bw = 1_000_000.;
    b.max_bw = b.bw;
    b.rs = Some(max_bw_epoch_sample(Instant::now(), false));
    b.round_start = true;
    b.check_full_bw_reached();
    b
}

fn feedback(b: &mut Bbr3, inflation: u32, lost: u64, limited: bool) {
    let mut sample = max_bw_epoch_sample(Instant::now(), limited);
    sample.rtt = b.inflight_rtt * inflation;
    sample.lost = lost;
    b.rs = Some(sample);
    b.update_standing_queue_loss_floor(sample.last_packet);
    b.set_pacing_rate();
}

#[test]
fn acquisition_pacing_requires_both_observations_in_one_delivery_sample() {
    // All combinations of policy, service baseline, prior low-delay
    // observation, and the two components of the current signal.
    for mask in 0..32 {
        let yes = |bit| mask & bit != 0;
        let mut b = controller(if yes(1) { 0.2 } else { 0. });
        if !yes(2) {
            b.reset_full_bw();
        }
        let initial = b.pacing_rate;
        if yes(4) {
            feedback(&mut b, 1, 0, false);
        }
        feedback(
            &mut b,
            if yes(8) { 2 } else { 1 },
            if yes(16) { BASE_DATAGRAM_SIZE } else { 0 },
            true,
        );
        assert_eq!(
            b.startup_pace == StartupPace::Probing,
            mask == 31,
            "mask {mask}"
        );
        if mask != 31 {
            assert_eq!(b.pacing_rate, initial);
        }
        assert!(!b.full_bw_reached);
    }
    let mut b = controller(0.2);
    feedback(&mut b, 1, 0, false);
    feedback(&mut b, 1, BASE_DATAGRAM_SIZE, false);
    feedback(&mut b, 2, 0, false);
    assert!(
        b.startup_pace != StartupPace::Probing,
        "do not join unrelated pressure and loss"
    );
}

#[test]
fn interrupted_acquisition_probes_without_replaying_the_initial_rate() {
    let mut b = controller(0.2);
    feedback(&mut b, 1, 0, false);
    let before = (b.bw, b.max_bw, b.cwnd, b.full_bw, b.full_bw_count);
    let probe = b.bw * b.probe_bw_up_pacing_gain * (100. - b.pacing_margin_percent) / 100.;
    assert!(probe > b.bw && probe < b.pacing_rate);
    feedback(&mut b, 2, BASE_DATAGRAM_SIZE, true);
    assert_eq!(b.pacing_rate, probe);
    b.round_start = true;
    b.check_full_bw_reached();
    assert_eq!(before, (b.bw, b.max_bw, b.cwnd, b.full_bw, b.full_bw_count));
    assert!(!b.full_bw_reached);
    b.enter_probe_rtt();
    b.set_pacing_rate();
    assert!(b.pacing_rate < probe);
    b.exit_probe_rtt(Instant::now());
    assert_eq!(b.state, BbrState::Startup);
    b.set_pacing_rate();
    assert_eq!(b.pacing_rate, probe);
    let mut growing = b.clone();
    feedback(&mut growing, 1, 0, false);
    growing.rs.as_mut().unwrap().delivery_rate = growing.full_bw * FULL_BW_GROWTH;
    growing.round_start = true;
    growing.check_full_bw_reached();
    growing.set_pacing_rate();
    assert!(growing.startup_pace == StartupPace::Measured && growing.pacing_rate > probe);
    assert!(
        b.startup_pace == StartupPace::Probing,
        "an independent clone cannot end the original measurement"
    );

    for round in 1..=MAX_FULL_BW_COUNT {
        feedback(&mut b, 1, 0, false);
        b.round_start = true;
        b.check_full_bw_reached();
        assert_eq!(b.full_bw_reached, round == MAX_FULL_BW_COUNT);
    }
    b.check_startup_done();
    assert_eq!(b.state, BbrState::Drain);
    b.set_pacing_rate();
    assert!(b.pacing_rate < b.bw);
}

#[test]
fn startup_pressure_respects_raw_and_lower_native_pacing() {
    let mut b = controller(0.2);
    feedback(&mut b, 1, 0, false);
    feedback(&mut b, 2, BASE_DATAGRAM_SIZE, true);
    let above = b.pacing_rate;
    b.set_pacing_rate_with_gain(b.drain_pacing_gain);
    assert!(b.pacing_rate < above);
    let last = b.pacing_rate;
    b.bw = 0.;
    b.set_pacing_rate();
    assert_eq!(
        b.pacing_rate, last,
        "no zero-rate pause without a usable estimate"
    );
    b.bw = b.max_bw;
    b.reset_full_bw();
    b.set_pacing_rate();
    assert!(b.pacing_rate > above);
    let mut raw = controller(0.);
    feedback(&mut raw, 1, 0, false);
    let initial = raw.pacing_rate;
    feedback(&mut raw, 2, BASE_DATAGRAM_SIZE, true);
    assert_eq!(raw.pacing_rate, initial);
}

#[test]
fn handshake_and_idle_feedback_cannot_set_the_first_data_pace() {
    for space in [SpaceId::Initial, SpaceId::Handshake] {
        let mut b = controller(0.20);
        b.reset_full_bw();
        let initial = b.pacing_rate;
        let mut setup = max_bw_epoch_sample(Instant::now(), false);
        setup.last_packet.space = space;
        setup.delivery_rate = BASE_DATAGRAM_SIZE as f64 / setup.rtt.as_secs_f64();
        b.max_bw = setup.delivery_rate;
        b.bw = b.max_bw;
        b.rs = Some(setup);
        b.round_start = true;
        b.check_full_bw_reached();
        assert!(b.full_bw > 0.);
        feedback(&mut b, 1, 0, true);
        feedback(&mut b, 2, BASE_DATAGRAM_SIZE, true);
        assert_eq!(b.startup_pace, StartupPace::Initial);
        assert_eq!(b.pacing_rate, initial);
        feedback(&mut b, 1, 0, false);
        b.check_full_bw_reached();
        assert_eq!(b.startup_pace, StartupPace::Measured);
        let mut invalid = max_bw_epoch_sample(Instant::now(), true);
        invalid.delivery_rate = 0.;
        invalid.rtt *= 2;
        invalid.lost = BASE_DATAGRAM_SIZE;
        b.rs = Some(invalid);
        b.update_standing_queue_loss_floor(invalid.last_packet);
        assert_eq!(b.startup_pace, StartupPace::Measured);
        feedback(&mut b, 2, BASE_DATAGRAM_SIZE, true);
        assert_eq!(b.startup_pace, StartupPace::Probing);
        let measured = b.pacing_rate;
        b.enter_loss_journal_raw_only();
        assert_eq!(b.startup_pace, StartupPace::Initial);
        assert_eq!(
            b.pacing_rate, measured,
            "no fabricated send from journal exhaustion"
        );
        b.set_pacing_rate();
        assert!(
            b.pacing_rate > measured,
            "resume raw Startup on the next control update"
        );
    }
}

#[test]
fn acquisition_feedback_preserves_controller_batch_order() {
    let now = Instant::now();
    let mtu = BASE_DATAGRAM_SIZE;
    let rtt = Duration::from_millis(100);
    let estimator = RttEstimator::new(rtt);
    let data = SpaceId::Data;
    for limited in [true, false] {
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.20);
        let mut b = Bbr3::new(Arc::new(config), mtu as u16);
        let initial = b.pacing_rate;
        let send = |b: &mut Bbr3, at, space, pn, i, limited| {
            let _ = <Bbr3 as Controller>::on_packet_sent(
                b,
                at,
                mtu as u16,
                i * mtu,
                pn,
                space,
                limited,
            );
        };
        send(&mut b, now, SpaceId::Initial, 0, 0, false);
        b.on_ack(now + rtt, now, mtu, 0, SpaceId::Initial, false, &estimator);
        b.on_end_acks(now + rtt, 0, false, Some(0), SpaceId::Initial);
        assert!(b.full_bw > 0.);
        assert_eq!(b.startup_pace, StartupPace::Initial);

        // A low-delay Data flight. Only the backlogged variant can
        // replace the handshake baseline with measured Data service.
        let first = now + rtt * 2;
        for i in 0..4 {
            send(&mut b, first, data, i, i, limited);
        }
        for i in 0..4 {
            b.on_ack(first + rtt, first, mtu, i, data, limited, &estimator);
        }
        b.on_end_acks(first + rtt, 0, false, Some(3), data);
        assert_eq!(b.startup_pace == StartupPace::Measured, !limited);
        assert_eq!(b.pacing_rate, initial);

        // Deliver 5-7, declare 4 lost after the ACK batch, then receive
        // the delayed final ACK. Only the latter can see both observations.
        let next = first + rtt * 2;
        for i in 0..5 {
            send(&mut b, next, data, i + 4, i, true);
        }
        for i in 5..=7 {
            b.on_ack(next + rtt, next, mtu, i, data, true, &estimator);
        }
        b.on_end_acks(next + rtt, 2 * mtu, true, Some(7), data);
        let _ = b.on_packet_lost(mtu as u16, 4, data, next + rtt);
        b.on_congestion_event(next + rtt, next, false, false, mtu, 4, data);
        assert_eq!(b.pacing_rate, initial);
        let last = next + rtt * 2;
        b.on_ack(last, next, mtu, 8, data, true, &estimator);
        assert_eq!(b.pacing_rate, initial);
        b.on_end_acks(last, 0, true, Some(8), data);
        assert!(!b.full_bw_reached);
        assert_eq!(b.state, BbrState::Startup);
        assert_eq!(b.startup_pace == StartupPace::Probing, !limited);
        if limited {
            assert_eq!(b.pacing_rate, initial);
        } else {
            assert!(b.bw < b.pacing_rate && b.pacing_rate < initial);
        }
    }
}
