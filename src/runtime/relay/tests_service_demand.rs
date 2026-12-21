use super::*;

#[test]
fn only_positive_work_pays_for_a_slot_and_pending_attempts_already_own_one() {
    let q = min_reliable_service_quantum_bytes(crate::mux::MuxLimits::default());
    for units in 1..16 {
        let needed = (q * units) as u64;
        assert_eq!(remaining(needed - 1, q, 1, units - 1), 0);
        assert_eq!(remaining(needed, q, 1, units - 1), 1);
        assert_eq!(remaining(needed, q, units, 0), 1);
        assert_eq!(remaining(needed, q, units, 1), 0);
        assert_eq!(remaining(0, q, units, 0), 0);
    }
    assert_eq!(remaining(u64::MAX, 1, 1, usize::MAX), 0);
}

#[test]
fn old_work_retains_one_original_deadline_across_polls_and_a_slower_successor() {
    let t = Instant::now();
    let turn = Duration::from_millis(100);
    let mut work = Activity::default();
    work.record(t, turn, 500);
    work.record(t + turn / 2, turn * 2, 500);
    work.record(t + turn, turn * 10, 0);
    assert_eq!(work.recent(t + turn), 1000);
    let next = t + turn * 2;
    work.record(next - Duration::from_nanos(1), turn * 10, 1);
    assert_eq!(work.recent(next - Duration::from_nanos(1)), 1000);
    assert_eq!(work.recent(next), 1);
    work.record(next + turn * 20, turn, 0);
    assert_eq!(work.recent(next + turn * 20), 0);
    work.record(next + turn * 20, turn, 7);
    assert_eq!(work.recent(next + turn * 20), 7);
}

#[test]
fn recent_service_does_not_count_twice_or_survive_a_third_turn() {
    let at = Instant::now();
    let turn = Duration::from_millis(50);
    let mut w = Activity::default();
    w.record(at, turn, 20);
    w.record(at + turn, turn, 10);
    assert_eq!(w.recent(at + turn), 20);
    w.record(at + turn * 2, turn, 8);
    assert_eq!(w.recent(at + turn * 2), 10);
    w.record(at + turn * 2 + turn / 3, turn, 40);
    assert_eq!(w.recent(at + turn * 2 + turn / 3), 48);
    assert_eq!(w.recent(at + turn * 4), 0);
}

#[test]
fn ordinary_work_is_current_even_if_the_priority_epoch_keeps_restarting() {
    let q = min_reliable_service_quantum_bytes(crate::mux::MuxLimits::default());
    let initial = crate::model::capacity::PATH_OPEN_SCORE_BYTES as u64;
    let mut discovery = OrdinaryDiscovery::default();
    let period = Duration::from_millis(100);
    let at = Instant::now();
    let mut update = |t, delta, received, active| {
        discovery.response.record(t, period, delta);
        discovery.has_response_work(t, period, delta, received, active, q)
    };
    let charged = initial + q as u64;
    assert!(!update(at, initial - 1, initial - 1, initial - 1));
    assert!(
        !update(at + period, 0, initial - 1, 0),
        "polling is not progress"
    );
    assert!(
        !update(at + period * 2, q as u64, charged - 1, q as u64),
        "protect the complete first flight"
    );
    assert!(update(at + period * 2, 1, charged, q as u64 + 1));
    assert!(
        !update(at + period * 4, 1, charged + 1, 1),
        "old bytes cannot carry a tiny renewal"
    );
    assert!(
        update(at + period * 6, q as u64, charged + 1 + q as u64, q as u64),
        "a new unit on a slow service is sufficient"
    );
    assert!(
        !update(at + period * 6, 1, charged + 2 + q as u64, 1),
        "a shorter priority epoch can also reject old work"
    );
}
#[test]
fn response_discovery_cannot_spend_a_previous_turn_or_the_initial_clock() {
    let q = min_reliable_service_quantum_bytes(crate::mux::MuxLimits::default());
    let n = (crate::model::capacity::PATH_OPEN_SCORE_BYTES + q) as u64;
    let mut d = OrdinaryDiscovery::default();
    let period = Duration::from_millis(100);
    let at = Instant::now();
    d.response.record(at, period, n);
    assert!(!d.has_response_work(at, period, n, n, n, q));
    d.response.record(at + period, period, 1);
    assert!(!d.has_response_work(at + period, period, 1, n + 1, n + 1, q));
    assert!(!d.has_response_work(at + period, period, 0, n + 1, n + 1, q));
}
