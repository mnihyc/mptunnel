use super::*;

fn carrier_group(max: u16, members: Vec<usize>) -> Arc<ClientTcpCarrierGroups> {
    ClientTcpCarrierGroups::new(vec![ClientTcpCarrierGroup::new(
        0,
        TcpCarrierRange::new(max).expect("test TCP carrier maximum"),
        members,
    )])
}

#[test]
fn one_group_owns_at_most_one_transient_planned_successor() {
    let groups = carrier_group(2, vec![0, 1]);
    let first = groups.reserve(0).expect("first configured member");
    let second = groups.reserve(0).expect("second configured member");
    assert!(groups.reserve(0).is_none());

    let successor = groups
        .reserve_planned_replacement(0, first.path_id())
        .expect("one transient successor");
    assert_eq!(groups.occupied(0), Some(3));
    assert!(groups.has_planned_replacement_overlap(0));
    assert!(
        groups
            .reserve_planned_replacement(0, second.path_id())
            .is_none(),
        "another member in the group cannot overlap a second successor"
    );

    drop(first);
    assert_eq!(groups.occupied(0), Some(2));
    assert!(!groups.has_planned_replacement_overlap(0));
    let second_successor = groups
        .reserve_planned_replacement(0, second.path_id())
        .expect("predecessor retirement releases the group-scoped overlap");
    assert_ne!(second_successor.path_id(), successor.path_id());
    assert_ne!(second_successor.path_id(), second.path_id());
    assert!(
        groups
            .reserve_planned_replacement(0, successor.path_id())
            .is_none()
    );

    drop(second_successor);
    assert_eq!(groups.occupied(0), Some(2));
    let retried = groups
        .reserve_planned_replacement(0, second.path_id())
        .expect("failed successor also releases the group-scoped overlap");
    assert_ne!(retried.path_id(), successor.path_id());
    assert_ne!(retried.path_id(), second.path_id());
}

#[test]
fn unrelated_member_failure_cannot_release_an_active_replacement_overlap() {
    let groups = carrier_group(3, vec![0, 1, 2]);
    let predecessor = groups.reserve(0).expect("replacement predecessor");
    let sibling = groups.reserve(0).expect("stable sibling");
    let unrelated = groups.reserve(0).expect("unrelated member");
    let successor = groups
        .reserve_planned_replacement(0, predecessor.path_id())
        .expect("first group-scoped successor");
    assert_eq!(groups.occupied(0), Some(4));

    drop(unrelated);
    assert_eq!(groups.occupied(0), Some(3));
    assert!(
        groups
            .reserve_planned_replacement(0, sibling.path_id())
            .is_none(),
        "an unrelated member drop must not end predecessor/successor overlap"
    );

    drop(predecessor);
    assert_eq!(groups.occupied(0), Some(2));
    let restored = groups.reserve(0).expect("restore failed unrelated member");
    let next_successor = groups
        .reserve_planned_replacement(0, sibling.path_id())
        .expect("exact predecessor retirement ends the first overlap");
    assert_ne!(next_successor.path_id(), successor.path_id());
    assert_ne!(next_successor.path_id(), restored.path_id());
}

#[tokio::test(start_paused = true)]
async fn failed_replacement_is_deferred_by_one_complete_maintenance_interval() {
    let now = tokio::time::Instant::now();
    let interval = Duration::from_secs(300);
    let mut retry = ClientTcpMemberRetry::new(now);

    retry.defer_maintenance(now, interval);

    assert_eq!(retry.next_maintenance_at(), Some(now + interval));
    tokio::time::advance(interval - Duration::from_millis(1)).await;
    assert!(tokio::time::Instant::now() < retry.next_maintenance_at().unwrap());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        tokio::time::Instant::now(),
        retry.next_maintenance_at().unwrap()
    );
}

#[test]
fn tcp_member_retry_respects_short_default_and_long_configured_intervals() {
    for (cap_ms, first_interval) in [
        (50, &[50][..]),
        (750, &[750]),
        (1_000, &[500, 1_000]),
        (1_200, &[500, 1_200]),
        (10_000, &[500, 1_500, 3_500, 7_500, 10_000]),
        (
            90_000,
            &[500, 1_500, 3_500, 7_500, 15_500, 31_500, 63_500, 90_000],
        ),
    ] {
        let cap = Duration::from_millis(cap_ms);
        let start = tokio::time::Instant::now();
        let mut now = start;
        let mut retry = ClientTcpMemberRetry::new(start);
        for &due in first_interval {
            assert!(retry.begin_attempt(now, cap));
            now = start + Duration::from_millis(due);
            assert_eq!(retry.not_before, now);
            assert!(!retry.begin_attempt(now - Duration::from_nanos(1), cap));
        }
        for _ in 0..3 {
            assert!(retry.begin_attempt(now, cap));
            now += cap;
            assert_eq!(retry.not_before, now);
        }
    }
}

#[test]
fn short_late_and_missed_probe_intervals_do_not_create_catch_up_attempts() {
    let now = tokio::time::Instant::now();
    let interval = Duration::from_secs(10);
    for (elapsed_ms, delay_ms) in [(7_798, 2_202), (9_950, 500), (10_001, 10_000)] {
        let mut retry = ClientTcpMemberRetry::new(now);
        for t in [0, 500, 1500, 3500] {
            assert!(retry.begin_attempt(now + Duration::from_millis(t), interval));
        }
        let delayed = now + Duration::from_millis(elapsed_ms);
        assert!(retry.begin_attempt(delayed, interval));
        assert_eq!(retry.not_before, delayed + Duration::from_millis(delay_ms));
        assert!(!retry.begin_attempt(delayed, interval));
        let next = retry.not_before;
        assert!(retry.begin_attempt(next, interval));
        assert_eq!(retry.not_before, next + interval);
    }
}

#[test]
fn late_timer_does_not_skip_an_exact_fit_probe_or_create_a_burst() {
    let epoch = tokio::time::Instant::now();
    let interval = Duration::from_secs(2);
    let floor = TCP_RECONNECT_INITIAL_BACKOFF;
    for late in [Duration::from_nanos(1), Duration::from_millis(5), floor] {
        let mut retry = ClientTcpMemberRetry::new(epoch);
        assert!(retry.begin_attempt(epoch, interval));
        let woke = epoch + floor + late;
        assert!(retry.begin_attempt(woke, interval));
        assert_eq!(retry.not_before, epoch + Duration::from_millis(1_500));
        assert!(retry.not_before.saturating_duration_since(woke) >= floor);
        let last = retry.not_before + late;
        assert!(retry.begin_attempt(last, interval));
        // A launch exactly at the regular opportunity starts periodic
        // spacing. One before it must still leave the spacing floor.
        let delay = if last >= epoch + interval {
            interval
        } else {
            floor
        };
        assert_eq!(retry.not_before, last + delay);
        assert!(!retry.begin_attempt(last, interval));
    }
}

#[test]
fn observed_tcp_lifetime_resets_retry_even_without_an_intervening_tick() {
    let now = tokio::time::Instant::now();
    let mut retry = ClientTcpMemberRetry::new(now);
    let cap = Duration::from_secs(90);
    let start = TCP_RECONNECT_INITIAL_BACKOFF;
    let instance = Some(CarrierPathInstanceId::from_raw(1));
    assert!(retry.begin_attempt(now, cap));
    retry.observe_instance(instance, now, None);
    retry.observe_instance(None, now + start / 2, None);
    // A flapping member cannot spin by briefly authenticating.
    assert!(!retry.begin_attempt(now + start / 2, cap));
    let again = now + start;
    assert!(retry.begin_attempt(again, cap));
    assert_eq!(retry.not_before, again + start * 2);
    retry.observe_instance(instance, again, Some(cap));
    assert_eq!(retry.next_maintenance_at(), Some(again + cap));

    // The next event is a disconnection after the guard interval. The
    // absence of an unrelated maintenance tick must not grow the backoff.
    let disconnected = again + start * 3;
    retry.observe_instance(None, disconnected, Some(cap));
    assert_eq!(retry.next_maintenance_at(), None);
    assert!(retry.begin_attempt(disconnected, cap));
    assert_eq!(retry.not_before, disconnected + start);
    retry.observe_instance(instance, disconnected + start, None);
    assert_eq!(retry.schedule, ReconnectSchedule::Fresh);
}
