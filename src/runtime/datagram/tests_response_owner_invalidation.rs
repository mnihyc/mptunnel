//! Real owner/readiness/source fixtures for causal invalidation and ACK custody.
use super::*;

async fn drain_bounded(owner: &mut ResponseOwner, guard: usize) -> usize {
    for visits in 0..guard {
        if !owner_turn(owner).await {
            return visits;
        }
    }
    panic!("finite fixture work did not park");
}

async fn finish_ack(owner: &mut ResponseOwner) {
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if !owner.has_maintenance() {
            return;
        }
        assert!(owner_turn(owner).await);
    }
    panic!("one bounded ACK item did not finish");
}

#[tokio::test(start_paused = true)]
async fn unrelated_real_acks_do_not_rescan_parked_singleton_cache() {
    for retained in [1_u64, 256] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 2);
        // One additional slot holds the independently acknowledged live row.
        let limits = MuxLimits {
            max_datagram_response_cache_entries: retained as usize + 1,
            ..MuxLimits::default()
        };
        let mut owner = ResponseOwner::new(scope.flow.clone(), limits);
        owner.attach(a.route.clone()).unwrap();
        let deadline = Instant::now() + OWNER_LIFETIME;
        for id in 0..retained {
            owner_insert(&mut owner, id, deadline);
            owner_drain(&mut owner).await;
            let mut guard = owner_take(&mut a, id, deadline);
            assert!(guard.try_start(deadline));
            guard.admitted();
            owner_drain(&mut owner).await;
        }
        let due = owner.next_wake().unwrap();
        assert!(due < deadline);
        tokio::time::advance(due.saturating_duration_since(Instant::now())).await;
        // Each row has one route and two policy tiers; this guard allows the
        // finite timer/candidate work, not a production work threshold.
        drain_bounded(&mut owner, 32 * (retained as usize + 4)).await;
        assert!(
            owner
                .responses
                .values()
                .all(|r| !r.ledger.ready(Instant::now()) && !r.cursor.active)
        );
        assert_eq!(owner.source_witnesses, 0);
        assert!(owner.fanout.is_none());
        let epoch = owner.epoch;
        for id in retained..retained + 8 {
            owner_insert(&mut owner, id, deadline);
            assert!(drain_bounded(&mut owner, 32).await < 32);
            let mut guard = owner_take(&mut a, id, deadline);
            assert!(guard.try_start(deadline));
            guard.admitted();
            drain_bounded(&mut owner, 32).await;
            owner
                .acknowledge(
                    a.route.response_feedback_source(),
                    vec![OffsetRange {
                        start: id,
                        end: id + 1,
                    }],
                )
                .unwrap();
            finish_ack(&mut owner).await;
            assert_eq!(
                owner.epoch, epoch,
                "ACK of another ID is not source progress"
            );
            assert!(
                owner.fanout.is_none(),
                "no cache-wide invalidation from feedback alone"
            );
            owner.service_between_ack_items().await.unwrap();
            let work = drain_bounded(&mut owner, 32).await;
            assert!(
                work < 32,
                "ACK work stays independent of retained cache size"
            );
            assert_eq!(owner.retained.len(), retained as usize);
            assert!(
                owner
                    .responses
                    .range(..retained)
                    .all(|(_, r)| r.ledger.possible_emissions() == 1
                        && !r.ledger.ready(Instant::now())
                        && !r.cursor.active)
            );
            owner_empty(&mut a);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn final_ack_preserves_all_original_response_ready_keys() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 2);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    owner_drain(&mut owner).await;
    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 0, deadline);
    owner_insert(&mut owner, 1, deadline);
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange {
                start: 100,
                end: 101,
            }],
        )
        .unwrap();
    finish_ack(&mut owner).await;
    for id in [0, 1] {
        assert!(
            owner
                .response_ready
                .contains(&owner.responses[&id].membership),
            "ACK never consumed this ready custody"
        );
    }
    owner_empty(&mut a);
    owner.service_between_ack_items().await.unwrap();
    owner_drain(&mut owner).await; // No further ACK, source change or target input.
    for id in [0, 1] {
        let mut guard = owner_take(&mut a, id, deadline);
        assert!(guard.try_start(deadline));
        guard.admitted();
    }
    owner_drain(&mut owner).await;
    assert!(
        owner
            .responses
            .values()
            .all(|r| r.ledger.possible_emissions() == 1)
    );
}

#[tokio::test(start_paused = true)]
async fn acked_shared_witness_rediscovers_unlinked_product_contender() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let authority = a.route.clone();
    let held = authority
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_insert(&mut owner, 1, deadline);
    owner_drain(&mut owner).await;
    let witness = owner
        .queues
        .values()
        .next()
        .unwrap()
        .witness
        .unwrap()
        .response;
    let survivor = 1 - witness;
    assert!(
        owner.responses[&survivor].links.is_empty(),
        "shared waiter has no per-contender backlink"
    );
    assert!(!owner.responses[&survivor].ledger.ready(Instant::now()));
    let epoch = owner.epoch;
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange {
                start: witness,
                end: witness + 1,
            }],
        )
        .unwrap();
    finish_ack(&mut owner).await;
    assert!(
        owner.epoch > epoch,
        "actual suppressed shared demand requires discovery"
    );
    assert_eq!(owner.source_witnesses, 0);
    drop(held);
    owner.service_between_ack_items().await.unwrap();
    owner_drain(&mut owner).await;
    let mut guard = owner_take(&mut a, survivor, deadline);
    assert!(guard.try_start(deadline));
    guard.admitted();
    owner_drain(&mut owner).await;
    assert!(!owner.responses.contains_key(&witness));
    assert_eq!(owner.responses[&survivor].ledger.possible_emissions(), 1);
}

#[tokio::test(start_paused = true)]
async fn continuous_ack_and_structural_work_do_not_strand_retired_ready_rows() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let b = owner_route(&scope, 2, PathUsage::Backup, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    owner.attach(b.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    for id in 0..8 {
        owner_insert(&mut owner, id, deadline);
        owner_drain(&mut owner).await;
        let mut guard = owner_take(&mut a, id, deadline);
        assert!(guard.try_start(deadline));
        guard.admitted();
        owner_drain(&mut owner).await;
    }
    let structural = owner.routes[&owner.route_index[&b.route.attachment_key()]].structural;
    let before = owner.structurals[&structural].cursor.clone();
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange { start: 0, end: 8 }],
        )
        .unwrap();
    finish_ack(&mut owner).await;
    assert!(owner.retained.is_empty());
    assert!(!owner.responses.is_empty());
    for turn in 0..OWNER_FIXTURE_TURN_LIMIT {
        let usage = if turn % 2 == 0 {
            PathUsage::Available
        } else {
            PathUsage::Backup
        };
        scope
            .port
            .record_peer_path_usage(&b._registration, turn as u64 + 2, usage);
        owner
            .acknowledge(
                a.route.response_feedback_source(),
                vec![OffsetRange {
                    start: 100,
                    end: 101,
                }],
            )
            .unwrap();
        finish_ack(&mut owner).await; // Actual queued source keys remain eligible.
        owner.service_between_ack_items().await.unwrap(); // No ordinary drain.
        if owner.responses.is_empty() {
            break;
        }
    }
    assert!(
        owner.responses.is_empty(),
        "retiring cleanup has deterministic service under ACK load"
    );
    assert!(owner.can_receive_response());
    assert_ne!(
        owner.structurals[&structural].cursor, before,
        "actual queued source events progressed during ACK"
    );
    owner_empty(&mut a);
}

#[tokio::test(start_paused = true)]
async fn exact_due_response_releases_payload_while_ack_still_held() {
    let scope = owner_scope();
    let a = owner_route(&scope, 1, PathUsage::Available, 1);
    a._registration
        .set_state(crate::protocol::PeerPathState::Failed);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + Duration::from_millis(10);
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![
                OffsetRange {
                    start: 100,
                    end: 101
                };
                8
            ],
        )
        .unwrap();
    tokio::time::advance(Duration::from_millis(10)).await;
    assert!(owner_turn(&mut owner).await);
    assert!(owner.has_maintenance(), "the ACK item has not completed");
    assert!(!owner.retained.contains(&0));
    assert_eq!(owner.response_bytes, 0);
    assert!(
        owner
            .responses
            .get(&0)
            .is_none_or(|r| r.ledger.payload().is_none())
    );
    owner_drain(&mut owner).await;
    assert!(owner.responses.is_empty());
}

#[tokio::test(start_paused = true)]
async fn structural_observer_belongs_to_attachment_across_empty_response_epochs() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut b = owner_route(&scope, 2, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    owner.attach(b.route.clone()).unwrap();
    owner_drain(&mut owner).await;
    let structural = owner.routes[&owner.route_index[&a.route.attachment_key()]].structural;
    let wait_address = owner.structurals[&structural]
        .wait
        .as_ref()
        .unwrap()
        .as_ref()
        .get_ref() as *const _ as *const ();
    let deadline = Instant::now() + OWNER_LIFETIME;
    for id in 0..3 {
        owner_insert(&mut owner, id, deadline);
        owner_drain(&mut owner).await;
        let mut guard = owner_take(&mut a, id, deadline);
        assert!(guard.try_start(deadline));
        guard.admitted();
        owner_drain(&mut owner).await;
        owner
            .acknowledge(
                a.route.response_feedback_source(),
                vec![OffsetRange {
                    start: id,
                    end: id + 1,
                }],
            )
            .unwrap();
        owner_drain(&mut owner).await;
        assert!(owner.responses.is_empty());
        assert!(owner.source_sweep.is_none());
        assert_eq!(
            owner.structurals[&structural]
                .wait
                .as_ref()
                .unwrap()
                .as_ref()
                .get_ref() as *const _ as *const (),
            wait_address
        );
    }
    let cursor = owner.structurals[&structural].cursor.clone();
    a._registration
        .set_state(crate::protocol::PeerPathState::Failed);
    assert!(
        owner
            .ready
            .contains(&owner.structurals[&structural].membership)
    );
    owner_drain(&mut owner).await;
    assert_ne!(owner.structurals[&structural].cursor, cursor);
    owner_insert(&mut owner, 3, deadline);
    owner_drain(&mut owner).await;
    let mut guard = owner_take(&mut b, 3, deadline);
    assert!(guard.try_start(deadline));
    guard.admitted();
    owner_drain(&mut owner).await;
    owner
        .acknowledge(
            b.route.response_feedback_source(),
            vec![OffsetRange { start: 3, end: 4 }],
        )
        .unwrap();
    owner_drain(&mut owner).await;
    let attachment_key = a.route.attachment_key();
    let late = owner.structurals[&structural].membership.handle().clone();
    drop(a._registration); // Attachment/queue remain owned by this fixture.
    owner_drain(&mut owner).await;
    assert!(!owner.route_index.contains_key(&attachment_key));
    assert!(!owner.structurals.contains_key(&structural));
    let source_queue = Arc::downgrade(&owner.ready);
    let response_queue = Arc::downgrade(&owner.response_ready);
    drop(owner);
    late.schedule();
    assert!(source_queue.upgrade().is_none());
    assert!(response_queue.upgrade().is_none());
    assert!(
        b.route.is_live(),
        "parked observers did not own native registration retirement"
    );
}

#[tokio::test(start_paused = true)]
async fn timer_handoff_before_ack_keeps_exact_expiry_armed() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    let mut guard = owner_take(&mut a, 0, deadline);
    assert!(guard.try_start(deadline));
    guard.admitted();
    owner_drain(&mut owner).await;

    let opportunity = owner.next_wake().unwrap();
    assert!(opportunity < deadline);
    tokio::time::advance(opportunity.saturating_duration_since(Instant::now())).await;
    assert!(owner_turn(&mut owner).await); // Exactly the timer visit, outside ACK.
    assert!(owner.ack.is_none());
    assert_eq!(owner.responses[&0].timer, Some(deadline));
    assert_eq!(owner.next_wake(), Some(deadline));
    assert!(
        owner
            .response_ready
            .contains(&owner.responses[&0].membership)
    );

    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![
                OffsetRange {
                    start: 100,
                    end: 101
                };
                8
            ],
        )
        .unwrap();
    tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
    assert!(owner_turn(&mut owner).await); // Exact expiry despite the gated key.
    assert!(owner.has_maintenance());
    assert!(!owner.retained.contains(&0));
    assert_eq!(owner.response_bytes, 0);
    assert!(
        owner
            .responses
            .get(&0)
            .is_none_or(|row| row.ledger.payload().is_none())
    );
    owner_empty(&mut a);
    owner_drain(&mut owner).await;
    assert!(owner.responses.is_empty());
}
