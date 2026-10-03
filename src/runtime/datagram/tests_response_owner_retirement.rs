//! Exact last-lifetime inventory debt, separate from physical eligibility.
use super::*;

async fn finish_inventory_attach(owner: &mut ResponseOwner, route: ServerDatagramResponseRoute) {
    assert!(owner.begin_attachment(&route).unwrap());
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if owner.attachment_ready() {
            break;
        }
        assert!(
            owner_turn(owner).await,
            "held finite retirement prefix remains ready"
        );
    }
    assert!(
        owner.attachment_ready(),
        "finite fixture guard, not runtime threshold"
    );
    owner.finish_attachment(route).unwrap();
}

#[tokio::test(start_paused = true)]
async fn response_owner_distinct_attach_drains_exact_churn_before_ack_boundary() {
    let scope = owner_scope();
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    let mut current = None;
    // Repeated real registration/attachment/queue Drop on one configured slot;
    // this finite rotation count is a resource discriminator, never policy.
    for _ in 0..64 {
        drop(current.take());
        let route = owner_route(&scope, 1, PathUsage::Available, 1);
        finish_inventory_attach(&mut owner, route.route.clone()).await;
        assert_eq!(owner.routes.len(), 1);
        assert_eq!(owner.queues.len(), 1);
        assert_eq!(owner.structurals.len(), 1);
        assert!(owner.natives.is_empty());
        assert!(owner.responses.is_empty());
        current = Some(route);
        // Fair ordinary work need not outrun attachment intake to establish
        // the bound; the explicit next Attach prefix pays already-published debt.
        let _ = owner_turn(&mut owner).await;
    }
    drop(current);
    owner_drain(&mut owner).await;
    assert!(owner.routes.is_empty());
    assert!(owner.queues.is_empty());
    assert!(owner.structurals.is_empty());
}

#[tokio::test(start_paused = true)]
async fn response_owner_cancelled_attach_fence_cannot_complete_successor_or_insert() {
    let scope = owner_scope();
    let a = owner_route(&scope, 1, PathUsage::Available, 1);
    let b = owner_route(&scope, 2, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    assert!(owner.begin_attachment(&a.route).unwrap());
    let selected = owner.retirement_ready.pop().expect("first exact sentinel");
    owner.cancel_attachment();
    assert!(owner.routes.is_empty());
    assert!(owner.begin_attachment(&b.route).unwrap());
    owner.retirement_step(selected).unwrap();
    assert!(
        !owner.attachment_ready(),
        "selected cancelled metadata is inert"
    );
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if owner.attachment_ready() {
            break;
        }
        assert!(owner_turn(&mut owner).await);
    }
    assert!(owner.attachment_ready());
    owner.finish_attachment(b.route.clone()).unwrap();
    assert!(!owner.route_index.contains_key(&a.route.attachment_key()));
    assert!(owner.route_index.contains_key(&b.route.attachment_key()));
    assert!(
        owner.refresh_attachment(&a.route).is_err(),
        "Request cannot bypass OPEN debt boundary"
    );
    assert!(owner.refresh_attachment(&b.route).is_ok());
}

#[tokio::test(start_paused = true)]
async fn response_owner_live_aliases_need_only_birth_and_fence_retirement_visits() {
    let scope = owner_scope();
    let registration = owner_registration(&scope.port, 1, PathUsage::Available);
    let (commands, _receiver) = reliable_path_command_channels(1);
    let carrier = scope
        .port
        .datagram_carrier_for_test(&registration, commands);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    let mut lifetimes = Vec::new();
    let mut visits = 0;
    for _ in 0..64 {
        let lifetime = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
        let route = carrier.bind_flow(&scope.flow, &lifetime).unwrap();
        assert!(owner.begin_attachment(&route).unwrap());
        // Directly count the actual retirement FIFO visits. Unchanged live
        // aliases are not rediscovered through an A-wide scan on each OPEN.
        while !owner.attachment_ready() {
            let key = owner
                .retirement_ready
                .pop()
                .expect("fixed prefix and sentinel");
            visits += 1;
            owner.retirement_step(key).unwrap();
        }
        owner.finish_attachment(route).unwrap();
        lifetimes.push(lifetime);
    }
    assert_eq!(
        visits,
        64 + 63,
        "one sentinel per attach and one prior birth verification"
    );
    assert_eq!(owner.routes.len(), 64);
    assert_eq!(owner.queues.len(), 1);
    assert_eq!(owner.structurals.len(), 1);
    drop(lifetimes);
    // 64 actual terminal keys plus ordinary source work fit this fixture's
    // existing failure watchdog; no runtime sweep count is configured.
    owner_drain(&mut owner).await;
    assert!(owner.routes.is_empty());
}

#[tokio::test(start_paused = true)]
async fn response_owner_retirement_prefix_and_ordinary_ready_classes_both_progress() {
    let scope = owner_scope();
    let route = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    assert!(owner.begin_attachment(&route.route).unwrap());
    // Ordinary work can be continuously ready without preceding the sentinel
    // forever. The two-class alternation is structural, not a tunable quantum.
    owner.maintenance_ready.schedule();
    assert!(owner_turn(&mut owner).await);
    assert!(owner.attachment_ready());
    owner.finish_attachment(route.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 0, deadline);
    // A pending Attach is an input gate only: cache admission and existing
    // response service remain allowed, unlike an authenticated ACK gate.
    let b = owner_route(&scope, 2, PathUsage::Available, 1);
    assert!(owner.begin_attachment(&b.route).unwrap());
    assert!(owner.can_receive_response());
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        let _ = owner_turn(&mut owner).await;
        if owner.responses[&0].ledger.possible_emissions() != 0 {
            break;
        }
    }
    assert_eq!(
        owner.responses[&0].ledger.possible_emissions(),
        1,
        "held attachment must not block existing response publication"
    );
    owner.cancel_attachment();
}

#[tokio::test(start_paused = true)]
async fn response_owner_exhausted_structural_epoch_cannot_ack_missing_inventory() {
    let scope = owner_scope();
    let route = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    route
        ._registration
        .apply_authority()
        .set_eligibility_epoch_for_test(None);
    assert!(
        route.route.source_end().is_none(),
        "epoch exhaustion is distinct from retirement"
    );
    assert!(owner.begin_attachment(&route.route).unwrap());
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if owner.attachment_ready() {
            break;
        }
        assert!(owner_turn(&mut owner).await);
    }
    assert!(owner.attachment_ready());
    assert!(matches!(
        owner.finish_attachment(route.route.clone()),
        Err(RuntimeError::Protocol(
            "response structural epoch exhausted"
        ))
    ));
    assert!(owner.routes.is_empty());
    let probe = Arc::new(ReadyQueue::default());
    let membership = probe.insert(0_u8);
    assert!(
        route.route.register_retirement(&membership).is_ok(),
        "failed structural admission must not consume the one-use lifetime registration"
    );
}

#[tokio::test(start_paused = true)]
async fn response_owner_running_structural_epoch_exhaustion_fails_without_route_reuse() {
    let scope = owner_scope();
    let route = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(route.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = route.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    let authority = route._registration.apply_authority();
    authority.set_eligibility_epoch_for_test(Some(u64::MAX));
    authority.advance_eligibility_epoch(); // Actual structural publication.
    let mut failed = false;
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        let result = poll_fn(|cx| match owner.poll_step(cx) {
            Poll::Ready(result) => Poll::Ready(Some(result)),
            Poll::Pending if tokio::task::coop::has_budget_remaining() => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
        .await;
        match result {
            Some(Err(RuntimeError::Protocol("response structural epoch exhausted"))) => {
                failed = true;
                break;
            }
            Some(Ok(())) => {}
            other => panic!("expected finite structural failure, got {other:?}"),
        }
    }
    assert!(failed);
    assert_eq!(
        owner.routes.len(),
        1,
        "worker failure owns teardown; no missing-live inventory/re-registration"
    );
    drop(held);
}
