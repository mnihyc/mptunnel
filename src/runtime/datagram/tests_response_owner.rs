use super::*;
use crate::product::PrincipalPermit;
use crate::protocol::{
    ConfiguredMemberSlot, DatagramFlowId, Frame, PathId, PathUsage, SessionId, UnderlayProtocol,
};
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, ReliablePathCommandSender,
    ServerDatagramWriteGuard, reliable_path_command_channels, reliable_path_command_pending_bytes,
    try_recv_reliable_path_command,
};
use crate::runtime::path::{
    ServerCarrierPathRegistration, ServerCarrierPeer, ServerDatagramResponseSourceEnd,
    ServerLocalPathProperties, ServerStreamPort,
};
use crate::runtime::stream::ServerReliableStreamRegistry;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

const OWNER_SESSION: SessionId = SessionId(4300);
const OWNER_FLOW: DatagramFlowId = DatagramFlowId(4301);
const OWNER_PAYLOAD: &[u8] = b"retained response";
const OWNER_LIFETIME: Duration = Duration::from_secs(30);
// Test failure guard only: these fixtures have at most four routes and three
// responses. It bounds a broken self-rearm loop; it is no runtime work quantum.
const OWNER_FIXTURE_TURN_LIMIT: usize = 256;

struct OwnerScope {
    port: ServerStreamPort,
    _anchor: ServerCarrierPathRegistration,
    flow: ServerDatagramFlowAuthority,
    retired: Arc<AtomicBool>,
}

struct OwnerRoute {
    _registration: ServerCarrierPathRegistration,
    attachment: Option<Arc<crate::runtime::path::ServerDatagramAttachmentLifetime>>,
    route: ServerDatagramResponseRoute,
    _commands: ReliablePathCommandSender,
    queue: Option<ReliablePathCommandReceivers>,
}

fn owner_registration(
    port: &ServerStreamPort,
    index: u16,
    usage: PathUsage,
) -> ServerCarrierPathRegistration {
    port.register_carrier_path_with_observed_peer_and_authority(
        OWNER_SESSION,
        UnderlayProtocol::Tcp,
        PathId(index),
        ConfiguredMemberSlot(index),
        ServerLocalPathProperties::default(),
        usage,
        1,
        PrincipalPermit::for_test("response-owner-peer"),
        ServerCarrierPeer::fixed("203.0.113.7:51000".parse().unwrap()),
        None,
    )
    .unwrap()
}

fn owner_scope() -> OwnerScope {
    let port = Arc::new(ServerReliableStreamRegistry::new(8)).path_port();
    let anchor = owner_registration(&port, 0, PathUsage::Available);
    let retired = Arc::new(AtomicBool::new(false));
    let flow = ServerDatagramFlowAuthority::for_slot(
        &port,
        OWNER_SESSION,
        OWNER_FLOW,
        Arc::new(()),
        retired.clone(),
        anchor.session_retirement(),
        port.session_execution_domain(OWNER_SESSION).unwrap(),
    )
    .unwrap();
    OwnerScope {
        port,
        _anchor: anchor,
        flow,
        retired,
    }
}

fn owner_route(scope: &OwnerScope, index: u16, usage: PathUsage, queue_slots: usize) -> OwnerRoute {
    let registration = owner_registration(&scope.port, index, usage);
    let (commands, queue) = reliable_path_command_channels(queue_slots);
    let carrier = scope
        .port
        .datagram_carrier_for_test(&registration, commands.clone());
    let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    let route = carrier.bind_flow(&scope.flow, &attachment).unwrap();
    OwnerRoute {
        _registration: registration,
        attachment: Some(attachment),
        route,
        _commands: commands,
        queue: Some(queue),
    }
}

async fn owner_turn(owner: &mut ResponseOwner) -> bool {
    // Use the executing Tokio task's real waker and preserve cooperative yield.
    let completed = poll_fn(|cx| match owner.poll_step(cx) {
        Poll::Ready(result) => {
            result.expect("finite owner step");
            Poll::Ready(true)
        }
        Poll::Pending if tokio::task::coop::has_budget_remaining() => Poll::Ready(false),
        Poll::Pending => Poll::Pending,
    })
    .await;
    assert_source_witness_count(owner);
    completed
}

fn assert_source_witness_count(owner: &ResponseOwner) {
    let concrete = owner
        .queues
        .values()
        .filter(|row| row.witness.is_some())
        .count()
        + owner
            .natives
            .values()
            .map(|row| row.witnesses.iter().flatten().count())
            .sum::<usize>();
    assert_eq!(
        owner.source_witnesses, concrete,
        "exact live source witness cardinality"
    );
    assert!(
        owner
            .queues
            .values()
            .all(|row| row.wait.is_none() || row.witness.is_some())
    );
    assert!(owner.natives.values().all(|row| {
        (0..2).all(|class| row.waits[class].is_none() || row.witnesses[class].is_some())
    }));
}

async fn owner_drain(owner: &mut ResponseOwner) -> usize {
    for completed in 0..OWNER_FIXTURE_TURN_LIMIT {
        if !owner_turn(owner).await {
            return completed;
        }
    }
    panic!("owner did not park within the finite fixture guard");
}

fn owner_insert(owner: &mut ResponseOwner, id: u64, deadline: Instant) {
    owner
        .insert(DatagramId(id), Bytes::from_static(OWNER_PAYLOAD), deadline)
        .unwrap();
}

fn owner_try_take(
    route: &mut OwnerRoute,
    id: u64,
    deadline: Instant,
) -> Option<ServerDatagramWriteGuard> {
    let queue = route.queue.as_mut().expect("live command receiver");
    let command = try_recv_reliable_path_command(queue)?;
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        settlement,
    } = command
    else {
        panic!("typed response command");
    };
    assert_eq!(
        expires_at, deadline,
        "publication keeps the original deadline"
    );
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: OWNER_FLOW, datagram_id, payload, .. }
        if datagram_id == DatagramId(id) && payload.as_ref() == OWNER_PAYLOAD)
    );
    queue.release_pending_command_bytes(bytes);
    Some(settlement)
}

fn owner_take(route: &mut OwnerRoute, id: u64, deadline: Instant) -> ServerDatagramWriteGuard {
    owner_try_take(route, id, deadline).expect("actual published response command")
}

fn owner_empty(route: &mut OwnerRoute) {
    assert!(
        try_recv_reliable_path_command(route.queue.as_mut().expect("live receiver")).is_none(),
        "no additional command custody on this source"
    );
}

#[tokio::test(start_paused = true)]
async fn response_owner_empty_ack_and_captured_horizon_gate_actual_publication() {
    let scope = owner_scope();
    let mut route = owner_route(&scope, 1, PathUsage::Available, 4);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(route.route.clone()).unwrap();
    owner
        .acknowledge(route.route.response_feedback_source(), Vec::new())
        .unwrap();
    assert!(owner.has_maintenance());
    assert!(!owner.can_receive_response());
    owner_drain(&mut owner).await;
    assert!(!owner.has_maintenance());
    assert!(owner.responses.is_empty());
    owner_empty(&mut route);

    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 10, deadline);
    owner_insert(&mut owner, 20, deadline);
    owner
        .acknowledge(
            route.route.response_feedback_source(),
            vec![OffsetRange {
                start: 0,
                end: 1000,
            }],
        )
        .unwrap();
    assert_eq!(owner.ack.as_ref().unwrap().horizon, Some(20));
    // Deliberate direct-API discriminator: the worker pauses target reads here.
    // Even a later row injected by this fixture cannot enter the captured ACK.
    owner_insert(&mut owner, 100, deadline);
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if !owner.has_maintenance() {
            break;
        }
        assert!(
            owner_turn(&mut owner).await,
            "held ACK has finite ready maintenance"
        );
        owner_empty(&mut route);
    }
    assert!(
        !owner.has_maintenance(),
        "ACK completed within the fixture guard"
    );
    assert_eq!(
        owner.retained.iter().copied().collect::<Vec<_>>(),
        vec![100]
    );
    owner_drain(&mut owner).await;
    let mut future = owner_take(&mut route, 100, deadline);
    assert!(future.try_start(deadline));
    future.admitted();
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&100].ledger.possible_emissions(), 1);
}

#[tokio::test(start_paused = true)]
async fn response_owner_ack_cancels_visited_rows_but_allows_unvisited_queued_start() {
    let scope = owner_scope();
    let mut route = owner_route(&scope, 1, PathUsage::Available, 4);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(route.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    for id in 0..3 {
        owner_insert(&mut owner, id, deadline);
        owner_drain(&mut owner).await;
    }
    let mut first = owner_take(&mut route, 0, deadline);
    let mut middle = owner_take(&mut route, 1, deadline);
    let mut last = owner_take(&mut route, 2, deadline);
    owner
        .acknowledge(
            route.route.response_feedback_source(),
            vec![OffsetRange { start: 0, end: 3 }],
        )
        .unwrap();
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if !owner.retained.contains(&0) {
            break;
        }
        assert!(owner_turn(&mut owner).await);
    }
    assert!(!owner.retained.contains(&0));
    assert!(owner.has_maintenance());
    assert!(
        owner.retained.contains(&2),
        "retirement is one matching ID per visit"
    );
    assert!(
        !first.try_start(deadline),
        "visited queued writer was cancelled"
    );
    assert!(
        last.try_start(deadline),
        "unvisited writer can still become Started"
    );
    owner_drain(&mut owner).await;
    assert!(!middle.try_start(deadline));
    last.admitted(); // A later irreversible result cannot resurrect the retired row.
    owner_drain(&mut owner).await;
    assert!(owner.responses.is_empty());
    assert!(owner.retained.is_empty());
    owner_empty(&mut route);
}

#[tokio::test(start_paused = true)]
async fn response_owner_full_inventory_prefers_regular_then_keeps_original_choice() {
    let scope = owner_scope();
    let mut backup = owner_route(&scope, 1, PathUsage::Backup, 1);
    let mut earlier = owner_route(&scope, 2, PathUsage::Available, 1);
    let mut selected = owner_route(&scope, 3, PathUsage::Available, 4);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    for route in [&backup.route, &earlier.route, &selected.route] {
        owner.attach(route.clone()).unwrap();
    }
    assert_eq!(
        owner.routes.len(),
        3,
        "MAX2 emissions is not an inventory cap"
    );
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = earlier.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    owner_empty(&mut backup);
    owner_empty(&mut earlier);
    let mut first = owner_take(&mut selected, 0, deadline);
    assert!(first.try_start(deadline));
    first.admitted();
    owner_drain(&mut owner).await;
    let preferred = owner
        .preferred
        .expect("successful original establishes a preference");
    assert_eq!(
        owner.routes[&preferred].route.attachment_key(),
        selected.route.attachment_key()
    );

    drop(held);
    let epoch = owner.epoch;
    owner.attach(earlier.route.clone()).unwrap();
    assert_eq!(
        owner.epoch, epoch,
        "same exact attachment refresh is not new opportunity evidence"
    );
    owner_insert(&mut owner, 1, deadline);
    owner_drain(&mut owner).await;
    owner_empty(&mut backup);
    owner_empty(&mut earlier);
    let mut next = owner_take(&mut selected, 1, deadline);
    assert!(next.try_start(deadline));
    next.admitted();
    owner_drain(&mut owner).await;
    assert_eq!(owner.preferred, Some(preferred));
    assert_eq!(owner.routes.len(), 3);
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 1);
    assert_eq!(owner.responses[&1].ledger.possible_emissions(), 1);
}

#[tokio::test(start_paused = true)]
async fn response_owner_queued_original_survives_actual_alternate_queue_close_then_falls_back() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut b = owner_route(&scope, 2, PathUsage::Available, 1);
    let mut c = owner_route(&scope, 3, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    for route in [&a.route, &b.route, &c.route] {
        owner.attach(route.clone()).unwrap();
    }
    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    let mut original = owner_take(&mut a, 0, deadline); // Remains Queued, not Started.
    let due = owner
        .next_wake()
        .expect("source-derived alternate opportunity");
    assert!(due > Instant::now() && due < deadline);
    tokio::time::advance(due - Instant::now()).await;
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 2);
    owner_empty(&mut c);
    // DatagramData deliberately has zero stream-pacing bytes. The actual
    // single-slot priority channel, not that byte counter, proves queue custody.
    assert!(b._commands.server_datagram_admission_open());
    assert!(
        !b._commands
            .queue_snapshot()
            .can_enqueue_lane(crate::scheduler::TrafficClass::RealtimeDatagram),
        "B's actual priority slot holds its published command"
    );
    assert_eq!(
        b._commands.pending_bytes(),
        0,
        "datagram custody is not stream pacing demand"
    );

    // Actual producer: receiver Drop closes its lifecycle before destruction
    // drops B's queued writer guard. No synthetic healthy-source Abandoned.
    drop(b.queue.take());
    assert!(matches!(
        b.route.source_end(),
        Some(ServerDatagramResponseSourceEnd::QueueAdmissionClosed)
    ));
    owner_drain(&mut owner).await;
    assert!(!owner.route_index.contains_key(&b.route.attachment_key()));
    assert_eq!(
        owner.responses[&0].ledger.possible_emissions(),
        2,
        "only B refunded; A plus C remain"
    );
    let mut fallback = owner_take(&mut c, 0, deadline);
    assert!(
        original.try_start(deadline),
        "B's no-emission result must not cancel queued A"
    );
    assert!(fallback.try_start(deadline));
    original.admitted();
    fallback.admitted();
    owner_drain(&mut owner).await;
    assert!(owner.responses[&0].ledger.payload().is_none());
    owner_empty(&mut a);
    owner_empty(&mut c);
}

#[tokio::test(start_paused = true)]
async fn response_owner_eviction_counts_retained_rows_and_cancels_only_oldest_custody() {
    let scope = owner_scope();
    let mut route = owner_route(&scope, 1, PathUsage::Available, 4);
    let limits = MuxLimits {
        max_datagram_response_cache_entries: 2,
        ..MuxLimits::default()
    };
    let mut owner = ResponseOwner::new(scope.flow.clone(), limits);
    owner.attach(route.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    owner_insert(&mut owner, 1, deadline);
    owner_drain(&mut owner).await;
    let mut oldest = owner_take(&mut route, 0, deadline);
    let mut retained = owner_take(&mut route, 1, deadline);
    owner_insert(&mut owner, 2, deadline);
    assert!(owner.over_limit());
    assert!(!owner.can_receive_response());
    // Isolate deferred row-cleanup from cache admission: maintenance may retire
    // one payload while its row still owns cleanup work in the ready queue.
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if !owner.over_limit() {
            break;
        }
        owner.maintenance_step().unwrap();
    }
    assert!(!owner.over_limit());
    assert_eq!(owner.responses.len(), 3);
    assert!(owner.responses[&0].retiring);
    assert_eq!(
        owner.retained.iter().copied().collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(owner.response_bytes, 2 * OWNER_PAYLOAD.len());
    assert!(
        !owner.can_receive_response(),
        "deferred cleanup also bounds total rows"
    );
    assert!(!oldest.try_start(deadline));
    assert!(retained.try_start(deadline));
    retained.admitted();
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if owner.source_sweep.is_none()
            && owner.fanout.is_none()
            && owner.retirement_ready.len() == 0
        {
            break;
        }
        owner.maintenance_step().unwrap();
    }
    assert_eq!(
        owner.retained.iter().copied().collect::<Vec<_>>(),
        vec![1, 2],
        "already-retired row cannot trigger a second eviction"
    );
    owner_drain(&mut owner).await;
    assert!(!owner.responses.contains_key(&0));
    assert!(owner.can_receive_response());
    let mut newest = owner_take(&mut route, 2, deadline);
    assert!(newest.try_start(deadline));
    newest.admitted();
    owner_drain(&mut owner).await;
}

#[tokio::test(start_paused = true)]
async fn response_owner_product_wait_consumes_exact_released_slot_without_self_rearm() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let b = owner_route(&scope, 2, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = a.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    let queue_id = owner.routes[&owner.route_index[&a.route.attachment_key()]].queue;
    assert!(owner.queues[&queue_id].wait.is_some());
    let witness_version = owner.queues[&queue_id].witness.unwrap().version;
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 0);
    let other = tokio::time::timeout(Duration::from_secs(1), b.route.priority_queue().reserve())
        .await
        .unwrap()
        .unwrap();
    drop(other);
    assert_eq!(
        owner_drain(&mut owner).await,
        0,
        "another exact queue's release is not A progress"
    );
    assert_eq!(
        owner.queues[&queue_id].witness.unwrap().version,
        witness_version
    );
    // Repeated/coalesced ready notifications alone neither publish nor replace
    // the owned mpsc wait; the actual full predicate remains authoritative.
    owner.queues[&queue_id].membership.schedule();
    owner_drain(&mut owner).await;
    assert!(owner.queues[&queue_id].wait.is_some());
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 0);
    owner_empty(&mut a);

    drop(held);
    owner_drain(&mut owner).await;
    assert!(owner.queues[&queue_id].wait.is_none());
    assert!(owner.queues[&queue_id].witness.is_none());
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 1);
    let mut command = owner_take(&mut a, 0, deadline);
    assert_eq!(
        owner_drain(&mut owner).await,
        0,
        "dequeue is not a fresh copy opportunity"
    );
    drop(owner);
    assert!(
        !command.try_start(deadline),
        "owner cancellation retains exact queued cancellation"
    );
}

#[tokio::test(start_paused = true)]
async fn response_owner_ack_cancels_real_product_wait_before_slot_release() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = a.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    assert!(owner.queues.values().any(|queue| queue.wait.is_some()));
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange { start: 0, end: 1 }],
        )
        .unwrap();
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if owner.queues.values().all(|queue| queue.wait.is_none()) {
            break;
        }
        assert!(owner_turn(&mut owner).await);
    }
    assert!(
        owner.has_maintenance(),
        "pending slot cancellation precedes ACK completion"
    );
    assert!(
        owner
            .queues
            .values()
            .all(|queue| queue.wait.is_none() && queue.witness.is_none())
    );
    drop(held);
    owner_drain(&mut owner).await;
    assert!(!owner.has_maintenance());
    assert!(owner.retained.is_empty());
    assert!(owner.responses.is_empty());
    owner_empty(&mut a);
    let slot = tokio::time::timeout(Duration::from_secs(1), a.route.priority_queue().reserve())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        owner_drain(&mut owner).await,
        0,
        "no retained demand means no self-rearm"
    );
    assert!(
        owner
            .queues
            .values()
            .all(|queue| queue.wait.is_none() && queue.witness.is_none())
    );
    drop(slot);
    owner_insert(&mut owner, 1, deadline);
    owner_drain(&mut owner).await;
    let mut resumed = owner_take(&mut a, 1, deadline);
    assert!(resumed.try_start(deadline));
    resumed.admitted();
    owner_drain(&mut owner).await;
}

#[tokio::test(start_paused = true)]
async fn response_owner_exact_retirement_drops_wait_without_retaining_attachment() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = a.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    assert!(owner.queues.values().any(|queue| queue.wait.is_some()));
    let weak = Arc::downgrade(a.attachment.as_ref().unwrap());
    drop(a.attachment.take());
    assert!(
        weak.upgrade().is_none(),
        "pending reserve and inventory retain no attachment lease"
    );
    owner_drain(&mut owner).await;
    assert!(owner.routes.is_empty());
    assert!(owner.queues.is_empty());
    assert!(owner.structurals.is_empty());
    assert!(owner.responses[&0].links.is_empty());
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 0);
    drop(held);
    owner_drain(&mut owner).await;
    owner_empty(&mut a);
}

#[tokio::test(start_paused = true)]
async fn response_owner_repeated_ack_items_release_reserved_slot_and_advance_real_publication() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = a.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    assert!(owner.queues.values().any(|queue| queue.wait.is_some()));
    drop(held);
    // The real semaphore gives this released credit to its pending waiter even
    // before the owner polls that future again. ACK must cancel that reservation.
    assert!(matches!(
        held_route
            .observe()
            .unwrap()
            .try_reserve_response(DatagramId(999), Bytes::new(), deadline),
        Err(ServerDatagramRouteRefusal::QueueFull)
    ));
    let mut published = None;
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        owner
            .acknowledge(
                a.route.response_feedback_source(),
                vec![OffsetRange {
                    start: 100,
                    end: 101,
                }],
            )
            .unwrap();
        for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
            if !owner.has_maintenance() {
                break;
            }
            assert!(owner_turn(&mut owner).await);
            owner_empty(&mut a);
        }
        assert!(!owner.has_maintenance());
        assert!(
            owner
                .queues
                .values()
                .all(|queue| queue.wait.is_none() && queue.witness.is_none()),
            "ACK releases even a ready, unpolled raw Product reservation"
        );
        // Model the worker's required service between every pair of original
        // ACK items. No ordinary owner drain is offered in this adversarial gap.
        owner.service_between_ack_items().await.unwrap();
        if let Some(command) = owner_try_take(&mut a, 0, deadline) {
            published = Some(command);
            break;
        }
    }
    let mut command =
        published.expect("persistent source scan progresses despite continuous ACK input");
    assert!(command.try_start(deadline));
    command.admitted();
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 1);
    assert_eq!(owner.responses[&0].ledger.deadline(), deadline);
    owner_empty(&mut a);
}

#[path = "tests_response_owner_native.rs"]
mod native;

#[tokio::test(start_paused = true)]
async fn response_owner_response_specific_ack_service_resists_source_key_churn() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let b = owner_route(&scope, 2, PathUsage::Backup, 1);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(a.route.clone()).unwrap();
    owner.attach(b.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    let a_authority = a.route.clone();
    let b_authority = b.route.clone();
    let held_a = a_authority
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(100), Bytes::new(), deadline)
        .unwrap();
    let _held_b = b_authority
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(101), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_insert(&mut owner, 1, deadline);
    owner_drain(&mut owner).await;
    drop(held_a);
    let mut received = BTreeSet::new();
    for turn in 0..OWNER_FIXTURE_TURN_LIMIT {
        // A real unrelated structural publisher stays hot; it must not make
        // the between-item service select only generic source maintenance.
        let usage = if turn % 2 == 0 {
            PathUsage::Available
        } else {
            PathUsage::Backup
        };
        scope
            .port
            .record_peer_path_usage(&b._registration, turn as u64 + 2, usage);
        let structural = owner.routes[&owner.route_index[&b.route.attachment_key()]].structural;
        let waker = Waker::from(owner.structurals[&structural].membership.handle().clone());
        owner
            .structural_step(structural, &mut Context::from_waker(&waker))
            .unwrap();
        owner
            .acknowledge(
                a.route.response_feedback_source(),
                vec![OffsetRange {
                    start: 1000,
                    end: 1001,
                }],
            )
            .unwrap();
        for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
            if !owner.has_maintenance() {
                break;
            }
            owner.maintenance_step().unwrap();
        }
        assert!(!owner.has_maintenance(), "one finite ACK item completes");
        owner.service_between_ack_items().await.unwrap();
        // No generic owner drain occurs between items. The response-specific
        // step itself must eventually move both retained finite prefixes.
        if let Some(command) = try_recv_reliable_path_command(a.queue.as_mut().unwrap()) {
            let bytes = reliable_path_command_pending_bytes(&command);
            let ReliablePathCommand::SendServerDatagram {
                frame,
                expires_at,
                mut settlement,
            } = command
            else {
                panic!("actual response custody")
            };
            let Frame::DatagramData { datagram_id, .. } = frame else {
                panic!("response data")
            };
            assert!(
                received.insert(datagram_id.0),
                "one source-service opportunity cannot duplicate a spent member"
            );
            assert!(settlement.try_start(expires_at));
            settlement.admitted();
            a.queue
                .as_mut()
                .unwrap()
                .release_pending_command_bytes(bytes);
        }
        if received.len() == 2 {
            break;
        }
    }
    assert_eq!(
        received,
        BTreeSet::from([0, 1]),
        "source-key churn and nonmatching ACKs cannot starve retained publication"
    );
}

#[path = "tests_response_owner_retirement.rs"]
mod tests_response_owner_retirement;

#[tokio::test(start_paused = true)]
async fn response_owner_steady_demand_keeps_structural_wake_without_source_sweeps() {
    let scope = owner_scope();
    let mut route = owner_route(&scope, 1, PathUsage::Available, 4);
    route
        ._registration
        .set_state(crate::protocol::PeerPathState::Failed);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    owner.attach(route.route.clone()).unwrap();
    let deadline = Instant::now() + OWNER_LIFETIME;
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    let structural = owner.routes[&owner.route_index[&route.route.attachment_key()]].structural;
    assert!(owner.structurals[&structural].wait.is_some());
    assert!(
        !owner
            .ready
            .contains(&owner.structurals[&structural].membership)
    );
    assert_eq!(owner.source_witnesses, 0);
    assert!(owner.source_sweep.is_none());

    owner_insert(&mut owner, 1, deadline);
    assert!(
        owner.source_sweep.is_none(),
        "additional demand does not restart source observation"
    );
    owner_drain(&mut owner).await;
    owner
        .acknowledge(route.route.response_feedback_source(), Vec::new())
        .unwrap();
    assert!(
        owner.source_sweep.is_none(),
        "no native/Product witness exists to cancel"
    );
    owner.maintenance_step().unwrap();
    assert!(!owner.has_maintenance());
    assert!(
        owner.source_sweep.is_none(),
        "ACK does not replace an armed structural observer"
    );
    assert!(owner.structurals[&structural].wait.is_some());
    assert!(
        !owner
            .ready
            .contains(&owner.structurals[&structural].membership)
    );
    owner_empty(&mut route);

    // The real registry publisher must still wake the parked owner, despite
    // both response arrival and ACK doing no structural repoll/rearm.
    route
        ._registration
        .set_state(crate::protocol::PeerPathState::Active);
    assert!(
        owner
            .ready
            .contains(&owner.structurals[&structural].membership)
    );
    owner_drain(&mut owner).await;
    for id in [0, 1] {
        let mut command = owner_take(&mut route, id, deadline);
        assert!(command.try_start(deadline));
        command.admitted();
    }
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 1);
    assert_eq!(owner.responses[&1].ledger.possible_emissions(), 1);
    owner_empty(&mut route);
}

#[tokio::test(start_paused = true)]
async fn response_owner_ack_finishes_after_actual_wait_cancellation_before_unrelated_sweep_tail() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 1);
    let b = owner_route(&scope, 2, PathUsage::Available, 1);
    let c = owner_route(&scope, 3, PathUsage::Available, 1);
    b._registration
        .set_state(crate::protocol::PeerPathState::Failed);
    c._registration
        .set_state(crate::protocol::PeerPathState::Failed);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    for route in [&a.route, &b.route, &c.route] {
        owner.attach(route.clone()).unwrap();
    }
    let deadline = Instant::now() + OWNER_LIFETIME;
    let held_route = a.route.clone();
    let held = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner_insert(&mut owner, 0, deadline);
    owner_drain(&mut owner).await;
    assert_eq!(owner.source_witnesses, 1);
    assert!(owner.source_sweep.is_none());
    drop(held);
    assert!(
        matches!(
            held_route.observe().unwrap().try_reserve_response(
                DatagramId(999),
                Bytes::new(),
                deadline
            ),
            Err(ServerDatagramRouteRefusal::QueueFull)
        ),
        "the real pending waiter now owns ready, unpolled slot credit"
    );
    owner
        .acknowledge(a.route.response_feedback_source(), Vec::new())
        .unwrap();
    for _ in 0..OWNER_FIXTURE_TURN_LIMIT {
        if owner.source_witnesses == 0 {
            break;
        }
        owner.maintenance_step().unwrap();
        assert_source_witness_count(&owner);
        owner_empty(&mut a);
    }
    assert_eq!(owner.source_witnesses, 0);
    assert!(owner.has_maintenance());
    assert!(
        owner.source_sweep.is_some(),
        "unrelated source prefix remains saved"
    );
    let returned = held_route
        .observe()
        .unwrap()
        .try_reserve_response(DatagramId(999), Bytes::new(), deadline)
        .unwrap();
    owner.maintenance_step().unwrap();
    assert!(
        !owner.has_maintenance(),
        "no Product permit remains to hold the ACK gate"
    );
    assert!(
        owner.source_sweep.is_some(),
        "ACK completion did not discard other maintenance"
    );
    drop(returned);
    owner.service_between_ack_items().await.unwrap();
    owner_drain(&mut owner).await;
    let mut command = owner_take(&mut a, 0, deadline);
    assert!(command.try_start(deadline));
    command.admitted();
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&0].ledger.possible_emissions(), 1);
    owner_empty(&mut a);
}

#[path = "tests_response_owner_invalidation.rs"]
mod invalidation;

/// Target input can win a poll between any two owner turns. Exhaust the
/// interleavings through first publication for three fresh replies with
/// one writable route. Real refusals and retries have separate owners.
#[tokio::test(start_paused = true)]
async fn first_ready_datagrams_cannot_overtake_during_preference_discovery() {
    // Two earlier backups permit a second row to have already
    // visited a standby when its predecessor publishes on the regular
    // path. Cover all arrival placements through that discovery.
    for backups in 0..=2 {
        for before_second in 0..=3 + backups {
            for before_third in 0..=6 + 2 * backups {
                let scope = owner_scope();
                let mut route = owner_route(&scope, 1, PathUsage::Available, 4);
                let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
                let mut shadows = (0..backups)
                    .map(|i| owner_route(&scope, 2 + i, PathUsage::Backup, 4))
                    .collect::<Vec<_>>();
                for standby in &shadows {
                    owner.attach(standby.route.clone()).unwrap();
                }
                owner.attach(route.route.clone()).unwrap();
                owner_drain(&mut owner).await;
                let deadline = Instant::now() + OWNER_LIFETIME;
                owner_insert(&mut owner, 0, deadline);
                for _ in 0..before_second {
                    owner_turn(&mut owner).await;
                }
                owner_insert(&mut owner, 1, deadline);
                for _ in 0..before_third {
                    owner_turn(&mut owner).await;
                }
                owner_insert(&mut owner, 2, deadline);
                owner_drain(&mut owner).await;
                let mut published = Vec::new();
                let mut receipts = Vec::new();
                let queue = route.queue.as_mut().unwrap();
                while let Some(command) = try_recv_reliable_path_command(queue) {
                    queue.release_pending_command_bytes(reliable_path_command_pending_bytes(
                        &command,
                    ));
                    let ReliablePathCommand::SendServerDatagram {
                        frame: Frame::DatagramData { datagram_id, .. },
                        expires_at,
                        settlement,
                    } = command
                    else {
                        panic!("expected a datagram")
                    };
                    assert_eq!(deadline, expires_at);
                    published.push(datagram_id.0);
                    receipts.push(settlement);
                }
                assert_eq!(
                    published,
                    [0, 1, 2],
                    "{backups} backups, owner turns between arrivals {before_second}, {before_third}"
                );
                for standby in &mut shadows {
                    owner_empty(standby);
                }
                drop(receipts);
            }
        }
    }
}

fn observe_route(r: &OwnerRoute, milliseconds: f64) {
    r._registration.bind_peer_timing(
        crate::runtime::path::peer_round_trip::PeerRoundTrip::for_test(milliseconds, 0.0),
    );
}

async fn admit_initial_response(r: &mut OwnerRoute, owner: &mut ResponseOwner, deadline: Instant) {
    owner.attach(r.route.clone()).unwrap();
    owner_insert(owner, 0, deadline);
    owner_drain(owner).await;
    let mut started = owner_take(r, 0, deadline);
    assert!(started.try_start(deadline));
    started.admitted();
    owner_drain(owner).await;
}

#[tokio::test(start_paused = true)]
async fn measured_response_reversal_changes_new_datagrams_only() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
    let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    let deadline = Instant::now() + OWNER_LIFETIME;
    observe_route(&a, 4000.0);
    observe_route(&b, 40.0);
    admit_initial_response(&mut a, &mut owner, deadline).await;
    let first = owner.preferred.unwrap();
    let wake = owner.responses[&0].ledger.next_wake();
    owner.attach(b.route.clone()).unwrap();
    assert_eq!(owner.preferred, Some(first), "OPEN alone is not delivery");
    owner_insert(&mut owner, 1, deadline);
    owner_drain(&mut owner).await;
    assert_ne!(owner.preferred, Some(first));
    owner_empty(&mut a);
    let mut replacement = owner_take(&mut b, 1, deadline);
    assert!(replacement.try_start(deadline));
    replacement.admitted();
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&0].ledger.next_wake(), wake);
    assert_eq!(owner.responses[&1].ledger.possible_emissions(), 1);
    observe_route(&a, 20.0);
    observe_route(&b, 4000.0);
    owner_insert(&mut owner, 2, deadline);
    owner_drain(&mut owner).await;
    let mut returned = owner_take(&mut a, 2, deadline);
    assert!(returned.try_start(deadline));
    returned.admitted();
    assert_eq!(owner.preferred, Some(first));
    owner_empty(&mut b);
    assert!(
        owner
            .responses
            .values()
            .all(|row| row.ledger.possible_emissions() == 1)
    );
}

#[tokio::test(start_paused = true)]
async fn measured_response_prices_the_fallback_before_its_first_publication() {
    for changed in [false, true] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
        let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
        let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
        let deadline = Instant::now() + OWNER_LIFETIME;
        a._registration.bind_peer_timing(
            crate::runtime::path::peer_round_trip::PeerRoundTrip::for_test(90.0, 23.0),
        );
        observe_route(&b, 60.0);
        admit_initial_response(&mut a, &mut owner, deadline).await;
        let original = owner.preferred;
        let original_wake = owner.responses[&0].ledger.next_wake();
        owner.attach(b.route.clone()).unwrap();
        owner_insert(&mut owner, 1, deadline);
        if changed {
            // A central estimate that is still faster can lose its margin.
            observe_route(&b, 70.0);
        }
        owner_drain(&mut owner).await;
        assert_eq!(owner.preferred == original, changed);
        let mut work = if changed {
            owner_empty(&mut b);
            owner_take(&mut a, 1, deadline)
        } else {
            owner_empty(&mut a);
            owner_take(&mut b, 1, deadline)
        };
        assert!(work.try_start(deadline));
        work.admitted();
        owner_drain(&mut owner).await;
        assert_eq!(owner.responses[&0].ledger.next_wake(), original_wake);
        assert_eq!(owner.responses[&1].ledger.possible_emissions(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn measured_response_requires_same_tier_and_two_current_observations() {
    for case in ["prior", "backup", "tie", "changed", "retired", "full"] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
        let mut b = owner_route(
            &scope,
            2,
            if case == "backup" {
                PathUsage::Backup
            } else {
                PathUsage::Available
            },
            1,
        );
        let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
        let deadline = Instant::now() + OWNER_LIFETIME;
        // The existing peer opportunity at 40 ms with the variation floor is 85 ms.
        observe_route(&a, if case == "tie" { 85.0 } else { 4000.0 });
        if case != "prior" {
            observe_route(&b, 40.0);
        }
        admit_initial_response(&mut a, &mut owner, deadline).await;
        let first = owner.preferred;
        owner.attach(b.route.clone()).unwrap();
        let slot = if case == "full" {
            Some(
                b.route
                    .observe()
                    .unwrap()
                    .try_reserve_response(DatagramId(500), Bytes::new(), deadline)
                    .unwrap(),
            )
        } else {
            None
        };
        owner_insert(&mut owner, 1, deadline);
        if case == "changed" {
            observe_route(&b, 6000.0);
        }
        if case == "retired" {
            drop(b.attachment.take());
        }
        owner_drain(&mut owner).await;
        assert_eq!(owner.preferred, first, "{case}");
        let mut work = owner_take(&mut a, 1, deadline);
        assert!(work.try_start(deadline));
        work.admitted();
        drop(slot);
        owner_drain(&mut owner).await;
        owner_empty(&mut b);
        assert_eq!(owner.responses[&1].ledger.possible_emissions(), 1, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn final_datagram_attempt_checks_service_only_if_there_is_a_real_choice() {
    for (b_ms, c_ms, usage, expect_check) in [
        (40.0, 140.0, PathUsage::Available, true),
        (140.0, 40.0, PathUsage::Available, true),
        (40.0, 60.0, PathUsage::Available, true),
        (40.0, 40.0, PathUsage::Available, true),
        (40.0, 140.0, PathUsage::Backup, false),
        (40.0, 0.0, PathUsage::Available, false),
    ] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
        let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
        let mut c = owner_route(&scope, 3, usage, 4);
        let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
        let expiry = Instant::now() + OWNER_LIFETIME;
        observe_route(&a, 30.0);
        observe_route(&b, b_ms);
        if c_ms > 0.0 {
            observe_route(&c, c_ms);
        }
        admit_initial_response(&mut a, &mut owner, expiry).await;
        owner.attach(b.route.clone()).unwrap();
        owner.attach(c.route.clone()).unwrap();
        owner_drain(&mut owner).await;
        let due = owner.responses[&0].ledger.next_wake().unwrap();
        tokio::time::advance(due.duration_since(Instant::now())).await;
        owner_drain(&mut owner).await;
        take_service_check(&mut a);
        let mut last = if expect_check {
            assert_eq!(owner.responses[&0].ledger.possible_emissions(), 1);
            let (fast, slow) = if b_ms <= c_ms {
                (&mut b, &mut c)
            } else {
                (&mut c, &mut b)
            };
            let queue = fast.queue.as_mut().unwrap();
            let proof = try_recv_reliable_path_command(queue).expect("one proposal control");
            assert!(matches!(
                proof,
                ReliablePathCommand::SendFrame(Frame::PathProofData { .. })
            ));
            queue.release_pending_command_bytes(reliable_path_command_pending_bytes(&proof));
            owner_empty(fast);
            owner_empty(slow);
            let at = owner.responses[&0].timer.unwrap();
            assert!(at > due && at < expiry);
            tokio::time::advance(at.duration_since(Instant::now())).await;
            owner_drain(&mut owner).await;
            owner_empty(fast);
            owner_take(slow, 0, expiry)
        } else {
            owner_empty(&mut c);
            owner_take(&mut b, 0, expiry)
        };
        assert!(last.try_start(expiry));
        last.admitted();
        owner_drain(&mut owner).await;
        assert_eq!(owner.responses[&0].ledger.possible_emissions(), 2);
        owner_empty(&mut a);
        owner_empty(&mut b);
        owner_empty(&mut c);
    }
}

#[tokio::test(start_paused = true)]
async fn an_expiring_check_keeps_its_turn_across_concurrent_ack_maintenance() {
    for acked in [false, true] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
        let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
        let mut c = owner_route(&scope, 3, PathUsage::Available, 4);
        observe_route(&a, 30.);
        observe_route(&b, 40.);
        observe_route(&c, 140.);
        let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
        let expiry = Instant::now() + OWNER_LIFETIME;
        admit_initial_response(&mut a, &mut owner, expiry).await;
        owner.attach(b.route.clone()).unwrap();
        owner.attach(c.route.clone()).unwrap();
        owner_drain(&mut owner).await;
        let due = owner.responses[&0].ledger.next_wake().unwrap();
        tokio::time::advance(due.duration_since(Instant::now())).await;
        owner_drain(&mut owner).await;
        take_service_check(&mut a);
        take_service_check(&mut b);
        let at = owner.responses[&0].timer.unwrap();
        assert!(at < expiry);
        let ranges = if acked {
            vec![OffsetRange { start: 0, end: 1 }]
        } else {
            Vec::new()
        };
        owner
            .acknowledge(a.route.response_feedback_source(), ranges)
            .unwrap();
        tokio::time::advance(at.duration_since(Instant::now())).await;
        assert!(owner_turn(&mut owner).await);
        assert!(
            owner.ack.is_some(),
            "deadline was visited before ACK processing"
        );
        assert!(owner.responses[&0].check.is_none());
        owner_empty(&mut b);
        owner_empty(&mut c);
        owner_drain(&mut owner).await;
        assert!(owner.ack.is_none());
        if acked {
            owner_empty(&mut c);
            assert!(!owner.responses.contains_key(&0));
        } else {
            let mut last = owner_try_take(&mut c, 0, expiry)
                .expect("ACK gate consumed the only continuation of a settled comparison");
            assert!(last.try_start(expiry));
            last.admitted();
            owner_drain(&mut owner).await;
            assert_eq!(owner.responses[&0].ledger.possible_emissions(), 2);
        }
        owner_empty(&mut b);
        owner_empty(&mut c);
    }
}

#[tokio::test(start_paused = true)]
async fn overlapping_final_choices_share_one_proof_and_receipt_cancels_the_wait() {
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
    let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
    let mut c = owner_route(&scope, 3, PathUsage::Available, 4);
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    let expiry = Instant::now() + OWNER_LIFETIME;
    observe_route(&a, 30.0);
    observe_route(&b, 40.0);
    observe_route(&c, 140.0);
    admit_initial_response(&mut a, &mut owner, expiry).await;
    owner_insert(&mut owner, 1, expiry);
    owner_drain(&mut owner).await;
    let mut first = owner_take(&mut a, 1, expiry);
    assert!(first.try_start(expiry));
    first.admitted();
    owner.attach(b.route.clone()).unwrap();
    owner.attach(c.route.clone()).unwrap();
    owner_drain(&mut owner).await;
    let due = owner.responses[&0].ledger.next_wake().unwrap();
    tokio::time::advance(due.duration_since(Instant::now())).await;
    owner_drain(&mut owner).await;
    let queue = b.queue.as_mut().unwrap();
    let proof = try_recv_reliable_path_command(queue).unwrap();
    assert!(matches!(
        proof,
        ReliablePathCommand::SendFrame(Frame::PathProofData { .. })
    ));
    queue.release_pending_command_bytes(reliable_path_command_pending_bytes(&proof));
    owner_empty(&mut b);
    owner_empty(&mut c);
    let at = owner.responses[&0].timer.unwrap();
    assert_eq!(owner.responses[&1].timer, Some(at));
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange { start: 0, end: 1 }],
        )
        .unwrap();
    owner_drain(&mut owner).await;
    assert!(!owner.responses.contains_key(&0));
    // New publications retain their own opportunity while the first two wait.
    owner_insert(&mut owner, 2, expiry);
    owner_drain(&mut owner).await;
    take_service_check(&mut a);
    let mut fresh = owner_take(&mut b, 2, expiry);
    assert!(fresh.try_start(expiry));
    fresh.admitted();
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange { start: 2, end: 3 }],
        )
        .unwrap();
    owner_drain(&mut owner).await;
    tokio::time::advance(at.duration_since(Instant::now())).await;
    owner_drain(&mut owner).await;
    owner_empty(&mut a);
    owner_empty(&mut b);
    let mut remaining = owner_take(&mut c, 1, expiry);
    assert!(remaining.try_start(expiry));
    remaining.admitted();
    owner_drain(&mut owner).await;
    owner_empty(&mut c);
}

#[tokio::test(start_paused = true)]
async fn an_answer_to_a_response_check_schedules_the_surviving_choice_before_silence_expires() {
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    let scope = owner_scope();
    let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
    let mut c = owner_route(&scope, 3, PathUsage::Available, 4);
    let clock = PeerRoundTrip::for_test(40., 100.);
    let registration = owner_registration(&scope.port, 2, PathUsage::Available);
    registration.bind_peer_timing(clock.clone());
    let (commands, queue) = reliable_path_command_channels(4);
    let commands = commands.with_peer_timing(clock.reader());
    let carrier = scope
        .port
        .datagram_carrier_for_test(&registration, commands.clone());
    let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
    let route = carrier.bind_flow(&scope.flow, &attachment).unwrap();
    let mut b = OwnerRoute {
        _registration: registration,
        attachment: Some(attachment),
        route,
        _commands: commands,
        queue: Some(queue),
    };
    let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
    let expiry = Instant::now() + OWNER_LIFETIME;
    observe_route(&a, 30.);
    observe_route(&c, 140.);
    admit_initial_response(&mut a, &mut owner, expiry).await;
    owner_insert(&mut owner, 1, expiry);
    owner_drain(&mut owner).await;
    let mut first = owner_take(&mut a, 1, expiry);
    assert!(first.try_start(expiry));
    first.admitted();
    owner.attach(b.route.clone()).unwrap();
    owner.attach(c.route.clone()).unwrap();
    owner_drain(&mut owner).await;
    let due = owner.responses[&0].ledger.next_wake().unwrap();
    tokio::time::advance(due.duration_since(Instant::now())).await;
    owner_drain(&mut owner).await;
    take_service_check(&mut a);
    take_service_check(&mut b);
    owner_empty(&mut b);
    let until = owner.responses[&1].timer.unwrap();
    let ms = Duration::from_millis;
    tokio::time::advance(ms(10)).await;
    clock.record(
        ms(20),
        Instant::now().into_std(),
        PeerRoundTripSource::Heartbeat,
    );
    owner_drain(&mut owner).await;
    owner_empty(&mut b);
    owner_empty(&mut c);
    assert_eq!(
        owner.responses[&1].timer,
        Some(until),
        "earlier unrelated service cannot move the deadline"
    );
    owner
        .acknowledge(
            a.route.response_feedback_source(),
            vec![OffsetRange { start: 0, end: 1 }],
        )
        .unwrap();
    owner_drain(&mut owner).await;
    tokio::time::advance(ms(40)).await;
    clock.record(
        ms(40),
        Instant::now().into_std(),
        PeerRoundTripSource::PathProof,
    );
    owner_drain(&mut owner).await;
    assert!(Instant::now() < until);
    let mut admitted = owner_try_take(&mut b, 1, expiry)
        .expect("positive TCP proof should wake a response before the silence deadline");
    owner_empty(&mut b);
    owner_empty(&mut c);
    assert!(admitted.try_start(expiry));
    admitted.admitted();
    owner_drain(&mut owner).await;
    assert_eq!(owner.responses[&1].ledger.possible_emissions(), 2);
    assert!(!owner.responses.contains_key(&0));
}

#[tokio::test(start_paused = true)]
async fn final_attempt_uses_a_new_exchange_but_not_an_old_challenge_answer() {
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    for prior in [false, true] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
        let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
        let mut c = owner_route(&scope, 3, PathUsage::Available, 4);
        let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
        let expiry = Instant::now() + OWNER_LIFETIME;
        observe_route(&a, 30.0);
        let clock = PeerRoundTrip::for_test(40.0, 0.0);
        b._registration.bind_peer_timing(clock.clone());
        observe_route(&c, 140.0);
        admit_initial_response(&mut a, &mut owner, expiry).await;
        owner.attach(b.route.clone()).unwrap();
        owner.attach(c.route.clone()).unwrap();
        owner_drain(&mut owner).await;
        let due = owner.responses[&0].ledger.next_wake().unwrap();
        tokio::time::advance(due.duration_since(Instant::now())).await;
        owner_drain(&mut owner).await;
        take_service_check(&mut a);
        let queue = b.queue.as_mut().unwrap();
        let proof = try_recv_reliable_path_command(queue).unwrap();
        assert!(matches!(
            proof,
            ReliablePathCommand::SendFrame(Frame::PathProofData { .. })
        ));
        queue.release_pending_command_bytes(reliable_path_command_pending_bytes(&proof));
        let at = owner.responses[&0].timer.unwrap();
        tokio::time::advance(at.duration_since(Instant::now())).await;
        let elapsed = if prior {
            at.duration_since(due) + Duration::from_millis(1)
        } else {
            Duration::from_millis(40)
        };
        clock.record(
            elapsed,
            Instant::now().into_std(),
            PeerRoundTripSource::PathProof,
        );
        owner_drain(&mut owner).await;
        let mut issued = if prior {
            owner_empty(&mut b);
            owner_take(&mut c, 0, expiry)
        } else {
            owner_empty(&mut c);
            owner_take(&mut b, 0, expiry)
        };
        assert!(issued.try_start(expiry));
        issued.admitted();
        owner_drain(&mut owner).await;
        assert_eq!(owner.responses[&0].ledger.possible_emissions(), 2);
    }
}

fn take_service_check(r: &mut OwnerRoute) {
    let queue = r.queue.as_mut().unwrap();
    let command = try_recv_reliable_path_command(queue).expect("one carrier challenge");
    assert!(matches!(
        command,
        ReliablePathCommand::SendFrame(Frame::PathProofData { .. })
    ));
    queue.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
}

#[tokio::test(start_paused = true)]
async fn unanswered_first_route_retains_fallback_and_recovers_on_a_new_exchange() {
    use crate::runtime::path::peer_round_trip::{PeerRoundTrip, PeerRoundTripSource};
    for withdraw in [false, true] {
        let scope = owner_scope();
        let mut a = owner_route(&scope, 1, PathUsage::Available, 4);
        let mut b = owner_route(&scope, 2, PathUsage::Available, 4);
        let clock = PeerRoundTrip::for_test(40.0, 0.0);
        a._registration.bind_peer_timing(clock.clone());
        observe_route(&b, 60.0);
        let mut owner = ResponseOwner::new(scope.flow.clone(), MuxLimits::default());
        let expiry = Instant::now() + OWNER_LIFETIME;
        admit_initial_response(&mut a, &mut owner, expiry).await;
        owner.attach(b.route.clone()).unwrap();
        owner_drain(&mut owner).await;
        let due = owner.responses[&0].ledger.next_wake().unwrap();
        tokio::time::advance(due.duration_since(Instant::now())).await;
        owner_drain(&mut owner).await;
        take_service_check(&mut a);
        let mut second = owner_take(&mut b, 0, expiry);
        assert!(second.try_start(expiry));
        second.admitted();
        owner_drain(&mut owner).await;
        if withdraw {
            drop(b.attachment.take())
        }
        owner_insert(&mut owner, 1, expiry);
        owner_drain(&mut owner).await;
        let mut next = if withdraw {
            owner_take(&mut a, 1, expiry)
        } else {
            owner_empty(&mut a);
            owner_take(&mut b, 1, expiry)
        };
        assert!(next.try_start(expiry));
        next.admitted();
        owner_drain(&mut owner).await;
        tokio::time::advance(Duration::from_millis(40)).await;
        clock.record(
            Duration::from_millis(40),
            Instant::now().into_std(),
            PeerRoundTripSource::PathProof,
        );
        owner_insert(&mut owner, 2, expiry);
        owner_drain(&mut owner).await;
        let mut recovered = owner_take(&mut a, 2, expiry);
        assert!(recovered.try_start(expiry));
        recovered.admitted();
        owner_drain(&mut owner).await;
        owner_empty(&mut b);
    }
}
