//! One flow's response cache and directly owned source waits.
//!
//! Negative admission is shared by its actual producer. Response rows contain
//! no per-attachment refusal history. A select-facing service call advances one
//! finite work item; full scans/fanout retain cursors across cooperative turns.

use super::response_ledger::{
    ResponseLedger, ResponsePublicationRefusal, ResponseRetirement, ResponseSettlement,
};
use crate::model::timing::{DatagramResponsePrice, datagram_response_opportunity};
use crate::mux::MuxLimits;
use crate::protocol::{DatagramId, OffsetRange};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::{
    ServerDatagramPriorityQueue, ServerDatagramPrioritySlot, ServerDatagramWriteRefusal,
};
use crate::runtime::path::{
    ServerCarrierPathStructuralCursor, ServerCarrierPathStructuralEnd,
    ServerCarrierPathStructuralIdentity, ServerDatagramFlowAuthority,
    ServerDatagramResponseAttachmentKey, ServerDatagramResponseFeedbackSource,
    ServerDatagramResponseRoute, ServerDatagramRetirementRegistrationError,
    ServerDatagramRouteRefusal,
};
use crate::runtime::ready_queue::{ReadyMembership, ReadyQueue};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::{Future, poll_fn};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use tokio::time::Instant;

type Id = u64;
type NativeChange = Pin<
    Box<
        dyn Future<
                Output = Result<quinn::DatagramCapacityCursor, quinn::DatagramCapacityChangeError>,
            > + Send,
    >,
>;
type StructuralChange = Pin<
    Box<
        dyn Future<
                Output = Result<ServerCarrierPathStructuralCursor, ServerCarrierPathStructuralEnd>,
            > + Send,
    >,
>;
type QueueReserve =
    Pin<Box<dyn Future<Output = Result<ServerDatagramPrioritySlot, RuntimeError>> + Send>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Work {
    Response(Id),
    Queue(Id),
    Native(Id, bool),
    Structural(Id),
    Maintenance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetirementWork {
    Route(Id),
    AttachFence(Id),
}
struct AttachFence {
    membership: ReadyMembership<RetirementWork>,
    attachment: ServerDatagramResponseAttachmentKey,
    reached: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Demand {
    Bytes(usize),
    Overflow,
}
impl Demand {
    fn from_charge(charge: quinn::DatagramBatchCharge) -> Self {
        charge.bytes().map_or(Self::Overflow, Self::Bytes)
    }
}
struct Threshold {
    cursor: quinn::DatagramCapacityCursor,
    demand: Demand,
}
#[derive(Clone, Copy)]
struct Witness {
    response: Id,
    route: Id,
    version: Id,
    release_matters: bool,
}
/// One admission can observe one other authenticated route. The quote
/// has no reservation, queue slot, or publication authority.
#[derive(Clone, Copy)]
struct ResponseComparison {
    incumbent: Id,
    other: Id,
    tier: crate::scheduler::PathTier,
    price: ResponsePrice,
}

#[derive(Clone, Copy)]
enum ResponsePrice {
    Alternative(DatagramResponsePrice),
    Incumbent(DatagramResponsePrice),
}

struct ResponseRow {
    check: Option<Box<super::policy::RecoveryChoice<Id>>>,
    checked: bool,
    comparison: Option<ResponseComparison>,
    membership: ReadyMembership<Work>,
    ledger: ResponseLedger,
    accounted: usize,
    timer: Option<Instant>,
    version: Id,
    links: BTreeSet<Work>, // Each shared source owns at most one such edge.
    cursor: CandidateCursor,
    retiring: bool,
    cancel_links: bool,
}
#[derive(Default)]
struct CandidateCursor {
    active: bool,
    horizon: Id,
    after: Option<Id>,
    tier: crate::scheduler::PathTier,
    preferred: bool,
    preferred_id: Option<Id>,
    started_epoch: Id,
    delayed: bool,
    fallback: bool,
}
struct RouteRow {
    awaiting: Option<crate::runtime::path::proof::PeerProbeWindow>,
    retirement: ReadyMembership<RetirementWork>,
    route: ServerDatagramResponseRoute,
    queue: Id,
    native: Option<Id>,
    structural: Id,
}
struct QueueRow {
    membership: ReadyMembership<Work>,
    identity: ServerDatagramPriorityQueue,
    routes: BTreeSet<Id>,
    witness: Option<Witness>,
    wait: Option<QueueReserve>,
    terminal: bool,
}
struct NativeRow {
    memberships: [ReadyMembership<Work>; 2], // capability-only, then releases
    identity: quinn::DatagramCapacityIdentity,
    routes: BTreeSet<Id>,
    cursor: quinn::DatagramCapacityCursor,
    blocked: Option<Threshold>,
    too_small: Option<Threshold>,
    witnesses: [Option<Witness>; 2],
    waits: [Option<NativeChange>; 2],
    wait_cursors: [Option<quinn::DatagramCapacityCursor>; 2],
    terminal: bool,
}
struct StructuralRow {
    membership: ReadyMembership<Work>,
    identity: ServerCarrierPathStructuralIdentity,
    routes: BTreeSet<Id>,
    cursor: ServerCarrierPathStructuralCursor,
    wait: Option<StructuralChange>,
    terminal: bool,
}
struct Sweep {
    after: Option<Id>,
    horizon: Id,
    again: bool,
}
struct AckMaintenance {
    source: ServerDatagramResponseFeedbackSource,
    ranges: Vec<OffsetRange>, // The one original worker item, never a second queue.
    range: usize,
    after: Option<Id>,
    horizon: Option<Id>,
    rediscover_shared_demands: bool,
}

pub(super) struct ResponseOwner {
    ready: Arc<ReadyQueue<Work>>, // Source/maintenance work stays eligible during ACK.
    response_ready: Arc<ReadyQueue<Work>>, // Gated keys keep their original custody.
    response_turn: bool,
    retirement_ready: Arc<ReadyQueue<RetirementWork>>,
    retirement_turn: bool,
    attach_fence: Option<AttachFence>,
    maintenance_ready: ReadyMembership<Work>,
    flow: ServerDatagramFlowAuthority,
    responses: BTreeMap<Id, ResponseRow>,
    retained: BTreeSet<Id>,
    timers: BTreeSet<(Instant, Id)>,
    routes: BTreeMap<Id, RouteRow>,
    route_index: HashMap<ServerDatagramResponseAttachmentKey, Id>,
    queues: BTreeMap<Id, QueueRow>,
    queue_index: HashMap<ServerDatagramPriorityQueue, Id>,
    natives: BTreeMap<Id, NativeRow>,
    native_index: HashMap<quinn::DatagramCapacityIdentity, Id>,
    structurals: BTreeMap<Id, StructuralRow>,
    structural_index: HashMap<ServerCarrierPathStructuralIdentity, Id>,
    next_source: Id,
    epoch: Id,
    preferred: Option<Id>,
    compared_through: Option<Id>,
    response_bytes: usize,
    max_entries: usize,
    max_payload: usize,
    probe_horizon: std::time::Duration,
    max_bytes: usize,
    response_horizon: Option<Id>,
    maintenance_turn: usize,
    ack_service_fanout_turn: bool,
    fanout: Option<Sweep>,
    source_sweep: Option<Sweep>,
    // Exact Queue/Native witness cardinality, excluding structural observers.
    // Zero proves ACK has no owned source reservation/subscription to cancel.
    source_witnesses: usize,
    ack: Option<AckMaintenance>,
}

impl ResponseOwner {
    pub(super) fn new(flow: ServerDatagramFlowAuthority, limits: MuxLimits) -> Self {
        let ready = Arc::new(ReadyQueue::default());
        let maintenance_ready = ready.insert(Work::Maintenance);
        Self {
            ready,
            response_ready: Arc::new(ReadyQueue::default()),
            response_turn: true,
            retirement_ready: Arc::new(ReadyQueue::default()),
            retirement_turn: true,
            attach_fence: None,
            maintenance_ready,
            flow,
            responses: BTreeMap::new(),
            retained: BTreeSet::new(),
            timers: BTreeSet::new(),
            routes: BTreeMap::new(),
            route_index: HashMap::new(),
            queues: BTreeMap::new(),
            queue_index: HashMap::new(),
            natives: BTreeMap::new(),
            native_index: HashMap::new(),
            structurals: BTreeMap::new(),
            structural_index: HashMap::new(),
            next_source: 0,
            epoch: 0,
            preferred: None,
            compared_through: None,
            response_bytes: 0,
            max_entries: limits.max_datagram_response_cache_entries.max(1),
            max_payload: limits.max_payload_bytes,
            probe_horizon: limits
                .tcp_path_heartbeat_interval
                .saturating_add(limits.tcp_path_heartbeat_timeout),
            max_bytes: limits.max_datagram_queue_bytes,
            response_horizon: None,
            maintenance_turn: 0,
            ack_service_fanout_turn: false,
            fanout: None,
            source_sweep: None,
            source_witnesses: 0,
            ack: None,
        }
    }
    fn allocate(&mut self) -> Result<Id, RuntimeError> {
        let id = self.next_source;
        self.next_source = id
            .checked_add(1)
            .ok_or(RuntimeError::Protocol("response source identity exhausted"))?;
        Ok(id)
    }
    /// Actual inventory, structural eligibility or native capacity changed.
    fn source_view_changed(&mut self) -> Result<(), RuntimeError> {
        self.invalidate_response_candidates()
    }

    /// A shared source lost its concrete witness. Other blocked responses have
    /// no per-source backlinks, so a finite pass discovers the next demand.
    fn rediscover_shared_demands(&mut self) -> Result<(), RuntimeError> {
        self.invalidate_response_candidates()
    }

    fn invalidate_response_candidates(&mut self) -> Result<(), RuntimeError> {
        self.epoch = self
            .epoch
            .checked_add(1)
            .ok_or(RuntimeError::Protocol("response view epoch exhausted"))?;
        match &mut self.fanout {
            Some(scan) => scan.again = true,
            None => {
                self.fanout = self.response_horizon.map(|horizon| Sweep {
                    after: None,
                    horizon,
                    again: false,
                })
            }
        }
        self.maintenance_ready.schedule();
        Ok(())
    }
    pub(super) fn has_maintenance(&self) -> bool {
        self.ack.is_some() || self.attach_fence.is_some()
    }
    pub(super) fn can_receive_response(&self) -> bool {
        self.ack.is_none() && !self.over_limit() && self.responses.len() <= self.max_entries
    }
    fn over_limit(&self) -> bool {
        self.retained.len() > self.max_entries || self.response_bytes > self.max_bytes
    }
    #[cfg(test)]
    pub(super) fn response_cache_counts_for_test(&self) -> (usize, usize) {
        (self.retained.len(), self.response_bytes)
    }
    #[cfg(test)]
    pub(super) fn flow_for_test(&self) -> ServerDatagramFlowAuthority {
        self.flow.clone()
    }
    #[cfg(test)]
    pub(super) fn inventory_counts_for_test(&self) -> [usize; 4] {
        [
            self.routes.len(),
            self.queues.len(),
            self.structurals.len(),
            self.natives.len(),
        ]
    }
    pub(super) fn next_wake(&self) -> Option<Instant> {
        self.timers.first().map(|&(time, _)| time)
    }

    /// One authenticated inventory insertion; grouping is by producer identity.
    /// Existing exact attachment refresh never changes its stable ordinal.
    pub(super) fn attach(
        &mut self,
        route: ServerDatagramResponseRoute,
    ) -> Result<(), RuntimeError> {
        if !route.flow().same_flow(&self.flow) {
            return Err(RuntimeError::Protocol("foreign response attachment"));
        }
        if route.source_end().is_some() {
            return Ok(());
        }
        let attachment = route.attachment_key();
        if self.route_index.contains_key(&attachment) {
            return Ok(());
        }
        let cursor = match route.structural_cursor() {
            Ok(cursor) => cursor,
            Err(ServerCarrierPathStructuralEnd::Retired) => return Ok(()),
            Err(ServerCarrierPathStructuralEnd::EpochExhausted) => {
                return Err(RuntimeError::Protocol(
                    "response structural epoch exhausted",
                ));
            }
        };
        let id = self.allocate()?;
        let retirement = self.retirement_ready.insert(RetirementWork::Route(id));
        match route.register_retirement(&retirement) {
            Ok(()) => {}
            Err(ServerDatagramRetirementRegistrationError::Retired) => return Ok(()),
            Err(ServerDatagramRetirementRegistrationError::AlreadyRegistered) => {
                return Err(RuntimeError::Protocol(
                    "response attachment retirement already has an owner",
                ));
            }
        }
        let structural_identity = cursor.identity();
        let structural = if let Some(&id) = self.structural_index.get(&structural_identity) {
            id
        } else {
            let id = self.allocate()?;
            self.structural_index
                .insert(structural_identity.clone(), id);
            self.structurals.insert(
                id,
                StructuralRow {
                    membership: self.ready.insert(Work::Structural(id)),
                    identity: structural_identity,
                    routes: BTreeSet::new(),
                    cursor,
                    wait: None,
                    terminal: false,
                },
            );
            id
        };
        let queue_identity = route.priority_queue();
        let queue = if let Some(&id) = self.queue_index.get(&queue_identity) {
            id
        } else {
            let id = self.allocate()?;
            self.queue_index.insert(queue_identity.clone(), id);
            self.queues.insert(
                id,
                QueueRow {
                    membership: self.ready.insert(Work::Queue(id)),
                    identity: queue_identity,
                    routes: BTreeSet::new(),
                    witness: None,
                    wait: None,
                    terminal: false,
                },
            );
            id
        };
        let native = if let Some(geometry) = route.native_encoding_geometry() {
            let cursor = geometry.sizing_capacity().clone();
            let identity = cursor.identity();
            Some(if let Some(&id) = self.native_index.get(&identity) {
                id
            } else {
                let id = self.allocate()?;
                self.native_index.insert(identity.clone(), id);
                self.natives.insert(
                    id,
                    NativeRow {
                        memberships: [
                            self.ready.insert(Work::Native(id, false)),
                            self.ready.insert(Work::Native(id, true)),
                        ],
                        identity,
                        routes: BTreeSet::new(),
                        cursor,
                        blocked: None,
                        too_small: None,
                        witnesses: [None, None],
                        waits: [None, None],
                        wait_cursors: [None, None],
                        terminal: false,
                    },
                );
                id
            })
        } else {
            None
        };
        self.route_index.insert(attachment, id);
        self.queues
            .get_mut(&queue)
            .expect("exact queue")
            .routes
            .insert(id);
        self.structurals
            .get_mut(&structural)
            .expect("exact structural source")
            .routes
            .insert(id);
        if let Some(native) = native {
            self.natives
                .get_mut(&native)
                .expect("exact native source")
                .routes
                .insert(id);
        }
        self.routes.insert(
            id,
            RouteRow {
                awaiting: None,
                retirement,
                route,
                queue,
                native,
                structural,
            },
        );
        self.source_view_changed()
    }

    pub(super) fn insert(
        &mut self,
        id: DatagramId,
        payload: Bytes,
        deadline: Instant,
    ) -> Result<(), RuntimeError> {
        if self
            .response_horizon
            .is_some_and(|previous| id.0 <= previous)
        {
            return Err(RuntimeError::Protocol(
                "nonmonotonic cached response identity",
            ));
        }
        let accounted = payload.len();
        self.response_bytes = self
            .response_bytes
            .checked_add(accounted)
            .ok_or(RuntimeError::Protocol("response cache accounting overflow"))?;
        self.response_horizon = Some(id.0);
        let comparison = self.compare_next_response_route();
        let membership = self.response_ready.insert(Work::Response(id.0));
        self.responses.insert(
            id.0,
            ResponseRow {
                check: None,
                checked: false,
                comparison,
                membership,
                ledger: ResponseLedger::owned(self.flow.clone(), id, payload, deadline),
                accounted,
                timer: Some(deadline),
                version: 0,
                links: BTreeSet::new(),
                cursor: CandidateCursor::default(),
                retiring: false,
                cancel_links: false,
            },
        );
        self.retained.insert(id.0);
        self.timers.insert((deadline, id.0));
        if self.over_limit() {
            self.maintenance_ready.schedule();
        }
        Ok(())
    }

    /// Takes the one original bounded ACK item. No publication occurs until its
    /// finite per-ID retirement ends. The worker does not receive a second item.
    pub(super) fn acknowledge(
        &mut self,
        source: ServerDatagramResponseFeedbackSource,
        ranges: Vec<OffsetRange>,
    ) -> Result<(), RuntimeError> {
        if !source.matches_response(&self.flow) {
            return Ok(());
        }
        if self.has_maintenance() {
            return Err(RuntimeError::Protocol(
                "response ACK maintenance overlapped",
            ));
        }
        self.ack = Some(AckMaintenance {
            source,
            ranges,
            range: 0,
            after: None,
            horizon: self.response_horizon,
            rediscover_shared_demands: false,
        });
        if self.source_witnesses != 0 {
            // Include an already-visited prefix: it may have acquired a real
            // waiter since that visit. ACK forbids installing another witness.
            match &mut self.source_sweep {
                Some(scan) => scan.again = true,
                None => {
                    self.source_sweep = Some(Sweep {
                        after: None,
                        horizon: self.next_source,
                        again: false,
                    })
                }
            }
        }
        self.maintenance_ready.schedule();
        Ok(())
    }
    /// Hold the original worker Attach until already-published retirement work
    /// ahead of this exact sentinel has been visited. Later drops do not move it.
    pub(super) fn begin_attachment(
        &mut self,
        route: &ServerDatagramResponseRoute,
    ) -> Result<bool, RuntimeError> {
        if !route.flow().same_flow(&self.flow) {
            return Err(RuntimeError::Protocol("foreign response attachment"));
        }
        if self.has_maintenance() {
            return Err(RuntimeError::Protocol(
                "overlapping response input maintenance",
            ));
        }
        if route.source_end().is_some() || self.route_index.contains_key(&route.attachment_key()) {
            return Ok(false);
        }
        let id = self.allocate()?;
        self.attach_fence = Some(AttachFence {
            membership: self
                .retirement_ready
                .insert(RetirementWork::AttachFence(id)),
            attachment: route.attachment_key(),
            reached: false,
        });
        Ok(true)
    }
    pub(super) fn attachment_ready(&self) -> bool {
        self.attach_fence
            .as_ref()
            .is_some_and(|fence| fence.reached)
    }
    pub(super) fn cancel_attachment(&mut self) {
        self.attach_fence = None;
    }
    pub(super) fn finish_attachment(
        &mut self,
        route: ServerDatagramResponseRoute,
    ) -> Result<(), RuntimeError> {
        let fence = self
            .attach_fence
            .take()
            .ok_or(RuntimeError::Protocol("missing response attachment fence"))?;
        if !fence.reached || fence.attachment != route.attachment_key() {
            return Err(RuntimeError::Protocol(
                "response attachment fence changed identity",
            ));
        }
        drop(fence);
        self.attach(route)
    }
    /// A request can only refresh an attachment whose OPEN was acknowledged.
    /// It cannot bypass distinct-attachment retirement debt admission.
    pub(super) fn refresh_attachment(
        &self,
        route: &ServerDatagramResponseRoute,
    ) -> Result<(), RuntimeError> {
        if !route.flow().same_flow(&self.flow) {
            return Err(RuntimeError::Protocol("foreign response attachment"));
        }
        if route.source_end().is_some() || self.route_index.contains_key(&route.attachment_key()) {
            return Ok(());
        }
        // An authenticated request can already own queue custody when native
        // termination removes this route from response selection. Logical flow,
        // attachment, registry and Product queue teardown need not have happened
        // yet. Consult only this missing-index slow path's exact native owner;
        // terminal evidence grants no output, reinsertion or registration reset.
        if route.native_encoding_geometry().is_some_and(|geometry| {
            match geometry.sizing_capacity().current() {
                Ok(_) => false,
                Err(
                    quinn::DatagramCapacityChangeError::ConnectionGone
                    | quinn::DatagramCapacityChangeError::ConnectionLost(_),
                ) => true,
            }
        }) {
            return Ok(());
        }
        Err(RuntimeError::Protocol(
            "request used an unacknowledged response attachment",
        ))
    }
    fn retirement_step(
        &mut self,
        key: Arc<crate::runtime::ready_queue::ReadyKey<RetirementWork>>,
    ) -> Result<(), RuntimeError> {
        match key.key() {
            RetirementWork::Route(id)
                if self
                    .routes
                    .get(&id)
                    .is_some_and(|row| row.retirement.matches(&key)) =>
            {
                // Birth gets one initial visit. Only the exact terminal producer
                // can requeue this key thereafter; no full live-inventory sweep.
                if self
                    .routes
                    .get(&id)
                    .expect("selected retirement route")
                    .route
                    .source_end()
                    .is_some()
                {
                    self.remove_route(id)?;
                }
            }
            RetirementWork::AttachFence(_)
                if self
                    .attach_fence
                    .as_ref()
                    .is_some_and(|fence| fence.membership.matches(&key)) =>
            {
                self.attach_fence
                    .as_mut()
                    .expect("selected attachment fence")
                    .reached = true;
            }
            _ => {}
        }
        Ok(())
    }
    /// One response work unit between ACK items. Alternate actual ready rows
    /// (including retiring cleanup) and genuine pending invalidation fanout.
    /// Both queues keep finite prefixes; ACK alone creates neither work class.
    pub(super) async fn service_between_ack_items(&mut self) -> Result<(), RuntimeError> {
        tokio::task::coop::consume_budget().await;
        if self.ack.is_some() {
            return Err(RuntimeError::Protocol(
                "response service inside ACK maintenance",
            ));
        }
        if self.ack_service_fanout_turn && self.fanout.is_some() {
            self.ack_service_fanout_turn = false;
            self.maintenance_fanout_step()?;
        } else if let Some(key) = self.response_ready.pop() {
            self.ack_service_fanout_turn = true;
            if let Work::Response(id) = key.key()
                && self
                    .responses
                    .get(&id)
                    .is_some_and(|row| row.membership.matches(&key))
            {
                self.response_step(id)?;
            }
        } else if self.fanout.is_some() {
            self.ack_service_fanout_turn = false;
            self.maintenance_fanout_step()?;
        }
        if self.fanout.is_some() {
            self.maintenance_ready.schedule();
        }
        Ok(())
    }

    pub(super) async fn step(&mut self) -> Result<(), RuntimeError> {
        poll_fn(|cx| self.poll_step(cx)).await
    }

    fn poll_step(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), RuntimeError>> {
        self.ready.register(cx.waker());
        self.response_ready.register(cx.waker());
        self.retirement_ready.register(cx.waker());
        let budget = std::task::ready!(tokio::task::coop::poll_proceed(cx));
        if let Some(&(due, id)) = self.timers.first()
            && due <= Instant::now()
        {
            self.timers.remove(&(due, id));
            let result = if let Some(response) = self.responses.get_mut(&id) {
                response.timer = None;
                // Advance before yielding: an ACK can gate the ready key on
                // the next turn. This step owns deadline rearming and any
                // continuation; no interval may leave expiry only in the FIFO.
                self.response_step(id)
            } else {
                Ok(())
            };
            budget.made_progress();
            return Poll::Ready(result);
        }
        // Alternate the two inherent readiness classes. A finite retirement
        // prefix progresses even with hot responses, without starving service.
        if self.retirement_turn
            && let Some(key) = self.retirement_ready.pop()
        {
            self.retirement_turn = false;
            let result = self.retirement_step(key);
            budget.made_progress();
            return Poll::Ready(result);
        }
        // Gated response keys stay linked. Filtering one FIFO would repeatedly
        // visit gated rows or block actual source progress behind its head.
        // Outside ACK, alternate the two nonempty inherent work classes.
        let response_eligible = self.ack.is_none();
        let key = if response_eligible && self.response_turn {
            self.response_ready.pop().or_else(|| self.ready.pop())
        } else {
            self.ready.pop().or_else(|| {
                response_eligible
                    .then(|| self.response_ready.pop())
                    .flatten()
            })
        };
        let Some(key) = key else {
            let Some(key) = self.retirement_ready.pop() else {
                return Poll::Pending;
            };
            self.retirement_turn = false;
            let result = self.retirement_step(key);
            budget.made_progress();
            return Poll::Ready(result);
        };
        self.retirement_turn = true;
        self.response_turn = !matches!(key.key(), Work::Response(_));
        let result = match key.key() {
            Work::Response(id)
                if self
                    .responses
                    .get(&id)
                    .is_some_and(|row| row.membership.matches(&key)) =>
            {
                self.response_step(id)
            }
            Work::Queue(id)
                if self
                    .queues
                    .get(&id)
                    .is_some_and(|row| row.membership.matches(&key)) =>
            {
                self.queue_step(id, &mut Context::from_waker(&Waker::from(key.clone())))
            }
            Work::Native(id, release)
                if self
                    .natives
                    .get(&id)
                    .is_some_and(|row| row.memberships[usize::from(release)].matches(&key)) =>
            {
                self.native_step(
                    id,
                    release,
                    &mut Context::from_waker(&Waker::from(key.clone())),
                )
            }
            Work::Structural(id)
                if self
                    .structurals
                    .get(&id)
                    .is_some_and(|row| row.membership.matches(&key)) =>
            {
                self.structural_step(id, &mut Context::from_waker(&Waker::from(key.clone())))
            }
            Work::Maintenance if self.maintenance_ready.matches(&key) => self.maintenance_step(),
            _ => Ok(()), // A selected old key can outlive cancellation, never membership.
        };
        budget.made_progress();
        Poll::Ready(result)
    }
}

impl Drop for ResponseOwner {
    fn drop(&mut self) {
        self.ready.close();
        self.response_ready.close();
        self.retirement_ready.close();
        self.attach_fence = None;
        self.responses.clear();
        self.queues.clear();
        self.natives.clear();
        self.structurals.clear();
        self.routes.clear();
    }
}

#[path = "response_owner_maintenance.rs"]
mod maintenance;
#[path = "response_owner_selection.rs"]
mod selection;
#[path = "response_owner_waits.rs"]
mod waits;

#[cfg(test)]
#[path = "tests_response_owner.rs"]
mod tests;
