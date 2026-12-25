//! Constant-sized response copy ownership over authenticated neutral routes.
//!
//! The flow owner owns live inventory and shared refusal predicates. This core
//! returns at most two exact settlements; it never silently consumes a refusal
//! while publishing another command or owns a response-by-attachment table.

#[cfg(test)]
use crate::protocol::DatagramFlowId;
use crate::protocol::DatagramId;
use crate::runtime::path::commands::{
    ServerDatagramNativeRefusal, ServerDatagramPrioritySlot, ServerDatagramWriteGuard,
    ServerDatagramWriteOutcome, ServerDatagramWriteReceipt, ServerDatagramWriteRefusal,
};
use crate::runtime::path::{
    ServerDatagramFlowAuthority, ServerDatagramMember, ServerDatagramResponseFeedbackSource,
    ServerDatagramResponseRoute, ServerDatagramResponseTiming, ServerDatagramRouteRefusal,
    ServerDatagramRouteSnapshot,
};
use crate::runtime::ready_queue::ReadyMembership;
use bytes::Bytes;
#[cfg(test)]
use std::sync::Arc;
use std::time::Duration;
#[cfg(test)]
use tokio::sync::Notify;
use tokio::time::Instant;

const MAX_POSSIBLE_EMISSIONS: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResponseRetirement {
    Acknowledged,
    Expired,
    Evicted,
    FlowClosed,
}

#[derive(Debug)]
pub(super) enum ResponsePublicationRefusal {
    Route(ServerDatagramRouteRefusal),
    WrongFlow,
    Retired,
    Expired,
    NoOpportunity,
    InvalidOpportunity,
    AttemptedMember,
    EmissionLimit,
}

/// Same-attempt evidence transferred to the shared owner before further
/// candidate selection. A synthetic standalone writer may omit native evidence;
/// the production owner requires it for actual native refusal variants.
pub(super) struct ResponseSettlement {
    pub(super) source: ServerDatagramResponseFeedbackSource,
    pub(super) refusal: ServerDatagramWriteRefusal,
    pub(super) native_refusal: Option<ServerDatagramNativeRefusal>,
}

struct Attempt {
    source: ServerDatagramResponseFeedbackSource,
    member: ServerDatagramMember,
    #[allow(
        dead_code,
        reason = "retain the complete immutable timing provenance paired with this attempt and its derived opportunity"
    )]
    timing: ServerDatagramResponseTiming,
    receipt: Option<ServerDatagramWriteReceipt>,
    settled: Option<ServerDatagramWriteOutcome>,
    opportunity: Duration,
    due: Option<Instant>,
    offered: bool,
}

pub(super) struct ResponseLedger {
    flow: ServerDatagramFlowAuthority,
    datagram_id: DatagramId,
    deadline: Instant,
    payload: Option<Bytes>,
    attempts: [Option<Attempt>; MAX_POSSIBLE_EMISSIONS],
    ready: bool,
    opportunity_open: bool,
    retired: Option<ResponseRetirement>,
    // The active owner uses its exact membership at publication. This legacy
    // Notify field exists only for isolated ownership/timing fixtures.
    #[cfg(test)]
    changed: Option<Arc<Notify>>,
}

impl ResponseLedger {
    pub(super) fn owned(
        flow: ServerDatagramFlowAuthority,
        datagram_id: DatagramId,
        payload: Bytes,
        deadline: Instant,
    ) -> Self {
        Self {
            flow,
            datagram_id,
            deadline,
            payload: Some(payload),
            attempts: [None, None],
            ready: true,
            opportunity_open: true,
            retired: None,
            #[cfg(test)]
            changed: None,
        }
    }

    #[cfg(test)]
    pub(super) fn new(
        flow: ServerDatagramFlowAuthority,
        datagram_id: DatagramId,
        payload: Bytes,
        deadline: Instant,
        changed: Arc<Notify>,
    ) -> Self {
        let mut result = Self::owned(flow, datagram_id, payload, deadline);
        result.changed = Some(changed);
        result
    }

    pub(super) fn payload(&self) -> Option<&Bytes> {
        self.payload.as_ref()
    }
    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(super) fn possible_emissions(&self) -> usize {
        self.attempts.iter().flatten().count()
    }
    pub(super) fn retired(&self) -> Option<ResponseRetirement> {
        self.retired
    }
    pub(super) fn has_attempted_member(&self, member: ServerDatagramMember) -> bool {
        self.attempts
            .iter()
            .flatten()
            .any(|attempt| attempt.member == member)
    }
    pub(super) fn opportunity_open(&self, now: Instant) -> bool {
        self.opportunity_open
            && self.retired.is_none()
            && !self.flow.is_retired()
            && self.payload.is_some()
            && now < self.deadline
            && self.possible_emissions() < MAX_POSSIBLE_EMISSIONS
    }
    pub(super) fn unanswered_offer(
        &self,
    ) -> Option<(
        crate::runtime::path::ServerDatagramResponseAttachmentKey,
        Duration,
    )> {
        let first = self
            .attempts
            .iter()
            .flatten()
            .find(|attempt| attempt.offered)?;
        Some((first.source.attachment_key(), first.opportunity))
    }

    pub(super) fn ready(&self, now: Instant) -> bool {
        self.ready && self.opportunity_open(now)
    }
    pub(super) fn park(&mut self) {
        self.ready = false;
    }

    /// Actual source/inventory progress may revisit an already-open opportunity;
    /// a readiness notification cannot advance a timer or grant another token.
    pub(super) fn current_routes_changed(&mut self) {
        if self.retired.is_none() && self.payload.is_some() && self.opportunity_open {
            self.ready = true;
        }
    }

    fn eligible_for(
        &self,
        route: &ServerDatagramResponseRoute,
    ) -> Result<(), ResponsePublicationRefusal> {
        if !route.flow().same_flow(&self.flow) {
            return Err(ResponsePublicationRefusal::WrongFlow);
        }
        if self.retired.is_some() || self.payload.is_none() || self.flow.is_retired() {
            return Err(ResponsePublicationRefusal::Retired);
        }
        if Instant::now() >= self.deadline {
            return Err(ResponsePublicationRefusal::Expired);
        }
        if self.has_attempted_member(route.member()) {
            return Err(ResponsePublicationRefusal::AttemptedMember);
        }
        if !self.ready {
            return Err(ResponsePublicationRefusal::NoOpportunity);
        }
        if self.possible_emissions() >= MAX_POSSIBLE_EMISSIONS {
            return Err(ResponsePublicationRefusal::EmissionLimit);
        }
        Ok(())
    }

    /// The actual owner membership is passed through the typed producer API;
    /// neither this ledger nor its receipt accepts an arbitrary Waker closure.
    pub(super) fn publish_keyed<K: Copy + Send + Sync + 'static>(
        &mut self,
        snapshot: ServerDatagramRouteSnapshot<'_>,
        opportunity: Duration,
        slot: Option<ServerDatagramPrioritySlot>,
        changed: &ReadyMembership<K>,
    ) -> Result<(), ResponsePublicationRefusal> {
        self.publish_inner(snapshot, opportunity, slot, PublicationWake::Keyed(changed))
    }

    #[cfg(test)]
    pub(super) fn publish(
        &mut self,
        snapshot: ServerDatagramRouteSnapshot<'_>,
        opportunity: Duration,
    ) -> Result<(), ResponsePublicationRefusal> {
        let changed = self.changed.clone().expect("standalone Notify fixture");
        self.publish_inner::<u64>(
            snapshot,
            opportunity,
            None,
            PublicationWake::Notify(&changed),
        )
    }

    #[cfg(test)]
    pub(super) fn publish_with_slot(
        &mut self,
        snapshot: ServerDatagramRouteSnapshot<'_>,
        opportunity: Duration,
        slot: ServerDatagramPrioritySlot,
    ) -> Result<(), ResponsePublicationRefusal> {
        let changed = self.changed.clone().expect("standalone Notify fixture");
        self.publish_inner::<u64>(
            snapshot,
            opportunity,
            Some(slot),
            PublicationWake::Notify(&changed),
        )
    }

    fn publish_inner<K: Copy + Send + Sync + 'static>(
        &mut self,
        snapshot: ServerDatagramRouteSnapshot<'_>,
        opportunity: Duration,
        slot: Option<ServerDatagramPrioritySlot>,
        changed: PublicationWake<'_, K>,
    ) -> Result<(), ResponsePublicationRefusal> {
        if opportunity.is_zero() {
            return Err(ResponsePublicationRefusal::InvalidOpportunity);
        }
        let route = snapshot.route().clone();
        self.eligible_for(&route)?;
        let timing = snapshot.timing;
        let payload = self.payload.as_ref().expect("eligible payload").clone();
        let reservation = match slot {
            Some(slot) => {
                snapshot.bind_response_slot(slot, self.datagram_id, payload, self.deadline)
            }
            None => snapshot.try_reserve_response(self.datagram_id, payload, self.deadline),
        }
        .map_err(ResponsePublicationRefusal::Route)?;
        let flow = self.flow.clone();
        reservation
            .commit_with(&flow, || {
                // Exact domain/registration/structural/attachment/deadline fences
                // precede this callback. No registry/native lock or hidden reap.
                // Unprocessed receipts conservatively keep their tokens occupied.
                self.eligible_for(&route)?;
                let now = Instant::now();
                let (guard, receipt) = match changed {
                    PublicationWake::Keyed(membership) => {
                        ServerDatagramWriteGuard::new_keyed(membership)
                    }
                    #[cfg(test)]
                    PublicationWake::Notify(notify) => {
                        ServerDatagramWriteGuard::new(notify.clone())
                    }
                };
                let position = self
                    .attempts
                    .iter()
                    .position(Option::is_none)
                    .expect("bounded free attempt");
                self.attempts[position] = Some(Attempt {
                    source: route.response_feedback_source(),
                    member: route.member(),
                    timing,
                    receipt: Some(receipt),
                    settled: None,
                    opportunity,
                    due: Some(
                        now.checked_add(opportunity)
                            .unwrap_or(self.deadline)
                            .min(self.deadline),
                    ),
                    offered: false,
                });
                self.ready = false;
                self.opportunity_open = false;
                Ok(guard)
            })
            .map_err(ResponsePublicationRefusal::Route)?
    }

    fn take_settlements(&mut self) -> [Option<ResponseSettlement>; MAX_POSSIBLE_EMISSIONS] {
        let mut refused = [None, None];
        let mut next = 0;
        for entry in &mut self.attempts {
            let Some(attempt) = entry.as_mut() else {
                continue;
            };
            let Some(outcome) = attempt.receipt.as_ref().and_then(|r| r.outcome()) else {
                continue;
            };
            if outcome == ServerDatagramWriteOutcome::NotAdmitted {
                let receipt = attempt.receipt.as_ref().expect("settled receipt");
                refused[next] = Some(ResponseSettlement {
                    source: attempt.source.clone(),
                    refusal: receipt
                        .refusal()
                        .expect("definite settlement includes reason"),
                    native_refusal: receipt.native_refusal(),
                });
                next += 1;
                *entry = None;
                self.ready = true;
                self.opportunity_open = true;
                continue;
            }
            if outcome == ServerDatagramWriteOutcome::Admitted && !attempt.offered {
                let accepted_at = attempt
                    .receipt
                    .as_ref()
                    .and_then(|r| r.admitted_at())
                    .expect("admission timestamp precedes release publication");
                attempt.due = Some(
                    accepted_at
                        .checked_add(attempt.opportunity)
                        .unwrap_or(self.deadline)
                        .min(self.deadline),
                );
            }
            attempt.settled = Some(outcome);
            attempt.receipt = None;
        }
        refused
    }

    /// At most two receipts and two opportunity transitions. Callers install
    /// returned shared negative evidence before any further candidate attempt.
    pub(super) fn advance(
        &mut self,
        now: Instant,
    ) -> [Option<ResponseSettlement>; MAX_POSSIBLE_EMISSIONS] {
        if self.retired.is_some() {
            return [None, None];
        }
        if self.flow.is_retired() {
            self.retire(ResponseRetirement::FlowClosed);
            return [None, None];
        }
        if now >= self.deadline {
            self.retire(ResponseRetirement::Expired);
            return [None, None];
        }
        let refused = self.take_settlements();
        for attempt in self.attempts.iter_mut().flatten() {
            if attempt.due.is_some_and(|due| due <= now) {
                attempt.due = None;
                attempt.offered = true;
                self.ready = true;
                self.opportunity_open = true;
            }
        }
        if self.possible_emissions() == MAX_POSSIBLE_EMISSIONS
            && self.attempts.iter().flatten().all(|attempt| {
                matches!(
                    attempt.settled,
                    Some(
                        ServerDatagramWriteOutcome::Admitted
                            | ServerDatagramWriteOutcome::EmissionUncertain
                    )
                )
            })
        {
            self.payload = None;
            self.ready = false;
            self.opportunity_open = false;
            for attempt in self.attempts.iter_mut().flatten() {
                attempt.due = None;
            }
        }
        refused
    }

    pub(super) fn next_wake(&self) -> Option<Instant> {
        if self.retired.is_some() {
            return None;
        }
        Some(
            self.attempts
                .iter()
                .flatten()
                .filter_map(|attempt| attempt.due)
                .fold(self.deadline, Instant::min),
        )
    }

    #[cfg(test)]
    pub(super) fn acknowledge(
        &mut self,
        source: &ServerDatagramResponseFeedbackSource,
        datagram_id: DatagramId,
    ) -> bool {
        if !source.matches_response(&self.flow)
            || datagram_id != self.datagram_id
            || self.retired.is_some()
        {
            return false;
        }
        self.retire(ResponseRetirement::Acknowledged);
        true
    }

    pub(super) fn retire(&mut self, reason: ResponseRetirement) {
        if self.retired.is_some() {
            return;
        }
        self.retired = Some(reason);
        self.payload = None;
        self.ready = false;
        self.opportunity_open = false;
        self.attempts = [None, None];
    }
}

enum PublicationWake<'a, K: Copy + Send + Sync + 'static> {
    Keyed(&'a ReadyMembership<K>),
    #[cfg(test)]
    Notify(&'a Arc<Notify>),
}

#[cfg(test)]
#[path = "tests_response_ledger.rs"]
mod tests;
