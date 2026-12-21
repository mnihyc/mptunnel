use super::*;
use crate::transport::quic::NativeDatagramPlanRefusal;

impl ResponseOwner {
    pub(super) fn sync_response(&mut self, id: Id) -> Result<(), RuntimeError> {
        let Some(row) = self.responses.get_mut(&id) else {
            return Ok(());
        };
        let bytes = row.ledger.payload().map_or(0, Bytes::len);
        self.response_bytes = self
            .response_bytes
            .checked_sub(row.accounted)
            .and_then(|value| value.checked_add(bytes))
            .ok_or(RuntimeError::Protocol("response cache accounting mismatch"))?;
        row.accounted = bytes;
        let timer = row.ledger.next_wake();
        if timer != row.timer {
            if let Some(old) = row.timer {
                self.timers.remove(&(old, id));
            }
            if let Some(new) = timer {
                self.timers.insert((new, id));
            }
            row.timer = timer;
        }
        Ok(())
    }

    pub(super) fn invalidate_response_witnesses(&mut self, id: Id) -> Result<(), RuntimeError> {
        let Some(row) = self.responses.get_mut(&id) else {
            return Ok(());
        };
        row.version = row.version.checked_add(1).ok_or(RuntimeError::Protocol(
            "response witness identity exhausted",
        ))?;
        row.cancel_links = !row.links.is_empty();
        row.cursor = CandidateCursor::default();
        row.membership.schedule();
        Ok(())
    }

    pub(super) fn retire_response(
        &mut self,
        id: Id,
        reason: ResponseRetirement,
    ) -> Result<(), RuntimeError> {
        let Some(row) = self.responses.get_mut(&id) else {
            return Ok(());
        };
        if row.retiring {
            return Ok(());
        }
        row.retiring = true;
        row.ledger.retire(reason);
        self.retained.remove(&id);
        self.invalidate_response_witnesses(id)?;
        self.sync_response(id)?;
        if self.retained.is_empty() && self.source_witnesses != 0 {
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
            self.maintenance_ready.schedule();
        }
        Ok(())
    }

    pub(super) fn response_step(&mut self, id: Id) -> Result<(), RuntimeError> {
        let now = Instant::now();
        let (settlements, altered, retirement) = {
            let row = self.responses.get_mut(&id).expect("selected response");
            let before = (
                row.ledger.possible_emissions(),
                row.ledger.opportunity_open(now),
                row.ledger.payload().map(Bytes::len),
            );
            let settlements = row.ledger.advance(now);
            let after = (
                row.ledger.possible_emissions(),
                row.ledger.opportunity_open(now),
                row.ledger.payload().map(Bytes::len),
            );
            (settlements, before != after, row.ledger.retired())
        };
        // Receipt extraction precedes every fresh native sample below. A wake's
        // cached cursor cannot clear evidence installed after that wake sampled.
        for settlement in settlements.into_iter().flatten() {
            self.settle_refusal(id, settlement)?;
        }
        if let Some(reason) = retirement {
            self.retire_response(id, reason)?;
        } else if altered {
            self.invalidate_response_witnesses(id)?;
        }
        self.sync_response(id)?;
        let cleanup = {
            let row = self
                .responses
                .get(&id)
                .expect("selected response retained until cleanup");
            (row.cancel_links || row.retiring)
                .then(|| row.links.first().copied())
                .flatten()
        };
        if let Some(work) = cleanup {
            self.cancel_witness(work)?;
            if self.ack.is_none() && !self.retained.is_empty() {
                self.rediscover_shared_demands()?;
            }
            self.responses
                .get(&id)
                .expect("cleanup response")
                .membership
                .schedule();
            return Ok(());
        }
        let row = self.responses.get_mut(&id).expect("selected response");
        row.cancel_links = false;
        if row.retiring {
            self.responses.remove(&id);
            return Ok(());
        }
        if self.ack.is_some() || !row.ledger.ready(now) {
            return Ok(());
        }
        if !row.cursor.active {
            row.cursor = CandidateCursor {
                active: true,
                horizon: self.next_source,
                after: None,
                tier: crate::scheduler::PathTier::default(),
                preferred: true,
                preferred_id: self.preferred,
                started_epoch: self.epoch,
            };
        }
        // One indexed inventory visit. A changing source queues a subsequent
        // finite pass; it never restarts this prefix or grants a copy token.
        let preferred_slot = self
            .responses
            .get(&id)
            .expect("candidate response")
            .cursor
            .preferred;
        let candidate = {
            let row = self.responses.get_mut(&id).expect("candidate response");
            if row.cursor.preferred {
                row.cursor.preferred = false;
                row.cursor
                    .preferred_id
                    .filter(|route| *route < row.cursor.horizon)
            } else {
                let lower = row.cursor.after.map_or(Unbounded, Excluded);
                let next = self
                    .routes
                    .range((lower, Excluded(row.cursor.horizon)))
                    .next()
                    .map(|(&id, _)| id);
                if let Some(next) = next {
                    row.cursor.after = Some(next);
                }
                next
            }
        };
        let Some(route_id) = candidate else {
            if preferred_slot {
                self.responses
                    .get(&id)
                    .expect("candidate response")
                    .membership
                    .schedule();
                return Ok(());
            }
            let row = self.responses.get_mut(&id).expect("candidate response");
            if let Some(next) = row.cursor.tier.next() {
                row.cursor.tier = next;
                row.cursor.preferred = true;
                row.cursor.after = None;
                row.membership.schedule();
            } else {
                let again = row.cursor.started_epoch != self.epoch;
                row.cursor = CandidateCursor::default();
                if again {
                    row.membership.schedule();
                } else {
                    row.ledger.park();
                }
            }
            return Ok(());
        };
        let row = self.responses.get(&id).expect("candidate response");
        // The preferred route is visited once per policy tier, not again by
        // the stable ordinal walk. A missing preferred route costs one unit.
        let duplicate_preferred =
            row.cursor.after == Some(route_id) && row.cursor.preferred_id == Some(route_id);
        let tier = row.cursor.tier;
        row.membership.schedule();
        if duplicate_preferred {
            return Ok(());
        }
        self.try_candidate(id, route_id, tier, None)
    }

    pub(super) fn try_candidate(
        &mut self,
        id: Id,
        route_id: Id,
        tier: crate::scheduler::PathTier,
        slot: Option<ServerDatagramPrioritySlot>,
    ) -> Result<(), RuntimeError> {
        if self.ack.is_some() {
            return Ok(());
        } // slot, if any, drops without rearm
        let Some(route) = self.routes.get(&route_id) else {
            return Ok(());
        };
        if route.route.source_end().is_some() {
            self.remove_route(route_id)?;
            return Ok(());
        }
        let authority = route.route.clone();
        let queue = route.queue;
        let Some(row) = self.responses.get(&id) else {
            return Ok(());
        };
        if row.retiring
            || !row.ledger.opportunity_open(Instant::now())
            || row.ledger.has_attempted_member(authority.member())
        {
            return Ok(());
        }
        let snapshot = match authority.observe() {
            Ok(snapshot) if snapshot.tier == tier => snapshot,
            Ok(_) | Err(ServerDatagramRouteRefusal::Ineligible) => return Ok(()),
            Err(ServerDatagramRouteRefusal::Retired) => {
                self.remove_route(route_id)?;
                return Ok(());
            }
            Err(ServerDatagramRouteRefusal::StaleAuthority) => return Ok(()),
            Err(_) => {
                return Err(RuntimeError::Protocol(
                    "invalid response observation provenance",
                ));
            }
        };
        if self.native_gate(id, route_id)? {
            return Ok(());
        }
        if slot.is_none()
            && self
                .queues
                .get(&queue)
                .is_some_and(|row| row.witness.is_some())
        {
            return Ok(()); // one actual mpsc reservation, no R-fold waiters
        }
        let opportunity = datagram_response_opportunity(snapshot.timing.peer);
        let result = {
            let response = self.responses.get_mut(&id).expect("eligible response");
            response.ledger.current_routes_changed();
            response
                .ledger
                .publish_keyed(snapshot, opportunity, slot, &response.membership)
        };
        match result {
            Ok(()) => {
                if self.preferred.is_none() {
                    self.preferred = Some(route_id);
                }
                self.invalidate_response_witnesses(id)?;
                self.sync_response(id)?;
            }
            Err(ResponsePublicationRefusal::Route(ServerDatagramRouteRefusal::QueueFull)) => {
                self.install_witness(Work::Queue(queue), id, route_id, true)?;
            }
            Err(ResponsePublicationRefusal::Route(
                ServerDatagramRouteRefusal::Retired | ServerDatagramRouteRefusal::QueueClosed,
            )) => self.remove_route(route_id)?,
            Err(ResponsePublicationRefusal::Route(
                ServerDatagramRouteRefusal::UnexpectedQueue(error),
            )) => return Err(error),
            Err(
                ResponsePublicationRefusal::WrongFlow
                | ResponsePublicationRefusal::InvalidOpportunity,
            ) => {
                return Err(RuntimeError::Protocol(
                    "invalid response publication contract",
                ));
            }
            Err(_) => {} // final fence refused; no token/native claim was made
        }
        Ok(())
    }

    /// Refresh the actual native producer, then apply only negative proofs.
    /// Planning never reserves bytes; the writer still makes the atomic call.
    pub(super) fn native_gate(&mut self, id: Id, route_id: Id) -> Result<bool, RuntimeError> {
        let Some(route) = self.routes.get(&route_id) else {
            return Ok(true);
        };
        let Some(native) = route.native else {
            return Ok(false);
        };
        let geometry = route
            .route
            .native_encoding_geometry()
            .expect("native route geometry")
            .clone();
        let bytes = self
            .responses
            .get(&id)
            .and_then(|r| r.ledger.payload())
            .map(Bytes::len)
            .ok_or(RuntimeError::Protocol("native demand without payload"))?;
        let current = match self
            .natives
            .get(&native)
            .expect("native source")
            .cursor
            .current()
        {
            Ok(current) => current,
            Err(_) => {
                let source = self.natives.get_mut(&native).expect("native source");
                source.terminal = true;
                source.memberships[0].schedule();
                self.remove_route(route_id)?;
                return Ok(true);
            }
        };
        self.refresh_native(native, current.clone());
        let release_matters = match geometry.plan(bytes, &current) {
            Ok(plan) => {
                let demand = Demand::from_charge(plan.timed_charge());
                let source = self.natives.get(&native).expect("native source");
                if source
                    .too_small
                    .as_ref()
                    .is_some_and(|limit| demand >= limit.demand)
                {
                    Some(false)
                } else if source
                    .blocked
                    .as_ref()
                    .is_some_and(|limit| demand >= limit.demand)
                {
                    Some(true)
                } else {
                    None
                }
            }
            Err(
                NativeDatagramPlanRefusal::Unavailable
                | NativeDatagramPlanRefusal::FragmentPayload
                | NativeDatagramPlanRefusal::FragmentCount,
            ) => Some(false),
            Err(
                NativeDatagramPlanRefusal::PayloadLimit | NativeDatagramPlanRefusal::LengthOverflow,
            ) => return Ok(true), // immutable codec/identity limit
            Err(NativeDatagramPlanRefusal::WrongConnection) => {
                return Err(RuntimeError::Protocol("foreign native response geometry"));
            }
        };
        if let Some(release_matters) = release_matters {
            self.install_witness(
                Work::Native(native, release_matters),
                id,
                route_id,
                release_matters,
            )?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(super) fn refresh_native(&mut self, id: Id, current: quinn::DatagramCapacityCursor) {
        let row = self.natives.get_mut(&id).expect("native source");
        if row
            .blocked
            .as_ref()
            .is_some_and(|threshold| threshold.cursor != current)
        {
            row.blocked = None;
        }
        if row
            .too_small
            .as_ref()
            .is_some_and(|threshold| !threshold.cursor.same_capability(&current))
        {
            row.too_small = None;
        }
        row.cursor = current;
    }

    pub(super) fn settle_refusal(
        &mut self,
        response: Id,
        settlement: ResponseSettlement,
    ) -> Result<(), RuntimeError> {
        if !settlement.source.matches_response(&self.flow) {
            return Err(RuntimeError::Protocol("foreign response receipt"));
        }
        let Some(&route_id) = self.route_index.get(&settlement.source.attachment_key()) else {
            return Ok(());
        };
        let route = self.routes.get(&route_id).expect("indexed route");
        use ServerDatagramWriteRefusal as Refusal;
        match settlement.refusal {
            Refusal::CancelledQueued | Refusal::Expired => Ok(()),
            Refusal::Abandoned => {
                if route.route.source_end().is_none() {
                    return Err(RuntimeError::Protocol(
                        "abandoned response without terminal source",
                    ));
                }
                self.remove_route(route_id)
            }
            Refusal::NativeTerminal => self.remove_route(route_id),
            Refusal::NativeBlocked(ref cursor) | Refusal::NativeQueueTooSmall(ref cursor) => {
                let native = route
                    .native
                    .ok_or(RuntimeError::Protocol("native receipt on nonnative route"))?;
                let evidence = settlement.native_refusal.ok_or(RuntimeError::Protocol(
                    "native receipt omitted demand evidence",
                ))?;
                let charge = evidence.charge().ok_or(RuntimeError::Protocol(
                    "native receipt omitted preflight charge",
                ))?;
                if evidence.capacity() != cursor
                    || !route
                        .route
                        .native_encoding_geometry()
                        .is_some_and(|geometry| geometry.same_framing(evidence.geometry()))
                    || !evidence
                        .geometry()
                        .sizing_capacity()
                        .same_connection(cursor)
                    || cursor.identity()
                        != self.natives.get(&native).expect("native source").identity
                {
                    return Err(RuntimeError::Protocol("native receipt provenance mismatch"));
                }
                let current = match cursor.current() {
                    Ok(current) => current,
                    Err(_) => return self.remove_route(route_id),
                };
                self.refresh_native(native, current.clone());
                let release = matches!(&settlement.refusal, Refusal::NativeBlocked(_));
                // Encoding can span a capability change. An old layout refusal
                // is not evidence against a plan recomputed with new geometry.
                let compatible = evidence
                    .geometry()
                    .sizing_capacity()
                    .same_capability(&current);
                let relevant = if release {
                    cursor == &current
                } else {
                    cursor.same_capability(&current)
                };
                if compatible && relevant {
                    let row = self.natives.get_mut(&native).expect("native source");
                    let target = if release {
                        &mut row.blocked
                    } else {
                        &mut row.too_small
                    };
                    let demand = Demand::from_charge(charge);
                    if target.as_ref().is_none_or(|old| demand < old.demand) {
                        *target = Some(Threshold {
                            cursor: current,
                            demand,
                        });
                    }
                }
                Ok(())
            }
            Refusal::NativePayloadTooLarge(Some(ref cursor)) => {
                let evidence = settlement.native_refusal.ok_or(RuntimeError::Protocol(
                    "native geometry refusal omitted evidence",
                ))?;
                if evidence.capacity() != cursor
                    || evidence.charge().is_some()
                    || !route
                        .route
                        .native_encoding_geometry()
                        .is_some_and(|geometry| geometry.same_framing(evidence.geometry()))
                    || !evidence
                        .geometry()
                        .sizing_capacity()
                        .same_connection(cursor)
                {
                    return Err(RuntimeError::Protocol(
                        "native geometry refusal provenance mismatch",
                    ));
                }
                // No payload-length guess is cached: the next candidate step
                // recomputes the real checked plan against current capability.
                let _ = response;
                Ok(())
            }
            Refusal::NativePayloadTooLarge(None) => Ok(()), // immutable encoder limit, checked by plan
            Refusal::Unspecified | Refusal::EncodingFailed | Refusal::OperationFailed => Err(
                RuntimeError::Protocol("response writer violated typed publication contract"),
            ),
        }
    }
}
