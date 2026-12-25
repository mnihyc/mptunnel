use super::*;
use crate::transport::quic::NativeDatagramPlanRefusal;

impl ResponseRow {
    fn visit_first(&mut self, route: Id) {
        self.cursor.preferred_id = Some(route);
        self.cursor.preferred = true;
        self.membership.continue_head();
    }
}

impl ResponseOwner {
    /// Rotate through the admitted inventory without a per-packet scan.
    /// The current preference can occur only once in the ordered walk.
    pub(super) fn compare_next_response_route(&mut self) -> Option<ResponseComparison> {
        let incumbent = self.preferred?;
        if self.routes.len() < 2 {
            return None;
        }
        let after = self.compared_through.map_or(Unbounded, Excluded);
        let (&other, route) = self
            .routes
            .range((after, Unbounded))
            .chain(self.routes.iter())
            .find(|(id, _)| **id != incumbent)?;
        self.compared_through = Some(other);
        let current = route.route.observe().ok()?;
        let timing = current.timing.peer;
        Some(ResponseComparison {
            incumbent,
            other,
            tier: current.tier,
            price: ResponsePrice::Alternative(DatagramResponsePrice::measured(timing)?),
        })
    }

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
        let timer = row.ledger.next_wake().map(|t| {
            row.check
                .as_ref()
                .map_or(t, |check| t.min(check.proof.until))
        });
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
        row.check = None;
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
        let (settlements, altered, retirement, missed) = {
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
            let missed = if !before.1 && after.1 && after.0 == 1 && self.routes.len() > 1 {
                row.ledger.unanswered_offer()
            } else {
                None
            };
            (settlements, before != after, row.ledger.retired(), missed)
        };
        // Receipt extraction precedes every fresh native sample below. A wake's
        // cached cursor cannot clear evidence installed after that wake sampled.
        for settlement in settlements.into_iter().flatten() {
            self.settle_refusal(id, settlement)?;
        }
        if let Some((attachment, opportunity)) = missed
            && let Some(source) = self.route_index.get(&attachment)
            && let Some(entry) = self.routes.get_mut(source)
            && entry.route.identity().underlay == crate::protocol::UnderlayProtocol::Tcp
            && let Ok(snapshot) = entry.route.observe()
            && snapshot.timing.peer.is_observed()
            && !entry
                .awaiting
                .is_some_and(|p| p.unanswered(snapshot.round_trip, now))
            && let Some(proof) = snapshot.check_tcp_service(self.max_payload, opportunity)
        {
            entry.awaiting = Some(
                proof
                    .for_missed_feedback(self.responses[&id].ledger.deadline(), self.probe_horizon),
            );
        }
        if let Some(reason) = retirement {
            self.retire_response(id, reason)?;
        } else if altered {
            self.invalidate_response_witnesses(id)?;
        }
        // A paid attempt keeps its feedback clock. Only the choice of a
        // second route waits for a check, never the active response owner.
        if let Some(row) = self.responses.get_mut(&id)
            && let Some(check) = &mut row.check
            && check.ready(now, row.membership.handle().clone().into())
        {
            let check = row.check.take().unwrap();
            let now = Instant::now();
            let verified = self
                .routes
                .get(&check.tested)
                .filter(|r| r.route.identity().path_instance_id == check.proof.instance)
                .and_then(|r| r.route.observe().ok())
                .is_some_and(|s| check.proof.confirmed(s.round_trip, now));
            let preferred = if verified { check.tested } else { check.other };
            row.cursor.after = None;
            row.visit_first(preferred);
            #[cfg(feature = "lab-diagnostics")]
            crate::lab_diagnostics::lab_diagnostic(
                "datagram_verification",
                format_args!(
                    "role_key=response id={} verified={} path={} cost_us={}",
                    id,
                    verified,
                    check.tested,
                    now.duration_since(check.proof.since).as_micros()
                ),
            );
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
        if row.check.is_some() || !row.ledger.ready(now) {
            return Ok(());
        }
        if self.ack.is_some() {
            // Timers can run while normal response turns are gated. A
            // completed comparison may have consumed the only wake. Keep
            // its exact key queued until ACK maintenance can retire it or
            // selection can recheck the result.
            row.membership.schedule();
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
                delayed: false,
                fallback: false,
            };
        }
        // Visit one actual source. Rotating on an empty preference lets
        // the next response use a newly established preference ahead of
        // this one. Changes to the inventory still wait for another pass.
        let cursor = &mut row.cursor;
        let preferred = std::mem::take(&mut cursor.preferred)
            .then_some(cursor.preferred_id)
            .flatten()
            .filter(|id| *id < cursor.horizon);
        let candidate = preferred.or_else(|| {
            let lower = cursor.after.map_or(Unbounded, Excluded);
            let (&next, _) = self
                .routes
                .range((lower, Excluded(cursor.horizon)))
                .next()?;
            cursor.after = Some(next);
            Some(next)
        });
        let Some(route_id) = candidate else {
            if row.cursor.delayed && !row.cursor.fallback {
                // All earlier choices refused. The unpaid members retain
                // all rights before moving to a higher-cost policy tier.
                row.cursor.fallback = true;
                row.cursor.preferred = true;
                row.cursor.after = None;
                row.membership.schedule();
            } else if let Some(next) = row.cursor.tier.next() {
                row.cursor.delayed = false;
                row.cursor.fallback = false;
                row.cursor.tier = next;
                row.cursor.preferred = true;
                row.cursor.after = None;
                row.membership.schedule();
                if self.preferred.is_none() {
                    row.membership.continue_head();
                }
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
        // The preferred route is visited once per policy tier, not again by
        // the stable ordinal walk.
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
        let Some(row) = self.responses.get_mut(&id) else {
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
            Ok(_) if self.preferred.is_none() && slot.is_none() => {
                // Skipping an ordinal in a different tier is navigation,
                // not an attempt. Keep the first discovery's position
                // until a real attempt or the end of its finite pass.
                row.membership.continue_head();
                return Ok(());
            }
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
        if slot.is_none()
            && !row.cursor.fallback
            && route
                .awaiting
                .is_some_and(|check| check.unanswered(snapshot.round_trip, Instant::now()))
        {
            row.cursor.delayed = true;
            return Ok(());
        }
        // Only a new response's first preference visit can change the
        // order. A held slot, a replay and the ordinal fallback never do.
        let first = row.ledger.possible_emissions() == 0;
        let peer = snapshot.timing.peer;
        if !first && !row.checked && !row.cursor.fallback && slot.is_none() && self.routes.len() > 2
        {
            row.checked = true;
            // A single additional quote from the same frozen inventory.
            // Inspect at most the ordinary candidate, the charged member
            // and one other. The ordinary pass retains every fallback.
            let contender = self
                .routes
                .range(..row.cursor.horizon)
                .take(3)
                .find(|(k, r)| {
                    **k != route_id
                        && r.route.member() != authority.member()
                        && !row.ledger.has_attempted_member(r.route.member())
                });
            let remaining = row
                .ledger
                .deadline()
                .saturating_duration_since(Instant::now());
            if let Some((&other, entry)) = contender
                && let Ok(b) = entry.route.observe()
                && b.tier == tier
                && !entry
                    .awaiting
                    .is_some_and(|p| p.unanswered(b.round_trip, Instant::now()))
                && let Some((i, budget)) = super::super::policy::check_budget(
                    (authority.identity().underlay, peer),
                    (entry.route.identity().underlay, b.timing.peer),
                    remaining,
                )
            {
                let (tested, other, probe) = if i == 0 {
                    (route_id, other, &snapshot)
                } else {
                    (other, route_id, &b)
                };
                if let Some(proof) = probe.check_tcp_service(self.max_payload, budget) {
                    row.check = Some(Box::new(super::super::policy::RecoveryChoice {
                        tested,
                        other,
                        proof,
                        answer: probe.service_confirmation(proof),
                    }));
                    // Arm on this exact response's next cooperative turn.
                    row.membership.schedule();
                    return self.sync_response(id);
                }
            }
        }
        let mut promote = false;
        let mut observed_price = None;
        if first
            && slot.is_none()
            && row.cursor.after.is_none()
            && row.cursor.preferred_id == Some(route_id)
            && let Some(mut bid) = row.comparison.take()
            && Some(bid.incumbent) == self.preferred
            && tier == bid.tier
        {
            observed_price = DatagramResponsePrice::measured(peer);
            match bid.price {
                ResponsePrice::Alternative(other) if route_id == bid.incumbent => {
                    if let Some(current) = observed_price
                        && other.precedes(current)
                    {
                        bid.price = ResponsePrice::Incumbent(current);
                        row.comparison = Some(bid);
                        row.visit_first(bid.other);
                        return Ok(());
                    }
                }
                ResponsePrice::Incumbent(current) if route_id == bid.other => {
                    // Recheck the same comparison before spending a reservation.
                    if observed_price.is_none_or(|other| !other.precedes(current)) {
                        row.visit_first(bid.incumbent);
                        return Ok(());
                    }
                    promote = true;
                }
                _ => {}
            }
        }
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
        let opportunity = observed_price.map_or_else(
            || datagram_response_opportunity(peer),
            |price| price.opportunity,
        );
        let result = {
            let response = self.responses.get_mut(&id).expect("eligible response");
            response.ledger.current_routes_changed();
            response
                .ledger
                .publish_keyed(snapshot, opportunity, slot, &response.membership)
        };
        match result {
            Ok(()) => {
                if self.preferred.is_none() || promote {
                    self.preferred = Some(route_id);
                }
                self.responses
                    .get_mut(&id)
                    .expect("published response")
                    .comparison = None;
                #[cfg(feature = "lab-diagnostics")]
                crate::lab_diagnostics::lab_diagnostic(
                    "server_datagram_response_published",
                    format_args!(
                        "flow_id={} datagram_id={} routes={} underlay={:?} first={} elected={} observed={} srtt_ms={} opportunity_us={}",
                        self.flow.flow_id().0,
                        id,
                        self.routes.len(),
                        authority.identity().underlay,
                        first,
                        promote,
                        peer.is_observed(),
                        peer.srtt_ms(),
                        opportunity.as_micros()
                    ),
                );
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
