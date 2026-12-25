use super::*;

impl ResponseOwner {
    pub(super) fn witness_valid(&self, witness: Witness) -> bool {
        if self.ack.is_some() {
            return false;
        }
        let Some(route) = self.routes.get(&witness.route) else {
            return false;
        };
        self.responses.get(&witness.response).is_some_and(|row| {
            !row.retiring
                && row.version == witness.version
                && row.ledger.opportunity_open(Instant::now())
                && !row.ledger.has_attempted_member(route.route.member())
        }) && route.route.source_end().is_none()
    }

    pub(super) fn cancel_witness(&mut self, work: Work) -> Result<(), RuntimeError> {
        let witness = match work {
            Work::Queue(id) => self.queues.get_mut(&id).and_then(|row| {
                row.wait = None;
                row.witness.take()
            }),
            Work::Native(id, release) => self.natives.get_mut(&id).and_then(|row| {
                row.waits[usize::from(release)] = None;
                row.wait_cursors[usize::from(release)] = None;
                row.witnesses[usize::from(release)].take()
            }),
            _ => return Err(RuntimeError::Protocol("nondemand source used as witness")),
        };
        if let Some(witness) = witness {
            if let Some(ack) = self.ack.as_mut() {
                ack.rediscover_shared_demands = true;
            }
            self.source_witnesses =
                self.source_witnesses
                    .checked_sub(1)
                    .ok_or(RuntimeError::Protocol(
                        "response source witness count underflow",
                    ))?;
            if let Some(response) = self.responses.get_mut(&witness.response) {
                response.links.remove(&work);
            }
        }
        Ok(())
    }

    pub(super) fn install_witness(
        &mut self,
        work: Work,
        response: Id,
        route: Id,
        release_matters: bool,
    ) -> Result<(), RuntimeError> {
        if self.ack.is_some() {
            return Ok(());
        }
        let old = match work {
            Work::Queue(id) => self.queues.get(&id).and_then(|row| row.witness),
            Work::Native(id, release) => self
                .natives
                .get(&id)
                .and_then(|row| row.witnesses[usize::from(release)]),
            _ => return Err(RuntimeError::Protocol("nondemand source used as witness")),
        };
        if old.is_some_and(|old| self.witness_valid(old)) {
            return Ok(());
        }
        self.cancel_witness(work)?;
        let row = self.responses.get_mut(&response).expect("demand response");
        if row.retiring || !row.ledger.opportunity_open(Instant::now()) {
            return Ok(());
        }
        let witness = Witness {
            response,
            route,
            version: row.version,
            release_matters,
        };
        let source_witnesses =
            self.source_witnesses
                .checked_add(1)
                .ok_or(RuntimeError::Protocol(
                    "response source witness count overflow",
                ))?;
        row.links.insert(work);
        match work {
            Work::Queue(id) => {
                let row = self.queues.get_mut(&id).expect("demand queue");
                row.witness = Some(witness);
                row.membership.schedule();
            }
            Work::Native(id, release) => {
                debug_assert_eq!(release, release_matters);
                let row = self.natives.get_mut(&id).expect("demand native source");
                row.witnesses[usize::from(release)] = Some(witness);
                row.wait_cursors[usize::from(release)] = Some(row.cursor.clone());
                row.memberships[usize::from(release)].schedule();
            }
            _ => unreachable!("validated demand key"),
        }
        self.source_witnesses = source_witnesses;
        Ok(())
    }

    pub(super) fn queue_step(&mut self, id: Id, cx: &mut Context<'_>) -> Result<(), RuntimeError> {
        let work = Work::Queue(id);
        if self.queues.get(&id).expect("selected queue").terminal {
            if let Some(route) = self
                .queues
                .get(&id)
                .and_then(|row| row.routes.first().copied())
            {
                self.remove_route(route)?;
            }
            if let Some(row) = self.queues.get(&id) {
                row.membership.schedule();
            }
            return Ok(());
        }
        let witness = self.queues.get(&id).expect("selected queue").witness;
        let Some(witness) = witness else {
            return Ok(());
        };
        if !self.witness_valid(witness) {
            self.cancel_witness(work)?;
            if self.ack.is_none() && !self.retained.is_empty() {
                self.rediscover_shared_demands()?;
            }
            return Ok(());
        }
        let mut wait = {
            let row = self.queues.get_mut(&id).expect("selected queue");
            row.wait
                .take()
                .unwrap_or_else(|| Box::pin(row.identity.clone().reserve()))
        };
        match wait.as_mut().poll(cx) {
            Poll::Pending => self.queues.get_mut(&id).expect("selected queue").wait = Some(wait),
            Poll::Ready(Err(_)) => {
                self.cancel_witness(work)?;
                self.queues.get_mut(&id).expect("selected queue").terminal = true;
                self.queues
                    .get(&id)
                    .expect("selected queue")
                    .membership
                    .schedule();
                self.source_view_changed()?;
            }
            Poll::Ready(Ok(slot)) => {
                // Own exactly one real permit and consume it for its concrete
                // witness in this same work unit. No scan, await or ready-slot
                // retention excludes control while searching other responses.
                self.cancel_witness(work)?;
                if self.witness_valid(witness) {
                    let tier = self
                        .routes
                        .get(&witness.route)
                        .and_then(|route| route.route.observe().ok().map(|snapshot| snapshot.tier));
                    if let Some(tier) = tier {
                        self.try_candidate(witness.response, witness.route, tier, Some(slot))?;
                    }
                }
                // The old demand has been consumed or proven stale. Discover
                // another witness through a finite pass, never drop/reserve the
                // same stale permit merely to synthesize an admission wake.
                if self.ack.is_none() && !self.retained.is_empty() {
                    self.rediscover_shared_demands()?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn native_step(
        &mut self,
        id: Id,
        release: bool,
        cx: &mut Context<'_>,
    ) -> Result<(), RuntimeError> {
        let class = usize::from(release);
        let work = Work::Native(id, release);
        if self
            .natives
            .get(&id)
            .expect("selected native source")
            .terminal
        {
            if let Some(route) = self
                .natives
                .get(&id)
                .and_then(|row| row.routes.first().copied())
            {
                self.remove_route(route)?;
            }
            if let Some(row) = self.natives.get(&id) {
                row.memberships[class].schedule();
            }
            return Ok(());
        }
        let Some(witness) = self
            .natives
            .get(&id)
            .expect("selected native source")
            .witnesses[class]
        else {
            return Ok(());
        };
        if !self.witness_valid(witness) {
            self.cancel_witness(work)?;
            if self.ack.is_none() && !self.retained.is_empty() {
                self.rediscover_shared_demands()?;
            }
            return Ok(());
        }
        debug_assert_eq!(witness.release_matters, release);
        let mut wait = {
            let row = self.natives.get_mut(&id).expect("selected native source");
            row.waits[class].take().unwrap_or_else(|| {
                let cursor = row.wait_cursors[class]
                    .as_ref()
                    .expect("same-negative witness cursor");
                if release {
                    Box::pin(cursor.changed())
                } else {
                    Box::pin(cursor.capability_changed())
                }
            })
        };
        match wait.as_mut().poll(cx) {
            Poll::Pending => {
                self.natives
                    .get_mut(&id)
                    .expect("selected native source")
                    .waits[class] = Some(wait)
            }
            Poll::Ready(result) => {
                self.cancel_witness(work)?;
                // Never compare a possibly older Ready result to receipts
                // ingested after it sampled. Refresh only now, under its exact
                // native owner; newly reaped receipts do their own later sample.
                let fresh = result.and_then(|cursor| cursor.current());
                match fresh {
                    Ok(current) => self.refresh_native(id, current),
                    Err(_) => {
                        let row = self.natives.get_mut(&id).expect("selected native source");
                        row.terminal = true;
                        row.memberships[class].schedule();
                    }
                }
                self.source_view_changed()?;
            }
        }
        Ok(())
    }

    pub(super) fn structural_step(
        &mut self,
        id: Id,
        cx: &mut Context<'_>,
    ) -> Result<(), RuntimeError> {
        let row = self
            .structurals
            .get_mut(&id)
            .expect("selected structural source");
        if row.terminal {
            if let Some(route) = row.routes.first().copied() {
                self.remove_route(route)?;
            }
            if let Some(row) = self.structurals.get(&id) {
                row.membership.schedule();
            }
            return Ok(());
        }
        let mut wait = row
            .wait
            .take()
            .unwrap_or_else(|| Box::pin(row.cursor.changed()));
        match wait.as_mut().poll(cx) {
            Poll::Pending => {
                self.structurals
                    .get_mut(&id)
                    .expect("selected structural source")
                    .wait = Some(wait)
            }
            Poll::Ready(result) => {
                let row = self
                    .structurals
                    .get_mut(&id)
                    .expect("selected structural source");
                match result.and_then(|cursor| cursor.current()) {
                    Ok(cursor) => row.cursor = cursor,
                    Err(ServerCarrierPathStructuralEnd::Retired) => row.terminal = true,
                    Err(ServerCarrierPathStructuralEnd::EpochExhausted) => {
                        return Err(RuntimeError::Protocol(
                            "response structural epoch exhausted",
                        ));
                    }
                }
                row.membership.schedule(); // arm next generation or retire one alias
                self.source_view_changed()?;
            }
        }
        Ok(())
    }

    pub(super) fn remove_route(&mut self, id: Id) -> Result<(), RuntimeError> {
        let Some(route) = self.routes.remove(&id) else {
            return Ok(());
        };
        let RouteRow {
            retirement,
            route,
            queue,
            native,
            structural,
            ..
        } = route;
        drop(retirement);
        self.route_index.remove(&route.attachment_key());
        if self.preferred == Some(id) {
            self.preferred = None;
        }
        if self
            .queues
            .get(&queue)
            .and_then(|row| row.witness)
            .is_some_and(|w| w.route == id)
        {
            self.cancel_witness(Work::Queue(queue))?;
        }
        let empty = self.queues.get_mut(&queue).is_some_and(|row| {
            row.routes.remove(&id);
            row.routes.is_empty()
        });
        if empty {
            self.cancel_witness(Work::Queue(queue))?;
            let row = self.queues.remove(&queue).expect("empty queue group");
            self.queue_index.remove(&row.identity);
        }
        if let Some(native) = native {
            for release in [false, true] {
                if self
                    .natives
                    .get(&native)
                    .and_then(|row| row.witnesses[usize::from(release)])
                    .is_some_and(|w| w.route == id)
                {
                    self.cancel_witness(Work::Native(native, release))?;
                }
            }
            let empty = self.natives.get_mut(&native).is_some_and(|row| {
                row.routes.remove(&id);
                row.routes.is_empty()
            });
            if empty {
                for release in [false, true] {
                    self.cancel_witness(Work::Native(native, release))?;
                }
                let row = self.natives.remove(&native).expect("empty native group");
                self.native_index.remove(&row.identity);
            }
        }
        let empty = self.structurals.get_mut(&structural).is_some_and(|row| {
            row.routes.remove(&id);
            row.routes.is_empty()
        });
        if empty {
            let row = self
                .structurals
                .remove(&structural)
                .expect("empty structural group");
            self.structural_index.remove(&row.identity);
        }
        self.source_view_changed()
    }
}
