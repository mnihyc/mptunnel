//! Resumable owner maintenance. Each visit handles one actual row or range.
//!
//! Source/lifetime horizons are exclusive `next_source` values; response and
//! ACK horizons are inclusive, already-admitted response IDs. No numeric-ID
//! gaps are walked. Native operations are never polled or dropped under the
//! ReadyQueue mutex.
use super::*;

impl ResponseOwner {
    pub(super) fn maintenance_step(&mut self) -> Result<(), RuntimeError> {
        if self.ack.is_some() {
            // No publication or source-witness rearming is allowed during ACK.
            // Once every concrete waiter is cancelled, unrelated structural or
            // idle-prefix work need not hold up per-ID ACK retirement. Its saved
            // sweep continues after the gate without losing its finite prefix.
            if self.source_witnesses != 0 {
                if self.source_sweep.is_none() {
                    return Err(RuntimeError::Protocol(
                        "response ACK has no witness cancellation sweep",
                    ));
                }
                self.maintenance_source_step()?;
            } else {
                self.maintenance_ack_step()?;
            }
            self.maintenance_reschedule();
            return Ok(());
        }

        // These three slots are the inherent maintenance categories, not a work
        // quantum. Inspect at most three presence bits and perform exactly one
        // category visit. Continuous fanout cannot monopolize lifecycle work.
        let pending = [
            self.over_limit(),
            self.source_sweep.is_some(),
            self.fanout.is_some(),
        ];
        let category_count = pending.len();
        let start = self.maintenance_turn % category_count;
        for offset in 0..category_count {
            let category = (start + offset) % category_count;
            if !pending[category] {
                continue;
            }
            self.maintenance_turn = (category + 1) % category_count;
            match category {
                0 => self.maintenance_eviction_step()?,
                1 => self.maintenance_source_step()?,
                2 => self.maintenance_fanout_step()?,
                _ => unreachable!("three maintenance categories"),
            }
            break;
        }
        self.maintenance_reschedule();
        Ok(())
    }

    fn maintenance_reschedule(&self) {
        if self.ack.is_some()
            || self.over_limit()
            || self.source_sweep.is_some()
            || self.fanout.is_some()
        {
            self.maintenance_ready.schedule();
        }
    }

    fn maintenance_eviction_step(&mut self) -> Result<(), RuntimeError> {
        // The retained index excludes rows whose payload is already retired
        // but whose witness links are still being cleaned up. Counting those
        // rows again would over-evict live responses while cleanup is deferred.
        let id = self
            .retained
            .first()
            .copied()
            .ok_or(RuntimeError::Protocol(
                "over-limit response cache has no retained response",
            ))?;
        self.retire_response(id, ResponseRetirement::Evicted)
    }

    // Called only once every concrete source witness is cancelled under the
    // ACK publication gate. Structural observers hold no Product permits. The
    // worker still services one response step before receiving the next item.
    fn maintenance_ack_step(&mut self) -> Result<(), RuntimeError> {
        let Some(ack) = self.ack.as_ref() else {
            return Ok(());
        };
        if !ack.source.matches_response(&self.flow) {
            return Err(RuntimeError::Protocol("response ACK source changed flow"));
        }
        if ack.range == ack.ranges.len() {
            let rediscover = ack.rediscover_shared_demands;
            self.ack = None;
            if rediscover && !self.retained.is_empty() {
                self.rediscover_shared_demands()?;
            }
            // Gated response keys retain custody, structural observers belong
            // to attachments, and ACK itself changes no candidate source view.
            return Ok(());
        }
        let range = ack.ranges[ack.range];
        let Some(horizon) = ack.horizon else {
            let ack = self.ack.as_mut().expect("current ACK item");
            ack.range += 1;
            ack.after = None;
            return Ok(());
        };
        if range.start >= range.end || range.start > horizon {
            let ack = self.ack.as_mut().expect("current ACK item");
            ack.range += 1;
            ack.after = None;
            return Ok(());
        }
        // A valid half-open range has end > 0. Clipping its inclusive final ID
        // avoids horizon + 1 and remains valid at the u64 boundary.
        let last = (range.end - 1).min(horizon);
        let next = if ack.after.is_some_and(|after| after >= last) {
            None
        } else {
            let lower = match ack.after {
                Some(after) if after >= range.start => Excluded(after),
                _ => Included(range.start),
            };
            self.responses
                .range((lower, Included(last)))
                .next()
                .map(|(&id, _)| id)
        };
        match next {
            Some(id) => {
                self.ack.as_mut().expect("current ACK item").after = Some(id);
                // All response ledgers were minted from this exact owner flow.
                // Retirement remains per ID; later queued rows may still start
                // before their own maintenance visit, as the contract permits.
                self.retire_response(id, ResponseRetirement::Acknowledged)?;
            }
            None => {
                let ack = self.ack.as_mut().expect("current ACK item");
                ack.range += 1;
                ack.after = None;
            }
        }
        Ok(())
    }

    pub(super) fn maintenance_fanout_step(&mut self) -> Result<(), RuntimeError> {
        let Some(mut scan) = self.fanout.take() else {
            return Ok(());
        };
        let next = if scan.after.is_some_and(|after| after >= scan.horizon) {
            None
        } else {
            let lower = scan.after.map_or(Unbounded, Excluded);
            self.responses
                .range((lower, Included(scan.horizon)))
                .next()
                .map(|(&id, _)| id)
        };
        if let Some(id) = next {
            scan.after = Some(id);
            self.fanout = Some(scan);
            let row = self.responses.get_mut(&id).expect("selected response");
            row.ledger.current_routes_changed();
            row.membership.schedule();
        } else if scan.again {
            // Genuine changes during the old finite pass request one successor
            // pass. Never reset an in-progress prefix merely because it woke.
            self.fanout = self.response_horizon.map(|horizon| Sweep {
                after: None,
                horizon,
                again: false,
            });
        }
        Ok(())
    }

    fn maintenance_source_step(&mut self) -> Result<(), RuntimeError> {
        let Some(mut scan) = self.source_sweep.take() else {
            return Ok(());
        };
        let next = if scan.after.is_some_and(|after| after >= scan.horizon) {
            None
        } else {
            let bounds = (
                scan.after.map_or(Unbounded, Excluded),
                Excluded(scan.horizon),
            );
            // IDs share one allocator. Two logarithmic successor lookups
            // select the next existing source, without walking deleted IDs or
            // collecting an attachment/source inventory.
            [
                self.queues
                    .range(bounds)
                    .next()
                    .map(|(&id, _)| (id, Work::Queue(id))),
                self.natives
                    .range(bounds)
                    .next()
                    .map(|(&id, _)| (id, Work::Native(id, false))),
            ]
            .into_iter()
            .flatten()
            .min_by_key(|&(id, _)| id)
        };
        if let Some((id, work)) = next {
            scan.after = Some(id);
            self.source_sweep = Some(scan);
            let no_demand = self.retained.is_empty();
            match work {
                Work::Queue(_) | Work::Native(_, _) if self.ack.is_some() || no_demand => {
                    self.cancel_witness(work)?;
                    if let Work::Native(id, _) = work {
                        self.cancel_witness(Work::Native(id, true))?;
                    }
                }
                Work::Queue(_) | Work::Native(_, _) => {
                    // These waits are armed only with a concrete demand witness
                    // by candidate service. A sweep is not capacity progress.
                }
                _ => unreachable!("source sweep selected a nonsource key"),
            }
        } else if scan.again {
            self.source_sweep = Some(Sweep {
                after: None,
                horizon: self.next_source,
                again: false,
            });
        }
        Ok(())
    }
}
