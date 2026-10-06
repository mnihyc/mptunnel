//! One synchronous observation's timing aggregates, with lazy ledger effects.
//!
//! Computing a projection is not observing an assignment. Only a queried leaf
//! may retain its clock (and synchronize its siblings) in the owning ledger.
use super::*;

#[derive(Debug)]
pub(in crate::runtime) struct RequestRecoveryClockIndex {
    range: OffsetRange,
    entries: Vec<ClockEntry>,
    aggregate: Vec<Option<ReliableDataAckGapTiming>>,
    pending: Vec<bool>,
    leaf_base: usize,
    geometry_revision: u64,
    clock_revision: u64,
    ledger_location: usize,
}

#[derive(Debug)]
struct ClockEntry {
    start: u64,
    end: u64,
    slot: usize,
}

fn combine(
    a: Option<ReliableDataAckGapTiming>,
    b: Option<ReliableDataAckGapTiming>,
) -> Option<ReliableDataAckGapTiming> {
    match (a, b) {
        (Some(a), Some(b)) => Some(ReliableDataAckGapTiming {
            assignment_at: a.assignment_at.max(b.assignment_at),
            loss_at: a.loss_at.zip(b.loss_at).map(|(a, b)| a.max(b)),
            fallback_at: a.fallback_at.max(b.fallback_at),
        }),
        (a, b) => a.or(b),
    }
}

impl RequestFlightLedger {
    /// Reject irregular geometry rather than caching a weaker coverage proof.
    /// This pure construction cannot initialize any Original's stored clock.
    pub(in crate::runtime) fn recovery_clock_index(
        &self,
        range: OffsetRange,
        owner: RelayPathInstance,
        snapshot: Option<PathSnapshot>,
        view: &RequestRecoveryOwnershipView,
    ) -> Option<RequestRecoveryClockIndex> {
        if !view.index.matches(
            range,
            self.geometry_revision,
            std::ptr::from_ref(self) as usize,
        ) {
            return None;
        }
        let mut entries = Vec::new();
        let mut timings = Vec::new();
        let mut siblings = HashMap::new();
        let mut covered_until = range.start;
        for (start, flights) in self.recovery_buckets(range, Some(view)) {
            for (slot, flight) in flights.iter().enumerate().filter(|(_, flight)| {
                flight.kind.is_original_transmission() && flight.end > range.start
            }) {
                if flight.instance != owner || start.max(range.start) != covered_until {
                    return None;
                }
                covered_until = flight.end.min(range.end);
                let timing = retained_original_timing(
                    *flight,
                    reliable_data_ack_gap_timing(
                        Some(flight.sent_at),
                        Some(owner.key.underlay),
                        snapshot,
                    )?,
                );
                let identity = (
                    flight.sent_at,
                    flight.assignment_range.start,
                    flight.assignment_range.end,
                );
                if siblings
                    .insert(identity, timing)
                    .is_some_and(|old| old != timing)
                {
                    return None;
                }
                entries.push(ClockEntry {
                    start,
                    end: flight.end,
                    slot,
                });
                timings.push(Some(timing));
            }
        }
        if covered_until != range.end || entries.is_empty() {
            return None;
        }
        let leaf_base = entries.len().next_power_of_two();
        let mut aggregate = vec![None; leaf_base * 2];
        let mut pending = vec![false; leaf_base * 2];
        aggregate[leaf_base..leaf_base + timings.len()].copy_from_slice(&timings);
        pending[leaf_base..leaf_base + timings.len()].fill(true);
        for node in (1..leaf_base).rev() {
            aggregate[node] = combine(aggregate[2 * node], aggregate[2 * node + 1]);
            pending[node] = pending[2 * node] || pending[2 * node + 1];
            #[cfg(test)]
            recovery_lookup_work(1);
        }
        Some(RequestRecoveryClockIndex {
            range,
            entries,
            aggregate,
            pending,
            leaf_base,
            geometry_revision: self.geometry_revision,
            clock_revision: self.clock_revision,
            ledger_location: std::ptr::from_ref(self) as usize,
        })
    }

    pub(in crate::runtime) fn observe_recovery_clock_index(
        &mut self,
        range: OffsetRange,
        index: &mut RequestRecoveryClockIndex,
    ) -> Option<ReliableDataAckGapTiming> {
        if range.is_empty()
            || range.start < index.range.start
            || range.end > index.range.end
            || self.geometry_revision != index.geometry_revision
            || self.clock_revision != index.clock_revision
            || std::ptr::from_ref(self) as usize != index.ledger_location
        {
            return None;
        }
        let first = index
            .entries
            .partition_point(|entry| entry.end <= range.start);
        let until = index
            .entries
            .partition_point(|entry| entry.start < range.end);
        let result = index.observe(self, 1, 0, index.leaf_base, first..until);
        index.clock_revision = self.clock_revision;
        result
    }

    /// Fold a proved no-target region's clock obligations. Every change of
    /// Original identity must be an ordinary scan boundary: otherwise a short
    /// preview could leave an assignment unvisited in the original algorithm.
    /// The caller owns the occupied-output and initial owner-eligibility proof.
    pub(in crate::runtime) fn observe_occupied_recovery_clock_index(
        &mut self,
        index: &mut RequestRecoveryClockIndex,
        boundaries: &[u64],
        observed_at: Instant,
    ) -> Option<(bool, Option<Instant>)> {
        self.observe_fallback_recovery_clock_index(index, boundaries, observed_at, false)
    }

    /// The caller proves every possible target must use the fallback epoch.
    /// Refuse before any clock effect if a due assignment could return early.
    pub(in crate::runtime) fn observe_future_fallback_recovery_clock_index(
        &mut self,
        index: &mut RequestRecoveryClockIndex,
        boundaries: &[u64],
        observed_at: Instant,
    ) -> Option<Instant> {
        self.observe_fallback_recovery_clock_index(index, boundaries, observed_at, true)
            .and_then(|(_, deadline)| deadline)
    }

    /// Every possible target deadline is at least this already established
    /// future service deadline. Ranking cannot change any service obligation;
    /// the caller must also have established the measured-target OR.
    pub(in crate::runtime) fn observe_dominated_recovery_clock_index(
        &mut self,
        index: &mut RequestRecoveryClockIndex,
        boundaries: &[u64],
        observed_at: Instant,
        established_deadline: Instant,
    ) -> Option<()> {
        if established_deadline <= observed_at
            || self.geometry_revision != index.geometry_revision
            || self.clock_revision != index.clock_revision
            || std::ptr::from_ref(self) as usize != index.ledger_location
        {
            return None;
        }
        let mut previous = None;
        for (leaf, entry) in index.entries.iter().enumerate() {
            let assignment = self.flights[&entry.start][entry.slot];
            let identity = (
                assignment.instance,
                assignment.sent_at,
                assignment.assignment_range,
            );
            if previous.is_some_and(|previous| previous != identity)
                && boundaries.binary_search(&entry.start).is_err()
            {
                return None;
            }
            previous = Some(identity);
            let timing = index.aggregate[index.leaf_base + leaf]?;
            let earliest = timing
                .loss_at
                .map_or(timing.fallback_at, |loss| loss.min(timing.fallback_at));
            if earliest < established_deadline {
                return None;
            }
        }
        // Pure proof before mutation: a refused region can still contain the
        // first ready candidate, which must not observe later assignments.
        index.observe(self, 1, 0, index.leaf_base, 0..index.entries.len());
        index.clock_revision = self.clock_revision;
        Some(())
    }

    fn observe_fallback_recovery_clock_index(
        &mut self,
        index: &mut RequestRecoveryClockIndex,
        boundaries: &[u64],
        observed_at: Instant,
        require_future: bool,
    ) -> Option<(bool, Option<Instant>)> {
        if self.geometry_revision != index.geometry_revision
            || self.clock_revision != index.clock_revision
            || std::ptr::from_ref(self) as usize != index.ledger_location
        {
            return None;
        }
        let mut previous = None;
        let mut due = false;
        let mut next_deadline = None::<Instant>;
        for (leaf, entry) in index.entries.iter().enumerate() {
            let assignment = self.flights[&entry.start][entry.slot];
            let identity = (
                assignment.instance,
                assignment.sent_at,
                assignment.assignment_range,
            );
            if previous.is_some_and(|previous| previous != identity)
                && boundaries.binary_search(&entry.start).is_err()
            {
                return None;
            }
            previous = Some(identity);
            let deadline = index.aggregate[index.leaf_base + leaf]?.fallback_at;
            if deadline <= observed_at {
                if require_future {
                    return None;
                }
                due = true;
            } else {
                next_deadline = Some(next_deadline.map_or(deadline, |old| old.min(deadline)));
            }
        }
        // Proof and projection above are pure. Only now observe the assignments
        // the complete no-action scan would visit, using the sole clock owner.
        index.observe(self, 1, 0, index.leaf_base, 0..index.entries.len());
        index.clock_revision = self.clock_revision;
        Some((due, next_deadline))
    }
}

impl RequestRecoveryClockIndex {
    fn observe(
        &mut self,
        ledger: &mut RequestFlightLedger,
        node: usize,
        lo: usize,
        hi: usize,
        query: std::ops::Range<usize>,
    ) -> Option<ReliableDataAckGapTiming> {
        #[cfg(test)]
        recovery_lookup_work(1);
        if lo >= query.end || hi <= query.start {
            return None;
        }
        if query.start <= lo && hi <= query.end && !self.pending[node] {
            return self.aggregate[node];
        }
        if hi - lo == 1 {
            let entry = &self.entries[lo];
            let assignment = ledger.flights[&entry.start][entry.slot];
            ledger.retain_original_timing(
                assignment,
                self.aggregate[node].expect("projected Original clock"),
            );
            self.pending[node] = false;
            return self.aggregate[node];
        }
        let mid = lo + (hi - lo) / 2;
        let a = self.observe(ledger, node * 2, lo, mid, query.clone());
        let b = self.observe(ledger, node * 2 + 1, mid, hi, query);
        self.pending[node] = self.pending[node * 2] || self.pending[node * 2 + 1];
        combine(a, b)
    }
}
