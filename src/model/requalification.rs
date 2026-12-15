//! Exact-attachment Product requalification state.
//!
//! Native reachability is intentionally outside this model.  A stale stream
//! direction returns to Product placement only through an exact data-bearing
//! probe receipt followed by fresh uniquely owned OriginalData progress.

use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamRequalificationProbe {
    pub(crate) id: u64,
    pub(crate) offset: u64,
    pub(crate) payload_bytes: u32,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamPathQualification {
    #[default]
    Qualified,
    Stale {
        retry_at: Instant,
    },
    Requalifying {
        probe: StreamRequalificationProbe,
        retry_at: Instant,
    },
    Acquiring {
        started_at: Instant,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamRequalificationReceipt {
    Unmatched,
    Timely,
    Expired { retry_at: Instant },
}

impl StreamPathQualification {
    pub(crate) fn stale_for_original_data(self) -> bool {
        matches!(self, Self::Stale { .. } | Self::Requalifying { .. })
    }

    /// Classifies one exact receipt against the immutable publication
    /// deadline. The authority interval is half-open: equality is expiry.
    pub(crate) fn classify_probe_receipt(
        self,
        probe: StreamRequalificationProbe,
        now: Instant,
    ) -> StreamRequalificationReceipt {
        match self {
            Self::Requalifying {
                probe: expected,
                retry_at,
            } if expected == probe && now < retry_at => StreamRequalificationReceipt::Timely,
            Self::Requalifying {
                probe: expected,
                retry_at,
            } if expected == probe => StreamRequalificationReceipt::Expired { retry_at },
            _ => StreamRequalificationReceipt::Unmatched,
        }
    }

    #[cfg(test)]
    pub(crate) fn acquiring(self) -> bool {
        matches!(self, Self::Acquiring { .. })
    }

    /// Accepts uniquely owned OriginalData evidence from the current
    /// qualification epoch. The caller separately fences pre-stale flights.
    pub(crate) fn observe_unique_original_progress(
        &mut self,
        original_assigned_at: Instant,
    ) -> bool {
        match *self {
            Self::Qualified => true,
            Self::Acquiring { started_at } if original_assigned_at >= started_at => {
                *self = Self::Qualified;
                true
            }
            _ => false,
        }
    }
}

/// One stream direction's exact-attachment qualification ledger.
///
/// At most one entry can be `Requalifying`.  This bounds speculative traffic
/// independently of the number of attached carriers.  Probe IDs are local to
/// this stream direction and are never reused after exhaustion.
///
/// Every transition that writes `Stale` dates it no later than its own clock
/// reading, so a stale entry is probe-eligible from the moment it exists and
/// never waits on a timer.  The pending probe's publication deadline is the
/// only instant this ledger can ask its owner to wake for.
#[derive(Debug)]
pub(crate) struct StreamPathRequalification<Candidate> {
    entries: Vec<(Candidate, StreamPathQualification)>,
    next_probe_id: Option<u64>,
    next_candidate_index: usize,
}

impl<Candidate> Default for StreamPathRequalification<Candidate> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            next_probe_id: Some(1),
            next_candidate_index: 0,
        }
    }
}

impl<Candidate: Copy + Eq> StreamPathRequalification<Candidate> {
    pub(crate) fn state(&self, candidate: Candidate) -> StreamPathQualification {
        self.entries
            .iter()
            .find_map(|(entry, state)| (*entry == candidate).then_some(*state))
            .unwrap_or_default()
    }

    pub(crate) fn stale_for_original_data(&self, candidate: Candidate) -> bool {
        self.state(candidate).stale_for_original_data()
    }

    /// Resolves an exact non-reused probe to the forward attachment that owns
    /// its pending transaction. The attachment returning the ACK is not an
    /// input to this lookup.
    pub(crate) fn pending_probe_candidate(
        &self,
        probe: StreamRequalificationProbe,
    ) -> Option<Candidate> {
        self.entries.iter().find_map(|(candidate, state)| {
            matches!(
                state,
                StreamPathQualification::Requalifying {
                    probe: expected,
                    ..
                } if *expected == probe
            )
            .then_some(*candidate)
        })
    }

    pub(crate) fn mark_stale(&mut self, candidate: Candidate, now: Instant) -> bool {
        let state = self.state_mut(candidate);
        if state.stale_for_original_data() {
            return false;
        }
        *state = StreamPathQualification::Stale { retry_at: now };
        true
    }

    #[cfg(test)]
    pub(crate) fn eligible_probe_candidate(&mut self, now: Instant) -> Option<Candidate> {
        self.eligible_probe_candidates_where(now, |_| true)
            .into_iter()
            .next()
    }

    pub(crate) fn eligible_probe_candidates_where(
        &mut self,
        now: Instant,
        mut eligible: impl FnMut(Candidate) -> bool,
    ) -> Vec<Candidate> {
        self.expire_probe_at(now);
        if self
            .entries
            .iter()
            .any(|(_, state)| matches!(state, StreamPathQualification::Requalifying { .. }))
        {
            return Vec::new();
        }
        let len = self.entries.len();
        (0..len)
            .filter_map(|distance| {
                let index = (self.next_candidate_index + distance) % len;
                let (candidate, state) = self.entries[index];
                (matches!(state, StreamPathQualification::Stale { retry_at } if retry_at <= now)
                    && eligible(candidate))
                .then_some(candidate)
            })
            .collect()
    }

    pub(crate) fn start_probe(
        &mut self,
        candidate: Candidate,
        offset: u64,
        payload_bytes: usize,
        retry_after: Duration,
        now: Instant,
    ) -> Option<StreamRequalificationProbe> {
        self.expire_probe_at(now);
        if self
            .entries
            .iter()
            .any(|(_, state)| matches!(state, StreamPathQualification::Requalifying { .. }))
            || !matches!(
                self.state(candidate),
                StreamPathQualification::Stale { retry_at } if retry_at <= now
            )
        {
            return None;
        }
        let payload_bytes = u32::try_from(payload_bytes)
            .ok()
            .filter(|bytes| *bytes > 0)?;
        let id = self.next_probe_id?;
        self.next_probe_id = id.checked_add(1);
        let probe = StreamRequalificationProbe {
            id,
            offset,
            payload_bytes,
        };
        *self.state_mut(candidate) = StreamPathQualification::Requalifying {
            probe,
            retry_at: now.checked_add(retry_after)?,
        };
        if let Some(index) = self
            .entries
            .iter()
            .position(|(entry, _)| *entry == candidate)
        {
            self.next_candidate_index = (index + 1) % self.entries.len();
        }
        Some(probe)
    }

    /// Exact receipt enters acquisition; it never establishes qualification.
    pub(crate) fn acknowledge_probe(
        &mut self,
        candidate: Candidate,
        probe: StreamRequalificationProbe,
        now: Instant,
    ) -> bool {
        let state = self.state_mut(candidate);
        match state.classify_probe_receipt(probe, now) {
            StreamRequalificationReceipt::Timely => {
                *state = StreamPathQualification::Acquiring { started_at: now };
                true
            }
            StreamRequalificationReceipt::Expired { retry_at } => {
                *state = StreamPathQualification::Stale { retry_at };
                false
            }
            StreamRequalificationReceipt::Unmatched => false,
        }
    }

    pub(crate) fn cancel_unpublished_probe(
        &mut self,
        candidate: Candidate,
        probe: StreamRequalificationProbe,
        now: Instant,
    ) -> bool {
        let state = self.state_mut(candidate);
        if !matches!(
            state,
            StreamPathQualification::Requalifying {
                probe: expected,
                ..
            } if *expected == probe
        ) {
            return false;
        }
        *state = StreamPathQualification::Stale { retry_at: now };
        true
    }

    /// Only unique OriginalData assigned after the probe receipt qualifies.
    pub(crate) fn observe_unique_original_progress(
        &mut self,
        candidate: Candidate,
        original_assigned_at: Instant,
    ) -> bool {
        self.state_mut(candidate)
            .observe_unique_original_progress(original_assigned_at)
    }

    pub(crate) fn retain_live(&mut self, mut live: impl FnMut(Candidate) -> bool) {
        self.entries.retain(|(candidate, _)| live(*candidate));
        self.next_candidate_index = if self.entries.is_empty() {
            0
        } else {
            self.next_candidate_index % self.entries.len()
        };
    }

    /// Publication deadline of the pending probe, if one exists.
    ///
    /// The value is returned without comparing it with a clock.  A deadline
    /// that passed between the caller's last probe visit and this query is
    /// therefore still reported, and a timer armed on it fires at once.  A
    /// comparison here would drop exactly that wake.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.entries
            .iter()
            .filter_map(|(_, state)| match state {
                StreamPathQualification::Requalifying { retry_at, .. } => Some(*retry_at),
                _ => None,
            })
            .min()
    }

    pub(crate) fn stale_candidates(&self) -> impl Iterator<Item = Candidate> + '_ {
        self.entries
            .iter()
            .filter_map(|(candidate, state)| state.stale_for_original_data().then_some(*candidate))
    }

    fn expire_probe_at(&mut self, now: Instant) {
        for (_, state) in &mut self.entries {
            if let StreamPathQualification::Requalifying { retry_at, .. } = *state
                && retry_at <= now
            {
                *state = StreamPathQualification::Stale { retry_at };
            }
        }
    }

    fn state_mut(&mut self, candidate: Candidate) -> &mut StreamPathQualification {
        if let Some(index) = self
            .entries
            .iter()
            .position(|(entry, _)| *entry == candidate)
        {
            return &mut self.entries[index].1;
        }
        self.entries
            .push((candidate, StreamPathQualification::Qualified));
        let index = self.entries.len() - 1;
        &mut self.entries[index].1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_probe_then_fresh_unique_progress_is_required() {
        let now = Instant::now();
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(7, now));
        let probe = state
            .start_probe(7, 4096, 1024, Duration::from_secs(1), now)
            .expect("probe");
        assert!(!state.observe_unique_original_progress(7, now));
        assert!(!state.acknowledge_probe(8, probe, now + Duration::from_millis(1)));
        assert!(!state.acknowledge_probe(
            7,
            StreamRequalificationProbe {
                id: probe.id + 1,
                ..probe
            },
            now + Duration::from_millis(1)
        ));
        let acquired_at = now + Duration::from_millis(2);
        assert!(state.acknowledge_probe(7, probe, acquired_at));
        assert!(state.state(7).acquiring());
        assert!(!state.observe_unique_original_progress(7, now));
        assert!(state.observe_unique_original_progress(7, acquired_at));
        assert_eq!(state.state(7), StreamPathQualification::Qualified);
    }

    #[test]
    fn one_pending_probe_and_retry_interval_are_bounded() {
        let now = Instant::now();
        let retry = Duration::from_secs(2);
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(1, now));
        assert!(state.mark_stale(2, now));
        let first = state.start_probe(1, 0, 64, retry, now).expect("first");
        assert_eq!(state.eligible_probe_candidate(now), None);
        assert_eq!(state.eligible_probe_candidate(now + retry), Some(2));
        let second = state
            .start_probe(2, 0, 64, retry, now + retry)
            .expect("next stale candidate");
        assert_ne!(first.id, second.id);
    }

    #[test]
    fn exact_ack_at_frozen_deadline_expires_before_effect() {
        let published_at = Instant::now();
        let retry_after = Duration::from_secs(2);
        let deadline = published_at + retry_after;
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(1, published_at));
        assert!(state.mark_stale(2, published_at));
        let expired = state
            .start_probe(1, 0, 64, retry_after, published_at)
            .expect("first exact probe");

        assert!(!state.acknowledge_probe(1, expired, deadline));
        assert_eq!(
            state.state(1),
            StreamPathQualification::Stale { retry_at: deadline }
        );
        assert_eq!(
            state.eligible_probe_candidate(deadline),
            Some(2),
            "expiry preserves the cursor advanced by publication"
        );
        let successor = state
            .start_probe(2, 64, 64, retry_after, deadline)
            .expect("the next due target can start immediately");
        assert_ne!(successor.id, expired.id);
    }

    #[test]
    fn exact_ack_after_frozen_deadline_expires_before_effect() {
        let published_at = Instant::now();
        let retry_after = Duration::from_secs(1);
        let deadline = published_at + retry_after;
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(7, published_at));
        let probe = state
            .start_probe(7, 4096, 1024, retry_after, published_at)
            .expect("exact probe");

        assert!(!state.acknowledge_probe(7, probe, deadline + Duration::from_millis(1)));
        assert_eq!(
            state.state(7),
            StreamPathQualification::Stale { retry_at: deadline }
        );
    }

    #[test]
    fn stale_entry_is_due_at_creation_and_owns_no_deadline() {
        let now = Instant::now();
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(3, now));
        assert_eq!(
            state.state(3),
            StreamPathQualification::Stale { retry_at: now }
        );
        assert_eq!(
            state.next_deadline(),
            None,
            "a stale entry without a pending probe needs no timer"
        );
        assert_eq!(state.eligible_probe_candidate(now), Some(3));
    }

    #[test]
    fn pending_probe_deadline_is_reported_after_it_has_passed() {
        let published_at = Instant::now();
        let retry_after = Duration::from_millis(100);
        let deadline = published_at + retry_after;
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(4, published_at));
        let probe = state
            .start_probe(4, 0, 1200, retry_after, published_at)
            .expect("probe");

        // The owner scans one nanosecond before the deadline, is descheduled
        // past it, and only then asks for its timer. The scan sees a pending
        // probe; the query must still name the deadline so the timer fires at
        // once instead of never.
        let scan_at = deadline - Duration::from_nanos(1);
        assert!(
            state
                .eligible_probe_candidates_where(scan_at, |_| true)
                .is_empty()
        );
        assert_eq!(state.pending_probe_candidate(probe), Some(4));
        assert_eq!(state.next_deadline(), Some(deadline));

        // The immediate retry finds the expired target due and re-arms on the
        // successor probe.
        assert_eq!(
            state.eligible_probe_candidates_where(deadline, |_| true),
            vec![4]
        );
        assert_eq!(
            state.state(4),
            StreamPathQualification::Stale { retry_at: deadline }
        );
        assert_eq!(state.next_deadline(), None);
        let successor = state
            .start_probe(4, 0, 1200, retry_after, deadline)
            .expect("expired target restarts at once");
        assert_ne!(successor.id, probe.id);
        assert_eq!(state.next_deadline(), Some(deadline + retry_after));
    }

    #[test]
    fn successor_probe_and_detach_inherit_no_predecessor_authority() {
        let t0 = Instant::now();
        let retry_after = Duration::from_millis(100);
        let mut state = StreamPathRequalification::<u8>::default();
        assert!(state.mark_stale(1, t0));
        let first = state
            .start_probe(1, 0, 1200, retry_after, t0)
            .expect("first probe");
        let expired_at = t0 + retry_after;
        assert_eq!(
            state.eligible_probe_candidates_where(expired_at, |_| true),
            vec![1]
        );
        let second = state
            .start_probe(1, 0, 1200, retry_after, expired_at)
            .expect("successor probe");
        assert_ne!(first.id, second.id);

        // The predecessor receipt names no pending transaction, and progress
        // assigned before any probe receipt qualifies nothing.
        assert_eq!(state.pending_probe_candidate(first), None);
        assert!(!state.acknowledge_probe(1, first, expired_at));
        assert!(!state.observe_unique_original_progress(1, t0));
        assert!(state.stale_for_original_data(1));

        // Detach drops the entry with its probe and deadline. A reattached
        // candidate with the same identity starts from the default state and
        // cannot be acknowledged by the old probe.
        state.retain_live(|_| false);
        assert_eq!(state.pending_probe_candidate(second), None);
        assert_eq!(state.next_deadline(), None);
        assert_eq!(state.state(1), StreamPathQualification::Qualified);
        assert!(!state.acknowledge_probe(1, second, expired_at));
        assert_eq!(state.state(1), StreamPathQualification::Qualified);
    }

    /// Exhaustive bounded model of the ledger under a monotone clock.
    ///
    /// Checked after every transition:
    /// 1. no `Stale` entry is dated after the clock reading of the transition
    ///    that produced it, so the eligibility cut `retry_at <= now` can never
    ///    exclude a stale entry at any later scan;
    /// 2. at most one probe is pending;
    /// 3. the reported deadline is exactly the pending probe's deadline,
    ///    whether or not it has passed, and no stale entry contributes one.
    #[test]
    fn no_transition_creates_a_future_dated_stale_entry() {
        const CANDIDATES: [u8; 2] = [1, 2];
        const OPERATIONS: usize = 9;
        const DEPTH: u32 = 6;
        let origin = Instant::now();
        let unit = Duration::from_millis(10);
        let retry_after = unit * 2;

        for mut encoded in 0..OPERATIONS.pow(DEPTH) {
            let mut state = StreamPathRequalification::<u8>::default();
            let mut now = origin;
            let mut last_probe: Option<(u8, StreamRequalificationProbe)> = None;
            for _ in 0..DEPTH {
                let operation = encoded % OPERATIONS;
                encoded /= OPERATIONS;
                match operation {
                    0 => {
                        state.mark_stale(1, now);
                    }
                    1 => {
                        state.mark_stale(2, now);
                    }
                    2 => {
                        if let Some(candidate) = state.eligible_probe_candidate(now)
                            && let Some(probe) =
                                state.start_probe(candidate, 0, 64, retry_after, now)
                        {
                            last_probe = Some((candidate, probe));
                        }
                    }
                    3 => {
                        if let Some((candidate, probe)) = last_probe {
                            state.acknowledge_probe(candidate, probe, now);
                        }
                    }
                    4 => {
                        if let Some((candidate, probe)) = last_probe {
                            state.cancel_unpublished_probe(candidate, probe, now);
                        }
                    }
                    5 => {
                        for candidate in CANDIDATES {
                            state.observe_unique_original_progress(candidate, now);
                        }
                    }
                    6 => now += unit,
                    7 => now += retry_after,
                    8 => {
                        let mut eligible = state.eligible_probe_candidates_where(now, |_| true);
                        eligible.sort_unstable();
                        let pending = CANDIDATES.iter().any(|candidate| {
                            matches!(
                                state.state(*candidate),
                                StreamPathQualification::Requalifying { .. }
                            )
                        });
                        let mut stale = CANDIDATES
                            .iter()
                            .copied()
                            .filter(|candidate| {
                                matches!(
                                    state.state(*candidate),
                                    StreamPathQualification::Stale { .. }
                                )
                            })
                            .collect::<Vec<_>>();
                        stale.sort_unstable();
                        if pending {
                            assert!(eligible.is_empty(), "one probe per direction");
                        } else {
                            assert_eq!(eligible, stale, "every stale entry is due at every scan");
                        }
                    }
                    _ => unreachable!(),
                }

                let mut pending_deadlines = Vec::new();
                for candidate in CANDIDATES {
                    match state.state(candidate) {
                        StreamPathQualification::Stale { retry_at } => assert!(
                            retry_at <= now,
                            "stale entry dated {:?} after its creating transition",
                            retry_at.saturating_duration_since(now)
                        ),
                        StreamPathQualification::Requalifying { retry_at, .. } => {
                            pending_deadlines.push(retry_at);
                        }
                        StreamPathQualification::Qualified
                        | StreamPathQualification::Acquiring { .. } => {}
                    }
                }
                assert!(pending_deadlines.len() <= 1);
                assert_eq!(state.next_deadline(), pending_deadlines.first().copied());
            }
        }
    }
}
