//! Exact request-data flight ownership.
//!
//! Original and reinjected ranges remain keyed by exact attachment instance so
//! Data ACK attribution cannot cross a reconnect boundary.

mod clock_index;
mod index;
use self::index::{FlightBuckets, FlightRangeIndex};
use super::state::RequestProductQualificationReceipt;
use crate::model::path::{RelayPathInstance, RelayPathKey};
use crate::model::timing::{
    OrderedCarrierCustodyMark, ReliableDataAckGapTiming, reliable_data_ack_gap_timing,
};
use crate::model::work::{
    CarrierWorkKind, RangeRecoveryState, ReliableFlightSpan, ReliableLiveOwnerFrontier,
    flight_evidence_segments, flight_interval_bytes, reliable_live_owner_uniform_frontier,
    split_flight_interval_by_ack,
};
use crate::protocol::frame::{
    normalize_offset_ranges, offset_ranges_not_covered, reliable_stream_frame_extent,
};
use crate::protocol::{Frame, OffsetRange, UnderlayProtocol};
use crate::runtime::stream::flight_overlap::{FlightIndexKey, ProductFlightIndex};
use crate::scheduler::PathSnapshot;
pub(in crate::runtime) use clock_index::RequestRecoveryClockIndex;
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

#[cfg(test)]
thread_local! {
    // Only exact accepted-copy debt discovery: query calls and flight records
    // inspected, excluding cache lookup, queue accounting and qualification.
    static REINJECTION_DEBT_QUERY_WORK: std::cell::Cell<(usize, usize)> = const {
        std::cell::Cell::new((0, 0))
    };
    // Records entering the ACK split/evidence workset, excluding ordered-map
    // lookup comparisons and any retained boundary-bucket merge.
    static ACK_RELEASE_FLIGHT_VISITS: std::cell::Cell<usize> = const {
        std::cell::Cell::new(0)
    };
    static RECOVERY_LOOKUP_WORK: std::cell::Cell<usize> = const {
        std::cell::Cell::new(0)
    };
}

#[cfg(test)]
pub(super) fn recovery_lookup_work(steps: usize) {
    RECOVERY_LOOKUP_WORK.with(|work| work.set(work.get() + steps));
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct RequestPathRelease {
    pub(in crate::runtime) instance: RelayPathInstance,
    pub(in crate::runtime) range: OffsetRange,
    pub(in crate::runtime) bytes: usize,
    pub(in crate::runtime) kind: CarrierWorkKind,
    pub(in crate::runtime) sent_at: Instant,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime) elapsed: Duration,
    pub(in crate::runtime) path_proving: bool,
    /// Exact qualification authority clipped to this released interval.
    pub(in crate::runtime) qualification: Option<RequestProductQualificationReceipt>,
}

#[derive(Debug, Default)]
#[cfg_attr(test, derive(Clone))]
pub(in crate::runtime) struct RequestFlightLedger {
    // OriginalData identifies the ordered path; ReinjectedData remains a duplicate.
    // Exact attachment instances fence ACK evidence across path replacement.
    flights: BTreeMap<u64, Vec<RequestFlight>>,
    /// Product multiplicity and exact interval identities. Mutated only beside
    /// `flights` by accepted publication, global Data ACK, and terminal drain.
    overlap: ProductFlightIndex,
    // Only structural mutations invalidate a same-pass range index. Timing and
    // evidence updates remain live reads; they do not change bucket geometry.
    geometry_revision: u64,
    // A projected timing index must also reject a different clock observation.
    // Geometry-only views deliberately continue to read live clocks.
    clock_revision: u64,
    /// Exact un-DataACKed OriginalData bytes across this logical stream.
    ///
    /// The serialized request sender is the only mutation owner. Keeping this
    /// aggregate beside the range ledger makes the shared Product-window apply
    /// check O(1) instead of rescanning every outstanding range per quantum.
    original_data_in_flight_bytes: u64,
    /// Exact un-DataACKed OriginalData bytes by physical attachment instance.
    /// Reconnect successors must start at zero even when they reuse a path key.
    original_data_in_flight_bytes_by_instance: SmallVec<[(RelayPathInstance, u64); 8]>,
    /// Additive accepted-copy debt, not the union of covered offsets. The same
    /// serialized append/ACK/drain owner maintains it as the exact flight sum;
    /// target queries must not rescan unrelated OriginalData for every repair.
    reinjected_data_in_flight_bytes_by_instance: SmallVec<[(RelayPathInstance, u64); 8]>,
}

/// Immutable ownership only, scoped to one serialized request evaluation.
///
/// Eligibility is supplied afresh to each query. Neither assignment clocks nor
/// native/service observations are captured here; callers must discard the view
/// before an append, ACK release, or ownership drain can change the ledger.
#[derive(Debug)]
pub(in crate::runtime) struct RequestRecoveryOwnershipView {
    horizon: u64,
    paths: Vec<RequestRecoveryPathCoverage>,
    index: FlightRangeIndex,
}

#[derive(Debug)]
struct RequestRecoveryPathCoverage {
    instance: RelayPathInstance,
    originals: Vec<OffsetRange>,
    all_flights: Vec<OffsetRange>,
}

/// Constant ownership/avoidance sets, without assignment metadata.
///
/// Vector order is deterministic first-ledger-occurrence order, not the old
/// sweep's first-active-span order. The request caller requires exactly one
/// Original owner and consumes avoidance only as a set, never as target rank.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::runtime) struct RequestRecoveryUniformFrontier {
    pub(in crate::runtime) range: OffsetRange,
    pub(in crate::runtime) owners: Vec<RelayPathInstance>,
    pub(in crate::runtime) avoid: Vec<RelayPathInstance>,
}

impl RequestRecoveryOwnershipView {
    pub(in crate::runtime) fn uniform_frontier(
        &self,
        range: OffsetRange,
        actor_attached_instances: &[RelayPathInstance],
    ) -> Option<RequestRecoveryUniformFrontier> {
        if range.is_empty() || range.end > self.horizon {
            return None;
        }
        let mut end = range.end;
        let mut owners = Vec::new();
        let mut avoid = Vec::new();
        for path in &self.paths {
            if !actor_attached_instances.contains(&path.instance) {
                continue;
            }
            let (original, original_boundary) =
                recovery_coverage_membership(&path.originals, range.start);
            let (accepted, accepted_boundary) =
                recovery_coverage_membership(&path.all_flights, range.start);
            if original {
                owners.push(path.instance);
            }
            if accepted {
                avoid.push(path.instance);
            }
            if let Some(boundary) = original_boundary {
                end = end.min(boundary);
            }
            if let Some(boundary) = accepted_boundary {
                end = end.min(boundary);
            }
        }
        (!owners.is_empty()).then_some(RequestRecoveryUniformFrontier {
            range: OffsetRange {
                start: range.start,
                end,
            },
            owners,
            avoid,
        })
    }
}

/// Membership and its first later change in a normalized coverage union.
fn recovery_coverage_membership(ranges: &[OffsetRange], offset: u64) -> (bool, Option<u64>) {
    let Some(range) = ranges.get(ranges.partition_point(|range| range.end <= offset)) else {
        return (false, None);
    };
    if range.start <= offset {
        (true, Some(range.end))
    } else {
        (false, Some(range.start))
    }
}

/// Ledger iteration already supplies nondecreasing starts for every instance.
fn append_recovery_coverage(ranges: &mut Vec<OffsetRange>, range: OffsetRange) {
    if let Some(previous) = ranges.last_mut() {
        debug_assert!(previous.start <= range.start);
        if previous.end >= range.start {
            previous.end = previous.end.max(range.end);
            return;
        }
    }
    ranges.push(range);
}

impl RequestFlightLedger {
    #[cfg(test)]
    pub(in crate::runtime) fn take_recovery_lookup_work_for_test() -> usize {
        RECOVERY_LOOKUP_WORK.with(|work| work.replace(0))
    }

    #[cfg(test)]
    pub(in crate::runtime) fn take_reinjection_debt_query_work_for_test() -> (usize, usize) {
        REINJECTION_DEBT_QUERY_WORK.with(|work| work.replace((0, 0)))
    }

    #[cfg(test)]
    fn take_ack_release_flight_visits_for_test() -> usize {
        ACK_RELEASE_FLIGHT_VISITS.with(|work| work.replace(0))
    }

    /// Builds coverage once instead of sweeping the remaining horizon at every
    /// candidate boundary. The prefix scan includes flights crossing a query's
    /// start. Ordered append/merge needs no per-query endpoint sort or scan.
    pub(in crate::runtime) fn recovery_ownership_view(
        &self,
        horizon: u64,
    ) -> RequestRecoveryOwnershipView {
        let mut paths = Vec::<RequestRecoveryPathCoverage>::new();
        let mut positions = SmallVec::<[(RelayPathInstance, usize); 8]>::new();
        for (start, flights) in self.flights.range(..horizon) {
            for flight in flights {
                let range = OffsetRange {
                    start: *start,
                    end: flight.end.min(horizon),
                };
                if range.is_empty() {
                    continue;
                }
                let position = if let Some((_, pos)) = positions
                    .iter()
                    .find(|(instance, _)| *instance == flight.instance)
                {
                    *pos
                } else {
                    let position = paths.len();
                    paths.push(RequestRecoveryPathCoverage {
                        instance: flight.instance,
                        originals: Vec::new(),
                        all_flights: Vec::new(),
                    });
                    positions.push((flight.instance, position));
                    position
                };
                let coverage = &mut paths[position];
                append_recovery_coverage(&mut coverage.all_flights, range);
                if flight.kind.is_original_transmission() {
                    append_recovery_coverage(&mut coverage.originals, range);
                }
            }
        }
        let index = FlightRangeIndex::new(
            &self.flights,
            horizon,
            self.geometry_revision,
            std::ptr::from_ref(self) as usize,
        );
        RequestRecoveryOwnershipView {
            horizon,
            paths,
            index,
        }
    }

    /// Immutable accepted-copy coverage for one serialized recovery batch.
    /// Splitting at these boundaries prevents an accepted copy on a prefix
    /// from excluding its carrier for a disjoint suffix in the same cache chunk.
    pub(in crate::runtime) fn recovery_copy_ranges(
        &self,
    ) -> Vec<(RelayPathInstance, Vec<OffsetRange>)> {
        if self.reinjected_data_in_flight_bytes_by_instance.is_empty() {
            return Vec::new();
        }
        let mut copies = HashMap::<RelayPathInstance, Vec<OffsetRange>>::new();
        for (start, flights) in &self.flights {
            for flight in flights {
                if flight.kind == CarrierWorkKind::ReinjectedData {
                    copies
                        .entry(flight.instance)
                        .or_default()
                        .push(OffsetRange {
                            start: *start,
                            end: flight.end,
                        });
                }
            }
        }
        copies
            .into_iter()
            .map(|(instance, ranges)| (instance, normalize_offset_ranges(ranges)))
            .collect()
    }

    /// The first retained prefix with no previously accepted copy. Expiry and
    /// attachment retirement do not renew this per-byte completion opportunity;
    /// only positive ACK release removes the corresponding flight records.
    /// A spent first byte must not make the caller skip to a younger obligation.
    pub(in crate::runtime) fn raw_uncopied_prefix(
        &self,
        range: OffsetRange,
    ) -> Option<OffsetRange> {
        if range.is_empty() {
            return None;
        }
        if self.reinjected_data_in_flight_bytes_by_instance.is_empty() {
            return Some(range);
        }
        let mut end = range.end;
        for (start, flights) in self.flights.range(..range.end) {
            if *start >= end {
                break;
            }
            for flight in flights {
                if flight.kind != CarrierWorkKind::ReinjectedData || flight.end <= range.start {
                    continue;
                }
                if *start <= range.start {
                    return None;
                }
                end = end.min(*start);
            }
        }
        Some(OffsetRange {
            start: range.start,
            end,
        })
    }

    /// Only a single surviving Original with an already initialized clock.
    /// A second assignment or any copy has independent service obligations.
    #[cfg(test)]
    pub(in crate::runtime) fn sole_original_clock(
        &self,
        retained: OffsetRange,
    ) -> Option<(RelayPathInstance, ReliableDataAckGapTiming)> {
        if self.flights.len() != 1 {
            return None;
        }
        let (&start, entries) = self.flights.first_key_value()?;
        let [flight] = entries.as_slice() else {
            return None;
        };
        if start != retained.start
            || flight.end != retained.end
            || !flight.kind.is_original_transmission()
        {
            return None;
        }
        Some((flight.instance, flight.original_recovery_timing?))
    }

    /// Headmost surviving Original assignment with an already initialized clock
    /// and no overlapping flight covering any part of its span. Even when later
    /// original assignments sit behind it, `next_prepared_recovery` evaluates
    /// only the headmost uncovered range first.
    pub(in crate::runtime) fn head_original_clock(
        &self,
        retained: OffsetRange,
    ) -> Option<(RelayPathInstance, ReliableDataAckGapTiming)> {
        let mut iter = self.flights.iter();
        let (&start, entries) = iter.next()?;
        let [flight] = entries.as_slice() else {
            return None;
        };
        if start != retained.start
            || flight.end <= retained.start
            || flight.end > retained.end
            || !flight.kind.is_original_transmission()
        {
            return None;
        }
        if let Some((&next_start, _)) = iter.next()
            && next_start < flight.end
        {
            return None;
        }
        Some((flight.instance, flight.original_recovery_timing?))
    }

    /// Exact accepted-copy service coverage at one caller-supplied observation.
    /// Expiry removes suppression, not the accepted target's flight ownership.
    pub(in crate::runtime) fn live_copy_coverage(
        &self,
        live_instances: &[RelayPathInstance],
        observed_at: Instant,
    ) -> (Vec<OffsetRange>, Option<Instant>) {
        let mut coverage = Vec::new();
        let mut next_deadline = None::<Instant>;
        for (start, flights) in &self.flights {
            for flight in flights {
                if flight.kind != CarrierWorkKind::ReinjectedData
                    || !live_instances.contains(&flight.instance)
                {
                    continue;
                }
                let Some(deadline) = flight.reinjection_suppression_deadline else {
                    continue;
                };
                if deadline <= observed_at {
                    continue;
                }
                coverage.push(OffsetRange {
                    start: *start,
                    end: flight.end,
                });
                next_deadline =
                    Some(next_deadline.map_or(deadline, |current| current.min(deadline)));
            }
        }
        (normalize_offset_ranges(coverage), next_deadline)
    }

    /// One transient boundary view for supplied normalized authoritative gaps.
    /// Original assignment boundaries survive ACK fragmentation; accepted
    /// copies contribute their retained boundaries even after expiry because
    /// their exact targets still own those ranges. This is not new gap evidence.
    pub(in crate::runtime) fn recovery_service_boundaries(&self, gaps: &[OffsetRange]) -> Vec<u64> {
        let Some(last_gap) = gaps.last() else {
            return Vec::new();
        };
        let mut boundaries = Vec::new();
        // This scans the retained ledger prefix through the last gap, once per
        // view. It does not promise an intersecting-only interval-tree lookup.
        for (start, flights) in self.flights.range(..last_gap.end) {
            let first_gap = gaps.partition_point(|gap| gap.end <= *start);
            for flight in flights {
                let extent = if flight.kind.is_original_transmission() {
                    flight.assignment_range
                } else if flight.kind == CarrierWorkKind::ReinjectedData {
                    OffsetRange {
                        start: *start,
                        end: flight.end,
                    }
                } else {
                    continue;
                };
                for gap in gaps[first_gap..]
                    .iter()
                    .take_while(|gap| gap.start < flight.end)
                {
                    let clipped = OffsetRange {
                        start: extent.start.max(gap.start),
                        end: extent.end.min(gap.end),
                    };
                    if !clipped.is_empty() {
                        boundaries.extend([clipped.start, clipped.end]);
                    }
                }
            }
        }
        boundaries.sort_unstable();
        boundaries.dedup();
        boundaries
    }

    /// Exact actor-attached live-owner/accepted-copy shape at the lowest
    /// recovery frontier.  Storage chunk boundaries do not divide the result.
    pub(in crate::runtime) fn live_owner_uniform_frontier(
        &self,
        range: OffsetRange,
        actor_attached_instances: &[RelayPathInstance],
    ) -> Option<ReliableLiveOwnerFrontier<RelayPathInstance>> {
        self.uniform_frontier_from_buckets(
            range,
            actor_attached_instances,
            self.recovery_buckets(range, None),
        )
    }

    fn recovery_buckets(
        &self,
        range: OffsetRange,
        view: Option<&RequestRecoveryOwnershipView>,
    ) -> FlightBuckets<'_> {
        if let Some(view) = view
            && view.index.matches(
                range,
                self.geometry_revision,
                std::ptr::from_ref(self) as usize,
            )
        {
            return FlightBuckets::Indexed {
                flights: &self.flights,
                starts: view.index.starts(range).into_iter(),
            };
        }
        FlightBuckets::Prefix(self.flights.range(..range.end))
    }

    fn uniform_frontier_from_buckets(
        &self,
        range: OffsetRange,
        actor_attached_instances: &[RelayPathInstance],
        buckets: FlightBuckets<'_>,
    ) -> Option<ReliableLiveOwnerFrontier<RelayPathInstance>> {
        reliable_live_owner_uniform_frontier(
            range,
            buckets.flat_map(|(start, flights)| {
                flights.iter().filter_map(move |flight| {
                    (flight.end > range.start
                        && actor_attached_instances.contains(&flight.instance))
                    .then_some(ReliableFlightSpan {
                        range: OffsetRange {
                            start,
                            end: flight.end,
                        },
                        identity: flight.instance,
                        kind: flight.kind,
                        sent_at: flight.sent_at,
                    })
                })
            }),
        )
    }

    /// Same exact canonical sweep, with unrelated prefix buckets skipped by
    /// the current dispatch's max-end index. Clocks and records stay live.
    pub(in crate::runtime) fn live_owner_uniform_frontier_in_view(
        &self,
        range: OffsetRange,
        actor_attached_instances: &[RelayPathInstance],
        view: &RequestRecoveryOwnershipView,
    ) -> Option<ReliableLiveOwnerFrontier<RelayPathInstance>> {
        self.uniform_frontier_from_buckets(
            range,
            actor_attached_instances,
            self.recovery_buckets(range, Some(view)),
        )
    }

    /// Reads assignment history, not ownership authority. The caller must have
    /// proved uniform coverage by this exact owner with the same current view.
    /// A foreign, moved, stale or narrower view cannot support that proof and
    /// returns None so the caller can use the canonical frontier query.
    pub(in crate::runtime) fn latest_original_assignment_in_view(
        &self,
        range: OffsetRange,
        owner: RelayPathInstance,
        view: &RequestRecoveryOwnershipView,
    ) -> Option<Instant> {
        if !view.index.matches(
            range,
            self.geometry_revision,
            std::ptr::from_ref(self) as usize,
        ) {
            return None;
        }
        self.recovery_buckets(range, Some(view))
            .flat_map(|(_, flights)| flights)
            .filter(|flight| {
                flight.end > range.start
                    && flight.instance == owner
                    && flight.kind.is_original_transmission()
            })
            .map(|flight| flight.sent_at)
            .max()
    }

    /// The ordered carrier custody behind `range`: every Original overlapping
    /// it was claimed with a FIFO mark on one exact owner instance. Returns
    /// that owner, its latest mark and its latest claim.
    pub(in crate::runtime) fn original_custody_for_range(
        &self,
        range: OffsetRange,
        view: Option<&RequestRecoveryOwnershipView>,
    ) -> Option<(RelayPathInstance, OrderedCarrierCustodyMark, Instant)> {
        if range.is_empty() {
            return None;
        }
        let mut custody = None::<(RelayPathInstance, OrderedCarrierCustodyMark, Instant)>;
        let mut covered = range.start;
        for (start, flights) in self.recovery_buckets(range, view) {
            for flight in flights
                .iter()
                .filter(|flight| flight.kind.is_original_transmission() && flight.end > range.start)
            {
                if start > covered {
                    return None;
                }
                covered = covered.max(flight.end);
                let mark = flight.owner_custody?;
                if mark.instance != flight.instance.path_instance_id {
                    return None;
                }
                custody = match custody {
                    None => Some((flight.instance, mark, flight.sent_at)),
                    Some((owner, _, _)) if owner != flight.instance => return None,
                    Some((owner, current, claimed_at)) => Some((
                        owner,
                        OrderedCarrierCustodyMark {
                            instance: mark.instance,
                            fifo_end: current.fifo_end.max(mark.fifo_end),
                        },
                        claimed_at.max(flight.sent_at),
                    )),
                };
            }
        }
        custody.filter(|_| covered >= range.end)
    }

    /// Stronger than attached-owner coverage: no detached Original may overlap
    /// this region. Used only to reuse a negative model within the same pass.
    pub(in crate::runtime) fn original_owner_covers_in_view(
        &self,
        range: OffsetRange,
        owner: RelayPathInstance,
        view: &RequestRecoveryOwnershipView,
    ) -> bool {
        view.index.matches(
            range,
            self.geometry_revision,
            std::ptr::from_ref(self) as usize,
        ) && self
            .unique_original_flight_with_view(range, Some(view))
            .is_some_and(|(instance, _)| instance == owner)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn observe_original_recovery_timing_for_range(
        &mut self,
        range: OffsetRange,
        owner_snapshot: impl FnMut(RelayPathInstance) -> Option<PathSnapshot>,
    ) -> Option<ReliableDataAckGapTiming> {
        self.observe_recovery_timing_with_view(range, owner_snapshot, None)
            .map(|(timing, _)| timing)
    }

    /// Observes clocks only for Original assignments covering this exact range.
    ///
    /// The caller supplies current exact-owner evidence from one coherent
    /// observation and separately establishes authoritative omission/eligibility.
    /// Unknown timing keeps the existing underlay-specific fallback; this method
    /// neither declares an omission nor qualifies a replacement attachment.
    ///
    /// ACK fragments retain their full assignment extent. Initializing or
    /// tightening one fragment synchronizes its siblings inside that extent,
    /// including siblings outside the queried range, but never other assignments.
    /// Also returns the latest FIFO end of the assignments when all were
    /// claimed on one ordered carrier instance.
    pub(in crate::runtime) fn observe_original_recovery_clock_for_range(
        &mut self,
        range: OffsetRange,
        owner_snapshot: impl FnMut(RelayPathInstance) -> Option<PathSnapshot>,
    ) -> Option<(ReliableDataAckGapTiming, Option<OrderedCarrierCustodyMark>)> {
        self.observe_recovery_timing_with_view(range, owner_snapshot, None)
    }

    pub(in crate::runtime) fn observe_original_recovery_timing_in_view(
        &mut self,
        range: OffsetRange,
        view: &RequestRecoveryOwnershipView,
        owner_snapshot: impl FnMut(RelayPathInstance) -> Option<PathSnapshot>,
    ) -> Option<ReliableDataAckGapTiming> {
        self.observe_recovery_timing_with_view(range, owner_snapshot, Some(view))
            .map(|(timing, _)| timing)
    }

    fn observe_recovery_timing_with_view(
        &mut self,
        range: OffsetRange,
        mut owner_snapshot: impl FnMut(RelayPathInstance) -> Option<PathSnapshot>,
        view: Option<&RequestRecoveryOwnershipView>,
    ) -> Option<(ReliableDataAckGapTiming, Option<OrderedCarrierCustodyMark>)> {
        if range.is_empty() {
            return None;
        }

        // Prove complete Original coverage before observing any clock. A copy
        // or an ACK-released hole cannot supply missing assignment authority.
        // The transient set is bounded by assignments intersecting this range;
        // it has no lifetime beyond this serialized query.
        let mut covered_until = range.start;
        let mut seen = HashSet::new();
        let mut assignments = Vec::new();
        for (start, flights) in self.recovery_buckets(range, view) {
            for flight in flights
                .iter()
                .filter(|flight| flight.kind.is_original_transmission() && flight.end > range.start)
            {
                if start > covered_until {
                    return None;
                }
                covered_until = covered_until.max(flight.end.min(range.end));
                let identity = (
                    flight.instance,
                    flight.sent_at,
                    flight.assignment_range.start,
                    flight.assignment_range.end,
                );
                if seen.insert(identity) {
                    assignments.push(*flight);
                }
            }
        }
        if covered_until < range.end {
            return None;
        }

        let custody = assignments
            .iter()
            .map(|assignment| assignment.owner_custody)
            .reduce(|left, right| match (left, right) {
                (Some(left), Some(right)) if left.instance == right.instance => {
                    Some(OrderedCarrierCustodyMark {
                        instance: left.instance,
                        fifo_end: left.fifo_end.max(right.fifo_end),
                    })
                }
                _ => None,
            })
            .flatten();
        let mut aggregate = None::<ReliableDataAckGapTiming>;
        for assignment in assignments {
            let observed = reliable_data_ack_gap_timing(
                Some(assignment.sent_at),
                Some(assignment.instance.key.underlay),
                owner_snapshot(assignment.instance),
            )?;
            let retained = retained_original_timing(assignment, observed);
            self.retain_original_timing(assignment, retained);
            // Latest assignment time alone is insufficient once different
            // assignments have retained different first-observation intervals.
            aggregate = Some(match aggregate {
                None => retained,
                Some(current) => ReliableDataAckGapTiming {
                    assignment_at: current.assignment_at.max(retained.assignment_at),
                    loss_at: match (current.loss_at, retained.loss_at) {
                        (Some(current), Some(next)) => Some(current.max(next)),
                        _ => None,
                    },
                    fallback_at: current.fallback_at.max(retained.fallback_at),
                },
            });
        }
        aggregate.map(|timing| (timing, custody))
    }

    fn retain_original_timing(
        &mut self,
        assignment: RequestFlight,
        retained: ReliableDataAckGapTiming,
    ) {
        if assignment.original_recovery_timing == Some(retained) {
            return;
        }
        // Every survivor starts inside its immutable accepted extent. Timestamp
        // equality alone is never an assignment identity. This is the sole
        // observation mutation owner, shared by indexed and ordinary queries.
        for flights in self
            .flights
            .range_mut(assignment.assignment_range.start..assignment.assignment_range.end)
            .map(|(_, flights)| flights)
        {
            for sibling in flights.iter_mut().filter(|sibling| {
                sibling.kind.is_original_transmission()
                    && sibling.instance == assignment.instance
                    && sibling.sent_at == assignment.sent_at
                    && sibling.assignment_range == assignment.assignment_range
            }) {
                sibling.original_recovery_timing = Some(retained);
            }
        }
        self.clock_revision = self.clock_revision.wrapping_add(1);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn original_clock_observations_for_test(
        &self,
    ) -> Vec<(
        RelayPathInstance,
        OffsetRange,
        Option<ReliableDataAckGapTiming>,
    )> {
        self.flights
            .values()
            .flatten()
            .filter(|flight| flight.kind.is_original_transmission())
            .map(|flight| {
                (
                    flight.instance,
                    flight.assignment_range,
                    flight.original_recovery_timing,
                )
            })
            .collect()
    }

    /// One retained OriginalData range for a non-owning requalification copy.
    ///
    /// The owner need not itself be Qualified: when every attachment is stale,
    /// an evidence-ineligible sole-survivor fallback is the only available
    /// payload source.  The copy never enters this ledger, so the existing
    /// OriginalData owner remains authoritative regardless of probe arrival or
    /// loss.
    pub(in crate::runtime) fn requalification_source_range(
        &self,
        byte_limit: usize,
    ) -> Option<OffsetRange> {
        if byte_limit == 0 {
            return None;
        }
        self.flights.iter().find_map(|(start, flights)| {
            let owner = latest_original_transmission(flights)?;
            let end = owner.end.min(start.saturating_add(byte_limit as u64));
            OffsetRange::new(*start, end)
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_original_frame_instance(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
    ) -> usize {
        self.record_original_frame_instance_with_evidence(instance, frame, true, None)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_original_frame_instance_with_evidence(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
        evidence_eligible: bool,
        qualification: Option<RequestProductQualificationReceipt>,
    ) -> usize {
        self.record_original_frame_instance_with_custody(
            instance,
            frame,
            evidence_eligible,
            qualification,
            None,
        )
    }

    pub(in crate::runtime) fn record_original_frame_instance_with_custody(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
        evidence_eligible: bool,
        qualification: Option<RequestProductQualificationReceipt>,
        owner_custody: Option<OrderedCarrierCustodyMark>,
    ) -> usize {
        self.record_product_frame(
            instance,
            frame,
            CarrierWorkKind::OriginalData,
            evidence_eligible,
            qualification,
            None,
            owner_custody,
        )
        .0
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_reinjection_frame_instance(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
    ) -> usize {
        self.record_reinjection_frame_instance_with_suppression_interval(
            instance,
            frame,
            Duration::from_secs(1),
        )
        .0
    }

    pub(in crate::runtime) fn record_reinjection_frame_instance_with_suppression_interval(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
        suppression_interval: Duration,
    ) -> (usize, Option<Instant>) {
        self.record_product_frame(
            instance,
            frame,
            CarrierWorkKind::ReinjectedData,
            false,
            None,
            Some(suppression_interval),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_product_frame(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
        kind: CarrierWorkKind,
        evidence_eligible: bool,
        qualification: Option<RequestProductQualificationReceipt>,
        reinjection_suppression_interval: Option<Duration>,
        owner_custody: Option<OrderedCarrierCustodyMark>,
    ) -> (usize, Option<Instant>) {
        let Some((offset, end, bytes)) = reliable_stream_frame_extent(frame) else {
            return (0, None);
        };
        let sent_at = Instant::now();
        let reinjection_suppression_deadline = reinjection_suppression_interval
            .and_then(|interval| sent_at.checked_add(interval))
            .or(reinjection_suppression_interval.map(|_| sent_at));
        self.geometry_revision = self.geometry_revision.wrapping_add(1);
        let bucket = self.flights.entry(offset).or_default();
        let order = bucket.len();
        self.overlap.publish(
            FlightIndexKey {
                start: offset,
                order,
            },
            end,
        );
        bucket.push(RequestFlight {
            instance,
            assignment_range: OffsetRange { start: offset, end },
            end,
            bytes,
            sent_at,
            kind,
            evidence_eligible,
            qualification,
            reinjection_suppression_deadline,
            original_recovery_timing: None,
            owner_custody,
        });
        if kind.is_original_transmission() {
            self.original_data_in_flight_bytes = self
                .original_data_in_flight_bytes
                .saturating_add(bytes as u64);
            if let Some((_, instance_bytes)) = self
                .original_data_in_flight_bytes_by_instance
                .iter_mut()
                .find(|(id, _)| *id == instance)
            {
                *instance_bytes = instance_bytes.saturating_add(bytes as u64);
            } else {
                self.original_data_in_flight_bytes_by_instance
                    .push((instance, bytes as u64));
            }
        } else if kind == CarrierWorkKind::ReinjectedData {
            if let Some((_, instance_bytes)) = self
                .reinjected_data_in_flight_bytes_by_instance
                .iter_mut()
                .find(|(id, _)| *id == instance)
            {
                // Final admission subtracts existing J from the target allowance
                // before accepting these bytes, so legal per-target debt fits usize.
                *instance_bytes = instance_bytes
                    .checked_add(bytes as u64)
                    .expect("admitted request copy debt fits exact target accounting");
            } else {
                self.reinjected_data_in_flight_bytes_by_instance
                    .push((instance, bytes as u64));
            }
        }
        (bytes, reinjection_suppression_deadline)
    }

    /// Revokes every assignment from the pre-stale Product authority epoch.
    /// The flights remain live for exact ACK release and recovery ownership.
    pub(in crate::runtime) fn invalidate_original_evidence(&mut self, instance: RelayPathInstance) {
        for flights in self.flights.values_mut() {
            for flight in flights.iter_mut().filter(|flight| {
                flight.instance == instance && flight.kind.is_original_transmission()
            }) {
                flight.evidence_eligible = false;
            }
        }
    }

    pub(in crate::runtime) fn release_normalized_acked_ranges(
        &mut self,
        ranges: &[OffsetRange],
    ) -> Vec<RequestPathRelease> {
        if ranges.is_empty() || self.flights.is_empty() {
            return Vec::new();
        }
        self.geometry_revision = self.geometry_revision.wrapping_add(1);
        // Every released flight is classified against one immutable pre-ACK M
        // snapshot. The ACK then subtracts the same global mask from both U/M.
        let ambiguous_intervals = self
            .overlap
            .ambiguous_intersections_for_ack(ranges)
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>();
        let full_release = self.overlap.ack_covers_all(ranges);
        // The pre-ACK ambiguity snapshot is complete before the fast path clears
        // the index. Every retained flight is wholly covered in this branch, so
        // no split plan or staged `(start, order, flight)` copy is needed.
        if full_release {
            #[cfg(test)]
            let flight_count = self.overlap.flight_count();
            let all_flights = std::mem::take(&mut self.flights);
            self.overlap.clear();
            #[cfg(test)]
            ACK_RELEASE_FLIGHT_VISITS.with(|work| work.set(work.get() + flight_count));
            let now = Instant::now();
            let mut released = Vec::new();
            for (start, bucket) in all_flights {
                for flight in bucket {
                    for (acked_start, acked_end, is_ambiguous) in
                        flight_evidence_segments(start, flight.end, &ambiguous_intervals)
                    {
                        if let Some(release) = self.release_request_ack_segment(
                            flight,
                            acked_start,
                            acked_end,
                            is_ambiguous,
                            now,
                        ) {
                            released.push(release);
                        }
                    }
                }
            }
            return released;
        }

        // Partial ACKs query exact identities and do not scan the start prefix.
        let mut original_flights = Vec::<(u64, usize, RequestFlight)>::new();
        let mut touched = BTreeMap::<u64, (usize, Vec<Option<RequestFlight>>)>::new();
        let keys = self.overlap.intersecting(ranges);
        if keys.is_empty() {
            return Vec::new();
        }
        let mut by_start = BTreeMap::<u64, Vec<usize>>::new();
        for key in keys {
            by_start.entry(key.start).or_default().push(key.order);
        }
        for (start, orders) in by_start {
            let bucket = self
                .flights
                .remove(&start)
                .expect("overlap-index identity has a request payload bucket");
            let old_len = bucket.len();
            let mut order_cursor = 0;
            let mut slots = Vec::with_capacity(old_len);
            for (order, flight) in bucket.into_iter().enumerate() {
                if orders.get(order_cursor) == Some(&order) {
                    original_flights.push((start, order, flight));
                    slots.push(None);
                    order_cursor += 1;
                } else {
                    slots.push(Some(flight));
                }
            }
            assert_eq!(
                order_cursor,
                orders.len(),
                "request overlap bucket identities match payloads"
            );
            touched.insert(start, (old_len, slots));
        }
        #[cfg(test)]
        ACK_RELEASE_FLIGHT_VISITS.with(|work| work.set(work.get() + original_flights.len()));
        let now = Instant::now();
        let mut released = Vec::new();
        let mut staged_right_fragments = BTreeMap::<u64, Vec<RequestFlight>>::new();
        for (start, order, flight) in original_flights.iter().copied() {
            let split = split_flight_interval_by_ack(start, flight.end, ranges);
            for (acked_start, acked_end, is_ambiguous) in split
                .acked
                .into_iter()
                .flat_map(|(start, end)| flight_evidence_segments(start, end, &ambiguous_intervals))
            {
                if let Some(release) = self.release_request_ack_segment(
                    flight,
                    acked_start,
                    acked_end,
                    is_ambiguous,
                    now,
                ) {
                    released.push(release);
                }
            }
            for (retained_start, retained_end) in split.retained {
                let bytes = flight_interval_bytes(retained_start, retained_end);
                if bytes == 0 {
                    continue;
                }
                let fragment = RequestFlight {
                    end: retained_end,
                    bytes,
                    qualification: flight.qualification.and_then(|qualification| {
                        qualification.intersect(OffsetRange {
                            start: retained_start,
                            end: retained_end,
                        })
                    }),
                    ..flight
                };
                if retained_start == start {
                    touched
                        .get_mut(&start)
                        .expect("source request bucket was selected")
                        .1[order] = Some(fragment);
                } else {
                    staged_right_fragments
                        .entry(retained_start)
                        .or_default()
                        .push(fragment);
                }
            }
        }

        for (start, (old_len, slots)) in touched {
            let bucket = slots.into_iter().flatten().collect::<Vec<_>>();
            self.overlap
                .rebuild_bucket(start, old_len, bucket.iter().map(|flight| flight.end));
            if !bucket.is_empty() {
                self.flights.insert(start, bucket);
            }
        }

        // Right survivors from earlier source keys precede any destination
        // siblings, for every collision (including intermediate ACK-mask holes).
        for (start, mut fragments) in staged_right_fragments {
            let existing = self.flights.remove(&start).unwrap_or_default();
            let old_len = existing.len();
            fragments.extend(existing);
            self.overlap
                .rebuild_bucket(start, old_len, fragments.iter().map(|flight| flight.end));
            self.flights.insert(start, fragments);
        }
        self.overlap.finish_partial_ack(
            ranges,
            self.flights.iter().flat_map(|(&start, bucket)| {
                bucket
                    .iter()
                    .enumerate()
                    .map(move |(order, flight)| (FlightIndexKey { start, order }, flight.end))
            }),
        );
        released
    }

    fn release_request_ack_segment(
        &mut self,
        flight: RequestFlight,
        start: u64,
        end: u64,
        is_ambiguous: bool,
        now: Instant,
    ) -> Option<RequestPathRelease> {
        let bytes = flight_interval_bytes(start, end);
        if bytes == 0 {
            return None;
        }
        if flight.kind.is_original_transmission() {
            self.original_data_in_flight_bytes = self
                .original_data_in_flight_bytes
                .checked_sub(bytes as u64)
                .expect("request shared OriginalData debt covers released flight");
            let pos = self
                .original_data_in_flight_bytes_by_instance
                .iter()
                .position(|(id, _)| *id == flight.instance)
                .expect("request exact-instance OriginalData debt covers released flight");
            let remaining = self.original_data_in_flight_bytes_by_instance[pos]
                .1
                .checked_sub(bytes as u64)
                .expect("request exact-instance OriginalData debt covers released bytes");
            if remaining == 0 {
                self.original_data_in_flight_bytes_by_instance
                    .swap_remove(pos);
            } else {
                self.original_data_in_flight_bytes_by_instance[pos].1 = remaining;
            }
        } else if flight.kind == CarrierWorkKind::ReinjectedData {
            let pos = self
                .reinjected_data_in_flight_bytes_by_instance
                .iter()
                .position(|(id, _)| *id == flight.instance)
                .expect("request exact-instance copy debt covers released flight");
            let remaining = self.reinjected_data_in_flight_bytes_by_instance[pos]
                .1
                .checked_sub(bytes as u64)
                .expect("request exact-instance copy debt covers released bytes");
            if remaining == 0 {
                self.reinjected_data_in_flight_bytes_by_instance
                    .swap_remove(pos);
            } else {
                self.reinjected_data_in_flight_bytes_by_instance[pos].1 = remaining;
            }
        }
        Some(RequestPathRelease {
            instance: flight.instance,
            range: OffsetRange { start, end },
            bytes,
            kind: flight.kind,
            sent_at: flight.sent_at,
            elapsed: now.saturating_duration_since(flight.sent_at),
            path_proving: flight.evidence_eligible
                && flight.kind.is_original_transmission()
                && !is_ambiguous,
            qualification: flight
                .qualification
                .and_then(|qualification| qualification.intersect(OffsetRange { start, end })),
        })
    }

    pub(in crate::runtime) fn drain_all(&mut self) -> Vec<RequestPathRelease> {
        self.geometry_revision = self.geometry_revision.wrapping_add(1);
        let mut released = Vec::new();
        self.original_data_in_flight_bytes = 0;
        self.original_data_in_flight_bytes_by_instance.clear();
        self.reinjected_data_in_flight_bytes_by_instance.clear();
        self.overlap.clear();
        for (start, flights) in std::mem::take(&mut self.flights) {
            for flight in flights {
                released.push(RequestPathRelease {
                    instance: flight.instance,
                    range: OffsetRange {
                        start,
                        end: flight.end,
                    },
                    bytes: flight.bytes,
                    kind: flight.kind,
                    sent_at: flight.sent_at,
                    elapsed: Instant::now().saturating_duration_since(flight.sent_at),
                    path_proving: false,
                    qualification: flight.qualification.and_then(|qualification| {
                        qualification.intersect(OffsetRange {
                            start,
                            end: flight.end,
                        })
                    }),
                });
            }
        }
        released
    }

    pub(in crate::runtime) fn sent_instances_for_frame(
        &self,
        frame: &Frame,
    ) -> Vec<RelayPathInstance> {
        let Some((offset, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let mut instances = Vec::new();
        if let Some(flights) = self.flights.get(&offset) {
            for flight in flights {
                if flight.end >= end && !instances.contains(&flight.instance) {
                    instances.push(flight.instance);
                }
            }
        }
        instances
    }

    /// Exact OriginalData qualification authorities overlapping one accepted
    /// duplicate. The caller consumes them before publishing ReinjectedData,
    /// so a later ACK cannot attribute the duplicated bytes uniquely.
    pub(in crate::runtime) fn overlapping_original_qualification_receipts(
        &self,
        range: OffsetRange,
    ) -> Vec<RequestProductQualificationReceipt> {
        if range.is_empty() {
            return Vec::new();
        }
        self.flights
            .range(..range.end)
            .flat_map(|(start, flights)| {
                flights.iter().filter_map(move |flight| {
                    (flight.kind.is_original_transmission() && flight.end > range.start)
                        .then_some(flight.qualification)
                        .flatten()
                        .and_then(|qualification| {
                            qualification.intersect(OffsetRange {
                                start: (*start).max(range.start),
                                end: flight.end.min(range.end),
                            })
                        })
                })
            })
            .collect()
    }

    /// Exact unique Data Sequence bytes still owned by one attachment. This is
    /// the portable ordered-stream backlog when native per-socket state is not
    /// available; reinjection copies never contribute to it.
    pub(in crate::runtime) fn original_data_in_flight_bytes(
        &self,
        instance: RelayPathInstance,
    ) -> u64 {
        self.original_data_in_flight_bytes_by_instance
            .iter()
            .find_map(|(id, bytes)| (*id == instance).then_some(*bytes))
            .unwrap_or(0)
    }

    /// Exact shared OriginalData debt for the logical stream.
    pub(in crate::runtime) fn total_original_data_in_flight_bytes(&self) -> u64 {
        self.original_data_in_flight_bytes
    }

    /// Every exact un-DataACKed ReinjectedData byte accepted on one attachment
    /// instance. A suppression deadline may authorize another exact target;
    /// it cannot renew the same reliable carrier's recovery authority.
    pub(in crate::runtime) fn reinjected_data_in_flight_bytes(
        &self,
        instance: RelayPathInstance,
    ) -> usize {
        #[cfg(test)]
        REINJECTION_DEBT_QUERY_WORK.with(|work| {
            let (calls, visits) = work.get();
            work.set((calls + 1, visits));
        });
        usize::try_from(
            self.reinjected_data_in_flight_bytes_by_instance
                .iter()
                .find_map(|(id, bytes)| (*id == instance).then_some(*bytes))
                .unwrap_or(0),
        )
        .unwrap_or(usize::MAX)
    }

    /// Earliest immutable accepted-copy expiry overlapping one exact range on
    /// any attachment still owned by this actor.
    pub(in crate::runtime) fn reinjection_suppression_deadline_for_frame(
        &self,
        frame: &Frame,
        actor_attached_paths: &[RelayPathInstance],
    ) -> Option<Instant> {
        if self.reinjected_data_in_flight_bytes_by_instance.is_empty() {
            return None;
        }
        let (start, end, _) = reliable_stream_frame_extent(frame)?;
        let now = Instant::now();
        self.flights
            .range(..end)
            .flat_map(|(offset, flights)| {
                flights
                    .iter()
                    .filter(move |flight| *offset < end && flight.end > start)
            })
            .filter(|flight| {
                flight.kind == CarrierWorkKind::ReinjectedData
                    && actor_attached_paths.contains(&flight.instance)
            })
            .filter_map(|flight| flight.reinjection_suppression_deadline)
            .filter(|deadline| *deadline > now)
            .min()
    }

    /// Earliest immutable expiry of an accepted ReinjectedData copy still
    /// owned by this actor's exact attachment set.
    pub(in crate::runtime) fn earliest_reinjection_suppression_deadline(
        &self,
        actor_attached_paths: &[RelayPathInstance],
    ) -> Option<Instant> {
        if self.reinjected_data_in_flight_bytes_by_instance.is_empty() {
            return None;
        }
        let now = Instant::now();
        self.flights
            .values()
            .flat_map(|flights| flights.iter())
            .filter(|flight| {
                flight.kind == CarrierWorkKind::ReinjectedData
                    && actor_attached_paths.contains(&flight.instance)
            })
            .filter_map(|flight| flight.reinjection_suppression_deadline)
            .filter(|deadline| *deadline > now)
            .min()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn age_reinjected_flights_for_test(&mut self, elapsed: Duration) {
        for flights in self.flights.values_mut() {
            for flight in flights
                .iter_mut()
                .filter(|flight| flight.kind == CarrierWorkKind::ReinjectedData)
            {
                flight.sent_at = flight
                    .sent_at
                    .checked_sub(elapsed)
                    .unwrap_or(flight.sent_at);
                flight.reinjection_suppression_deadline = flight
                    .reinjection_suppression_deadline
                    .and_then(|deadline| deadline.checked_sub(elapsed));
            }
        }
    }

    pub(in crate::runtime) fn has_missing_original_transmission_before_offset(
        &self,
        offset: u64,
        live_instances: &[RelayPathInstance],
    ) -> bool {
        self.flights.range(..offset).any(|(_, flights)| {
            flights.iter().any(|flight| {
                flight.kind.is_original_transmission() && !live_instances.contains(&flight.instance)
            })
        })
    }

    pub(in crate::runtime) fn original_transmission_keys_for_frame(
        &self,
        frame: &Frame,
        live_instances: &[RelayPathInstance],
    ) -> Vec<RelayPathKey> {
        let mut keys = Vec::new();
        for instance in self.original_transmission_instances_for_frame(frame, live_instances) {
            if !keys.contains(&instance.key) {
                keys.push(instance.key);
            }
        }
        keys
    }

    pub(in crate::runtime) fn original_transmission_instances_for_frame(
        &self,
        frame: &Frame,
        live_instances: &[RelayPathInstance],
    ) -> Vec<RelayPathInstance> {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let mut owners = Vec::new();
        for (offset, flights) in self.flights.range(..end) {
            if *offset > start {
                break;
            }
            for flight in flights {
                if flight.kind.is_original_transmission()
                    && flight.end >= end
                    && live_instances.contains(&flight.instance)
                    && !owners.contains(&flight.instance)
                {
                    owners.push(flight.instance);
                }
            }
        }
        owners
    }

    #[cfg(test)]
    pub(in crate::runtime) fn original_transmission_underlay_for_frame(
        &self,
        frame: &Frame,
    ) -> Option<UnderlayProtocol> {
        let owner_keys = self.original_transmission_keys_for_frame_any_instance(frame);
        let underlay = owner_keys.first()?.underlay;
        owner_keys
            .iter()
            .all(|key| key.underlay == underlay)
            .then_some(underlay)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn original_transmission_keys_for_frame_any_instance(
        &self,
        frame: &Frame,
    ) -> Vec<RelayPathKey> {
        self.original_keys_with_view(frame, None)
    }

    fn original_keys_with_view(
        &self,
        frame: &Frame,
        view: Option<&RequestRecoveryOwnershipView>,
    ) -> Vec<RelayPathKey> {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let mut owner_keys = Vec::new();
        for (offset, flights) in self.recovery_buckets(OffsetRange { start, end }, view) {
            if offset > start {
                break;
            }
            for flight in flights {
                if !flight.kind.is_original_transmission() || flight.end < end {
                    continue;
                }
                if !owner_keys.contains(&flight.instance.key) {
                    owner_keys.push(flight.instance.key);
                }
            }
        }
        owner_keys
    }

    #[cfg(test)]
    pub(in crate::runtime) fn unique_original_path_for_frame(
        &self,
        frame: &Frame,
    ) -> Option<RelayPathInstance> {
        let (start, end, _) = reliable_stream_frame_extent(frame)?;
        self.unique_original_path_for_range(OffsetRange { start, end })
    }

    /// Returns exact ownership and its latest send epoch in one ledger pass.
    /// The latest adjacent flight is conservative when an ACK gap spans writes.
    #[cfg(test)]
    pub(in crate::runtime) fn unique_original_flight_for_frame(
        &self,
        frame: &Frame,
    ) -> Option<(RelayPathInstance, Instant)> {
        let (start, end, _) = reliable_stream_frame_extent(frame)?;
        self.unique_original_flight_for_range(OffsetRange { start, end })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn unique_original_sent_at_for_frame(
        &self,
        frame: &Frame,
    ) -> Option<Instant> {
        self.unique_original_flight_for_frame(frame)
            .map(|(_, sent_at)| sent_at)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn unique_original_path_for_range(
        &self,
        range: OffsetRange,
    ) -> Option<RelayPathInstance> {
        self.unique_original_flight_for_range(range)
            .map(|(owner, _)| owner)
    }

    #[cfg(test)]
    fn unique_original_flight_for_range(
        &self,
        range: OffsetRange,
    ) -> Option<(RelayPathInstance, Instant)> {
        self.unique_original_flight_with_view(range, None)
    }

    /// The unique contiguous owner and the old whole-frame-underlay contract
    /// remain separate facts; a union of adjacent Originals cannot impersonate
    /// a single whole-frame underlay witness.
    pub(in crate::runtime) fn original_frame_facts_with_view(
        &self,
        frame: &Frame,
        view: Option<&RequestRecoveryOwnershipView>,
    ) -> (
        Option<(RelayPathInstance, Instant)>,
        Option<UnderlayProtocol>,
    ) {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return (None, None);
        };
        let owner = self.unique_original_flight_with_view(OffsetRange { start, end }, view);
        let keys = self.original_keys_with_view(frame, view);
        let underlay = keys
            .first()
            .map(|key| key.underlay)
            .filter(|underlay| keys.iter().all(|key| key.underlay == *underlay));
        (owner, underlay)
    }

    fn unique_original_flight_with_view(
        &self,
        range: OffsetRange,
        view: Option<&RequestRecoveryOwnershipView>,
    ) -> Option<(RelayPathInstance, Instant)> {
        if range.is_empty() {
            return None;
        }
        let mut owner = None;
        let mut latest_sent_at = None;
        let mut covered = Vec::new();
        for (start, flights) in self.recovery_buckets(range, view) {
            for flight in flights {
                if !flight.kind.is_original_transmission() || flight.end <= range.start {
                    continue;
                }
                if owner.is_some_and(|owner| owner != flight.instance) {
                    return None;
                }
                owner = Some(flight.instance);
                latest_sent_at = Some(
                    latest_sent_at
                        .map_or(flight.sent_at, |latest: Instant| latest.max(flight.sent_at)),
                );
                covered.push(OffsetRange {
                    start: start.max(range.start),
                    end: flight.end.min(range.end),
                });
            }
        }
        let covered = normalize_offset_ranges(covered);
        if covered.len() == 1 && covered[0] == range {
            owner.zip(latest_sent_at)
        } else {
            None
        }
    }

    pub(in crate::runtime) fn tail_reinjection_owner_keys(
        &self,
        frame: &Frame,
        live_instances: &[RelayPathInstance],
        first_reinjection_after: Duration,
    ) -> Vec<RelayPathKey> {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let now = Instant::now();
        let expected_owner_keys = self.original_transmission_keys_for_frame(frame, live_instances);
        let mut owner_keys = Vec::new();
        for (offset, flights) in self.flights.range(..end) {
            if *offset > start {
                break;
            }
            for flight in flights {
                if !flight.kind.is_original_transmission()
                    || flight.end < end
                    || !live_instances.contains(&flight.instance)
                    || now.saturating_duration_since(flight.sent_at) < first_reinjection_after
                {
                    continue;
                }
                if expected_owner_keys.contains(&flight.instance.key)
                    && !owner_keys.contains(&flight.instance.key)
                {
                    owner_keys.push(flight.instance.key);
                }
            }
        }
        if owner_keys.is_empty() {
            return owner_keys;
        }
        let recent_distinct_reinjection = self.flights.range(..end).any(|(offset, flights)| {
            *offset < end
                && flights.iter().any(|flight| {
                    flight.end > start
                        && flight.kind == CarrierWorkKind::ReinjectedData
                        && live_instances.contains(&flight.instance)
                        && !owner_keys.contains(&flight.instance.key)
                        && flight
                            .reinjection_suppression_deadline
                            .is_some_and(|deadline| deadline > now)
                })
        });
        if recent_distinct_reinjection {
            Vec::new()
        } else {
            owner_keys
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn latest_unacked_ranges_for_path_instance(
        &self,
        instance: RelayPathInstance,
    ) -> Vec<OffsetRange> {
        let ranges = self
            .flights
            .iter()
            .filter_map(|(offset, flights)| {
                latest_original_transmission(flights)
                    .filter(|owner| owner.instance == instance)
                    .map(|owner| OffsetRange {
                        start: *offset,
                        end: owner.end,
                    })
            })
            .collect::<Vec<_>>();
        normalize_offset_ranges(ranges)
    }

    /// Exact current-epoch attachment owners with retained unacknowledged
    /// OriginalData intersecting explicit authoritative ACK gaps. The
    /// caller filters current attachment liveness.
    pub(in crate::runtime) fn unacked_original_paths_for_gaps(
        &self,
        gaps: &[OffsetRange],
    ) -> SmallVec<[RelayPathInstance; 4]> {
        let mut paths = SmallVec::new();
        let Some(last_gap) = gaps.last() else {
            return paths;
        };
        for (start, flights) in self.flights.range(..last_gap.end) {
            let Some(original) = latest_original_transmission(flights) else {
                continue;
            };
            let first_gap = gaps.partition_point(|gap| gap.end <= *start);
            if original.evidence_eligible
                && gaps
                    .get(first_gap)
                    .is_some_and(|gap| gap.start < original.end)
                && !paths.contains(&original.instance)
            {
                paths.push(original.instance);
            }
        }
        paths
    }

    /// Observes one stale owner's due ranges and next exact-copy expiry in one
    /// ledger pass. Each carrier remains responsible for its own flights.
    pub(in crate::runtime) fn range_recovery_state(
        &self,
        original_path: RelayPathInstance,
        actor_attached_paths: &[RelayPathInstance],
    ) -> RangeRecoveryState {
        let now = Instant::now();
        let mut original_ranges = Vec::new();
        let mut current_reinjections = Vec::new();
        for (start, flights) in &self.flights {
            if let Some(owner) = latest_original_transmission(flights)
                && owner.instance == original_path
            {
                original_ranges.push(OffsetRange {
                    start: *start,
                    end: owner.end,
                });
            }
            for flight in flights {
                if flight.kind != CarrierWorkKind::ReinjectedData
                    || flight.instance == original_path
                    || !actor_attached_paths.contains(&flight.instance)
                {
                    continue;
                }
                let Some(deadline) = flight.reinjection_suppression_deadline else {
                    continue;
                };
                if deadline > now {
                    current_reinjections.push((
                        OffsetRange {
                            start: *start,
                            end: flight.end,
                        },
                        deadline,
                    ));
                }
            }
        }
        let original_ranges = normalize_offset_ranges(original_ranges);
        if original_ranges.is_empty() {
            return RangeRecoveryState::default();
        }

        let mut covered_ranges = Vec::new();
        let mut retry_deadline = None;
        let mut original_index = 0usize;
        for (range, deadline) in current_reinjections {
            while original_index < original_ranges.len()
                && original_ranges[original_index].end <= range.start
            {
                original_index += 1;
            }
            if original_ranges
                .get(original_index)
                .is_some_and(|original| original.start < range.end)
            {
                covered_ranges.push(range);
                retry_deadline =
                    Some(retry_deadline.map_or(deadline, |current: Instant| current.min(deadline)));
            }
        }
        RangeRecoveryState {
            uncovered_ranges: offset_ranges_not_covered(
                &original_ranges,
                &normalize_offset_ranges(covered_ranges),
            ),
            retry_deadline,
        }
    }

    pub(in crate::runtime) fn original_transmission_instances(&self) -> Vec<RelayPathInstance> {
        let mut instances = Vec::new();
        for flights in self.flights.values() {
            for flight in flights {
                if flight.kind.is_original_transmission() && !instances.contains(&flight.instance) {
                    instances.push(flight.instance);
                }
            }
        }
        instances
    }

    pub(in crate::runtime) fn ordering_debt_bytes_before_offset(
        &self,
        key: RelayPathKey,
        offset: u64,
    ) -> u64 {
        self.flights
            .range(..offset)
            .filter_map(|(_, flights)| {
                let latest = latest_original_transmission(flights)?;
                (latest.instance.key != key).then_some(latest.bytes as u64)
            })
            .sum()
    }

    pub(in crate::runtime) fn original_transmission_bytes_before_offset(&self, offset: u64) -> u64 {
        self.flights
            .range(..offset)
            .filter_map(|(_, flights)| latest_original_transmission(flights))
            .map(|owner| owner.bytes as u64)
            .sum()
    }

    pub(in crate::runtime) fn has_original_transmission_flights_for_instance(
        &self,
        instance: RelayPathInstance,
    ) -> bool {
        self.flights.values().any(|flights| {
            flights
                .iter()
                .any(|flight| flight.instance == instance && flight.kind.is_original_transmission())
        })
    }

    pub(in crate::runtime) fn has_foreign_original_transmission_before_offset(
        &self,
        offset: u64,
        allowed: &[RelayPathKey],
    ) -> bool {
        self.flights.range(..offset).any(|(_, flights)| {
            flights.iter().any(|flight| {
                flight.kind.is_original_transmission() && !allowed.contains(&flight.instance.key)
            })
        })
    }

    pub(in crate::runtime) fn foreign_original_transmission_debt_before_offset(
        &self,
        offset: u64,
        allowed: &[RelayPathKey],
    ) -> (usize, u64) {
        self.flights
            .range(..offset)
            .filter_map(|(_, flights)| {
                flights
                    .iter()
                    .find(|flight| {
                        flight.kind.is_original_transmission()
                            && !allowed.contains(&flight.instance.key)
                    })
                    .map(|flight| flight.bytes as u64)
            })
            .fold((0usize, 0u64), |(ranges, bytes), flight_bytes| {
                (ranges.saturating_add(1), bytes.saturating_add(flight_bytes))
            })
    }

    pub(in crate::runtime) fn has_reinjection_flights_before_offset(&self, offset: u64) -> bool {
        self.flights.range(..offset).any(|(_, flights)| {
            flights
                .iter()
                .any(|flight| flight.kind == CarrierWorkKind::ReinjectedData)
        })
    }

    pub(in crate::runtime) fn oldest_lower_flight_owner_before_offset(
        &self,
        offset: u64,
    ) -> Option<RelayPathKey> {
        self.oldest_lower_flight_owner_instance_before_offset(offset)
            .map(|instance| instance.key)
    }

    /// Exact attachment owning the oldest OriginalData range below `offset`.
    /// A reconnect may reuse a configured key, so apply-time authority must not
    /// collapse this identity to `RelayPathKey`.
    pub(in crate::runtime) fn oldest_lower_flight_owner_instance_before_offset(
        &self,
        offset: u64,
    ) -> Option<RelayPathInstance> {
        self.flights.range(..offset).find_map(|(_, flights)| {
            latest_original_transmission(flights).map(|flight| flight.instance)
        })
    }
}

fn latest_original_transmission(flights: &[RequestFlight]) -> Option<&RequestFlight> {
    flights
        .iter()
        .rev()
        .find(|flight| flight.kind.is_original_transmission())
}

fn retained_original_timing(
    assignment: RequestFlight,
    observed: ReliableDataAckGapTiming,
) -> ReliableDataAckGapTiming {
    assignment
        .original_recovery_timing
        .map_or(observed, |previous| ReliableDataAckGapTiming {
            assignment_at: assignment.sent_at,
            loss_at: previous.loss_at.into_iter().chain(observed.loss_at).min(),
            fallback_at: previous.fallback_at.min(observed.fallback_at),
        })
}

#[derive(Debug, Clone, Copy)]
struct RequestFlight {
    instance: RelayPathInstance,
    /// Full accepted extent, unchanged when a Data ACK clips this flight.
    assignment_range: OffsetRange,
    end: u64,
    bytes: usize,
    sent_at: Instant,
    kind: CarrierWorkKind,
    evidence_eligible: bool,
    qualification: Option<RequestProductQualificationReceipt>,
    /// Frozen from the selected carrier's exact snapshot at command commit.
    reinjection_suppression_deadline: Option<Instant>,
    /// Original-only owner clocks, first observed by authoritative-gap service.
    /// All retained fragments of one exact assignment share identical minima.
    original_recovery_timing: Option<ReliableDataAckGapTiming>,
    /// OriginalData's end in its ordered carrier's FIFO when it was claimed
    /// inside that writer's imminent transaction.
    owner_custody: Option<OrderedCarrierCustodyMark>,
}

#[cfg(test)]
#[path = "tests_flight.rs"]
mod tests;
