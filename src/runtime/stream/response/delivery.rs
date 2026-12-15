//! Product-range flight and STREAM_ACK ordering ownership.
//! This layer linearizes product ACK release and current flight identity; carrier ACK
//! and packet recovery remain below it, while sender ranking remains above it.

#[cfg(test)]
#[path = "tests_refusal_revisions.rs"]
mod refusal_revision_tests;

use super::ack_clock::apply_response_ack_clock_release_samples;
use super::attachment::ResponseDispatchTarget;
use super::snapshot::{
    server_bulk_output_snapshot_at, server_native_bulk_output_snapshot_at,
    server_output_payload_schedulable,
};
use super::{ResponseStreamBinding, ResponseStreamOutputs};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::capacity::{reliable_path_startup_sample_limit_bytes, reliable_relay_buffer_len};
use crate::model::path::CarrierPathKey;
use crate::model::product_qualification::ProductQualificationReceipt;
use crate::model::requalification::{
    StreamPathQualification, failed_trial_requalification_backoff,
};
#[cfg(test)]
use crate::model::response::CarrierPathFlightDebt;
use crate::model::revision::StateRevision;
use crate::model::timing::{
    OrderedCarrierCustodyMark, ReliableDataAckGapTiming, ordered_custody_bulk_regime,
    ordered_custody_hold_until, ordered_custody_owns_repair, reliable_data_ack_gap_timing,
    reliable_data_retransmission_interval, reliable_path_stale_interval,
};
#[cfg(test)]
use crate::model::work::ambiguous_flight_intervals;
use crate::model::work::{
    CarrierWorkKind, RangeRecoveryState, ReliableFlightSpan, ReliableLiveOwnerFrontier,
    ReliableReinjectionTargetWork, flight_evidence_segments, flight_interval_bytes,
    reliable_live_owner_uniform_frontier, reliable_reinjection_service_limit_bytes,
    split_flight_interval_by_ack,
};
use crate::protocol::frame::{
    normalize_offset_ranges, offset_ranges_not_covered, reliable_stream_frame_accounted_bytes,
    reliable_stream_frame_extent,
};
use crate::protocol::{ConfiguredMemberSlot, Frame, OffsetRange, UnderlayProtocol};
use crate::runtime::RuntimeError;
use crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot;
use crate::runtime::path::commands::ReliablePathCommandSender;
use crate::runtime::path::writer_boundary::ReliableWriterReadyGuard;
use crate::runtime::sender::ServerReinjectionOutputIdentity;
use crate::runtime::stream::flight_overlap::{FlightIndexKey, ProductFlightIndex};
use crate::scheduler::{PathSnapshot, TrafficClass};
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashMap};
use std::ops::Deref;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// Product byte range currently assigned to a carrier path.
///
/// STREAM_ACK releases this ledger entry from product flight; carrier ACKs only
/// update carrier/path evidence and must not release product reinjection state.
/// Finally retired, non-proving copies may retain one coverage witness per
/// start offset; current and detaching attempts keep their exact identities.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct CarrierPathFlight {
    pub(super) key: CarrierPathKey,
    pub(super) output_incarnation: u64,
    /// Authenticated configured member identity. Physical replacement changes
    /// exact Apply identity but cannot mint another Product copy in this slot
    /// while the predecessor remains in current scheduling membership.
    pub(super) configured_slot: Option<ConfiguredMemberSlot>,
    pub(super) end: u64,
    pub(super) bytes: usize,
    pub(super) sent_at: Instant,
    pub(super) kind: CarrierWorkKind,
    /// OriginalData's absolute retained-recovery deadline. The first owner
    /// observation initializes it; later observations may only tighten it.
    /// ACK fragments inherit this assignment clock with the flight metadata.
    pub(super) owner_fallback_deadline: Option<Instant>,
    /// Accepted assignment identity survives cache and ACK fragmentation.
    pub(super) assignment_range: OffsetRange,
    pub(super) original_recovery_timing: Option<ReliableDataAckGapTiming>,
    pub(super) evidence_eligible: bool,
    /// Exact, generation-fenced authority for Product qualification bytes.
    /// Reinjection copies and untagged OriginalData carry no authority.
    pub(super) qualification_receipt: Option<ProductQualificationReceipt>,
    /// Frozen from the selected carrier's exact snapshot at command commit.
    pub(super) reinjection_suppression_deadline: Option<Instant>,
    /// OriginalData's end in its ordered carrier's FIFO at claim, so that
    /// carrier's custody, not a reorder threshold, decides its recovery.
    pub(super) owner_custody: Option<OrderedCarrierCustodyMark>,
}

/// Complete initialized clock inputs of a uniquely supported Original range.
/// Revision receipts fence the assignment geometry; this owns no payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct ResponseRecoveryAssignment {
    pub(in crate::runtime) key: CarrierPathKey,
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) sent_at: Instant,
    pub(in crate::runtime) timing: ReliableDataAckGapTiming,
    pub(in crate::runtime) fallback_at: Instant,
    pub(in crate::runtime) owner_custody: Option<OrderedCarrierCustodyMark>,
}

/// One ephemeral per-slot union accumulated during a batched debt observation.
/// The flight map is traversed in ascending start-offset order, so each slot's
/// matching ranges can be unioned online without a per-range temporary Vec.
struct ReinjectedSlotDebtObservation {
    underlay: UnderlayProtocol,
    configured_slot: ConfiguredMemberSlot,
    current_outputs: SmallVec<[(CarrierPathKey, u64); 4]>,
    pending_union: Option<(u64, u64)>,
    bytes: usize,
}

/// One query-local view. Suppression coverage is time-dependent; configured
/// slot debt is accepted ownership and includes expired copies. They are
/// deliberately separate products of the same locked flight traversal.
pub(in crate::runtime) struct ResponsePreparedCopyObservation<'binding> {
    binding: &'binding ResponseStreamBinding,
    model_generation: u64,
    pub(in crate::runtime) covered: Vec<OffsetRange>,
    pub(in crate::runtime) next_deadline: Option<Instant>,
    /// Original receipt of the coverage read under outputs -> flights. A later
    /// stamp cannot authenticate this geometry after membership changes.
    pub(in crate::runtime) recovery_revision: Option<std::num::NonZeroU64>,
    // The inline path covers the established one-to-four-member common case.
    // Wider memberships retain the existing batched debt query, not a cap.
    debt: Option<PreparedCopyDebtView>,
    /// True when the flight ledger had zero reinjected entries at capture time.
    zero_debt: bool,
}

struct PreparedCopyDebtDomain {
    underlay: UnderlayProtocol,
    configured_slot: ConfiguredMemberSlot,
    pending: Option<(u64, u64)>,
    bytes: usize,
}

impl PreparedCopyDebtDomain {
    fn add_ordered(&mut self, start: u64, end: u64) {
        if end <= start {
            return;
        }
        match self.pending {
            Some((left, right)) if right >= start => {
                self.pending = Some((left, right.max(end)));
            }
            Some((left, right)) => {
                self.bytes = self
                    .bytes
                    .saturating_add(flight_interval_bytes(left, right));
                self.pending = Some((start, end));
            }
            None => self.pending = Some((start, end)),
        }
    }

    fn bytes(&self) -> usize {
        self.pending.map_or(self.bytes, |(start, end)| {
            self.bytes.saturating_add(flight_interval_bytes(start, end))
        })
    }
}

struct PreparedCopyDebtView {
    members: SmallVec<[(ServerReinjectionOutputIdentity, usize); 4]>,
    domains: SmallVec<[PreparedCopyDebtDomain; 4]>,
}

impl PreparedCopyDebtView {
    fn from_outputs(outputs: &ResponseStreamOutputs) -> Option<Self> {
        if outputs.entries.len() > 4 {
            return None;
        }
        let mut result = Self {
            members: SmallVec::new(),
            domains: SmallVec::new(),
        };
        for entry in &outputs.entries {
            let domain = result
                .domains
                .iter()
                .position(|domain| {
                    domain.underlay == entry.key.underlay
                        && domain.configured_slot == entry.configured_slot
                })
                .unwrap_or_else(|| {
                    let index = result.domains.len();
                    result.domains.push(PreparedCopyDebtDomain {
                        underlay: entry.key.underlay,
                        configured_slot: entry.configured_slot,
                        pending: None,
                        bytes: 0,
                    });
                    index
                });
            result.members.push((
                ServerReinjectionOutputIdentity {
                    key: entry.key,
                    incarnation: entry.incarnation,
                },
                domain,
            ));
        }
        Some(result)
    }
}

impl ResponsePreparedCopyObservation<'_> {
    /// Advisory reuse only. The final accepted publication still executes its
    /// existing admission and exact-owner checks. Structural changes invalidate
    /// this view; deadline expiry alone never cancels accepted-copy debt.
    pub(in crate::runtime) fn accepted_debts(
        &self,
        identities: &[ServerReinjectionOutputIdentity],
    ) -> SmallVec<[usize; 4]> {
        if identities.is_empty() {
            return SmallVec::new();
        }
        if self.zero_debt
            && self
                .binding
                .response_model_generation
                .load(Ordering::Acquire)
                == self.model_generation
            && !self.binding.flights.is_poisoned()
        {
            return smallvec::smallvec![0; identities.len()];
        }
        if let Some(view) = &self.debt {
            let outputs = self
                .binding
                .outputs
                .lock()
                .expect("server reliable stream binding lock");
            if self
                .binding
                .response_model_generation
                .load(Ordering::Acquire)
                == self.model_generation
                && !self.binding.flights.is_poisoned()
            {
                // Both the member set and the byte union are fenced by this
                // generation under outputs. Readiness/native metrics are not.
                let answer = identities
                    .iter()
                    .map(|identity| {
                        view.members
                            .iter()
                            .find(|(member, _)| {
                                member.key == identity.key
                                    && member.incarnation == identity.incarnation
                            })
                            .map_or(0, |(_, index)| view.domains[*index].bytes())
                    })
                    .collect();
                drop(outputs);
                return answer;
            }
        }
        // This also preserves the original poisoned-lock/error path.
        self.binding
            .accepted_reinjected_data_in_flight_bytes_for_outputs_at(identities)
    }
}

/// Raw copy debt is lifetime evidence, independent of current path membership
/// and suppression clocks. Do not skip a spent head to race a later suffix.
fn uncopied_completion_prefix(
    flights: &BTreeMap<u64, Vec<CarrierPathFlight>>,
    range: OffsetRange,
) -> Option<OffsetRange> {
    if range.is_empty() {
        return None;
    }
    let mut end = range.end;
    for (&start, entries) in flights.range(..range.end) {
        if start >= end {
            break;
        }
        for flight in entries {
            if flight.kind != CarrierWorkKind::ReinjectedData || flight.end <= range.start {
                continue;
            }
            if start <= range.start {
                return None;
            }
            end = end.min(start);
        }
    }
    Some(OffsetRange {
        start: range.start,
        end,
    })
}

/// Lowest original Data Sequence flight currently blocking cumulative delivery.
///
/// Recovery keeps the complete flight identity so ACK progress, attachment
/// replacement, and metric refresh cannot accidentally share one timer epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ResponseDataAckRecoveryCandidate {
    pub(in crate::runtime) start: u64,
    pub(in crate::runtime) end: u64,
    pub(in crate::runtime) key: CarrierPathKey,
    pub(in crate::runtime) output_incarnation: u64,
    pub(in crate::runtime) sent_at: Instant,
}

/// One prepared mature-frontier exception, revalidated with accepted-copy
/// ownership. Authority is exhausted credit or an exact scoped receiver gap;
/// it carries no authority for a suffix or another acquisition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct ResponseCreditFrontierProof {
    pub(in crate::runtime) range: OffsetRange,
    pub(in crate::runtime) owner: ServerReinjectionOutputIdentity,
    pub(in crate::runtime) owner_assignments: Vec<(ServerReinjectionOutputIdentity, Instant)>,
    pub(in crate::runtime) fallback_at: Instant,
    pub(in crate::runtime) reported_gap: Option<crate::runtime::relay::io::ReportedFrontierGap>,
}

/// Permission for one accepted response repair. The current Product query
/// issues the proof; binding and flight owners validate it before consuming Ready.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::runtime) enum ResponseCopyAuthority {
    Due,
    LatencyCompletion,
    ReportedHead {
        gap: crate::runtime::relay::io::ReportedFrontierGap,
        owner: ServerReinjectionOutputIdentity,
        assignment_at: Instant,
        expires_at: Instant,
    },
    CreditFrontier(ResponseCreditFrontierProof),
}

impl ResponseCopyAuthority {
    pub(in crate::runtime) fn early_lane(&self) -> Option<TrafficClass> {
        match self {
            Self::LatencyCompletion => Some(TrafficClass::Latency),
            Self::ReportedHead { .. } => Some(TrafficClass::Throughput),
            Self::Due | Self::CreditFrontier(_) => None,
        }
    }

    pub(in crate::runtime) fn credit_frontier(&self) -> Option<&ResponseCreditFrontierProof> {
        match self {
            Self::CreditFrontier(proof) => Some(proof),
            _ => None,
        }
    }

    /// Eligibility clocks are recomputed by the final query. Compare the
    /// facts authorizing the range separately from those changing clocks.
    pub(in crate::runtime) fn same_intent(&self, current: &Self) -> bool {
        match (self, current) {
            (Self::CreditFrontier(a), Self::CreditFrontier(b)) => {
                a.range == b.range
                    && a.owner == b.owner
                    && a.owner_assignments == b.owner_assignments
                    && a.reported_gap == b.reported_gap
            }
            (
                Self::ReportedHead {
                    gap,
                    owner,
                    assignment_at,
                    ..
                },
                Self::ReportedHead {
                    gap: other_gap,
                    owner: other_owner,
                    assignment_at: other_at,
                    ..
                },
            ) => gap == other_gap && owner == other_owner && assignment_at == other_at,
            _ => self == current,
        }
    }
}

#[derive(Debug, Default)]
pub(in crate::runtime) struct ResponseDataAckRelease {
    /// Outputs with exact, unambiguous OriginalData progress.
    pub(in crate::runtime) path_progress_outputs: SmallVec<[ServerReinjectionOutputIdentity; 4]>,
}

/// One locked owner for ordered Product payloads and their overlap/index state.
/// Read-only map access preserves the established recovery iteration API;
/// structural changes go through publication, indexed ACK release, terminal-copy
/// witness compaction, or clear. Dead witness identities are coverage evidence,
/// not an inventory of every historical physical publication.
#[derive(Debug, Default)]
pub(in crate::runtime::stream) struct ResponseProductFlightLedger {
    flights: BTreeMap<u64, Vec<CarrierPathFlight>>,
    overlap: ProductFlightIndex,
    recovery_revision: StateRevision,
    /// Incremental per-output sum of the latest OriginalData entry per offset
    /// bucket in `flights`, enabling O(paths) `project_lower_debt_before_offset`
    /// on the common monotone OriginalData frontier without scanning `flights`.
    original_debt_by_output: SmallVec<[((CarrierPathKey, u64), u64); 8]>,
    /// Number of retained `CarrierWorkKind::ReinjectedData` entries in `flights`,
    /// enabling O(1) short-circuiting of copy-coverage and slot-debt queries on
    /// steady-state streams with no reinjections.
    reinjected_count: usize,
    /// Offset buckets in `flights` that currently contain at least one
    /// `CarrierWorkKind::ReinjectedData` entry, allowing copy-coverage and
    /// slot-debt queries to touch only reinjected buckets instead of scanning
    /// every in-flight OriginalData bucket.
    reinjected_starts: std::collections::BTreeSet<u64>,
    /// Greatest start offset ever published for an `OriginalData` entry, used
    /// together with `non_monotonic_original_published` to prove that `flights`
    /// and `ack_ordering.acked_holes` are disjoint on `OriginalData` offsets.
    max_published_original_start: Option<u64>,
    non_monotonic_original_published: bool,
}

fn bucket_latest_original(entries: &[CarrierPathFlight]) -> Option<(CarrierPathKey, u64, u64)> {
    entries
        .iter()
        .rev()
        .find(|flight| flight.kind.is_original_transmission())
        .map(|original| {
            (
                original.key,
                original.output_incarnation,
                original.bytes as u64,
            )
        })
}

fn add_original_debt(
    debts: &mut SmallVec<[((CarrierPathKey, u64), u64); 8]>,
    key: CarrierPathKey,
    incarnation: u64,
    bytes: u64,
) {
    if bytes == 0 {
        return;
    }
    if let Some((_, total)) = debts.iter_mut().find(|(id, _)| *id == (key, incarnation)) {
        *total = total.saturating_add(bytes);
    } else {
        debts.push(((key, incarnation), bytes));
    }
}

fn sub_original_debt(
    debts: &mut SmallVec<[((CarrierPathKey, u64), u64); 8]>,
    key: CarrierPathKey,
    incarnation: u64,
    bytes: u64,
) {
    if bytes == 0 {
        return;
    }
    if let Some(pos) = debts.iter().position(|(id, _)| *id == (key, incarnation)) {
        let remaining = debts[pos].1.saturating_sub(bytes);
        if remaining == 0 {
            debts.swap_remove(pos);
        } else {
            debts[pos].1 = remaining;
        }
    }
}

impl Deref for ResponseProductFlightLedger {
    type Target = BTreeMap<u64, Vec<CarrierPathFlight>>;

    fn deref(&self) -> &Self::Target {
        &self.flights
    }
}

impl ResponseProductFlightLedger {
    pub(in crate::runtime::stream) fn publish(&mut self, start: u64, flight: CarrierPathFlight) {
        let bucket = self.flights.entry(start).or_default();
        if flight.kind.is_original_transmission() {
            if self
                .max_published_original_start
                .is_some_and(|prev_max| start <= prev_max)
            {
                self.non_monotonic_original_published = true;
            } else {
                self.max_published_original_start = Some(start);
            }
            if let Some((old_key, old_inc, old_bytes)) = bucket_latest_original(bucket) {
                sub_original_debt(
                    &mut self.original_debt_by_output,
                    old_key,
                    old_inc,
                    old_bytes,
                );
            }
            add_original_debt(
                &mut self.original_debt_by_output,
                flight.key,
                flight.output_incarnation,
                flight.bytes as u64,
            );
        }
        if flight.kind == CarrierWorkKind::ReinjectedData {
            self.reinjected_count += 1;
            self.reinjected_starts.insert(start);
        }
        let order = bucket.len();
        self.overlap
            .publish(FlightIndexKey { start, order }, flight.end);
        bucket.push(flight);
        self.recovery_revision.advance();
    }

    pub(in crate::runtime::stream) fn reinjected_count(&self) -> usize {
        self.reinjected_count
    }

    pub(in crate::runtime::stream) fn reinjected_starts(&self) -> &std::collections::BTreeSet<u64> {
        &self.reinjected_starts
    }

    pub(in crate::runtime::stream) fn release(
        &mut self,
        ranges: &[OffsetRange],
    ) -> Vec<(u64, CarrierPathReleasedFlight)> {
        let released = release_indexed_carrier_path_flight_ranges(
            &mut self.flights,
            &mut self.overlap,
            &mut self.original_debt_by_output,
            &mut self.reinjected_count,
            &mut self.reinjected_starts,
            ranges,
        );
        if !released.is_empty() {
            self.recovery_revision.advance();
        }
        released
    }

    #[cfg(test)]
    pub(in crate::runtime::stream) fn retained_geometry_for_test(
        &self,
    ) -> Vec<(u64, u64, usize, CarrierWorkKind)> {
        self.flights
            .iter()
            .flat_map(|(&start, entries)| {
                entries
                    .iter()
                    .map(move |flight| (start, flight.end, flight.bytes, flight.kind))
            })
            .collect()
    }

    #[cfg(test)]
    pub(in crate::runtime::stream) fn overlap_layout_for_test() -> (usize, usize, usize, usize) {
        ProductFlightIndex::layout_for_test()
    }

    pub(super) fn invalidate_evidence(&mut self, key: CarrierPathKey, incarnation: u64) {
        for flight in self
            .flights
            .values_mut()
            .flatten()
            .filter(|flight| flight.key == key && flight.output_incarnation == incarnation)
        {
            flight.evidence_eligible = false;
        }
    }

    /// Collapse finally retired, non-proving copies with an identical start into
    /// one real max-end coverage witness. OriginalData and every current or
    /// detaching exact owner remain unchanged. Call only under the outputs lock
    /// after final membership removal, never merely on a stale qualification.
    ///
    /// The identity index follows the retained storage, but lifetime U/M are NOT
    /// recomputed or subtracted: an Original's release remains ambiguous where a
    /// retired copy overlapped it. This is a representation change, not a
    /// new delivery acknowledgement or permission to publish another copy.
    pub(super) fn retire_and_compact_copies(
        &mut self,
        key: CarrierPathKey,
        incarnation: u64,
        protected: &[(CarrierPathKey, u64)],
    ) -> usize {
        let mut removed = 0;
        for (&start, entries) in &mut self.flights {
            let old_len = entries.len();
            let mut witness: Option<usize> = None;
            let mut write = 0;
            for read in 0..old_len {
                // Share the existing retirement traversal; do not add a second
                // complete ledger pass just to collect coverage witnesses.
                let flight = &mut entries[read];
                if flight.key == key && flight.output_incarnation == incarnation {
                    flight.evidence_eligible = false;
                }
                let retired_copy = flight.kind == CarrierWorkKind::ReinjectedData
                    && !flight.evidence_eligible
                    && flight.qualification_receipt.is_none()
                    && !protected.contains(&(flight.key, flight.output_incarnation));
                if retired_copy {
                    if let Some(index) = witness {
                        if entries[read].end > entries[index].end {
                            entries[index] = entries[read];
                        }
                        continue;
                    }
                    witness = Some(write);
                }
                // Until a row is removed, every retained row is already in its
                // final position. Do not rewrite its metadata on retirement.
                if write != read {
                    entries[write] = entries[read];
                }
                write += 1;
            }
            if write != old_len {
                entries.truncate(write);
                self.overlap.rebuild_bucket(
                    start,
                    old_len,
                    entries.iter().map(|flight| flight.end),
                );
                // Allow a following replacement append without shrink/grow
                // churn, but do not pin a once-large physical-attempt vector.
                let reserve = write.saturating_mul(2);
                if entries.capacity() > reserve {
                    entries.shrink_to(reserve);
                }
                if !entries
                    .iter()
                    .any(|flight| flight.kind == CarrierWorkKind::ReinjectedData)
                {
                    self.reinjected_starts.remove(&start);
                }
                removed += old_len - write;
            }
        }
        if removed > 0 {
            self.reinjected_count = self.reinjected_count.saturating_sub(removed);
            self.recovery_revision.advance();
        }
        removed
    }

    fn tighten_original_recovery_timing(
        &mut self,
        key: CarrierPathKey,
        incarnation: u64,
        sent_at: Instant,
        assignment_range: OffsetRange,
        timing: ReliableDataAckGapTiming,
    ) {
        let mut changed = false;
        for flight in self
            .flights
            .range_mut(assignment_range.start..assignment_range.end)
            .flat_map(|(_, entries)| entries)
            .filter(|flight| {
                flight.kind.is_original_transmission()
                    && flight.key == key
                    && flight.output_incarnation == incarnation
                    && flight.sent_at == sent_at
                    && flight.assignment_range == assignment_range
            })
        {
            changed |= flight.original_recovery_timing != Some(timing)
                || flight.owner_fallback_deadline != Some(timing.fallback_at);
            flight.original_recovery_timing = Some(timing);
            flight.owner_fallback_deadline = Some(timing.fallback_at);
        }
        if changed {
            self.recovery_revision.advance();
        }
    }

    fn tighten_owner_fallback_deadline(
        &mut self,
        start: u64,
        key: CarrierPathKey,
        incarnation: u64,
        sent_at: Instant,
        deadline: Instant,
    ) {
        let mut changed = false;
        if let Some(entries) = self.flights.get_mut(&start) {
            for flight in entries.iter_mut().filter(|flight| {
                flight.kind.is_original_transmission()
                    && flight.key == key
                    && flight.output_incarnation == incarnation
                    && flight.sent_at == sent_at
            }) {
                let next = Some(
                    flight
                        .owner_fallback_deadline
                        .map_or(deadline, |current| current.min(deadline)),
                );
                changed |= flight.owner_fallback_deadline != next;
                flight.owner_fallback_deadline = next;
            }
        }
        if changed {
            self.recovery_revision.advance();
        }
    }

    #[cfg(test)]
    pub(super) fn extend_for_test(
        &mut self,
        records: impl IntoIterator<Item = (u64, Vec<CarrierPathFlight>)>,
    ) {
        for (start, flights) in records {
            for flight in flights {
                self.publish(start, flight);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn expire_reinjection_suppression_for_test(&mut self) {
        self.recovery_revision.advance();
        for flight in self.flights.values_mut().flatten() {
            if flight.kind == CarrierWorkKind::ReinjectedData {
                flight.reinjection_suppression_deadline = Some(Instant::now());
            }
        }
    }

    #[cfg(test)]
    pub(super) fn age_reinjected_flights_for_test(&mut self, age: Duration) {
        self.recovery_revision.advance();
        let sent_at = Instant::now().checked_sub(age).unwrap_or_else(Instant::now);
        for flight in self.flights.values_mut().flatten() {
            if flight.kind == CarrierWorkKind::ReinjectedData {
                flight.sent_at = sent_at;
                flight.reinjection_suppression_deadline = flight
                    .reinjection_suppression_deadline
                    .and_then(|deadline| deadline.checked_sub(age));
            }
        }
    }

    #[cfg(test)]
    pub(super) fn age_original_flights_for_test(&mut self, age: Duration) {
        self.recovery_revision.advance();
        let sent_at = Instant::now().checked_sub(age).unwrap_or_else(Instant::now);
        for flight in self.flights.values_mut().flatten() {
            if flight.kind == CarrierWorkKind::OriginalData {
                flight.sent_at = sent_at;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn mark_original_custody_for_test(&mut self, mark: OrderedCarrierCustodyMark) {
        for flight in self.flights.values_mut().flatten() {
            if flight.kind == CarrierWorkKind::OriginalData {
                flight.owner_custody = Some(mark);
            }
        }
    }
}

/// Current retained head and the contiguous part whose assignments are all due.
/// A future head deadline remains a wake even when no byte is mature yet.
#[derive(Debug)]
pub(in crate::runtime) struct ResponseRetainedOwnerFrontier {
    pub(in crate::runtime) mature_frontier:
        Option<ReliableLiveOwnerFrontier<ServerReinjectionOutputIdentity>>,
    pub(in crate::runtime) owner_fallback_deadline: Instant,
}

impl CarrierPathFlight {
    pub(in crate::runtime::stream) fn fixed_output(
        key: CarrierPathKey,
        end: u64,
        bytes: usize,
        sent_at: Instant,
        kind: CarrierWorkKind,
        reinjection_suppression_interval: Option<Duration>,
    ) -> Self {
        Self {
            key,
            output_incarnation: 0,
            configured_slot: None,
            end,
            bytes,
            sent_at,
            kind,
            owner_fallback_deadline: None,
            assignment_range: OffsetRange {
                start: end.saturating_sub(bytes as u64),
                end,
            },
            original_recovery_timing: None,
            evidence_eligible: true,
            qualification_receipt: None,
            reinjection_suppression_deadline: reinjection_suppression_interval
                .and_then(|interval| sent_at.checked_add(interval))
                .or(reinjection_suppression_interval.map(|_| sent_at)),
            owner_custody: None,
        }
    }

    pub(in crate::runtime::stream) fn reinjected_data_bytes(self) -> Option<usize> {
        (self.kind == CarrierWorkKind::ReinjectedData).then_some(self.bytes)
    }
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct CarrierPathReleasedFlight {
    pub(super) flight: CarrierPathFlight,
    pub(super) path_proving: bool,
    /// Exact overlap that cannot advance qualification. The surrounding
    /// released bytes may still move current-generation tag weight into V.
    pub(super) qualification_ambiguous_ranges: SmallVec<[OffsetRange; 2]>,
}

impl CarrierPathReleasedFlight {
    pub(in crate::runtime::stream) fn fixed_output_sample(
        self,
    ) -> (usize, Instant, CarrierWorkKind, bool) {
        (
            self.flight.bytes,
            self.flight.sent_at,
            self.flight.kind,
            self.path_proving,
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct CarrierPathAckedHole {
    pub(super) key: CarrierPathKey,
    pub(super) output_incarnation: u64,
    pub(super) end: u64,
    pub(super) bytes: u64,
    pub(super) sent_at: Instant,
    pub(super) kind: CarrierWorkKind,
    pub(super) path_proving: bool,
}

#[derive(Debug, Default)]
pub(in crate::runtime) struct ResponseAckOrderingState {
    pub(super) contiguous_frontier: u64,
    pub(super) acked_holes: BTreeMap<u64, Vec<CarrierPathAckedHole>>,
    /// Incremental per-output sum of the latest OriginalData entry per bucket
    /// in `acked_holes`, enabling O(paths) `project_lower_debt_before_offset`
    /// even while out-of-order multipath ACKs hold many acked holes.
    original_hole_debt_by_output: SmallVec<[((CarrierPathKey, u64), u64); 8]>,
    tracked_hole_bucket_count: usize,
    hole_debt_untracked: bool,
}

pub(in crate::runtime) struct ResponseAckOrderingUpdate {
    pub(super) changed: bool,
    pub(super) contiguous_frontier: u64,
    /// Observation-only volume. Ordinary change detection uses a transaction-
    /// local delta; diagnostic builds still compute the exact reported total.
    #[cfg(feature = "lab-diagnostics")]
    pub(super) acked_hole_bytes: u64,
    // Non-proving copies may be represented by one coverage witness per
    // start. Consumers must not interpret their count as physical attempts.
    pub(super) newly_contiguous: Vec<CarrierPathAckedHole>,
}

impl ResponseAckOrderingState {
    pub(super) fn apply_normalized_ack(
        &mut self,
        ranges: &[OffsetRange],
        released: &[(u64, CarrierPathReleasedFlight)],
    ) -> ResponseAckOrderingUpdate {
        let previous_frontier = self.contiguous_frontier;
        if self.acked_holes.is_empty() {
            self.original_hole_debt_by_output.clear();
            self.tracked_hole_bucket_count = 0;
            self.hole_debt_untracked = false;
            let mut covered = previous_frontier;
            for range in ranges {
                if range.start > covered {
                    break;
                }
                covered = covered.max(range.end);
            }
            // Ordinary contiguous Original ACKs need no temporary hole map.
            // Keep exact reference ordering: already-contiguous releases first,
            // then the newly closed ordered prefix. Copies retain the general
            // path's explicit witness quotient.
            if released.iter().all(|(_, release)| {
                release.flight.kind.is_original_transmission() && release.flight.end <= covered
            }) && released.windows(2).all(|pair| pair[0].0 <= pair[1].0)
            {
                let mut newly_contiguous = Vec::with_capacity(released.len());
                for already_contiguous in [true, false] {
                    for (_, release) in released {
                        let flight = release.flight;
                        if (flight.end <= previous_frontier) != already_contiguous {
                            continue;
                        }
                        newly_contiguous.push(CarrierPathAckedHole {
                            key: flight.key,
                            output_incarnation: flight.output_incarnation,
                            end: flight.end,
                            bytes: flight.bytes as u64,
                            sent_at: flight.sent_at,
                            kind: flight.kind,
                            path_proving: release.path_proving,
                        });
                    }
                }
                self.contiguous_frontier = covered;
                return ResponseAckOrderingUpdate {
                    changed: covered != previous_frontier || !newly_contiguous.is_empty(),
                    contiguous_frontier: covered,
                    #[cfg(feature = "lab-diagnostics")]
                    acked_hole_bytes: 0,
                    newly_contiguous,
                };
            }
        }
        if self.tracked_hole_bucket_count != self.acked_holes.len() {
            self.hole_debt_untracked = true;
        }
        // Compare only the change to latest-Original hole volume. This is
        // transaction-local, not a second maintained ledger or a query cache.
        // Original extents partition the u64 stream-offset domain, so both
        // totals fit u64. Wrapping differences telescope without requiring a
        // signed total; zero means those totals agree. Drained rows separately
        // set `changed` through frontier advancement or emitted records.
        let mut hole_bytes_delta = 0_u64;
        let mut newly_contiguous = Vec::new();

        for (offset, release) in released {
            let flight = release.flight;
            let hole = CarrierPathAckedHole {
                key: flight.key,
                output_incarnation: flight.output_incarnation,
                end: flight.end,
                bytes: flight.bytes as u64,
                sent_at: flight.sent_at,
                kind: flight.kind,
                path_proving: release.path_proving,
            };
            if hole.end <= self.contiguous_frontier {
                newly_contiguous.push(hole);
            } else {
                let is_new_bucket = !self.acked_holes.contains_key(offset);
                let holes = self.acked_holes.entry(*offset).or_default();
                if is_new_bucket && !self.hole_debt_untracked {
                    self.tracked_hole_bucket_count += 1;
                }
                if hole.kind.is_original_transmission() {
                    let prev_orig = response_latest_original_hole(holes).map(|previous| {
                        (previous.key, previous.output_incarnation, previous.bytes)
                    });
                    let previous = prev_orig.map_or(0, |(_, _, bytes)| bytes);
                    hole_bytes_delta = hole_bytes_delta
                        .wrapping_sub(previous)
                        .wrapping_add(hole.bytes);
                    if !self.hole_debt_untracked {
                        if let Some((k, inc, b)) = prev_orig {
                            sub_original_debt(&mut self.original_hole_debt_by_output, k, inc, b);
                        }
                        add_original_debt(
                            &mut self.original_hole_debt_by_output,
                            hole.key,
                            hole.output_incarnation,
                            hole.bytes,
                        );
                    }
                }
                // Flight release has already produced its accounting records;
                // this step does not modify them. A non-proving copy contributes
                // only coverage to ordering.
                if hole.kind == CarrierWorkKind::ReinjectedData
                    && !hole.path_proving
                    && let Some(cover) = holes.iter_mut().find(|existing| {
                        existing.kind == CarrierWorkKind::ReinjectedData && !existing.path_proving
                    })
                {
                    // Equal starts make their union the largest endpoint. Keep
                    // a real witness rather than synthesizing path authority.
                    if hole.end > cover.end {
                        *cover = hole;
                    }
                } else {
                    holes.push(hole);
                }
            }
        }

        self.advance_contiguous_frontier(ranges);
        let frontier = self.contiguous_frontier;
        // With no reachable start, every retained end is beyond the
        // frontier. A duplicate/gap ACK need not sweep unrelated holes.
        if self
            .acked_holes
            .first_key_value()
            .is_some_and(|(start, _)| *start <= frontier)
        {
            let mut drained_keys: SmallVec<[u64; 16]> = SmallVec::new();
            for (&start, holes) in self.acked_holes.range_mut(..=frontier) {
                let prev_orig = (!self.hole_debt_untracked)
                    .then(|| {
                        response_latest_original_hole(holes)
                            .map(|h| (h.key, h.output_incarnation, h.bytes))
                    })
                    .flatten();
                let mut removed_any = false;
                holes.retain(|hole| {
                    if hole.end <= frontier {
                        newly_contiguous.push(*hole);
                        removed_any = true;
                        false
                    } else {
                        true
                    }
                });
                if removed_any && !self.hole_debt_untracked {
                    let next_orig = response_latest_original_hole(holes)
                        .map(|h| (h.key, h.output_incarnation, h.bytes));
                    if prev_orig != next_orig {
                        if let Some((k, inc, b)) = prev_orig {
                            sub_original_debt(&mut self.original_hole_debt_by_output, k, inc, b);
                        }
                        if let Some((k, inc, b)) = next_orig {
                            add_original_debt(&mut self.original_hole_debt_by_output, k, inc, b);
                        }
                    }
                }
                if holes.is_empty() {
                    drained_keys.push(start);
                }
            }
            for start in drained_keys {
                self.acked_holes.remove(&start);
                if !self.hole_debt_untracked {
                    self.tracked_hole_bucket_count =
                        self.tracked_hole_bucket_count.saturating_sub(1);
                }
            }
            if self.acked_holes.is_empty() {
                self.original_hole_debt_by_output.clear();
                self.tracked_hole_bucket_count = 0;
                self.hole_debt_untracked = false;
            }
        }
        #[cfg(feature = "lab-diagnostics")]
        let acked_hole_bytes = self.acked_hole_bytes();

        ResponseAckOrderingUpdate {
            changed: previous_frontier != self.contiguous_frontier
                || hole_bytes_delta != 0
                || !newly_contiguous.is_empty(),
            contiguous_frontier: self.contiguous_frontier,
            #[cfg(feature = "lab-diagnostics")]
            acked_hole_bytes,
            newly_contiguous,
        }
    }

    fn advance_contiguous_frontier(&mut self, ranges: &[OffsetRange]) {
        // Reachability is the ordered union of newly acknowledged masks and
        // stored holes. Do not freeze a BTree range at the old frontier: a
        // chain of adjacent holes would then rescan its prefix for every hop.
        let mut masks = ranges.iter().peekable();
        let mut holes = self.acked_holes.iter().peekable();
        let mut frontier = self.contiguous_frontier;
        loop {
            let take_mask = match (masks.peek(), holes.peek()) {
                (Some(mask), Some((start, _))) => mask.start <= **start,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            if take_mask {
                let mask = masks.next().expect("peeked ACK mask");
                if mask.start > frontier {
                    break;
                }
                frontier = frontier.max(mask.end);
            } else {
                let (start, entries) = holes.next().expect("peeked ACK hole");
                if *start > frontier {
                    break;
                }
                for hole in entries {
                    frontier = frontier.max(hole.end);
                }
            }
        }
        self.contiguous_frontier = frontier;
    }

    #[cfg(any(test, feature = "lab-diagnostics"))]
    pub(super) fn acked_hole_bytes(&self) -> u64 {
        self.acked_holes
            .values()
            .filter_map(|holes| response_latest_original_hole(holes))
            .map(|hole| hole.bytes)
            .sum()
    }
}

pub(in crate::runtime) fn response_latest_original_hole(
    holes: &[CarrierPathAckedHole],
) -> Option<&CarrierPathAckedHole> {
    holes
        .iter()
        .rev()
        .find(|hole| hole.kind.is_original_transmission())
}

impl ResponseStreamBinding {
    pub(in crate::runtime) fn tail_reinjection_snapshot(
        &self,
        ack_frontier: u64,
        lane: TrafficClass,
    ) -> Option<PathSnapshot> {
        let owner = self.blocking_original_path_at_or_after(ack_frontier);
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        owner.and_then(|(key, incarnation)| {
            outputs.snapshot_for_instance(key, incarnation, lane, self.mux_limits)
        })
    }

    pub(in crate::runtime) fn data_ack_recovery_candidate(
        &self,
        ack_frontier: u64,
    ) -> Option<ResponseDataAckRecoveryCandidate> {
        self.blocking_original_flight_at_or_after(ack_frontier)
            .map(|(start, flight)| ResponseDataAckRecoveryCandidate {
                start,
                end: flight.end,
                key: flight.key,
                output_incarnation: flight.output_incarnation,
                sent_at: flight.sent_at,
            })
    }

    /// Returns the earliest current-epoch OriginalData flight below a complete
    /// authoritative Data ACK horizon for every exact output that can still
    /// prove progress. Output lifetime and flight evidence are matched by
    /// incarnation. An output already withdrawn from OriginalData placement is
    /// recovery work, not another staleness observation.
    pub(in crate::runtime) fn data_ack_recovery_candidates(
        &self,
        gaps: &[OffsetRange],
        lane: TrafficClass,
    ) -> SmallVec<[ResponseDataAckRecoveryCandidate; 4]> {
        let Some(last_gap) = gaps.last() else {
            return SmallVec::new();
        };
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let mut live_outputs = outputs
            .entries
            .iter()
            .filter(|entry| {
                server_output_payload_schedulable(
                    entry,
                    outputs.data_level_queue_bytes,
                    lane,
                    self.mux_limits,
                ) && !entry.qualification.stale_for_original_data()
            })
            .map(|entry| ((entry.key, entry.incarnation), false))
            .collect::<SmallVec<[_; 4]>>();
        if live_outputs.is_empty() {
            return SmallVec::new();
        }

        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let mut candidates = SmallVec::<[ResponseDataAckRecoveryCandidate; 4]>::new();
        'flights: for (start, path_flights) in flights.range(..last_gap.end) {
            for flight in path_flights {
                if flight.end <= *start
                    || !flight.kind.is_original_transmission()
                    || !flight.evidence_eligible
                {
                    continue;
                }
                let first_gap = gaps.partition_point(|gap| gap.end <= *start);
                let Some(gap) = gaps.get(first_gap).filter(|gap| gap.start < flight.end) else {
                    continue;
                };
                let identity = (flight.key, flight.output_incarnation);
                let Some((_, observed)) = live_outputs
                    .iter_mut()
                    .find(|(candidate, _)| *candidate == identity)
                else {
                    continue;
                };
                if *observed {
                    continue;
                }
                *observed = true;
                candidates.push(ResponseDataAckRecoveryCandidate {
                    start: (*start).max(gap.start),
                    end: flight.end.min(gap.end),
                    key: flight.key,
                    output_incarnation: flight.output_incarnation,
                    sent_at: flight.sent_at,
                });
                if candidates.len() == live_outputs.len() {
                    break 'flights;
                }
            }
        }
        candidates
    }

    pub(in crate::runtime) fn has_multipath_reinjection_alternative(&self) -> bool {
        let lane = self.lane();
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        outputs
            .entries
            .iter()
            .filter(|entry| {
                server_output_payload_schedulable(
                    entry,
                    outputs.data_level_queue_bytes,
                    lane,
                    self.mux_limits,
                ) && !entry.qualification.stale_for_original_data()
            })
            .take(2)
            .count()
            > 1
    }

    pub(in crate::runtime) fn has_nonstale_reinjection_alternative(
        &self,
        candidate: ServerReinjectionOutputIdentity,
        lane: TrafficClass,
    ) -> bool {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        outputs.entries.iter().any(|entry| {
            server_output_payload_schedulable(
                entry,
                outputs.data_level_queue_bytes,
                lane,
                self.mux_limits,
            ) && !entry.qualification.stale_for_original_data()
                && (entry.key != candidate.key || entry.incarnation != candidate.incarnation)
        })
    }

    pub(in crate::runtime) fn mark_output_stale(
        &self,
        identity: ServerReinjectionOutputIdentity,
        lane: TrafficClass,
    ) -> bool {
        let mut outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let data_level_queue_bytes = outputs.data_level_queue_bytes;
        let has_nonstale_alternative = outputs.entries.iter().any(|entry| {
            server_output_payload_schedulable(entry, data_level_queue_bytes, lane, self.mux_limits)
                && !entry.qualification.stale_for_original_data()
                && (entry.key != identity.key || entry.incarnation != identity.incarnation)
        });
        if !has_nonstale_alternative {
            return false;
        }
        let changed = outputs.entries.iter_mut().any(|entry| {
            if entry.key == identity.key
                && entry.incarnation == identity.incarnation
                && server_output_payload_schedulable(
                    entry,
                    data_level_queue_bytes,
                    lane,
                    self.mux_limits,
                )
                && !entry.qualification.stale_for_original_data()
            {
                entry.qualification = StreamPathQualification::Stale {
                    retry_at: Instant::now(),
                };
                entry.product_rate_epoch = None;
                entry.tcp_product_rate_evidence = None;
                entry.delivery_samples = 0;
                entry.original_data_acked_bytes = 0;
                entry.product_qualification.revoke();
                true
            } else {
                false
            }
        });
        if changed {
            drop(outputs);
            self.invalidate_path_flight_evidence(identity.key, identity.incarnation);
            self.response_model_generation
                .fetch_add(1, Ordering::AcqRel);
            self.evidence_generation.fetch_add(1, Ordering::AcqRel);
        } else {
            drop(outputs);
        }
        if changed {
            self.notify_update();
        }
        changed
    }

    #[cfg(test)]
    pub(in crate::runtime) fn output_is_stale(
        &self,
        identity: ServerReinjectionOutputIdentity,
    ) -> bool {
        self.outputs
            .lock()
            .expect("server reliable stream binding lock")
            .entries
            .iter()
            .any(|entry| {
                entry.key == identity.key
                    && entry.incarnation == identity.incarnation
                    && !entry.commands.is_closed()
                    && entry.qualification.stale_for_original_data()
            })
    }

    pub(in crate::runtime) fn stale_original_outputs(
        &self,
        lane: TrafficClass,
    ) -> Vec<ServerReinjectionOutputIdentity> {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let stale_outputs = outputs
            .entries
            .iter()
            .chain(outputs.detaching.iter())
            .filter(|entry| entry.qualification.stale_for_original_data())
            .filter(|stale| {
                outputs.entries.iter().any(|entry| {
                    server_output_payload_schedulable(
                        entry,
                        outputs.data_level_queue_bytes,
                        lane,
                        self.mux_limits,
                    ) && !entry.qualification.stale_for_original_data()
                        && (entry.key != stale.key || entry.incarnation != stale.incarnation)
                })
            })
            .map(|entry| ServerReinjectionOutputIdentity {
                key: entry.key,
                incarnation: entry.incarnation,
            })
            .collect::<Vec<_>>();
        drop(outputs);
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        stale_outputs
            .into_iter()
            .filter(|identity| {
                flights.values().any(|path_flights| {
                    path_flights.iter().any(|flight| {
                        flight.kind.is_original_transmission()
                            && flight.key == identity.key
                            && flight.output_incarnation == identity.incarnation
                    })
                })
            })
            .collect()
    }

    /// Observes one stale owner's due ranges and next exact-copy expiry in one
    /// ledger pass. The actor must consume both fields from this observation.
    pub(in crate::runtime) fn stale_original_recovery_state(
        &self,
        identity: ServerReinjectionOutputIdentity,
        lane: TrafficClass,
    ) -> RangeRecoveryState {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let owner_is_stale = outputs.entries.iter().any(|entry| {
            entry.key == identity.key
                && entry.incarnation == identity.incarnation
                && entry.qualification.stale_for_original_data()
        });
        if !owner_is_stale {
            return RangeRecoveryState::default();
        }
        let available_outputs = outputs
            .entries
            .iter()
            .filter(|entry| {
                server_output_payload_schedulable(
                    entry,
                    outputs.data_level_queue_bytes,
                    lane,
                    self.mux_limits,
                ) && !entry.qualification.stale_for_original_data()
            })
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<Vec<_>>();
        if available_outputs.is_empty() {
            return RangeRecoveryState::default();
        }
        let current_copy_outputs = outputs
            .entries
            .iter()
            .filter(|entry| entry.key != identity.key || entry.incarnation != identity.incarnation)
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<Vec<_>>();
        drop(outputs);
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let now = Instant::now();
        let mut stale_original_ranges = Vec::new();
        let mut current_reinjections = Vec::new();
        for (start, path_flights) in flights.iter() {
            if let Some(flight) = path_flights.iter().find(|flight| {
                flight.kind.is_original_transmission()
                    && flight.key == identity.key
                    && flight.output_incarnation == identity.incarnation
            }) {
                stale_original_ranges.push(OffsetRange {
                    start: *start,
                    end: flight.end,
                });
            }
            for flight in path_flights {
                if flight.kind != CarrierWorkKind::ReinjectedData
                    || !current_copy_outputs.contains(&(flight.key, flight.output_incarnation))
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
        let stale_original_ranges = normalize_offset_ranges(stale_original_ranges);
        if stale_original_ranges.is_empty() {
            return RangeRecoveryState::default();
        }

        let mut retry_deadline = None;
        let mut live_reinjected_ranges = Vec::new();
        let mut original_index = 0usize;
        for (range, deadline) in current_reinjections {
            while original_index < stale_original_ranges.len()
                && stale_original_ranges[original_index].end <= range.start
            {
                original_index += 1;
            }
            if stale_original_ranges
                .get(original_index)
                .is_some_and(|original| original.start < range.end)
            {
                retry_deadline =
                    Some(retry_deadline.map_or(deadline, |current: Instant| current.min(deadline)));
                live_reinjected_ranges.push(range);
            }
        }
        let live_reinjected_ranges = normalize_offset_ranges(live_reinjected_ranges);
        RangeRecoveryState {
            uncovered_ranges: offset_ranges_not_covered(
                &stale_original_ranges,
                &live_reinjected_ranges,
            ),
            retry_deadline,
        }
    }

    pub(in crate::runtime) fn has_reinjection_path_for_frame(&self, frame: &Frame) -> bool {
        let avoid_outputs = self.flight_outputs_overlapping_frame(frame);
        let lane = self.lane();
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        outputs.entries.iter().any(|entry| {
            server_output_payload_schedulable(
                entry,
                outputs.data_level_queue_bytes,
                lane,
                self.mux_limits,
            ) && !entry.qualification.stale_for_original_data()
                && !avoid_outputs.contains(&(entry.key, entry.incarnation))
        })
    }

    pub(in crate::runtime) fn has_tail_reinjection_output_for_frame(&self, frame: &Frame) -> bool {
        let owner_outputs = self.original_flight_outputs_overlapping_frame(frame);
        if owner_outputs.is_empty() {
            return false;
        }
        let avoid_outputs = self.flight_outputs_overlapping_frame(frame);
        let lane = self.lane();
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        outputs.entries.iter().any(|entry| {
            server_output_payload_schedulable(
                entry,
                outputs.data_level_queue_bytes,
                lane,
                self.mux_limits,
            ) && !entry.qualification.stale_for_original_data()
                && !avoid_outputs.contains(&(entry.key, entry.incarnation))
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn has_recent_reinjection_overlap(&self, frame: &Frame) -> bool {
        self.reinjection_suppression_deadline(frame).is_some()
    }

    /// Earliest frozen accepted-copy expiry overlapping one exact range.
    pub(in crate::runtime) fn reinjection_suppression_deadline(
        &self,
        frame: &Frame,
    ) -> Option<Instant> {
        let (start, end, _) = reliable_stream_frame_extent(frame)?;
        let now = Instant::now();
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let current_outputs = outputs
            .entries
            .iter()
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        drop(outputs);
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        product_flights_have_recent_reinjection_overlap(
            &flights,
            start,
            end,
            now,
            |key, incarnation| current_outputs.contains(&(key, incarnation)),
        )
    }

    /// Earliest immutable expiry of any ReinjectedData copy whose exact
    /// attachment remains in current Product scheduling membership.
    pub(in crate::runtime) fn earliest_reinjection_suppression_deadline(&self) -> Option<Instant> {
        {
            let flights = self
                .flights
                .lock()
                .expect("server reliable stream flight lock");
            if flights.reinjected_count() == 0 {
                return None;
            }
        }
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let current_outputs = outputs
            .entries
            .iter()
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        drop(outputs);
        let now = Instant::now();
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        if flights.reinjected_count() == 0 {
            return None;
        }
        flights
            .reinjected_starts()
            .iter()
            .filter_map(|start| flights.get(start))
            .flat_map(|flights| flights.iter())
            .filter(|flight| {
                flight.kind == CarrierWorkKind::ReinjectedData
                    && current_outputs.contains(&(flight.key, flight.output_incarnation))
            })
            .filter_map(|flight| flight.reinjection_suppression_deadline)
            .filter(|deadline| *deadline > now)
            .min()
    }

    /// Exact accepted ReinjectedData bytes whose frozen native-recovery
    /// ownership remains live on one output incarnation.
    #[cfg(test)]
    pub(in crate::runtime) fn live_reinjected_data_in_flight_bytes_at(
        &self,
        identity: ServerReinjectionOutputIdentity,
        now: Instant,
    ) -> usize {
        if !self
            .outputs
            .lock()
            .expect("server reliable stream binding lock")
            .entries
            .iter()
            .any(|entry| entry.key == identity.key && entry.incarnation == identity.incarnation)
        {
            return 0;
        }
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .values()
            .flat_map(|flights| flights.iter())
            .filter(|flight| {
                flight.kind == CarrierWorkKind::ReinjectedData
                    && flight.key == identity.key
                    && flight.output_incarnation == identity.incarnation
                    && flight
                        .reinjection_suppression_deadline
                        .is_some_and(|deadline| deadline > now)
            })
            .fold(0usize, |bytes, flight| bytes.saturating_add(flight.bytes))
    }

    /// Interval-union ReinjectedData debt for the selected output's stable
    /// configured slot.
    ///
    /// A native recovery/suppression deadline cannot renew this debt. Product
    /// DataACK clips the retained intervals; removal from current Product
    /// scheduling membership transfers publication authority to a successor.
    pub(in crate::runtime) fn accepted_reinjected_data_in_flight_bytes_at(
        &self,
        identity: ServerReinjectionOutputIdentity,
    ) -> usize {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let Some((underlay, configured_slot)) = outputs
            .entries
            .iter()
            .find(|entry| entry.key == identity.key && entry.incarnation == identity.incarnation)
            .map(|entry| (entry.key.underlay, entry.configured_slot))
        else {
            return 0;
        };
        let current_slot_outputs = outputs
            .entries
            .iter()
            .filter(|entry| {
                entry.key.underlay == underlay && entry.configured_slot == configured_slot
            })
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        self.retained_reinjected_data_bytes_for_slot(
            underlay,
            configured_slot,
            &current_slot_outputs,
        )
    }

    /// Observes ReinjectedData interval-union debt for several candidate
    /// outputs from one coherent output-membership / Product-flight snapshot.
    /// Results preserve input order; an output that is no longer current has
    /// zero debt, matching the single-output query above.
    pub(in crate::runtime) fn accepted_reinjected_data_in_flight_bytes_for_outputs_at(
        &self,
        identities: &[ServerReinjectionOutputIdentity],
    ) -> SmallVec<[usize; 4]> {
        #[cfg(test)]
        {
            self.accepted_reinjected_data_in_flight_bytes_for_outputs_at_inner(identities, None)
        }
        #[cfg(not(test))]
        {
            self.accepted_reinjected_data_in_flight_bytes_for_outputs_at_inner(identities)
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn accepted_reinjected_data_in_flight_bytes_for_outputs_at_with_flight_visits(
        &self,
        identities: &[ServerReinjectionOutputIdentity],
    ) -> (SmallVec<[usize; 4]>, usize) {
        let mut flight_visits = 0usize;
        let bytes = self.accepted_reinjected_data_in_flight_bytes_for_outputs_at_inner(
            identities,
            Some(&mut flight_visits),
        );
        (bytes, flight_visits)
    }

    fn accepted_reinjected_data_in_flight_bytes_for_outputs_at_inner(
        &self,
        identities: &[ServerReinjectionOutputIdentity],
        #[cfg(test)] mut flight_visits: Option<&mut usize>,
    ) -> SmallVec<[usize; 4]> {
        if identities.is_empty() {
            return SmallVec::new();
        }

        // Keep outputs locked through the one flight scan. This is the same
        // output -> flight lock order used by final admission and makes the
        // exact current-member set coherent with the retained physical flights.
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let mut domains = SmallVec::<[ReinjectedSlotDebtObservation; 16]>::new();
        let mut identity_domains = SmallVec::<[Option<usize>; 16]>::new();
        let mut domain_indices: Option<HashMap<(UnderlayProtocol, ConfiguredMemberSlot), usize>> =
            None;
        for identity in identities {
            let target = outputs.entries.iter().find(|entry| {
                entry.key == identity.key && entry.incarnation == identity.incarnation
            });
            let Some(target) = target else {
                identity_domains.push(None);
                continue;
            };
            let underlay = target.key.underlay;
            let configured_slot = target.configured_slot;
            let domain_key = (underlay, configured_slot);
            let existing_domain = match &domain_indices {
                Some(indices) => indices.get(&domain_key).copied(),
                None => domains.iter().position(|domain| {
                    domain.underlay == underlay && domain.configured_slot == configured_slot
                }),
            };
            let domain_index = match existing_domain {
                Some(index) => index,
                None => {
                    // Stay allocation-free for up to 16 slots, then promote once
                    // so a wider candidate set avoids quadratic lookups.
                    if domain_indices.is_none() && domains.len() == 16 {
                        domain_indices = Some(
                            domains
                                .iter()
                                .enumerate()
                                .map(|(index, domain)| {
                                    ((domain.underlay, domain.configured_slot), index)
                                })
                                .collect(),
                        );
                    }
                    let index = domains.len();
                    domains.push(ReinjectedSlotDebtObservation {
                        underlay,
                        configured_slot,
                        current_outputs: SmallVec::new(),
                        pending_union: None,
                        bytes: 0,
                    });
                    if let Some(indices) = &mut domain_indices {
                        indices.insert(domain_key, index);
                    }
                    index
                }
            };
            identity_domains.push(Some(domain_index));
        }

        // Every requested identity may have become stale before this query.
        // Preserve the old zero result without walking unrelated flight state.
        if domains.is_empty() {
            let mut debts = SmallVec::<[usize; 4]>::new();
            debts.resize(identities.len(), 0);
            return debts;
        }

        // Keep one-to-four candidate slot sets allocation-free. Wider sets get
        // one temporary lookup map so per-flight domain selection stays O(1).
        for entry in &outputs.entries {
            let domain_index = match &domain_indices {
                Some(indices) => indices
                    .get(&(entry.key.underlay, entry.configured_slot))
                    .copied(),
                None => domains.iter().position(|domain| {
                    domain.underlay == entry.key.underlay
                        && domain.configured_slot == entry.configured_slot
                }),
            };
            if let Some(domain_index) = domain_index {
                domains[domain_index]
                    .current_outputs
                    .push((entry.key, entry.incarnation));
            }
        }
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        for (&start, entries) in flights.iter() {
            for flight in entries {
                #[cfg(test)]
                if let Some(visits) = flight_visits.as_deref_mut() {
                    *visits = (*visits).saturating_add(1);
                }
                if flight.kind != CarrierWorkKind::ReinjectedData || flight.end <= start {
                    continue;
                }
                let Some(configured_slot) = flight.configured_slot else {
                    continue;
                };
                let domain_index = match &domain_indices {
                    Some(indices) => indices
                        .get(&(flight.key.underlay, configured_slot))
                        .copied(),
                    None => domains.iter().position(|domain| {
                        domain.underlay == flight.key.underlay
                            && domain.configured_slot == configured_slot
                    }),
                };
                let Some(domain_index) = domain_index else {
                    continue;
                };
                let domain = &mut domains[domain_index];
                if !domain
                    .current_outputs
                    .contains(&(flight.key, flight.output_incarnation))
                {
                    continue;
                }
                match domain.pending_union {
                    Some((union_start, union_end)) if union_end >= start => {
                        domain.pending_union = Some((union_start, union_end.max(flight.end)));
                    }
                    Some((union_start, union_end)) => {
                        domain.bytes = domain
                            .bytes
                            .saturating_add(flight_interval_bytes(union_start, union_end));
                        domain.pending_union = Some((start, flight.end));
                    }
                    None => domain.pending_union = Some((start, flight.end)),
                }
            }
        }
        drop(flights);
        for domain in &mut domains {
            if let Some((start, end)) = domain.pending_union.take() {
                domain.bytes = domain
                    .bytes
                    .saturating_add(flight_interval_bytes(start, end));
            }
        }
        identity_domains
            .into_iter()
            .map(|domain_index| domain_index.map_or(0, |index| domains[index].bytes))
            .collect::<SmallVec<[usize; 4]>>()
    }

    /// Raw retained range union after one exact target has already been
    /// validated under the output lock. Physical attempts remain separately
    /// retained for exact ACK ambiguity and cumulative wire accounting.
    fn retained_reinjected_data_bytes_for_slot(
        &self,
        underlay: UnderlayProtocol,
        configured_slot: ConfiguredMemberSlot,
        current_slot_outputs: &[(CarrierPathKey, u64)],
    ) -> usize {
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        if flights.reinjected_count() == 0 {
            return 0;
        }
        let ranges = flights
            .reinjected_starts()
            .iter()
            .filter_map(|&start| flights.get(&start).map(|entries| (start, entries)))
            .flat_map(|(start, flights)| {
                flights.iter().filter_map(move |flight| {
                    (flight.kind == CarrierWorkKind::ReinjectedData
                        && flight.key.underlay == underlay
                        && flight.configured_slot == Some(configured_slot)
                        && current_slot_outputs.contains(&(flight.key, flight.output_incarnation)))
                    .then_some(OffsetRange {
                        start,
                        end: flight.end,
                    })
                })
            })
            .collect::<Vec<_>>();
        drop(flights);
        normalize_offset_ranges(ranges)
            .into_iter()
            .fold(0usize, |bytes, range| {
                bytes.saturating_add(flight_interval_bytes(range.start, range.end))
            })
    }

    /// Returns every unacknowledged OriginalData range whose exact attachment
    /// has left Product scheduling membership, excluding bytes already
    /// reinjected by another current publication owner.
    #[cfg(test)]
    pub(in crate::runtime) fn uncovered_failed_original_ranges(&self) -> Vec<OffsetRange> {
        self.failed_original_recovery_state().uncovered_ranges
    }

    /// Failed-owner due ranges and the earliest exact accepted-copy expiry are
    /// observed under one flight snapshot so the actor can wake precisely.
    pub(in crate::runtime) fn failed_original_recovery_state(&self) -> RangeRecoveryState {
        let lane = self.lane();
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let available_outputs = outputs
            .entries
            .iter()
            .filter(|entry| {
                server_output_payload_schedulable(
                    entry,
                    outputs.data_level_queue_bytes,
                    lane,
                    self.mux_limits,
                ) && !entry.qualification.stale_for_original_data()
            })
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<Vec<_>>();
        if available_outputs.is_empty() {
            return RangeRecoveryState::default();
        }
        let current_outputs = outputs
            .entries
            .iter()
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let failed_original_ranges = normalize_offset_ranges(
            flights
                .iter()
                .filter_map(|(start, path_flights)| {
                    let original = path_flights
                        .iter()
                        .rev()
                        .find(|flight| flight.kind.is_original_transmission())?;
                    (!current_outputs.contains(&(original.key, original.output_incarnation)))
                        .then_some(OffsetRange {
                            start: *start,
                            end: original.end,
                        })
                })
                .collect(),
        );
        if failed_original_ranges.is_empty() {
            return RangeRecoveryState::default();
        }
        let now = Instant::now();
        let mut retry_deadline = None;
        let mut live_reinjected_ranges = Vec::new();
        for (start, path_flights) in flights.iter() {
            for flight in path_flights {
                let Some(deadline) = flight.reinjection_suppression_deadline else {
                    continue;
                };
                if flight.kind != CarrierWorkKind::ReinjectedData
                    || deadline <= now
                    || !current_outputs.contains(&(flight.key, flight.output_incarnation))
                    || !failed_original_ranges
                        .iter()
                        .any(|original| original.start < flight.end && *start < original.end)
                {
                    continue;
                }
                retry_deadline =
                    Some(retry_deadline.map_or(deadline, |current: Instant| current.min(deadline)));
                live_reinjected_ranges.push(OffsetRange {
                    start: *start,
                    end: flight.end,
                });
            }
        }
        let live_reinjected_ranges = normalize_offset_ranges(live_reinjected_ranges);
        RangeRecoveryState {
            uncovered_ranges: offset_ranges_not_covered(
                &failed_original_ranges,
                &live_reinjected_ranges,
            ),
            retry_deadline,
        }
    }

    pub(in crate::runtime) fn has_untracked_data_reinjection_path_for_frame(
        &self,
        frame: &Frame,
    ) -> bool {
        if !self.all_flight_outputs_overlapping_frame(frame).is_empty() {
            return false;
        }
        let lane = self.lane();
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        outputs.entries.iter().any(|entry| {
            server_output_payload_schedulable(
                entry,
                outputs.data_level_queue_bytes,
                lane,
                self.mux_limits,
            ) && !entry.qualification.stale_for_original_data()
        })
    }

    pub(in crate::runtime) fn release_normalized_acked_ranges(
        &self,
        ranges: &[OffsetRange],
    ) -> ResponseDataAckRelease {
        self.release_normalized_acked_ranges_at_inner(ranges, Instant::now())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn release_normalized_acked_ranges_at(
        &self,
        ranges: &[OffsetRange],
        now: Instant,
    ) -> ResponseDataAckRelease {
        self.release_normalized_acked_ranges_at_inner(ranges, now)
    }

    fn release_normalized_acked_ranges_at_inner(
        &self,
        ranges: &[OffsetRange],
        now: Instant,
    ) -> ResponseDataAckRelease {
        if ranges.is_empty() {
            return ResponseDataAckRelease::default();
        }
        let mut outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let mut flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let released = flights.release(ranges);
        if released.is_empty() {
            drop(flights);
            let ordering_update = self
                .ack_ordering
                .lock()
                .expect("server response ACK ordering lock")
                .apply_normalized_ack(ranges, &[]);
            if ordering_update.changed {
                // Publish the generation only after the coherent ordering view
                // exists. Duplicate ACKs need no fence or shared atomic write.
                self.response_model_generation
                    .fetch_add(1, Ordering::AcqRel);
            }
            drop(outputs);
            if ordering_update.changed {
                self.notify_update();
            }
            return ResponseDataAckRelease::default();
        }
        drop(flights);

        let ordering_update = {
            let mut ordering = self
                .ack_ordering
                .lock()
                .expect("server response ACK ordering lock");
            ordering.apply_normalized_ack(ranges, &released)
        };
        #[cfg(feature = "lab-diagnostics")]
        if ordering_update.acked_hole_bytes > 0 {
            lab_diagnostic(
                "server_ack_ordering_state",
                format_args!(
                    "session_id={} contiguous_frontier={} acked_hole_bytes={} released_history_rows={}",
                    self.session_id.0,
                    ordering_update.contiguous_frontier,
                    ordering_update.acked_hole_bytes,
                    released.len(),
                ),
            );
        }

        let mut changed = false;
        let mut evidence_changed = false;
        let mut trial_failed = false;
        let mut data_ack_progress_outputs = SmallVec::<[ServerReinjectionOutputIdentity; 4]>::new();
        let mut path_samples =
            SmallVec::<[((CarrierPathKey, u64), (u64, u64, Instant, Instant)); 4]>::new();
        for (released_start, release) in released {
            let flight = release.flight;
            let released_range = OffsetRange {
                start: released_start,
                end: flight.end,
            };
            let identity = (flight.key, flight.output_incarnation);
            if flight.kind.is_original_transmission() {
                // Shared Product debt survives output detach/replacement and is
                // released only by the exact MPP DataACK transaction.
                outputs.original_data_in_flight_bytes = outputs
                    .original_data_in_flight_bytes
                    .checked_sub(flight.bytes as u64)
                    .expect("response shared OriginalData debt covers released flight");
            }
            let ResponseStreamOutputs {
                entries, detaching, ..
            } = &mut *outputs;
            if let Some(entry) = entries
                .iter_mut()
                .chain(detaching.iter_mut())
                .find(|entry| {
                    entry.key == flight.key && entry.incarnation == flight.output_incarnation
                })
            {
                entry.bytes_in_flight = entry.bytes_in_flight.saturating_sub(flight.bytes as u64);
                if flight.kind.is_original_transmission() {
                    let prior_original_flight = entry.original_data_in_flight_bytes;
                    entry.original_data_in_flight_bytes = entry
                        .original_data_in_flight_bytes
                        .saturating_sub(flight.bytes as u64);
                    if prior_original_flight > 0 && entry.original_data_in_flight_bytes == 0 {
                        entry.load_registration.deactivate();
                    }
                }
                let unambiguous_qualification_ranges = offset_ranges_not_covered(
                    &[released_range],
                    &release.qualification_ambiguous_ranges,
                );
                let has_unambiguous_original = flight.kind.is_original_transmission()
                    && !unambiguous_qualification_ranges.is_empty();
                let current_generation_original = has_unambiguous_original
                    && flight.evidence_eligible
                    && entry
                        .qualification
                        .observe_unique_original_progress(flight.sent_at);
                if let Some(receipt) = flight.qualification_receipt {
                    let authority_before = entry.product_qualification.authority();
                    for ambiguous in &release.qualification_ambiguous_ranges {
                        entry
                            .product_qualification
                            .release_ambiguous(receipt, *ambiguous);
                    }
                    if current_generation_original {
                        for exact in unambiguous_qualification_ranges {
                            entry.product_qualification.release_exact(receipt, exact);
                        }
                        if entry.product_qualification.qualified() {
                            entry.consecutive_failed_trials = 0;
                        }
                    }
                    if entry.product_qualification.authority() != authority_before {
                        evidence_changed = true;
                    }
                }
                if entry
                    .product_qualification
                    .trial_failed_without_verification()
                {
                    trial_failed = true;
                }
                let product_evidence_eligible = release.path_proving && current_generation_original;
                if product_evidence_eligible {
                    let progress_identity = ServerReinjectionOutputIdentity {
                        key: flight.key,
                        incarnation: flight.output_incarnation,
                    };
                    if !data_ack_progress_outputs.contains(&progress_identity) {
                        data_ack_progress_outputs.push(progress_identity);
                    }
                    entry.original_data_acked_bytes = entry
                        .original_data_acked_bytes
                        .saturating_add(flight.bytes as u64);
                    if let Some((_, sample)) =
                        path_samples.iter_mut().find(|(id, _)| *id == identity)
                    {
                        sample.0 = sample.0.saturating_add(flight.bytes as u64);
                        sample.1 = sample.1.saturating_add(flight.bytes as u64);
                        sample.2 = sample.2.min(flight.sent_at);
                        sample.3 = sample.3.max(flight.sent_at);
                    } else {
                        path_samples.push((
                            identity,
                            (
                                flight.bytes as u64,
                                flight.bytes as u64,
                                flight.sent_at,
                                flight.sent_at,
                            ),
                        ));
                    }
                }
                changed = true;
            }
        }
        apply_response_ack_clock_release_samples(&mut outputs, path_samples, now);
        let mut delivery_sample_outputs = SmallVec::<[ServerReinjectionOutputIdentity; 4]>::new();
        for hole in ordering_update.newly_contiguous {
            if !hole.path_proving {
                continue;
            }
            let identity = ServerReinjectionOutputIdentity {
                key: hole.key,
                incarnation: hole.output_incarnation,
            };
            if let Some(entry) = outputs
                .entries
                .iter_mut()
                .find(|entry| entry.key == hole.key && entry.incarnation == hole.output_incarnation)
                && hole.end <= ordering_update.contiguous_frontier
                && entry
                    .qualification
                    .observe_unique_original_progress(hole.sent_at)
                && !delivery_sample_outputs.contains(&identity)
            {
                delivery_sample_outputs.push(identity);
                if entry.delivery_samples == 0 {
                    evidence_changed = true;
                }
                entry.delivery_samples = entry.delivery_samples.saturating_add(1);
                changed = true;
            }
        }
        // Scheduling captures this before reading lower flights and path
        // snapshots. Publish it only after both ledgers describe the ACK.
        self.response_model_generation
            .fetch_add(1, Ordering::AcqRel);
        if evidence_changed {
            self.evidence_generation.fetch_add(1, Ordering::AcqRel);
        }
        drop(outputs);
        if trial_failed {
            self.requalify_failed_trials_for_lane(self.lane(), now);
        }
        if changed || ordering_update.changed {
            self.notify_update();
        }
        ResponseDataAckRelease {
            path_progress_outputs: data_ack_progress_outputs,
        }
    }

    fn requalify_failed_trials_for_lane(&self, lane: TrafficClass, now: Instant) {
        if !lane.is_bulk() {
            return;
        }
        let mut outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let queue = outputs.data_level_queue_bytes;
        // Require a live, proven, regular, inexpensive peer in this same
        // transaction so sole-survivor and emergency fallback stay intact.
        let has_qualified_regular_peer = outputs.entries.iter().any(|entry| {
            entry.product_qualification.qualified()
                && !entry.local_policy.backup
                && !entry.local_policy.expensive
                && entry.peer_usage != Some(crate::protocol::PathUsage::Backup)
                && !entry.qualification.stale_for_original_data()
                && server_output_payload_schedulable(entry, queue, lane, self.mux_limits)
        });
        if !has_qualified_regular_peer {
            return;
        }
        let mut staled = SmallVec::<[(CarrierPathKey, u64); 4]>::new();
        for entry in &mut outputs.entries {
            if entry
                .product_qualification
                .trial_failed_without_verification()
                && !entry.qualification.stale_for_original_data()
                && server_output_payload_schedulable(entry, queue, lane, self.mux_limits)
            {
                entry.consecutive_failed_trials = entry.consecutive_failed_trials.saturating_add(1);
                let snapshot =
                    server_bulk_output_snapshot_at(entry, queue, lane, self.mux_limits, now);
                let base_interval =
                    reliable_path_stale_interval(Some(entry.key.underlay), Some(snapshot));
                let backoff = failed_trial_requalification_backoff(
                    base_interval,
                    entry.consecutive_failed_trials,
                );
                let retry_at = now.checked_add(backoff).unwrap_or(now);
                entry.qualification = StreamPathQualification::Stale { retry_at };
                entry.product_rate_epoch = None;
                entry.tcp_product_rate_evidence = None;
                entry.delivery_samples = 0;
                entry.original_data_acked_bytes = 0;
                entry.product_qualification.revoke();
                staled.push((entry.key, entry.incarnation));
            }
        }
        if !staled.is_empty() {
            drop(outputs);
            for (key, incarnation) in staled {
                self.invalidate_path_flight_evidence(key, incarnation);
            }
            self.response_model_generation
                .fetch_add(1, Ordering::AcqRel);
            self.evidence_generation.fetch_add(1, Ordering::AcqRel);
            self.notify_update();
        }
    }

    pub(super) fn record_validated_original_flight_with_outputs(
        &self,
        outputs: &mut ResponseStreamOutputs,
        target_index: usize,
        frame: &Frame,
    ) -> Result<(), RuntimeError> {
        let Some((offset, end, bytes)) = reliable_stream_frame_extent(frame) else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        let max_quantum_bytes = u64::try_from(reliable_relay_buffer_len(self.mux_limits))
            .map_err(|_| RuntimeError::SenderServiceBlocked)?;
        let (
            key,
            output_incarnation,
            configured_slot,
            evidence_eligible,
            qualification_receipt,
            owner_custody,
        ) = {
            let entry = outputs
                .entries
                .get_mut(target_index)
                .expect("validated response output index");
            // The writer claims this frame for its imminent transaction after
            // accounting every payload byte ahead of it, so the FIFO end is
            // exact: a TCP carrier publishes its written prefix first, and a
            // QUIC stream writer stages its transaction's earlier frames.
            let owner_custody = entry
                .commands
                .carrier_fifo_position(entry.path_instance_id)
                .map(|position| OrderedCarrierCustodyMark {
                    instance: entry.path_instance_id,
                    fifo_end: position.saturating_add(bytes as u64),
                });
            let evidence_eligible = !entry.qualification.stale_for_original_data();
            let qualification_receipt = if evidence_eligible {
                entry
                    .product_qualification
                    .tag_admitted_original(
                        reliable_path_startup_sample_limit_bytes(self.mux_limits),
                        max_quantum_bytes,
                        OffsetRange { start: offset, end },
                    )
                    .map_err(|_| RuntimeError::SenderServiceBlocked)?
            } else {
                None
            };
            // No recoverable operation follows qualification mutation.
            if entry.original_data_in_flight_bytes == 0 {
                entry.load_registration.activate();
            }
            entry.original_data_in_flight_bytes = entry
                .original_data_in_flight_bytes
                .saturating_add(bytes as u64);
            entry.bytes_in_flight = entry.bytes_in_flight.saturating_add(bytes as u64);
            (
                entry.key,
                entry.incarnation,
                entry.configured_slot,
                evidence_eligible,
                qualification_receipt,
                owner_custody,
            )
        };
        outputs.original_data_in_flight_bytes = outputs
            .original_data_in_flight_bytes
            .saturating_add(bytes as u64);
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .publish(
                offset,
                CarrierPathFlight {
                    key,
                    output_incarnation,
                    configured_slot: Some(configured_slot),
                    end,
                    bytes,
                    sent_at: Instant::now(),
                    kind: CarrierWorkKind::OriginalData,
                    owner_fallback_deadline: None,
                    assignment_range: OffsetRange { start: offset, end },
                    original_recovery_timing: None,
                    evidence_eligible,
                    qualification_receipt,
                    reinjection_suppression_deadline: None,
                    owner_custody,
                },
            );
        // Keep path counters and the exact range ledger in one published model
        // generation so a concurrent measurement plan cannot mix the views.
        self.response_model_generation
            .fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    pub(in crate::runtime) fn try_enqueue_reinjected_frame_for_target(
        &self,
        target: &ResponseDispatchTarget,
        frame: &Frame,
        lane: TrafficClass,
        queued_reinjection_bytes: usize,
        reinjection_debt_bytes: usize,
        bound_expires_at: Option<Instant>,
    ) -> Result<Instant, RuntimeError> {
        self.try_enqueue_reinjected_frame_for_target_with_after_reserve(
            target,
            frame,
            lane,
            queued_reinjection_bytes,
            reinjection_debt_bytes,
            bound_expires_at,
            || {},
        )
    }

    // Reinjection debt and expiry belong to the same atomic reservation handoff.
    #[allow(clippy::too_many_arguments)]
    fn try_enqueue_reinjected_frame_for_target_with_after_reserve(
        &self,
        target: &ResponseDispatchTarget,
        frame: &Frame,
        lane: TrafficClass,
        queued_reinjection_bytes: usize,
        reinjection_debt_bytes: usize,
        bound_expires_at: Option<Instant>,
        after_reserve: impl FnOnce(),
    ) -> Result<Instant, RuntimeError> {
        if !self.response_stream_open.load(Ordering::Acquire) {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let target_matches = |entry: &super::attachment::ResponseStreamOutputEntry| {
            entry.key == target.key
                && entry.path_instance_id == target.path_instance_id
                && entry.incarnation == target.incarnation
        };
        let commands = {
            let outputs = self
                .outputs
                .lock()
                .expect("server reliable stream binding lock");
            if !self.response_stream_open.load(Ordering::Acquire) {
                return Err(RuntimeError::SenderServiceBlocked);
            }
            outputs
                .entries
                .iter()
                .find(|entry| target_matches(entry))
                .map(|entry| entry.commands.clone())
                .ok_or(RuntimeError::SenderServiceBlocked)?
        };
        let command = commands.try_reserve_reinjection_frame(frame.clone(), lane)?;
        after_reserve();
        let native_authority = commands.native_rate_authority().cloned();
        let expected_native_stamp = target.native_authority_stamp;
        let commit = |current_native_shape: Option<NativeCarrierSchedulingShapeSnapshot>| {
            self.commit_reinjected_frame_with_shape(
                target,
                frame,
                lane,
                queued_reinjection_bytes,
                reinjection_debt_bytes,
                bound_expires_at,
                &commands,
                current_native_shape,
                None,
                &ResponseCopyAuthority::Due,
                || command.commit(),
            )
        };
        match (native_authority, expected_native_stamp) {
            (Some(authority), Some(stamp)) => authority
                .commit_with_current_scheduling_shape(stamp, |shape| commit(Some(shape)))
                .map_err(|_| RuntimeError::SenderServiceBlocked)?,
            (None, None) if target.key.underlay == UnderlayProtocol::Tcp => commit(None),
            _ => Err(RuntimeError::SenderServiceBlocked),
        }
    }

    /// Applies a prepared recovery through the ordinary repair queue. The
    /// caller holds Native -> Product and supplies that exact Native shape.
    /// No source bytes or provisional recovery intent are consumed here.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn try_enqueue_prepared_recovery_with_shape(
        &self,
        target: &ResponseDispatchTarget,
        frame: &Frame,
        lane: TrafficClass,
        queued_reinjection_bytes: usize,
        reinjection_debt_bytes: usize,
        current_native_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
        ready: &ReliableWriterReadyGuard,
        authority: &ResponseCopyAuthority,
    ) -> Result<Instant, RuntimeError> {
        if ready.receipt().instance() != target.path_instance_id || !ready.receipt().is_current() {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let commands = {
            let outputs = self
                .outputs
                .lock()
                .expect("server reliable stream binding lock");
            if !self.response_stream_open.load(Ordering::Acquire) {
                return Err(RuntimeError::SenderServiceBlocked);
            }
            outputs
                .entries
                .iter()
                .find(|entry| {
                    entry.key == target.key
                        && entry.path_instance_id == target.path_instance_id
                        && entry.incarnation == target.incarnation
                })
                .map(|entry| entry.commands.clone())
                .ok_or(RuntimeError::SenderServiceBlocked)?
        };
        let command = commands.try_reserve_reinjection_frame(frame.clone(), lane)?;
        self.commit_reinjected_frame_with_shape(
            target,
            frame,
            lane,
            queued_reinjection_bytes,
            reinjection_debt_bytes,
            None,
            &commands,
            current_native_shape,
            Some(ready),
            authority,
            || command.commit(),
        )
    }

    // Shared accepted-copy mutation for actor dispatch and prepared acquisition.
    // Its caller either owns the Native fence or is inside the supplied fence.
    #[allow(clippy::too_many_arguments)]
    fn commit_reinjected_frame_with_shape(
        &self,
        target: &ResponseDispatchTarget,
        frame: &Frame,
        lane: TrafficClass,
        queued_reinjection_bytes: usize,
        reinjection_debt_bytes: usize,
        bound_expires_at: Option<Instant>,
        commands: &ReliablePathCommandSender,
        current_native_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
        ready: Option<&ReliableWriterReadyGuard>,
        authority: &ResponseCopyAuthority,
        commit_queue: impl FnOnce(),
    ) -> Result<Instant, RuntimeError> {
        // Lane publication also takes lane -> outputs. Keep the authorized
        // traffic class current through the early-copy transaction.
        let current_lane = authority.early_lane().map(|expected| {
            (
                expected,
                self.lane.lock().expect("server reliable stream lane lock"),
            )
        });
        if current_lane
            .as_ref()
            .is_some_and(|(expected, current)| lane != *expected || **current != *expected)
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let mut outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        if !self.response_stream_open.load(Ordering::Acquire) {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let Some(target_index) = outputs.entries.iter().position(|entry| {
            entry.key == target.key
                && entry.path_instance_id == target.path_instance_id
                && entry.incarnation == target.incarnation
                && entry.commands.same_channel(commands)
        }) else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        let entry = &outputs.entries[target_index];
        let snapshot = match (target.native_authority_stamp, current_native_shape) {
            (Some(stamp), Some(shape)) if shape.stamp() == stamp => {
                server_native_bulk_output_snapshot_at(
                    entry,
                    outputs.data_level_queue_bytes,
                    lane,
                    self.mux_limits,
                    Some(shape),
                )
            }
            (None, None) if target.key.underlay == UnderlayProtocol::Tcp => outputs
                .snapshot_for_instance(target.key, target.incarnation, lane, self.mux_limits)
                .ok_or(RuntimeError::SenderServiceBlocked)?,
            _ => return Err(RuntimeError::SenderServiceBlocked),
        };
        let configured_slot = outputs.entries[target_index].configured_slot;
        let current_slot_outputs = outputs
            .entries
            .iter()
            .filter(|entry| {
                entry.key.underlay == target.key.underlay
                    && entry.configured_slot == configured_slot
            })
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        let accepted_reinjection_bytes = self.retained_reinjected_data_bytes_for_slot(
            target.key.underlay,
            configured_slot,
            &current_slot_outputs,
        );
        let payload_bytes = reliable_stream_frame_accounted_bytes(frame);
        let exact_service = reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(
                Some(snapshot),
                queued_reinjection_bytes,
                accepted_reinjection_bytes,
            ),
            payload_bytes.min(reinjection_debt_bytes),
            self.mux_limits,
        );
        if exact_service < payload_bytes {
            // Dropping the uncommitted reservation returns carrier capacity.
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let suppression_interval =
            reliable_data_retransmission_interval(Some(target.key.underlay), Some(snapshot));
        let accepted_at = Instant::now();
        if bound_expires_at.is_some_and(|deadline| accepted_at >= deadline) {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let trial_failed = self.record_product_flight_with_outputs(
            &mut outputs,
            target.key,
            target.incarnation,
            commands,
            frame,
            CarrierWorkKind::ReinjectedData,
            Some((accepted_at, suppression_interval)),
            true,
            authority,
            ready,
        )?;
        commit_queue();
        drop(outputs);
        drop(current_lane);
        if trial_failed {
            self.requalify_failed_trials_for_lane(lane, accepted_at);
        }
        Ok(accepted_at
            .checked_add(suppression_interval)
            .unwrap_or(accepted_at))
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_original_flight(&self, key: CarrierPathKey, frame: &Frame) {
        let (incarnation, commands) = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock")
            .entries
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| (entry.incarnation, entry.commands.clone()))
            .expect("test owner output must be attached");
        self.record_product_flight(
            key,
            incarnation,
            &commands,
            frame,
            CarrierWorkKind::OriginalData,
        )
        .expect("test OriginalData flight must satisfy qualification bounds")
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_reinjected_flight(&self, key: CarrierPathKey, frame: &Frame) {
        let (incarnation, commands) = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock")
            .entries
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| (entry.incarnation, entry.commands.clone()))
            .expect("test reinjection output must be attached");
        self.record_product_flight(
            key,
            incarnation,
            &commands,
            frame,
            CarrierWorkKind::ReinjectedData,
        )
        .expect("test reinjection flight must be recordable")
    }

    #[cfg(test)]
    pub(in crate::runtime) fn age_reinjected_flights_for_test(&self, age: Duration) {
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .age_reinjected_flights_for_test(age);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn age_original_flights_for_test(&self, age: Duration) {
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .age_original_flights_for_test(age);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_original_custody_for_test(
        &self,
        mark: OrderedCarrierCustodyMark,
    ) {
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .mark_original_custody_for_test(mark);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn output_path_instance_for_test(
        &self,
        key: CarrierPathKey,
    ) -> Option<crate::model::path::CarrierPathInstanceId> {
        self.outputs
            .lock()
            .expect("server reliable stream binding lock")
            .entries
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| entry.path_instance_id)
    }

    #[cfg(test)]
    fn record_product_flight(
        &self,
        key: CarrierPathKey,
        output_incarnation: u64,
        planned_commands: &ReliablePathCommandSender,
        frame: &Frame,
        kind: CarrierWorkKind,
    ) -> Result<(), RuntimeError> {
        let lane = self.lane();
        let mut outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let reinjection_suppression = (kind == CarrierWorkKind::ReinjectedData).then(|| {
            let accepted_at = Instant::now();
            let snapshot =
                outputs.snapshot_for_instance(key, output_incarnation, lane, self.mux_limits);
            (
                accepted_at,
                reliable_data_retransmission_interval(Some(key.underlay), snapshot),
            )
        });
        let trial_failed = self.record_product_flight_with_outputs(
            &mut outputs,
            key,
            output_incarnation,
            planned_commands,
            frame,
            kind,
            reinjection_suppression,
            false,
            &ResponseCopyAuthority::Due,
            None,
        )?;
        drop(outputs);
        if trial_failed {
            self.requalify_failed_trials_for_lane(lane, Instant::now());
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_product_flight_with_outputs(
        &self,
        outputs: &mut ResponseStreamOutputs,
        key: CarrierPathKey,
        output_incarnation: u64,
        planned_commands: &ReliablePathCommandSender,
        frame: &Frame,
        kind: CarrierWorkKind,
        reinjection_suppression: Option<(Instant, Duration)>,
        enforce_stable_slot_vacancy: bool,
        authority: &ResponseCopyAuthority,
        ready: Option<&ReliableWriterReadyGuard>,
    ) -> Result<bool, RuntimeError> {
        let Some((offset, end, bytes)) = reliable_stream_frame_extent(frame) else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        let max_quantum_bytes = u64::try_from(reliable_relay_buffer_len(self.mux_limits))
            .map_err(|_| RuntimeError::SenderServiceBlocked)?;
        let range = OffsetRange { start: offset, end };
        let Some(target_index) = outputs
            .entries
            .iter()
            .position(|entry| entry.key == key && entry.commands.same_channel(planned_commands))
        else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        let configured_slot = outputs.entries[target_index].configured_slot;
        let current_slot_outputs = outputs
            .entries
            .iter()
            .filter(|entry| {
                entry.key.underlay == key.underlay && entry.configured_slot == configured_slot
            })
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        let mut flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        if !matches!(authority, ResponseCopyAuthority::Due) {
            let frontier = reliable_live_owner_uniform_frontier(
                range,
                flights.range(..end).flat_map(|(start, entries)| {
                    entries.iter().filter_map(|flight| {
                        let identity = ServerReinjectionOutputIdentity {
                            key: flight.key,
                            incarnation: flight.output_incarnation,
                        };
                        (flight.end > offset
                            && outputs.entries.iter().any(|entry| {
                                entry.key == identity.key
                                    && entry.incarnation == identity.incarnation
                            }))
                        .then_some(ReliableFlightSpan {
                            range: OffsetRange {
                                start: *start,
                                end: flight.end,
                            },
                            identity,
                            kind: flight.kind,
                            sent_at: flight.sent_at,
                        })
                    })
                }),
            );
            // Check and install the accepted copy under this SAME flight lock.
            // A concurrently accepted ordinary repair also spends early authority.
            if kind != CarrierWorkKind::ReinjectedData
                || (authority.early_lane().is_some()
                    && uncopied_completion_prefix(&flights, range) != Some(range))
                || frontier.as_ref().is_none_or(|frontier| {
                    frontier.range != range
                        || frontier.owners.len() != 1
                        || frontier.avoid.contains(&ServerReinjectionOutputIdentity {
                            key,
                            incarnation: output_incarnation,
                        })
                })
            {
                return Err(RuntimeError::SenderServiceBlocked);
            }
            let frontier = frontier.expect("validated exact live frontier");
            if let ResponseCopyAuthority::ReportedHead {
                owner,
                assignment_at,
                expires_at,
                ..
            } = authority
                && (Instant::now() >= *expires_at
                    || frontier.owner_assignments.as_slice() != [(*owner, *assignment_at)]
                    || !outputs.entries[target_index]
                        .product_qualification
                        .qualified()
                    || outputs.entries[target_index]
                        .qualification
                        .stale_for_original_data()
                    || !outputs.entries.iter().any(|entry| {
                        entry.key == owner.key
                            && entry.incarnation == owner.incarnation
                            && entry.commands.product_admission_active()
                            && !entry.qualification.stale_for_original_data()
                            && !entry.product_qualification.qualified()
                    }))
            {
                return Err(RuntimeError::SenderServiceBlocked);
            }
            if let Some(proof) = authority.credit_frontier() {
                let now = Instant::now();
                if proof.range != range
                    || frontier.owners != [proof.owner]
                    || frontier.owner_assignments != proof.owner_assignments
                    || proof.fallback_at > now
                    || flights.range(..end).any(|(start, entries)| {
                        entries.iter().any(|flight| {
                            *start < end
                                && flight.end > offset
                                && flight.kind.is_original_transmission()
                                && outputs.entries.iter().any(|entry| {
                                    entry.key == flight.key
                                        && entry.incarnation == flight.output_incarnation
                                })
                                && (flight.key != proof.owner.key
                                    || flight.output_incarnation != proof.owner.incarnation
                                    || flight.owner_fallback_deadline.is_none_or(|at| at > now))
                        })
                    })
                {
                    return Err(RuntimeError::SenderServiceBlocked);
                }
            }
        }
        if enforce_stable_slot_vacancy
            && kind == CarrierWorkKind::ReinjectedData
            && product_flights_have_current_slot_overlap(
                &flights,
                offset,
                end,
                key.underlay,
                configured_slot,
                &current_slot_outputs,
            )
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        // All exact raw-copy and slot refusals precede Ready consumption.
        // Prepared admission records only copies, whose mutation below cannot
        // fail; Original qualification callers do not carry a Ready receipt.
        if let Some(ready) = ready
            && (kind != CarrierWorkKind::ReinjectedData || !ready.try_consume())
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let mut qualification_receipt = None;
        let (recorded_incarnation, evidence_eligible) = {
            let entry = &mut outputs.entries[target_index];
            let incarnation_matches = entry.incarnation == output_incarnation;
            if kind.is_original_transmission() {
                if incarnation_matches && !entry.qualification.stale_for_original_data() {
                    qualification_receipt = entry
                        .product_qualification
                        .tag_admitted_original(
                            reliable_path_startup_sample_limit_bytes(self.mux_limits),
                            max_quantum_bytes,
                            range,
                        )
                        .map_err(|_| RuntimeError::SenderServiceBlocked)?;
                }
                // Qualification mutation is the last recoverable operation.
                if entry.original_data_in_flight_bytes == 0 {
                    entry.load_registration.activate();
                }
                entry.original_data_in_flight_bytes = entry
                    .original_data_in_flight_bytes
                    .saturating_add(bytes as u64);
            }
            entry.bytes_in_flight = entry.bytes_in_flight.saturating_add(bytes as u64);
            (
                entry.incarnation,
                incarnation_matches
                    && (!kind.is_original_transmission()
                        || !entry.qualification.stale_for_original_data()),
            )
        };
        if kind.is_original_transmission() {
            outputs.original_data_in_flight_bytes = outputs
                .original_data_in_flight_bytes
                .saturating_add(bytes as u64);
        }
        let reinjection_suppression_deadline = reinjection_suppression
            .and_then(|(accepted_at, interval)| accepted_at.checked_add(interval))
            .or(reinjection_suppression.map(|(accepted_at, _)| accepted_at));
        let mut trial_failed = false;
        if kind == CarrierWorkKind::ReinjectedData {
            // An accepted duplicate destroys uniqueness only for the exact
            // OriginalData receipts whose current flights overlap this range.
            // Bare-range broadcast would let one attachment erase another's
            // same-DSN generation.
            let receipts = flights
                .range(..end)
                .flat_map(|(start, path_flights)| {
                    path_flights.iter().filter_map(move |flight| {
                        (flight.kind.is_original_transmission()
                            && *start < end
                            && flight.end > offset)
                            .then_some((
                                flight.key,
                                flight.output_incarnation,
                                flight.qualification_receipt?,
                            ))
                    })
                })
                .collect::<SmallVec<[_; 4]>>();
            for (owner_key, owner_incarnation, receipt) in receipts {
                let ResponseStreamOutputs {
                    entries, detaching, ..
                } = &mut *outputs;
                if let Some(owner) = entries
                    .iter_mut()
                    .chain(detaching.iter_mut())
                    .find(|entry| entry.key == owner_key && entry.incarnation == owner_incarnation)
                {
                    owner
                        .product_qualification
                        .release_competing_copy(receipt, range);
                    if owner
                        .product_qualification
                        .trial_failed_without_verification()
                    {
                        trial_failed = true;
                    }
                }
            }
        }
        flights.publish(
            offset,
            CarrierPathFlight {
                key,
                output_incarnation: recorded_incarnation,
                configured_slot: Some(configured_slot),
                end,
                bytes,
                sent_at: reinjection_suppression
                    .map(|(accepted_at, _)| accepted_at)
                    .unwrap_or_else(Instant::now),
                kind,
                owner_fallback_deadline: None,
                assignment_range: range,
                original_recovery_timing: None,
                evidence_eligible,
                qualification_receipt,
                reinjection_suppression_deadline,
                owner_custody: None,
            },
        );
        // The generation becomes visible only after the matching exact range.
        self.response_model_generation
            .fetch_add(1, Ordering::AcqRel);
        Ok(trial_failed)
    }

    /// The caller holds the outputs guard across final retirement and this
    /// compaction, so no successor admission sees a half-updated ledger.
    pub(super) fn retire_path_flight_evidence(
        &self,
        key: CarrierPathKey,
        output_incarnation: u64,
        outputs: &ResponseStreamOutputs,
    ) {
        let protected = outputs
            .entries
            .iter()
            .chain(&outputs.detaching)
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        self.invalidate_path_flight_evidence_inner(key, output_incarnation, Some(&protected));
    }

    pub(super) fn invalidate_path_flight_evidence(
        &self,
        key: CarrierPathKey,
        output_incarnation: u64,
    ) {
        // Stale qualification revokes evidence, not physical-attempt ownership.
        self.invalidate_path_flight_evidence_inner(key, output_incarnation, None);
    }

    fn invalidate_path_flight_evidence_inner(
        &self,
        key: CarrierPathKey,
        output_incarnation: u64,
        protected: Option<&[(CarrierPathKey, u64)]>,
    ) {
        let mut flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        if let Some(protected) = protected {
            flights.retire_and_compact_copies(key, output_incarnation, protected);
        } else {
            flights.invalidate_evidence(key, output_incarnation);
        }
        drop(flights);
        let mut ordering = self
            .ack_ordering
            .lock()
            .expect("server response ACK ordering lock");
        for holes in ordering.acked_holes.values_mut() {
            for hole in holes
                .iter_mut()
                .filter(|hole| hole.key == key && hole.output_incarnation == output_incarnation)
            {
                // Keep ordering coverage while revoking this owner's Product
                // evidence authority.
                hole.path_proving = false;
            }
        }
    }

    pub(in crate::runtime) fn flight_outputs_overlapping_frame(
        &self,
        frame: &Frame,
    ) -> Vec<(CarrierPathKey, u64)> {
        // Current/detaching attempts remain exact. Finally retired copies may
        // use max-end coverage witnesses; these identities carry no current
        // publication authority. The stable-slot query below filters membership.
        self.all_flight_outputs_overlapping_frame(frame)
    }

    /// Every currently selectable output whose stable configured slot already
    /// owns an overlapping current Product publication. This is an
    /// advisory Decide exclusion; Apply repeats the vacancy check while
    /// holding the flight ledger lock.
    pub(in crate::runtime) fn reinjection_avoid_outputs_for_frame(
        &self,
        frame: &Frame,
    ) -> Vec<(CarrierPathKey, u64)> {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let current_outputs = outputs
            .entries
            .iter()
            .map(|entry| (entry.key, entry.incarnation))
            .collect::<SmallVec<[_; 4]>>();
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let mut occupied_slots = Vec::<(UnderlayProtocol, ConfiguredMemberSlot)>::new();
        for (_, path_flights) in flights.range(..end) {
            for flight in path_flights {
                let Some(configured_slot) = flight.configured_slot else {
                    continue;
                };
                let domain = (flight.key.underlay, configured_slot);
                if flight.end > start
                    && current_outputs.contains(&(flight.key, flight.output_incarnation))
                    && !occupied_slots.contains(&domain)
                {
                    occupied_slots.push(domain);
                }
            }
        }
        outputs
            .entries
            .iter()
            .filter(|entry| occupied_slots.contains(&(entry.key.underlay, entry.configured_slot)))
            .map(|entry| (entry.key, entry.incarnation))
            .collect()
    }

    /// Exact current local publication-owner shape at the lowest recovery
    /// frontier. Output incarnation remains part of Apply identity.
    pub(in crate::runtime) fn live_owner_uniform_frontier(
        &self,
        range: OffsetRange,
    ) -> Option<ReliableLiveOwnerFrontier<ServerReinjectionOutputIdentity>> {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let current_outputs = outputs
            .entries
            .iter()
            .map(|entry| ServerReinjectionOutputIdentity {
                key: entry.key,
                incarnation: entry.incarnation,
            })
            .collect::<SmallVec<[_; 16]>>();
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let frontier = reliable_live_owner_uniform_frontier(
            range,
            flights.range(..range.end).flat_map(|(start, flights)| {
                flights.iter().filter_map(|flight| {
                    let identity = ServerReinjectionOutputIdentity {
                        key: flight.key,
                        incarnation: flight.output_incarnation,
                    };
                    (flight.end > range.start && current_outputs.contains(&identity)).then_some(
                        ReliableFlightSpan {
                            range: OffsetRange {
                                start: *start,
                                end: flight.end,
                            },
                            identity,
                            kind: flight.kind,
                            sent_at: flight.sent_at,
                        },
                    )
                })
            }),
        );
        drop(flights);
        drop(outputs);
        frontier
    }

    /// Current custody of the exact ordered carrier instance that still backs
    /// this live output.
    pub(in crate::runtime) fn output_carrier_custody(
        &self,
        identity: ServerReinjectionOutputIdentity,
        mark: OrderedCarrierCustodyMark,
    ) -> Option<crate::runtime::path::custody::CarrierCustody> {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let entry = outputs.entries.iter().find(|entry| {
            entry.key == identity.key
                && entry.incarnation == identity.incarnation
                && entry.path_instance_id == mark.instance
        })?;
        entry.commands.carrier_custody(mark.instance)
    }

    /// Until when the ordered owner's custody holds `range` back from
    /// optional repair (RFC 15.2.4): Delivered bytes until one more recovery
    /// interval after the owner's fallback, a Progressing FIFO in the bulk
    /// regime until custody lapses. `None` leaves the time-threshold epochs.
    /// Every Original overlapping `range` must carry a mark on one instance.
    pub(in crate::runtime) fn custody_hold_until(
        &self,
        range: OffsetRange,
        lane: TrafficClass,
        waiting_source_bytes: usize,
        now: Instant,
    ) -> Option<Instant> {
        if range.is_empty() {
            return None;
        }
        let (commands, mark, claimed_at, interval) = {
            let outputs = self
                .outputs
                .lock()
                .expect("server reliable stream binding lock");
            let flights = self
                .flights
                .lock()
                .expect("server reliable stream flight lock");
            let mut owner = None::<(CarrierPathKey, u64)>;
            let mut mark = None::<OrderedCarrierCustodyMark>;
            let mut claimed_at = None::<Instant>;
            for (_, entries) in flights.range(..range.end) {
                for flight in entries.iter().filter(|flight| {
                    flight.kind.is_original_transmission() && flight.end > range.start
                }) {
                    let flight_mark = flight.owner_custody?;
                    let flight_owner = (flight.key, flight.output_incarnation);
                    if owner.is_some_and(|owner| owner != flight_owner)
                        || mark.is_some_and(|mark| mark.instance != flight_mark.instance)
                    {
                        return None;
                    }
                    owner = Some(flight_owner);
                    mark = Some(OrderedCarrierCustodyMark {
                        instance: flight_mark.instance,
                        fifo_end: mark.map_or(flight_mark.fifo_end, |mark| {
                            mark.fifo_end.max(flight_mark.fifo_end)
                        }),
                    });
                    claimed_at = claimed_at.max(Some(flight.sent_at));
                }
            }
            let ((key, incarnation), mark) = owner.zip(mark)?;
            if !ordered_custody_owns_repair(key.underlay) {
                return None;
            }
            let entry = outputs.entries.iter().find(|entry| {
                entry.key == key
                    && entry.incarnation == incarnation
                    && entry.path_instance_id == mark.instance
            })?;
            let snapshot = outputs.snapshot_for_instance(key, incarnation, lane, self.mux_limits);
            (
                entry.commands.clone(),
                mark,
                claimed_at?,
                reliable_data_retransmission_interval(Some(key.underlay), snapshot),
            )
        };
        let custody = commands.carrier_custody(mark.instance)?.project(
            claimed_at,
            mark.fifo_end,
            interval,
            now,
        )?;
        ordered_custody_hold_until(
            custody,
            claimed_at,
            interval,
            ordered_custody_bulk_regime(lane, waiting_source_bytes),
            now,
        )
    }

    /// Current custody of the ordered carrier FIFO behind this live output.
    pub(in crate::runtime) fn output_fifo_custody(
        &self,
        identity: ServerReinjectionOutputIdentity,
    ) -> Option<crate::runtime::path::custody::CarrierCustody> {
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let entry = outputs
            .entries
            .iter()
            .find(|entry| entry.key == identity.key && entry.incarnation == identity.incarnation)?;
        entry.commands.carrier_custody(entry.path_instance_id)
    }

    /// First uncopied prefix only; raw accepted debt survives expiry and detach.
    pub(in crate::runtime) fn uncopied_completion_prefix(
        &self,
        range: OffsetRange,
    ) -> Option<OffsetRange> {
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        uncopied_completion_prefix(&flights, range)
    }

    /// One accepted-service observation. Expiry restores reconsideration but
    /// does not remove any flight or free a configured copy slot.
    #[cfg(test)]
    pub(in crate::runtime) fn prepared_recovery_coverage(
        &self,
        observed_at: Instant,
    ) -> (Vec<OffsetRange>, Option<Instant>) {
        let observation = self.observe_prepared_copy_work(observed_at, false);
        (observation.covered, observation.next_deadline)
    }

    /// Observe suppression coverage and deadlines while omitting slot-debt
    /// classification when the caller has proved there can be no recovery
    /// target. A later debt read still uses the established reference query.
    pub(in crate::runtime) fn observe_prepared_copy_work(
        &self,
        observed_at: Instant,
        collect_debt: bool,
    ) -> ResponsePreparedCopyObservation<'_> {
        {
            let flights = self
                .flights
                .lock()
                .expect("server reliable stream flight lock");
            if flights.reinjected_count() == 0 {
                return ResponsePreparedCopyObservation {
                    binding: self,
                    model_generation: self.response_model_generation.load(Ordering::Acquire),
                    covered: Vec::new(),
                    next_deadline: None,
                    recovery_revision: flights.recovery_revision.receipt(),
                    debt: None,
                    zero_debt: true,
                };
            }
        }
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        if flights.reinjected_count() == 0 {
            return ResponsePreparedCopyObservation {
                binding: self,
                model_generation: self.response_model_generation.load(Ordering::Acquire),
                covered: Vec::new(),
                next_deadline: None,
                recovery_revision: flights.recovery_revision.receipt(),
                debt: None,
                zero_debt: true,
            };
        }
        let mut debt = collect_debt
            .then(|| PreparedCopyDebtView::from_outputs(&outputs))
            .flatten();
        let mut covered = Vec::new();
        let mut next_deadline = None::<Instant>;
        if flights.reinjected_count() > 0 {
            for &start in flights.reinjected_starts() {
                let Some(entries) = flights.get(&start) else {
                    continue;
                };
                for flight in entries {
                    if flight.kind != CarrierWorkKind::ReinjectedData {
                        continue;
                    }
                    let Some((member_index, entry)) =
                        outputs.entries.iter().enumerate().find(|(_, entry)| {
                            entry.key == flight.key
                                && entry.incarnation == flight.output_incarnation
                        })
                    else {
                        continue;
                    };
                    // Do this BEFORE the deadline check. Accepted debt outlives
                    // suppression and does not transfer to a successor incarnation.
                    if let Some(view) = &mut debt
                        && flight.configured_slot == Some(entry.configured_slot)
                    {
                        let domain = view.members[member_index].1;
                        view.domains[domain].add_ordered(start, flight.end);
                    }
                    let Some(deadline) = flight
                        .reinjection_suppression_deadline
                        .filter(|deadline| *deadline > observed_at)
                    else {
                        continue;
                    };
                    covered.push(OffsetRange {
                        start,
                        end: flight.end,
                    });
                    next_deadline =
                        Some(next_deadline.map_or(deadline, |current| current.min(deadline)));
                }
            }
        }
        ResponsePreparedCopyObservation {
            binding: self,
            model_generation: self.response_model_generation.load(Ordering::Acquire),
            covered: normalize_offset_ranges(covered),
            next_deadline,
            recovery_revision: flights.recovery_revision.receipt(),
            debt,
            zero_debt: false,
        }
    }

    /// Read membership and recovery identity in the same order as coverage.
    /// Never hold Native authority across this owner transaction.
    pub(in crate::runtime) fn response_recovery_revision(&self) -> Option<std::num::NonZeroU64> {
        let _outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        self.response_stream_open
            .load(Ordering::Acquire)
            .then(|| flights.recovery_revision.receipt())
            .flatten()
    }

    /// Call while publishing membership under outputs. A withdrawal changes
    /// active copy coverage even when no flight row is removed.
    pub(super) fn note_recovery_membership_change(&self, _outputs: &ResponseStreamOutputs) {
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .recovery_revision
            .advance();
    }

    #[cfg(test)]
    pub(in crate::runtime) fn exhaust_recovery_revision_on_next_change(&self) {
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .recovery_revision
            .exhaust_on_next_change();
    }

    #[cfg(test)]
    pub(in crate::runtime) fn recovery_flight_state_for_test(&self) -> Vec<(u64, String)> {
        self.flights
            .lock()
            .expect("server reliable stream flight lock")
            .iter()
            .map(|(&start, entries)| (start, format!("{entries:?}")))
            .collect()
    }

    /// Whole-range, read-only support for a temporal refusal. Canonical may
    /// inspect just a quantum prefix; an assignment's declared extent alone
    /// does not prove that it uniquely covers this complete range.
    pub(in crate::runtime) fn retained_recovery_assignment(
        &self,
        range: OffsetRange,
    ) -> Option<ResponseRecoveryAssignment> {
        if range.is_empty() {
            return None;
        }
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let mut assignment: Option<CarrierPathFlight> = None;
        let mut covered_until = range.start;
        for (&start, entries) in flights.range(..range.end) {
            for flight in entries
                .iter()
                .filter(|flight| flight.kind.is_original_transmission() && flight.end > range.start)
            {
                if start > covered_until
                    || flight.assignment_range.start > range.start
                    || flight.assignment_range.end < range.end
                {
                    return None;
                }
                if let Some(previous) = assignment {
                    if (
                        flight.key,
                        flight.output_incarnation,
                        flight.sent_at,
                        flight.assignment_range,
                    ) != (
                        previous.key,
                        previous.output_incarnation,
                        previous.sent_at,
                        previous.assignment_range,
                    ) {
                        return None;
                    }
                } else {
                    assignment = Some(*flight);
                }
                covered_until = covered_until.max(flight.end.min(range.end));
            }
        }
        if covered_until < range.end {
            return None;
        }
        let assignment = assignment?;
        let timing = assignment.original_recovery_timing?;
        let fallback_at = assignment.owner_fallback_deadline?;
        // Canonical clock writes visit every retained fragment of an assignment.
        // Reuse must skip no initialization/tightening outside the query prefix.
        for flight in flights
            .range(assignment.assignment_range.start..assignment.assignment_range.end)
            .flat_map(|(_, entries)| entries)
            .filter(|flight| {
                flight.kind.is_original_transmission()
                    && flight.key == assignment.key
                    && flight.output_incarnation == assignment.output_incarnation
                    && flight.sent_at == assignment.sent_at
                    && flight.assignment_range == assignment.assignment_range
            })
        {
            if flight.original_recovery_timing != Some(timing)
                || flight.owner_fallback_deadline != Some(fallback_at)
                || flight.owner_custody != assignment.owner_custody
            {
                return None;
            }
        }
        Some(ResponseRecoveryAssignment {
            key: assignment.key,
            incarnation: assignment.output_incarnation,
            sent_at: assignment.sent_at,
            timing,
            fallback_at,
            owner_custody: assignment.owner_custody,
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn observe_prepared_recovery_timing(
        &self,
        range: OffsetRange,
        snapshot: impl FnMut(ServerReinjectionOutputIdentity) -> Option<PathSnapshot>,
    ) -> Option<(ReliableDataAckGapTiming, u64)> {
        self.observe_prepared_recovery_clock(range, snapshot)
            .map(|(timing, boundary, _)| (timing, boundary))
    }

    /// Preserve each assignment's first observed clocks, including all ACK
    /// fragments of that assignment. Only supplied owner snapshots are read.
    /// The custody mark is the latest FIFO end of all assignments when every
    /// one was claimed on the same ordered carrier instance.
    pub(in crate::runtime) fn observe_prepared_recovery_clock(
        &self,
        range: OffsetRange,
        mut snapshot: impl FnMut(ServerReinjectionOutputIdentity) -> Option<PathSnapshot>,
    ) -> Option<(
        ReliableDataAckGapTiming,
        u64,
        Option<OrderedCarrierCustodyMark>,
    )> {
        if range.is_empty() {
            return None;
        }
        let mut flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let mut covered_until = range.start;
        let mut assignments = SmallVec::<[CarrierPathFlight; 8]>::new();
        let mut boundary = range.end;
        for (&start, entries) in flights.range(..range.end) {
            for flight in entries
                .iter()
                .filter(|flight| flight.kind.is_original_transmission() && flight.end > range.start)
            {
                if start > covered_until {
                    return None;
                }
                covered_until = covered_until.max(flight.end.min(range.end));
                if flight.assignment_range.end > range.start {
                    boundary = boundary.min(flight.assignment_range.end);
                }
                if !assignments.iter().any(|other| {
                    other.key == flight.key
                        && other.output_incarnation == flight.output_incarnation
                        && other.sent_at == flight.sent_at
                        && other.assignment_range == flight.assignment_range
                }) {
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
                Some(assignment.key.underlay),
                snapshot(ServerReinjectionOutputIdentity {
                    key: assignment.key,
                    incarnation: assignment.output_incarnation,
                }),
            )?;
            let mut retained = assignment
                .original_recovery_timing
                .map_or(observed, |previous| ReliableDataAckGapTiming {
                    assignment_at: assignment.sent_at,
                    loss_at: previous.loss_at.into_iter().chain(observed.loss_at).min(),
                    fallback_at: previous.fallback_at.min(observed.fallback_at),
                });
            if let Some(previous) = assignment.owner_fallback_deadline {
                retained.fallback_at = retained.fallback_at.min(previous);
            }
            flights.tighten_original_recovery_timing(
                assignment.key,
                assignment.output_incarnation,
                assignment.sent_at,
                assignment.assignment_range,
                retained,
            );
            aggregate = Some(match aggregate {
                Some(previous) => ReliableDataAckGapTiming {
                    assignment_at: previous.assignment_at.max(retained.assignment_at),
                    loss_at: previous
                        .loss_at
                        .zip(retained.loss_at)
                        .map(|(a, b)| a.max(b)),
                    fallback_at: previous.fallback_at.max(retained.fallback_at),
                },
                None => retained,
            });
        }
        aggregate.map(|timing| (timing, boundary, custody))
    }

    /// Observes assignment clocks independently of an appendable scoring range.
    /// Every current OriginalData fragment sees the same owner snapshot, even
    /// if ACK splitting preceded this first observation. Subsequent splits copy
    /// the stored deadline; fresh assignments receive their own current clock.
    pub(in crate::runtime) fn observe_live_owner_retained_frontier(
        &self,
        range: OffsetRange,
        lane: TrafficClass,
        observed_at: Instant,
    ) -> Option<ResponseRetainedOwnerFrontier> {
        if range.is_empty() {
            return None;
        }
        let outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        let mut flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        if flights.is_empty() {
            return None;
        }
        let mut owner_intervals =
            SmallVec::<[(ServerReinjectionOutputIdentity, Option<Duration>); 4]>::new();
        let mut spans = SmallVec::<[ReliableFlightSpan<ServerReinjectionOutputIdentity>; 8]>::new();
        let mut head_deadline = None::<Instant>;
        let mut mature_end = range.end;
        let mut fallback_deadline_updates = SmallVec::<[_; 4]>::new();
        for (&start, path_flights) in flights.iter() {
            for flight in path_flights {
                let identity = ServerReinjectionOutputIdentity {
                    key: flight.key,
                    incarnation: flight.output_incarnation,
                };
                let interval = match owner_intervals.iter().find(|(owner, _)| *owner == identity) {
                    Some((_, interval)) => *interval,
                    None => {
                        let computed = outputs
                            .entries
                            .iter()
                            .find(|entry| {
                                entry.key == identity.key
                                    && entry.incarnation == identity.incarnation
                            })
                            .map(|entry| {
                                let snapshot = (!entry.commands.is_closed()).then(|| {
                                    server_bulk_output_snapshot_at(
                                        entry,
                                        outputs.data_level_queue_bytes,
                                        lane,
                                        self.mux_limits,
                                        observed_at,
                                    )
                                });
                                reliable_data_retransmission_interval(
                                    Some(entry.key.underlay),
                                    snapshot,
                                )
                            });
                        owner_intervals.push((identity, computed));
                        computed
                    }
                };
                let Some(interval) = interval else {
                    continue;
                };
                let overlaps = start < range.end && flight.end > range.start;
                if flight.kind.is_original_transmission() {
                    let observed_deadline = flight.sent_at.checked_add(interval)?;
                    let deadline = flight
                        .owner_fallback_deadline
                        .map_or(observed_deadline, |current| current.min(observed_deadline));
                    if flight.owner_fallback_deadline != Some(deadline) {
                        fallback_deadline_updates.push((
                            start,
                            flight.key,
                            flight.output_incarnation,
                            flight.sent_at,
                            deadline,
                        ));
                    }
                    if overlaps {
                        if start <= range.start {
                            head_deadline = Some(
                                head_deadline.map_or(deadline, |current| current.max(deadline)),
                            );
                        }
                        if deadline > observed_at {
                            mature_end = mature_end.min(start.max(range.start));
                        }
                    }
                }
                if overlaps {
                    // Keep every original/copy identity in the ownership
                    // sweep. Immaturity truncates service, not avoidance.
                    spans.push(ReliableFlightSpan {
                        range: OffsetRange {
                            start,
                            end: flight.end,
                        },
                        identity,
                        kind: flight.kind,
                        sent_at: flight.sent_at,
                    });
                }
            }
        }
        for (start, key, incarnation, sent_at, deadline) in fallback_deadline_updates {
            flights.tighten_owner_fallback_deadline(start, key, incarnation, sent_at, deadline);
        }
        drop(flights);
        drop(outputs);
        let uniform = reliable_live_owner_uniform_frontier(range, spans.iter().copied())?;
        if uniform.owners.len() != 1 {
            return None;
        }
        let owner_fallback_deadline = head_deadline?;
        mature_end = mature_end.min(uniform.range.end);
        let mature_frontier = if mature_end == uniform.range.end {
            Some(uniform)
        } else if mature_end > range.start {
            reliable_live_owner_uniform_frontier(
                OffsetRange {
                    start: range.start,
                    end: mature_end,
                },
                spans,
            )
        } else {
            None
        };
        Some(ResponseRetainedOwnerFrontier {
            mature_frontier,
            owner_fallback_deadline,
        })
    }

    fn all_flight_outputs_overlapping_frame(&self, frame: &Frame) -> Vec<(CarrierPathKey, u64)> {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let mut outputs = Vec::new();
        for (_, path_flights) in flights.range(..end) {
            for flight in path_flights {
                let output = (flight.key, flight.output_incarnation);
                if flight.end > start && !outputs.contains(&output) {
                    outputs.push(output);
                }
            }
        }
        outputs
    }

    pub(in crate::runtime) fn original_flight_outputs_overlapping_frame(
        &self,
        frame: &Frame,
    ) -> Vec<(CarrierPathKey, u64)> {
        let Some((start, end, _)) = reliable_stream_frame_extent(frame) else {
            return Vec::new();
        };
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let mut outputs = Vec::new();
        for (_, path_flights) in flights.range(..end) {
            for flight in path_flights {
                let output = (flight.key, flight.output_incarnation);
                if flight.end <= start
                    || !flight.kind.is_original_transmission()
                    || outputs.contains(&output)
                {
                    continue;
                }
                outputs.push(output);
            }
        }
        outputs
    }

    pub(in crate::runtime) fn project_lower_debt_before_offset(
        &self,
        offset: u64,
        targets: Vec<super::ResponseSenderPathTarget>,
    ) -> super::ResponseDebtProjection {
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        let ack_ordering = self
            .ack_ordering
            .lock()
            .expect("server response ACK ordering lock");

        let mut projection = super::ResponseDebtProjection::for_targets(targets);
        let all_flights_before_offset = flights
            .last_key_value()
            .is_none_or(|(&last_offset, _)| last_offset < offset);
        if all_flights_before_offset {
            if ack_ordering.acked_holes.is_empty() {
                for &((key, incarnation), bytes) in &flights.original_debt_by_output {
                    projection.add_range_debt(key, incarnation, bytes);
                }
                return projection;
            }
            let all_holes_before_offset = ack_ordering
                .acked_holes
                .last_key_value()
                .is_none_or(|(&last_offset, _)| last_offset < offset);
            if all_holes_before_offset
                && !flights.non_monotonic_original_published
                && !ack_ordering.hole_debt_untracked
                && ack_ordering.tracked_hole_bucket_count == ack_ordering.acked_holes.len()
            {
                for &((key, incarnation), bytes) in &flights.original_debt_by_output {
                    projection.add_range_debt(key, incarnation, bytes);
                }
                for &((key, incarnation), bytes) in &ack_ordering.original_hole_debt_by_output {
                    projection.add_range_debt(key, incarnation, bytes);
                }
                return projection;
            }
            if ack_ordering.acked_holes.len().saturating_mul(4) < flights.len() {
                let mut totals: SmallVec<[((CarrierPathKey, u64), i128); 8]> = SmallVec::new();
                for &((key, incarnation), bytes) in &flights.original_debt_by_output {
                    totals.push(((key, incarnation), i128::from(bytes)));
                }
                let adjust = |totals: &mut SmallVec<[((CarrierPathKey, u64), i128); 8]>,
                              key: CarrierPathKey,
                              incarnation: u64,
                              delta: i128| {
                    if let Some((_, sum)) =
                        totals.iter_mut().find(|(id, _)| *id == (key, incarnation))
                    {
                        *sum += delta;
                    } else if delta != 0 {
                        totals.push(((key, incarnation), delta));
                    }
                };
                for (hole_offset, holes) in ack_ordering.acked_holes.range(..offset) {
                    if let Some(latest) = response_latest_original_hole(holes) {
                        if let Some(rows) = flights.get(hole_offset)
                            && let Some((f_key, f_inc, f_bytes)) = bucket_latest_original(rows)
                        {
                            adjust(&mut totals, f_key, f_inc, -i128::from(f_bytes));
                        }
                        adjust(
                            &mut totals,
                            latest.key,
                            latest.output_incarnation,
                            i128::from(latest.bytes),
                        );
                    }
                }
                for ((key, incarnation), sum) in totals {
                    if sum > 0 {
                        projection.add_range_debt(key, incarnation, sum as u64);
                    }
                }
                return projection;
            }
        }
        let mut flight_debts = flights.range(..offset).filter_map(|(flight_offset, rows)| {
            rows.iter()
                .rev()
                .find(|flight| flight.kind.is_original_transmission())
                .map(|original| {
                    (
                        *flight_offset,
                        original.key,
                        original.output_incarnation,
                        original.bytes as u64,
                    )
                })
        });
        let mut ack_debts =
            ack_ordering
                .acked_holes
                .range(..offset)
                .filter_map(|(hole_offset, holes)| {
                    response_latest_original_hole(holes).map(|latest| {
                        (
                            *hole_offset,
                            latest.key,
                            latest.output_incarnation,
                            latest.bytes,
                        )
                    })
                });
        let mut flight = flight_debts.next();
        let mut ack = ack_debts.next();

        loop {
            let selected = match (flight.as_ref(), ack.as_ref()) {
                (None, None) => break,
                (Some(_), None) => {
                    let debt = flight.take().expect("peeked flight debt");
                    flight = flight_debts.next();
                    debt
                }
                (None, Some(_)) => {
                    let debt = ack.take().expect("peeked ACK debt");
                    ack = ack_debts.next();
                    debt
                }
                (Some((flight_offset, ..)), Some((ack_offset, ..)))
                    if flight_offset < ack_offset =>
                {
                    let debt = flight.take().expect("peeked flight debt");
                    flight = flight_debts.next();
                    debt
                }
                (Some((flight_offset, ..)), Some((ack_offset, ..)))
                    if flight_offset > ack_offset =>
                {
                    let debt = ack.take().expect("peeked ACK debt");
                    ack = ack_debts.next();
                    debt
                }
                (Some(_), Some(_)) => {
                    // The reference BTreeMap inserts flights first and ACK
                    // holes second, so ACK ownership wins this exact tie.
                    let _ = flight.take().expect("peeked flight debt");
                    flight = flight_debts.next();
                    let debt = ack.take().expect("peeked ACK debt");
                    ack = ack_debts.next();
                    debt
                }
            };
            let (_, key, incarnation, bytes) = selected;
            projection.add_range_debt(key, incarnation, bytes);
        }

        projection
    }

    #[cfg(test)]
    pub(in crate::runtime) fn lower_flights_before_offset(
        &self,
        offset: u64,
    ) -> Vec<CarrierPathFlightDebt> {
        let mut debts = BTreeMap::<u64, CarrierPathFlightDebt>::new();
        {
            let flights = self
                .flights
                .lock()
                .expect("server reliable stream flight lock");
            for (flight_offset, path_flights) in flights.range(..offset) {
                if let Some(original) = path_flights
                    .iter()
                    .rev()
                    .find(|flight| flight.kind.is_original_transmission())
                {
                    debts.insert(
                        *flight_offset,
                        CarrierPathFlightDebt {
                            key: original.key,
                            output_incarnation: original.output_incarnation,
                            bytes: original.bytes as u64,
                        },
                    );
                }
            }
        }
        {
            let ack_ordering = self
                .ack_ordering
                .lock()
                .expect("server response ACK ordering lock");
            for (hole_offset, holes) in ack_ordering.acked_holes.range(..offset) {
                if let Some(latest) = response_latest_original_hole(holes) {
                    debts.insert(
                        *hole_offset,
                        CarrierPathFlightDebt {
                            key: latest.key,
                            output_incarnation: latest.output_incarnation,
                            bytes: latest.bytes,
                        },
                    );
                }
            }
        }
        debts.into_values().collect()
    }

    pub(in crate::runtime) fn blocking_original_path_at_or_after(
        &self,
        offset: u64,
    ) -> Option<(CarrierPathKey, u64)> {
        self.blocking_original_flight_at_or_after(offset)
            .map(|(_, flight)| (flight.key, flight.output_incarnation))
    }

    fn blocking_original_flight_at_or_after(
        &self,
        offset: u64,
    ) -> Option<(u64, CarrierPathFlight)> {
        let flights = self
            .flights
            .lock()
            .expect("server reliable stream flight lock");
        for (start, path_flights) in flights.iter() {
            for flight in path_flights {
                if flight.kind.is_original_transmission() && flight.end > offset {
                    return Some((*start, *flight));
                }
            }
        }
        None
    }
}

/// Indexed Product ACK release. Every returned path-evidence segment uses the
/// same pre-ACK ambiguous union, while U/M and exact interval identities are
/// committed with retained fragment storage under the owner's lock.
fn release_indexed_carrier_path_flight_ranges(
    flights: &mut BTreeMap<u64, Vec<CarrierPathFlight>>,
    overlap: &mut ProductFlightIndex,
    original_debt_by_output: &mut SmallVec<[((CarrierPathKey, u64), u64); 8]>,
    reinjected_count: &mut usize,
    reinjected_starts: &mut std::collections::BTreeSet<u64>,
    ranges: &[OffsetRange],
) -> Vec<(u64, CarrierPathReleasedFlight)> {
    if ranges.is_empty() || flights.is_empty() {
        return Vec::new();
    }
    let ambiguous_before_ack = overlap
        .ambiguous_intersections_for_ack(ranges)
        .into_iter()
        .map(|range| (range.start, range.end))
        .collect::<Vec<_>>();
    let full_release = overlap.ack_covers_all(ranges);
    if full_release {
        // `ambiguous_before_ack` must outlive clearing the index: qualification
        // for every released atom uses the same pre-ACK multiplicity snapshot.
        // Full coverage means no flight can leave a retained fragment, so drain
        // the ordered payload directly without a staged identity Vec or splitter.
        let all_flights = std::mem::take(flights);
        overlap.clear();
        original_debt_by_output.clear();
        *reinjected_count = 0;
        reinjected_starts.clear();
        let mut released = Vec::new();
        for (start, entries) in all_flights {
            for original_flight in entries {
                for (acked_start, acked_end, is_ambiguous) in
                    flight_evidence_segments(start, original_flight.end, &ambiguous_before_ack)
                {
                    append_released_carrier_path_flight(
                        &mut released,
                        original_flight,
                        acked_start,
                        acked_end,
                        is_ambiguous,
                    );
                }
            }
        }
        return released;
    }

    let mut original = Vec::<(u64, usize, CarrierPathFlight)>::new();
    let mut touched = BTreeMap::<u64, (usize, Vec<Option<CarrierPathFlight>>)>::new();
    let keys = overlap.intersecting(ranges);
    if keys.is_empty() {
        return Vec::new();
    }
    let mut by_start = BTreeMap::<u64, Vec<usize>>::new();
    for key in keys {
        by_start.entry(key.start).or_default().push(key.order);
    }
    for (start, orders) in by_start {
        let bucket = flights
            .remove(&start)
            .expect("overlap-index identity has a response payload bucket");
        if let Some((old_key, old_inc, old_bytes)) = bucket_latest_original(&bucket) {
            sub_original_debt(original_debt_by_output, old_key, old_inc, old_bytes);
        }
        let old_len = bucket.len();
        let mut order_cursor = 0;
        let mut slots = Vec::with_capacity(old_len);
        for (order, flight) in bucket.into_iter().enumerate() {
            if orders.get(order_cursor) == Some(&order) {
                original.push((start, order, flight));
                slots.push(None);
                order_cursor += 1;
            } else {
                slots.push(Some(flight));
            }
        }
        assert_eq!(
            order_cursor,
            orders.len(),
            "response overlap bucket identities match payloads"
        );
        touched.insert(start, (old_len, slots));
    }

    let mut released = Vec::new();
    let mut staged_right = BTreeMap::<u64, Vec<CarrierPathFlight>>::new();
    for (start, order, original_flight) in original {
        if original_flight.kind == CarrierWorkKind::ReinjectedData {
            *reinjected_count = reinjected_count.saturating_sub(1);
        }
        let split = split_flight_interval_by_ack(start, original_flight.end, ranges);
        for (acked_start, acked_end, is_ambiguous) in
            split.acked.into_iter().flat_map(|(part_start, part_end)| {
                flight_evidence_segments(part_start, part_end, &ambiguous_before_ack)
            })
        {
            append_released_carrier_path_flight(
                &mut released,
                original_flight,
                acked_start,
                acked_end,
                is_ambiguous,
            );
        }
        for (retained_start, retained_end) in split.retained {
            let bytes = flight_interval_bytes(retained_start, retained_end);
            if bytes == 0 {
                continue;
            }
            if original_flight.kind == CarrierWorkKind::ReinjectedData {
                *reinjected_count += 1;
            }
            let fragment = CarrierPathFlight {
                end: retained_end,
                bytes,
                qualification_receipt: original_flight.qualification_receipt.and_then(|receipt| {
                    receipt.intersect(OffsetRange {
                        start: retained_start,
                        end: retained_end,
                    })
                }),
                ..original_flight
            };
            if retained_start == start {
                touched
                    .get_mut(&start)
                    .expect("source response bucket was selected")
                    .1[order] = Some(fragment);
            } else {
                staged_right
                    .entry(retained_start)
                    .or_default()
                    .push(fragment);
            }
        }
    }

    for (start, (old_len, slots)) in touched {
        let bucket = slots.into_iter().flatten().collect::<Vec<_>>();
        overlap.rebuild_bucket(start, old_len, bucket.iter().map(|flight| flight.end));
        if bucket
            .iter()
            .any(|flight| flight.kind == CarrierWorkKind::ReinjectedData)
        {
            reinjected_starts.insert(start);
        } else {
            reinjected_starts.remove(&start);
        }
        if !bucket.is_empty() {
            if let Some((key, inc, bytes)) = bucket_latest_original(&bucket) {
                add_original_debt(original_debt_by_output, key, inc, bytes);
            }
            flights.insert(start, bucket);
        }
    }
    // A right fragment from a lower source key precedes old destination
    // siblings, even when that collision lies before a later ACK-mask range.
    for (start, mut fragments) in staged_right {
        let existing = flights.remove(&start).unwrap_or_default();
        if let Some((old_key, old_inc, old_bytes)) = bucket_latest_original(&existing) {
            sub_original_debt(original_debt_by_output, old_key, old_inc, old_bytes);
        }
        let old_len = existing.len();
        fragments.extend(existing);
        overlap.rebuild_bucket(start, old_len, fragments.iter().map(|flight| flight.end));
        if fragments
            .iter()
            .any(|flight| flight.kind == CarrierWorkKind::ReinjectedData)
        {
            reinjected_starts.insert(start);
        }
        if let Some((key, inc, bytes)) = bucket_latest_original(&fragments) {
            add_original_debt(original_debt_by_output, key, inc, bytes);
        }
        flights.insert(start, fragments);
    }
    overlap.finish_partial_ack(
        ranges,
        flights.iter().flat_map(|(&start, bucket)| {
            bucket
                .iter()
                .enumerate()
                .map(move |(order, flight)| (FlightIndexKey { start, order }, flight.end))
        }),
    );
    released
}

fn append_released_carrier_path_flight(
    released: &mut Vec<(u64, CarrierPathReleasedFlight)>,
    original_flight: CarrierPathFlight,
    start: u64,
    end: u64,
    is_ambiguous: bool,
) {
    let bytes = flight_interval_bytes(start, end);
    if bytes == 0 {
        return;
    }
    let qualification_ambiguous_ranges = if is_ambiguous {
        SmallVec::from_slice(&[OffsetRange { start, end }])
    } else {
        SmallVec::new()
    };
    released.push((
        start,
        CarrierPathReleasedFlight {
            flight: CarrierPathFlight {
                end,
                bytes,
                qualification_receipt: original_flight
                    .qualification_receipt
                    .and_then(|receipt| receipt.intersect(OffsetRange { start, end })),
                ..original_flight
            },
            path_proving: original_flight.evidence_eligible
                && original_flight.kind.is_original_transmission()
                && !is_ambiguous,
            qualification_ambiguous_ranges,
        },
    ));
}

/// Old ordered-map release retained as a differential oracle for tests.
#[cfg(test)]
pub(in crate::runtime::stream) fn release_carrier_path_flight_ranges(
    flights: &mut BTreeMap<u64, Vec<CarrierPathFlight>>,
    ranges: &[OffsetRange],
) -> Vec<(u64, CarrierPathReleasedFlight)> {
    if ranges.is_empty() || flights.is_empty() {
        return Vec::new();
    }

    let Some(last_range) = ranges.last() else {
        return Vec::new();
    };
    let affected_starts = flights
        .range(..last_range.end)
        .filter_map(|(&start, path_flights)| {
            path_flights
                .iter()
                .any(|flight| {
                    if start >= flight.end {
                        return false;
                    }
                    let first_possible = ranges.partition_point(|range| range.end <= start);
                    ranges
                        .get(first_possible)
                        .is_some_and(|range| range.start < flight.end)
                })
                .then_some(start)
        })
        .collect::<Vec<_>>();
    if affected_starts.is_empty() {
        return Vec::new();
    }

    // Ambiguity is derived from the exact pre-release geometry of every flight,
    // including flights the ACK will not split. Keep the map as the owner and
    // borrow its extents instead of flattening every flight into a new Vec.
    let ambiguous_intervals = ambiguous_flight_intervals(
        flights
            .iter()
            .flat_map(|(start, entries)| entries.iter().map(move |flight| (*start, flight.end))),
    );
    let mut released = Vec::new();
    let mut staged_right_fragments = BTreeMap::<u64, Vec<CarrierPathFlight>>::new();
    let mut empty_starts = Vec::new();
    for start in affected_starts {
        let path_flights = flights
            .get_mut(&start)
            .expect("affected carrier-flight key remains in the ledger");
        path_flights.retain_mut(|flight| {
            let split = split_flight_interval_by_ack(start, flight.end, ranges);
            if split.acked.is_empty() {
                return true;
            }

            let original = *flight;
            for (acked_start, acked_end, is_ambiguous) in split
                .acked
                .into_iter()
                .flat_map(|(start, end)| flight_evidence_segments(start, end, &ambiguous_intervals))
            {
                let bytes = flight_interval_bytes(acked_start, acked_end);
                if bytes == 0 {
                    continue;
                }
                let qualification_ambiguous_ranges = if is_ambiguous {
                    SmallVec::from_slice(&[OffsetRange {
                        start: acked_start,
                        end: acked_end,
                    }])
                } else {
                    SmallVec::new()
                };
                released.push((
                    acked_start,
                    CarrierPathReleasedFlight {
                        flight: CarrierPathFlight {
                            end: acked_end,
                            bytes,
                            qualification_receipt: original.qualification_receipt.and_then(
                                |receipt| {
                                    receipt.intersect(OffsetRange {
                                        start: acked_start,
                                        end: acked_end,
                                    })
                                },
                            ),
                            ..original
                        },
                        path_proving: original.evidence_eligible
                            && original.kind.is_original_transmission()
                            && !is_ambiguous,
                        qualification_ambiguous_ranges,
                    },
                ));
            }

            let mut keep_at_source = false;
            for (retained_start, retained_end) in split.retained {
                let bytes = flight_interval_bytes(retained_start, retained_end);
                if bytes == 0 {
                    continue;
                }
                let fragment = CarrierPathFlight {
                    end: retained_end,
                    bytes,
                    qualification_receipt: original.qualification_receipt.and_then(|receipt| {
                        receipt.intersect(OffsetRange {
                            start: retained_start,
                            end: retained_end,
                        })
                    }),
                    ..original
                };
                if retained_start == start {
                    // The left fragment keeps this flight's stable vector slot.
                    *flight = fragment;
                    keep_at_source = true;
                } else {
                    staged_right_fragments
                        .entry(retained_start)
                        .or_default()
                        .push(fragment);
                }
            }
            keep_at_source
        });
        if path_flights.is_empty() {
            empty_starts.push(start);
        }
    }

    for start in empty_starts {
        flights.remove(&start);
    }
    for (start, mut fragments) in staged_right_fragments {
        if let Some(existing) = flights.get_mut(&start) {
            // Every staged fragment came from a lower source key, so the old
            // whole-map rebuild would place it before destination siblings.
            fragments.append(existing);
            *existing = fragments;
        } else {
            flights.insert(start, fragments);
        }
    }
    released
}

/// Original whole-map implementation retained as a test oracle only.
#[cfg(test)]
fn release_carrier_path_flight_ranges_reference(
    flights: &mut BTreeMap<u64, Vec<CarrierPathFlight>>,
    ranges: &[OffsetRange],
) -> Vec<(u64, CarrierPathReleasedFlight)> {
    if ranges.is_empty() || flights.is_empty() {
        return Vec::new();
    }

    let original_flights = std::mem::take(flights)
        .into_iter()
        .flat_map(|(start, path_flights)| {
            path_flights.into_iter().map(move |flight| (start, flight))
        })
        .collect::<Vec<_>>();
    let ambiguous_intervals = ambiguous_flight_intervals(
        original_flights
            .iter()
            .map(|(start, flight)| (*start, flight.end)),
    );
    let mut released = Vec::new();
    for (start, flight) in original_flights.iter().copied() {
        let split = split_flight_interval_by_ack(start, flight.end, ranges);
        for (acked_start, acked_end, is_ambiguous) in split
            .acked
            .into_iter()
            .flat_map(|(start, end)| flight_evidence_segments(start, end, &ambiguous_intervals))
        {
            let bytes = flight_interval_bytes(acked_start, acked_end);
            if bytes == 0 {
                continue;
            }
            let qualification_ambiguous_ranges = if is_ambiguous {
                SmallVec::from_slice(&[OffsetRange {
                    start: acked_start,
                    end: acked_end,
                }])
            } else {
                SmallVec::new()
            };
            released.push((
                acked_start,
                CarrierPathReleasedFlight {
                    flight: CarrierPathFlight {
                        end: acked_end,
                        bytes,
                        qualification_receipt: flight.qualification_receipt.and_then(|receipt| {
                            receipt.intersect(OffsetRange {
                                start: acked_start,
                                end: acked_end,
                            })
                        }),
                        ..flight
                    },
                    path_proving: flight.evidence_eligible
                        && flight.kind.is_original_transmission()
                        && !is_ambiguous,
                    qualification_ambiguous_ranges,
                },
            ));
        }
        for (retained_start, retained_end) in split.retained {
            let bytes = flight_interval_bytes(retained_start, retained_end);
            if bytes == 0 {
                continue;
            }
            flights
                .entry(retained_start)
                .or_default()
                .push(CarrierPathFlight {
                    end: retained_end,
                    bytes,
                    qualification_receipt: flight.qualification_receipt.and_then(|receipt| {
                        receipt.intersect(OffsetRange {
                            start: retained_start,
                            end: retained_end,
                        })
                    }),
                    ..flight
                });
        }
    }
    released
}

pub(in crate::runtime::stream) fn product_flights_have_recent_reinjection_overlap(
    flights: &BTreeMap<u64, Vec<CarrierPathFlight>>,
    start: u64,
    end: u64,
    now: Instant,
    mut live: impl FnMut(CarrierPathKey, u64) -> bool,
) -> Option<Instant> {
    if start >= end {
        return None;
    }
    let mut earliest_deadline = None;
    for (&offset, path_flights) in flights.range(..end) {
        for flight in path_flights {
            if offset >= end || flight.end <= start {
                continue;
            }
            if flight.kind != CarrierWorkKind::ReinjectedData
                || !live(flight.key, flight.output_incarnation)
            {
                continue;
            }
            if let Some(deadline) = flight.reinjection_suppression_deadline
                && deadline > now
            {
                earliest_deadline = Some(
                    earliest_deadline.map_or(deadline, |current: Instant| current.min(deadline)),
                );
            }
        }
    }
    earliest_deadline
}

fn product_flights_have_current_slot_overlap(
    flights: &BTreeMap<u64, Vec<CarrierPathFlight>>,
    start: u64,
    end: u64,
    underlay: UnderlayProtocol,
    configured_slot: ConfiguredMemberSlot,
    current_slot_outputs: &[(CarrierPathKey, u64)],
) -> bool {
    start < end
        && flights.range(..end).any(|(flight_start, path_flights)| {
            *flight_start < end
                && path_flights.iter().any(|flight| {
                    flight.end > start
                        && flight.key.underlay == underlay
                        && flight.configured_slot == Some(configured_slot)
                        && current_slot_outputs.contains(&(flight.key, flight.output_incarnation))
                })
        })
}

#[cfg(test)]
#[path = "tests_delivery.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_prepared_recovery_timing.rs"]
mod tests_prepared_recovery;

#[cfg(test)]
#[path = "tests_ack_linear.rs"]
mod tests_ack_linear;

#[cfg(test)]
#[path = "tests_retired_history.rs"]
mod tests_retired_history;
