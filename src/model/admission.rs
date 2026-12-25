//! Pure admission and completion projections for ordered bulk product data.

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::capacity::{
    MAX_RELIABLE_SERVICE_QUANTUM_BYTES, PATH_OPEN_SCORE_BYTES, RELIABLE_PIPE_WINDOW_BDPS,
    TRANSPORT_MSS_BYTES, reliable_bulk_carrier_feed_quantum_bytes, reliable_bulk_product_windows,
    reliable_bulk_unproven_exploration_limit_bytes,
};
use crate::model::path::RelayPathKey;
use crate::model::timing::peer_pto_from_snapshot;
use crate::mux::MuxLimits;
use crate::scheduler::{
    PathSnapshot, TrafficClass, ecf_latency_floor_ms, ecf_marginal_completion_ms,
    effective_path_rate_bps, path_is_backup,
};
use smallvec::SmallVec;
use std::time::{Duration, Instant};

// Decisions in this module never mutate a path or enqueue carrier work.

#[derive(Debug, Clone, Copy)]
pub(crate) struct BulkPathCandidate {
    pub(crate) key: RelayPathKey,
    pub(crate) eta_ms: f64,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(crate) has_liveness_evidence: bool,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(crate) has_path_proof_evidence: bool,
    #[cfg(test)]
    pub(crate) has_ack_data_evidence: bool,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(crate) has_bulk_rate_evidence: bool,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(crate) has_sender_delivery_evidence: bool,
    pub(crate) snapshot: PathSnapshot,
}

pub(crate) fn bulk_candidate_has_active_bulk_work(candidate: &BulkPathCandidate) -> bool {
    candidate.snapshot.active_flows > candidate.snapshot.active_latency_sensitive_flows
}

fn bulk_candidate_is_validated_path(candidate: &BulkPathCandidate) -> bool {
    candidate.has_liveness_evidence && candidate.has_path_proof_evidence
}

pub(crate) fn bulk_striping_admitted_candidates(
    candidates: impl IntoIterator<Item = BulkPathCandidate>,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    compare_keys: impl Fn(RelayPathKey, RelayPathKey) -> std::cmp::Ordering,
) -> SmallVec<[BulkPathCandidate; 4]> {
    let mut candidates = candidates
        .into_iter()
        .collect::<SmallVec<[BulkPathCandidate; 4]>>();
    if candidates
        .iter()
        .any(|candidate| !path_is_backup(candidate.snapshot))
    {
        candidates.retain(|candidate| !path_is_backup(candidate.snapshot));
    }
    let has_bulk_rate_evidence = candidates
        .iter()
        .any(|candidate| candidate.has_bulk_rate_evidence);
    let has_active_bulk_work = candidates.iter().any(bulk_candidate_has_active_bulk_work);
    if has_bulk_rate_evidence {
        // Path validation and native TCP/QUIC send credit are enough to carry
        // one bounded startup flight. Delivery rate ranks later work; it is
        // not a second availability handshake.
        candidates.retain(|candidate| {
            candidate.has_bulk_rate_evidence || bulk_candidate_is_validated_path(candidate)
        });
    } else if has_active_bulk_work {
        candidates.retain(|candidate| {
            bulk_candidate_has_active_bulk_work(candidate)
                || bulk_candidate_is_validated_path(candidate)
        });
    }
    candidates.sort_by(|left, right| {
        path_is_backup(left.snapshot)
            .cmp(&path_is_backup(right.snapshot))
            .then_with(|| left.eta_ms.total_cmp(&right.eta_ms))
            .then_with(|| compare_keys(left.key, right.key))
    });
    if !has_bulk_rate_evidence
        && !has_active_bulk_work
        && !candidates.iter().any(bulk_candidate_is_validated_path)
    {
        candidates.truncate(1);
    }
    bulk_striping_admitted_paths(candidates, payload_bytes, mux_limits)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BulkCandidatePosition {
    /// First-ranked candidate when no exact lower Data Sequence owner exists.
    FirstPath,
    /// Exact owner of the lowest outstanding original Data Sequence range.
    ContiguousFrontier,
    AdditionalPath,
}

/// Independent provenance carried into one bulk admission decision.
///
/// Product qualification controls only `P` versus `E`. A fresh achieved-rate
/// sample controls only completion comparison. Neither authority is inferred
/// from the snapshot's generic confidence scalar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BulkAdmissionEvidence {
    pub(crate) product_assignment_qualified: bool,
    pub(crate) fresh_completion_rate: bool,
}

/// Exact bulk OriginalData authority for one current output observation.
///
/// `P` is the configured Product envelope as published by the exact output.
/// `E` is the bounded acquisition envelope for an unqualified additional
/// output. `A` is the effective assignment envelope after position and
/// evidence are applied. Traffic-class arbitration and native writer state may
/// protect latency, but sampled carrier rate never rewrites Product authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BulkOriginalDataAssignmentAuthority {
    pub(crate) product_limit_bytes: u64,
    pub(crate) exploration_limit_bytes: u64,
    pub(crate) assignment_limit_bytes: u64,
    /// Exact pending OriginalData quantum covered by this authority snapshot.
    pub(crate) assignment_payload_bytes: u64,
}

impl BulkOriginalDataAssignmentAuthority {
    pub(crate) fn has_headroom(self, assigned_product_bytes: u64) -> bool {
        self.assignment_limit_bytes > 0
            && assigned_product_bytes
                .checked_add(self.assignment_payload_bytes)
                .is_some_and(|committed| committed <= self.assignment_limit_bytes)
    }
}

pub(crate) fn bulk_original_data_assignment_authority(
    candidate: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    position: BulkCandidatePosition,
    product_assignment_qualified: bool,
) -> BulkOriginalDataAssignmentAuthority {
    let configured_product_limit =
        reliable_bulk_product_windows(mux_limits).per_output_product_limit_bytes;
    // Zero is an exact negative publication at assignment/apply time. A global
    // planning projection is installed separately by discovery above.
    let product_limit_bytes = candidate
        .data_level_limit_bytes
        .min(configured_product_limit);
    let exploration_limit_bytes =
        reliable_bulk_unproven_exploration_limit_bytes(candidate, mux_limits)
            .min(product_limit_bytes);
    let base_limit =
        if position == BulkCandidatePosition::AdditionalPath && !product_assignment_qualified {
            exploration_limit_bytes
        } else {
            product_limit_bytes
        };
    let assignment_limit_bytes = base_limit;
    BulkOriginalDataAssignmentAuthority {
        product_limit_bytes,
        exploration_limit_bytes,
        assignment_limit_bytes,
        assignment_payload_bytes: payload_bytes as u64,
    }
}

/// Receiver knowledge that determines whether the exact lowest-range owner
/// still owns a live contiguous frontier.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReliableDataAckFrontierState {
    /// No scoped Data ACK proves that the lowest outstanding range is
    /// missing. The owner remains work-conserving while both Product and
    /// native admission authorities have headroom.
    #[default]
    Live,
    /// Retained scoped Data ACK evidence omits the lowest outstanding range. Exact
    /// ownership remains authoritative for ordering and recovery, but fresh
    /// originals must use the ordinary Product service window.
    AuthoritativeGap,
}

impl ReliableDataAckFrontierState {
    pub(crate) fn from_authoritative_gap(authoritative_gap: bool) -> Self {
        if authoritative_gap {
            Self::AuthoritativeGap
        } else {
            Self::Live
        }
    }

    pub(crate) fn owner_has_live_contiguous_frontier(self) -> bool {
        self == Self::Live
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct BulkAdmissionCheck {
    pub(crate) best_snapshot: PathSnapshot,
    pub(crate) best_eta_ms: f64,
    pub(crate) candidate_snapshot: PathSnapshot,
    pub(crate) candidate_eta_ms: f64,
    pub(crate) payload_bytes: usize,
    pub(crate) mux_limits: MuxLimits,
    pub(crate) position: BulkCandidatePosition,
    // Lower unique bytes on other owners are completion/HOL debt. The
    // candidate-local pipe is bounded independently by the inflight gate.
    pub(crate) stream_ordering_debt_bytes: u64,
}

/// Exact/configured inputs allowed to decide ordinary Product admission.
///
/// Completion estimates are absent by construction. `candidate_snapshot` is
/// retained because the current published `P/E` authority is projected there;
/// this predicate reads only its Product resource fields.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BulkProductResourceCheck {
    pub(crate) candidate_snapshot: PathSnapshot,
    pub(crate) payload_bytes: usize,
    pub(crate) mux_limits: MuxLimits,
    pub(crate) position: BulkCandidatePosition,
    pub(crate) stream_ordering_debt_bytes: u64,
    pub(crate) product_assignment_qualified: bool,
}

impl BulkAdmissionCheck {
    fn product_resource_check(
        self,
        product_assignment_qualified: bool,
    ) -> BulkProductResourceCheck {
        BulkProductResourceCheck {
            candidate_snapshot: self.candidate_snapshot,
            payload_bytes: self.payload_bytes,
            mux_limits: self.mux_limits,
            position: self.position,
            stream_ordering_debt_bytes: self.stream_ordering_debt_bytes,
            product_assignment_qualified,
        }
    }
}

pub(crate) fn bulk_striping_admitted_paths(
    candidates: impl IntoIterator<Item = BulkPathCandidate>,
    payload_bytes: usize,
    mux_limits: MuxLimits,
) -> SmallVec<[BulkPathCandidate; 4]> {
    let mut candidates = candidates.into_iter();
    let Some(best) = candidates.next() else {
        return SmallVec::new();
    };
    let mut selected = SmallVec::new();
    for candidate in std::iter::once(best).chain(candidates) {
        let position = if selected.is_empty() {
            BulkCandidatePosition::FirstPath
        } else {
            BulkCandidatePosition::AdditionalPath
        };
        let check = BulkProductResourceCheck {
            candidate_snapshot: candidate.snapshot,
            payload_bytes,
            mux_limits,
            position,
            stream_ordering_debt_bytes: 0,
            product_assignment_qualified: false,
        };
        // Global discovery has no exact stream backlog. The directional
        // sender rechecks this resource predicate with its exact lower-offset
        // ownership ledger before committing Product work.
        // Global discovery has no exact flow-local Product evidence. It may
        // rank a measured carrier, but cannot promote an additional output
        // from acquisition `E` to Product assignment `P`.
        let suppression = bulk_product_candidate_resource_suppression(check);
        if suppression.is_none() {
            selected.push(candidate);
        } else {
            #[cfg(feature = "lab-diagnostics")]
            let reason = suppression.unwrap_or("suppressed");
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "bulk_striping_candidate_suppressed",
                format_args!(
                    "path_underlay={:?} path_index={} position={:?} eta_ms={:.3} best_eta_ms={:.3} horizon_ms={:.3} best_sender_evidence={} candidate_sender_evidence={} best_confidence={:.3} candidate_confidence={:.3} best_app_limited={} candidate_app_limited={} data_level_bytes_in_flight={} carrier_bytes_in_flight={} carrier_inflight_limit={} product_inflight_limit={} scheduler_debt={} queue_bytes={} reorder_budget={} reason={}",
                    candidate.key.underlay,
                    candidate.key.index,
                    position,
                    candidate.eta_ms,
                    best.eta_ms,
                    bulk_completion_horizon_ms(
                        best.snapshot,
                        best.eta_ms,
                        candidate.snapshot,
                        payload_bytes,
                        mux_limits,
                    ),
                    best.has_sender_delivery_evidence,
                    candidate.has_sender_delivery_evidence,
                    best.snapshot.confidence,
                    candidate.snapshot.confidence,
                    best.snapshot.app_limited,
                    candidate.snapshot.app_limited,
                    bulk_product_reorder_debt_bytes(candidate.snapshot),
                    candidate.snapshot.bytes_in_flight,
                    candidate.snapshot.carrier_inflight_limit_bytes,
                    bulk_product_inflight_limit_bytes(
                        candidate.snapshot,
                        payload_bytes,
                        mux_limits,
                        position,
                        false,
                    ),
                    bulk_scheduler_inflight_debt_bytes(candidate.snapshot, position),
                    candidate.snapshot.queue_bytes,
                    reliable_bulk_product_windows(mux_limits).stream_resource_limit_bytes,
                    reason,
                ),
            );
        }
    }
    selected
}

pub(crate) fn bulk_scheduling_horizon_bytes(payload_bytes: usize, mux_limits: MuxLimits) -> usize {
    let base_payload = payload_bytes
        .max(MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(mux_limits.max_reliable_relay_chunk_bytes))
        .max(1);
    let envelope = bulk_reorder_window_bytes(base_payload, mux_limits);
    let horizon = ((base_payload as f64) * (envelope as f64)).sqrt().round() as usize;
    horizon.clamp(base_payload, envelope)
}

pub(crate) fn bulk_reorder_window_bytes(payload_bytes: usize, mux_limits: MuxLimits) -> usize {
    let base_payload = payload_bytes
        .max(MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(mux_limits.max_reliable_relay_chunk_bytes))
        .max(1);
    let stream_window = usize::try_from(mux_limits.max_stream_window_bytes).unwrap_or(usize::MAX);
    mux_limits
        .max_path_flight_bytes
        .min(mux_limits.max_reorder_bytes)
        .min(stream_window)
        .max(base_payload)
        .max(1)
}

#[cfg(test)]
pub(crate) fn bulk_candidate_admission_suppression(
    best_snapshot: PathSnapshot,
    best_eta_ms: f64,
    candidate_snapshot: PathSnapshot,
    candidate_eta_ms: f64,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    position: BulkCandidatePosition,
) -> Option<&'static str> {
    bulk_candidate_admission_suppression_with_ordering_debt(BulkAdmissionCheck {
        best_snapshot,
        best_eta_ms,
        candidate_snapshot,
        candidate_eta_ms,
        payload_bytes,
        mux_limits,
        position,
        stream_ordering_debt_bytes: 0,
    })
}

#[cfg(test)]
pub(crate) fn bulk_candidate_admission_suppression_with_ordering_debt(
    check: BulkAdmissionCheck,
) -> Option<&'static str> {
    bulk_product_candidate_resource_suppression(check.product_resource_check(true))
}

/// Optional ACK-clock measurement-start policy.
///
/// Unlike ordinary Product admission, an optional measurement may decline to
/// annotate the already-selected data quantum when its inferred completion
/// would extend the current lower tail. The caller must retain the ordinary
/// Product action when this returns a reason.
pub(crate) fn bulk_measurement_start_suppression_with_completion_backlog(
    check: BulkAdmissionCheck,
    completion_backlog_bytes: u64,
    evidence: BulkAdmissionEvidence,
) -> Option<&'static str> {
    if let Some(reason) = bulk_product_candidate_resource_suppression(
        check.product_resource_check(evidence.product_assignment_qualified),
    ) {
        return Some(reason);
    }
    // Ordering debt bounds receive-hole resources; it does not prove that the
    // leading path has an independent lower backlog. Response policy supplies
    // that product backlog explicitly when it owns one.
    if let Some(reason) = bulk_additional_path_completion_suppression(
        check,
        completion_backlog_bytes,
        evidence.fresh_completion_rate,
    ) {
        return Some(reason);
    }
    None
}

fn bulk_candidate_within_stream_product_resource(
    candidate: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    stream_ordering_debt_bytes: u64,
) -> bool {
    let committed = bulk_product_reorder_debt_bytes(candidate)
        .checked_add(stream_ordering_debt_bytes)
        .and_then(|debt| debt.checked_add(payload_bytes as u64));
    committed.is_some_and(|committed| {
        committed <= reliable_bulk_product_windows(mux_limits).stream_resource_limit_bytes
    })
}

/// Minimum positive timer step for an ECF crossing wake so floating-point
/// rounding can never arm an already-due wake deadline.
const ECF_MIN_WAKE_STEP: Duration = Duration::from_millis(1);

/// Lifetime of a positive scheduling observation. Native activation is
/// revalidated against its exact controller revision. A timed sample also
/// needs a wake at its producer's absolute deadline, even without events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompletionRateValidity {
    Activation,
    Until(Instant),
}

impl CompletionRateValidity {
    pub(crate) fn expires_at(self) -> Option<Instant> {
        match self {
            Self::Activation => None,
            Self::Until(at) => Some(at),
        }
    }
}

/// One live regular output participating in Earliest Completion First (ECF)
/// bulk placement comparison (RFC Section 15.1).
#[derive(Debug, Clone, Copy)]
pub(crate) struct BulkEcfPeer {
    pub(crate) snapshot: PathSnapshot,
    /// Qualified bulk capacity authority: allows this peer to serve as an ECF
    /// suppressing reference for slower candidates.
    pub(crate) has_bulk_rate_evidence: bool,
    /// Non-app-limited sustained delivery-rate evidence (e.g., sustained
    /// `tcp_peer_service` past IW10 slow start, or non-app-limited QUIC/product
    /// bulk rate): controls whether ECF evaluates this peer's own candidate ETA
    /// via `ecf_marginal_completion_ms` (vs. `ecf_latency_floor_ms`), kept
    /// independent from `has_bulk_rate_evidence` so an unqualified QUIC path
    /// cannot suppress peers and a newly-qualified TCP path still ramping out of
    /// slow start is not self-suppressed by its early ramp rate.
    pub(crate) candidate_has_measured_rate: bool,
    /// Earliest expiry used for the candidate or its reference price.
    pub(crate) candidate_rate_expires_at: Option<Instant>,
    pub(crate) is_ready: bool,
    pub(crate) custody_outstanding_bytes: u64,
    pub(crate) custody_progress_at: Option<Instant>,
    pub(crate) custody_min_rtt: Option<Duration>,
}

impl BulkEcfPeer {
    /// A loss price can itself prevent the next ACK. Only an observed
    /// loss on this activation sustains that price. Both roles must see
    /// the same expiration and the same independent datagram risk.
    fn pricing_snapshot(self, now: Instant, next_change: &mut Option<Instant>) -> PathSnapshot {
        let mut path = self.snapshot;
        if path.underlay == crate::protocol::UnderlayProtocol::Udp {
            path.carrier_loss_rate = path
                .bulk_quic_loss
                .filter(|loss| now < loss.expires_at && loss.ppm > 0)
                .map(|loss| {
                    let end = loss.expires_at;
                    *next_change = Some(next_change.map_or(end, |old| old.min(end)));
                    f64::from(loss.ppm) / 1_000_000.0
                });
        }
        path
    }
}

/// Result of comparing one ready bulk candidate against faster regular peers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct BulkEcfDecision {
    pub(crate) suppressed: bool,
    /// Repricing this offer at the native timing floor could erase the rejection.
    pub(crate) refresh_idle_rtt: bool,
    /// Exact future wake instant at which continued silence on the faster
    /// reference would make this candidate admissible if no earlier structural
    /// change, backlog growth, or lifecycle event wakes the sender.
    pub(crate) crossing_deadline: Option<Instant>,
    /// Minimum staged backlog (bytes) at which backlog drain across faster
    /// peers would unblock this candidate (`None` if even the full reorder
    /// envelope cannot unblock it).
    pub(crate) unblock_backlog_bytes: Option<u64>,
}

/// Aggregated ECF suppression wake metadata across all ready regular
/// candidates withheld in one selection pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BulkEcfSuppression {
    pub(crate) refresh_idle_rtt: bool,
    pub(crate) wake_deadline: Instant,
    /// Minimum staged backlog threshold across withheld candidates (`None` if
    /// no candidate can unblock via backlog growth within the reorder window).
    pub(crate) unblock_backlog_bytes: Option<u64>,
}

impl BulkEcfSuppression {
    pub(crate) fn merge(current: &mut Option<Self>, decision: BulkEcfDecision) {
        let Some(deadline) = decision.crossing_deadline else {
            return;
        };
        match current {
            Some(existing) => {
                existing.refresh_idle_rtt |= decision.refresh_idle_rtt;
                existing.wake_deadline = existing.wake_deadline.min(deadline);
                existing.unblock_backlog_bytes = match (
                    existing.unblock_backlog_bytes,
                    decision.unblock_backlog_bytes,
                ) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
            }
            None => {
                *current = Some(Self {
                    refresh_idle_rtt: decision.refresh_idle_rtt,
                    wake_deadline: deadline,
                    unblock_backlog_bytes: decision.unblock_backlog_bytes,
                });
            }
        }
    }
}

/// Result of Guard 1 single-RTT sizing for an unqualified bulk path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UnqualifiedSingleRttQuantum {
    pub(crate) payload_bytes: usize,
    /// The local ramp is tighter than any observed native TCP budget and
    /// below a service quantum. Such a probe alone cannot establish backlog.
    pub(crate) guard1_ramp_limited: bool,
}

/// Bound a bulk probe on an unqualified output with regular alternatives
/// (RFC Section 15.1). The budget estimates useful payload in one flight.
/// Framing, packetization and the feedback path decide actual elapsed time.
///
/// QUIC uses the native congestion limit. A TCP carrier behind a faster
/// observed peer also uses a delivery-based ramp until sustained service.
/// With a single flow preserve physical custody across early logical repair.
/// Shared outputs limit the contribution of sibling traffic to the charge.
/// A tail smaller than a model MSS is eligible when it fits in full.
#[allow(clippy::too_many_arguments)]
pub(crate) fn unqualified_native_single_rtt_quantum_bytes(
    snapshot: PathSnapshot,
    original_data_in_flight_bytes: u64,
    native_flight_bytes: Option<u64>,
    delivered_bytes: u64,
    payload_bytes: usize,
    single_live_path: bool,
    lane: TrafficClass,
    product_assignment_qualified: bool,
    has_faster_observed_regular_peer: bool,
    has_sustained_measured_rate: bool,
    mux_limits: MuxLimits,
) -> Option<UnqualifiedSingleRttQuantum> {
    if single_live_path || !lane.is_bulk() || product_assignment_qualified || payload_bytes == 0 {
        return Some(UnqualifiedSingleRttQuantum {
            payload_bytes,
            guard1_ramp_limited: false,
        });
    }
    let (single_rtt_budget, effective_flight, guard1_ramp_limited) = match snapshot.underlay {
        crate::protocol::UnderlayProtocol::Udp => {
            if snapshot.carrier_inflight_limit_bytes == 0 {
                return Some(UnqualifiedSingleRttQuantum {
                    payload_bytes,
                    guard1_ramp_limited: false,
                });
            }
            // Allow framing headroom. Native ACKs can release this budget
            // before logical confirmation. Product credit remains independent.
            let budget = (snapshot.carrier_inflight_limit_bytes.saturating_mul(9) / 10)
                .max(TRANSPORT_MSS_BYTES as u64);
            let flight = if snapshot.active_flows <= 1 {
                native_flight_bytes.unwrap_or(original_data_in_flight_bytes)
            } else {
                native_flight_bytes.map_or(original_data_in_flight_bytes, |native| {
                    original_data_in_flight_bytes.min(native)
                })
            };
            (budget, flight, false)
        }
        crate::protocol::UnderlayProtocol::Tcp => {
            if !has_faster_observed_regular_peer || has_sustained_measured_rate {
                return Some(UnqualifiedSingleRttQuantum {
                    payload_bytes,
                    guard1_ramp_limited: false,
                });
            }
            // The common scoring window is a byte allowance. Actual TCP
            // segment counts depend on the socket and the framing overhead.
            let iw10_payload_budget = ((PATH_OPEN_SCORE_BYTES as u64).saturating_mul(9) / 10)
                .max(TRANSPORT_MSS_BYTES as u64);
            let ramp_budget = iw10_payload_budget.saturating_add(delivered_bytes);
            let native_cwnd_budget = (snapshot.carrier_inflight_limit_bytes > 0).then(|| {
                (snapshot.carrier_inflight_limit_bytes.saturating_mul(9) / 10)
                    .max(TRANSPORT_MSS_BYTES as u64)
            });
            let bulk_quantum = MAX_RELIABLE_SERVICE_QUANTUM_BYTES
                .min(mux_limits.max_payload_bytes)
                .max(TRANSPORT_MSS_BYTES) as u64;
            let (budget, ramp_limited) = match native_cwnd_budget {
                Some(cwnd_budget) if cwnd_budget <= ramp_budget => (cwnd_budget, false),
                _ => (ramp_budget, ramp_budget < bulk_quantum),
            };
            let flight = if snapshot.active_flows <= 1 {
                native_flight_bytes.map_or(original_data_in_flight_bytes, |tcp_out| {
                    original_data_in_flight_bytes.max(tcp_out)
                })
            } else {
                original_data_in_flight_bytes
            };
            (budget, flight, ramp_limited)
        }
    };
    let remaining = single_rtt_budget.saturating_sub(effective_flight);
    let min_useful = (TRANSPORT_MSS_BYTES.min(payload_bytes)) as u64;
    if effective_flight > 0 && remaining < min_useful {
        return None;
    }
    let sized = usize::try_from(remaining.max(min_useful)).unwrap_or(payload_bytes);
    Some(UnqualifiedSingleRttQuantum {
        payload_bytes: sized.min(payload_bytes).max(1),
        guard1_ramp_limited,
    })
}

/// Evaluates Lim et al. Earliest Completion First (ECF) admission for one
/// ready bulk regular candidate against all live non-stale regular peers
/// (RFC Section 15.1).
///
/// A non-ready faster peer participates only when it has an active carrier
/// custody liveness clock (`custody_outstanding_bytes > 0` and
/// `custody_progress_at.is_some()`) and has not exceeded its recovery interval
/// (`Stalled`). Elapsed silence beyond `min_rtt` ages the reference's ETA
/// linearly and produces an exact finite `crossing_deadline`, guaranteeing
/// deadlock-free failover without polling.
pub(crate) fn bulk_ecf_candidate_decision<'a>(
    candidate: BulkEcfPeer,
    candidate_payload_bytes: usize,
    peers: impl IntoIterator<Item = &'a BulkEcfPeer>,
    staged_backlog_bytes: u64,
    lane: TrafficClass,
    mux_limits: MuxLimits,
    now: Instant,
) -> BulkEcfDecision {
    if !lane.is_bulk()
        || candidate_payload_bytes == 0
        || candidate
            .candidate_rate_expires_at
            .is_some_and(|at| at <= now)
    {
        return BulkEcfDecision::default();
    }
    let mut next_change = candidate.candidate_rate_expires_at;
    let priced = candidate.pricing_snapshot(now, &mut next_change);
    let price_offer = |priced| {
        if candidate.candidate_has_measured_rate {
            ecf_marginal_completion_ms(
                priced,
                lane,
                candidate_payload_bytes,
                candidate.custody_min_rtt,
            )
        } else {
            // A path that can suppress another must price the same quantum
            // in either role. Its floor cannot exceed its own marginal price,
            // so every ready-to-ready suppression follows a strictly lower
            // price. Only a non-reference probe needs protection against the
            // apparent reduction in loss cost when its native budget clips q.
            let floor_quantum = if candidate.has_bulk_rate_evidence {
                candidate_payload_bytes
            } else {
                reliable_bulk_carrier_feed_quantum_bytes(mux_limits).max(candidate_payload_bytes)
            };
            ecf_latency_floor_ms(priced, lane, floor_quantum)
        }
    };
    let Some(candidate_eta_ms) = price_offer(priced) else {
        return BulkEcfDecision::default();
    };
    if !candidate_eta_ms.is_finite() {
        return BulkEcfDecision::default();
    }

    struct Reference<'a> {
        peer: &'a BulkEcfPeer,
        base_ms: f64,
        silence_ms: f64,
        eta_ms: f64,
        grace: Duration,
    }

    // Consume this decision's observation once. An input leaves the
    // faster set on evidence expiry, a custody lapse, or when continued
    // silence makes its completion no better than the candidate's.
    let mut best: Option<Reference<'_>> = None;
    let mut sum_faster_rate_bps = 0.0;
    let mut sum_faster_bdp_bytes = 0u64;
    // Only a reference whose price is still flat can pass a rising one.
    // Keep its end of grace, with no end for an already ready peer.
    let mut flat = SmallVec::<[(f64, Option<Instant>); 4]>::new();
    for peer in peers {
        if !peer.has_bulk_rate_evidence
            || peer.candidate_rate_expires_at.is_some_and(|at| at <= now)
        {
            continue;
        }
        let has_active_custody =
            peer.custody_outstanding_bytes > 0 && peer.custody_progress_at.is_some();
        if !peer.is_ready && !has_active_custody {
            // Never allow an unmonitored non-ready peer without a finite
            // liveness clock to suppress a ready candidate.
            continue;
        }
        let srtt_raw = peer.snapshot.peer_timing().srtt_ms();
        if !srtt_raw.is_finite() {
            continue;
        }
        let srtt_ms = srtt_raw.max(1.0);
        let grace = peer
            .custody_min_rtt
            .or_else(|| Duration::try_from_secs_f64(srtt_ms / 1000.0).ok())
            .unwrap_or(ECF_MIN_WAKE_STEP)
            .max(ECF_MIN_WAKE_STEP);
        let recovery_interval = peer_pto_from_snapshot(Some(peer.snapshot));
        let (silence_ms, lapses_at) = if has_active_custody {
            let progress_at = peer.custody_progress_at.expect("checked Some");
            let lapses_at = progress_at.checked_add(recovery_interval);
            if lapses_at.is_some_and(|deadline| now >= deadline) {
                // Carrier custody has already lapsed (Stalled); exclude even
                // if the peer's writer appears idle so it cannot livelock ECF.
                continue;
            }
            let silence = if !peer.is_ready {
                now.saturating_duration_since(progress_at)
                    .saturating_sub(grace)
                    .as_secs_f64()
                    * 1000.0
            } else {
                0.0
            };
            (silence, lapses_at)
        } else {
            (0.0, None)
        };
        let Some(base_ms) = ecf_marginal_completion_ms(
            peer.pricing_snapshot(now, &mut next_change),
            lane,
            candidate_payload_bytes,
            peer.custody_min_rtt,
        ) else {
            continue;
        };
        if !base_ms.is_finite() {
            continue;
        }
        let eta_ms = base_ms + silence_ms;
        if eta_ms >= candidate_eta_ms {
            continue;
        }
        let rate = effective_path_rate_bps(peer.snapshot, lane).max(1.0);
        sum_faster_rate_bps += rate;
        sum_faster_bdp_bytes =
            sum_faster_bdp_bytes.saturating_add(bulk_rate_bdp_bytes(rate, srtt_ms));
        let exit_at = if peer.is_ready {
            None
        } else {
            Duration::try_from_secs_f64((candidate_eta_ms - base_ms) / 1000.0)
                .ok()
                .and_then(|gap| {
                    peer.custody_progress_at?
                        .checked_add(grace.saturating_add(gap))
                })
        };
        next_change = [
            next_change,
            peer.candidate_rate_expires_at,
            lapses_at,
            exit_at,
        ]
        .into_iter()
        .flatten()
        .min();

        if peer.is_ready {
            flat.push((base_ms, None));
        } else if let Some(until) = peer.custody_progress_at.and_then(|t| t.checked_add(grace))
            && until > now
        {
            flat.push((base_ms, Some(until)));
        }
        if best.as_ref().is_none_or(|current| eta_ms < current.eta_ms) {
            best = Some(Reference {
                peer,
                base_ms,
                silence_ms,
                eta_ms,
                grace,
            });
        }
    }
    let Some(best_ref) = best else {
        return BulkEcfDecision::default();
    };
    let best_ref_timing = best_ref.peer.snapshot.peer_timing();
    let candidate_timing = candidate.snapshot.peer_timing();
    // Require a clear margin of at least one fast one-way propagation time (or
    // faster-peer RTT variation) beyond the candidate's own RTT variation
    // already included in `candidate_eta_ms`, so transient jitter bursts on a
    // clean equal-RTT sibling path cannot eat the hysteresis margin and cause
    // false ECF suppression on low staged backlog.
    let best_ref_hysteresis_ms = best_ref_timing
        .rttvar_ms()
        .max(best_ref_timing.srtt_ms().max(1.0) / 2.0)
        + candidate_timing.rttvar_ms().max(0.0);
    // Bound the queued follow-up backlog lookahead by a scale-invariant
    // horizon: at least the scheduling horizon (2 MiB by default),
    // two aggregate faster-peer BDPs (one BBR startup pipe), and — when the
    // candidate has a settled rate measurement — one candidate one-way BDP
    // (`R_cand * (SRTT_cand / 2)`), capped by the stream reorder envelope.
    // Using the candidate's own one-way BDP weights the cross-path horizon by
    // `R_cand / sum_faster_rate`: high-bandwidth higher-RTT peers (e.g.
    // 1 Gbps / 100 ms alongside 1 Gbps / 10 ms) aggregate cleanly at any link
    // scale, while slow high-RTT peers (e.g. 20 Mbps / 200 ms behind
    // 150 Mbps / 40 ms) do not cancel `SRTT_cand / 2` out of the ECF test.
    let reorder_envelope = bulk_reorder_window_bytes(candidate_payload_bytes, mux_limits) as u64;
    let scheduling_horizon =
        bulk_scheduling_horizon_bytes(candidate_payload_bytes, mux_limits) as u64;
    let candidate_one_way_bdp_bytes = if candidate.candidate_has_measured_rate {
        let candidate_rate_bps = effective_path_rate_bps(candidate.snapshot, lane).max(1.0);
        bulk_rate_bdp_bytes(
            candidate_rate_bps,
            candidate_timing.srtt_ms().max(1.0) / 2.0,
        )
    } else {
        0
    };
    let ecf_backlog_horizon = scheduling_horizon
        .max(sum_faster_bdp_bytes.saturating_mul(2))
        .max(candidate_one_way_bdp_bytes)
        .min(reorder_envelope);
    let followup_bytes = staged_backlog_bytes
        .min(ecf_backlog_horizon)
        .saturating_sub(candidate_payload_bytes as u64);
    let backlog_drain_ms = (followup_bytes as f64) * 8.0 / sum_faster_rate_bps.max(1.0) * 1000.0;
    let t_fast_base_ms = best_ref.base_ms + backlog_drain_ms + best_ref_hysteresis_ms;

    let t_fast_now_ms = t_fast_base_ms + best_ref.silence_ms;
    if candidate_eta_ms <= t_fast_now_ms {
        return BulkEcfDecision::default();
    }

    let backlog_gap_ms = (candidate_eta_ms
        - (best_ref.base_ms + best_ref.silence_ms + best_ref_hysteresis_ms))
        .max(0.0);
    let required_followup = ((backlog_gap_ms / 1000.0) * sum_faster_rate_bps.max(1.0) / 8.0).ceil();
    let unblock_backlog_bytes = if required_followup.is_finite() {
        let needed_followup = required_followup.clamp(0.0, u64::MAX as f64) as u64;
        let needed_total = (candidate_payload_bytes as u64)
            .saturating_add(needed_followup)
            .max(staged_backlog_bytes.saturating_add(1));
        (needed_total <= ecf_backlog_horizon).then_some(needed_total)
    } else {
        None
    };

    let min_wake = now.checked_add(ECF_MIN_WAKE_STEP).unwrap_or(now);
    let crossing = if best_ref.peer.is_ready {
        // A local failure after this comparison cannot turn the planned
        // winner into an indefinite reason to park a ready writer.
        now.checked_add(best_ref.grace)
    } else {
        Duration::try_from_secs_f64(((candidate_eta_ms - t_fast_base_ms) / 1000.0).max(0.0))
            .ok()
            .and_then(|gap| {
                best_ref
                    .peer
                    .custody_progress_at?
                    .checked_add(best_ref.grace.saturating_add(gap))
            })
    };
    // The margin belongs to the winning peer. It can change before
    // either peer leaves the faster set. After both start aging their
    // slopes are identical, so there is no later crossover between them.
    if !best_ref.peer.is_ready
        && let Some(start) = best_ref
            .peer
            .custody_progress_at
            .and_then(|t| t.checked_add(best_ref.grace))
    {
        for (price, until) in flat {
            if let Ok(delta) = Duration::try_from_secs_f64((price - best_ref.base_ms) / 1000.0)
                && let Some(at) = start.checked_add(delta)
                && until.is_none_or(|end| at < end)
            {
                next_change = Some(next_change.map_or(at, |prior| prior.min(at)));
            }
        }
    }
    let Some(deadline) = crossing.into_iter().chain(next_change).min() else {
        // No representable wake means no authority to suppress service.
        return BulkEcfDecision::default();
    };
    let crossing_deadline = Some(deadline.max(min_wake));

    // A withheld sender may deprive its own clock of feedback. Ask
    // whether native timing alone could erase the rejection, holding the
    // reference, backlog and *loss fraction* fixed. The same timing pair
    // prices propagation and recovery. Remove candidate variation from
    // both sides. The hypothetical floor never authorizes an assignment.
    let refresh_idle_rtt = priced.underlay == crate::protocol::UnderlayProtocol::Udp
        && candidate_timing.is_observed()
        && candidate.custody_min_rtt.is_some_and(|minimum| {
            let min_ms = minimum.as_secs_f64() * 1000.0;
            if minimum.is_zero() || min_ms >= candidate_timing.srtt_ms() {
                return false;
            }
            let mut floor = priced;
            floor.set_timing(crate::model::timing::PathTiming::startup(min_ms, 0.0));
            price_offer(floor)
                .is_some_and(|eta| eta + candidate_timing.rttvar_ms().max(0.0) <= t_fast_now_ms)
        });
    BulkEcfDecision {
        suppressed: true,
        refresh_idle_rtt,
        crossing_deadline,
        unblock_backlog_bytes,
    }
}

/// Structural/configured resource admission for one ordinary Product action.
///
/// Numeric completion inference is deliberately absent. It may rank this
/// action, but only exact `W/P/E` authority may reject its Product extent.
pub(crate) fn bulk_product_candidate_resource_suppression(
    check: BulkProductResourceCheck,
) -> Option<&'static str> {
    if !bulk_candidate_within_original_data_assignment_windows(check) {
        return Some("inflight_limit");
    }
    if !bulk_candidate_within_stream_product_resource(
        check.candidate_snapshot,
        check.payload_bytes,
        check.mux_limits,
        check.stream_ordering_debt_bytes,
    ) {
        return Some("reorder_budget");
    }
    None
}

fn bulk_additional_path_completion_suppression(
    check: BulkAdmissionCheck,
    completion_backlog_bytes: u64,
    fresh_completion_rate: bool,
) -> Option<&'static str> {
    if check.position != BulkCandidatePosition::AdditionalPath {
        return None;
    }
    if !fresh_completion_rate {
        return None;
    }
    // For a full bulk backlog, compare the candidate with the leading path
    // draining the lower ordered tail, not only with its next quantum. This is the ECF
    // completion boundary: a candidate that finishes before those earlier bytes
    // adds capacity without extending the receive hole. A clear/small frontier
    // retains the strict next-quantum rule.
    // The leading ETA already includes its command queue and, for QUIC, native
    // carrier flight. Subtract those overlapping views from the product tail
    // before adding backlog transmission time.
    let lead_modeled_debt_bytes = check
        .best_snapshot
        .queue_bytes
        .saturating_add(check.best_snapshot.data_level_queue_bytes)
        .saturating_add(check.best_snapshot.bytes_in_flight);
    let reference_followup_bytes = completion_backlog_bytes
        .saturating_sub(lead_modeled_debt_bytes)
        .max(check.payload_bytes as u64);
    let lead_completion_eta_ms =
        check.best_eta_ms + bulk_bytes_tx_ms(check.best_snapshot, reference_followup_bytes);
    if check.candidate_eta_ms > lead_completion_eta_ms {
        return Some("ecf_no_completion_gain");
    }
    None
}

#[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
pub(crate) fn bulk_completion_horizon_ms(
    best_snapshot: PathSnapshot,
    best_eta_ms: f64,
    candidate_snapshot: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
) -> f64 {
    bulk_completion_horizon_ms_with_ordering_debt(
        best_snapshot,
        best_eta_ms,
        candidate_snapshot,
        payload_bytes,
        mux_limits,
        0,
    )
}

pub(crate) fn bulk_completion_horizon_ms_with_ordering_debt(
    best_snapshot: PathSnapshot,
    best_eta_ms: f64,
    candidate_snapshot: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    stream_ordering_debt_bytes: u64,
) -> f64 {
    let best_payload_tx_ms = bulk_payload_tx_ms(best_snapshot, payload_bytes);
    let absorption_ms = bulk_reorder_absorption_ms(
        best_snapshot,
        candidate_snapshot,
        payload_bytes,
        mux_limits,
        stream_ordering_debt_bytes,
    );
    best_eta_ms.max(0.0) + best_payload_tx_ms + absorption_ms
}

fn bulk_candidate_within_original_data_assignment_windows(check: BulkProductResourceCheck) -> bool {
    let authority = bulk_original_data_assignment_authority(
        check.candidate_snapshot,
        check.payload_bytes,
        check.mux_limits,
        check.position,
        check.product_assignment_qualified,
    );
    authority.has_headroom(bulk_scheduler_inflight_debt_bytes(
        check.candidate_snapshot,
        check.position,
    ))
}

/// Whether one exact output retains Product authority for another OriginalData
/// assignment. The assignment may overshoot by the already-sized command
/// quantum; the next decision observes the incremented debt and stops.
///
/// Native packet flight is intentionally absent. This is Product authority
/// only.
pub(crate) fn original_data_assignment_has_product_headroom(candidate: PathSnapshot) -> bool {
    candidate.data_level_limit_bytes > 0
        && candidate.data_level_bytes_in_flight < candidate.data_level_limit_bytes
}

/// Whether the exact contiguous-frontier carrier can accept another original
/// data quantum without installing a second congestion controller.
///
/// Every underlay independently requires unique Product debt below `P`.
pub(crate) fn bulk_contiguous_frontier_can_accept_enqueue(
    candidate: PathSnapshot,
    _payload_bytes: usize,
    _mux_limits: MuxLimits,
) -> bool {
    original_data_assignment_has_product_headroom(candidate)
}

#[cfg_attr(not(any(test, feature = "lab-diagnostics")), allow(dead_code))]
fn bulk_product_inflight_limit_bytes(
    candidate: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    position: BulkCandidatePosition,
    product_assignment_qualified: bool,
) -> u64 {
    bulk_original_data_assignment_authority(
        candidate,
        payload_bytes,
        mux_limits,
        position,
        product_assignment_qualified,
    )
    .assignment_limit_bytes
}

fn bulk_reorder_absorption_ms(
    best: PathSnapshot,
    candidate: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    stream_ordering_debt_bytes: u64,
) -> f64 {
    let budget = bulk_effective_reorder_budget_bytes(candidate, payload_bytes, mux_limits);
    let committed = bulk_total_reorder_debt_bytes(
        candidate,
        BulkCandidatePosition::AdditionalPath,
        stream_ordering_debt_bytes,
    )
    .saturating_add(payload_bytes as u64);
    let remaining = budget.saturating_sub(committed);
    remaining as f64 * 8.0 / bulk_effective_rate_bps(best) * 1000.0
}

fn bulk_scheduler_inflight_debt_bytes(
    candidate: PathSnapshot,
    _position: BulkCandidatePosition,
) -> u64 {
    bulk_assigned_product_debt_bytes(candidate)
}

fn bulk_assigned_product_debt_bytes(candidate: PathSnapshot) -> u64 {
    // This is exact per-flow unique data awaiting a Product Data ACK. The
    // carrier queue is shared native state (and can contain other flows); it
    // remains geometry/diagnostics while actual writer reservation owns native
    // admission.
    candidate.data_level_bytes_in_flight
}

fn bulk_product_reorder_debt_bytes(candidate: PathSnapshot) -> u64 {
    // Reorder debt is unique assigned Product data awaiting a Data ACK.
    // Native packet flight is a separate, renewable transport view and must
    // never stand in for Product debt when the exact Product value is zero.
    candidate.data_level_bytes_in_flight
}

fn bulk_total_reorder_debt_bytes(
    candidate: PathSnapshot,
    position: BulkCandidatePosition,
    stream_ordering_debt_bytes: u64,
) -> u64 {
    let path_debt = match position {
        BulkCandidatePosition::FirstPath | BulkCandidatePosition::ContiguousFrontier => 0,
        BulkCandidatePosition::AdditionalPath => bulk_product_reorder_debt_bytes(candidate),
    };
    path_debt.saturating_add(stream_ordering_debt_bytes)
}

fn bulk_payload_tx_ms(snapshot: PathSnapshot, payload_bytes: usize) -> f64 {
    bulk_bytes_tx_ms(snapshot, payload_bytes as u64)
}

fn bulk_bytes_tx_ms(snapshot: PathSnapshot, bytes: u64) -> f64 {
    bytes as f64 * 8.0 / bulk_effective_rate_bps(snapshot) * 1000.0
}

fn bulk_effective_rate_bps(snapshot: PathSnapshot) -> f64 {
    snapshot
        .delivery_rate_bps
        .max(snapshot.product_progress_rate_bps.unwrap_or(0.0))
        .max(1.0)
}

fn bulk_effective_reorder_budget_bytes(
    candidate: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
) -> u64 {
    let budget = bulk_reorder_budget_bytes(candidate, payload_bytes, mux_limits);
    (budget as f64 * candidate.confidence.clamp(0.0, 1.0)).ceil() as u64
}

fn bulk_reorder_budget_bytes(
    candidate: PathSnapshot,
    payload_bytes: usize,
    mux_limits: MuxLimits,
) -> u64 {
    let adaptive_budget =
        bulk_pipe_window_bytes(bulk_path_bdp_bytes(candidate)).max(payload_bytes as u64);
    adaptive_budget.min(mux_limits.max_reorder_bytes as u64)
}

fn bulk_path_bdp_bytes(candidate: PathSnapshot) -> u64 {
    let rate = bulk_effective_rate_bps(candidate);
    bulk_rate_bdp_bytes(rate, candidate.peer_timing().srtt_ms())
}

#[cfg(test)]
pub(crate) fn bulk_candidate_pipe_bytes(candidate: PathSnapshot) -> u64 {
    bulk_pipe_window_bytes(bulk_path_bdp_bytes(candidate))
}

fn bulk_rate_bdp_bytes(rate_bps: f64, srtt_ms: f64) -> u64 {
    let rate_bps = rate_bps.max(1.0);
    (rate_bps / 8.0 * srtt_ms.max(1.0) / 1000.0).ceil() as u64
}

fn bulk_pipe_window_bytes(bdp_bytes: u64) -> u64 {
    ((bdp_bytes as f64) * RELIABLE_PIPE_WINDOW_BDPS).ceil() as u64
}

#[cfg(test)]
#[path = "tests_admission.rs"]
mod tests;
