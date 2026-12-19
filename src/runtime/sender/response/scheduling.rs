//! Response path scheduling above independent carrier controllers.
//!
//! TCP and QUIC decide congestion and recovery below this layer. This module
//! selects among paths that can currently accept data, using connection-level
//! flight, completion time, peer backup preference, and reorder limits.

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::admission::{
    BulkCandidatePosition, BulkEcfPeer, BulkEcfSuppression, BulkProductResourceCheck,
    ReliableDataAckFrontierState, bulk_contiguous_frontier_can_accept_enqueue,
    bulk_ecf_candidate_decision, bulk_product_candidate_resource_suppression,
    original_data_assignment_has_product_headroom, unqualified_native_single_rtt_quantum_bytes,
};
use crate::model::path::carrier_path_key_order;
use crate::model::product_qualification::{
    FrontierCapPeerObservation, unqualified_frontier_flight_cap_bytes,
};
#[cfg(test)]
use crate::model::response::CarrierPathFlightDebt;
use crate::mux::MuxLimits;
use crate::protocol::Frame;
use crate::runtime::sender::response::ResponseOutputIdentity;
use crate::runtime::sender::{CarrierEmitMode, RelaySendCause};
use crate::runtime::stream::response::{
    ResponseAcquisitionOutputId, ResponseDebtProjection, ResponseSenderPathTarget,
};
use crate::scheduler::{self, TrafficClass};
use smallvec::SmallVec;
use std::time::Instant;

/// Context supplied by the response sender for Earliest Completion First (ECF)
/// bulk admission and deadlock-free custody silence aging (RFC Section 15.1).
#[derive(Debug, Clone, Copy)]
pub(super) struct ResponseEcfContext {
    pub(super) staged_backlog_bytes: u64,
    pub(super) now: Instant,
}

/// Selects the path for the next unique connection-data range.
///
/// Backup is a peer preference, not an attachment role: a backup path is used
/// only when no regular path is currently schedulable. Exact target identity is
/// revalidated by the response binding before the carrier command is published.
pub(super) struct ResponseDataPathSelection {
    pub(super) target: ResponseSenderPathTarget,
    pub(super) payload_bytes: usize,
    pub(super) position: BulkCandidatePosition,
    pub(super) guard1_capped: bool,
}

#[cfg(test)]
pub(super) fn select_response_data_path(
    targets: &[ResponseSenderPathTarget],
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    lower_flights: &[CarrierPathFlightDebt],
    connection_ordering_debt_bytes: usize,
) -> Option<ResponseSenderPathTarget> {
    select_response_data_path_at_frontier(
        targets,
        lane,
        payload_bytes,
        mux_limits,
        lower_flights,
        connection_ordering_debt_bytes,
        ReliableDataAckFrontierState::Live,
    )
}

#[cfg(test)]
pub(super) fn select_response_data_path_at_frontier(
    targets: &[ResponseSenderPathTarget],
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    lower_flights: &[CarrierPathFlightDebt],
    connection_ordering_debt_bytes: usize,
    frontier_state: ReliableDataAckFrontierState,
) -> Option<ResponseSenderPathTarget> {
    select_response_data_path_with_payload(
        targets,
        lane,
        payload_bytes,
        mux_limits,
        lower_flights,
        connection_ordering_debt_bytes,
        frontier_state,
    )
    .map(|selection| selection.target)
}

#[cfg(test)]
pub(super) fn select_response_data_path_with_payload(
    targets: &[ResponseSenderPathTarget],
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    lower_flights: &[CarrierPathFlightDebt],
    connection_ordering_debt_bytes: usize,
    frontier_state: ReliableDataAckFrontierState,
) -> Option<ResponseDataPathSelection> {
    let projection = ResponseDebtProjection::from_ordered_debts(targets.to_vec(), lower_flights);
    select_response_data_path_with_projection(
        lane,
        payload_bytes,
        mux_limits,
        &projection,
        connection_ordering_debt_bytes,
        frontier_state,
    )
}

#[cfg(test)]
pub(super) fn select_response_data_path_with_projection(
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    debt_projection: &ResponseDebtProjection,
    connection_ordering_debt_bytes: usize,
    frontier_state: ReliableDataAckFrontierState,
) -> Option<ResponseDataPathSelection> {
    let mut ecf_suppression = None;
    select_response_data_path_with_service(
        lane,
        payload_bytes,
        mux_limits,
        debt_projection,
        connection_ordering_debt_bytes,
        frontier_state,
        ResponseOriginalService::Queued,
        ResponseEcfContext {
            staged_backlog_bytes: payload_bytes as u64,
            now: Instant::now(),
        },
        None,
        &mut ecf_suppression,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn select_response_data_path_with_ecf(
    targets: &[ResponseSenderPathTarget],
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    lower_flights: &[CarrierPathFlightDebt],
    connection_ordering_debt_bytes: usize,
    frontier_state: ReliableDataAckFrontierState,
    ecf: ResponseEcfContext,
    ecf_wake_deadline: &mut Option<Instant>,
) -> Option<ResponseDataPathSelection> {
    let projection = ResponseDebtProjection::from_ordered_debts(targets.to_vec(), lower_flights);
    let mut suppression = None;
    let selected = select_response_data_path_with_service(
        lane,
        payload_bytes,
        mux_limits,
        &projection,
        connection_ordering_debt_bytes,
        frontier_state,
        ResponseOriginalService::Queued,
        ecf,
        None,
        &mut suppression,
    );
    *ecf_wake_deadline = suppression.map(|s| s.wake_deadline);
    selected
}

#[allow(clippy::too_many_arguments)]
pub(super) fn select_prepared_response_data_path(
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    debt_projection: &ResponseDebtProjection,
    connection_ordering_debt_bytes: usize,
    frontier_state: ReliableDataAckFrontierState,
    ready: &[ResponseAcquisitionOutputId],
    ecf: ResponseEcfContext,
    invoking_writer: ResponseAcquisitionOutputId,
    ecf_suppression: &mut Option<BulkEcfSuppression>,
) -> Option<ResponseDataPathSelection> {
    select_response_data_path_with_service(
        lane,
        payload_bytes,
        mux_limits,
        debt_projection,
        connection_ordering_debt_bytes,
        frontier_state,
        ResponseOriginalService::Prepared(ready),
        ecf,
        Some(invoking_writer),
        ecf_suppression,
    )
}

#[derive(Clone, Copy)]
enum ResponseOriginalService<'a> {
    #[cfg(test)]
    Queued,
    Prepared(&'a [ResponseAcquisitionOutputId]),
}

#[allow(clippy::too_many_arguments)]
fn select_response_data_path_with_service(
    lane: TrafficClass,
    payload_bytes: usize,
    mux_limits: MuxLimits,
    debt_projection: &ResponseDebtProjection,
    connection_ordering_debt_bytes: usize,
    frontier_state: ReliableDataAckFrontierState,
    service: ResponseOriginalService<'_>,
    ecf: ResponseEcfContext,
    invoking_writer: Option<ResponseAcquisitionOutputId>,
    ecf_suppression_out: &mut Option<BulkEcfSuppression>,
) -> Option<ResponseDataPathSelection> {
    *ecf_suppression_out = None;
    let targets = debt_projection.targets();
    let nonstale_live_paths = targets
        .iter()
        .filter(|target| {
            target.product_admission_active
                && !target.observation.stale_for_original_data
                && scheduler::path_is_schedulable(target.observation.snapshot, lane)
        })
        .take(2)
        .count();
    let has_nonstale_live_path = nonstale_live_paths > 0;
    let single_live_path = if has_nonstale_live_path {
        nonstale_live_paths == 1
    } else {
        targets
            .iter()
            .filter(|target| {
                target.product_admission_active
                    && scheduler::path_is_schedulable(target.observation.snapshot, lane)
            })
            .take(2)
            .count()
            == 1
    };
    // Per RFC Section 15.1, multipath HOL-avoidance Guard 1 (unqualified native
    // 1-RTT quantum sizing) applies only when multiple live non-stale regular
    // outputs exist; a lone regular QUIC output with an attached backup output
    // must not throttle or spill ordinary bulk traffic onto backup.
    let single_live_regular_path = targets
        .iter()
        .filter(|target| {
            target.product_admission_active
                && !target.observation.stale_for_original_data
                && !scheduler::path_is_backup(target.observation.snapshot)
                && !target.observation.snapshot.policy.expensive
                && scheduler::path_is_schedulable(target.observation.snapshot, lane)
        })
        .take(2)
        .count()
        <= 1;
    let connection_window = u64::try_from(mux_limits.max_reorder_bytes)
        .unwrap_or(u64::MAX)
        .min(mux_limits.max_stream_window_bytes);
    let connection_flight = u64::try_from(connection_ordering_debt_bytes).unwrap_or(u64::MAX);
    let connection_credit = connection_window.saturating_sub(connection_flight);
    if connection_credit == 0 {
        return None;
    }
    // Premise of the unqualified-frontier floor cap (RFC Section 15.1),
    // evaluated once for this placement decision.
    let has_qualified_regular_peer = lane.is_bulk()
        && targets.iter().any(|target| {
            FrontierCapPeerObservation {
                admission_active: target.product_admission_active,
                stale_for_original_data: target.observation.stale_for_original_data,
                product_assignment_qualified: target.observation.product_assignment_qualified,
                backup: scheduler::path_is_backup(target.observation.snapshot),
                expensive: target.observation.snapshot.policy.expensive,
                schedulable: scheduler::path_is_schedulable(target.observation.snapshot, lane),
            }
            .is_qualified_regular_peer()
        });
    let min_observed_regular_srtt_ms = if lane.is_bulk() {
        targets
            .iter()
            .filter(|target| {
                target.product_admission_active
                    && !target.observation.stale_for_original_data
                    && !scheduler::path_is_backup(target.observation.snapshot)
                    && !target.observation.snapshot.policy.expensive
                    && scheduler::path_is_schedulable(target.observation.snapshot, lane)
            })
            .map(|target| target.observation.snapshot.peer_timing())
            .filter(|timing| timing.is_observed())
            .map(|timing| timing.srtt_ms())
            .filter(|srtt| srtt.is_finite() && *srtt > 0.0)
            .reduce(f64::min)
    } else {
        None
    };
    let bulk_quantum_bytes =
        crate::model::capacity::reliable_bulk_carrier_feed_quantum_bytes(mux_limits) as u64;
    let lower_owner = debt_projection.oldest_owner();
    let target_writer_ready = |target: &ResponseSenderPathTarget| match service {
        #[cfg(test)]
        ResponseOriginalService::Queued => target.can_enqueue_stream_data(lane),
        ResponseOriginalService::Prepared(ready) => {
            ready.contains(&ResponseAcquisitionOutputId::from(target))
        }
    };
    let select = |allow_backup: bool,
                  allow_stale: bool|
     -> (
        Option<ResponseDataPathSelection>,
        bool,
        Option<BulkEcfSuppression>,
    ) {
        let candidates = targets
            .iter()
            .enumerate()
            .filter(|(_, target)| allow_stale || !target.observation.stale_for_original_data)
            .filter(|(_, target)| target.product_admission_active)
            .filter(|(_, target)| target_writer_ready(target))
            // Registration follows the carrier's TCP/QUIC establishment and
            // authenticated PATH_JOIN/SESSION_READY exchange. That is the
            // MPTUN equivalent of an established MPTCP subflow; a second
            // product-stream challenge must not delay data placement.
            .filter(|(_, target)| {
                allow_backup || !scheduler::path_is_backup(target.observation.snapshot)
            })
            .filter_map(|(target_index, target)| {
                let snapshot = response_completion_snapshot(target);
                let base_payload_bytes =
                    payload_bytes.min(usize::try_from(connection_credit).unwrap_or(usize::MAX));
                if base_payload_bytes == 0 {
                    return None;
                }
                let self_timing = snapshot.peer_timing();
                let has_faster_observed_regular_peer = self_timing.is_observed()
                    && min_observed_regular_srtt_ms
                        .is_some_and(|min_srtt| min_srtt * 1.25 < self_timing.srtt_ms());
                let native_flight_bytes = match snapshot.underlay {
                    crate::protocol::UnderlayProtocol::Udp => {
                        let outstanding = target.observation.custody.outstanding_bytes;
                        let include_physical_bif = has_faster_observed_regular_peer
                            || snapshot.carrier_loss_rate.is_some_and(|rate| rate > 0.0);
                        let physical_flight = if include_physical_bif {
                            outstanding.max(snapshot.bytes_in_flight)
                        } else {
                            outstanding
                        };
                        (target.observation.custody.progress_at.is_some()
                            || physical_flight > 0
                            || snapshot.queue_bytes > 0)
                            .then_some(physical_flight.saturating_add(snapshot.queue_bytes))
                    }
                    crate::protocol::UnderlayProtocol::Tcp => Some(
                        target
                            .observation
                            .custody
                            .outstanding_bytes
                            .saturating_add(snapshot.queue_bytes),
                    ),
                };
                let unqualified_rtt_quantum = unqualified_native_single_rtt_quantum_bytes(
                    snapshot,
                    target.observation.original_data_in_flight_bytes,
                    native_flight_bytes,
                    target.observation.original_data_acked_bytes,
                    base_payload_bytes,
                    single_live_regular_path,
                    lane,
                    target.observation.product_assignment_qualified,
                    has_faster_observed_regular_peer,
                    target.observation.has_sustained_tcp_peer_rate,
                    mux_limits,
                );
                let target_payload_bytes =
                    unqualified_rtt_quantum.map_or(base_payload_bytes, |q| q.payload_bytes);
                let guard1_capped = unqualified_rtt_quantum.is_some_and(|q| q.guard1_ramp_limited);
                let score = scheduler::score_path(snapshot, lane, target_payload_bytes)?;
                let exact_other_path_debt =
                    debt_projection.exact_other_path_debt_bytes(target_index)?;
                let external_flight = response_external_ordering_debt_bytes(
                    target,
                    exact_other_path_debt,
                    connection_ordering_debt_bytes,
                );
                Some((
                    target_index,
                    target,
                    snapshot,
                    score.eta_ms,
                    external_flight,
                    target_payload_bytes,
                    unqualified_rtt_quantum.is_none(),
                    guard1_capped,
                ))
            })
            .collect::<SmallVec<[_; 16]>>();
        // Queue readiness decides where the next frame may be published, but
        // it does not change which live path owns the lower Data Sequence
        // range. Keep that owner as the advisory completion reference while
        // its carrier queue drains.
        let lower_owner_reference = lower_owner
            .and_then(|(owner_key, owner_incarnation)| {
                targets.iter().find(|target| {
                    target.observation.key == owner_key
                        && target.observation.incarnation == owner_incarnation
                        && (allow_stale || !target.observation.stale_for_original_data)
                })
            })
            .and_then(|target| {
                let snapshot = response_completion_snapshot(target);
                let score = scheduler::score_path(snapshot, lane, payload_bytes)?;
                Some((target, snapshot, score.eta_ms))
            });
        #[cfg(feature = "lab-diagnostics")]
        let lower_owner_live = lower_owner_reference.is_some();
        let Some(lead) = lower_owner_reference.or_else(|| {
            candidates
                .iter()
                .min_by(|left, right| {
                    left.3.total_cmp(&right.3).then_with(|| {
                        carrier_path_key_order(left.1.observation.key, right.1.observation.key)
                    })
                })
                .map(|candidate| (candidate.1, candidate.2, candidate.3))
        }) else {
            return (None, false, None);
        };
        let lead_key = lead.0.observation.key;
        #[cfg(feature = "lab-diagnostics")]
        let lead_eta_ms = lead.2;
        // First evaluate structural Product/native admission for every ready
        // candidate so ECF knows which regular peers can actually accept work
        // in this turn versus those that are Product- or writer-blocked.
        let mut structurally_admitted = SmallVec::<[_; 16]>::new();
        for &(
            target_index,
            target,
            snapshot,
            eta_ms,
            external_flight,
            target_payload_bytes,
            unqualified_rtt_capped,
            guard1_capped,
        ) in &candidates
        {
            let key = target.observation.key;
            let owns_lower_frontier = lower_owner == Some((key, target.observation.incarnation));
            let unqualified_frontier_cap = unqualified_frontier_flight_cap_bytes(
                lane,
                target.observation.product_assignment_qualified,
                has_qualified_regular_peer,
                mux_limits,
            );
            let position = if owns_lower_frontier
                && frontier_state.owner_has_live_contiguous_frontier()
                && unqualified_frontier_cap.is_none()
            {
                BulkCandidatePosition::ContiguousFrontier
            } else if lower_owner.is_none() && key == lead_key && unqualified_frontier_cap.is_none()
            {
                BulkCandidatePosition::FirstPath
            } else {
                BulkCandidatePosition::AdditionalPath
            };
            let original_flight_after_quantum = target
                .observation
                .original_data_in_flight_bytes
                .saturating_add(target_payload_bytes as u64);
            let exceeds_unqualified_frontier_cap = unqualified_frontier_cap
                .is_some_and(|cap_bytes| original_flight_after_quantum > cap_bytes);
            let admission_check = BulkProductResourceCheck {
                candidate_snapshot: snapshot,
                payload_bytes: target_payload_bytes,
                mux_limits,
                position,
                stream_ordering_debt_bytes: external_flight,
                product_assignment_qualified: target.observation.product_assignment_qualified,
            };
            let uses_contiguous_work_conserving_gate = single_live_path
                && position != BulkCandidatePosition::AdditionalPath
                && snapshot.active_latency_sensitive_flows == 0;
            let suppression = if !original_data_assignment_has_product_headroom(snapshot) {
                Some("product_window")
            } else if lane.is_latency_sensitive() {
                None
            } else if unqualified_rtt_capped {
                Some("unqualified_native_rtt_cap")
            } else if uses_contiguous_work_conserving_gate {
                (!bulk_contiguous_frontier_can_accept_enqueue(
                    snapshot,
                    target_payload_bytes,
                    mux_limits,
                ))
                .then_some("carrier_enqueue_limit")
            } else if exceeds_unqualified_frontier_cap {
                Some("unqualified_frontier_cap")
            } else {
                bulk_product_candidate_resource_suppression(admission_check)
            };
            structurally_admitted.push((
                target_index,
                target,
                snapshot,
                eta_ms,
                external_flight,
                target_payload_bytes,
                position,
                suppression,
                guard1_capped,
            ));
        }

        let apply_ecf =
            !allow_backup && !allow_stale && !single_live_regular_path && lane.is_bulk();
        let ecf_regular_peers: SmallVec<[(usize, BulkEcfPeer); 16]> = if apply_ecf {
            targets
                .iter()
                .enumerate()
                .filter(|(_, target)| {
                    target.product_admission_active
                        && !target.observation.stale_for_original_data
                        && !scheduler::path_is_backup(target.observation.snapshot)
                        && !target.observation.snapshot.policy.expensive
                        && scheduler::path_is_schedulable(target.observation.snapshot, lane)
                })
                .map(|(idx, target)| {
                    let admitted_entry = structurally_admitted.iter().find(|entry| entry.0 == idx);
                    let can_accept_now = admitted_entry.is_some_and(|entry| entry.7.is_none());
                    let snapshot = admitted_entry
                        .map(|entry| entry.2)
                        .unwrap_or_else(|| response_completion_snapshot(target));
                    let (has_bulk_rate_evidence, candidate_has_measured_rate) =
                        if snapshot.tcp_peer_unconfirmed_bytes.is_some() {
                            (
                                target.observation.has_fresh_tcp_peer_rate
                                    && (target.observation.product_assignment_qualified
                                        || target.observation.has_sustained_tcp_peer_rate),
                                target.observation.has_sustained_tcp_peer_rate,
                            )
                        } else {
                            let bulk_ref = target.observation.product_assignment_qualified
                                && target.observation.has_bulk_rate_evidence;
                            let cand_measured = !snapshot.quic_in_startup
                                && (bulk_ref
                                    || (snapshot.underlay
                                        == crate::protocol::UnderlayProtocol::Udp
                                        && target.observation.has_bulk_rate_evidence
                                        && !snapshot.app_limited
                                        && snapshot.carrier_inflight_limit_bytes
                                            >= bulk_quantum_bytes));
                            (bulk_ref, cand_measured)
                        };
                    (
                        idx,
                        BulkEcfPeer {
                            snapshot,
                            has_bulk_rate_evidence,
                            candidate_has_measured_rate,
                            candidate_rate_expires_at: target.observation.ecf_rate_expires_at,
                            is_ready: can_accept_now,
                            custody_outstanding_bytes: target.observation.custody.outstanding_bytes,
                            custody_progress_at: target.observation.custody.progress_at,
                            custody_min_rtt: target.observation.custody.min_rtt,
                        },
                    )
                })
                .collect()
        } else {
            SmallVec::new()
        };
        let ecf_has_reference = ecf_regular_peers.len() > 1
            && ecf_regular_peers.iter().any(|(_, peer)| {
                peer.has_bulk_rate_evidence
                    && (peer.is_ready
                        || (peer.custody_outstanding_bytes > 0
                            && peer.custody_progress_at.is_some()))
            });

        let mut any_ecf_suppressed = false;
        let mut invoking_ecf_suppression: Option<BulkEcfSuppression> = None;
        let mut admitted = SmallVec::<[_; 16]>::new();
        for (
            target_index,
            target,
            snapshot,
            eta_ms,
            external_flight,
            target_payload_bytes,
            position,
            mut suppression,
            guard1_capped,
        ) in structurally_admitted
        {
            if suppression.is_none()
                && ecf_has_reference
                && !snapshot.policy.expensive
                && let Some((_, candidate_peer)) = ecf_regular_peers
                    .iter()
                    .find(|(idx, _)| *idx == target_index)
            {
                let other_peers = ecf_regular_peers
                    .iter()
                    .filter(|(idx, _)| *idx != target_index)
                    .map(|(_, peer)| peer);
                let decision = bulk_ecf_candidate_decision(
                    *candidate_peer,
                    target_payload_bytes,
                    other_peers,
                    ecf.staged_backlog_bytes,
                    lane,
                    mux_limits,
                    ecf.now,
                );
                if decision.suppressed {
                    suppression = Some("ecf_completion_bound");
                    any_ecf_suppressed = true;
                    if invoking_writer
                        .is_none_or(|caller| caller == ResponseAcquisitionOutputId::from(target))
                    {
                        BulkEcfSuppression::merge(&mut invoking_ecf_suppression, decision);
                    }
                }
            }
            #[cfg(feature = "lab-diagnostics")]
            {
                let key = target.observation.key;
                lab_diagnostic(
                    "response_data_candidate_evaluated",
                    format_args!(
                        "path_underlay={:?} path_id={} output_incarnation={} position={:?} lower_owner_underlay={:?} lower_owner_path_id={:?} lower_owner_incarnation={:?} lower_owner_live={} lead_underlay={:?} lead_path_id={} lead_incarnation={} eta_ms={:.3} lead_eta_ms={:.3} payload_bytes={} selected_payload_bytes={} original_flight={} external_flight={} native_flight={} native_queue={} carrier_limit={} data_level_limit={} active_flows={} active_latency_flows={} delivery_mbps={:.3} carrier_delivery_mbps={:.3} pacing_mbps={:.3} confidence_ppm={} app_limited={} durable_progress={} tcp_sustained={} custody_out={} staged_backlog={} suppression={}",
                        key.underlay,
                        key.path_id.0,
                        target.observation.incarnation,
                        position,
                        lower_owner.map(|(owner, _)| owner.underlay),
                        lower_owner.map(|(owner, _)| owner.path_id.0),
                        lower_owner.map(|(_, incarnation)| incarnation),
                        lower_owner_live,
                        lead_key.underlay,
                        lead_key.path_id.0,
                        lead.0.observation.incarnation,
                        eta_ms,
                        lead_eta_ms,
                        payload_bytes,
                        target_payload_bytes,
                        target.observation.original_data_in_flight_bytes,
                        external_flight,
                        snapshot.bytes_in_flight,
                        snapshot.queue_bytes,
                        snapshot.carrier_inflight_limit_bytes,
                        snapshot.data_level_limit_bytes,
                        snapshot.active_flows,
                        snapshot.active_latency_sensitive_flows,
                        snapshot.delivery_rate_bps / 1_000_000.0,
                        snapshot.carrier_delivery_rate_bps.unwrap_or(0.0) / 1_000_000.0,
                        snapshot.pacing_rate_bps / 1_000_000.0,
                        (snapshot.confidence.clamp(0.0, 1.0) * 1_000_000.0).round() as u32,
                        snapshot.app_limited,
                        snapshot.has_durable_product_progress,
                        target.observation.has_sustained_tcp_peer_rate,
                        target.observation.custody.outstanding_bytes,
                        ecf.staged_backlog_bytes,
                        suppression.unwrap_or("none"),
                    ),
                );
            }
            if suppression.is_none() {
                admitted.push((
                    target,
                    snapshot,
                    eta_ms,
                    external_flight,
                    target_payload_bytes,
                    position,
                    guard1_capped,
                ));
            }
        }

        // The startup-flight bound limits acquisition resources; it does not
        // grant placement priority over a lower-completion qualified output.
        // Retain the exact lower-range owner only while its completion remains
        // inside measured timing and one-quantum queue uncertainty. This
        // advisory hysteresis avoids changing ownership on measurement noise,
        // but a blocked or materially slower owner immediately yields to the
        // best structurally admitted candidate.
        let Some(best) = admitted.iter().min_by(|left, right| {
            left.2
                .total_cmp(&right.2)
                .then_with(|| left.3.cmp(&right.3))
                .then_with(|| {
                    carrier_path_key_order(left.0.observation.key, right.0.observation.key)
                })
        }) else {
            return (None, any_ecf_suppressed, invoking_ecf_suppression);
        };
        let selected = lower_owner
            .and_then(|(owner_key, owner_incarnation)| {
                admitted.iter().find(|candidate| {
                    candidate.0.observation.key == owner_key
                        && candidate.0.observation.incarnation == owner_incarnation
                })
            })
            .filter(|owner| {
                scheduler::path_within_adaptive_lead_hysteresis(
                    owner.2, owner.1, best.2, best.1, owner.4,
                )
            })
            .unwrap_or(best);

        (
            Some(ResponseDataPathSelection {
                target: selected.0.clone(),
                payload_bytes: selected.4,
                position: selected.5,
                guard1_capped: selected.6,
            }),
            false,
            None,
        )
    };

    // Ready is a writer opportunity, not a change in structural placement
    // eligibility. Temporary pressure on a non-stale output cannot reactivate
    // a stale owner; retain fallback only when no non-stale output is live.
    // Likewise, if ECF withheld a ready regular candidate specifically to wait
    // for a faster progressing regular peer, do not spill onto backup paths;
    // return suppression metadata ONLY when the invoking writer itself was
    // ECF-suppressed so non-suppressed writers retain their normal wakes.
    match select(false, false) {
        (Some(selection), _, _) => return Some(selection),
        (None, true, suppression) => {
            *ecf_suppression_out = suppression;
            return None;
        }
        (None, false, _) => {}
    }
    if let (Some(selection), _, _) = select(true, false) {
        return Some(selection);
    }
    if !has_nonstale_live_path {
        if let (Some(selection), _, _) = select(false, true) {
            return Some(selection);
        }
        if let (Some(selection), _, _) = select(true, true) {
            return Some(selection);
        }
    }
    None
}

pub(super) fn response_completion_snapshot(
    target: &ResponseSenderPathTarget,
) -> crate::scheduler::PathSnapshot {
    let mut snapshot = target.observation.snapshot;
    // MPP bytes waiting above the scheduler are common to every path and
    // therefore are not path-assigned completion work. Exact Data-ACK flight
    // includes commands already drained into a TCP socket, which TCP_INFO
    // cannot report in bytes portably. Repair copies remain carrier work; only
    // unique data contributes to the data-level completion view.
    let exact_native_queue_floor = if target.observation.native_drain_observed {
        target.observation.native_queue_bytes
    } else {
        0
    };
    // `snapshot.queue_bytes` already includes the complete command charge from
    // reservation through writer release. `writer_pending_bytes` is the
    // dequeued subset of that same charge, not a later stage or an independent
    // fallback. The exact native queue remains a separate observed floor.
    snapshot.queue_bytes = snapshot.queue_bytes.max(exact_native_queue_floor);
    snapshot.data_level_queue_bytes = 0;
    snapshot.data_level_bytes_in_flight = target.observation.original_data_in_flight_bytes;
    snapshot
}

/// Selects a carrier for connection control or reinjection. New data uses
/// `select_response_data_path` because it additionally owns Data-ACK ordering.
#[cfg(test)]
pub(super) fn select_response_frame_path(
    targets: &[ResponseSenderPathTarget],
    lane: TrafficClass,
    frame: &Frame,
    emit_mode: CarrierEmitMode,
    avoid_outputs: &[ResponseOutputIdentity],
    reinjection_cause: Option<RelaySendCause>,
) -> Option<ResponseSenderPathTarget> {
    select_response_frame_path_for_extent(
        targets.iter(),
        lane,
        frame,
        emit_mode,
        avoid_outputs,
        reinjection_cause,
        crate::protocol::frame::reliable_stream_frame_accounted_bytes(frame),
    )
    .cloned()
}

pub(super) fn select_response_frame_path_for_extent<'a>(
    targets: impl Iterator<Item = &'a ResponseSenderPathTarget> + Clone,
    lane: TrafficClass,
    frame: &Frame,
    emit_mode: CarrierEmitMode,
    avoid_outputs: &[ResponseOutputIdentity],
    reinjection_cause: Option<RelaySendCause>,
    scoring_payload_bytes: usize,
) -> Option<&'a ResponseSenderPathTarget> {
    let payload_bytes = scoring_payload_bytes;
    let ack_gap_reinjection = reinjection_cause.is_some_and(RelaySendCause::is_ack_gap_reinjection);
    let path_failure_reinjection = matches!(
        reinjection_cause,
        Some(
            RelaySendCause::PathFailureReinjection
                | RelaySendCause::StaleResponsePathReinjection(_)
        )
    );
    let stale_response_path_reinjection = matches!(
        reinjection_cause,
        Some(RelaySendCause::StaleResponsePathReinjection(_))
    );
    let requires_measured_reinjection_target =
        reinjection_cause.is_some_and(RelaySendCause::is_persistent_ack_gap_reinjection);
    let exact_reinjection_target =
        reinjection_cause.and_then(RelaySendCause::response_reinjection_target);
    let answers_requester = reinjection_cause.is_none()
        && matches!(frame, Frame::StreamAck { .. } | Frame::StreamMaxData { .. });
    let alternate_fin = reinjection_cause.is_none()
        && matches!(frame, Frame::StreamFin { .. })
        && !avoid_outputs.is_empty();
    let can_enqueue = |target: &&ResponseSenderPathTarget, require_product_drain: bool| {
        if reinjection_cause.is_some() {
            return target.can_enqueue_reinjection_frame(frame)
                && (!require_product_drain
                    || target.observation.original_data_in_flight_bytes == 0);
        }
        match emit_mode {
            CarrierEmitMode::Classified => target.can_enqueue_frame(frame, lane),
            CarrierEmitMode::StreamOrdered => target.can_enqueue_stream_ordered_frame(),
        }
    };
    let select = |allow_backup: bool,
                  avoid_existing: bool,
                  require_delivery_progress: bool,
                  require_product_drain: bool| {
        let candidates = targets
            .clone()
            .filter(|target| {
                reinjection_cause.is_none() || !target.observation.stale_for_original_data
            })
            .filter(|target| can_enqueue(target, require_product_drain))
            .filter(|target| {
                allow_backup || !scheduler::path_is_backup(target.observation.snapshot)
            })
            .filter(|target| {
                exact_reinjection_target.is_none_or(|exact| {
                    target.observation.key == exact.key
                        && target.observation.incarnation == exact.incarnation
                })
            })
            .filter(|target| {
                !require_delivery_progress
                    || target.observation.snapshot.has_durable_product_progress
                    || target.observation.has_bulk_rate_evidence
            })
            .filter(|target| {
                !avoid_existing
                    || !avoid_outputs
                        .contains(&(target.observation.key, target.observation.incarnation))
            })
            .filter_map(|target| {
                let snapshot = response_completion_snapshot(target);
                let score = scheduler::score_path(snapshot, lane, payload_bytes)?;
                let extra_loss_ms = if reinjection_cause.is_some() {
                    scheduler::ordered_quantum_loss_reinjection_penalty_ms(snapshot, payload_bytes)
                } else {
                    0.0
                };
                Some((target, score.eta_ms + extra_loss_ms))
            });

        if answers_requester
            && let Some((target, _)) = candidates
                .clone()
                .find(|(target, _)| target.observation.is_request_feedback)
        {
            return Some(target);
        }

        candidates
            .min_by(|left, right| {
                let alternate_order = if alternate_fin {
                    let preference = |target: &ResponseSenderPathTarget| {
                        let path = &target.observation;
                        super::super::terminal_alternate_preference(
                            target.product_admission_active
                                && !path.stale_for_original_data
                                && path.product_assignment_qualified,
                            path.is_request_feedback,
                        )
                    };
                    preference(left.0).cmp(&preference(right.0))
                } else {
                    std::cmp::Ordering::Equal
                };
                alternate_order
                    .then_with(|| left.1.total_cmp(&right.1))
                    .then_with(|| {
                        carrier_path_key_order(left.0.observation.key, right.0.observation.key)
                    })
            })
            .map(|(target, _)| target)
    };

    let select_for_cause = |allow_backup: bool, avoid_existing: bool| {
        if requires_measured_reinjection_target {
            // The recovery decision already proved that this measured path can
            // finish before the original carrier. Its bounded repair queue,
            // rather than sampled carrier idleness, is the admission limit.
            return select(allow_backup, avoid_existing, true, false);
        }
        if path_failure_reinjection {
            // Prefer a measured survivor with no unresolved OriginalData for
            // this stream. Confirmed failure may use a Product-busy carrier as
            // a final liveness fallback.
            return select(allow_backup, avoid_existing, true, true)
                .or_else(|| select(allow_backup, avoid_existing, false, true))
                .or_else(|| select(allow_backup, avoid_existing, true, false))
                .or_else(|| select(allow_backup, avoid_existing, false, false));
        }
        if matches!(
            reinjection_cause,
            Some(
                RelaySendCause::TailReinjection
                    | RelaySendCause::ResponseCompletionTailReinjection(_)
            )
        ) {
            // The bounded live-tail probe prefers an output with no unresolved
            // OriginalData for this stream. Native work remains completion
            // evidence and cannot veto recovery on a queue-admissible target.
            return select(allow_backup, avoid_existing, false, true)
                .or_else(|| select(allow_backup, avoid_existing, false, false));
        }
        select(
            allow_backup,
            avoid_existing,
            false,
            reinjection_cause.is_some(),
        )
    };

    // Callers name outputs to avoid only when a distinct path is the point:
    // reinjection of a live range, or a terminal replay that must not share
    // fate with the output that carried the first FIN.
    let prefer_distinct = !avoid_outputs.is_empty();
    let require_distinct = (matches!(
        reinjection_cause,
        Some(
            RelaySendCause::TailReinjection | RelaySendCause::ResponseCompletionTailReinjection(_)
        )
    ) || ack_gap_reinjection
        || stale_response_path_reinjection)
        && !avoid_outputs.is_empty();
    if require_distinct {
        // Reinjection of a live output's range is useful only on a different
        // path; same-path recovery remains the native TCP or QUIC controller's
        // responsibility.
        return select_for_cause(false, true).or_else(|| select_for_cause(true, true));
    }
    select_for_cause(false, prefer_distinct)
        .or_else(|| {
            prefer_distinct
                .then(|| select_for_cause(false, false))
                .flatten()
        })
        .or_else(|| select_for_cause(true, prefer_distinct))
        .or_else(|| {
            prefer_distinct
                .then(|| select_for_cause(true, false))
                .flatten()
        })
}

fn response_external_ordering_debt_bytes(
    target: &ResponseSenderPathTarget,
    exact_other_path_debt: u64,
    connection_ordering_debt_bytes: usize,
) -> u64 {
    let connection_other_path_debt = u64::try_from(connection_ordering_debt_bytes)
        .unwrap_or(u64::MAX)
        .saturating_sub(target.observation.original_data_in_flight_bytes);
    exact_other_path_debt.max(connection_other_path_debt)
}

#[cfg(test)]
#[path = "tests_scheduling.rs"]
mod tests;
