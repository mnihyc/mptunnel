//! Response path scheduling above independent carrier controllers.
//!
//! TCP and QUIC decide congestion and recovery below this layer. This module
//! selects among paths that can currently accept data, using connection-level
//! flight, completion time, peer backup preference, and reorder limits.

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::admission::{
    BulkCandidatePosition, BulkProductResourceCheck, ReliableDataAckFrontierState,
    bulk_contiguous_frontier_can_accept_enqueue, bulk_product_candidate_resource_suppression,
    original_data_assignment_has_product_headroom,
};
use crate::model::capacity::reliable_unproven_path_startup_flight_limit_bytes;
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

/// Selects the path for the next unique connection-data range.
///
/// Backup is a peer preference, not an attachment role: a backup path is used
/// only when no regular path is currently schedulable. Exact target identity is
/// revalidated by the response binding before the carrier command is published.
pub(super) struct ResponseDataPathSelection {
    pub(super) target: ResponseSenderPathTarget,
    pub(super) payload_bytes: usize,
    pub(super) position: BulkCandidatePosition,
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
    select_response_data_path_with_service(
        lane,
        payload_bytes,
        mux_limits,
        debt_projection,
        connection_ordering_debt_bytes,
        frontier_state,
        ResponseOriginalService::Queued,
    )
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
) -> Option<ResponseDataPathSelection> {
    select_response_data_path_with_service(
        lane,
        payload_bytes,
        mux_limits,
        debt_projection,
        connection_ordering_debt_bytes,
        frontier_state,
        ResponseOriginalService::Prepared(ready),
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
) -> Option<ResponseDataPathSelection> {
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
    let lower_owner = debt_projection.oldest_owner();
    let select = |allow_backup: bool, allow_stale: bool| {
        let candidates = targets
            .iter()
            .enumerate()
            .filter(|(_, target)| allow_stale || !target.observation.stale_for_original_data)
            .filter(|(_, target)| target.product_admission_active)
            .filter(|(_, target)| match service {
                #[cfg(test)]
                ResponseOriginalService::Queued => target.can_enqueue_stream_data(lane),
                ResponseOriginalService::Prepared(ready) => {
                    ready.contains(&ResponseAcquisitionOutputId::from(*target))
                }
            })
            // Registration follows the carrier's TCP/QUIC establishment and
            // authenticated PATH_JOIN/SESSION_READY exchange. That is the
            // MPTUN equivalent of an established MPTCP subflow; a second
            // product-stream challenge must not delay data placement.
            .filter(|(_, target)| {
                allow_backup || !scheduler::path_is_backup(target.observation.snapshot)
            })
            .filter_map(|(target_index, target)| {
                let snapshot = response_completion_snapshot(target);
                let score = scheduler::score_path(snapshot, lane, payload_bytes)?;
                let target_payload_bytes =
                    payload_bytes.min(usize::try_from(connection_credit).unwrap_or(usize::MAX));
                if target_payload_bytes == 0 {
                    return None;
                }
                let exact_other_path_debt =
                    debt_projection.exact_other_path_debt_bytes(target_index)?;
                let external_flight = response_external_ordering_debt_bytes(
                    target,
                    exact_other_path_debt,
                    connection_ordering_debt_bytes,
                );
                Some((
                    target,
                    snapshot,
                    score.eta_ms,
                    external_flight,
                    target_payload_bytes,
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
        let lead = lower_owner_reference.or_else(|| {
            candidates
                .iter()
                .min_by(|left, right| {
                    left.2.total_cmp(&right.2).then_with(|| {
                        carrier_path_key_order(left.0.observation.key, right.0.observation.key)
                    })
                })
                .map(|candidate| (candidate.0, candidate.1, candidate.2))
        })?;
        let lead_key = lead.0.observation.key;
        #[cfg(feature = "lab-diagnostics")]
        let lead_eta_ms = lead.2;
        let admitted = candidates
            .into_iter()
            .filter_map(|(target, snapshot, eta_ms, external_flight, target_payload_bytes)| {
                let key = target.observation.key;
                let owns_lower_frontier =
                    lower_owner == Some((key, target.observation.incarnation));
                // Unqualified-frontier floor cap (RFC Section 15.1). While
                // the direction has a qualified regular peer, an unqualified
                // output takes neither the first-owner nor the frontier
                // position, and its OriginalData flight is bounded by the cap
                // instead of the startup flight. A sole live output cannot be
                // capped, so the work-conserving gate below is unaffected.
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
                } else if lower_owner.is_none()
                    && key == lead_key
                    && unqualified_frontier_cap.is_none()
                {
                    BulkCandidatePosition::FirstPath
                } else {
                    BulkCandidatePosition::AdditionalPath
                };
                // Every unproven additional path may own only one bounded
                // startup flight until exact Data ACKs prove progress. A live
                // contiguous owner may enter admission directly, but still
                // requires Product and (for QUIC) native window headroom. A
                // capped output is admitted on the cap alone: neither its
                // position nor any other progress observation enlarges it.
                let original_flight_after_quantum = target
                    .observation
                    .original_data_in_flight_bytes
                    .saturating_add(target_payload_bytes as u64);
                let may_attempt_product_admission = match unqualified_frontier_cap {
                    Some(cap_bytes) => original_flight_after_quantum <= cap_bytes,
                    None => {
                        (owns_lower_frontier
                            && frontier_state.owner_has_live_contiguous_frontier())
                            || snapshot.has_durable_product_progress
                            || original_flight_after_quantum
                                <= reliable_unproven_path_startup_flight_limit_bytes(mux_limits)
                    }
                };
                // Exact Product resources govern admission; ETA is used only
                // by the finite order below. A sole enqueueable contiguous
                // output may use a work-conserving gate that still checks
                // Product/native authority. If an absent output still owns
                // lower bytes, this candidate remains an additional path and
                // must fit the configured stream envelope. Once latency work
                // is ready, deferring it cannot move it ahead of bytes already
                // handed to an ordered carrier; publish it into the carrier's
                // priority queue at the earliest opportunity.
                let admission_check = BulkProductResourceCheck {
                    candidate_snapshot: snapshot,
                    payload_bytes: target_payload_bytes,
                    mux_limits,
                    position,
                    stream_ordering_debt_bytes: external_flight,
                    product_assignment_qualified: target
                        .observation
                        .product_assignment_qualified,
                };
                let uses_contiguous_work_conserving_gate = single_live_path
                    && position != BulkCandidatePosition::AdditionalPath
                    && snapshot.active_latency_sensitive_flows == 0;
                let suppression = if !original_data_assignment_has_product_headroom(snapshot) {
                    Some("product_window")
                } else if lane.is_latency_sensitive() {
                    None
                } else if uses_contiguous_work_conserving_gate {
                    (!bulk_contiguous_frontier_can_accept_enqueue(
                        snapshot,
                        target_payload_bytes,
                        mux_limits,
                    ))
                    .then_some("carrier_enqueue_limit")
                } else {
                    may_attempt_product_admission
                        .then(|| {
                            bulk_product_candidate_resource_suppression(admission_check)
                        })
                    .flatten()
                    .or((!may_attempt_product_admission).then_some("startup_flight_limit"))
                };
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "response_data_candidate_evaluated",
                    format_args!(
                        "path_underlay={:?} path_id={} output_incarnation={} position={:?} lower_owner_underlay={:?} lower_owner_path_id={:?} lower_owner_incarnation={:?} lower_owner_live={} lead_underlay={:?} lead_path_id={} lead_incarnation={} eta_ms={:.3} lead_eta_ms={:.3} payload_bytes={} selected_payload_bytes={} original_flight={} external_flight={} native_flight={} native_queue={} carrier_limit={} data_level_limit={} active_flows={} active_latency_flows={} delivery_mbps={:.3} carrier_delivery_mbps={:.3} pacing_mbps={:.3} confidence_ppm={} app_limited={} durable_progress={} suppression={}",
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
                        suppression.unwrap_or("none"),
                    ),
                );
                suppression.is_none().then_some((
                    target,
                    snapshot,
                    eta_ms,
                    external_flight,
                    target_payload_bytes,
                    position,
                ))
            })
            .collect::<SmallVec<[_; 16]>>();

        // The startup-flight bound limits acquisition resources; it does not
        // grant placement priority over a lower-completion qualified output.
        // Retain the exact lower-range owner only while its completion remains
        // inside measured timing and one-quantum queue uncertainty. This
        // advisory hysteresis avoids changing ownership on measurement noise,
        // but a blocked or materially slower owner immediately yields to the
        // best structurally admitted candidate.
        let best = admitted.iter().min_by(|left, right| {
            left.2
                .total_cmp(&right.2)
                .then_with(|| left.3.cmp(&right.3))
                .then_with(|| {
                    carrier_path_key_order(left.0.observation.key, right.0.observation.key)
                })
        })?;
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

        Some(ResponseDataPathSelection {
            target: selected.0.clone(),
            payload_bytes: selected.4,
            position: selected.5,
        })
    };

    // Ready is a writer opportunity, not a change in structural placement
    // eligibility. Temporary pressure on a non-stale output cannot reactivate
    // a stale owner; retain fallback only when no non-stale output is live.
    select(false, false)
        .or_else(|| select(true, false))
        .or_else(|| {
            (!has_nonstale_live_path)
                .then(|| select(false, true))
                .flatten()
        })
        .or_else(|| {
            (!has_nonstale_live_path)
                .then(|| select(true, true))
                .flatten()
        })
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
                let score = scheduler::score_path(
                    response_completion_snapshot(target),
                    lane,
                    payload_bytes,
                )?;
                Some((target, score.eta_ms))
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
