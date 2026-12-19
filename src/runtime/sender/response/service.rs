//! Server response sender queue and orchestration facade.
//!
//! The service owns queued product work. Planning and carrier dispatch remain
//! separate so queue mutation cannot silently become path-selection policy.

#[cfg(test)]
use super::dispatch::emit_planned_response_data_frame;
use super::dispatch::{
    ResponseReinjectionServiceModel, emit_response_frame_from_sender_service,
    emit_response_frame_from_sender_service_avoiding, response_frame_has_carrier_credit,
    select_observed_switchable_response_target_for_extent, select_switchable_response_target,
    select_switchable_response_target_for_extent,
};
#[cfg(test)]
use super::multipath::plan_response_data_payload_with_data_ack_outstanding_impl;
use super::prepared::revalidated_recovery_frames_equal;
use super::refusal::ResponseRefusal;
use super::response_reinjection_avoid_outputs;
use super::scheduling::{response_completion_snapshot, select_response_frame_path_for_extent};
#[cfg(all(test, feature = "lab-diagnostics"))]
use crate::lab_diagnostics::lab_perf_record;
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::{
    lab_diagnostic, lab_diagnostic_event_enabled, lab_sender_service_decision,
    lab_server_response_stream_data,
};
use crate::model::admission::ReliableDataAckFrontierState;
#[cfg(test)]
use crate::model::capacity::adaptive_reliable_relay_chunk_bytes_with_frame_limit;
use crate::model::capacity::adaptive_reliable_relay_reinjection_bytes;
use crate::model::multipath::{LiveOwnerFrontierFloorEpoch, OptionalReinjectionLedger};
use crate::model::path::CarrierPathKey;
use crate::model::timing::{
    OrderedCarrierCustody, ReliableDataAckGapTiming, ordered_custody_bulk_regime,
    ordered_custody_owns_repair, reliable_data_ack_gap_timing_for_assignments,
    reliable_data_retransmission_interval,
};
use crate::model::work::{
    ReliableReinjectionTargetWork, ReliableWorkClass, flight_interval_bytes,
    reliable_live_frontier_reinjection_limit_bytes, reliable_reinjection_service_limit_bytes,
};
use crate::mux::MuxLimits;
use crate::mux::stream::ReliableSendStream;
use crate::performance::MppPerformanceConfig;
use crate::protocol::frame::reliable_stream_frame_accounted_bytes;
#[cfg(feature = "lab-diagnostics")]
use crate::protocol::frame::{reliable_path_frame_pacing_bytes, reliable_stream_frame_extent};
use crate::protocol::{Frame, OffsetRange, SessionId, StreamId};
use crate::runtime::RuntimeError;
use crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot;
use crate::runtime::path::commands::reliable_path_effective_frame_lane;
use crate::runtime::path::writer_boundary::ReliableWriterReadyGuard;
use crate::runtime::relay::io::{
    AuthoritativeStreamAckSnapshot, exact_contiguous_retransmission_frames, first_proven_ack_gap,
};
use crate::runtime::sender::{
    CarrierEmitMode, RelaySendCause, ReliableRelayQueuedWork, ReliableRelayQueuedWorkKind,
    ReliableRelaySenderQueue, ServerReinjectionOutputIdentity,
    reliable_relay_can_read_product_source, reliable_relay_sender_queue_read_budget,
    sender_optional_reinjection_startup_floor_bytes,
    sender_reinjection_minimum_useful_attempt_bytes,
};
use crate::runtime::stream::response::{
    ResponseAcquisitionOutputId, ResponseCopyAuthority, ResponseCreditFrontierProof,
    ResponseDispatchTarget, ResponseSenderPathTarget, ResponseStreamBinding,
};
use crate::runtime::stream::{
    ReliablePathStream, ReliablePathStreamOutput, RequalificationAttempt,
};
use crate::scheduler::{self, PathSnapshot, TrafficClass};
use bytes::Bytes;
use smallvec::SmallVec;
use std::time::{Duration, Instant};

pub(super) fn response_data_dispatch_lane(
    queued_lane: Option<TrafficClass>,
    current_lane: TrafficClass,
) -> TrafficClass {
    // Promotion is current flow evidence, so staged startup bytes must not keep
    // the stream trapped behind the conservative latency-lane carrier prior.
    match (queued_lane, current_lane) {
        (Some(TrafficClass::Throughput), _) | (_, TrafficClass::Throughput) => {
            TrafficClass::Throughput
        }
        (Some(queued_lane), _) => queued_lane,
        (None, current_lane) => current_lane,
    }
}

#[cfg(feature = "lab-diagnostics")]
#[allow(clippy::too_many_arguments)]
fn lab_server_stale_output_recovery(
    session_id: SessionId,
    stream_id: StreamId,
    owner: ServerReinjectionOutputIdentity,
    lowest: Option<OffsetRange>,
    preview: Option<&Frame>,
    target: Option<ServerReinjectionOutputIdentity>,
    owner_age: Option<Duration>,
    retry_deadline: Option<Instant>,
    observed_at: Instant,
    queued_frames: usize,
    first_queued: Option<(u64, u64)>,
    blocked: bool,
    disposition: &'static str,
) {
    let (lowest_start, lowest_end) = lowest
        .map(|range| (range.start.to_string(), range.end.to_string()))
        .unwrap_or_else(|| ("none".to_string(), "none".to_string()));
    let (preview_start, preview_end) = preview
        .and_then(reliable_stream_frame_extent)
        .map(|(start, end, _)| (start.to_string(), end.to_string()))
        .unwrap_or_else(|| ("none".to_string(), "none".to_string()));
    let (target_underlay, target_path_id, target_incarnation) = target
        .map(|target| {
            (
                format!("{:?}", target.key.underlay),
                target.key.path_id.0.to_string(),
                target.incarnation.to_string(),
            )
        })
        .unwrap_or_else(|| ("none".to_string(), "none".to_string(), "none".to_string()));
    let retry_due = retry_deadline.is_some_and(|deadline| deadline <= observed_at);
    let retry_distance_us = retry_deadline
        .map(|deadline| {
            if deadline >= observed_at {
                deadline.duration_since(observed_at).as_micros().to_string()
            } else {
                format!("-{}", observed_at.duration_since(deadline).as_micros())
            }
        })
        .unwrap_or_else(|| "none".to_string());
    let (first_queued_start, first_queued_end) = first_queued
        .map(|(start, end)| (start.to_string(), end.to_string()))
        .unwrap_or_else(|| ("none".to_string(), "none".to_string()));
    lab_diagnostic(
        "server_stale_output_recovery",
        format_args!(
            "session_id={} stream_id={} owner_underlay={:?} owner_path_id={} owner_incarnation={} owner_age_us={} lowest_start={} lowest_end={} preview_start={} preview_end={} target_underlay={} target_path_id={} target_incarnation={} retry_due={} retry_distance_us={} queued_frames={} first_queued_start={} first_queued_end={} blocked={} disposition={}",
            session_id.0,
            stream_id.0,
            owner.key.underlay,
            owner.key.path_id.0,
            owner.incarnation,
            owner_age
                .map(|age| age.as_micros().to_string())
                .unwrap_or_else(|| "none".to_string()),
            lowest_start,
            lowest_end,
            preview_start,
            preview_end,
            target_underlay,
            target_path_id,
            target_incarnation,
            retry_due,
            retry_distance_us,
            queued_frames,
            first_queued_start,
            first_queued_end,
            blocked,
            disposition,
        ),
    );
}

#[cfg(test)]
fn response_dispatch_payload_bytes(
    path_stream: &ReliablePathStream,
    send_stream: &ReliableSendStream,
    relay_lane: TrafficClass,
    mux_limits: MuxLimits,
    queued_payload_bytes: usize,
) -> Option<usize> {
    let reinjection_credit = mux_limits
        .max_repair_bytes
        .saturating_sub(send_stream.reinjection_bytes());
    if reinjection_credit == 0 {
        return None;
    }
    let snapshot = path_stream.send_path_snapshot(relay_lane, queued_payload_bytes);
    Some(
        adaptive_reliable_relay_chunk_bytes_with_frame_limit(
            snapshot,
            relay_lane,
            mux_limits,
            path_stream.max_frame_payload_bytes,
        )
        .min(queued_payload_bytes)
        .min(reinjection_credit)
        .max(1),
    )
}

/// Applies the requester's one-shot return-topology ceiling without granting
/// any carrier credit or changing ordinary scheduling. Fixed/singleton output
/// retains the exact prior sequence.
#[cfg(test)]
fn response_startup_dispatch_payload_bytes(
    path_stream: &ReliablePathStream,
    send_stream: &ReliableSendStream,
    proposed_bytes: usize,
) -> Option<usize> {
    match &path_stream.output {
        ReliablePathStreamOutput::Fixed(_) => Some(proposed_bytes),
        ReliablePathStreamOutput::Switchable(binding) => {
            binding.response_startup_fresh_data_limit(send_stream.next_offset(), proposed_bytes)
        }
    }
}

#[derive(Debug)]
/// Current server response sender-service boundary.
///
/// Target reads enqueue STREAM_DATA here before any carrier path write. The
/// service owns queueing and source-stream mutation. The multipath transaction
/// plans path work; the binding revalidates and atomically commits exact ranges.
pub(in crate::runtime) struct ServerResponseSenderService {
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime::sender) session_id: SessionId,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime::sender) stream_id: StreamId,
    pub(in crate::runtime::sender) queue: ReliableRelaySenderQueue,
    pub(in crate::runtime::sender) performance: MppPerformanceConfig,
    pub(in crate::runtime::sender) optional_reinjection: OptionalReinjectionLedger,
    live_owner_frontier_floor: LiveOwnerFrontierFloorEpoch,
    stale_response_recovery_generation: u64,
    /// Output that carried this stream's first FIN. The terminal replay
    /// avoids it in favor of the requester's latest ingress, else any other
    /// live output: a requester may already have retired the first one (for
    /// example a losing initial-open attachment) and discarded frames in
    /// flight on it, and nothing later would resend the FIN.
    terminal_fin_path: Option<CarrierPathKey>,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerResponseDispatch {
    pub(in crate::runtime) payload_bytes: usize,
    pub(in crate::runtime) lane: ReliableWorkClass,
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime) selected_path: Option<CarrierPathKey>,
    pub(in crate::runtime) accepted_copy_deadline: Option<Instant>,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerAckGapReinjectionTarget {
    pub(in crate::runtime) identity: ServerReinjectionOutputIdentity,
    pub(in crate::runtime) snapshot: PathSnapshot,
    pub(in crate::runtime) completion: Duration,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerAckGapReinjectionObservation {
    pub(in crate::runtime) uniform_frontier_extent_bytes: usize,
    pub(in crate::runtime) owner_recovery_timing: ReliableDataAckGapTiming,
    #[cfg(test)]
    pub(in crate::runtime) owner_snapshot: Option<crate::scheduler::PathSnapshot>,
    pub(in crate::runtime) owner_completion: Option<Duration>,
    pub(in crate::runtime) target: Option<ServerAckGapReinjectionTarget>,
}

#[derive(Debug, Default)]
pub(in crate::runtime) struct StaleResponseRecoveryOutcome {
    pub(in crate::runtime) queued: bool,
    pub(in crate::runtime) retry_deadline: Option<Instant>,
    pub(in crate::runtime) blocked_for_carrier_capacity: bool,
}

/// One exact recovery candidate from caller-supplied Native observations.
/// The final query and normal queue Apply run under Native -> Product.
pub(in crate::runtime) struct ResponsePreparedRecoveryCandidate {
    pub(in crate::runtime) authority: ResponseCopyAuthority,
    pub(in crate::runtime) frame: Frame,
    pub(in crate::runtime) target: ResponseDispatchTarget,
    pub(in crate::runtime) cause: RelaySendCause,
    pub(in crate::runtime) lane: TrafficClass,
}

#[derive(Default)]
pub(in crate::runtime) struct ResponsePreparedRecoveryObservation {
    pub(in crate::runtime) candidate: Option<ResponsePreparedRecoveryCandidate>,
    pub(in crate::runtime) next_deadline: Option<Instant>,
    pub(super) refusal: Option<ResponseRefusal>,
}

fn repair_completion(
    target: &ResponseSenderPathTarget,
    lane: TrafficClass,
    bytes: usize,
) -> Option<Duration> {
    let snapshot = response_completion_snapshot(target);
    let score = scheduler::score_path(snapshot, lane, bytes)?;
    let extra_loss_ms = scheduler::ordered_quantum_loss_reinjection_penalty_ms(snapshot, bytes);
    let eta_ms = score.eta_ms + extra_loss_ms;
    if !eta_ms.is_finite() {
        return None;
    }
    Duration::try_from_secs_f64(eta_ms.max(0.0) / 1_000.0).ok()
}

fn alternate_repair_completion(
    binding: &ResponseStreamBinding,
    owner_underlay: crate::protocol::UnderlayProtocol,
    owner_custody: Option<OrderedCarrierCustody>,
    target: &ResponseSenderPathTarget,
    lane: TrafficClass,
    bytes: usize,
    use_cached_custody: bool,
) -> Option<Duration> {
    let completion = repair_completion(target, lane, bytes);
    match owner_custody {
        Some(OrderedCarrierCustody::Progressing { .. })
            if ordered_custody_owns_repair(owner_underlay) =>
        {
            let target_id = ServerReinjectionOutputIdentity {
                key: target.observation.key,
                incarnation: target.observation.incarnation,
            };
            let fifo = if use_cached_custody {
                binding.output_cached_fifo_custody(target_id)
            } else {
                binding.output_fifo_custody(target_id)
            };
            fifo.and_then(|fifo| fifo.append_completion(bytes as u64))
                .zip(completion)
                .map(|(fifo, eta)| fifo.max(eta))
                .or(completion)
        }
        _ => completion,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReportedHeadRace {
    Ready { expires_at: Instant },
    Pending { ready_at: Instant },
}

/// Only a live, continuously measured TCP target can quote marginal
/// service for the *optional* receiver-head race. Ordinary ranking and
/// ordered-owner protection keep their original price. All inputs belong
/// to the target observation already made for this writer opportunity.
fn measured_head_service(
    alternate: &ResponseSenderPathTarget,
    bytes: usize,
    now: Instant,
) -> Option<(Duration, Instant)> {
    let path = &alternate.observation;
    if path.key.underlay != crate::protocol::UnderlayProtocol::Tcp
        || !path.product_assignment_qualified
        || !path.has_tcp_progress
        || !path.has_fresh_tcp_peer_rate
    {
        return None;
    }
    let snapshot = response_completion_snapshot(alternate);
    if snapshot.tcp_peer_unconfirmed_bytes.is_none()
        || !snapshot.peer_timing().is_observed()
        || snapshot.active_latency_sensitive_flows != 0
        || snapshot.policy.expensive
        || scheduler::path_is_backup(snapshot)
        || snapshot.state != scheduler::PathState::Active
    {
        return None;
    }
    let progress = path.custody.progress_at?;
    let end = progress
        .checked_add(path.custody.min_rtt?)?
        .min(path.ecf_rate_expires_at?);
    if progress > now || end <= now {
        return None;
    }
    let estimate =
        scheduler::ecf_marginal_completion_ms(snapshot, TrafficClass::Throughput, bytes)?;
    Some((Duration::try_from_secs_f64(estimate / 1_000.0).ok()?, end))
}

/// The receiver is blocked now. Give the Original at least one comparable
/// service interval and race only if the alternate can finish before ordinary
/// repair permission. When `effective_custody` holds an active `Progressing`
/// ordered-carrier projection, race only if the owner is genuinely delayed
/// beyond normal single-RTT propagation (silent past `min_rtt + min(rttvar, min_rtt)`
/// or FIFO backlog exceeding `2 * min_rtt`), comparing against that silence-adjusted
/// FIFO projection; never race `Delivered` bytes.
fn reported_head_window(
    timing: ReliableDataAckGapTiming,
    owner_completion: Option<Duration>,
    effective_custody: Option<OrderedCarrierCustody>,
    owner_custody: Option<OrderedCarrierCustody>,
    owner_rttvar: Duration,
    alternate_completion: Duration,
    now: Instant,
) -> Option<ReportedHeadRace> {
    if matches!(owner_custody, Some(OrderedCarrierCustody::Delivered)) {
        return None;
    }
    let (owner, silence_gate) = match effective_custody {
        Some(OrderedCarrierCustody::Delivered) => return None,
        Some(OrderedCarrierCustody::Progressing {
            base,
            progress_at,
            grace,
            ..
        }) => {
            let silence = now
                .saturating_duration_since(progress_at)
                .saturating_sub(grace);
            // Do not race a clean high-RTT owner within its normal single-RTT
            // propagation plus observed RTT jitter window; only race once the
            // owner has gone silent past `min_rtt + min(rttvar, min_rtt)` or
            // carries a congested FIFO backlog (> 2 * min_rtt). Folding that
            // gate into `ready_at` schedules a `Pending` wake even if no
            // further ACKs arrive.
            let gate = if base <= grace.saturating_mul(2) {
                let gate_grace = grace.saturating_add(owner_rttvar.min(grace));
                Some(progress_at.checked_add(gate_grace)?)
            } else {
                None
            };
            (base.saturating_add(silence), gate)
        }
        Some(OrderedCarrierCustody::Stalled) | None => (owner_completion?, None),
    };
    if alternate_completion >= owner {
        return None;
    }
    let ordinary_due = match effective_custody {
        Some(custody) => timing.custody_deadline(Some(alternate_completion), custody, true, now),
        None => timing.target_deadline(Some(alternate_completion), Some(owner), now)?,
    };
    let expires_at = ordinary_due.checked_sub(alternate_completion)?;
    if now >= expires_at {
        return None;
    }
    let ready_at = timing.assignment_at.checked_add(alternate_completion)?;
    let ready_at = silence_gate.map_or(ready_at, |gate| ready_at.max(gate));
    if now < ready_at {
        return (ready_at < expires_at).then_some(ReportedHeadRace::Pending { ready_at });
    }
    Some(ReportedHeadRace::Ready { expires_at })
}

impl ServerResponseSenderService {
    /// Single-owner fast check for steady-state quiet TCP Throughput recovery
    /// wakes, avoiding an N-path `observe_prepared_recovery` snapshot fan-out
    /// when the headmost retained flight is unmature and has no ACK gap.
    /// Returns `None` whenever canonical N-path discovery is needed.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn fast_unmature_tcp_recovery_check(
        &self,
        binding: &ResponseStreamBinding,
        send_stream: &ReliableSendStream,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        observed_at: Instant,
    ) -> Option<ResponsePreparedRecoveryObservation> {
        let mux_limits = binding.mux_limits();
        if !self.is_empty()
            || !authoritative_ack.gaps().is_empty()
            || send_stream.next_offset() == send_stream.peer_max_offset()
            || send_stream.reinjection_bytes() == 0
            || mux_limits.max_repair_bytes == 0
            || mux_limits.max_path_flight_bytes == 0
        {
            return None;
        }
        let scope = OffsetRange {
            start: send_stream.data_ack_frontier(),
            end: send_stream.next_offset(),
        };
        let first_retained = send_stream.first_retained_range_in_scope(scope)?;
        let copy_work = binding.observe_prepared_copy_work(observed_at, false);
        let covered = copy_work.covered.as_slice();
        let mut next_deadline = copy_work.next_deadline;
        let Some(mut range) = send_stream.first_retained_range_not_covered(scope, covered) else {
            return Some(ResponsePreparedRecoveryObservation {
                candidate: None,
                next_deadline,
                refusal: ResponseRefusal::covered(
                    send_stream,
                    copy_work.recovery_revision,
                    lane,
                    first_retained.start,
                    next_deadline,
                    observed_at,
                ),
            });
        };
        if lane != TrafficClass::Throughput {
            return None;
        }
        if flight_interval_bytes(range.start, range.end)
            > crate::model::capacity::reliable_bulk_carrier_feed_quantum_bytes(mux_limits)
        {
            return None;
        }
        let mut cached_owner: Option<(
            ServerReinjectionOutputIdentity,
            crate::scheduler::PathSnapshot,
        )> = None;
        loop {
            let frontier = binding.live_owner_uniform_frontier(range)?;
            if frontier.owners.len() != 1 {
                return None;
            }
            let owner = frontier.owners[0];
            if owner.key.underlay != crate::protocol::UnderlayProtocol::Tcp {
                return None;
            }
            let owner_snapshot = match cached_owner {
                Some((id, snap)) if id == owner => snap,
                _ => {
                    let snap = binding.response_output_snapshot(owner, lane)?;
                    cached_owner = Some((owner, snap));
                    snap
                }
            };
            let scored = frontier.range;
            let (timing, boundary, custody_mark) =
                binding.observe_prepared_recovery_clock(scored, |identity| {
                    if identity == owner {
                        Some(owner_snapshot)
                    } else {
                        binding.response_output_snapshot(identity, lane)
                    }
                })?;
            let owner_custody = custody_mark.and_then(|mark| {
                binding.output_carrier_custody(owner, mark)?.project(
                    timing.assignment_at,
                    mark.fifo_end,
                    reliable_data_retransmission_interval(
                        Some(owner.key.underlay),
                        Some(owner_snapshot),
                    ),
                    observed_at,
                )
            });
            let effective_custody = owner_custody.filter(|custody| {
                ordered_custody_bulk_regime(lane, self.data_bytes())
                    || !matches!(custody, OrderedCarrierCustody::Progressing { .. })
            });
            let fast_deadline = match effective_custody {
                None | Some(OrderedCarrierCustody::Stalled) => Some(timing.fallback_at),
                Some(OrderedCarrierCustody::Delivered) => Some(
                    timing
                        .fallback_at
                        .checked_add(
                            timing
                                .fallback_at
                                .saturating_duration_since(timing.assignment_at),
                        )
                        .unwrap_or(timing.fallback_at),
                ),
                Some(OrderedCarrierCustody::Progressing { .. }) => None,
            }?;
            if fast_deadline <= observed_at {
                return None;
            }
            next_deadline = Some(next_deadline.map_or(fast_deadline, |old| old.min(fast_deadline)));
            if boundary < scored.end {
                range.end = boundary;
                continue;
            }
            return Some(ResponsePreparedRecoveryObservation {
                candidate: None,
                next_deadline,
                refusal: ResponseRefusal::temporal_hint(
                    send_stream,
                    binding,
                    lane,
                    next_deadline,
                    observed_at,
                ),
            });
        }
    }

    /// First offer a matured, covered contiguous frontier to a vacant target
    /// when credit is exhausted or an applied receiver report proves that head
    /// missing. Otherwise preserve the ordinary accepted-coverage pipeline.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn next_prepared_recovery(
        &self,
        binding: &ResponseStreamBinding,
        send_stream: &ReliableSendStream,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        targets: &[ResponseSenderPathTarget],
        ready: &[ResponseAcquisitionOutputId],
        observed_at: Instant,
    ) -> ResponsePreparedRecoveryObservation {
        self.next_prepared_recovery_with_custody(
            binding,
            send_stream,
            authoritative_ack,
            lane,
            targets,
            ready,
            observed_at,
            false,
        )
    }

    /// Revalidates prepared recovery inside `ControllerActivationFence` using
    /// only pre-fence cached carrier custody so Quinn `conn.state` is never
    /// acquired beneath Product/fence locks.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn next_prepared_recovery_cached(
        &self,
        binding: &ResponseStreamBinding,
        send_stream: &ReliableSendStream,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        targets: &[ResponseSenderPathTarget],
        ready: &[ResponseAcquisitionOutputId],
        observed_at: Instant,
    ) -> ResponsePreparedRecoveryObservation {
        self.next_prepared_recovery_with_custody(
            binding,
            send_stream,
            authoritative_ack,
            lane,
            targets,
            ready,
            observed_at,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn next_prepared_recovery_with_custody(
        &self,
        binding: &ResponseStreamBinding,
        send_stream: &ReliableSendStream,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        targets: &[ResponseSenderPathTarget],
        ready: &[ResponseAcquisitionOutputId],
        observed_at: Instant,
        use_cached_custody: bool,
    ) -> ResponsePreparedRecoveryObservation {
        let scope = OffsetRange {
            start: send_stream.data_ack_frontier(),
            end: send_stream.next_offset(),
        };
        let first_retained = send_stream.first_retained_range_in_scope(scope);
        // The selection-quantum fold below is empty without a ready target,
        // and no recovery range exists when retained is empty. In either case
        // debt cannot reach an admission decision. Keep the same coherent
        // suppression/deadline observation for the remaining wake behavior.
        let copy_work = binding
            .observe_prepared_copy_work(observed_at, first_retained.is_some() && !ready.is_empty());
        let covered = &copy_work.covered;
        let mut next_deadline = copy_work.next_deadline;
        // Both the exceptional frontier attempt and the ordinary fallback are
        // one discovery observation. Reuse one coherent slot-debt snapshot if
        // the first range falls through; final admission still revalidates it.
        let mut target_copy_debts = None;
        let mut exceptional_attempted = false;
        if (send_stream.next_offset() == send_stream.peer_max_offset()
            || authoritative_ack.reports_frontier(send_stream))
            && let Some(range) = first_retained
            && range.start == send_stream.data_ack_frontier()
            && covered
                .iter()
                .any(|copy| copy.start <= range.start && copy.end > range.start)
        {
            exceptional_attempted = true;
            let exceptional = self.prepared_recovery_for_range(
                binding,
                &copy_work,
                send_stream,
                authoritative_ack,
                lane,
                targets,
                ready,
                observed_at,
                range,
                true,
                next_deadline,
                &mut target_copy_debts,
                use_cached_custody,
            );
            if exceptional.candidate.is_some() {
                return exceptional;
            }
            next_deadline = exceptional.next_deadline;
        }
        let Some(range) = send_stream.first_retained_range_not_covered(scope, covered) else {
            return ResponsePreparedRecoveryObservation {
                candidate: None,
                next_deadline,
                refusal: if !exceptional_attempted && self.is_empty() {
                    first_retained.and_then(|head| {
                        ResponseRefusal::covered(
                            send_stream,
                            copy_work.recovery_revision,
                            lane,
                            head.start,
                            next_deadline,
                            observed_at,
                        )
                    })
                } else {
                    None
                },
            };
        };
        let mut observation = self.prepared_recovery_for_range(
            binding,
            &copy_work,
            send_stream,
            authoritative_ack,
            lane,
            targets,
            ready,
            observed_at,
            range,
            false,
            next_deadline,
            &mut target_copy_debts,
            use_cached_custody,
        );
        if exceptional_attempted {
            observation.refusal = None;
        }
        observation
    }

    #[allow(clippy::too_many_arguments)]
    fn prepared_recovery_for_range(
        &self,
        binding: &ResponseStreamBinding,
        copy_work: &crate::runtime::stream::response::ResponsePreparedCopyObservation<'_>,
        send_stream: &ReliableSendStream,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        targets: &[ResponseSenderPathTarget],
        ready: &[ResponseAcquisitionOutputId],
        observed_at: Instant,
        mut range: OffsetRange,
        credit_frontier: bool,
        next_deadline: Option<Instant>,
        target_copy_debts: &mut Option<SmallVec<[usize; 4]>>,
        use_cached_custody: bool,
    ) -> ResponsePreparedRecoveryObservation {
        let mux_limits = binding.mux_limits();
        let mut result = ResponsePreparedRecoveryObservation {
            candidate: None,
            next_deadline,
            refusal: None,
        };
        for queued in self.queue.queued_reinjection_ranges() {
            if queued.start <= range.start && queued.end > range.start {
                return result;
            }
            if queued.start > range.start {
                range.end = range.end.min(queued.start);
            }
        }
        if let Some(gap) = authoritative_ack
            .gaps()
            .iter()
            .find(|gap| gap.start <= range.start && gap.end > range.start)
        {
            range.end = range.end.min(gap.end);
        }
        let full_gap_end = range.end;
        let range_bytes = flight_interval_bytes(range.start, range.end);
        let mut selection_quantum = 0usize;
        for target in targets {
            if !ready.contains(&ResponseAcquisitionOutputId::from(target)) {
                continue;
            }
            selection_quantum = selection_quantum.max(adaptive_reliable_relay_reinjection_bytes(
                Some(response_completion_snapshot(target)),
                lane,
                mux_limits,
            ));
            if selection_quantum >= range_bytes {
                break;
            }
        }
        let selection_quantum = reliable_live_frontier_reinjection_limit_bytes(
            selection_quantum,
            selection_quantum,
            range_bytes,
            send_stream.reinjection_bytes(),
            mux_limits,
        );
        if selection_quantum == 0 {
            return result;
        }
        range.end = range
            .end
            .min(range.start.saturating_add(selection_quantum as u64));
        loop {
            let Some(frontier) = binding.live_owner_uniform_frontier(range) else {
                return result;
            };
            if frontier.owners.len() != 1 {
                return result;
            }
            let scored = frontier.range;
            let proven = authoritative_ack
                .gaps()
                .iter()
                .any(|gap| gap.start <= scored.start && gap.end >= scored.end);
            let owner = frontier.owners[0];
            let owner_target = targets.iter().find(|target| {
                target.observation.key == owner.key
                    && target.observation.incarnation == owner.incarnation
            });
            let owner_snapshot = owner_target.map(response_completion_snapshot);
            let Some((timing, boundary, custody_mark)) =
                binding.observe_prepared_recovery_clock(scored, |identity| {
                    targets
                        .iter()
                        .find(|target| {
                            target.observation.key == identity.key
                                && target.observation.incarnation == identity.incarnation
                        })
                        .map(response_completion_snapshot)
                })
            else {
                return result;
            };
            // The ordered owner's custody says whether in-transit bytes need
            // repair; a later ACK behind a progressing FIFO is reordering.
            // In the bulk regime a copy displaces this stream's own fresh
            // data, so progressing custody is the authority. A short or
            // completing transfer keeps the time-threshold race unless the
            // owner has delivered or stalled. Credit-frontier repair keeps
            // its own fallback authority.
            let owner_fifo = custody_mark.filter(|_| !credit_frontier).and_then(|mark| {
                let custody = if use_cached_custody {
                    binding.output_cached_carrier_custody(owner, mark)?
                } else {
                    binding.output_carrier_custody(owner, mark)?
                };
                Some((custody, mark.fifo_end))
            });
            let owner_custody = owner_fifo.and_then(|(custody, fifo_end)| {
                custody.project(
                    timing.assignment_at,
                    fifo_end,
                    reliable_data_retransmission_interval(Some(owner.key.underlay), owner_snapshot),
                    observed_at,
                )
            });
            let effective_custody = owner_custody.filter(|custody| {
                ordered_custody_bulk_regime(lane, self.data_bytes())
                    || !matches!(custody, OrderedCarrierCustody::Progressing { .. })
            });
            // Fast path for steady-state bulk without an ACK gap or
            // progressing custody: deadline depends solely on `timing` (and
            // delivered/stalled custody), so return before extracting frames
            // or scoring all alternates.
            let fast_deadline = if !proven && !credit_frontier && lane == TrafficClass::Throughput {
                match effective_custody {
                    None | Some(OrderedCarrierCustody::Stalled) => Some(timing.fallback_at),
                    Some(OrderedCarrierCustody::Delivered) => Some(
                        timing
                            .fallback_at
                            .checked_add(
                                timing
                                    .fallback_at
                                    .saturating_duration_since(timing.assignment_at),
                            )
                            .unwrap_or(timing.fallback_at),
                    ),
                    // For Progressing custody with !proven, `custody_deadline`
                    // is always >= `timing.fallback_at.min(lapses_at)` for any
                    // alternate completion. When source bytes are present (no
                    // refusal proof is built), check that lower bound before
                    // extracting frames or scoring all alternates.
                    Some(OrderedCarrierCustody::Progressing { lapses_at, .. })
                        if self.data_bytes() > 0 =>
                    {
                        Some(timing.fallback_at.min(lapses_at))
                    }
                    Some(OrderedCarrierCustody::Progressing { .. }) => None,
                }
            } else {
                None
            };
            if let Some(deadline) = fast_deadline.filter(|&deadline| deadline > observed_at) {
                result.next_deadline = Some(
                    result
                        .next_deadline
                        .map_or(deadline, |old| old.min(deadline)),
                );
                if boundary < scored.end {
                    range.end = boundary;
                    continue;
                }
                if owner.key.underlay == crate::protocol::UnderlayProtocol::Tcp
                    && self.is_empty()
                    && authoritative_ack.gap_at(range.start).is_none()
                {
                    result.refusal = ResponseRefusal::temporal_hint(
                        send_stream,
                        binding,
                        lane,
                        result.next_deadline,
                        observed_at,
                    );
                }
                return result;
            }
            let Some(frames) = exact_contiguous_retransmission_frames(send_stream, scored) else {
                return result;
            };
            let preview = &frames[0];
            let owner_completion = owner_snapshot
                .and_then(|snapshot| scheduler::score_path(snapshot, lane, 0))
                .filter(|score| score.eta_ms.is_finite())
                .map(|score| Duration::from_secs_f64(score.eta_ms.max(0.0) / 1_000.0));
            let mut avoid = frontier
                .avoid
                .iter()
                .map(|identity| (identity.key, identity.incarnation))
                .collect::<Vec<_>>();
            if credit_frontier {
                // A different physical output in an already occupied configured
                // slot is not an executable rescue. Do not let it hide normal
                // later recovery until final Apply discovers the same debt.
                avoid.extend(binding.reinjection_avoid_outputs_for_frame(preview));
            }
            let target_copy_debts = target_copy_debts.get_or_insert_with(|| {
                let ready_identities = targets
                    .iter()
                    .filter(|target| ready.contains(&ResponseAcquisitionOutputId::from(*target)))
                    .map(|target| ServerReinjectionOutputIdentity {
                        key: target.observation.key,
                        incarnation: target.observation.incarnation,
                    })
                    .collect::<SmallVec<[_; 4]>>();
                let ready_debts = copy_work.accepted_debts(&ready_identities);
                let mut debts = SmallVec::<[usize; 4]>::new();
                debts.resize(targets.len(), 0);
                for ((index, _), debt) in targets
                    .iter()
                    .enumerate()
                    .filter(|(_, target)| {
                        ready.contains(&ResponseAcquisitionOutputId::from(*target))
                    })
                    .zip(ready_debts)
                {
                    debts[index] = debt;
                }
                debts
            });
            let mut available = SmallVec::<[(&ResponseSenderPathTarget, usize); 4]>::new();
            for (target, accepted_copy_debt) in
                targets.iter().zip(target_copy_debts.iter().copied())
            {
                if !ready.contains(&ResponseAcquisitionOutputId::from(target)) {
                    continue;
                }
                let identity = ServerReinjectionOutputIdentity {
                    key: target.observation.key,
                    incarnation: target.observation.incarnation,
                };
                if reliable_reinjection_service_limit_bytes(
                    ReliableReinjectionTargetWork::new(
                        Some(response_completion_snapshot(target)),
                        self.queue
                            .response_target_queued_reinjection_bytes(identity, false),
                        accepted_copy_debt,
                    ),
                    send_stream.reinjection_bytes(),
                    mux_limits,
                ) > 0
                {
                    available.push((target, accepted_copy_debt));
                }
            }
            let mut target = select_response_frame_path_for_extent(
                available.iter().map(|&(target, _)| target),
                lane,
                preview,
                CarrierEmitMode::Classified,
                &avoid,
                Some(if proven {
                    RelaySendCause::PersistentAckGapReinjection
                } else {
                    RelaySendCause::TailReinjection
                }),
                flight_interval_bytes(scored.start, scored.end),
            );
            let scored_bytes = flight_interval_bytes(scored.start, scored.end);
            let completion = target.and_then(|target| {
                alternate_repair_completion(
                    binding,
                    owner.key.underlay,
                    effective_custody,
                    target,
                    lane,
                    scored_bytes,
                    use_cached_custody,
                )
            });
            let deadline = match effective_custody {
                Some(custody) => timing.custody_deadline(completion, custody, proven, observed_at),
                None if proven && !credit_frontier => timing
                    .target_deadline(completion, owner_completion, observed_at)
                    .unwrap_or(timing.fallback_at),
                None => timing.fallback_at,
            };
            // A scoped ACK need not describe the unacknowledged prefix.
            // Only defer behind a head that the receiver actually reported
            // missing. A copy covering an unknown prefix proves no such gap.
            let deadline = if deadline <= observed_at
                && observed_at < timing.fallback_at
                && proven
                && lane.is_bulk()
                && authoritative_ack.reports_frontier(send_stream)
                && scored.start > send_stream.data_ack_frontier()
                && owner.key.underlay == crate::protocol::UnderlayProtocol::Tcp
                && effective_custody.is_none()
                && owner_target.is_some_and(|t| {
                    t.product_admission_active && !t.observation.stale_for_original_data
                })
                && let Some(((custody, end), alternate)) = owner_fifo.zip(completion)
            {
                custody
                    .tcp_prefix_recheck(
                        end,
                        timing,
                        reliable_data_retransmission_interval(
                            Some(owner.key.underlay),
                            owner_snapshot,
                        ),
                        alternate,
                        observed_at,
                    )
                    .unwrap_or(deadline)
            } else {
                deadline
            };
            // Only a not-yet-due completion needs speculative authority.
            // Raw historical copy debt cannot grant traversal past a spent head.
            // The first and widened prefixes use the same selected output
            // and the same clocks. A marginal estimate can advance only a
            // currently unavailable opportunity. It cannot revoke an
            // existing race or weaken the active ordered-owner comparison.
            let head_window = |alternate: &ResponseSenderPathTarget, bytes| {
                let owner_rttvar = owner_snapshot
                    .map(|snapshot| snapshot.peer_timing())
                    .filter(|timing| timing.is_observed())
                    .map_or(Duration::ZERO, |timing| {
                        let ms = timing.rttvar_ms();
                        if ms.is_finite() && ms > 0.0 {
                            Duration::from_secs_f64(ms / 1_000.0)
                        } else {
                            Duration::ZERO
                        }
                    });
                let full = alternate_repair_completion(
                    binding,
                    owner.key.underlay,
                    effective_custody,
                    alternate,
                    lane,
                    bytes,
                    use_cached_custody,
                )?;
                let window = |eta| {
                    reported_head_window(
                        timing,
                        owner_completion,
                        effective_custody,
                        owner_custody,
                        owner_rttvar,
                        eta,
                        observed_at,
                    )
                };
                let regular = window(full);
                if matches!(regular, Some(ReportedHeadRace::Ready { .. }))
                    || matches!(
                        effective_custody,
                        Some(OrderedCarrierCustody::Progressing { .. })
                    )
                {
                    return regular;
                }
                let Some((cost, end)) = measured_head_service(alternate, bytes, observed_at)
                    .filter(|(eta, _)| *eta < full)
                else {
                    return regular;
                };
                match window(cost) {
                    Some(ReportedHeadRace::Ready { expires_at }) => Some(ReportedHeadRace::Ready {
                        expires_at: expires_at.min(end),
                    }),
                    Some(ReportedHeadRace::Pending { ready_at }) => {
                        let next = match regular {
                            Some(ReportedHeadRace::Pending { ready_at: old }) => ready_at.min(old),
                            _ => ready_at,
                        };
                        Some(ReportedHeadRace::Pending {
                            ready_at: next.min(end),
                        })
                    }
                    None => regular,
                }
            };
            let mut head_race_ready_at = None;
            let head_race = if deadline > observed_at
                && !credit_frontier
                && lane == TrafficClass::Throughput
                && proven
                && scored.start == send_stream.data_ack_frontier()
                && !matches!(owner_custody, Some(OrderedCarrierCustody::Delivered))
                && owner_target.is_some_and(|t| {
                    t.product_admission_active
                        && !t.observation.stale_for_original_data
                        && !t.observation.product_assignment_qualified
                }) {
                select_response_frame_path_for_extent(
                    available
                        .iter()
                        .map(|&(t, _)| t)
                        .filter(|t| t.observation.product_assignment_qualified),
                    lane,
                    preview,
                    CarrierEmitMode::Classified,
                    &avoid,
                    Some(RelaySendCause::PersistentAckGapReinjection),
                    scored_bytes,
                )
                .and_then(|alternate| {
                    match head_window(alternate, scored_bytes)? {
                        ReportedHeadRace::Ready { expires_at } => Some((alternate, expires_at)),
                        ReportedHeadRace::Pending { ready_at } => {
                            head_race_ready_at = Some(ready_at);
                            None
                        }
                    }
                })
            } else {
                None
            };
            let early_prefix = (!credit_frontier
                && deadline > observed_at
                && (lane == TrafficClass::Latency || head_race.is_some()))
            .then(|| binding.uncopied_completion_prefix(scored))
            .flatten();
            if let Some(prefix) = early_prefix
                && prefix.end < scored.end
            {
                range.end = prefix.end;
                continue;
            }
            let early_completion_copy = early_prefix.is_some() && lane == TrafficClass::Latency;
            if let Some((alternate, _)) = head_race.filter(|_| early_prefix.is_some()) {
                if boundary < scored.end {
                    range.end = boundary;
                    continue;
                }
                target = Some(alternate);
            } else if early_completion_copy && proven {
                // This is bounded completion authority, not an assertion of
                // measured bulk service. Rank ordinary admissible startup
                // targets too, from the same captured observation.
                target = select_response_frame_path_for_extent(
                    available.iter().map(|&(target, _)| target),
                    lane,
                    preview,
                    CarrierEmitMode::Classified,
                    &avoid,
                    Some(RelaySendCause::TailReinjection),
                    flight_interval_bytes(scored.start, scored.end),
                );
            }
            if deadline > observed_at {
                let next_wake = head_race_ready_at.map_or(deadline, |at| deadline.min(at));
                result.next_deadline = Some(
                    result
                        .next_deadline
                        .map_or(next_wake, |old| old.min(next_wake)),
                );
                if early_prefix.is_none() {
                    if boundary < scored.end {
                        range.end = boundary;
                        continue;
                    }
                    if !credit_frontier
                        && lane == TrafficClass::Throughput
                        && owner.key.underlay == crate::protocol::UnderlayProtocol::Tcp
                        && self.is_empty()
                        && authoritative_ack.gap_at(range.start).is_none()
                    {
                        result.refusal = ResponseRefusal::temporal_hint(
                            send_stream,
                            binding,
                            lane,
                            result.next_deadline,
                            observed_at,
                        );
                    }
                    return result;
                }
            }
            let Some(target) = target else {
                return result;
            };
            // Do not dump a bulk repair onto a massively slower ready alternate
            // (e.g. an 8%-loss 200 ms QUIC link or slow TCP sibling) when a
            // strictly faster non-ready regular peer with an active, non-stalled
            // carrier custody liveness clock is merely busy draining a frame.
            // Aging the non-ready peer's silence linearly against its custody
            // clock and PTO lapse deadline preserves deadlock-free failover.
            if !early_completion_copy
                && head_race.is_none()
                && lane.is_bulk()
                && owner_target.is_some()
                && !matches!(owner_custody, Some(OrderedCarrierCustody::Stalled))
                && let Some(selected_eta) = completion
            {
                let mut faster_wait_deadline: Option<Instant> = None;
                for peer in targets {
                    if (peer.observation.key == target.observation.key
                        && peer.observation.incarnation == target.observation.incarnation)
                        || ready.contains(&ResponseAcquisitionOutputId::from(peer))
                        || avoid.contains(&(peer.observation.key, peer.observation.incarnation))
                        || !peer.product_admission_active
                        || peer.observation.stale_for_original_data
                    {
                        continue;
                    }
                    let peer_snap = response_completion_snapshot(peer);
                    if scheduler::path_is_backup(peer_snap)
                        || peer_snap.policy.expensive
                        || !scheduler::path_is_schedulable(peer_snap, lane)
                    {
                        continue;
                    }
                    let custody = peer.observation.custody;
                    let Some(progress_at) = custody
                        .progress_at
                        .filter(|_| custody.outstanding_bytes > 0)
                    else {
                        continue;
                    };
                    let recovery_interval =
                        crate::model::timing::peer_pto_from_snapshot(Some(peer_snap));
                    let lapses_at = progress_at.checked_add(recovery_interval);
                    if lapses_at.is_some_and(|d| observed_at >= d) {
                        continue;
                    }
                    let peer_grace = custody
                        .min_rtt
                        .or_else(|| {
                            Duration::try_from_secs_f64(
                                peer_snap.peer_timing().srtt_ms().max(1.0) / 1_000.0,
                            )
                            .ok()
                        })
                        .unwrap_or(Duration::from_millis(1))
                        .max(Duration::from_millis(1));
                    let peer_silence = observed_at
                        .saturating_duration_since(progress_at)
                        .saturating_sub(peer_grace);
                    let Some(peer_eta) = alternate_repair_completion(
                        binding,
                        owner.key.underlay,
                        effective_custody,
                        peer,
                        lane,
                        scored_bytes,
                        use_cached_custody,
                    ) else {
                        continue;
                    };
                    let projected_peer = peer_eta
                        .saturating_add(peer_silence)
                        .saturating_add(peer_grace);
                    if projected_peer >= selected_eta {
                        continue;
                    }
                    let peer_id = ServerReinjectionOutputIdentity {
                        key: peer.observation.key,
                        incarnation: peer.observation.incarnation,
                    };
                    let peer_debt = copy_work
                        .accepted_debts(&[peer_id])
                        .first()
                        .copied()
                        .unwrap_or(0);
                    if reliable_reinjection_service_limit_bytes(
                        ReliableReinjectionTargetWork::new(
                            Some(peer_snap),
                            self.queue
                                .response_target_queued_reinjection_bytes(peer_id, false),
                            peer_debt,
                        ),
                        send_stream.reinjection_bytes(),
                        mux_limits,
                    ) == 0
                    {
                        continue;
                    }
                    let gap = selected_eta.saturating_sub(peer_eta.saturating_add(peer_grace));
                    let min_wake = observed_at
                        .checked_add(Duration::from_millis(1))
                        .unwrap_or(observed_at);
                    let crossing = progress_at.checked_add(peer_grace.saturating_add(gap));
                    let wake = match (crossing, lapses_at) {
                        (Some(c), Some(l)) => c.min(l),
                        (Some(c), None) => c,
                        (None, Some(l)) => l,
                        (None, None) => min_wake,
                    }
                    .max(min_wake);
                    faster_wait_deadline =
                        Some(faster_wait_deadline.map_or(wake, |old| old.min(wake)));
                }
                if let Some(wake) = faster_wait_deadline {
                    result.next_deadline =
                        Some(result.next_deadline.map_or(wake, |old| old.min(wake)));
                    return result;
                }
            }
            let identity = ServerReinjectionOutputIdentity {
                key: target.observation.key,
                incarnation: target.observation.incarnation,
            };
            let snapshot = response_completion_snapshot(target);
            let accepted_copy_debt = available
                .iter()
                .find(|(candidate, _)| {
                    candidate.observation.key == identity.key
                        && candidate.observation.incarnation == identity.incarnation
                })
                .map(|(_, debt)| *debt)
                .expect("selected prepared-recovery target belongs to available candidates");
            let target_service = reliable_reinjection_service_limit_bytes(
                ReliableReinjectionTargetWork::new(
                    Some(snapshot),
                    self.queue
                        .response_target_queued_reinjection_bytes(identity, false),
                    accepted_copy_debt,
                ),
                send_stream.reinjection_bytes(),
                mux_limits,
            );
            let mut head_race = head_race;
            let (repair_base_bytes, repair_selection_quantum, repair_scored_end) =
                if let Some((hr_target, _)) = head_race {
                    // When speculative `head_race` rescues the exact blocked
                    // head-of-line Original chunk of an unqualified slow owner
                    // onto a qualified faster target, rescue the full uniform
                    // uncopied single-assignment chunk (up to one bulk quantum)
                    // in one RTT rather than slicing a 64 KiB blocked frame
                    // into 4-5 sequential 14.6 KiB RTT staircases. Ordinary
                    // `persistent_ack_gap` / `tail_reinjection` repairs keep
                    // the IW10 bound.
                    let bulk_quantum =
                        crate::model::capacity::reliable_bulk_carrier_feed_quantum_bytes(
                            mux_limits,
                        );
                    let widened_cap =
                        full_gap_end.min(scored.start.saturating_add(bulk_quantum as u64));
                    let widened = if widened_cap > scored.end {
                        binding
                            .uncopied_completion_prefix(OffsetRange {
                                start: scored.start,
                                end: widened_cap,
                            })
                            .filter(|prefix| prefix.end > scored.end)
                            .and_then(|prefix| {
                                let (widened_timing, widened_boundary, _) = binding
                                    .observe_prepared_recovery_clock(prefix, |id| {
                                        targets
                                            .iter()
                                            .find(|t| {
                                                t.observation.key == id.key
                                                    && t.observation.incarnation == id.incarnation
                                            })
                                            .map(response_completion_snapshot)
                                    })?;
                                (widened_boundary > scored.end
                                    && widened_timing.assignment_at == timing.assignment_at)
                                    .then_some(widened_boundary)
                            })
                            .and_then(|widened_boundary| {
                                binding
                                    .live_owner_uniform_frontier(OffsetRange {
                                        start: scored.start,
                                        end: widened_boundary,
                                    })
                                    .filter(|full_frontier| {
                                        full_frontier.range.end > scored.end
                                            && full_frontier.owners == [owner]
                                            && full_frontier.owner_assignments.as_slice()
                                                == [(owner, timing.assignment_at)]
                                            && !full_frontier.avoid.contains(&identity)
                                    })
                            })
                            .and_then(|full_frontier| {
                                let full_bytes =
                                    flight_interval_bytes(scored.start, full_frontier.range.end);
                                match head_window(hr_target, full_bytes)? {
                                    ReportedHeadRace::Ready { expires_at } => {
                                        Some((full_frontier.range.end, expires_at))
                                    }
                                    ReportedHeadRace::Pending { .. } => None,
                                }
                            })
                    } else {
                        None
                    };
                    if let Some((widened_end, widened_expires_at)) = widened {
                        head_race = Some((hr_target, widened_expires_at));
                        (bulk_quantum, bulk_quantum, widened_end)
                    } else {
                        (
                            adaptive_reliable_relay_reinjection_bytes(
                                Some(snapshot),
                                lane,
                                mux_limits,
                            ),
                            selection_quantum,
                            scored.end,
                        )
                    }
                } else {
                    (
                        adaptive_reliable_relay_reinjection_bytes(Some(snapshot), lane, mux_limits),
                        selection_quantum,
                        scored.end,
                    )
                };
            let extent = reliable_live_frontier_reinjection_limit_bytes(
                repair_base_bytes,
                repair_selection_quantum,
                flight_interval_bytes(scored.start, repair_scored_end),
                send_stream.reinjection_bytes(),
                mux_limits,
            )
            .min(target_service);
            if extent == 0 {
                return result;
            }
            let Some(frames) = exact_contiguous_retransmission_frames(
                send_stream,
                OffsetRange {
                    start: scored.start,
                    end: scored.start.saturating_add(extent as u64),
                },
            ) else {
                return result;
            };
            let cause = if proven && !early_completion_copy {
                RelaySendCause::persistent_server_ack_gap_reinjection(identity, snapshot)
            } else {
                RelaySendCause::response_completion_tail_reinjection(identity, snapshot)
            };
            let authority = if credit_frontier {
                let Some((start, end, _)) =
                    crate::protocol::frame::reliable_stream_frame_extent(&frames[0])
                else {
                    return result;
                };
                let range = OffsetRange { start, end };
                let Some(exact) = binding.live_owner_uniform_frontier(range) else {
                    return result;
                };
                if exact.range != range || exact.owners != [owner] {
                    return result;
                }
                let reported_gap = if send_stream.next_offset() == send_stream.peer_max_offset() {
                    None
                } else {
                    let Some(proof) = authoritative_ack.prove_frontier_gap(send_stream, range)
                    else {
                        return result;
                    };
                    Some(proof)
                };
                ResponseCopyAuthority::CreditFrontier(ResponseCreditFrontierProof {
                    range,
                    owner,
                    owner_assignments: exact.owner_assignments,
                    fallback_at: timing.fallback_at,
                    reported_gap,
                })
            } else if early_completion_copy {
                ResponseCopyAuthority::LatencyCompletion
            } else if let Some((_, expires_at)) = head_race {
                let Some((start, end, _)) =
                    crate::protocol::frame::reliable_stream_frame_extent(&frames[0])
                else {
                    return result;
                };
                let Some(gap) =
                    authoritative_ack.prove_frontier_gap(send_stream, OffsetRange { start, end })
                else {
                    return result;
                };
                ResponseCopyAuthority::ReportedHead {
                    gap,
                    owner,
                    assignment_at: timing.assignment_at,
                    expires_at,
                }
            } else {
                ResponseCopyAuthority::Due
            };
            result.candidate = Some(ResponsePreparedRecoveryCandidate {
                authority,
                frame: frames[0].clone(),
                target: ResponseDispatchTarget::from(target),
                cause,
                lane,
            });
            return result;
        }
    }

    /// Exact normal repair queue Apply after the caller repeats the candidate
    /// query under the selected Native shape and final Product lock.
    pub(in crate::runtime) fn commit_prepared_recovery(
        &mut self,
        binding: &ResponseStreamBinding,
        send_stream: &ReliableSendStream,
        candidate: &ResponsePreparedRecoveryCandidate,
        ready: &ReliableWriterReadyGuard,
        current_native_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
    ) -> Result<Instant, RuntimeError> {
        let Some((start, end, _)) =
            crate::protocol::frame::reliable_stream_frame_extent(&candidate.frame)
        else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        let range = OffsetRange { start, end };
        if candidate.authority.credit_frontier().is_some_and(|proof| {
            proof.reported_gap.map_or_else(
                || send_stream.next_offset() != send_stream.peer_max_offset(),
                |gap| !gap.matches_frontier(send_stream, range),
            ) || start != send_stream.data_ack_frontier()
                || proof.range != range
                || proof.fallback_at > Instant::now()
        }) {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        if let ResponseCopyAuthority::ReportedHead {
            gap, expires_at, ..
        } = &candidate.authority
            && (!gap.matches_frontier(send_stream, range) || Instant::now() >= *expires_at)
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        if candidate
            .authority
            .early_lane()
            .is_some_and(|lane| candidate.lane != lane || binding.lane() != lane)
            || self.queue.has_queued_reinjection_overlap(&candidate.frame)
            || (candidate.authority.credit_frontier().is_none()
                && binding
                    .reinjection_suppression_deadline(&candidate.frame)
                    .is_some())
            || exact_contiguous_retransmission_frames(send_stream, range).is_none_or(|frames| {
                frames.len() != 1
                    || !revalidated_recovery_frames_equal(&frames[0], &candidate.frame)
            })
            || response_reinjection_avoid_outputs(binding, &candidate.frame, candidate.cause)
                .contains(&(candidate.target.key, candidate.target.incarnation))
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let identity = ServerReinjectionOutputIdentity {
            key: candidate.target.key,
            incarnation: candidate.target.incarnation,
        };
        let deadline = binding.try_enqueue_prepared_recovery_with_shape(
            &candidate.target,
            &candidate.frame,
            candidate.lane,
            self.queue
                .response_target_queued_reinjection_bytes(identity, false),
            send_stream.reinjection_bytes(),
            current_native_shape,
            ready,
            &candidate.authority,
        )?;
        self.optional_reinjection
            .record_reinjection(reliable_stream_frame_accounted_bytes(&candidate.frame));
        Ok(deadline)
    }

    fn reinjection_service_model(
        &self,
        send_stream: &ReliableSendStream,
        exclude_front_work: bool,
        require_full_frame: bool,
    ) -> ResponseReinjectionServiceModel<'_> {
        ResponseReinjectionServiceModel {
            queue: &self.queue,
            exclude_front_work,
            reinjection_debt_bytes: send_stream.reinjection_bytes(),
            require_full_frame,
        }
    }

    pub(in crate::runtime) fn reinjection_service_limit_for_target(
        &self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        identity: ServerReinjectionOutputIdentity,
        snapshot: PathSnapshot,
        exclude_front_work: bool,
        mux_limits: MuxLimits,
    ) -> usize {
        let accepted_reinjection_bytes = match &path_stream.output {
            ReliablePathStreamOutput::Switchable(binding) => {
                binding.accepted_reinjected_data_in_flight_bytes_at(identity)
            }
            ReliablePathStreamOutput::Fixed(fixed) => {
                if identity != fixed.reinjection_output_identity() {
                    return 0;
                }
                fixed.accepted_reinjected_data_in_flight_bytes_at(identity)
            }
        };
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(
                Some(snapshot),
                self.queue
                    .response_target_queued_reinjection_bytes(identity, exclude_front_work),
                accepted_reinjection_bytes,
            ),
            send_stream.reinjection_bytes(),
            mux_limits,
        )
    }

    pub(in crate::runtime) fn try_send_requalification_probe(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        lane: TrafficClass,
        mux_limits: MuxLimits,
    ) -> Result<RequalificationAttempt<ServerReinjectionOutputIdentity>, RuntimeError> {
        let budget = self.optional_reinjection.budget(
            sender_optional_reinjection_startup_floor_bytes(mux_limits),
            self.performance,
        );
        let minimum = sender_reinjection_minimum_useful_attempt_bytes(mux_limits);
        let byte_limit = minimum.min(budget.remaining_bytes().max(minimum));
        let attempt = path_stream.try_enqueue_response_requalification_probe(
            send_stream,
            lane,
            byte_limit,
        )?;
        if let Some(bytes) = attempt.published_payload_bytes() {
            self.optional_reinjection.record_reinjection(bytes);
        }
        Ok(attempt)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn new(session_id: SessionId, stream_id: StreamId) -> Self {
        Self::new_with_performance(session_id, stream_id, MppPerformanceConfig::default())
    }

    pub(in crate::runtime) fn new_with_performance(
        session_id: SessionId,
        stream_id: StreamId,
        performance: MppPerformanceConfig,
    ) -> Self {
        Self {
            session_id,
            stream_id,
            queue: ReliableRelaySenderQueue::default(),
            performance,
            optional_reinjection: OptionalReinjectionLedger::default(),
            live_owner_frontier_floor: LiveOwnerFrontierFloorEpoch::default(),
            stale_response_recovery_generation: 0,
            terminal_fin_path: None,
        }
    }

    pub(in crate::runtime) fn stale_response_recovery_generation(&self) -> u64 {
        self.stale_response_recovery_generation
    }

    pub(in crate::runtime) fn ack_gap_reinjection_path_snapshot(
        &self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        normalized_ranges: &[OffsetRange],
        preview_limit: usize,
    ) -> Option<ServerAckGapReinjectionObservation> {
        let (frontier, horizon) = first_proven_ack_gap(normalized_ranges)?;
        let ReliablePathStreamOutput::Switchable(binding) = &path_stream.output else {
            return None;
        };
        let uniform_frontier = binding.live_owner_uniform_frontier(OffsetRange {
            start: frontier,
            end: horizon,
        })?;
        if uniform_frontier.owners.len() != 1 {
            return None;
        }
        let uniform_frontier_extent_bytes =
            flight_interval_bytes(uniform_frontier.range.start, uniform_frontier.range.end);
        let scoring_payload_bytes = preview_limit.min(uniform_frontier_extent_bytes);
        if scoring_payload_bytes == 0 {
            return None;
        }
        let scoring_range = OffsetRange {
            start: frontier,
            end: frontier.saturating_add(scoring_payload_bytes as u64),
        };
        let scoring_frontier = binding.live_owner_uniform_frontier(scoring_range)?;
        if scoring_frontier.range != scoring_range
            || scoring_frontier.owners != uniform_frontier.owners
            || scoring_frontier.avoid != uniform_frontier.avoid
        {
            return None;
        }
        let scoring_frames = exact_contiguous_retransmission_frames(send_stream, scoring_range)?;
        let preview = scoring_frames
            .first()
            .expect("non-empty exact cache prefix");
        let lane = path_stream.current_lane();
        let targets = binding.sender_path_targets(lane, scoring_payload_bytes);
        let target = select_observed_switchable_response_target_for_extent(
            path_stream,
            lane,
            preview,
            CarrierEmitMode::Classified,
            &response_reinjection_avoid_outputs(
                binding,
                preview,
                RelaySendCause::PersistentAckGapReinjection,
            ),
            Some(RelaySendCause::PersistentAckGapReinjection),
            Some(self.reinjection_service_model(send_stream, false, false)),
            scoring_payload_bytes,
            &targets,
        );
        let exact_owner = uniform_frontier.owners[0];
        let owner_snapshot = targets
            .iter()
            .find(|candidate| {
                candidate.observation.key == exact_owner.key
                    && candidate.observation.incarnation == exact_owner.incarnation
            })
            .map(response_completion_snapshot);
        let owner_completion = owner_snapshot
            // The retained frontier is already included in this output's
            // exact OriginalData debt; it is not a second new payload.
            .and_then(|snapshot| scheduler::score_path(snapshot, lane, 0))
            .filter(|score| score.eta_ms.is_finite())
            .map(|score| Duration::from_secs_f64(score.eta_ms.max(0.0) / 1000.0));
        let owner_recovery_timing = reliable_data_ack_gap_timing_for_assignments(
            &scoring_frontier.owner_assignments,
            |owner| {
                (
                    owner.key.underlay,
                    (owner == exact_owner).then_some(owner_snapshot).flatten(),
                )
            },
        )?;
        let target = target.and_then(|target| {
            let identity = ServerReinjectionOutputIdentity {
                key: target.observation.key,
                incarnation: target.observation.incarnation,
            };
            if uniform_frontier.avoid.contains(&identity) {
                return None;
            }
            let snapshot = response_completion_snapshot(&target);
            let score = scheduler::score_path(snapshot, lane, scoring_payload_bytes)?;
            let extra_loss_ms = scheduler::ordered_quantum_loss_reinjection_penalty_ms(
                snapshot,
                scoring_payload_bytes,
            );
            let eta_ms = score.eta_ms + extra_loss_ms;
            eta_ms.is_finite().then_some(ServerAckGapReinjectionTarget {
                identity,
                snapshot,
                completion: Duration::from_secs_f64(eta_ms.max(0.0) / 1000.0),
            })
        });
        Some(ServerAckGapReinjectionObservation {
            uniform_frontier_extent_bytes,
            owner_recovery_timing,
            #[cfg(test)]
            owner_snapshot,
            owner_completion,
            target,
        })
    }

    pub(in crate::runtime) fn reinjection_path_snapshot_for_frame(
        &self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        preview: &Frame,
        cause: RelaySendCause,
    ) -> Option<(ServerReinjectionOutputIdentity, PathSnapshot)> {
        self.reinjection_path_target_for_frame(
            path_stream,
            preview,
            cause,
            Some(self.reinjection_service_model(send_stream, false, true)),
        )
        .map(|target| {
            let identity = ServerReinjectionOutputIdentity {
                key: target.observation.key,
                incarnation: target.observation.incarnation,
            };
            (identity, response_completion_snapshot(&target))
        })
    }

    /// Selects a positive-service witness for a common frontier preview.
    /// Apply must shrink the queued prefix to this exact witness's K/A limits;
    /// ordinary preflight above continues to require the whole frame.
    pub(in crate::runtime) fn reinjection_frontier_preview_target_for_extent(
        &self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        preview: &Frame,
        cause: RelaySendCause,
        scoring_payload_bytes: usize,
    ) -> Option<(ServerReinjectionOutputIdentity, PathSnapshot)> {
        let ReliablePathStreamOutput::Switchable(binding) = &path_stream.output else {
            return None;
        };
        let avoid_outputs = response_reinjection_avoid_outputs(binding, preview, cause);
        select_switchable_response_target_for_extent(
            path_stream,
            path_stream.current_lane(),
            preview,
            CarrierEmitMode::Classified,
            &avoid_outputs,
            Some(cause),
            Some(self.reinjection_service_model(send_stream, false, false)),
            scoring_payload_bytes,
        )
        .map(|target| {
            let identity = ServerReinjectionOutputIdentity {
                key: target.observation.key,
                incarnation: target.observation.incarnation,
            };
            (identity, response_completion_snapshot(&target))
        })
    }

    fn reinjection_path_target_for_frame(
        &self,
        path_stream: &ReliablePathStream,
        preview: &Frame,
        cause: RelaySendCause,
        service_model: Option<ResponseReinjectionServiceModel<'_>>,
    ) -> Option<ResponseSenderPathTarget> {
        let ReliablePathStreamOutput::Switchable(binding) = &path_stream.output else {
            return None;
        };
        let avoid_outputs = response_reinjection_avoid_outputs(binding, preview, cause);
        let lane = path_stream.current_lane();
        select_switchable_response_target(
            path_stream,
            lane,
            preview,
            CarrierEmitMode::Classified,
            &avoid_outputs,
            Some(cause),
            service_model,
        )
    }

    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime) fn bytes(&self) -> usize {
        self.queue.bytes()
    }

    pub(in crate::runtime) fn data_bytes(&self) -> usize {
        self.queue.data_bytes()
    }

    pub(in crate::runtime) fn release_normalized_acked_reinjections(
        &mut self,
        ranges: &[OffsetRange],
    ) -> usize {
        self.queue.release_normalized_acked_reinjections(ranges)
    }

    pub(in crate::runtime) fn discard_unusable_tail_reinjections(
        &mut self,
        path_stream: &ReliablePathStream,
    ) -> usize {
        if !self.queue.has_reinjections() {
            return 0;
        }
        self.queue.discard_unusable_tail_reinjections(|frame| {
            path_stream.has_tail_reinjection_output_for_frame(frame)
        })
    }

    pub(in crate::runtime) fn discard_stale_bound_reinjections(
        &mut self,
        path_stream: &ReliablePathStream,
    ) -> usize {
        if !self.queue.has_reinjections() {
            return 0;
        }
        self.queue.discard_stale_bound_reinjections(|cause| {
            cause.server_bound_target().is_none_or(|target| {
                path_stream.has_output_incarnation(target.key, target.incarnation)
            }) && cause.persistent_client_target().is_none()
        })
    }

    pub(in crate::runtime) fn discard_resolved_stale_output_reinjections(
        &mut self,
        path_stream: &ReliablePathStream,
    ) -> usize {
        if !self.queue.has_reinjections() {
            return 0;
        }
        let active = path_stream.stale_response_original_outputs();
        self.queue
            .discard_resolved_stale_response_path_reinjections(|identity| {
                active.contains(&identity)
            })
    }

    pub(in crate::runtime) fn bound_reinjection_deadline(&self) -> Option<Instant> {
        self.queue.bound_reinjection_deadline()
    }

    pub(in crate::runtime) fn live_owner_frontier_floor_ready(&self, observed_at: Instant) -> bool {
        self.live_owner_frontier_floor.attempt_ready(observed_at)
    }

    pub(in crate::runtime) fn live_owner_frontier_floor_deadline(&self) -> Option<Instant> {
        self.live_owner_frontier_floor.next_attempt_at()
    }

    pub(in crate::runtime) fn record_live_owner_frontier_floor_attempt(
        &mut self,
        observed_at: Instant,
        recovery_interval: Duration,
    ) {
        self.live_owner_frontier_floor
            .record_accepted_attempt(observed_at, recovery_interval);
    }

    pub(in crate::runtime) fn record_live_owner_data_ack_frontier_progress(
        &mut self,
        observed_at: Instant,
    ) {
        self.live_owner_frontier_floor
            .record_data_ack_progress(observed_at);
    }

    pub(in crate::runtime) fn record_delivered_data(&mut self, bytes: usize) {
        self.optional_reinjection.record_delivered_data(bytes);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_reinjection_for_test(&mut self, bytes: usize) {
        self.optional_reinjection.record_reinjection(bytes);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn clear_queued_work_for_test(&mut self) {
        while self.queue.pop_front().is_some() {}
    }

    pub(in crate::runtime) fn publish_queue_bytes(&self, path_stream: &ReliablePathStream) {
        path_stream.set_sender_queue_bytes(self.queue.bytes());
    }

    #[cfg(test)]
    pub(in crate::runtime) fn queued_send_ready(&self) -> bool {
        self.queue.front().is_some()
    }

    pub(in crate::runtime) fn stream_id(&self) -> StreamId {
        self.stream_id
    }

    fn nondata_front(&self) -> Option<(ReliableWorkClass, &ReliableRelayQueuedWork)> {
        self.queue
            .front_reinjection()
            .map(|work| (ReliableWorkClass::Reinjection, work))
            .or_else(|| {
                (self.queue.data_bytes() == 0)
                    .then(|| self.queue.front())
                    .flatten()
            })
    }

    pub(in crate::runtime) fn queued_nondata_ready(&self) -> bool {
        self.nondata_front().is_some()
    }

    pub(in crate::runtime) fn front_nondata_has_carrier_credit_at_frontier(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        relay_lane: TrafficClass,
        _mux_limits: MuxLimits,
        _data_ack_outstanding_bytes: usize,
        _frontier_state: ReliableDataAckFrontierState,
    ) -> bool {
        let Some((_, queued)) = self.nondata_front() else {
            return false;
        };
        match &queued.kind {
            ReliableRelayQueuedWorkKind::Reinjection { frame, cause } => {
                response_frame_has_carrier_credit(
                    path_stream,
                    frame,
                    relay_lane,
                    CarrierEmitMode::Classified,
                    Some(*cause),
                    Some(self.reinjection_service_model(send_stream, true, true)),
                )
            }
            ReliableRelayQueuedWorkKind::Control(frame) => {
                let (lane, mode) = if queued.stream_ordered_carrier_emit {
                    (relay_lane, CarrierEmitMode::StreamOrdered)
                } else {
                    (TrafficClass::Control, CarrierEmitMode::Classified)
                };
                response_frame_has_carrier_credit(path_stream, frame, lane, mode, None, None)
            }
            ReliableRelayQueuedWorkKind::Data(_) => false,
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn front_has_carrier_credit_at_frontier(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        relay_lane: TrafficClass,
        mux_limits: MuxLimits,
        data_ack_outstanding_bytes: usize,
        frontier_state: ReliableDataAckFrontierState,
    ) -> bool {
        let Some((_, queued)) = self.queue.front() else {
            return false;
        };
        match &queued.kind {
            ReliableRelayQueuedWorkKind::Control(frame) => {
                let (carrier_lane, emit_mode) = if queued.stream_ordered_carrier_emit {
                    (relay_lane, CarrierEmitMode::StreamOrdered)
                } else {
                    (TrafficClass::Control, CarrierEmitMode::Classified)
                };
                response_frame_has_carrier_credit(
                    path_stream,
                    frame,
                    carrier_lane,
                    emit_mode,
                    None,
                    None,
                )
            }
            ReliableRelayQueuedWorkKind::Data(payload) => {
                let data_lane = response_data_dispatch_lane(queued.data_lane, relay_lane);
                let Some(payload_bytes) = response_dispatch_payload_bytes(
                    path_stream,
                    send_stream,
                    data_lane,
                    mux_limits,
                    payload.len(),
                ) else {
                    return false;
                };
                let Some(payload_bytes) = response_startup_dispatch_payload_bytes(
                    path_stream,
                    send_stream,
                    payload_bytes,
                ) else {
                    return false;
                };
                plan_response_data_payload_with_data_ack_outstanding_impl(
                    path_stream,
                    data_lane,
                    send_stream.next_offset(),
                    payload_bytes,
                    data_ack_outstanding_bytes,
                    frontier_state,
                )
                .is_ok()
            }
            ReliableRelayQueuedWorkKind::Reinjection { frame, cause } => {
                response_frame_has_carrier_credit(
                    path_stream,
                    frame,
                    relay_lane,
                    CarrierEmitMode::Classified,
                    Some(*cause),
                    Some(self.reinjection_service_model(send_stream, true, true)),
                )
            }
        }
    }

    pub(in crate::runtime) fn can_read_product_source(
        &self,
        local_open: bool,
        queued_send_blocked: bool,
        send_stream: &ReliableSendStream,
        queue_limit: usize,
    ) -> bool {
        reliable_relay_can_read_product_source(
            local_open,
            queued_send_blocked,
            send_stream,
            &self.queue,
            queue_limit,
        )
    }

    /// The last argument is the maximum number of source bytes this read may
    /// fill, not the initialized length of a buffer after its payload is frozen.
    pub(in crate::runtime) fn read_budget(
        &self,
        send_stream: &ReliableSendStream,
        queue_limit: usize,
        source_read_limit: usize,
    ) -> usize {
        reliable_relay_sender_queue_read_budget(
            send_stream,
            &self.queue,
            queue_limit,
            source_read_limit,
        )
    }

    pub(in crate::runtime) fn enqueue_data_for_lane(
        &mut self,
        payload: Bytes,
        lane: TrafficClass,
    ) -> u64 {
        self.queue.push_data_for_lane(payload, lane)
    }

    pub(in crate::runtime) fn enqueue_final_control_frame(&mut self, frame: Frame) -> u64 {
        self.queue.push_final_control(frame)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn enqueue_reinjection_frame_with_priority(
        &mut self,
        frame: Frame,
        critical_priority: bool,
    ) -> u64 {
        self.enqueue_reinjection_frame_with_cause_and_priority(
            frame,
            RelaySendCause::AckGapReinjection,
            critical_priority,
        )
    }

    pub(in crate::runtime) fn enqueue_reinjection_frame_with_cause_and_priority(
        &mut self,
        frame: Frame,
        cause: RelaySendCause,
        critical_priority: bool,
    ) -> u64 {
        debug_assert!(cause.is_reinjection());
        let payload_bytes = reliable_stream_frame_accounted_bytes(&frame);
        self.optional_reinjection.record_reinjection(payload_bytes);
        if critical_priority {
            self.queue
                .push_critical_reinjection_with_cause(frame, cause)
        } else {
            self.queue.push_reinjection_with_cause(frame, cause)
        }
    }

    pub(in crate::runtime) fn enqueue_critical_reinjection_frame_with_cause(
        &mut self,
        frame: Frame,
        cause: RelaySendCause,
    ) -> u64 {
        debug_assert!(cause.is_reinjection());
        let payload_bytes = reliable_stream_frame_accounted_bytes(&frame);
        self.optional_reinjection.record_reinjection(payload_bytes);
        self.queue
            .push_critical_reinjection_with_cause(frame, cause)
    }

    /// Reinjects exact OriginalData owned by a connection-level stale output.
    /// The native TCP/QUIC sender remains alive; retained product ranges,
    /// alternate carrier credit, queue bounds, and the owner's recovery clock
    /// constrain this work.
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(unused_variables))]
    pub(in crate::runtime) fn drive_stale_output_recovery(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &ReliableSendStream,
        mux_limits: MuxLimits,
    ) -> StaleResponseRecoveryOutcome {
        let mut outcome = StaleResponseRecoveryOutcome::default();
        for identity in path_stream.stale_response_original_outputs() {
            let recovery = path_stream.stale_original_recovery_state(identity);
            #[cfg(feature = "lab-diagnostics")]
            let observed_at = Instant::now();
            #[cfg(feature = "lab-diagnostics")]
            let lowest = recovery.uncovered_ranges.first().copied();
            #[cfg(feature = "lab-diagnostics")]
            let owner_age = lowest
                .and_then(|range| path_stream.data_ack_recovery_candidate(range.start))
                .filter(|candidate| {
                    candidate.key == identity.key
                        && candidate.output_incarnation == identity.incarnation
                })
                .map(|candidate| observed_at.saturating_duration_since(candidate.sent_at));
            outcome.retry_deadline = match (outcome.retry_deadline, recovery.retry_deadline) {
                (Some(current), Some(deadline)) => Some(current.min(deadline)),
                (None, deadline) => deadline,
                (current, None) => current,
            };
            if recovery.uncovered_ranges.is_empty() {
                #[cfg(feature = "lab-diagnostics")]
                lab_server_stale_output_recovery(
                    self.session_id,
                    self.stream_id,
                    identity,
                    lowest,
                    None,
                    None,
                    owner_age,
                    recovery.retry_deadline,
                    observed_at,
                    0,
                    None,
                    false,
                    "no_uncovered_ranges",
                );
                continue;
            }

            let cause = RelaySendCause::StaleResponsePathReinjection(identity);
            let preview = send_stream
                .retransmission_frames_for_ranges(
                    &recovery.uncovered_ranges,
                    mux_limits.max_repair_bytes.max(1),
                )
                .into_iter()
                .find(|frame| !self.has_queued_reinjection_overlap(frame));
            let Some(preview) = preview else {
                #[cfg(feature = "lab-diagnostics")]
                lab_server_stale_output_recovery(
                    self.session_id,
                    self.stream_id,
                    identity,
                    lowest,
                    None,
                    None,
                    owner_age,
                    recovery.retry_deadline,
                    observed_at,
                    0,
                    None,
                    false,
                    "overlap_suppressed",
                );
                continue;
            };
            let Some((reinjection_target, reinjection_path)) =
                self.reinjection_path_snapshot_for_frame(path_stream, send_stream, &preview, cause)
            else {
                outcome.blocked_for_carrier_capacity = true;
                #[cfg(feature = "lab-diagnostics")]
                lab_server_stale_output_recovery(
                    self.session_id,
                    self.stream_id,
                    identity,
                    lowest,
                    Some(&preview),
                    None,
                    owner_age,
                    recovery.retry_deadline,
                    observed_at,
                    0,
                    None,
                    true,
                    "no_target",
                );
                continue;
            };
            let reinjection_limit = self.reinjection_service_limit_for_target(
                path_stream,
                send_stream,
                reinjection_target,
                reinjection_path,
                false,
                mux_limits,
            );
            if reinjection_limit == 0 {
                outcome.blocked_for_carrier_capacity = true;
                #[cfg(feature = "lab-diagnostics")]
                lab_server_stale_output_recovery(
                    self.session_id,
                    self.stream_id,
                    identity,
                    lowest,
                    Some(&preview),
                    Some(reinjection_target),
                    owner_age,
                    recovery.retry_deadline,
                    observed_at,
                    0,
                    None,
                    true,
                    "target_service_exhausted",
                );
                continue;
            }
            #[cfg(feature = "lab-diagnostics")]
            let mut queued_frames = 0usize;
            #[cfg(feature = "lab-diagnostics")]
            let mut first_queued = None;
            for frame in send_stream
                .retransmission_frames_for_ranges(&recovery.uncovered_ranges, reinjection_limit)
            {
                if self.has_queued_reinjection_overlap(&frame) {
                    continue;
                }
                #[cfg(feature = "lab-diagnostics")]
                {
                    queued_frames = queued_frames.saturating_add(1);
                    if first_queued.is_none() {
                        first_queued = reliable_stream_frame_extent(&frame)
                            .map(|(start, end, _)| (start, end));
                    }
                }
                self.enqueue_critical_reinjection_frame_with_cause(frame, cause);
                outcome.queued = true;
            }
            #[cfg(feature = "lab-diagnostics")]
            lab_server_stale_output_recovery(
                self.session_id,
                self.stream_id,
                identity,
                lowest,
                Some(&preview),
                Some(reinjection_target),
                owner_age,
                recovery.retry_deadline,
                observed_at,
                queued_frames,
                first_queued,
                false,
                if queued_frames > 0 {
                    "queued"
                } else {
                    "no_frames"
                },
            );
        }
        outcome
    }

    pub(in crate::runtime) fn has_queued_reinjection_overlap(&self, frame: &Frame) -> bool {
        self.queue.has_queued_reinjection_overlap(frame)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn dispatch_next(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &mut ReliableSendStream,
        relay_lane: TrafficClass,
        mux_limits: MuxLimits,
    ) -> Result<ServerResponseDispatch, RuntimeError> {
        self.dispatch_next_with_data_ack_outstanding(
            path_stream,
            send_stream,
            relay_lane,
            mux_limits,
            0,
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn dispatch_next_with_data_ack_outstanding(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &mut ReliableSendStream,
        relay_lane: TrafficClass,
        mux_limits: MuxLimits,
        data_ack_outstanding_bytes: usize,
    ) -> Result<ServerResponseDispatch, RuntimeError> {
        self.dispatch_next_at_frontier(
            path_stream,
            send_stream,
            relay_lane,
            mux_limits,
            data_ack_outstanding_bytes,
            ReliableDataAckFrontierState::Live,
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn dispatch_next_at_frontier(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &mut ReliableSendStream,
        relay_lane: TrafficClass,
        mux_limits: MuxLimits,
        data_ack_outstanding_bytes: usize,
        frontier_state: ReliableDataAckFrontierState,
    ) -> Result<ServerResponseDispatch, RuntimeError> {
        self.dispatch_next_attempt_with_data_ack_outstanding(
            path_stream,
            send_stream,
            relay_lane,
            mux_limits,
            data_ack_outstanding_bytes,
            frontier_state,
            false,
        )
    }

    pub(in crate::runtime) fn dispatch_next_nondata_at_frontier(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &mut ReliableSendStream,
        relay_lane: TrafficClass,
        mux_limits: MuxLimits,
        data_ack_outstanding_bytes: usize,
        frontier_state: ReliableDataAckFrontierState,
    ) -> Result<ServerResponseDispatch, RuntimeError> {
        self.dispatch_next_attempt_with_data_ack_outstanding(
            path_stream,
            send_stream,
            relay_lane,
            mux_limits,
            data_ack_outstanding_bytes,
            frontier_state,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_next_attempt_with_data_ack_outstanding(
        &mut self,
        path_stream: &ReliablePathStream,
        send_stream: &mut ReliableSendStream,
        relay_lane: TrafficClass,
        _mux_limits: MuxLimits,
        _data_ack_outstanding_bytes: usize,
        _frontier_state: ReliableDataAckFrontierState,
        nondata_only: bool,
    ) -> Result<ServerResponseDispatch, RuntimeError> {
        let (queued_lane, queued) = if nondata_only {
            self.nondata_front()
        } else {
            self.queue.front()
        }
        .expect("queued_send_ready requires a queued frame");
        let enqueue_id = {
            #[cfg(feature = "lab-diagnostics")]
            {
                queued.enqueue_id
            }
            #[cfg(not(feature = "lab-diagnostics"))]
            {
                0
            }
        };
        let queue_delay_ms = {
            #[cfg(feature = "lab-diagnostics")]
            {
                queued.queued_at.elapsed().as_millis()
            }
            #[cfg(not(feature = "lab-diagnostics"))]
            {
                0
            }
        };
        let (frame, dispatch_lane_name, reinjection_cause) = match &queued.kind {
            ReliableRelayQueuedWorkKind::Control(frame) => (frame.clone(), "control", None),
            ReliableRelayQueuedWorkKind::Data(payload) => {
                // Original publication belongs exclusively to the imminent
                // writer. The former producer remains only as a test oracle.
                #[cfg(not(test))]
                {
                    let _ = payload;
                    return Err(RuntimeError::SenderServiceBlocked);
                }
                #[cfg(test)]
                {
                    let data_lane = response_data_dispatch_lane(queued.data_lane, relay_lane);
                    let dispatch_payload_bytes = response_dispatch_payload_bytes(
                        path_stream,
                        send_stream,
                        data_lane,
                        _mux_limits,
                        payload.len(),
                    )
                    .ok_or(RuntimeError::SenderServiceBlocked)?;
                    // Re-evaluate the non-refilling startup coordinate at apply;
                    // the earlier readiness preview is advisory and may race FINAL.
                    let dispatch_payload_bytes = response_startup_dispatch_payload_bytes(
                        path_stream,
                        send_stream,
                        dispatch_payload_bytes,
                    )
                    .ok_or(RuntimeError::SenderServiceBlocked)?;
                    let (dispatch_payload_bytes, planned) =
                        plan_response_data_payload_with_data_ack_outstanding_impl(
                            path_stream,
                            data_lane,
                            send_stream.next_offset(),
                            dispatch_payload_bytes,
                            _data_ack_outstanding_bytes,
                            _frontier_state,
                        )?;
                    let dispatch_payload = payload.slice(..dispatch_payload_bytes);
                    #[cfg(feature = "lab-diagnostics")]
                    let mux_started = Instant::now();
                    let frame = send_stream.send_data(dispatch_payload)?;
                    #[cfg(feature = "lab-diagnostics")]
                    lab_perf_record(
                        "mux.send_data",
                        mux_started.elapsed(),
                        dispatch_payload_bytes,
                    );
                    match emit_planned_response_data_frame(
                        path_stream,
                        planned,
                        frame.clone(),
                        reliable_path_effective_frame_lane(&frame, data_lane),
                    ) {
                        Ok(selected_path) => {
                            let committed = self
                                .queue
                                .commit_front_data_prefix(dispatch_payload_bytes)
                                .expect("dispatched queued data must still be at queue front");
                            return self.finish_dispatched_work(
                                path_stream,
                                relay_lane,
                                queued_lane,
                                committed,
                                frame,
                                selected_path,
                                None,
                                "data",
                                enqueue_id,
                                queue_delay_ms,
                            );
                        }
                        Err(err) => {
                            let _ = send_stream.rollback_committed_data(&frame);
                            return Err(err);
                        }
                    }
                }
            }
            ReliableRelayQueuedWorkKind::Reinjection { frame, cause } => {
                (frame.clone(), "reinjection", Some(*cause))
            }
        };
        let emit_outcome = match queued_lane {
            ReliableWorkClass::Control => {
                let (carrier_lane, emit_mode) = if queued.stream_ordered_carrier_emit {
                    (relay_lane, CarrierEmitMode::StreamOrdered)
                } else {
                    (TrafficClass::Control, CarrierEmitMode::Classified)
                };
                let terminal_fin = matches!(frame, Frame::StreamFin { .. });
                let outcome = emit_response_frame_from_sender_service_avoiding(
                    path_stream,
                    frame.clone(),
                    carrier_lane,
                    emit_mode,
                    "control",
                    None,
                    None,
                    self.terminal_fin_path.filter(|_| terminal_fin),
                )?;
                if terminal_fin && self.terminal_fin_path.is_none() {
                    self.terminal_fin_path = outcome.selected_path;
                }
                outcome
            }
            ReliableWorkClass::Data => match emit_response_frame_from_sender_service(
                path_stream,
                frame.clone(),
                reliable_path_effective_frame_lane(&frame, relay_lane),
                CarrierEmitMode::Classified,
                "data",
                None,
                None,
            ) {
                Ok(outcome) => outcome,
                Err(err) => {
                    let _ = send_stream.rollback_committed_data(&frame);
                    return Err(err);
                }
            },
            ReliableWorkClass::Reinjection => emit_response_frame_from_sender_service(
                path_stream,
                frame.clone(),
                relay_lane,
                CarrierEmitMode::Classified,
                "tail_reinjection",
                reinjection_cause,
                Some(self.reinjection_service_model(send_stream, true, true)),
            )?,
        };
        let committed = if nondata_only && queued_lane == ReliableWorkClass::Reinjection {
            self.queue
                .commit_front_reinjection()
                .expect("selected response repair remains first")
        } else {
            self.queue
                .commit_front()
                .expect("dispatched queued work remains at queue front")
                .1
        };
        self.finish_dispatched_work(
            path_stream,
            relay_lane,
            queued_lane,
            committed,
            frame,
            emit_outcome.selected_path,
            emit_outcome.accepted_copy_deadline,
            dispatch_lane_name,
            enqueue_id,
            queue_delay_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_dispatched_work(
        &mut self,
        path_stream: &ReliablePathStream,
        relay_lane: TrafficClass,
        queued_lane: ReliableWorkClass,
        committed: ReliableRelayQueuedWork,
        frame: Frame,
        selected_path: Option<CarrierPathKey>,
        accepted_copy_deadline: Option<Instant>,
        dispatch_lane_name: &'static str,
        enqueue_id: u64,
        queue_delay_ms: u128,
    ) -> Result<ServerResponseDispatch, RuntimeError> {
        if matches!(
            &committed.kind,
            ReliableRelayQueuedWorkKind::Reinjection {
                cause: RelaySendCause::StaleResponsePathReinjection(_),
                ..
            }
        ) {
            self.stale_response_recovery_generation =
                self.stale_response_recovery_generation.wrapping_add(1);
        }
        #[cfg(feature = "lab-diagnostics")]
        let traffic_class = match queued_lane {
            ReliableWorkClass::Control => TrafficClass::Control,
            ReliableWorkClass::Reinjection => relay_lane,
            ReliableWorkClass::Data => reliable_path_effective_frame_lane(
                &frame,
                response_data_dispatch_lane(committed.data_lane, relay_lane),
            ),
        };
        #[cfg(feature = "lab-diagnostics")]
        let pacing_bytes = reliable_path_frame_pacing_bytes(&frame);
        #[cfg(feature = "lab-diagnostics")]
        let stream_extent = match &frame {
            Frame::StreamData {
                offset, payload, ..
            } => Some((*offset, payload.len())),
            _ => None,
        };
        #[cfg(feature = "lab-diagnostics")]
        if let Some((offset, payload_bytes)) = stream_extent {
            if queued_lane == ReliableWorkClass::Data {
                lab_server_response_stream_data(
                    self.session_id.0,
                    self.stream_id.0,
                    offset,
                    payload_bytes,
                );
            }
            if selected_path.is_none() {
                lab_sender_service_decision(
                    "server",
                    Some(self.session_id.0),
                    self.stream_id.0,
                    dispatch_lane_name,
                    "stream_data",
                    payload_bytes,
                    None,
                    format_args!(
                        "path_underlay={:?} path_id=none lane={:?} pacing_bytes={} degenerate_single_path=true",
                        path_stream.underlay, traffic_class, pacing_bytes,
                    ),
                );
            } else if let Some(selected_path) = selected_path
                && queued_lane == ReliableWorkClass::Data
                && matches!(&path_stream.output, ReliablePathStreamOutput::Fixed(_))
            {
                lab_sender_service_decision(
                    "server",
                    Some(self.session_id.0),
                    self.stream_id.0,
                    dispatch_lane_name,
                    "stream_data",
                    payload_bytes,
                    None,
                    format_args!(
                        "path_underlay={:?} path_id={} lane={:?} pacing_bytes={} fixed_output=true",
                        selected_path.underlay,
                        selected_path.path_id.0,
                        traffic_class,
                        pacing_bytes,
                    ),
                );
            }
            if lab_diagnostic_event_enabled("server_sender_dispatch") {
                let (selected_underlay, selected_path_id) = selected_path
                    .map(|path| (format!("{:?}", path.underlay), path.path_id.0.to_string()))
                    .unwrap_or_else(|| ("none".to_string(), "none".to_string()));
                lab_diagnostic(
                    "server_sender_dispatch",
                    format_args!(
                        "session_id={} stream_id={} enqueue_id={} offset={} payload_bytes={} lane={:?} work_lane={:?} queue_delay_ms={} sender_queue_bytes_after={} selected_path_underlay={} selected_path_id={} pacing_bytes={}",
                        self.session_id.0,
                        self.stream_id.0,
                        enqueue_id,
                        offset,
                        payload_bytes,
                        traffic_class,
                        queued_lane,
                        queue_delay_ms,
                        self.queue.bytes(),
                        selected_underlay,
                        selected_path_id,
                        pacing_bytes,
                    ),
                );
            }
        }
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = (
            path_stream,
            relay_lane,
            &frame,
            dispatch_lane_name,
            enqueue_id,
            queue_delay_ms,
        );
        Ok(ServerResponseDispatch {
            payload_bytes: committed.payload_bytes,
            lane: queued_lane,
            selected_path,
            accepted_copy_deadline,
        })
    }
}

#[cfg(test)]
#[path = "tests_service.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_prepared_recovery_service.rs"]
mod tests_prepared_recovery;
