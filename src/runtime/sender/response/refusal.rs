//! Bounded negative computation shared by the Product's physical writers.
//!
//! A receipt can only skip unchanged discovery. Ready, fresh waits, selected
//! Native terminal observation and every positive Apply remain writer-owned.

use super::prepared::ResponseProductState;
use crate::model::timing::{ReliableDataAckGapTiming, reliable_data_ack_gap_timing};
use crate::mux::stream::ReliableSendStream;
use crate::protocol::OffsetRange;
use crate::protocol::UnderlayProtocol;
use crate::runtime::sender::ServerReinjectionOutputIdentity;
use crate::runtime::stream::response::{ResponseRecoveryAssignment, ResponseStreamBinding};
use crate::scheduler::TrafficClass;
use std::num::NonZeroU64;
use std::time::Instant;

/// Exactly one bounded slot under the existing Product mutex. Unsupported
/// suppresses only another constructor, never a canonical query or clock effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResponseRefusal {
    Proven(ResponseRefusalProof),
    TemporalHint(ResponseRefusalContext),
    Unsupported(ResponseRefusalContext),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ResponseRefusalContext {
    retained: NonZeroU64,
    recovery: NonZeroU64,
    scope: [u64; 3],
    lane: TrafficClass,
    wake: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ResponseRefusalProof {
    context: ResponseRefusalContext,
    covered_head: bool,
    temporal: Option<(
        u64,
        ResponseRecoveryAssignment,
        Option<crate::model::timing::OrderedCarrierCustodyMark>,
    )>,
}

fn scope(stream: &ReliableSendStream) -> [u64; 3] {
    [
        stream.data_ack_frontier(),
        stream.next_offset(),
        stream.peer_max_offset(),
    ]
}

impl ResponseRefusalContext {
    fn new(
        stream: &ReliableSendStream,
        recovery: Option<NonZeroU64>,
        lane: TrafficClass,
        wake: Option<Instant>,
        at: Instant,
    ) -> Option<Self> {
        let wake = wake.filter(|wake| *wake > at)?;
        Some(Self {
            retained: stream.retained_revision()?,
            recovery: recovery?,
            scope: scope(stream),
            lane,
            wake,
        })
    }

    fn product_matches(self, state: &ResponseProductState, at: Instant) -> bool {
        state.sender.is_empty()
            && at < self.wake
            && state.prepared.response_lane == self.lane
            && state.send_stream.retained_revision() == Some(self.retained)
            && scope(&state.send_stream) == self.scope
    }

    fn matches(
        self,
        state: &ResponseProductState,
        binding: &ResponseStreamBinding,
        at: Instant,
    ) -> bool {
        self.product_matches(state, at)
            && binding.response_recovery_revision() == Some(self.recovery)
    }
}

impl ResponseRefusal {
    /// The caller has already proved complete coverage and excluded exceptional
    /// frontier work. Keep the ORIGINAL copy-observation receipt; never rescan
    /// geometry or attach current revisions to previously observed facts.
    pub(super) fn covered(
        stream: &ReliableSendStream,
        recovery: Option<NonZeroU64>,
        lane: TrafficClass,
        retained_head: u64,
        wake: Option<Instant>,
        at: Instant,
    ) -> Option<Self> {
        let context = ResponseRefusalContext::new(stream, recovery, lane, wake, at)?;
        Some(Self::Proven(ResponseRefusalProof {
            covered_head: retained_head == context.scope[0],
            context,
            temporal: None,
        }))
    }

    /// Canonical may have examined only a quantum prefix. A hint never grants
    /// a negative decision; complete whole-range construction occurs on reuse.
    pub(super) fn temporal_hint(
        stream: &ReliableSendStream,
        binding: &ResponseStreamBinding,
        lane: TrafficClass,
        wake: Option<Instant>,
        at: Instant,
    ) -> Option<Self> {
        ResponseRefusalContext::new(stream, binding.response_recovery_revision(), lane, wake, at)
            .map(Self::TemporalHint)
    }

    fn context(self) -> ResponseRefusalContext {
        match self {
            Self::Proven(proof) => proof.context,
            Self::TemporalHint(context) | Self::Unsupported(context) => context,
        }
    }
}

impl ResponseRefusalProof {
    pub(super) fn wake(self) -> Instant {
        self.context.wake
    }

    pub(super) fn recovery_revision(self) -> NonZeroU64 {
        self.context.recovery
    }

    pub(super) fn timing_owner(self) -> Option<ServerReinjectionOutputIdentity> {
        self.temporal
            .map(|(_, assignment, _)| ServerReinjectionOutputIdentity {
                key: assignment.key,
                incarnation: assignment.incarnation,
            })
    }

    pub(super) fn matches(
        self,
        state: &ResponseProductState,
        binding: &ResponseStreamBinding,
        at: Instant,
    ) -> bool {
        if !self.context.product_matches(state, at) {
            return false;
        }
        if self.covered_head
            && (self.context.scope[1] == self.context.scope[2]
                || state.last_send_ack.reports_frontier(&state.send_stream))
        {
            return false;
        }
        if let Some((first, assignment, delivered_mark)) = self.temporal
            && (state.prepared.response_lane != TrafficClass::Throughput
                || state.last_send_ack.gap_at(first).is_some()
                || !assignment_timing_unchanged(binding, assignment, self.context.lane)
                || delivered_mark.is_some_and(|mark| {
                    binding
                        .output_carrier_custody(
                            ServerReinjectionOutputIdentity {
                                key: assignment.key,
                                incarnation: assignment.incarnation,
                            },
                            mark,
                        )
                        .is_none_or(|custody| custody.delivered_bytes < mark.fifo_end)
                }))
        {
            return false;
        }
        // Read the coherent structural receipt AFTER current peer timing. A
        // producer cannot combine changed geometry with an older valid stamp.
        binding.response_recovery_revision() == Some(self.context.recovery)
    }
}

fn assignment_timing_unchanged(
    binding: &ResponseStreamBinding,
    assignment: ResponseRecoveryAssignment,
    lane: TrafficClass,
) -> bool {
    if assignment.key.underlay != UnderlayProtocol::Tcp {
        return false;
    }
    let Some(snapshot) = binding.response_output_snapshot(
        ServerReinjectionOutputIdentity {
            key: assignment.key,
            incarnation: assignment.incarnation,
        },
        lane,
    ) else {
        return false;
    };
    let Some(observed) = reliable_data_ack_gap_timing(
        Some(assignment.sent_at),
        Some(assignment.key.underlay),
        Some(snapshot),
    ) else {
        return false;
    };
    let timing = ReliableDataAckGapTiming {
        assignment_at: assignment.sent_at,
        loss_at: assignment
            .timing
            .loss_at
            .into_iter()
            .chain(observed.loss_at)
            .min(),
        fallback_at: assignment
            .timing
            .fallback_at
            .min(observed.fallback_at)
            .min(assignment.fallback_at),
    };
    timing == assignment.timing && assignment.fallback_at == timing.fallback_at
}

/// Caller matched the hint under Product, including a coherent recovery
/// receipt. Existing helpers acquire their own locks. The final receipt read
/// rejects interference once; there is no recursive outer outputs/flights lock.
fn construct_temporal(
    state: &ResponseProductState,
    binding: &ResponseStreamBinding,
    context: ResponseRefusalContext,
    at: Instant,
) -> Option<ResponseRefusalProof> {
    if context.lane != TrafficClass::Throughput
        || state.send_stream.reinjection_bytes() == 0
        || binding.mux_limits().max_repair_bytes == 0
        || binding.mux_limits().max_path_flight_bytes == 0
    {
        return None;
    }
    let scope = OffsetRange {
        start: context.scope[0],
        end: context.scope[1],
    };
    let head = state.send_stream.first_retained_range_in_scope(scope)?;
    let copies = binding.observe_prepared_copy_work(at, false);
    let covered_head = head.start == context.scope[0]
        && copies
            .covered
            .iter()
            .any(|range| range.start <= head.start && range.end > head.start);
    if covered_head
        && (context.scope[1] == context.scope[2]
            || state.last_send_ack.reports_frontier(&state.send_stream))
    {
        return None;
    }
    let range = state
        .send_stream
        .first_retained_range_not_covered(scope, &copies.covered)?;
    if state.last_send_ack.gap_at(range.start).is_some() {
        return None;
    }
    // Canonical recovery always narrows to the first uniform live-owner
    // frontier before touching any clock. Proving that exact uniform frontier
    // avoids failing when later bytes belong to a different physical path.
    let frontier = binding.live_owner_uniform_frontier(range)?;
    if frontier.owners.len() != 1 {
        return None;
    }
    let assignment = binding.retained_recovery_assignment(frontier.range)?;
    if !assignment_timing_unchanged(binding, assignment, context.lane) {
        return None;
    }
    let owner_id = ServerReinjectionOutputIdentity {
        key: assignment.key,
        incarnation: assignment.incarnation,
    };
    let delivered_mark = assignment.owner_custody.filter(|mark| {
        binding
            .output_carrier_custody(owner_id, *mark)
            .is_some_and(|custody| custody.delivered_bytes >= mark.fifo_end)
    });
    let assignment_deadline = if delivered_mark.is_some() {
        assignment
            .timing
            .fallback_at
            .checked_add(
                assignment
                    .timing
                    .fallback_at
                    .saturating_duration_since(assignment.timing.assignment_at),
            )
            .unwrap_or(assignment.timing.fallback_at)
    } else {
        assignment.timing.fallback_at
    };
    let wake = copies
        .next_deadline
        .map_or(assignment_deadline, |deadline| {
            deadline.min(assignment_deadline)
        });
    if wake != context.wake
        || wake <= at
        || copies.recovery_revision != Some(context.recovery)
        || binding.response_recovery_revision() != Some(context.recovery)
    {
        return None;
    }
    Some(ResponseRefusalProof {
        context,
        covered_head,
        temporal: Some((range.start, assignment, delivered_mark)),
    })
}

impl ResponseProductState {
    /// Called within the initial canonical Product claim, before speculative
    /// Native/wait work. A miss continues canonical work with this same guard.
    pub(super) fn reusable_response_refusal(
        &mut self,
        binding: &ResponseStreamBinding,
        at: Instant,
    ) -> Option<ResponseRefusalProof> {
        let previous = self.prepared.refusal?;
        match previous {
            ResponseRefusal::Proven(proof) if proof.matches(self, binding, at) => Some(proof),
            ResponseRefusal::TemporalHint(context) if context.matches(self, binding, at) => {
                #[cfg(test)]
                {
                    self.prepared.refusal_constructions += 1;
                }
                let proof = construct_temporal(self, binding, context, at);
                self.prepared.refusal = Some(proof.map_or(
                    ResponseRefusal::Unsupported(context),
                    ResponseRefusal::Proven,
                ));
                proof
            }
            // Canonical still runs. Preserve this context for merging its next
            // hint, so a failed factory is not repeated on every callback.
            ResponseRefusal::Unsupported(_) => None,
            _ => {
                self.prepared.refusal = None;
                None
            }
        }
    }

    /// Canonical result publication is part of its existing Product transaction.
    /// A matching hint must not erase a completed proof or failed construction.
    pub(super) fn publish_response_refusal(&mut self, incoming: Option<ResponseRefusal>) {
        if let Some(ResponseRefusal::TemporalHint(context)) = incoming
            && let Some(current @ (ResponseRefusal::Proven(_) | ResponseRefusal::Unsupported(_))) =
                self.prepared.refusal
            && current.context() == context
        {
            return;
        }
        self.prepared.refusal = incoming;
    }
}
