//! Sender work vocabulary shared by request and response directions.

use crate::model::capacity::{PATH_OPEN_SCORE_BYTES, reliable_bulk_carrier_feed_quantum_bytes};
use crate::model::path::{CarrierPathKey, RelayPathInstance, RelayPathKey};
use crate::model::timing::reliable_data_retransmission_interval;
use crate::mux::MuxLimits;
use crate::protocol::{Frame, OffsetRange};
use crate::runtime::RuntimeError;
use crate::runtime::path::commands::{ReliablePathCommandSender, ReliablePathFrameReservation};
use crate::scheduler::{PathSnapshot, TrafficClass};
use std::time::Instant;

/// One prepared mature-frontier exception, revalidated with accepted-copy
/// ownership. Authority is exhausted credit or an exact scoped receiver gap;
/// it carries no authority for a suffix or another acquisition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct CreditFrontierProof<I> {
    pub(in crate::runtime) range: OffsetRange,
    pub(in crate::runtime) owner: I,
    pub(in crate::runtime) owner_assignments: Vec<(I, Instant)>,
    pub(in crate::runtime) fallback_at: Instant,
    pub(in crate::runtime) reported_gap: Option<crate::runtime::relay::io::ReportedFrontierGap>,
}

/// Permission for one exact prepared repair. The current Product query
/// issues the proof. The flight owner validates it before consuming Ready.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::runtime) enum PreparedCopyAuthority<I> {
    Due,
    LatencyCompletion,
    ReportedHead {
        gap: crate::runtime::relay::io::ReportedFrontierGap,
        owner: I,
        owner_qualified: bool,
        assignment_at: Instant,
        expires_at: Instant,
    },
    CreditFrontier(CreditFrontierProof<I>),
}

impl<I: PartialEq> PreparedCopyAuthority<I> {
    pub(in crate::runtime) fn early_lane(&self) -> Option<TrafficClass> {
        match self {
            Self::LatencyCompletion => Some(TrafficClass::Latency),
            Self::ReportedHead { .. } => Some(TrafficClass::Throughput),
            Self::Due | Self::CreditFrontier(_) => None,
        }
    }

    pub(in crate::runtime) fn credit_frontier(&self) -> Option<&CreditFrontierProof<I>> {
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
                    owner_qualified,
                    assignment_at,
                    ..
                },
                Self::ReportedHead {
                    gap: other_gap,
                    owner: other_owner,
                    owner_qualified: other_qualified,
                    assignment_at: other_at,
                    ..
                },
            ) => {
                gap == other_gap
                    && owner == other_owner
                    && owner_qualified == other_qualified
                    && assignment_at == other_at
            }
            _ => self == current,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum CarrierEmitMode {
    Classified,
    StreamOrdered,
}

impl CarrierEmitMode {
    pub(in crate::runtime::sender) fn try_reserve_frame<'a>(
        self,
        commands: &'a ReliablePathCommandSender,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<ReliablePathFrameReservation<'a>, RuntimeError> {
        match self {
            Self::Classified => commands.try_reserve_admitted_frame(frame, lane),
            Self::StreamOrdered => commands.try_reserve_stream_ordered_frame(frame, lane),
        }
    }

    pub(in crate::runtime::sender) fn try_enqueue_frame(
        self,
        commands: &ReliablePathCommandSender,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<(), RuntimeError> {
        let reservation = self.try_reserve_frame(commands, frame, lane)?;
        reservation.commit();
        Ok(())
    }
}

pub(in crate::runtime) fn sender_optional_reinjection_startup_floor_bytes(
    mux_limits: MuxLimits,
) -> usize {
    reliable_bulk_carrier_feed_quantum_bytes(mux_limits)
        .max(PATH_OPEN_SCORE_BYTES)
        .min(mux_limits.max_repair_bytes)
        .max(1)
}

pub(in crate::runtime) fn sender_reinjection_minimum_useful_attempt_bytes(
    mux_limits: MuxLimits,
) -> usize {
    PATH_OPEN_SCORE_BYTES
        .min(reliable_bulk_carrier_feed_quantum_bytes(mux_limits))
        .min(mux_limits.max_repair_bytes)
        .max(1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ClientReinjectionOutputIdentity {
    pub(in crate::runtime::sender) instance: RelayPathInstance,
}

impl ClientReinjectionOutputIdentity {
    #[cfg(test)]
    pub(in crate::runtime) const fn new(instance: RelayPathInstance) -> Self {
        Self { instance }
    }

    pub(in crate::runtime) fn instance(self) -> RelayPathInstance {
        self.instance
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct ServerReinjectionOutputIdentity {
    pub(in crate::runtime) key: CarrierPathKey,
    pub(in crate::runtime) incarnation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct PersistentClientAckGapBatch {
    pub(in crate::runtime::sender) target: ClientReinjectionOutputIdentity,
    pub(in crate::runtime::sender) expires_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ServerBoundReinjectionBatch {
    pub(in crate::runtime::sender) target: ServerReinjectionOutputIdentity,
    pub(in crate::runtime::sender) expires_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RelaySendCause {
    StreamData,
    StreamFin,
    StreamFinReplay(Option<RelayPathInstance>),
    AckGapReinjection,
    PersistentAckGapReinjection,
    PersistentClientAckGapReinjection(PersistentClientAckGapBatch),
    PersistentServerAckGapReinjection(ServerBoundReinjectionBatch),
    TailReinjection,
    // Completion authority is either the retained owner fallback or the
    // prepared candidate's explicitly bounded once-per-byte Latency opportunity.
    CompletionTailReinjection(ClientReinjectionOutputIdentity),
    ResponseCompletionTailReinjection(ServerBoundReinjectionBatch),
    PathFailureReinjection,
    StalePathReinjection(RelayPathInstance),
    ClientPathFailureReinjection(ClientReinjectionOutputIdentity),
    ClientStalePathReinjection {
        owner: RelayPathInstance,
        target: ClientReinjectionOutputIdentity,
    },
    StaleResponsePathReinjection(ServerReinjectionOutputIdentity),
}

impl RelaySendCause {
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime) fn as_str(self) -> &'static str {
        match self {
            Self::StreamData => "stream_data",
            Self::StreamFin => "stream_fin",
            Self::StreamFinReplay(_) => "stream_fin_replay",
            Self::AckGapReinjection => "ack_gap_reinjection",
            Self::PersistentAckGapReinjection
            | Self::PersistentClientAckGapReinjection(_)
            | Self::PersistentServerAckGapReinjection(_) => "persistent_ack_gap_reinjection",
            Self::TailReinjection => "tail_reinjection",
            Self::CompletionTailReinjection(_) | Self::ResponseCompletionTailReinjection(_) => {
                "completion_tail_reinjection"
            }
            Self::PathFailureReinjection | Self::ClientPathFailureReinjection(_) => {
                "path_failure_reinjection"
            }
            Self::StalePathReinjection(_)
            | Self::ClientStalePathReinjection { .. }
            | Self::StaleResponsePathReinjection(_) => "stale_path_reinjection",
        }
    }

    pub(in crate::runtime::sender) fn is_stream_fin(self) -> bool {
        matches!(self, Self::StreamFin | Self::StreamFinReplay(_))
    }

    pub(in crate::runtime::sender) fn is_reinjection(self) -> bool {
        matches!(
            self,
            Self::AckGapReinjection
                | Self::PersistentAckGapReinjection
                | Self::PersistentClientAckGapReinjection(_)
                | Self::PersistentServerAckGapReinjection(_)
                | Self::TailReinjection
                | Self::CompletionTailReinjection(_)
                | Self::ResponseCompletionTailReinjection(_)
                | Self::PathFailureReinjection
                | Self::StalePathReinjection(_)
                | Self::ClientPathFailureReinjection(_)
                | Self::ClientStalePathReinjection { .. }
                | Self::StaleResponsePathReinjection(_)
        )
    }

    pub(in crate::runtime::sender) fn is_persistent_ack_gap_reinjection(self) -> bool {
        matches!(
            self,
            Self::PersistentAckGapReinjection
                | Self::PersistentClientAckGapReinjection(_)
                | Self::PersistentServerAckGapReinjection(_)
        )
    }

    pub(in crate::runtime::sender) fn is_ack_gap_reinjection(self) -> bool {
        matches!(self, Self::AckGapReinjection) || self.is_persistent_ack_gap_reinjection()
    }

    pub(in crate::runtime::sender) fn persistent_client_target(self) -> Option<RelayPathInstance> {
        match self {
            Self::PersistentClientAckGapReinjection(batch) => Some(batch.target.instance),
            _ => None,
        }
    }

    pub(in crate::runtime::sender) fn client_target(self) -> Option<RelayPathInstance> {
        self.persistent_client_target().or(match self {
            Self::ClientPathFailureReinjection(target)
            | Self::ClientStalePathReinjection { target, .. } => Some(target.instance),
            _ => None,
        })
    }

    /// Exact request output already selected before Product queue dispatch.
    ///
    /// Ordinary ACK-gap, tail, and failure repair remains target-unbound until
    /// request scheduling selects an output. Completion-tail repair carries
    /// the same pre-commit target identity as persistent-gap and path-recovery
    /// repair, even though its dispatch path has a separate completion rule.
    pub(in crate::runtime::sender) fn request_reinjection_target(
        self,
    ) -> Option<RelayPathInstance> {
        self.client_target()
            .or_else(|| self.completion_tail_target().map(|target| target.instance))
    }

    pub(in crate::runtime::sender) fn completion_tail_target(
        self,
    ) -> Option<ClientReinjectionOutputIdentity> {
        match self {
            Self::CompletionTailReinjection(target) => Some(target),
            _ => None,
        }
    }

    pub(in crate::runtime::sender) fn server_bound_target(
        self,
    ) -> Option<ServerReinjectionOutputIdentity> {
        match self {
            Self::PersistentServerAckGapReinjection(batch)
            | Self::ResponseCompletionTailReinjection(batch) => Some(batch.target),
            _ => None,
        }
    }

    /// Exact response output already selected before Product queue dispatch.
    ///
    /// Response path-failure, stale-owner, tail, and ordinary ACK-gap repair
    /// remains target-unbound until response scheduling selects an output.
    /// Persistent server ACK-gap and response completion-tail batches carry a
    /// pre-commit target because both already ranked an exact common extent.
    pub(in crate::runtime::sender) fn response_reinjection_target(
        self,
    ) -> Option<ServerReinjectionOutputIdentity> {
        self.server_bound_target()
    }

    pub(in crate::runtime::sender) fn bound_reinjection_expired(self, now: Instant) -> bool {
        match self {
            Self::PersistentClientAckGapReinjection(batch) => now >= batch.expires_at,
            Self::PersistentServerAckGapReinjection(batch) => now >= batch.expires_at,
            Self::ResponseCompletionTailReinjection(batch) => now >= batch.expires_at,
            _ => false,
        }
    }

    pub(in crate::runtime::sender) fn bound_reinjection_deadline(self) -> Option<Instant> {
        match self {
            Self::PersistentClientAckGapReinjection(batch) => Some(batch.expires_at),
            Self::PersistentServerAckGapReinjection(batch) => Some(batch.expires_at),
            Self::ResponseCompletionTailReinjection(batch) => Some(batch.expires_at),
            _ => None,
        }
    }

    pub(in crate::runtime) fn persistent_client_ack_gap_reinjection(
        target: ClientReinjectionOutputIdentity,
        snapshot: PathSnapshot,
    ) -> Self {
        Self::PersistentClientAckGapReinjection(PersistentClientAckGapBatch {
            target,
            expires_at: Instant::now()
                + reliable_data_retransmission_interval(None, Some(snapshot)),
        })
    }

    pub(in crate::runtime) fn persistent_server_ack_gap_reinjection(
        target: ServerReinjectionOutputIdentity,
        snapshot: PathSnapshot,
    ) -> Self {
        Self::PersistentServerAckGapReinjection(ServerBoundReinjectionBatch {
            target,
            expires_at: Instant::now()
                + reliable_data_retransmission_interval(None, Some(snapshot)),
        })
    }

    pub(in crate::runtime) fn response_completion_tail_reinjection(
        target: ServerReinjectionOutputIdentity,
        snapshot: PathSnapshot,
    ) -> Self {
        Self::ResponseCompletionTailReinjection(ServerBoundReinjectionBatch {
            target,
            expires_at: Instant::now()
                + reliable_data_retransmission_interval(None, Some(snapshot)),
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct RelaySendOutcome {
    #[cfg_attr(not(feature = "lab-diagnostics"), allow(dead_code))]
    pub(in crate::runtime) path_key: RelayPathKey,
    /// Absolute immutable expiry of the accepted ReinjectedData copy, if this
    /// dispatch committed one.
    pub(in crate::runtime) accepted_copy_deadline: Option<Instant>,
}
