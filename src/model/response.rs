//! Response-direction connection-data observations and range-flight arithmetic.
//!
//! Runtime code owns path handles, queues, and the exact range ledger. This
//! module carries immutable path state into scheduling and computes only the
//! connection-level ordering debt imposed by lower unacknowledged ranges.

use crate::model::path::{CarrierPathInstanceId, CarrierPathKey};
use crate::scheduler::PathSnapshot;
use std::time::{Duration, Instant};

/// Ordered carrier FIFO liveness facts captured alongside one response-path
/// observation for deadlock-free Earliest Completion First (ECF) admission.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OutputCustodyLiveness {
    pub(crate) outstanding_bytes: u64,
    pub(crate) progress_at: Option<Instant>,
    pub(crate) min_rtt: Option<Duration>,
}

/// One immutable response-path observation consumed by connection scheduling.
///
/// Physical identity is retained so dispatch can revalidate the selected path
/// before publishing a frame. TCP and QUIC congestion control, recovery, and
/// pacing remain below this carrier-neutral observation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ResponsePathObservation {
    pub(crate) key: CarrierPathKey,
    pub(crate) path_instance_id: CarrierPathInstanceId,
    pub(crate) incarnation: u64,
    pub(crate) snapshot: PathSnapshot,
    /// Bytes already accepted by the native TCP/QUIC sender queue.
    pub(crate) native_queue_bytes: u64,
    /// Exact native flight and unsent-queue counters were both observed.
    pub(crate) native_drain_observed: bool,
    /// Bytes removed from command queues but not yet handed to the carrier.
    #[cfg(test)]
    pub(crate) writer_pending_bytes: u64,
    /// Exact connection-data bytes assigned to this path and awaiting Data ACK.
    pub(crate) original_data_in_flight_bytes: u64,
    /// Cumulative exact connection-data bytes acknowledged on this output
    /// generation (for exponential slow-start Guard 1 probe ramp).
    pub(crate) original_data_acked_bytes: u64,
    /// Exact request ingress preferred for path-neutral stream feedback.
    pub(crate) is_request_feedback: bool,
    /// Connection-level recovery has stopped assigning new original response
    /// data to this output. Native carrier recovery remains active.
    pub(crate) stale_for_original_data: bool,
    #[cfg(test)]
    pub(crate) has_path_proof_evidence: bool,
    /// Fresh exact Product delivery at the configured qualification floor.
    /// Native carrier evidence cannot set this bit.
    pub(crate) product_assignment_qualified: bool,
    /// Carrier-owned TCP peer service holds a fresh (`< 10 s`) delivery-rate
    /// observation usable as a conservative lower-bound ECF reference (even
    /// when app-limited on a paced bulk flow).
    pub(crate) has_fresh_tcp_peer_rate: bool,
    /// Carrier-owned TCP peer service holds a fresh (`< 10 s`) sustained
    /// capacity observation (BBR `full_bw` plateau past IW10 slow start).
    pub(crate) has_sustained_tcp_peer_rate: bool,
    /// The observed nonempty TCP pipe has an actual confirmation and no
    /// recent socket repair. Its time limit comes from the same custody.
    pub(crate) has_tcp_progress: bool,
    /// Earliest finite expiry of evidence behind this ECF price.
    pub(crate) ecf_rate_expires_at: Option<Instant>,
    /// Fresh achieved-service evidence usable for completion ranking.
    pub(crate) has_bulk_rate_evidence: bool,
    /// Ordered carrier FIFO custody liveness for deadlock-free ECF silence aging.
    pub(crate) custody: OutputCustodyLiveness,
}

/// Lower connection-data bytes not yet retired from contiguous Data ACK order.
///
/// This includes live OriginalData and ranges acknowledged above a lower hole.
/// The attachment incarnation prevents a replacement carrier with the same
/// wire PathId from inheriting the old range's ordering credit.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct CarrierPathFlightDebt {
    pub(crate) key: CarrierPathKey,
    pub(crate) output_incarnation: u64,
    pub(crate) bytes: u64,
}

/// Lower-range bytes that would arrive outside `candidate`'s path.
///
/// This bounds receive-side reordering; it is not a congestion window and does
/// not replace either carrier's native bytes-in-flight accounting.
#[cfg(test)]
pub(crate) fn response_ordering_debt_bytes(
    lower_flights: &[CarrierPathFlightDebt],
    candidate_key: CarrierPathKey,
    candidate_incarnation: u64,
) -> u64 {
    lower_flights
        .iter()
        .filter_map(|flight| {
            (flight.key != candidate_key || flight.output_incarnation != candidate_incarnation)
                .then_some(flight.bytes)
        })
        .sum()
}

/// Path carrying the lowest outstanding connection-data range.
///
/// The ledger is ordered by data sequence number, so this is the path whose
/// native delivery currently gates contiguous product progress.
#[cfg(test)]
pub(crate) fn response_oldest_lower_flight_owner(
    lower_flights: &[CarrierPathFlightDebt],
) -> Option<(CarrierPathKey, u64)> {
    lower_flights
        .first()
        .map(|flight| (flight.key, flight.output_incarnation))
}

#[cfg(test)]
#[path = "tests_response.rs"]
mod tests;
