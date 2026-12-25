//! Carrier-neutral retransmission and setup timing.
//!
//! Runtime services provide immutable path snapshots. This model derives PTO,
//! proof freshness, and serialized setup budgets without observing a carrier.

use super::capacity::{
    DATAGRAM_FEEDBACK_DELAY_BUDGET, QUIC_MAX_ACK_DELAY, QUIC_PERSISTENT_CONGESTION_THRESHOLD,
    QUIC_TIMER_GRANULARITY, RELIABLE_INITIAL_RTT, TRANSPORT_TIMER_GRANULARITY,
};
use crate::protocol::UnderlayProtocol;
use crate::scheduler::PathSnapshot;
use std::time::{Duration, Instant};

const TCP_MIN_RETRANSMISSION_TIMEOUT: Duration = Duration::from_millis(200);
const TCP_INITIAL_RETRANSMISSION_TIMEOUT: Duration = Duration::from_secs(1);
const MPTCP_STALE_LOSS_COUNT: u32 = 4;

/// A coherent round-trip pair to the native transport endpoint. It is never
/// implicitly convertible to MPP timing: TCP can terminate at a relay.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct TransportTiming {
    srtt_ms: f64,
    rttvar_ms: f64,
    observed: bool,
}

impl TransportTiming {
    /// Native providers use zero before obtaining a round-trip observation.
    /// Keep the entire startup pair and its provenance in that case.
    pub(crate) fn from_native_or_prior(srtt: Duration, rttvar: Duration, prior: Self) -> Self {
        if srtt.is_zero() {
            prior
        } else {
            Self::new(srtt.as_secs_f64() * 1000.0, rttvar.as_secs_f64() * 1000.0)
        }
    }

    pub(crate) const fn new(srtt_ms: f64, rttvar_ms: f64) -> Self {
        Self {
            srtt_ms,
            rttvar_ms,
            observed: true,
        }
    }

    pub(crate) const fn prior(srtt_ms: f64, rttvar_ms: f64) -> Self {
        Self {
            srtt_ms,
            rttvar_ms,
            observed: false,
        }
    }

    pub(crate) const fn is_observed(self) -> bool {
        self.observed
    }

    pub(crate) const fn srtt_ms(self) -> f64 {
        self.srtt_ms
    }
    pub(crate) const fn rttvar_ms(self) -> f64 {
        self.rttvar_ms
    }

    pub(crate) fn pto(self) -> Duration {
        let srtt = self.srtt_ms.max(1.0);
        transport_pto_from_ms(srtt, self.rttvar_ms.max(srtt / 8.0))
    }
}

/// MPP peer timing selected by its owner, after freshness and startup policy.
/// This projection deliberately exposes no transport estimate, counters, or
/// choice of fallback. Consumers cannot choose a different measurement scope.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct PeerTiming {
    srtt_ms: f64,
    rttvar_ms: f64,
    // A prior has no observation. Only a delay supported by two
    // independent peer rounds can add protection above the SRTT.
    observed_round_ms: Option<f64>,
}

impl PeerTiming {
    pub(crate) const fn new(srtt_ms: f64, rttvar_ms: f64) -> Self {
        Self {
            srtt_ms,
            rttvar_ms,
            observed_round_ms: Some(srtt_ms),
        }
    }
    pub(crate) const fn prior(srtt_ms: f64, rttvar_ms: f64) -> Self {
        Self {
            srtt_ms,
            rttvar_ms,
            observed_round_ms: None,
        }
    }

    pub(crate) const fn is_observed(self) -> bool {
        self.observed_round_ms.is_some()
    }

    pub(crate) fn with_round_support_ms(self, supported: f64) -> Self {
        Self {
            observed_round_ms: self.observed_round_ms.map(|_| self.srtt_ms.max(supported)),
            ..self
        }
    }

    pub(crate) fn round_basis_ms(self) -> f64 {
        self.observed_round_ms.unwrap_or(self.srtt_ms)
    }

    pub(crate) const fn srtt_ms(self) -> f64 {
        self.srtt_ms
    }
    pub(crate) const fn rttvar_ms(self) -> f64 {
        self.rttvar_ms
    }

    pub(crate) fn pto(self) -> Duration {
        let srtt = self.srtt_ms.max(1.0);
        transport_pto_from_ms(srtt, self.rttvar_ms.max(srtt / 8.0))
    }

    pub(crate) fn rate_freshness_horizon(self) -> Duration {
        self.pto()
            .saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD)
    }
}

/// Upstream timing projection. The producer declares the endpoint boundary
/// once. Its consumers receive a typed view, never a mutable RTT override.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PathTiming {
    transport: TransportTiming,
    peer: PeerTiming,
}

impl PathTiming {
    pub(crate) const fn tcp(transport: TransportTiming, peer: PeerTiming) -> Self {
        Self { transport, peer }
    }

    /// QUIC authentication and transport terminate at the same MPP peer.
    pub(crate) const fn quic(transport: TransportTiming) -> Self {
        Self {
            transport,
            peer: if transport.is_observed() {
                PeerTiming::new(transport.srtt_ms, transport.rttvar_ms)
            } else {
                PeerTiming::prior(transport.srtt_ms, transport.rttvar_ms)
            },
        }
    }

    /// An explicitly unobserved prior, also used by synthetic model fixtures.
    pub(crate) const fn startup(srtt_ms: f64, rttvar_ms: f64) -> Self {
        Self::tcp(
            TransportTiming::prior(srtt_ms, rttvar_ms),
            PeerTiming::prior(srtt_ms, rttvar_ms),
        )
    }

    pub(crate) const fn transport(self) -> TransportTiming {
        self.transport
    }
    pub(crate) const fn peer(self) -> PeerTiming {
        self.peer
    }
}

/// Target-independent clocks for one exact original Product assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReliableDataAckGapTiming {
    pub(crate) assignment_at: Instant,
    pub(crate) loss_at: Option<Instant>,
    pub(crate) fallback_at: Instant,
}

impl ReliableDataAckGapTiming {
    /// No TCP timing projection, including the unknown-owner initial RTO,
    /// can shorten this fallback. Preserve the earlier loss observation too:
    /// an ACK arriving later may supply a missing-range report.
    pub(crate) fn at_tcp_fallback_floor(self, owner: PathSnapshot) -> bool {
        owner.underlay == UnderlayProtocol::Tcp
            && self
                .assignment_at
                .checked_add(TCP_MIN_RETRANSMISSION_TIMEOUT)
                == Some(self.fallback_at)
            && reliable_data_ack_loss_delay(Some(UnderlayProtocol::Tcp), Some(owner))
                .and_then(|delay| self.assignment_at.checked_add(delay))
                .zip(self.loss_at)
                .is_some_and(|(current, retained)| retained <= current)
    }

    /// Selects the next evaluation epoch for the currently measured target.
    /// A target may race at the loss boundary only when its current completion
    /// projection beats the live owner's comparable projection. The fallback
    /// is an authority epoch, not an owner-delivery estimate.
    pub(crate) fn target_deadline(
        self,
        alternate_completion: Option<Duration>,
        owner_completion: Option<Duration>,
        observed_at: Instant,
    ) -> Option<Instant> {
        let alternate_completion = alternate_completion?;
        if observed_at >= self.fallback_at {
            return Some(self.fallback_at);
        }
        if let (Some(loss_at), Some(owner_completion)) = (self.loss_at, owner_completion) {
            let launch_at = observed_at.max(loss_at);
            let alternate_delivery = launch_at.checked_add(alternate_completion);
            let owner_delivery = observed_at.checked_add(owner_completion);
            let alternate_wins = alternate_delivery
                .zip(owner_delivery)
                .is_some_and(|(alternate, owner)| alternate < owner);
            if alternate_wins {
                return Some(loss_at);
            }
        }
        Some(self.fallback_at)
    }

    /// Recovery epoch for an Original whose owner is an ordered carrier with
    /// known custody. Bytes behind a progressing FIFO are queued, not lost, so
    /// a later Data ACK alone is reordering evidence. A copy may launch at the
    /// usual epoch (the loss boundary after a later ACK, else the fallback)
    /// only when the alternate beats the owner's own projection; otherwise
    /// the owner's custody is the authority until progress stops. Stalled
    /// custody restores the time-threshold epoch. Delivered custody waits one
    /// more recovery interval for its Data ACK before allowing repair.
    pub(crate) fn custody_deadline(
        self,
        alternate_completion: Option<Duration>,
        custody: OrderedCarrierCustody,
        later_ack: bool,
        observed_at: Instant,
    ) -> Instant {
        let epoch = match self.loss_at {
            Some(loss_at) if later_ack => loss_at.min(self.fallback_at),
            _ => self.fallback_at,
        };
        match custody {
            OrderedCarrierCustody::Stalled => epoch,
            OrderedCarrierCustody::Advancing { until } => until,
            OrderedCarrierCustody::Delivered => self
                .fallback_at
                .checked_add(
                    self.fallback_at
                        .saturating_duration_since(self.assignment_at),
                )
                .unwrap_or(self.fallback_at),
            OrderedCarrierCustody::Progressing {
                base,
                progress_at,
                grace,
                lapses_at,
            } => {
                let Some(alternate) = alternate_completion else {
                    return lapses_at;
                };
                // Without further progress the owner's projection grows with
                // the silence beyond its normal receipt spacing.
                let owner = |at: Instant| {
                    base.saturating_add(
                        at.saturating_duration_since(progress_at)
                            .saturating_sub(grace),
                    )
                };
                let launch = observed_at.max(epoch);
                if launch
                    .checked_add(alternate)
                    .zip(observed_at.checked_add(owner(observed_at)))
                    .is_some_and(|(alternate, owner)| alternate < owner)
                {
                    return epoch;
                }
                // Earliest instant at which continued silence lets the
                // alternate win; progress republishes custody before then.
                let crossing = progress_at
                    .checked_add(grace.saturating_add(alternate.saturating_sub(base)))
                    .unwrap_or(lapses_at);
                lapses_at.min(crossing.max(epoch))
            }
        }
    }
}

/// What the owning ordered carrier can vouch for one in-transit Original.
/// The carrier's peer-prefix account, not a Data ACK time threshold, owns
/// whether bytes it accepted are still being served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrderedCarrierCustody {
    /// The carrier confirmed a marker taken after the assignment was claimed:
    /// the peer read these bytes; only their Data ACK is outstanding.
    Delivered,
    /// Bytes remain outstanding and no progress was confirmed within the
    /// carrier's own recovery interval; custody no longer vouches.
    Stalled,
    /// A native contiguous prefix is moving inside the bounded grace
    /// for this exact written range. It proves service, not delivery.
    Advancing { until: Instant },
    /// Progressing: `base` projects the assignment's confirmation from its
    /// FIFO position and current pace; silence longer than `grace` after
    /// `progress_at` extends it; custody lapses at `lapses_at`.
    Progressing {
        base: Duration,
        progress_at: Instant,
        grace: Duration,
        lapses_at: Instant,
    },
}

/// Progressing custody owns repair only in a stream's bulk regime: the
/// stream holds the sustained-bulk lane (MPP's demand classifier, RFC 8684
/// 3.9.2 style) and fresh source is waiting, so a copy would displace bulk
/// data. Interactive or completing transfers keep the time-threshold race:
/// their completion latency depends on the hole.
pub(crate) fn ordered_custody_bulk_regime(
    lane: crate::scheduler::TrafficClass,
    waiting_source_bytes: usize,
) -> bool {
    lane.is_bulk() && waiting_source_bytes > 0
}

/// Only a native QUIC stream has exact transport custody. Its FIFO can
/// supersede the fallback and price an alternate by the alternate FIFO.
/// TCP keeps the scheduler's alternate price and the original fallback
/// even when an advancing peer prefix defers a speculative queued copy.
pub(crate) fn ordered_custody_owns_repair(owner: UnderlayProtocol) -> bool {
    owner == UnderlayProtocol::Udp
}

/// Until when custody holds an in-transit range back from optional repair
/// (RFC 15.2.4): Delivered bytes until one more recovery interval after the
/// owner's fallback, a Progressing FIFO in the bulk regime until custody
/// lapses. `None` leaves the time-threshold clocks.
pub(crate) fn ordered_custody_hold_until(
    custody: OrderedCarrierCustody,
    claimed_at: Instant,
    interval: Duration,
    bulk_regime: bool,
    now: Instant,
) -> Option<Instant> {
    let until = match custody {
        OrderedCarrierCustody::Delivered => claimed_at.checked_add(interval.saturating_mul(2))?,
        OrderedCarrierCustody::Advancing { until } if bulk_regime => until,
        OrderedCarrierCustody::Progressing { lapses_at, .. } if bulk_regime => lapses_at,
        _ => return None,
    };
    (until > now).then_some(until)
}

/// One Original's end position in an ordered carrier's FIFO, fenced by the
/// exact physical instance whose byte counters define that position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OrderedCarrierCustodyMark {
    pub(crate) instance: super::path::CarrierPathInstanceId,
    pub(crate) fifo_end: u64,
}

/// The same peer observation owns the price of first service and the
/// earliest opportunity to use a second member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DatagramResponsePrice {
    round: Duration,
    pub(crate) opportunity: Duration,
}

impl DatagramResponsePrice {
    pub(crate) fn measured(peer: PeerTiming) -> Option<Self> {
        if !peer.is_observed() {
            return None;
        }
        let round = Duration::try_from_secs_f64(peer.srtt_ms() / 1000.0).ok()?;
        Some(Self {
            round,
            opportunity: datagram_response_opportunity(peer),
        })
    }

    /// One feedback opportunity for a check and one for the final
    /// delivery, both inside the existing lifetime. A proof can favor
    /// only a TCP candidate that could normally answer no later.
    pub(crate) fn validation_budget(self, other: Self, remaining: Duration) -> Option<Duration> {
        (!self.round.is_zero()
            && self.round <= other.round
            && self.opportunity.saturating_add(other.opportunity) < remaining)
            .then_some(self.opportunity.min(other.opportunity))
    }

    /// A peer may hold feedback for the full Product allowance on
    /// either route. Overlapping nominal feedback times cannot establish
    /// which one is earlier. Also require a complete service margin.
    /// Either the challenger gets its entire turn inside the incumbent
    /// round, or even returning to the incumbent afterwards could finish
    /// before the incumbent would have offered the first retry.
    pub(crate) fn precedes(self, incumbent: Self) -> bool {
        self.round.saturating_add(DATAGRAM_FEEDBACK_DELAY_BUDGET) < incumbent.round
            && (self.opportunity < incumbent.round
                || self.opportunity.saturating_add(incumbent.round) < incumbent.opportunity)
    }
}

/// One peer-round-trip opportunity for an already-created datagram response.
/// The route owner selects this paired MPP peer timing; a split TCP near-leg
/// estimate cannot be substituted. This opens an alternate-member opportunity,
/// not a loss/health declaration or a request-to-target processing timeout.
/// Capture the interval once; the owner applies its actual admission timestamp
/// and immutable response deadline. Product feedback is independent of QUIC ACK
/// delay tuning, while retaining the existing variation and granularity floors.
pub(crate) fn datagram_response_opportunity(peer: PeerTiming) -> Duration {
    let srtt_ms = peer.srtt_ms().max(1.0);
    let rttvar_ms = peer.rttvar_ms().max(srtt_ms / 8.0);
    let srtt = Duration::from_secs_f64(srtt_ms / 1000.0);
    let rttvar = Duration::from_secs_f64(rttvar_ms / 1000.0);
    srtt + (rttvar * 4).max(TRANSPORT_TIMER_GRANULARITY) + DATAGRAM_FEEDBACK_DELAY_BUDGET
}

pub(crate) fn transport_pto_from_ms(srtt_ms: f64, rttvar_ms: f64) -> Duration {
    let srtt = Duration::from_secs_f64(srtt_ms.max(0.0) / 1000.0);
    let rttvar = Duration::from_secs_f64(rttvar_ms.max(0.0) / 1000.0);
    srtt + (rttvar * 4).max(QUIC_TIMER_GRANULARITY) + QUIC_MAX_ACK_DELAY
}

pub(crate) fn tcp_retransmission_timeout_from_ms(srtt_ms: f64, rttvar_ms: f64) -> Duration {
    let srtt = Duration::from_secs_f64(srtt_ms.max(0.0) / 1000.0);
    let rttvar = Duration::from_secs_f64(rttvar_ms.max(0.0) / 1000.0);
    (srtt + (rttvar * 4).max(QUIC_TIMER_GRANULARITY)).max(TCP_MIN_RETRANSMISSION_TIMEOUT)
}

#[cfg(test)]
pub(crate) fn tcp_retransmission_timeout_from_snapshot(path: Option<PathSnapshot>) -> Duration {
    path.map(|path| {
        let srtt_ms = path.transport_timing().srtt_ms().max(1.0);
        let rttvar_ms = path.transport_timing().rttvar_ms().max(srtt_ms / 8.0);
        tcp_retransmission_timeout_from_ms(srtt_ms, rttvar_ms)
    })
    .unwrap_or(TCP_INITIAL_RETRANSMISSION_TIMEOUT)
}

/// Initial Data-level retransmission follows the recovery clock of the carrier
/// that owns the missing range. Once reinjection is accepted, its repeat clock
/// follows that selected carrier's immutable observation. Neither declares a
/// carrier stale.
pub(crate) fn reliable_data_retransmission_interval(
    underlay: Option<UnderlayProtocol>,
    path: Option<PathSnapshot>,
) -> Duration {
    match underlay.or_else(|| path.map(|path| path.underlay)) {
        Some(UnderlayProtocol::Tcp) => path.map_or(TCP_INITIAL_RETRANSMISSION_TIMEOUT, |path| {
            let timing = path.peer_timing();
            let srtt = timing.srtt_ms().max(1.0);
            tcp_retransmission_timeout_from_ms(srtt, timing.rttvar_ms().max(srtt / 8.0))
        }),
        Some(UnderlayProtocol::Udp) | None => peer_pto_from_snapshot(path),
    }
}

/// Data ACK gaps concern the MPP receiver. Preserve the existing 5/4 TCP
/// and 9/8 QUIC time thresholds, using peer-scoped timing for split TCP.
pub(crate) fn reliable_data_ack_loss_delay(
    underlay: Option<UnderlayProtocol>,
    path: Option<PathSnapshot>,
) -> Option<Duration> {
    let path = path?;
    let multiplier = match underlay.unwrap_or(path.underlay) {
        UnderlayProtocol::Tcp => 5.0 / 4.0,
        UnderlayProtocol::Udp => 9.0 / 8.0,
    };
    // As in RFC 9002 §6.1.2, protect reordering using the larger
    // delay. Only the MPP observation owner can establish a sustained
    // rise across split TCP. The fallback stays independent.
    let delay_ms = (path.peer_timing().round_basis_ms().max(1.0) * multiplier).max(1.0);
    delay_ms
        .is_finite()
        .then(|| Duration::from_secs_f64(delay_ms / 1000.0))
}

/// Derives absolute owner clocks from the exact assignment epoch and latest
/// observation. Runtime gap state may tighten these clocks, but never lets a
/// later observation restart them for the same assignment.
pub(crate) fn reliable_data_ack_gap_timing(
    original_assignment_at: Option<std::time::Instant>,
    underlay: Option<UnderlayProtocol>,
    original_path: Option<PathSnapshot>,
) -> Option<ReliableDataAckGapTiming> {
    let original_assignment_at = original_assignment_at?;
    let fallback_at = original_assignment_at.checked_add(reliable_data_retransmission_interval(
        underlay,
        original_path,
    ))?;
    let loss_at = reliable_data_ack_loss_delay(underlay, original_path)
        .and_then(|loss_delay| original_assignment_at.checked_add(loss_delay));
    Some(ReliableDataAckGapTiming {
        assignment_at: original_assignment_at,
        loss_at,
        fallback_at,
    })
}

/// Aggregates the immutable assignment epochs in one exact ranked frontier.
///
/// Every supplied span must contribute its own exact owner observation.  The
/// latest absolute loss/fallback boundary wins, so the ranked prefix is not
/// eligible until all of its OriginalData spans have matured.  Runtime cause
/// state retains the earliest observation for the same assignment set; this
/// helper deliberately performs no cross-evaluation mutation.
pub(crate) fn reliable_data_ack_gap_timing_for_assignments<I: Copy>(
    assignments: &[(I, Instant)],
    mut owner_path: impl FnMut(I) -> (UnderlayProtocol, Option<PathSnapshot>),
) -> Option<ReliableDataAckGapTiming> {
    let mut aggregate = None::<ReliableDataAckGapTiming>;
    for (owner, assignment_at) in assignments.iter().copied() {
        let (underlay, snapshot) = owner_path(owner);
        let timing = reliable_data_ack_gap_timing(Some(assignment_at), Some(underlay), snapshot)?;
        aggregate = Some(match aggregate {
            Some(current) => ReliableDataAckGapTiming {
                assignment_at: current.assignment_at.max(timing.assignment_at),
                loss_at: match (current.loss_at, timing.loss_at) {
                    (Some(current), Some(next)) => Some(current.max(next)),
                    _ => None,
                },
                fallback_at: current.fallback_at.max(timing.fallback_at),
            },
            None => timing,
        });
    }
    aggregate
}

/// An authoritative later Data ACK may start bounded repair at the owner's
/// time-threshold loss boundary when the currently measured alternate can
/// finish before the live owner's comparable projected delivery. Otherwise
/// the independent owner-recovery epoch remains the bounded liveness fallback.
#[cfg(test)]
pub(crate) fn reliable_data_ack_gap_reinjection_deadline(
    original_assignment_at: Option<std::time::Instant>,
    underlay: Option<UnderlayProtocol>,
    original_path: Option<PathSnapshot>,
    alternate_completion: Option<Duration>,
    owner_completion: Option<Duration>,
    observed_at: std::time::Instant,
) -> Option<std::time::Instant> {
    reliable_data_ack_gap_timing(original_assignment_at, underlay, original_path)?.target_deadline(
        alternate_completion,
        owner_completion,
        observed_at,
    )
}

/// Without a later ACK, connection-level recovery waits for the owning
/// carrier's RTO/PTO whenever an eligible alternate exists. The alternate's
/// completion estimate decides whether it can win earlier; it cannot erase the
/// exact owner fallback. Silence alone is not a RACK or QUIC loss declaration.
#[cfg(test)]
pub(crate) fn reliable_data_ack_recovery_deadline(
    original_assignment_at: Option<std::time::Instant>,
    underlay: Option<UnderlayProtocol>,
    original_path: Option<PathSnapshot>,
    alternate_completion: Option<Duration>,
) -> Option<std::time::Instant> {
    alternate_completion?;
    reliable_data_ack_gap_timing(original_assignment_at, underlay, original_path)
        .map(|timing| timing.fallback_at)
}

#[cfg(test)]
pub(crate) fn reliable_data_ack_gap_reinjection_ready(
    original_assignment_at: Option<std::time::Instant>,
    underlay: Option<UnderlayProtocol>,
    original_path: Option<PathSnapshot>,
    alternate_completion: Option<Duration>,
    owner_completion: Option<Duration>,
    now: std::time::Instant,
) -> bool {
    reliable_data_ack_gap_reinjection_deadline(
        original_assignment_at,
        underlay,
        original_path,
        alternate_completion,
        owner_completion,
        now,
    )
    .is_some_and(|deadline| now >= deadline)
}

/// Repeated recovery intervals without exact data progress make a path stale
/// for new assignments. Existing carrier recovery continues independently.
pub(crate) fn reliable_path_stale_interval(
    underlay: Option<UnderlayProtocol>,
    path: Option<PathSnapshot>,
) -> Duration {
    let interval = reliable_data_retransmission_interval(underlay, path);
    match underlay.or_else(|| path.map(|path| path.underlay)) {
        Some(UnderlayProtocol::Tcp) => interval.saturating_mul(MPTCP_STALE_LOSS_COUNT),
        Some(UnderlayProtocol::Udp) | None => {
            interval.saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD)
        }
    }
}

/// Product reinjection waits one carrier recovery interval derived from the
/// path that still owns the original range.
pub(crate) fn reliable_relay_tail_reinjection_delay(path: Option<PathSnapshot>) -> Duration {
    reliable_data_retransmission_interval(None, path)
}

/// Backoff for retrying a product sender whose bounded carrier queue is full.
pub(crate) fn sender_service_retry_delay(path: Option<PathSnapshot>) -> Duration {
    (transport_pto_from_snapshot(path) / 16)
        .max(Duration::from_millis(5))
        .min(QUIC_MAX_ACK_DELAY)
}

pub(crate) fn transport_rate_sample_freshness_horizon(
    srtt: Duration,
    rttvar: Duration,
) -> Duration {
    // A rate sample loses placement rights at the same three-PTO boundary where
    // a carrier stops treating prior delivery as current path behavior.
    transport_pto_from_ms(srtt.as_secs_f64() * 1000.0, rttvar.as_secs_f64() * 1000.0)
        .saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD)
}

/// A positive native declaration makes the observed fraction available
/// to the two bulk comparison roles until a fixed observation deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuicBulkLoss {
    pub(crate) expires_at: Instant,
    pub(crate) ppm: u32,
}

pub(crate) fn quic_bulk_proof_freshness_horizon(srtt: Duration, rttvar: Duration) -> Duration {
    transport_rate_sample_freshness_horizon(srtt, rttvar)
}

pub(crate) fn transport_pto_from_snapshot(path: Option<PathSnapshot>) -> Duration {
    path.map_or_else(default_transport_pto, |path| path.transport_timing().pto())
}

/// The MPP projection never receives a native timing fallback.
pub(crate) fn peer_pto_from_snapshot(path: Option<PathSnapshot>) -> Duration {
    path.map_or_else(default_transport_pto, |path| path.peer_timing().pto())
}

pub(crate) fn path_open_pto(path: Option<PathSnapshot>, rtt_is_observed: bool) -> Duration {
    let path_pto = peer_pto_from_snapshot(path);
    if rtt_is_observed && path.is_some_and(|path| path.peer_timing().is_observed()) {
        path_pto
    } else {
        path_pto.max(default_transport_pto())
    }
}

pub(crate) fn path_open_timeout(path: Option<PathSnapshot>, rtt_is_observed: bool) -> Duration {
    path_open_pto(path, rtt_is_observed).saturating_mul(path_open_pto_multiplier(path))
}

pub(crate) fn path_open_pto_multiplier(path: Option<PathSnapshot>) -> u32 {
    path_open_serialized_exchanges(path)
        .saturating_sub(1)
        .saturating_add(persistent_congestion_pto_backoff_multiplier())
}

pub(crate) fn persistent_congestion_pto_backoff_multiplier() -> u32 {
    (0..QUIC_PERSISTENT_CONGESTION_THRESHOLD).fold(0_u32, |total, exponent| {
        total.saturating_add(1_u32.checked_shl(exponent).unwrap_or(u32::MAX))
    })
}

pub(crate) fn path_open_serialized_exchanges(_path: Option<PathSnapshot>) -> u32 {
    // A cold carrier covers transport establishment, authenticated path join,
    // and product carrier admission. Full local OPEN/MAX submission establishes
    // completion of the first two phases, so initial acquisition can price its
    // remaining admission decision separately. Positive target credit remains
    // distinct from this carrier-admission exchange.
    3
}

pub(crate) fn default_transport_pto() -> Duration {
    transport_pto_from_ms(
        RELIABLE_INITIAL_RTT.as_secs_f64() * 1000.0,
        RELIABLE_INITIAL_RTT.as_secs_f64() * 1000.0 / 2.0,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportedHeadRace {
    Ready { expires_at: Instant },
    Pending { ready_at: Instant },
}

/// The receiver is blocked now. Give the Original at least one comparable
/// service interval and race only if the alternate can finish before ordinary
/// repair permission. When `effective_custody` holds an active `Progressing`
/// ordered-carrier projection, race only if the owner is genuinely delayed
/// beyond normal single-RTT propagation (silent past `min_rtt + min(rttvar, min_rtt)`
/// or FIFO backlog exceeding `2 * min_rtt`), comparing against that silence-adjusted
/// FIFO projection; never race `Delivered` bytes.
pub(crate) fn reported_head_window(
    timing: ReliableDataAckGapTiming,
    owner_completion: Option<Duration>,
    effective_custody: Option<OrderedCarrierCustody>,
    owner_custody: Option<OrderedCarrierCustody>,
    owner_rttvar: Duration,
    alternate_completion: Duration,
    now: Instant,
) -> Option<ReportedHeadRace> {
    if matches!(
        owner_custody,
        Some(OrderedCarrierCustody::Delivered | OrderedCarrierCustody::Advancing { .. })
    ) {
        return None;
    }
    let (owner, silence_gate) = match effective_custody {
        Some(OrderedCarrierCustody::Delivered | OrderedCarrierCustody::Advancing { .. }) => {
            return None;
        }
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
    // An alternate can be faster later without any further ACK. Compare
    // against the first instant of strict advantage, retaining the
    // ordinary deadline and the independent propagation gate.
    let mut silence_gate = silence_gate;
    if alternate_completion >= owner {
        let Some(OrderedCarrierCustody::Progressing {
            base,
            progress_at,
            grace,
            lapses_at,
        }) = effective_custody
        else {
            return None;
        };
        let crossing = progress_at
            .checked_add(grace)?
            .checked_add(alternate_completion.saturating_sub(base))?
            .checked_add(Duration::from_nanos(1))?;
        let earliest = silence_gate.map_or(crossing, |t| t.max(crossing));
        if earliest >= lapses_at {
            return None;
        }
        silence_gate = Some(earliest);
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

#[cfg(test)]
#[path = "tests_timing.rs"]
mod tests;
