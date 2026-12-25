//! Pure production path eligibility and completion scoring.
//!
//! Formulas consume live evidence and protocol-derived timing; this module owns
//! no queues, flow lifetimes, carrier I/O, or simulator-only heuristics.

use super::{TrafficClass, snapshot::CompletionPath};
use crate::model::capacity::TRANSPORT_MSS_BYTES;
use crate::protocol::{PathId, PathUsage, UnderlayProtocol};

pub(crate) const QUIC_INITIAL_WINDOW_PACKETS: f64 = 10.0;
const QUIC_MAX_ACK_DELAY_MS: f64 = 25.0;
const QUIC_PERSISTENT_CONGESTION_THRESHOLD: f64 = 3.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathState {
    Active,
    Suspect,
    Draining,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathRateScope {
    /// Product ACK timing already measures one flow's delivered share.
    PerFlowGoodput,
    /// Carrier telemetry or a configured prior describes shared path capacity.
    PathCapacity,
}

/// Retains a current lead when the challenger does not clear measured timing
/// and one scheduling quantum of queue uncertainty.
pub(super) fn path_within_adaptive_lead_hysteresis(
    old_eta_ms: f64,
    old_snapshot: CompletionPath<'_>,
    best_eta_ms: f64,
    best_snapshot: CompletionPath<'_>,
    payload_bytes: usize,
) -> bool {
    let jitter_hysteresis_ms = old_snapshot
        .timing()
        .rttvar_ms()
        .max(best_snapshot.timing().rttvar_ms());
    let queue_hysteresis_bytes = payload_bytes as u64;
    old_eta_ms <= best_eta_ms + jitter_hysteresis_ms
        && old_snapshot.queue_bytes() <= best_snapshot.queue_bytes() + queue_hysteresis_bytes
}

/// Whether one candidate has a completion lead beyond measured timing
/// uncertainty. Both ETAs already include carrier/Product flight, queue, and
/// the next scheduling quantum, so raw queue bytes must not be counted again.
pub(super) fn path_has_material_completion_advantage(
    candidate_eta_ms: f64,
    candidate_snapshot: CompletionPath<'_>,
    available_eta_ms: f64,
    available_snapshot: CompletionPath<'_>,
) -> bool {
    let jitter_hysteresis_ms = candidate_snapshot
        .timing()
        .rttvar_ms()
        .max(available_snapshot.timing().rttvar_ms());
    candidate_eta_ms + jitter_hysteresis_ms < available_eta_ms
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PathScore {
    pub path_id: PathId,
    pub eta_ms: f64,
}

/// MPTCP-style backup preference is directional. Local configuration may be
/// stricter than the peer, so either source can reserve a path as fallback.
pub(super) fn path_is_backup(path: CompletionPath<'_>) -> bool {
    path.policy().backup || path.peer_usage() == Some(PathUsage::Backup)
}

fn queued_seconds(path: CompletionPath<'_>, lane: TrafficClass, rate: f64) -> f64 {
    let carrier_work = path
        .queue_bytes()
        .saturating_add(path.bytes_in_flight())
        .max(path.tcp_peer_unconfirmed_bytes().unwrap_or(0));
    let data_level_work = path
        .data_level_queue_bytes()
        .saturating_add(path.data_level_bytes_in_flight());
    // MPTCP ECF compares the ordered Data Sequence completion frontier, for
    // which native and Data-ACK flight overlap. Independent latency-sensitive
    // work is not behind another flow's Data ACK; it follows only bytes still
    // queued above the carrier plus work owned by the native transport.
    let path_work = match lane {
        TrafficClass::Throughput => carrier_work.max(data_level_work),
        TrafficClass::Control | TrafficClass::RealtimeDatagram | TrafficClass::Latency => {
            path.data_level_queue_bytes().saturating_add(carrier_work)
        }
    };
    if path.tcp_peer_unconfirmed_bytes().is_some()
        && path.rate_scope() == PathRateScope::PathCapacity
    {
        // The physical counter belongs to the entire carrier. Sharing its
        // rate again by this flow's competitors multiplies the same drain.
        let carrier_seconds = carrier_work as f64 * 8.0 / path.delivery_rate_bps().max(1.0);
        match lane {
            TrafficClass::Throughput => carrier_seconds.max(data_level_work as f64 * 8.0 / rate),
            _ => carrier_seconds + path.data_level_queue_bytes() as f64 * 8.0 / rate,
        }
    } else {
        path_work as f64 * 8.0 / rate
    }
}

/// An authenticated CREATE consumes one peer exchange. Serialization is
/// local to this candidate. Charge actual debt regardless of forecast.
/// Existing registrations only break ties at the caller.
pub(super) fn exchange_cost_ms(
    path: CompletionPath<'_>,
    exchange_ms: f64,
    offer_bytes: usize,
    current_quic_loss: bool,
) -> f64 {
    let lane = TrafficClass::Latency;
    let rate = effective_path_rate_bps(path, lane);
    let work = queued_seconds(path, lane, rate) + offer_bytes as f64 * 8.0 / rate;
    let native_loss = if current_quic_loss {
        quic_open_loss_increment_ms(path, offer_bytes)
    } else {
        0.0
    };
    exchange_ms + work * 1000.0 + adaptive_loss_reinjection_penalty_ms(path) + native_loss
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PriceFor {
    Placement,
    ReadyResponse,
}

pub(super) fn score_path(
    path: CompletionPath<'_>,
    lane: TrafficClass,
    payload_bytes: usize,
    purpose: PriceFor,
) -> Option<PathScore> {
    if !path_is_schedulable(path, lane) {
        return None;
    }

    let rate = effective_path_rate_bps(path, lane);
    let queued_seconds = queued_seconds(path, lane, rate);
    let payload_bits = payload_bytes as f64 * 8.0;

    let mut eta_ms = path.timing().srtt_ms() / 2.0;
    eta_ms += queued_seconds * 1000.0;
    eta_ms += payload_bits / rate * 1000.0;
    eta_ms += path.timing().rttvar_ms();
    eta_ms += adaptive_loss_reinjection_penalty_ms(path);
    eta_ms += adaptive_low_confidence_penalty_ms(path);
    // A ready server writer has already arbitrated this turn. An
    // interactive response waiting for its Data ACK does not occupy
    // the writer for another peer PTO. Keep queue and actual cost.
    if purpose != PriceFor::ReadyResponse || !lane.is_bulk() {
        eta_ms += active_flow_penalty_ms(path, lane);
    }

    if path.state() == PathState::Suspect {
        eta_ms += suspect_penalty_ms(path, lane);
    }
    Some(PathScore {
        path_id: path.id(),
        eta_ms,
    })
}

/// Rate-independent propagation, variation, and ordered-quantum loss floor used
/// by Earliest Completion First (RFC Section 15.1) before a candidate has fresh
/// measured delivery-rate evidence (avoiding division by the conservative
/// startup rate prior).
///
/// Keep the advisory interactive preference in opening and future
/// placement. It contributes no physical delay to this floor or to a
/// ready response writer.
pub(super) fn ecf_latency_floor_ms(
    path: CompletionPath<'_>,
    lane: TrafficClass,
    payload_bytes: usize,
) -> Option<f64> {
    if !path_is_schedulable(path, lane) {
        return None;
    }
    let mut eta_ms = path.timing().srtt_ms().max(1.0) / 2.0;
    eta_ms += path.timing().rttvar_ms().max(0.0);
    eta_ms += ordered_quantum_loss_reinjection_penalty_ms(path, payload_bytes);
    if path.state() == PathState::Suspect {
        eta_ms += suspect_penalty_ms(path, lane);
    }
    Some(eta_ms)
}

/// Marginal delivery time of a newly transmitted `payload_bytes` quantum on a
/// measured path for Earliest Completion First (RFC Section 15.1).
///
/// Bytes up to one bandwidth-delay product are already pipelined in flight on
/// the wire; only local unsent queue or excess standing queue above one BDP
/// delays the marginal quantum beyond one-way propagation + serialization.
/// Carrier-wide flight always drains at carrier capacity (not single-flow
/// goodput), while per-flow debt and the marginal quantum drain at the flow's
/// fair share (`effective_path_rate_bps`), avoiding fabricated `(K - 1) * SRTT`
/// delay on shared carriers under both `PathCapacity` and `PerFlowGoodput`.
pub(super) fn ecf_marginal_completion_ms(
    path: CompletionPath<'_>,
    lane: TrafficClass,
    payload_bytes: usize,
    custody_min_rtt: Option<std::time::Duration>,
) -> Option<f64> {
    let mut eta_ms = ecf_latency_floor_ms(path, lane, payload_bytes)?;
    let flow_rate = effective_path_rate_bps(path, lane).max(1.0);
    let srtt_ms = path.timing().srtt_ms();
    if !srtt_ms.is_finite() || !flow_rate.is_finite() {
        return None;
    }
    // A genuine increase in propagation time can leave a normal flight
    // above the smoothed BDP. Price the longer round only to the extent
    // supported by both the MPP clock and the exact TCP service minimum.
    // Charge that same propagation in the floor, even on an empty pipe.
    let smoothed = srtt_ms.max(1.0);
    let service_ms = match (path.underlay(), custody_min_rtt) {
        (UnderlayProtocol::Tcp, Some(minimum)) if path.state() == PathState::Active => smoothed
            .max(
                path.timing()
                    .round_basis_ms()
                    .min(minimum.as_secs_f64() * 1000.0),
            ),
        _ => smoothed,
    };
    eta_ms += (service_ms - smoothed) / 2.0;
    let service_s = service_ms / 1000.0;
    let carrier_work = path
        .queue_bytes()
        .saturating_add(path.bytes_in_flight())
        .max(path.tcp_peer_unconfirmed_bytes().unwrap_or(0));
    let data_level_work = path
        .data_level_queue_bytes()
        .saturating_add(path.data_level_bytes_in_flight());
    // Normal steady-state pipe headroom (1.25x BDP, matching TcpPeerService's
    // PEER_SUSTAINED_PIPE_GAIN and BBR's ProbeBW gain) is expected pipelining,
    // not standing congestion queue; only backlog above 1.25x BDP delays the
    // marginal quantum on equal-RTT clean links.
    let flow_bdp_bytes = ((flow_rate / 8.0) * service_s).ceil() as u64;
    let flow_pipe_bytes = flow_bdp_bytes.saturating_mul(5) / 4;
    let flow_excess_bytes = path
        .data_level_queue_bytes()
        .max(data_level_work.saturating_sub(flow_pipe_bytes));
    let flow_excess_s = (flow_excess_bytes as f64) * 8.0 / flow_rate;

    let carrier_rate = if path.rate_scope() == PathRateScope::PathCapacity {
        path.delivery_rate_bps().max(1.0)
    } else {
        let active_bulk_flows = path
            .active_flows()
            .saturating_sub(path.active_latency_sensitive_flows())
            .max(1) as f64;
        path.carrier_delivery_rate_bps()
            .filter(|rate| rate.is_finite() && *rate > 0.0)
            .unwrap_or(flow_rate * active_bulk_flows)
            .max(flow_rate)
    };
    if !carrier_rate.is_finite() {
        return None;
    }
    let carrier_bdp_bytes = ((carrier_rate / 8.0) * service_s).ceil() as u64;
    let carrier_pipe_bytes = carrier_bdp_bytes.saturating_mul(5) / 4;
    let carrier_excess_bytes = path
        .queue_bytes()
        .max(carrier_work.saturating_sub(carrier_pipe_bytes));
    let carrier_excess_s = (carrier_excess_bytes as f64) * 8.0 / carrier_rate;

    let excess_seconds = carrier_excess_s.max(flow_excess_s);
    let payload_seconds = (payload_bytes as f64) * 8.0 / flow_rate;
    eta_ms += (excess_seconds + payload_seconds) * 1000.0;
    Some(eta_ms)
}

/// For ordinary discovery before delivery evidence, price one peer
/// exchange. Price the existing contention and loss in the same time units.
/// Startup rate and variation priors do not describe an occupied writer.
pub(super) fn initial_open_cost_ms(path: CompletionPath<'_>, lane: TrafficClass) -> f64 {
    path.timing().srtt_ms()
        + active_flow_penalty_ms(path, lane)
        + adaptive_loss_reinjection_penalty_ms(path)
}

fn active_flow_penalty_ms(path: CompletionPath<'_>, lane: TrafficClass) -> f64 {
    match lane {
        TrafficClass::Throughput => {
            f64::from(path.active_latency_sensitive_flows()) * path_pto_ms(path)
        }
        TrafficClass::Control | TrafficClass::RealtimeDatagram | TrafficClass::Latency => {
            let contending_flows = match path.underlay() {
                // Independent priority-0 QUIC bulk streams do not multiply HOL
                // contention against a prioritized latency stream; count peer
                // latency flows plus at most one unit for concurrent bulk load.
                UnderlayProtocol::Udp => {
                    path.active_latency_sensitive_flows()
                        .saturating_add(u32::from(
                            path.active_flows() > path.active_latency_sensitive_flows(),
                        ))
                }
                UnderlayProtocol::Tcp => path.active_flows(),
            };
            f64::from(contending_flows) * path_pto_ms(path) / QUIC_INITIAL_WINDOW_PACKETS
        }
    }
}

pub(super) fn effective_path_rate_bps(path: CompletionPath<'_>, lane: TrafficClass) -> f64 {
    let rate = match path.rate_scope() {
        PathRateScope::PerFlowGoodput => path.delivery_rate_bps(),
        // Completion predicts achieved service. A congestion controller's
        // pacing rate is its current send intent and can transiently exceed the
        // delivered path rate by a large startup gain.
        PathRateScope::PathCapacity => path.delivery_rate_bps(),
    }
    .max(1.0);
    match lane {
        TrafficClass::Throughput if matches!(path.rate_scope(), PathRateScope::PathCapacity) => {
            let active_bulk_flows = path
                .active_flows()
                .saturating_sub(path.active_latency_sensitive_flows())
                .max(1) as f64;
            rate / active_bulk_flows
        }
        TrafficClass::Control
        | TrafficClass::Latency
        | TrafficClass::RealtimeDatagram
        | TrafficClass::Throughput => rate,
    }
}

pub(super) fn path_is_schedulable(path: CompletionPath<'_>, lane: TrafficClass) -> bool {
    if matches!(path.state(), PathState::Failed | PathState::Draining) {
        return false;
    }
    if path.policy().probe_only && lane != TrafficClass::Control {
        return false;
    }
    if lane == TrafficClass::Throughput && !path.policy().bulk_allowed {
        return false;
    }
    if lane == TrafficClass::RealtimeDatagram && path.policy().no_udp {
        return false;
    }
    true
}

fn suspect_penalty_ms(path: CompletionPath<'_>, lane: TrafficClass) -> f64 {
    if prefers_low_reorder(lane) {
        0.0
    } else {
        path_pto_ms(path) * QUIC_PERSISTENT_CONGESTION_THRESHOLD
    }
}

fn prefers_low_reorder(lane: TrafficClass) -> bool {
    lane.is_latency_sensitive()
}

pub(super) fn adaptive_loss_reinjection_penalty_ms(path: CompletionPath<'_>) -> f64 {
    let loss = path.loss_rate().clamp(0.0, 1.0);
    if loss <= f64::EPSILON {
        return 0.0;
    }
    let denominator_floor = 1.0 / QUIC_INITIAL_WINDOW_PACKETS;
    let expected_reinjections = loss / (1.0 - loss).max(denominator_floor);
    expected_reinjections * path_pto_ms(path)
}

/// Expected extra recovery delay for an ordered `payload_bytes` quantum of
/// `N = ceil(payload_bytes / MSS)` independent packets under i.i.d. loss `p`:
///
///   E[max_{1..=N} G_j] = sum_{r=1..} (1 - (1 - p^r)^N)
///
/// Applies to end-to-end UDP/QUIC packet-loss telemetry (`carrier_loss_rate`
/// alongside `loss_rate`) without conflating QUIC stream loss with MPP
/// datagram loss pruning. Skips TCP because `TCP_INFO` `total_retrans /
/// data_segs_out` is a local-hop cumulative counter that never decays while
/// ECF suppresses sends (a single cold-socket TLP would deadlock TCP); real
/// end-to-end TCP loss is natively captured in `TcpPeerService` delivery rate
/// and `peer_timing`. Reduces identically to `p / (1 - p)` when `N = 1` and
/// `0` when `p = 0`.
pub(super) fn ordered_quantum_loss_reinjection_penalty_ms(
    path: CompletionPath<'_>,
    payload_bytes: usize,
) -> f64 {
    if path.underlay() == UnderlayProtocol::Tcp {
        return 0.0;
    }
    let raw_loss = path.loss_rate();
    let base_loss = if raw_loss.is_finite() {
        raw_loss.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let carrier_loss = path
        .carrier_loss_rate()
        .filter(|rate| rate.is_finite())
        .map_or(0.0, |rate| rate.clamp(0.0, 1.0));
    ordered_loss_cost_ms(path, payload_bytes, base_loss.max(carrier_loss))
}

/// An initial exchange prices a single packet. A payload-bearing opening
/// prices the same number of ordered bytes as its serialization estimate.
/// Keep application datagram loss and native QUIC loss separate, and never
/// charge the single-packet term already present in either quote twice.
pub(super) fn quic_open_loss_increment_ms(path: CompletionPath<'_>, payload_bytes: usize) -> f64 {
    let Some(loss) = path
        .carrier_loss_rate()
        .filter(|x| x.is_finite() && *x > 0.)
    else {
        return 0.;
    };
    if path.underlay() != UnderlayProtocol::Udp {
        return 0.;
    }
    (ordered_loss_cost_ms(path, payload_bytes, loss) - adaptive_loss_reinjection_penalty_ms(path))
        .max(0.)
}

fn ordered_loss_cost_ms(path: CompletionPath<'_>, payload_bytes: usize, loss: f64) -> f64 {
    if !loss.is_finite() || loss <= f64::EPSILON {
        return 0.0;
    }
    let denominator_floor = 1.0 / QUIC_INITIAL_WINDOW_PACKETS;
    let bounded_loss = loss.min(1.0 - denominator_floor);
    let packets = payload_bytes.div_ceil(TRANSPORT_MSS_BYTES).max(1) as f64;
    if packets <= 1.0 {
        return (bounded_loss / (1.0 - bounded_loss)) * path_pto_ms(path);
    }
    let mut expected_rounds = 0.0;
    let mut p_pow = bounded_loss;
    for _ in 0..64 {
        let tail_prob = -((packets * (-p_pow).ln_1p()).exp_m1());
        expected_rounds += tail_prob;
        if tail_prob < 1e-6 {
            break;
        }
        p_pow *= bounded_loss;
    }
    expected_rounds * path_pto_ms(path)
}

/// Additional ordered-quantum UDP/QUIC loss recovery delay beyond the
/// single-packet `adaptive_loss_reinjection_penalty_ms` already folded into
/// `score_path`, preventing single-packet double-counting when a QUIC carrier
/// simultaneously carries non-zero MPP datagram `loss_rate` and native
/// `carrier_loss_rate`.
pub(super) fn ordered_quantum_additional_loss_penalty_ms(
    path: CompletionPath<'_>,
    payload_bytes: usize,
) -> f64 {
    let total = ordered_quantum_loss_reinjection_penalty_ms(path, payload_bytes);
    if total <= 0.0 {
        return 0.0;
    }
    (total - adaptive_loss_reinjection_penalty_ms(path)).max(0.0)
}

fn adaptive_low_confidence_penalty_ms(path: CompletionPath<'_>) -> f64 {
    (1.0 - path.confidence().clamp(0.0, 1.0)) * path_pto_ms(path) / QUIC_INITIAL_WINDOW_PACKETS
}

pub(super) fn payload_tx_ms(path: CompletionPath<'_>, payload_bytes: usize) -> f64 {
    payload_bytes as f64 * 8.0 / effective_path_rate_bps(path, TrafficClass::Throughput) * 1000.0
}

pub(super) fn path_pto_ms(path: CompletionPath<'_>) -> f64 {
    let srtt = path.timing().srtt_ms().max(1.0);
    let rttvar = path.timing().rttvar_ms().max(srtt / 8.0);
    srtt + (4.0 * rttvar).max(1.0) + srtt.min(QUIC_MAX_ACK_DELAY_MS)
}
