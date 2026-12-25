//! Carrier-neutral path scoring over immutable snapshots.
//!
//! Deployed queue ownership stays in runtime senders. Deterministic virtual
//! queues and simulation-only policies stay in `simulator`.

mod policy;
mod snapshot;
mod traffic;

pub(crate) use policy::QUIC_INITIAL_WINDOW_PACKETS;
pub use policy::{PathRateScope, PathScore, PathState};
pub use snapshot::PathSnapshot;
pub use traffic::TrafficClass;
pub(crate) use traffic::{
    cyclic_cursor_distance, stream_demand_hint_for_traffic_class,
    traffic_class_from_stream_demand_hint,
};

// Projection is an API boundary. Completion policy cannot inspect the native
// RTT, native rate diagnostics or admission credit of the source snapshot.
#[inline]
pub fn score_path(
    path: PathSnapshot,
    lane: TrafficClass,
    payload_bytes: usize,
) -> Option<PathScore> {
    policy::score_path(
        path.completion(),
        lane,
        payload_bytes,
        policy::PriceFor::Placement,
    )
}

pub(crate) fn exchange_cost_ms(
    path: PathSnapshot,
    exchange_ms: f64,
    offer_bytes: usize,
    current_quic_loss: bool,
) -> f64 {
    policy::exchange_cost_ms(
        path.completion(),
        exchange_ms,
        offer_bytes,
        current_quic_loss,
    )
}

pub(crate) fn score_ready_response(
    path: PathSnapshot,
    lane: TrafficClass,
    payload_bytes: usize,
) -> Option<PathScore> {
    policy::score_path(
        path.completion(),
        lane,
        payload_bytes,
        policy::PriceFor::ReadyResponse,
    )
}

pub(crate) fn initial_open_cost_ms(path: PathSnapshot, lane: TrafficClass) -> f64 {
    policy::initial_open_cost_ms(path.completion(), lane)
}

#[inline]
pub(crate) fn ecf_latency_floor_ms(
    path: PathSnapshot,
    lane: TrafficClass,
    payload_bytes: usize,
) -> Option<f64> {
    policy::ecf_latency_floor_ms(path.completion(), lane, payload_bytes)
}

#[inline]
pub(crate) fn ecf_marginal_completion_ms(
    path: PathSnapshot,
    lane: TrafficClass,
    payload_bytes: usize,
    custody_min_rtt: Option<std::time::Duration>,
) -> Option<f64> {
    policy::ecf_marginal_completion_ms(path.completion(), lane, payload_bytes, custody_min_rtt)
}

#[inline]
pub(crate) fn quic_open_loss_increment_ms(path: PathSnapshot, payload_bytes: usize) -> f64 {
    policy::quic_open_loss_increment_ms(path.completion(), payload_bytes)
}

#[inline]
pub(crate) fn ordered_quantum_loss_reinjection_penalty_ms(
    path: PathSnapshot,
    payload_bytes: usize,
) -> f64 {
    policy::ordered_quantum_additional_loss_penalty_ms(path.completion(), payload_bytes)
}

#[inline]
pub(crate) fn effective_path_rate_bps(path: PathSnapshot, lane: TrafficClass) -> f64 {
    policy::effective_path_rate_bps(path.completion(), lane)
}

pub fn choose_path(
    paths: &[PathSnapshot],
    lane: TrafficClass,
    payload_bytes: usize,
) -> Option<PathScore> {
    paths
        .iter()
        .filter_map(|&p| score_path(p, lane, payload_bytes).map(|score| (path_tier(p), score)))
        .min_by(|(a, x), (b, y)| a.cmp(b).then_with(|| x.eta_ms.total_cmp(&y.eta_ms)))
        .map(|(_, score)| score)
}

/// Cost is a policy boundary independent of delay and service rate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PathTier {
    pub(crate) backup: bool,
    pub(crate) expensive: bool,
}

impl PathTier {
    pub(crate) const ORDER: [Self; 4] = [
        Self {
            backup: false,
            expensive: false,
        },
        Self {
            backup: false,
            expensive: true,
        },
        Self {
            backup: true,
            expensive: false,
        },
        Self {
            backup: true,
            expensive: true,
        },
    ];
    pub(crate) fn next(self) -> Option<Self> {
        Self::ORDER.into_iter().find(|&tier| tier > self)
    }
}

pub(crate) fn path_tier(path: PathSnapshot) -> PathTier {
    PathTier {
        backup: path_is_backup(path),
        expensive: path.policy.expensive,
    }
}

#[inline]
pub(crate) fn path_is_backup(path: PathSnapshot) -> bool {
    policy::path_is_backup(path.completion())
}

#[inline]
pub(crate) fn path_is_schedulable(path: PathSnapshot, lane: TrafficClass) -> bool {
    policy::path_is_schedulable(path.completion(), lane)
}

#[inline]
pub(crate) fn path_within_adaptive_lead_hysteresis(
    old_eta_ms: f64,
    old: PathSnapshot,
    best_eta_ms: f64,
    best: PathSnapshot,
    payload_bytes: usize,
) -> bool {
    policy::path_within_adaptive_lead_hysteresis(
        old_eta_ms,
        old.completion(),
        best_eta_ms,
        best.completion(),
        payload_bytes,
    )
}

#[inline]
pub(crate) fn path_has_material_completion_advantage(
    candidate_eta_ms: f64,
    candidate: PathSnapshot,
    available_eta_ms: f64,
    available: PathSnapshot,
) -> bool {
    policy::path_has_material_completion_advantage(
        candidate_eta_ms,
        candidate.completion(),
        available_eta_ms,
        available.completion(),
    )
}

#[inline]
pub(crate) fn path_pto_ms(path: PathSnapshot) -> f64 {
    policy::path_pto_ms(path.completion())
}

#[inline]
pub(crate) fn payload_tx_ms(path: PathSnapshot, payload_bytes: usize) -> f64 {
    policy::payload_tx_ms(path.completion(), payload_bytes)
}

#[inline]
pub(crate) fn path_bdp_bytes(path: PathSnapshot) -> usize {
    ((policy::effective_path_rate_bps(path.completion(), TrafficClass::Throughput) / 8.0)
        * (path.peer_timing().srtt_ms().max(1.0) / 1000.0))
        .ceil()
        .max(1.0) as usize
}

#[cfg(test)]
#[path = "scheduler/tests_policy.rs"]
mod tests_policy;
