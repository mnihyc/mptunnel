use crate::model::capacity::{
    MIN_RELIABLE_PIPE_PACKETS, PATH_OPEN_SCORE_BYTES, QUIC_TIMER_GRANULARITY,
    min_reliable_service_quantum_bytes, reliable_relay_buffer_len,
    reliable_relay_scheduler_quantum_cap,
};
use crate::model::timing::peer_pto_from_snapshot;
use crate::mux::MuxLimits;
use crate::scheduler::{PathSnapshot, TrafficClass};
use std::time::{Duration, Instant};

/// Capacity belongs to the sender direction that measured it. Receivers may
/// still use carrier timing without borrowing the opposite sender's rate.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReliableRelayFlowPathEvidence {
    capacity: Option<PathSnapshot>,
    timing: Option<PathSnapshot>,
}

impl ReliableRelayFlowPathEvidence {
    pub(in crate::runtime) const fn measured(path: Option<PathSnapshot>) -> Self {
        Self {
            capacity: path,
            timing: path,
        }
    }

    pub(in crate::runtime) const fn timing_only(path: Option<PathSnapshot>) -> Self {
        Self {
            capacity: None,
            timing: path,
        }
    }
}

impl From<Option<PathSnapshot>> for ReliableRelayFlowPathEvidence {
    fn from(path: Option<PathSnapshot>) -> Self {
        Self::measured(path)
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReliableRelayFlowSignals {
    observed_offset: u64,
    queued_unsent_bytes: usize,
    pending_delivery_bytes: usize,
}

impl ReliableRelayFlowSignals {
    pub(in crate::runtime) fn new(observed_offset: u64) -> Self {
        Self {
            observed_offset,
            queued_unsent_bytes: 0,
            pending_delivery_bytes: 0,
        }
    }

    /// Unsent queue bytes are buffered demand. Unacknowledged or reordered
    /// bytes preserve established demand while delivery is still in progress;
    /// pending delivery alone never promotes throughput.
    pub(in crate::runtime) fn with_product_work(
        mut self,
        queued_unsent_bytes: usize,
        pending_delivery_bytes: usize,
    ) -> Self {
        self.queued_unsent_bytes = queued_unsent_bytes;
        self.pending_delivery_bytes = pending_delivery_bytes;
        self
    }

    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) fn observed_bytes(self) -> u64 {
        self.observed_offset
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReliableRelayFlowDemandTracker {
    current: TrafficClass,
    epoch_started_at: Option<Instant>,
    epoch_bytes: u64,
    last_progress_at: Instant,
    next_rebalance_at: Instant,
    last_rebalance_interval: Duration,
    last_observed_offset: u64,
    filled_grant_bytes: usize,
    product_rate_bps: f64,
}

impl ReliableRelayFlowDemandTracker {
    #[cfg(test)]
    pub(in crate::runtime) fn new() -> Self {
        Self::with_initial_lane(TrafficClass::Latency)
    }

    /// Seeds a reliable stream from one peer hint; later decisions use only
    /// observed demand and live path timing, so the hint cannot become sticky.
    pub(in crate::runtime) fn with_initial_lane(initial: TrafficClass) -> Self {
        let now = Instant::now();
        Self {
            current: if initial.is_bulk() {
                TrafficClass::Throughput
            } else {
                TrafficClass::Latency
            },
            epoch_started_at: None,
            epoch_bytes: 0,
            last_progress_at: now,
            next_rebalance_at: now,
            last_rebalance_interval: reliable_flow_rebalance_interval(None),
            last_observed_offset: 0,
            filled_grant_bytes: 0,
            product_rate_bps: 0.0,
        }
    }

    /// A shared-buffer grant can be smaller than the local read offer.
    /// Then the source cannot exhibit a whole queued window in one read.
    /// Retain the run of fully used, constrained grants. A partial read,
    /// an unconstrained read or an actual Pending poll ends the run.
    pub(super) fn observe_read(&mut self, requested: usize, granted: usize, read: usize) {
        self.filled_grant_bytes = if granted < requested && read == granted {
            self.filled_grant_bytes.saturating_add(read)
        } else {
            0
        };
    }

    pub(in crate::runtime) fn current_lane(&self) -> TrafficClass {
        self.current
    }

    /// Returns the source admission still available while the active relay
    /// lane is latency-oriented. Credit belongs to this demand episode, not
    /// to the reliable stream's lifetime Data Sequence offset.
    pub(in crate::runtime) fn latency_startup_credit_remaining_bytes(
        &self,
        active_lane: TrafficClass,
        path: Option<PathSnapshot>,
        mux_limits: MuxLimits,
    ) -> usize {
        if active_lane != TrafficClass::Latency {
            return usize::MAX;
        }
        // Admission and unconditional byte classification share one boundary.
        // The classifier's idle transition starts a fresh bounded episode.
        let cap = reliable_flow_bulk_threshold_bytes(path, mux_limits);
        usize::try_from(cap.saturating_sub(self.epoch_bytes)).unwrap_or(usize::MAX)
    }

    pub(in crate::runtime) fn refresh(
        &mut self,
        signals: ReliableRelayFlowSignals,
        path: impl Into<ReliableRelayFlowPathEvidence>,
        mux_limits: MuxLimits,
    ) -> ReliableRelayFlowDecision {
        let path = path.into();
        let now = Instant::now();
        #[cfg(feature = "lab-diagnostics")]
        let observed_bytes = signals.observed_bytes();
        let product_delta = signals
            .observed_offset
            .saturating_sub(self.last_observed_offset);
        if product_delta > 0 {
            self.last_progress_at = now;
            self.epoch_started_at.get_or_insert(now);
            self.epoch_bytes = self.epoch_bytes.saturating_add(product_delta);
        }
        self.last_observed_offset = self.last_observed_offset.max(signals.observed_offset);
        let previous = self.current;
        let rebalance_interval = reliable_flow_rebalance_interval(path.timing);
        self.last_rebalance_interval = rebalance_interval;
        let threshold = reliable_flow_bulk_threshold_bytes(path.capacity, mux_limits);
        // Poll frequency is not demand. Fresh bytes establish the demand
        // epoch; queued product work shows current buffered demand while
        // transport or data-level credit catches up.
        let has_queued_unsent_work = signals.queued_unsent_bytes > 0;
        let has_active_product_work = has_queued_unsent_work || signals.pending_delivery_bytes > 0;
        let idle_gap = product_delta == 0
            && !has_active_product_work
            && now.duration_since(self.last_progress_at)
                >= reliable_flow_interactive_idle_gap(path.timing);
        if idle_gap {
            self.epoch_started_at = None;
            self.epoch_bytes = 0;
            self.filled_grant_bytes = 0;
            self.product_rate_bps = 0.0;
        }
        let flow_age = self
            .epoch_started_at
            .map_or(Duration::ZERO, |started_at| now.duration_since(started_at));
        // Average admitted product demand over the active epoch is independent
        // of how often transport events happen to wake this relay task.
        self.product_rate_bps = if self.epoch_bytes == 0 {
            0.0
        } else {
            self.epoch_bytes as f64 * 8.0
                / flow_age
                    .as_secs_f64()
                    .max(QUIC_TIMER_GRANULARITY.as_secs_f64())
        };
        let rate_threshold = reliable_flow_bulk_rate_threshold_bps(path.capacity, mux_limits);
        let rate_proven_bulk = self.product_rate_bps >= rate_threshold;
        let rate_evidence_bytes =
            reliable_flow_rate_bulk_evidence_bytes(path.capacity, mux_limits, threshold);
        let path_open_threshold =
            reliable_relay_bulk_path_open_threshold_bytes(path.capacity, mux_limits);
        let preopen_additional_paths = !idle_gap
            && self.current != TrafficClass::Throughput
            && self.epoch_bytes >= path_open_threshold;
        // A slow first path may hide demand queued at the remote sender.
        // Price earlier capacity discovery separately from promotion. This
        // signal only exists on a new advance, never on a polling wake.
        let preopen_on_progress = product_delta > 0
            && self.current != TrafficClass::Throughput
            && self.epoch_bytes < path_open_threshold
            && additional_service_demand(self.epoch_bytes, flow_age, path.timing, mux_limits);
        // Reaching the path-sized demand threshold is itself sufficient bulk
        // evidence. Requiring another event or timer here would deadlock the
        // latency startup admission boundary at exactly the same byte offset.
        let byte_proven_bulk = self.epoch_bytes >= threshold;
        let rate_proven_sustained_bulk =
            rate_proven_bulk && self.epoch_bytes >= rate_evidence_bytes;
        // Following the general-purpose heuristic in RFC 8684 section 3.9.2,
        // interpret buffered data only in initial-window units. Several
        // admitted initial windows plus another queued window are sustained
        // demand without making Data-ACK flight or a residual tail into proof.
        let queued_demand_floor = PATH_OPEN_SCORE_BYTES
            .min(reliable_relay_buffer_len(mux_limits))
            .max(1);
        // A new local read can demonstrate the same sustained demand
        // through a series of smaller shared grants. These two witnesses
        // can overlap. Never add them or promote from a timer/ACK alone.
        let buffered_bulk = (signals.queued_unsent_bytes >= queued_demand_floor
            || (product_delta > 0 && self.filled_grant_bytes >= queued_demand_floor))
            && self.epoch_bytes >= path_open_threshold;
        let sustained_bulk = byte_proven_bulk || rate_proven_sustained_bulk || buffered_bulk;
        let lane = if !idle_gap && (self.current == TrafficClass::Throughput || sustained_bulk) {
            TrafficClass::Throughput
        } else {
            if idle_gap {
                self.next_rebalance_at = now;
            }
            TrafficClass::Latency
        };
        self.current = lane;
        let promoted_to_throughput =
            previous != TrafficClass::Throughput && self.current == TrafficClass::Throughput;
        let rebalance_due = self.current == TrafficClass::Throughput
            && (promoted_to_throughput || now >= self.next_rebalance_at);
        ReliableRelayFlowDecision {
            lane,
            previous_lane: previous,
            promoted_to_throughput,
            rebalance_due,
            preopen_additional_paths,
            preopen_on_progress,
            advance: product_delta,
            current_epoch_bytes: self.epoch_bytes,
            outstanding: signals
                .queued_unsent_bytes
                .saturating_add(signals.pending_delivery_bytes),
            #[cfg(feature = "lab-diagnostics")]
            observed_bytes,
            #[cfg(feature = "lab-diagnostics")]
            product_rate_bps: self.product_rate_bps,
            #[cfg(feature = "lab-diagnostics")]
            byte_proven_bulk,
            #[cfg(feature = "lab-diagnostics")]
            rate_proven_sustained_bulk,
            #[cfg(feature = "lab-diagnostics")]
            buffered_bulk,
            #[cfg(feature = "lab-diagnostics")]
            rebalance_interval,
        }
    }

    pub(in crate::runtime) fn should_rebalance(self, update: ReliableRelayFlowDecision) -> bool {
        update.rebalance_due
    }

    pub(in crate::runtime) fn mark_rebalance_attempted(&mut self) {
        self.next_rebalance_at = Instant::now() + self.last_rebalance_interval;
    }
}

/// Leave the entire first scoring flight to the original path. After
/// observing a peer recovery interval, the remaining volume must support
/// a minimum service quantum per such interval over the active epoch.
/// Neither local transport RTT nor reverse-direction rate is evidence.
fn additional_service_demand(
    bytes: u64,
    age: Duration,
    timing: Option<PathSnapshot>,
    limits: MuxLimits,
) -> bool {
    let surplus = bytes.saturating_sub(PATH_OPEN_SCORE_BYTES as u64);
    if surplus == 0 {
        return false;
    }
    let Some(peer) = timing
        .map(|path| path.peer_timing())
        .filter(|t| t.is_observed())
    else {
        return false;
    };
    let interval = peer.pto();
    // The right side fits in u128 even at Duration::MAX. Saturating a
    // larger left side cannot change the comparison.
    age >= interval
        && u128::from(surplus).saturating_mul(interval.as_nanos())
            >= min_reliable_service_quantum_bytes(limits) as u128 * age.as_nanos()
}

fn reliable_flow_bulk_rate_threshold_bps(path: Option<PathSnapshot>, mux_limits: MuxLimits) -> f64 {
    let service_quantum =
        reliable_relay_scheduler_quantum_cap(path, TrafficClass::Throughput, mux_limits).max(1);
    service_quantum as f64 * 8.0
        / peer_pto_from_snapshot(path)
            .as_secs_f64()
            .max(QUIC_TIMER_GRANULARITY.as_secs_f64())
}

fn reliable_flow_rate_bulk_evidence_bytes(
    path: Option<PathSnapshot>,
    mux_limits: MuxLimits,
    full_threshold: u64,
) -> u64 {
    let service_quantum =
        reliable_relay_scheduler_quantum_cap(path, TrafficClass::Throughput, mux_limits) as u64;
    let floor = service_quantum.max(PATH_OPEN_SCORE_BYTES as u64).max(1);
    floor.min(full_threshold.max(1))
}

fn reliable_flow_interactive_idle_gap(path: Option<PathSnapshot>) -> Duration {
    peer_pto_from_snapshot(path)
}

fn reliable_flow_rebalance_interval(path: Option<PathSnapshot>) -> Duration {
    reliable_flow_interactive_idle_gap(path).div_f64(2.0)
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReliableRelayFlowDecision {
    pub(in crate::runtime) lane: TrafficClass,
    pub(in crate::runtime) previous_lane: TrafficClass,
    #[cfg_attr(not(any(test, feature = "lab-diagnostics")), allow(dead_code))]
    pub(in crate::runtime) promoted_to_throughput: bool,
    pub(in crate::runtime) rebalance_due: bool,
    pub(in crate::runtime) preopen_additional_paths: bool,
    pub(super) preopen_on_progress: bool,
    /// Positive delta of this direction's monotone observed frontier.
    pub(super) advance: u64,
    pub(super) current_epoch_bytes: u64,
    pub(super) outstanding: usize,
    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) observed_bytes: u64,
    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) product_rate_bps: f64,
    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) byte_proven_bulk: bool,
    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) rate_proven_sustained_bulk: bool,
    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) buffered_bulk: bool,
    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) rebalance_interval: Duration,
}

pub(in crate::runtime) fn reliable_flow_bulk_threshold_bytes(
    path: Option<PathSnapshot>,
    mux_limits: MuxLimits,
) -> u64 {
    let relay_chunk = reliable_relay_buffer_len(mux_limits) as u64;
    let window = mux_limits.max_stream_window_bytes.max(relay_chunk);
    let service_quantum =
        reliable_relay_scheduler_quantum_cap(path, TrafficClass::Throughput, mux_limits) as u64;
    let bdp_bytes = path.map_or(relay_chunk, |path| {
        ((path.delivery_rate_bps.max(1.0) / 8.0) * (path.peer_timing().srtt_ms().max(1.0) / 1000.0))
            .ceil() as u64
    });
    bdp_bytes
        .max(service_quantum)
        .max(PATH_OPEN_SCORE_BYTES as u64)
        .min(window)
}

pub(in crate::runtime) fn reliable_relay_bulk_path_open_threshold_bytes(
    path: Option<PathSnapshot>,
    mux_limits: MuxLimits,
) -> u64 {
    let bulk_floor = reliable_flow_rate_bulk_evidence_bytes(
        path,
        mux_limits,
        reliable_flow_bulk_threshold_bytes(path, mux_limits),
    );
    let initial_window = PATH_OPEN_SCORE_BYTES as u64;
    let amortized_probe_floor = initial_window.saturating_mul(MIN_RELIABLE_PIPE_PACKETS as u64);
    if bulk_floor <= initial_window {
        bulk_floor
    } else {
        amortized_probe_floor.clamp(initial_window.saturating_add(1), bulk_floor)
    }
}

#[cfg(test)]
#[path = "tests_flow.rs"]
mod tests;
