//! Request-direction product ACK and delivery-rate evidence.
//!
//! Carrier services attribute exact bytes and timestamps. This model advances
//! bounded evidence without reading sockets, queues, or mutable path state.

use super::ack_clock::reliable_data_ack_rate_coverage_floor_bytes;
use super::capacity::{
    PATH_OPEN_SCORE_BYTES, PathRateSample, product_delivery_samples_override_startup_prior,
};
use crate::mux::MuxLimits;
use crate::protocol::UnderlayProtocol;
use std::time::Instant;

#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestPathRateEvidence {
    exact_attributed_bytes: u64,
    pending_bytes: u64,
    pending_first_sent_at: Instant,
    pending_latest_sent_at: Instant,
    /// Bytes delivered after `previous_window_acked_at` whose send time
    /// preceded `post_boundary_min_sent_at` (draining prior pipelined flight).
    /// Folded into the completed causal window alongside `pending_bytes` without
    /// advancing `previous_window_acked_at`, preserving the exact invariant
    /// `ack_elapsed = acked_at - previous_window_acked_at >= RTT`.
    pre_boundary_bytes: u64,
    pre_boundary_last_acked_at: Option<Instant>,
    interval_first_sent_at: Option<Instant>,
    interval_latest_sent_at: Option<Instant>,
    previous_window_acked_at: Option<Instant>,
    /// Causal send-time floor for the next post-boundary window. Kept locked to
    /// `previous_window_acked_at` until post-boundary bytes reach the coverage
    /// floor so continuous pipelined flights neither self-poison nor break the
    /// causal elapsed-time bound.
    post_boundary_min_sent_at: Option<Instant>,
    successor_boundary_epoch: Option<(Instant, Instant)>,
}

pub(crate) enum RequestPathRateEvidenceUpdate {
    Pending,
    Proven {
        sample: Option<PathRateSample>,
        first_window: bool,
    },
}

/// Per-output Product goodput proven by one exact request Data-ACK epoch.
///
/// Expiry is frozen when the ACK is observed. The retained scalar remains
/// diagnostic history; numeric authority always goes through `fresh_rate_at`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct RequestProductRateEpoch {
    pub(crate) rate_bps: f64,
    pub(crate) delivery_samples: u32,
    pub(crate) observed_at: Instant,
    pub(crate) expires_at: Instant,
}

impl RequestProductRateEpoch {
    pub(crate) fn new(
        rate_bps: f64,
        delivery_samples: u32,
        observed_at: Instant,
        freshness_horizon: std::time::Duration,
    ) -> Option<Self> {
        (rate_bps.is_finite() && rate_bps > 0.0)
            .then(|| observed_at.checked_add(freshness_horizon))
            .flatten()
            .map(|expires_at| Self {
                rate_bps,
                delivery_samples,
                observed_at,
                expires_at,
            })
    }

    pub(crate) fn fresh_rate_at(self, now: Instant) -> Option<f64> {
        (self.observed_at <= now && now < self.expires_at).then_some(self.rate_bps)
    }

    /// Returns achieved Product completion service only after the exact
    /// request-output epoch has crossed its established sample boundary.
    /// `fresh_rate_at` intentionally remains available to the producer for
    /// raw EWMA history and diagnostics; scheduler authority uses this view.
    pub(crate) fn qualified_completion_rate_at(self, now: Instant) -> Option<f64> {
        product_delivery_samples_override_startup_prior(self.delivery_samples)
            .then(|| self.fresh_rate_at(now))
            .flatten()
    }

    #[cfg(test)]
    pub(crate) fn for_test(rate_bps: f64, delivery_samples: u32) -> Self {
        let observed_at = Instant::now() - std::time::Duration::from_secs(1);
        Self::new(
            rate_bps,
            delivery_samples,
            observed_at,
            std::time::Duration::from_secs(60 * 60),
        )
        .expect("valid test Product rate epoch")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestOwnerAckProgress<I> {
    pub(crate) instance: I,
    pub(crate) bytes: usize,
}

impl RequestPathRateEvidence {
    pub(crate) fn new(first_sent_at: Instant) -> Self {
        Self {
            exact_attributed_bytes: 0,
            pending_bytes: 0,
            pending_first_sent_at: first_sent_at,
            pending_latest_sent_at: first_sent_at,
            pre_boundary_bytes: 0,
            pre_boundary_last_acked_at: None,
            interval_first_sent_at: None,
            interval_latest_sent_at: None,
            previous_window_acked_at: None,
            post_boundary_min_sent_at: None,
            successor_boundary_epoch: None,
        }
    }

    pub(crate) fn exact_attributed_bytes(&self) -> u64 {
        self.exact_attributed_bytes
    }

    pub(crate) fn observe(
        &mut self,
        bytes: u64,
        first_sent_at: Instant,
        latest_sent_at: Instant,
        acked_at: Instant,
        coverage_floor_bytes: u64,
        require_post_boundary_send: bool,
    ) -> RequestPathRateEvidenceUpdate {
        self.exact_attributed_bytes = self.exact_attributed_bytes.saturating_add(bytes);
        let coverage_floor_bytes = coverage_floor_bytes.max(PATH_OPEN_SCORE_BYTES as u64);
        if require_post_boundary_send
            && let Some(min_sent_at) = self.post_boundary_min_sent_at
            && first_sent_at < min_sent_at
        {
            // Bytes sent before the causal send-time floor belong to the prior
            // pipelined flight draining across `[previous_window_acked_at, acked_at]`.
            // Count their delivered bytes and send span in the open interval
            // without shifting `previous_window_acked_at` or `post_boundary_min_sent_at`
            // so the causal invariant `pending_first_sent_at >= previous_window_acked_at`
            // (and therefore `ack_elapsed >= RTT`) can never be violated by
            // loss repair or ACK coalescing.
            self.pre_boundary_bytes = self.pre_boundary_bytes.saturating_add(bytes);
            self.pre_boundary_last_acked_at = Some(
                self.pre_boundary_last_acked_at
                    .map_or(acked_at, |latest| latest.max(acked_at)),
            );
            self.interval_first_sent_at = Some(
                self.interval_first_sent_at
                    .map_or(first_sent_at, |earliest| earliest.min(first_sent_at)),
            );
            self.interval_latest_sent_at = Some(
                self.interval_latest_sent_at
                    .map_or(latest_sent_at, |latest| latest.max(latest_sent_at)),
            );
            return if bytes >= coverage_floor_bytes {
                RequestPathRateEvidenceUpdate::Proven {
                    sample: None,
                    first_window: false,
                }
            } else {
                RequestPathRateEvidenceUpdate::Pending
            };
        }
        if self.pending_bytes == 0 {
            if self.pre_boundary_bytes > 0
                && self
                    .pre_boundary_last_acked_at
                    .is_some_and(|last_pre_ack| first_sent_at >= last_pre_ack)
            {
                // All trailing pre-boundary flight drained before this new
                // post-boundary burst was sent (idle gap between bursts).
                // Drop stale pre-idle bytes/timestamps so idle silence is
                // never charged into the post-idle rate sample.
                self.pre_boundary_bytes = 0;
                self.pre_boundary_last_acked_at = None;
                self.interval_first_sent_at = None;
                self.interval_latest_sent_at = None;
            }
            self.pending_first_sent_at = first_sent_at;
            self.pending_latest_sent_at = latest_sent_at;
        } else {
            self.pending_first_sent_at = self.pending_first_sent_at.min(first_sent_at);
            self.pending_latest_sent_at = self.pending_latest_sent_at.max(latest_sent_at);
        }
        self.pending_bytes = self.pending_bytes.saturating_add(bytes);
        if self.pending_bytes < coverage_floor_bytes {
            return RequestPathRateEvidenceUpdate::Pending;
        }

        let pre_bytes = self.pre_boundary_bytes;
        let sample_bytes = pre_bytes.saturating_add(self.pending_bytes);
        let first_window = self.previous_window_acked_at.is_none();
        let causal_send_floor = self
            .post_boundary_min_sent_at
            .or(self.previous_window_acked_at);
        let ack_clocked = first_window
            || !require_post_boundary_send
            || causal_send_floor.is_some_and(|floor| self.pending_first_sent_at >= floor);
        // When prior pipelined bytes drained during `[previous_window_acked_at,
        // acked_at]`, the delivery interval begins at `previous_window_acked_at`
        // (guaranteed <= `pending_first_sent_at`, hence `ack_elapsed >= RTT`).
        // When no pre-boundary bytes arrived, all sampled bytes were sent at or
        // after `pending_first_sent_at`, so advancing past an idle gap to
        // `pending_first_sent_at` keeps `ack_elapsed >= RTT` without charging
        // idle silence to the post-idle flight.
        let sample_started_at = match self.previous_window_acked_at {
            None => self.pending_first_sent_at,
            Some(previous) if pre_bytes > 0 => previous,
            Some(previous) => previous.max(self.pending_first_sent_at),
        };
        let all_first_sent_at = self
            .interval_first_sent_at
            .map_or(self.pending_first_sent_at, |earliest| {
                earliest.min(self.pending_first_sent_at)
            });
        let all_latest_sent_at = self
            .interval_latest_sent_at
            .map_or(self.pending_latest_sent_at, |latest| {
                latest.max(self.pending_latest_sent_at)
            });
        self.pending_bytes = 0;
        self.pre_boundary_bytes = 0;
        self.pre_boundary_last_acked_at = None;
        self.interval_first_sent_at = None;
        self.interval_latest_sent_at = None;
        self.previous_window_acked_at = Some(acked_at);
        self.post_boundary_min_sent_at = Some(acked_at);
        let ack_elapsed = acked_at.saturating_duration_since(sample_started_at);
        let send_elapsed = all_latest_sent_at.saturating_duration_since(all_first_sent_at);
        // Product ACKs can arrive in compressed batches. Use the slower of the
        // send and ACK clocks so ACK timing alone cannot claim a rate above the
        // observed sender rate.
        let sample = ack_clocked
            .then(|| PathRateSample::new(sample_bytes, ack_elapsed.max(send_elapsed)))
            .flatten();
        RequestPathRateEvidenceUpdate::Proven {
            sample,
            first_window,
        }
    }

    #[cfg(test)]
    pub(crate) fn has_exact_path_provenance(&self) -> bool {
        self.exact_attributed_bytes >= PATH_OPEN_SCORE_BYTES as u64
    }

    pub(crate) fn seed_ack_boundary(&mut self, acked_at: Instant) {
        self.pending_bytes = 0;
        self.pre_boundary_bytes = 0;
        self.pre_boundary_last_acked_at = None;
        self.interval_first_sent_at = None;
        self.interval_latest_sent_at = None;
        self.previous_window_acked_at = Some(acked_at);
        self.post_boundary_min_sent_at = Some(acked_at);
    }

    /// Starts acquisition after one expired published Product epoch exactly
    /// once. Repeated sub-floor ACKs retain their pending bytes until the
    /// unchanged coverage floor is reached; a later distinct expired epoch
    /// receives its own boundary reset.
    pub(crate) fn seed_successor_epoch_boundary(&mut self, epoch: RequestProductRateEpoch) {
        let identity = (epoch.observed_at, epoch.expires_at);
        if self.successor_boundary_epoch == Some(identity) {
            return;
        }
        self.seed_ack_boundary(epoch.expires_at);
        self.successor_boundary_epoch = Some(identity);
    }
}

pub(crate) fn request_path_rate_coverage_floor_bytes(
    underlay: UnderlayProtocol,
    measurement_target: Option<u64>,
    mux_limits: MuxLimits,
) -> u64 {
    match underlay {
        UnderlayProtocol::Tcp => measurement_target
            .unwrap_or_else(|| reliable_data_ack_rate_coverage_floor_bytes(mux_limits)),
        UnderlayProtocol::Udp => PATH_OPEN_SCORE_BYTES as u64,
    }
}

#[cfg(test)]
#[path = "tests_request_evidence.rs"]
mod tests;
