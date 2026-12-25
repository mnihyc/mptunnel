//! Receiver-confirmed work on one ordered TCP carrier. Product ACKs never
//! release this count: an accepted copy still consumes downstream service.

use crate::model::capacity::{
    MAX_RELIABLE_SERVICE_QUANTUM_BYTES, RELIABLE_STREAM_STARTUP_PRODUCT_WINDOW_BYTES,
};
use crate::mux::MuxLimits;
use crate::protocol::{Frame, PathId};
use crate::runtime::path::custody::CarrierCustody;
use crate::runtime::path::proof::allocated_path_proof_data_frame;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::runtime) struct TcpPeerServiceSnapshot {
    pub(in crate::runtime) rate_bps: f64,
    pub(in crate::runtime) outstanding_bytes: u64,
    /// True while `rate_bps` has only been observed from demand-limited
    /// exchanges (e.g. a small handshake or request header) rather than
    /// backlogged bulk service.
    pub(in crate::runtime) app_limited: bool,
    /// A backlogged round plateau or persistent round-minimum delay
    /// inflation has provided evidence of sustained service. Consumers
    /// must also check receipt freshness.
    pub(in crate::runtime) sustained: bool,
    /// Local time of the rate observation, used for the freshness limit.
    pub(in crate::runtime) rate_observed_at: Instant,
}

impl TcpPeerServiceSnapshot {
    pub(in crate::runtime) fn is_rate_fresh_at(self, now: Instant) -> bool {
        now.saturating_duration_since(self.rate_observed_at)
            < TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON
    }

    pub(in crate::runtime) fn rate_expires_at(self) -> Option<Instant> {
        self.rate_observed_at
            .checked_add(TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON)
    }
}

#[cfg(test)]
#[path = "tests_peer_service.rs"]
mod tests;

/// A consumed proof settles its physical prefix even when there is no
/// usable RTT. An unmatched proof belongs to a different correlation owner.
#[derive(Default)]
pub(super) struct TcpPrefixReceipt {
    pub(super) unloaded_rtt: Option<Duration>,
}

impl TcpPrefixReceipt {
    // The marker has already settled its own physical prefix. Only an
    // unloaded transaction can also supply peer timing. No challenge or
    // Product qualification is awarded here.
    pub(super) fn publish_timing(
        self,
        clock: &super::super::peer_round_trip::PeerRoundTrip,
        observed_at: Instant,
    ) {
        if let Some(rtt) = self.unloaded_rtt {
            clock.record(
                rtt,
                observed_at,
                super::super::peer_round_trip::PeerRoundTripSource::PathProof,
            );
        }
    }
}

struct Marker {
    id: u64,
    path: PathId,
    payload_bytes: u32,
    start: u64,
    end: u64,
    sent_at: Instant,
    delivered: u64,
    delivered_at: Instant,
    first_sent_at: Instant,
    app_limited: bool,
    unloaded: bool,
}

// Peer-prefix supply model: preserve recent flight peaks and observed receipt
// batching. Compare BBR's ten-round bandwidth/extra-ACKed filters; native TCP
// remains the congestion controller. These are scalar observations, not custody.
const SERVICE_HISTORY_ROUNDS: usize = 10;

// The BBR min-RTT memory horizon, not its native ProbeRTT algorithm. A higher
// sample needs an owned drain; elapsed time alone cannot promote queued RTT.
const MIN_RTT_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Wall-clock freshness horizon for `TcpPeerService` capacity and `sustained`
/// state, aligned with BBR's 10 s path-characteristic refresh window so an
/// ECF-suppressed or idle carrier automatically expires stale low-rate samples
/// and re-probes after link recovery.
pub(in crate::runtime) const TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON: Duration =
    MIN_RTT_REFRESH_INTERVAL;

// Combine a BBR-style plateau with a local delay test. A completed
// backlogged round whose minimum stays above the path baseline by at least
// a quarter and 10 ms is evidence of a standing queue. RFC 9406 motivates
// using a round minimum. This estimator has its own cutoff and changes no
// native congestion controller.
const FULL_BW_GROWTH_FACTOR: f64 = 1.25;
const FULL_BW_PLATEAU_ROUNDS: u64 = 3;
const MIN_PEER_DELAY_INFLATION: Duration = Duration::from_millis(10);

// Supply above one measured pipe (rate x min RTT). A burst after idleness
// keeps BBR's cwnd gain of 2: the burst finishes on the carriers it started
// on instead of spilling to slower ones while native windows restart.
// Sustained backlog uses 5/4: this supply is released unpaced into relays and
// the bottleneck, so every byte beyond the pipe stands in front of
// interactive frames on the same carrier. The quarter absorbs rate-estimate
// and RTT jitter; receipt bursts keep their separate extra-ACKed term, and a
// persistent RTT rise is adopted by the min-RTT refresh above.
const PEER_BURST_PIPE_GAIN: f64 = 2.0;
const PEER_SUSTAINED_PIPE_GAIN: f64 = 1.25;

// Completed flight rounds of uninterrupted backlog before a busy period is
// sustained: BBR leaves startup after three rounds without growth; one more
// round measures service at the reached rate.
const SUSTAINED_BUSY_ROUNDS: u64 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RttRefresh {
    Draining { end: u64 },
    Sampling { after: u64 },
}

#[derive(Default)]
struct ServiceRound {
    extra_acked: u64,
}

pub(in crate::runtime) struct TcpPeerService {
    limits: MuxLimits,
    sent: u64,
    delivered: u64,
    marked: u64,
    first_sent_at: Option<Instant>,
    delivered_at: Option<Instant>,
    min_rtt: Option<Duration>,
    min_rtt_at: Option<Instant>,
    native_repair_at: Option<Instant>,
    rtt_refresh_attempted_at: Option<Instant>,
    rtt_refresh: Option<RttRefresh>,
    unloaded_start: Option<u64>,
    round_end: u64,
    rate_bps: f64,
    rate_observed_at: Option<Instant>,
    has_non_app_limited_rate: bool,
    /// BBR-style startup full-bandwidth plateau tracker: records the peak
    /// non-app-limited delivery rate and consecutive completed packet-timed
    /// rounds without >= 25% growth. Persists across short idle gaps (< 10 s)
    /// and clears on wall-clock expiry (`TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON`)
    /// or when a post-recovery sample breaks out above `1.25 * full_bw_bps`.
    full_bw_bps: f64,
    full_bw_plateau_rounds: u64,
    full_bw_next_round_delivered: u64,
    full_bw_round_max_bps: f64,
    full_bw_round_min_rtt: Option<Duration>,
    full_bw_round_has_non_app_limited: bool,
    full_bw_grew_this_round: bool,
    pace_bps: f64,
    confirmed_marker_at: Option<Instant>,
    rounds: VecDeque<ServiceRound>,
    round_count: u64,
    /// `round_count` when the current busy period began after idleness.
    busy_round_start: u64,
    /// The supply anchor may move independently of the custody anchor.
    /// See `pipe_gain` and the rate-history transitions in `acknowledge`.
    supply_busy_round_start: u64,
    rate_rounds: VecDeque<(u64, f64)>,
    source_backlogged: bool,
    aggregation_start: Option<Instant>,
    aggregation_bytes: u64,
    window: u64,
    startup_floor: u64,
    ceiling: u64,
    quantum: u64,
    markers: VecDeque<Marker>,
}

impl TcpPeerService {
    pub(in crate::runtime) fn new(limits: MuxLimits) -> Self {
        // This owner covers all streams on the carrier. A single stream's
        // receive/repair window must not cap their aggregate supply.
        let ceiling = (limits.max_path_flight_bytes as u64).max(1);
        let floor = RELIABLE_STREAM_STARTUP_PRODUCT_WINDOW_BYTES.min(ceiling);
        let quantum = (MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(limits.max_payload_bytes) as u64)
            .min(ceiling)
            .max(1);
        Self {
            limits,
            sent: 0,
            delivered: 0,
            marked: 0,
            first_sent_at: None,
            delivered_at: None,
            min_rtt: None,
            min_rtt_at: None,
            native_repair_at: None,
            rtt_refresh_attempted_at: None,
            rtt_refresh: None,
            unloaded_start: None,
            round_end: 0,
            rate_bps: 0.0,
            rate_observed_at: None,
            has_non_app_limited_rate: false,
            full_bw_bps: 0.0,
            full_bw_plateau_rounds: 0,
            full_bw_next_round_delivered: 0,
            full_bw_round_max_bps: 0.0,
            full_bw_round_min_rtt: None,
            full_bw_round_has_non_app_limited: false,
            full_bw_grew_this_round: false,
            pace_bps: 0.0,
            confirmed_marker_at: None,
            rounds: VecDeque::new(),
            round_count: 0,
            busy_round_start: 0,
            supply_busy_round_start: 0,
            rate_rounds: VecDeque::new(),
            source_backlogged: false,
            aggregation_start: None,
            aggregation_bytes: 0,
            window: floor,
            startup_floor: floor,
            ceiling,
            quantum,
            markers: VecDeque::new(),
        }
    }

    pub(in crate::runtime) fn allows_handoff(&self) -> bool {
        let probe_allows = match self.rtt_refresh {
            None => true,
            Some(RttRefresh::Draining { .. }) => false,
            Some(RttRefresh::Sampling { after }) => {
                // Keep the first transaction unloaded. Once its marker is in
                // the ordered transaction, later payload cannot precede it.
                // Two correlation slots preserve that probe and the latest
                // tail; with one slot, wait rather than evict the clean probe.
                self.sent == after || (self.marked > after && self.limits.max_ack_ranges > 1)
            }
        };
        probe_allows
            && self
                .sent
                .saturating_sub(self.delivered)
                .saturating_add(self.quantum)
                <= self.window
    }

    fn rate_expired_at(&self, now: Instant) -> bool {
        self.rate_observed_at.is_some_and(|at| {
            now.saturating_duration_since(at) >= TCP_PEER_SERVICE_RATE_FRESHNESS_HORIZON
        })
    }

    fn is_bottleneck_delay_inflated(&self, rtt: Duration) -> bool {
        let Some(min_rtt) = self.min_rtt else {
            return false;
        };
        let threshold = (min_rtt / 4).max(MIN_PEER_DELAY_INFLATION);
        rtt >= min_rtt.saturating_add(threshold)
    }

    fn close_full_bw_round(&mut self) {
        if !self.full_bw_round_has_non_app_limited {
            self.full_bw_round_max_bps = 0.0;
            self.full_bw_round_min_rtt = None;
            self.full_bw_grew_this_round = false;
            return;
        }
        let prev_full_bw = self.full_bw_bps;
        let round_bw = self.full_bw_round_max_bps;
        let delay_inflated = prev_full_bw > 0.0
            && self
                .full_bw_round_min_rtt
                .is_some_and(|round_min_rtt| self.is_bottleneck_delay_inflated(round_min_rtt));
        if prev_full_bw == 0.0 || round_bw >= prev_full_bw * FULL_BW_GROWTH_FACTOR {
            self.full_bw_bps = prev_full_bw.max(round_bw);
            self.full_bw_plateau_rounds = if delay_inflated {
                self.full_bw_plateau_rounds.max(FULL_BW_PLATEAU_ROUNDS)
            } else {
                0
            };
        } else if delay_inflated {
            self.full_bw_plateau_rounds = self.full_bw_plateau_rounds.max(FULL_BW_PLATEAU_ROUNDS);
        } else if !self.full_bw_grew_this_round {
            self.full_bw_plateau_rounds = self.full_bw_plateau_rounds.saturating_add(1);
        }
        self.full_bw_round_max_bps = 0.0;
        self.full_bw_round_min_rtt = None;
        self.full_bw_round_has_non_app_limited = false;
        self.full_bw_grew_this_round = false;
    }

    pub(in crate::runtime) fn record_written(&mut self, frame: &Frame, now: Instant) {
        if let Frame::StreamData { payload, .. } = frame {
            if self.sent == self.delivered {
                // An idle restart: native transports and relays restart their
                // windows after idle, so the pace of the previous busy period
                // does not project this one until a fresh receipt arrives.
                if self
                    .delivered_at
                    .zip(self.min_rtt)
                    .is_some_and(|(at, min_rtt)| now.saturating_duration_since(at) >= min_rtt)
                {
                    // The preceding pipe drained. Its compressed receipt
                    // burst cannot justify a second unpaced allowance for
                    // the very first write of this episode. Reprice the
                    // old pipe without that surplus before the next receipt
                    // can update the gain. No outstanding work is revoked.
                    self.rounds.clear();
                    self.window = self.supply_window(0, now);
                    self.pace_bps = 0.0;
                    self.busy_round_start = self.round_count;
                    self.supply_busy_round_start = self.round_count;
                    self.full_bw_round_max_bps = 0.0;
                    self.full_bw_round_min_rtt = None;
                    self.full_bw_round_has_non_app_limited = false;
                    self.full_bw_grew_this_round = false;
                }
                // Every prior mark is covered by the byte counter. The
                // new busy origin below is not itself a timed receipt.
                self.confirmed_marker_at = None;
                self.unloaded_start = Some(self.sent);
                self.first_sent_at = Some(now);
                self.delivered_at = Some(now);
                self.aggregation_start = None;
                self.aggregation_bytes = 0;
            }
            self.first_sent_at.get_or_insert(now);
            self.delivered_at.get_or_insert(now);
            self.sent = self
                .sent
                .checked_add(payload.len() as u64)
                .expect("TCP peer service lifetime byte counter exhausted");
        }
    }

    /// The prepared source owner supplies this with the exact claimed frame.
    /// It affects sample provenance only, never resource or native admission.
    pub(in crate::runtime) fn record_original_source_backlog(&mut self, backlogged: bool) {
        self.source_backlogged |= backlogged;
    }

    #[cfg(test)]
    pub(in crate::runtime) fn take_marker(&mut self, path: PathId, now: Instant) -> Option<Frame> {
        self.marker_for_write(path, now).unwrap()
    }

    pub(in crate::runtime) fn marker_for_write(
        &mut self,
        path: PathId,
        now: Instant,
    ) -> Result<Option<Frame>, crate::runtime::RuntimeError> {
        if self.sent == self.marked {
            return Ok(None);
        }
        let (id, frame) = allocated_path_proof_data_frame(path, self.limits).ok_or(
            crate::runtime::RuntimeError::Protocol("TCP prefix proof identity exhausted"),
        )?;
        // Keep a receipt for the final prefix even when the correlation queue
        // fills. Eviction discards only a sample, never physical byte custody.
        // Early markers retain prompt credit; the newest guarantees tail drain.
        if self.markers.len() >= self.limits.max_ack_ranges.max(1) {
            self.markers.pop_back();
        }
        let Frame::PathProofData { ref payload, .. } = frame else {
            unreachable!()
        };
        self.markers.push_back(Marker {
            id,
            path,
            payload_bytes: payload.len() as u32,
            start: self.marked,
            end: self.sent,
            sent_at: now,
            delivered: self.delivered,
            delivered_at: self.delivered_at.unwrap_or(now),
            first_sent_at: self.first_sent_at.unwrap_or(now),
            // A paced write can be small even on a full pipe. On a
            // non-full pipe require both backlog and one quantum in flight.
            app_limited: self.rtt_refresh.is_some()
                || (self.allows_handoff()
                    && !(self.source_backlogged
                        && self.sent.saturating_sub(self.delivered) >= self.quantum)),
            unloaded: self
                .unloaded_start
                .take()
                .is_some_and(|start| self.sent - start <= self.quantum),
        });
        self.marked = self.sent;
        self.source_backlogged = false;
        Ok(Some(frame))
    }

    pub(super) fn acknowledge(
        &mut self,
        path: PathId,
        id: u64,
        payload_bytes: u32,
        now: Instant,
    ) -> Option<TcpPrefixReceipt> {
        let index = self
            .markers
            .iter()
            .position(|m| m.path == path && m.id == id && m.payload_bytes == payload_bytes)?;
        let marker = self.markers.remove(index).expect("indexed marker");
        // A later ordered marker confirms every earlier write, independently
        // of which copy satisfied a logical Data ACK.
        self.markers.retain(|m| m.end > marker.end);
        if marker.end <= self.delivered {
            return Some(TcpPrefixReceipt::default());
        }
        if now <= marker.sent_at {
            // Timing validity cannot revoke an authenticated prefix receipt.
            // Keep the last valid estimator anchors; this arrival supplies no
            // new rate, RTT or aggregation evidence. A valid later receipt or
            // an empty restart re-establishes the normal sampling anchors.
            self.delivered = marker.end;
            self.confirmed_marker_at = self.confirmed_marker_at.max(Some(marker.sent_at));
            self.aggregation_start = None;
            self.aggregation_bytes = 0;
            if self.rtt_refresh.take().is_some() {
                self.rtt_refresh_attempted_at = Some(
                    self.rtt_refresh_attempted_at
                        .map_or(marker.sent_at, |at| at.max(marker.sent_at)),
                );
            }
            return Some(TcpPrefixReceipt::default());
        }
        let rtt = now.duration_since(marker.sent_at);
        #[cfg(feature = "lab-diagnostics")]
        let previous_rtt = (self.min_rtt, self.rtt_refresh);
        self.update_min_rtt(&marker, rtt, now);
        #[cfg(feature = "lab-diagnostics")]
        if previous_rtt != (self.min_rtt, self.rtt_refresh) {
            crate::lab_diagnostics::lab_diagnostic(
                "tcp_peer_rtt_refresh",
                format_args!(
                    "path_id={} marker={} sent={} delivered={} prior_delivered={} rtt_us={} old_min_rtt_us={} min_rtt_us={} unloaded={} app_limited={} previous={:?} next={:?}",
                    path.0,
                    id,
                    self.sent,
                    marker.end,
                    self.delivered,
                    rtt.as_micros(),
                    previous_rtt.0.map_or(0, |rtt| rtt.as_micros()),
                    self.min_rtt.unwrap().as_micros(),
                    marker.unloaded,
                    marker.app_limited,
                    previous_rtt.1,
                    self.rtt_refresh,
                ),
            );
        }
        let rate_expired = self.rate_expired_at(marker.sent_at);
        let elapsed = now.saturating_duration_since(marker.delivered_at).max(
            marker
                .sent_at
                .saturating_duration_since(marker.first_sent_at),
        );
        let sample = (marker.end - marker.delivered) as f64 * 8.0
            / elapsed.max(Duration::from_micros(1)).as_secs_f64();
        if self.rounds.is_empty() || marker.end >= self.round_end {
            self.round_count = self.round_count.saturating_add(1);
            self.rounds.push_back(ServiceRound::default());
            if self.rounds.len() > SERVICE_HISTORY_ROUNDS {
                self.rounds.pop_front();
            }
            self.round_end = self.sent;
        }
        // A low demand-limited observation is not a capacity decrease. Do not
        // expire the last capacity merely because many small exchanges finish.
        // A later backlogged observation (or higher post-expiry observation)
        // clears stale wall-clock-expired history so a recovered carrier never
        // remains stuck at a stale low rate or stale `sustained` plateau.
        if rate_expired && (!marker.app_limited || sample >= self.rate_bps) {
            self.rate_rounds.clear();
            self.rate_bps = 0.0;
            self.has_non_app_limited_rate = false;
            self.supply_busy_round_start = self.round_count.saturating_sub(1);
            self.full_bw_bps = 0.0;
            self.full_bw_plateau_rounds = 0;
            self.full_bw_next_round_delivered = marker.end;
            self.full_bw_round_max_bps = 0.0;
            self.full_bw_round_min_rtt = None;
            self.full_bw_round_has_non_app_limited = false;
            self.full_bw_grew_this_round = false;
        }
        // Packet-timed BBR full-bandwidth round tracking (draft-ietf-ccwg-bbr
        // §4.3.1.2): a new delivery round starts only once `marker.delivered`
        // reaches `full_bw_next_round_delivered` (preventing multiple 64 KiB
        // frames in the same RTT from double-counting rounds or ratcheting
        // `full_bw_bps` mid-flight).
        if marker.delivered >= self.full_bw_next_round_delivered {
            self.close_full_bw_round();
            self.full_bw_next_round_delivered = marker.end;
        }
        if !marker.app_limited {
            if !self.has_non_app_limited_rate {
                self.supply_busy_round_start = self.round_count.saturating_sub(1);
                self.has_non_app_limited_rate = true;
            }
            self.full_bw_round_has_non_app_limited = true;
            self.full_bw_round_max_bps = self.full_bw_round_max_bps.max(sample);
            self.full_bw_round_min_rtt = Some(
                self.full_bw_round_min_rtt
                    .map_or(rtt, |min_rtt| min_rtt.min(rtt)),
            );
        } else if self.full_bw_bps > 0.0
            && sample >= self.full_bw_bps * FULL_BW_GROWTH_FACTOR
            && !self.is_bottleneck_delay_inflated(rtt)
        {
            // An app-limited rate is a conservative lower bound on true
            // capacity: if a recovered carrier already exceeds 1.25x its old
            // plateau before wall-clock expiry, clear the stale plateau
            // immediately so refreshing `rate_observed_at` cannot prolong
            // ECF suppression at `sustained = true`.
            self.supply_busy_round_start = self.round_count.saturating_sub(1);
            self.full_bw_bps = sample;
            self.full_bw_plateau_rounds = 0;
            self.full_bw_grew_this_round = true;
        }
        if self.sent == marker.end && self.full_bw_round_has_non_app_limited {
            // All bytes written for the current round have drained; evaluate
            // the completed round once immediately without waiting for a later
            // burst to start the next round.
            self.close_full_bw_round();
            self.full_bw_next_round_delivered = marker.end;
        }
        if !marker.app_limited || sample >= self.rate_bps {
            while self.rate_rounds.front().is_some_and(|(round, _)| {
                self.round_count.saturating_sub(*round) >= SERVICE_HISTORY_ROUNDS as u64
            }) {
                self.rate_rounds.pop_front();
            }
            if let Some((round, rate)) = self.rate_rounds.back_mut()
                && *round == self.round_count
            {
                *rate = rate.max(sample);
            } else {
                self.rate_rounds.push_back((self.round_count, sample));
            }
            self.rate_bps = self
                .rate_rounds
                .iter()
                .map(|(_, rate)| *rate)
                .fold(0.0, f64::max);
            self.rate_observed_at = Some(now);
        }
        let rate = self.rate_bps;
        // Custody pace is how fast this FIFO drains now, not its capacity: a
        // demand-limited sample still bounds the service of bytes queued
        // behind it, and a loss episode shows up here at once. (Ignoring such
        // samples kept a stale pace through loss spikes on lightly used
        // carriers and let custody hold short transfers for seconds.)
        self.pace_bps = sample.min(rate);
        let contiguous = marker.start == self.delivered;
        if !contiguous {
            // A cumulative receipt still releases the whole physical prefix,
            // but missing correlations lost its arrival timing. Do not treat
            // that bookkeeping jump as a newly observed delivery burst.
            self.aggregation_start = Some(now);
            self.aggregation_bytes = 0;
        }
        let start = *self.aggregation_start.get_or_insert(now);
        let mut expected = (rate * now.saturating_duration_since(start).as_secs_f64() / 8.0) as u64;
        if self.aggregation_bytes <= expected {
            self.aggregation_start = Some(now);
            self.aggregation_bytes = 0;
            expected = 0;
        }
        self.aggregation_bytes = self
            .aggregation_bytes
            .saturating_add(marker.end - marker.start);
        let extra = self
            .aggregation_bytes
            .saturating_sub(expected)
            .min(self.window);
        let round = self.rounds.back_mut().expect("current receipt round");
        round.extra_acked = round.extra_acked.max(extra);
        let extra = self
            .rounds
            .iter()
            .map(|round| round.extra_acked)
            .max()
            .unwrap_or(0);
        self.window = self.supply_window(extra, now);
        #[cfg(feature = "lab-diagnostics")]
        crate::lab_diagnostics::lab_diagnostic(
            "tcp_peer_service",
            format_args!(
                "path_id={} marker={} marker_start={} sent={} delivered={} prior_delivered={} outstanding={} window={} sample_bps={:.0} rate_bps={:.0} rtt_us={} min_rtt_us={} interval_us={} send_interval_us={} ack_interval_us={} markers={} aggregation_bytes={} extra_acked={} rounds={} app_limited={} unloaded={} contiguous={} rtt_refresh={}",
                path.0,
                id,
                marker.start,
                self.sent,
                marker.end,
                marker.delivered,
                self.sent - marker.end,
                self.window,
                sample,
                rate,
                rtt.as_micros(),
                self.min_rtt.unwrap().as_micros(),
                elapsed.as_micros(),
                marker
                    .sent_at
                    .saturating_duration_since(marker.first_sent_at)
                    .as_micros(),
                now.saturating_duration_since(marker.delivered_at)
                    .as_micros(),
                self.markers.len(),
                self.aggregation_bytes,
                extra,
                self.rounds.len(),
                marker.app_limited,
                marker.unloaded,
                contiguous,
                match self.rtt_refresh {
                    None => "none",
                    Some(RttRefresh::Draining { .. }) => "draining",
                    Some(RttRefresh::Sampling { .. }) => "sampling",
                },
            ),
        );
        self.delivered = marker.end;
        self.delivered_at = Some(now);
        self.first_sent_at = Some(marker.sent_at);
        self.confirmed_marker_at = self.confirmed_marker_at.max(Some(marker.sent_at));
        Some(TcpPrefixReceipt {
            unloaded_rtt: marker.unloaded.then_some(rtt),
        })
    }

    fn update_min_rtt(&mut self, marker: &Marker, rtt: Duration, now: Instant) {
        if self.min_rtt.is_none_or(|old| rtt <= old) {
            self.min_rtt = Some(rtt);
            self.min_rtt_at = Some(now);
            self.rtt_refresh = None;
            return;
        }
        let expired = self
            .min_rtt_at
            .is_some_and(|at| now.saturating_duration_since(at) >= MIN_RTT_REFRESH_INTERVAL);
        match self.rtt_refresh {
            Some(RttRefresh::Draining { end }) if marker.end >= end => {
                self.rtt_refresh =
                    (self.sent == marker.end).then_some(RttRefresh::Sampling { after: self.sent });
                // Recovery can keep the pipe occupied. End this attempt at
                // its exact prefix rather than starving Originals indefinitely.
                self.rtt_refresh_attempted_at = Some(now);
            }
            Some(RttRefresh::Sampling { after }) if marker.end > after => {
                if marker.unloaded && expired {
                    self.min_rtt = Some(rtt);
                    self.min_rtt_at = Some(now);
                }
                // Correlation eviction/oversized recovery can lose a clean
                // sample. Its later prefix still ends the attempt, not custody.
                self.rtt_refresh = None;
                self.rtt_refresh_attempted_at = Some(now);
            }
            None if expired && marker.unloaded => {
                self.min_rtt = Some(rtt);
                self.min_rtt_at = Some(now);
            }
            None if expired
                && self.rtt_refresh_attempted_at.is_none_or(|at| {
                    now.saturating_duration_since(at) >= MIN_RTT_REFRESH_INTERVAL
                }) =>
            {
                self.rtt_refresh_attempted_at = Some(now);
                self.rtt_refresh = Some(if self.sent == marker.end {
                    RttRefresh::Sampling { after: self.sent }
                } else {
                    RttRefresh::Draining { end: self.sent }
                });
            }
            _ => {}
        }
    }

    pub(in crate::runtime) fn owns_marker(&self, frame: &Frame) -> bool {
        matches!(frame, Frame::PathProofData { path_id, proof_id, .. }
            if self.markers.iter().any(|m| m.path == *path_id && m.id == *proof_id))
    }

    pub(in crate::runtime) fn snapshot(&self) -> Option<TcpPeerServiceSnapshot> {
        let rate_observed_at = self.rate_observed_at?;
        let sustained = self.full_bw_plateau_rounds >= FULL_BW_PLATEAU_ROUNDS;
        (self.rate_bps > 0.0).then_some(TcpPeerServiceSnapshot {
            rate_bps: self.rate_bps,
            outstanding_bytes: self.sent - self.delivered,
            app_limited: !self.has_non_app_limited_rate,
            sustained,
            rate_observed_at,
        })
    }

    pub(in crate::runtime) fn custody(&self) -> CarrierCustody {
        CarrierCustody {
            sent_bytes: self.sent,
            delivered_bytes: self.delivered,
            progress_at: self.delivered_at,
            confirmed_marker_at: self.confirmed_marker_at,
            pace_bps: self.pace_bps,
            min_rtt: self.min_rtt,
            native_repair_at: self.native_repair_at,
            native_prefix: None,
            sustained: self.sustained(),
        }
    }

    /// Backlog has persisted for the sustained horizon since the last idle
    /// restart; standing queue and duplicate repair now cost real service.
    fn sustained(&self) -> bool {
        self.round_count.saturating_sub(self.busy_round_start) >= SUSTAINED_BUSY_ROUNDS
    }

    // Reconstruct from the actual pipe. Simply subtracting a remembered
    // excess from a clamped allowance could cut into the underlying BDP.
    fn supply_window(&self, extra: u64, now: Instant) -> u64 {
        let rtt = self.min_rtt.expect("timed TCP service");
        let pipe = self.rate_bps * rtt.as_secs_f64() / 8.0;
        // The startup allowance is useful only before observing a
        // backlogged pipe. A partial write awaiting its marker and the
        // next indivisible reservation can each consume one quantum.
        let floor = if self.has_non_app_limited_rate
            && self.rate_observed_at.is_some_and(|at| at <= now)
            && !self.rate_expired_at(now)
        {
            self.startup_floor
                .min((pipe.ceil() as u64).saturating_add(self.quantum.saturating_mul(2)))
        } else {
            self.startup_floor
        };
        let target = (pipe * self.pipe_gain()).ceil() as u64;
        target.saturating_add(extra).clamp(floor, self.ceiling)
    }

    /// The supply clock counts completed flights from its own anchor.
    /// Idle restart moves both supply and custody anchors. New rate
    /// history, first backlogged service and a clean demand-limited
    /// breakout can re-anchor supply alone (RFC Section 15.1.2).
    fn pipe_gain(&self) -> f64 {
        if self
            .round_count
            .saturating_sub(self.supply_busy_round_start)
            >= SUSTAINED_BUSY_ROUNDS
        {
            PEER_SUSTAINED_PIPE_GAIN
        } else {
            PEER_BURST_PIPE_GAIN
        }
    }

    /// The carrier's native sampler saw its socket retransmit.
    pub(in crate::runtime) fn record_native_repair(&mut self, at: Instant) {
        self.native_repair_at = self.native_repair_at.max(Some(at));
    }
}
