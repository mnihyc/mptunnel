//! Receiver-confirmed work on one ordered TCP carrier. Product ACKs never
//! release this count: an accepted copy still consumes downstream service.

use crate::model::capacity::{
    MAX_RELIABLE_SERVICE_QUANTUM_BYTES, RELIABLE_STREAM_STARTUP_PRODUCT_WINDOW_BYTES,
};
use crate::model::timing::OrderedCarrierCustody;
use crate::mux::MuxLimits;
use crate::protocol::{Frame, PathId};
use crate::runtime::path::proof::allocated_path_proof_data_frame;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::runtime) struct TcpPeerServiceSnapshot {
    pub(in crate::runtime) rate_bps: f64,
    pub(in crate::runtime) outstanding_bytes: u64,
}

/// The ordered carrier's custody of written bytes. Recovery projects an
/// in-transit Original from these facts instead of reading cross-carrier
/// reordering as loss. Published before the first rate sample as well.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(in crate::runtime) struct TcpPeerCustody {
    /// Lifetime StreamData payload bytes written in carrier FIFO order.
    pub(in crate::runtime) sent_bytes: u64,
    /// Ordered prefix of `sent_bytes` whose reading the peer confirmed.
    pub(in crate::runtime) delivered_bytes: u64,
    /// Latest confirmed progress, or the start of the current busy period.
    pub(in crate::runtime) progress_at: Option<Instant>,
    /// Instant the newest confirmed marker was taken. A marker follows its
    /// transaction's frames, and the writer claims and writes a frame before
    /// taking any later marker, so every claim made earlier has been read.
    pub(in crate::runtime) confirmed_marker_at: Option<Instant>,
    /// Latest delivery-rate sample, bounded by `rate_bps`; zero before the
    /// first timed receipt.
    pub(in crate::runtime) pace_bps: f64,
    pub(in crate::runtime) min_rtt: Option<Duration>,
    /// Latest native observation that saw this socket retransmit. Bytes
    /// queued behind a loss repair are not served at the receipt pace.
    pub(in crate::runtime) native_repair_at: Option<Instant>,
    /// Backlog has lasted the sustained horizon since the last idle restart.
    pub(in crate::runtime) sustained: bool,
}

impl TcpPeerCustody {
    pub(in crate::runtime) fn outstanding_bytes(self) -> u64 {
        self.sent_bytes.saturating_sub(self.delivered_bytes)
    }

    /// Projects an Original claimed at `claimed_at` whose bytes end at FIFO
    /// position `fifo_end`. `interval` is the carrier's recovery interval
    /// (RFC 6298 RTO over its peer-prefix timing): silence that long while
    /// bytes are outstanding means the carrier no longer vouches for them,
    /// as a TCP sender restarts its RTO timer on every advancing ACK. `None`
    /// keeps legacy timing before the first timed receipt.
    pub(in crate::runtime) fn project(
        self,
        claimed_at: Instant,
        fifo_end: u64,
        interval: Duration,
        now: Instant,
    ) -> Option<OrderedCarrierCustody> {
        if self.confirmed_marker_at.is_some_and(|at| at > claimed_at) {
            return Some(OrderedCarrierCustody::Delivered);
        }
        if self.outstanding_bytes() == 0 {
            return None;
        }
        let progress_at = self.progress_at?;
        let lapses_at = progress_at.checked_add(interval)?;
        if now >= lapses_at {
            return Some(OrderedCarrierCustody::Stalled);
        }
        // A progressing carrier that is repairing native loss cannot project
        // its FIFO from receipts: the hole's own retransmission is invisible
        // to them. Abstain within one recovery interval of the last repair;
        // a stall above still counts. A burst after idleness keeps main's
        // speculative race: its windows are still restarting and the copy
        // competes only with the burst's own completion.
        if !self.sustained
            || self
                .native_repair_at
                .is_some_and(|at| now.saturating_duration_since(at) < interval)
        {
            return None;
        }
        let min_rtt = self.min_rtt?;
        if self.pace_bps <= 0.0 {
            return None;
        }
        // Ordered service reaches this Original after every byte ahead of it.
        // No byte is confirmed sooner than one base round trip after its claim.
        let ahead = fifo_end.saturating_sub(self.delivered_bytes);
        let drain = Duration::try_from_secs_f64(ahead as f64 * 8.0 / self.pace_bps).ok()?;
        let floor = claimed_at
            .checked_add(min_rtt)
            .map_or(Duration::ZERO, |at| at.saturating_duration_since(now));
        Some(OrderedCarrierCustody::Progressing {
            base: drain.max(floor),
            progress_at,
            // A backlogged FIFO confirms markers continuously; one base round
            // trip of silence is already a carrier-level recovery event.
            grace: min_rtt,
            lapses_at,
        })
    }
}

#[cfg(test)]
#[path = "tests_peer_service.rs"]
mod tests;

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
    pace_bps: f64,
    confirmed_marker_at: Option<Instant>,
    rounds: VecDeque<ServiceRound>,
    round_count: u64,
    /// `round_count` when the current busy period began after idleness.
    busy_round_start: u64,
    rate_rounds: VecDeque<(u64, f64)>,
    source_backlogged: bool,
    aggregation_start: Option<Instant>,
    aggregation_bytes: u64,
    window: u64,
    floor: u64,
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
            pace_bps: 0.0,
            confirmed_marker_at: None,
            rounds: VecDeque::new(),
            round_count: 0,
            busy_round_start: 0,
            rate_rounds: VecDeque::new(),
            source_backlogged: false,
            aggregation_start: None,
            aggregation_bytes: 0,
            window: floor,
            floor,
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
                    self.pace_bps = 0.0;
                    self.busy_round_start = self.round_count;
                }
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

    pub(in crate::runtime) fn take_marker(&mut self, path: PathId, now: Instant) -> Option<Frame> {
        if self.sent == self.marked {
            return None;
        }
        // Keep a receipt for the final prefix even when the correlation queue
        // fills. Eviction discards only a sample, never physical byte custody.
        // Early markers retain prompt credit; the newest guarantees tail drain.
        if self.markers.len() >= self.limits.max_ack_ranges.max(1) {
            self.markers.pop_back();
        }
        let (id, frame) = allocated_path_proof_data_frame(path, self.limits);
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
            app_limited: self.rtt_refresh.is_some()
                || (!self.source_backlogged && self.allows_handoff()),
            unloaded: self
                .unloaded_start
                .take()
                .is_some_and(|start| self.sent - start <= self.quantum),
        });
        self.marked = self.sent;
        self.source_backlogged = false;
        Some(frame)
    }

    pub(in crate::runtime) fn acknowledge(
        &mut self,
        path: PathId,
        id: u64,
        payload_bytes: u32,
        now: Instant,
    ) -> bool {
        let Some(index) = self
            .markers
            .iter()
            .position(|m| m.path == path && m.id == id && m.payload_bytes == payload_bytes)
        else {
            return false;
        };
        let marker = self.markers.remove(index).expect("indexed marker");
        // A later ordered marker confirms every earlier write, independently
        // of which copy satisfied a logical Data ACK.
        self.markers.retain(|m| m.end > marker.end);
        if marker.end <= self.delivered {
            return true;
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
            return true;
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
        // A later backlogged observation applies the finite flight horizon.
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
        let gain = if self.sustained() {
            PEER_SUSTAINED_PIPE_GAIN
        } else {
            PEER_BURST_PIPE_GAIN
        };
        let pipe = (rate * self.min_rtt.unwrap().as_secs_f64() / 8.0 * gain).ceil() as u64;
        self.window = pipe.saturating_add(extra).clamp(self.floor, self.ceiling);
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
        true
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
        (self.rate_bps > 0.0).then_some(TcpPeerServiceSnapshot {
            rate_bps: self.rate_bps,
            outstanding_bytes: self.sent - self.delivered,
        })
    }

    pub(in crate::runtime) fn custody(&self) -> TcpPeerCustody {
        TcpPeerCustody {
            sent_bytes: self.sent,
            delivered_bytes: self.delivered,
            progress_at: self.delivered_at,
            confirmed_marker_at: self.confirmed_marker_at,
            pace_bps: self.pace_bps,
            min_rtt: self.min_rtt,
            native_repair_at: self.native_repair_at,
            sustained: self.sustained(),
        }
    }

    /// Backlog has persisted for the sustained horizon since the last idle
    /// restart; standing queue and duplicate repair now cost real service.
    fn sustained(&self) -> bool {
        self.round_count.saturating_sub(self.busy_round_start) >= SUSTAINED_BUSY_ROUNDS
    }

    /// The carrier's native sampler saw its socket retransmit.
    pub(in crate::runtime) fn record_native_repair(&mut self, at: Instant) {
        self.native_repair_at = self.native_repair_at.max(Some(at));
    }
}
