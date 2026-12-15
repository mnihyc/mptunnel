//! Optional native TCP sender telemetry.
//!
//! Polling stays beside the socket lifecycle. Capability-graded observations
//! preserve unknown host fields; receipt authority remains in `capacity`.

use crate::model::advisory_score::{DirectionalTimingEpoch, DirectionalTimingEpochIssuer};
use crate::model::capacity::PATH_OPEN_SCORE_BYTES;
use crate::protocol::{
    PATH_METRIC_APPROXIMATE_LOSS, PATH_METRIC_APPROXIMATE_PACING, PATH_METRIC_APPROXIMATE_QUALITY,
    PATH_METRIC_APPROXIMATE_RATE, PathId, PathMetricDirection, PathMetrics, UnderlayProtocol,
};
use crate::runtime::path::model::{metric_epoch_now, ratio_to_ppm};
use crate::transport::tcp_telemetry::{
    TcpNativeLossCounters, TcpNativeSnapshot, TcpSocketOrigin, TcpTelemetrySocket,
};
use std::sync::Once;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

const TCP_METRIC_DRAIN_MIN_INTERVAL: Duration = Duration::from_millis(5);
/// Flight plus unsent queue at the previous sample from which an inbound
/// frame may refresh on the drain spacing instead of the adaptive one.
///
/// A fixed byte count, not this socket's MSS: 1,460 is the payload of one
/// full segment at a 1,500-byte MTU without TCP options. A carrier with a
/// smaller negotiated MSS (1,448 with timestamps, less inside a tunnel) needs
/// more than one segment outstanding to reach it, and loopback's 65,483-byte
/// MSS reaches it with a fraction of one. It decides only how soon a stale
/// nonzero flight reading is refreshed.
const TCP_METRIC_DRAIN_FAST_THRESHOLD_BYTES: u64 = 1_460;
const TCP_METRIC_MIN_INTERVAL: Duration = Duration::from_millis(25);
const TCP_METRIC_MAX_INTERVAL: Duration = Duration::from_millis(250);

/// Exact same-socket sender queue used to establish a receipt-rate baseline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg(test)]
pub(in crate::runtime) struct TcpSenderQueueSnapshot {
    pub(in crate::runtime) bytes_in_flight: Option<u64>,
    pub(in crate::runtime) notsent_bytes: u32,
}

#[cfg(test)]
impl TcpSenderQueueSnapshot {
    /// A completed writer flush is the portable fallback. When available, the
    /// native unsent queue proves that the timed train starts at a wire boundary.
    pub(in crate::runtime) fn is_write_queue_drained(self) -> bool {
        self.notsent_bytes == 0
    }
}

/// Partial native TCP evidence from one exact socket and sampling epoch.
///
/// Private optional fields prevent missing host capabilities from becoming
/// measured zero. Consumers use the typed accessors or a conservative protocol
/// projection; delivery and pacing remain deliberately distinct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct TcpNativeObservation {
    native_delivery: Option<crate::protocol::NativeDeliverySnapshot>,
    path_id: PathId,
    direction: PathMetricDirection,
    timing_epoch: Option<DirectionalTimingEpoch>,
    srtt_us: Option<u32>,
    rttvar_us: Option<u32>,
    bytes_in_flight: Option<u64>,
    queue_bytes: Option<u64>,
    inflight_limit_bytes: Option<u64>,
    inflight_hi_bytes: Option<u64>,
    delivery_rate_bps: Option<u64>,
    pacing_rate_bps: Option<u64>,
    /// Windows TCP_INFO substitutes derived from BytesOut/Cwnd/RTT. These
    /// values are diagnostic only and never become native delivery authority.
    approximate_delivery_rate_bps: Option<u64>,
    approximate_pacing_rate_bps: Option<u64>,
    approximate_loss_ppm: Option<u32>,
    newly_acked_bytes: Option<u64>,
    retransmission_advanced: Option<bool>,
    #[cfg(any(test, feature = "lab-diagnostics"))]
    acked_bytes_since_epoch: Option<u64>,
    loss_ppm: Option<u32>,
    loss_observed: Option<bool>,
    confidence_ppm: Option<u32>,
    app_limited: Option<bool>,
}

impl TcpNativeObservation {
    pub(in crate::runtime) fn native_delivery(
        self,
    ) -> Option<crate::protocol::NativeDeliverySnapshot> {
        self.native_delivery
    }

    pub(in crate::runtime) fn path_id(self) -> PathId {
        self.path_id
    }

    pub(in crate::runtime) fn direction(self) -> PathMetricDirection {
        self.direction
    }

    pub(in crate::runtime) fn timing_epoch(self) -> Option<DirectionalTimingEpoch> {
        self.timing_epoch
    }

    pub(in crate::runtime) fn srtt_us(self) -> Option<u32> {
        self.srtt_us
    }

    pub(in crate::runtime) fn rtt(self) -> Option<(u32, u32)> {
        Some((self.srtt_us?, self.rttvar_us?))
    }

    pub(in crate::runtime) fn rttvar_us(self) -> Option<u32> {
        self.rttvar_us
    }

    pub(in crate::runtime) fn bytes_in_flight(self) -> Option<u64> {
        self.bytes_in_flight
    }

    pub(in crate::runtime) fn inflight_limit_bytes(self) -> Option<u64> {
        self.inflight_limit_bytes
    }

    pub(in crate::runtime) fn flight(self) -> Option<(u64, u64, u64)> {
        Some((
            self.bytes_in_flight?,
            self.inflight_limit_bytes?,
            self.inflight_hi_bytes?,
        ))
    }

    pub(in crate::runtime) fn queue_bytes(self) -> Option<u64> {
        self.queue_bytes
    }

    pub(in crate::runtime) fn loss_ppm(self) -> Option<u32> {
        self.loss_ppm
    }

    pub(in crate::runtime) fn delivery_rate_bps(self) -> Option<u64> {
        self.delivery_rate_bps.filter(|rate| *rate > 0)
    }

    pub(in crate::runtime) fn pacing_rate_bps(self) -> Option<u64> {
        self.pacing_rate_bps
    }

    pub(in crate::runtime) fn approximate_delivery_rate_bps(self) -> Option<u64> {
        self.approximate_delivery_rate_bps.filter(|rate| *rate > 0)
    }

    pub(in crate::runtime) fn approximate_pacing_rate_bps(self) -> Option<u64> {
        self.approximate_pacing_rate_bps.filter(|rate| *rate > 0)
    }

    pub(in crate::runtime) fn approximate_loss_ppm(self) -> Option<u32> {
        self.approximate_loss_ppm
    }

    pub(in crate::runtime) fn has_approximate_sample(self) -> bool {
        self.approximate_delivery_rate_bps.is_some()
            || self.approximate_pacing_rate_bps.is_some()
            || self.approximate_loss_ppm.is_some()
    }

    /// Adds a platform-substitute diagnostic sample without changing any
    /// native-observation or scheduling provenance bits.
    pub(in crate::runtime) fn apply_diagnostic_fallback(self, metrics: &mut PathMetrics) {
        let mut applied = false;
        if let Some(rate) = self.approximate_delivery_rate_bps() {
            metrics.delivery_rate_bps = rate;
            metrics.approximate_metrics |=
                PATH_METRIC_APPROXIMATE_RATE | PATH_METRIC_APPROXIMATE_QUALITY;
            applied = true;
        }
        if let Some(rate) = self.approximate_pacing_rate_bps() {
            metrics.pacing_rate_bps = rate;
            metrics.approximate_metrics |= PATH_METRIC_APPROXIMATE_PACING;
            applied = true;
        }
        if let Some(loss_ppm) = self.approximate_loss_ppm() {
            metrics.loss_ppm = loss_ppm;
            metrics.approximate_metrics |= PATH_METRIC_APPROXIMATE_LOSS;
            metrics.loss_observed = false;
            applied = true;
        }
        if applied {
            // The substitute value is diagnostic only. It cannot inherit the
            // prior native/receipt epoch's authority or pacing provenance.
            metrics.rate_valid_for_us = 0;
            metrics.rate_observed = false;
            metrics.pacing_rate_observed = false;
        }
    }

    pub(in crate::runtime) fn newly_acked_bytes(self) -> Option<u64> {
        self.newly_acked_bytes
    }

    /// Reports a native recovery edge without assigning meaning to the
    /// platform-specific retransmission counter's unit.
    pub(in crate::runtime) fn retransmission_advanced(self) -> Option<bool> {
        self.retransmission_advanced
    }

    #[cfg(any(test, feature = "lab-diagnostics"))]
    pub(in crate::runtime) fn acked_bytes_since_epoch(self) -> Option<u64> {
        self.acked_bytes_since_epoch
    }

    pub(in crate::runtime) fn app_limited(self) -> Option<bool> {
        self.app_limited
    }

    pub(in crate::runtime) fn delivery_window_covered(self) -> bool {
        self.confidence_ppm == Some(1_000_000)
    }

    pub(in crate::runtime) fn has_flight(self) -> bool {
        self.inflight_limit_bytes.is_some() && self.inflight_hi_bytes.is_some()
    }

    pub(in crate::runtime) fn has_transport_shape(self) -> bool {
        self.srtt_us.is_some()
            || self.rttvar_us.is_some()
            || self.bytes_in_flight.is_some()
            || self.queue_bytes.is_some()
            || self.inflight_limit_bytes.is_some()
            || self.inflight_hi_bytes.is_some()
            || self.loss_ppm.is_some()
            || self.app_limited.is_some()
    }

    pub(in crate::runtime) fn has_native_drain_evidence(self) -> bool {
        self.bytes_in_flight.is_some() && self.queue_bytes.is_some()
    }

    /// Applies only capabilities this snapshot actually contains.
    pub(in crate::runtime) fn apply_transport_shape(self, metrics: &mut PathMetrics) {
        metrics.bytes_in_flight_observed = self.bytes_in_flight.is_some();
        metrics.queue_observed = self.queue_bytes.is_some();
        metrics.loss_observed = self.loss_ppm.is_some() && self.loss_observed.unwrap_or(false);
        if let Some(srtt_us) = self.srtt_us {
            metrics.srtt_us = srtt_us.max(1);
        }
        if let Some(rttvar_us) = self.rttvar_us {
            metrics.rttvar_us = rttvar_us;
            metrics.jitter_us = rttvar_us;
        }
        if let Some(bytes_in_flight) = self.bytes_in_flight {
            metrics.bytes_in_flight = bytes_in_flight;
        }
        if let Some(inflight_limit_bytes) = self.inflight_limit_bytes {
            metrics.inflight_limit_bytes = inflight_limit_bytes;
        }
        if let Some(inflight_hi_bytes) = self.inflight_hi_bytes {
            metrics.inflight_hi_bytes = inflight_hi_bytes;
        }
        if let Some(queue_bytes) = self.queue_bytes {
            metrics.queue_bytes = queue_bytes;
        }
        if let Some(loss_ppm) = self.loss_ppm {
            metrics.loss_ppm = loss_ppm;
        }
        if let Some(app_limited) = self.app_limited {
            metrics.app_limited = app_limited;
        }
    }

    /// Projects only a coherent complete sample into the wire/scheduler shape.
    /// Partial observations stay typed so absent capabilities cannot erase a
    /// prior registry entry or acquire a fresh recorded-at timestamp.
    pub(in crate::runtime) fn complete_path_metrics(self) -> Option<PathMetrics> {
        let (srtt_us, rttvar_us) = self.rtt()?;
        let (bytes_in_flight, inflight_limit_bytes, inflight_hi_bytes) = self.flight()?;
        let queue_bytes = self.queue_bytes?;
        let delivery_rate_bps = self.delivery_rate_bps?;
        let loss_ppm = self.loss_ppm?;
        let loss_observed = self.loss_observed?;
        let confidence_ppm = self.confidence_ppm?;
        let app_limited = self.app_limited?;
        Some(PathMetrics {
            path_id: self.path_id,
            underlay: UnderlayProtocol::Tcp,
            direction: self.direction,
            metric_epoch: metric_epoch_now(),
            metric_age_us: 0,
            rate_valid_for_us: 0,
            rate_observed: false,
            srtt_us: srtt_us.max(1),
            rttvar_us,
            jitter_us: rttvar_us,
            delivery_rate_bps: delivery_rate_bps.max(1),
            pacing_rate_bps: self
                .pacing_rate_bps()
                .filter(|rate| *rate > 0)
                .or_else(|| self.delivery_rate_bps())
                .unwrap_or(1),
            pacing_rate_observed: false,
            loss_ppm,
            ecn_ppm: 0,
            loss_observed,
            ecn_observed: false,
            bytes_in_flight_observed: true,
            queue_observed: true,
            bytes_in_flight,
            queue_bytes,
            inflight_limit_bytes,
            inflight_hi_bytes,
            confidence_ppm,
            app_limited,
            // Native TCP ACK counters cannot identify authenticated product data.
            has_ack_derived_data_sample: false,
            data_sample_count: 0,
            data_sample_bytes: 0,
            approximate_metrics: 0,
        })
    }
}

/// Keeps polling in the carrier task so telemetry cannot outlive its socket or
/// exact registry registration.
#[derive(Debug)]
pub(in crate::runtime) struct TcpMetricPublisher {
    socket: TcpTelemetrySocket,
    tracker: Option<TcpSenderMetricTracker>,
    timing_epochs: DirectionalTimingEpochIssuer,
    next_sample_at: Instant,
    next_drain_sample_at: Instant,
    last_inflight_bytes: u64,
}

impl TcpMetricPublisher {
    pub(in crate::runtime) fn capture(socket: &TcpStream, origin: TcpSocketOrigin) -> Option<Self> {
        let now = Instant::now();
        match TcpTelemetrySocket::capture(socket, origin) {
            Ok(Some(socket)) => Some(Self {
                socket,
                tracker: None,
                timing_epochs: DirectionalTimingEpochIssuer::default(),
                next_sample_at: now,
                next_drain_sample_at: now,
                last_inflight_bytes: 0,
            }),
            Ok(None) => {
                warn_portable_tcp_capacity_fallback(None);
                None
            }
            Err(error) => {
                warn_portable_tcp_capacity_fallback(Some(&error));
                None
            }
        }
    }

    /// Starts the cumulative sender epoch after authenticated readiness bytes.
    pub(in crate::runtime) fn begin_epoch(&mut self) {
        let baseline = match self.socket.snapshot() {
            Ok(Some(snapshot)) if snapshot.flight.is_some() => Some(snapshot),
            Ok(Some(snapshot)) => {
                warn_portable_tcp_capacity_fallback(None);
                Some(snapshot)
            }
            Ok(None) => {
                warn_portable_tcp_capacity_fallback(None);
                None
            }
            Err(error) => {
                warn_portable_tcp_capacity_fallback(Some(&error));
                None
            }
        };
        self.tracker = match (self.tracker.take(), baseline) {
            (Some(mut tracker), Some(snapshot)) => {
                tracker.begin_delivery_epoch(snapshot);
                Some(tracker)
            }
            (None, Some(snapshot)) => Some(TcpSenderMetricTracker::new(snapshot)),
            (_, None) => None,
        };
        let now = Instant::now();
        self.next_sample_at = now;
        self.next_drain_sample_at = now;
        self.last_inflight_bytes = 0;
    }

    /// Queries exact sender queues without advancing periodic metric cadence.
    #[cfg(test)]
    pub(in crate::runtime) fn sender_queue_snapshot(&self) -> Option<TcpSenderQueueSnapshot> {
        let snapshot = self.socket.snapshot().ok().flatten()?;
        Some(TcpSenderQueueSnapshot {
            bytes_in_flight: snapshot.flight.and_then(|flight| flight.bytes_in_flight),
            notsent_bytes: snapshot.notsent_bytes?,
        })
    }

    /// Next adaptive same-socket sample chosen from the latest native RTT.
    pub(in crate::runtime) fn next_observation_at(&self) -> Instant {
        self.next_sample_at
    }

    /// Next drain refresh deadline when the latest published observation still
    /// had nonzero sender flight/queue that kernel ACKs may have drained.
    pub(in crate::runtime) fn pending_drain_observation_at(&self) -> Option<Instant> {
        (self.last_inflight_bytes > 0).then_some(self.next_sample_at)
    }

    /// Refreshes native sender state on inbound peer frames (e.g., feedback or
    /// responses). When the prior flight and unsent queue held at least
    /// `TCP_METRIC_DRAIN_FAST_THRESHOLD_BYTES`, uses the shorter drain floor
    /// so low-RTT links clear material `bytes_in_flight` promptly upon ACK
    /// arrival while small feedback-only sockets keep the 25 ms floor.
    pub(in crate::runtime) fn maybe_observe_inbound(
        &mut self,
        path_id: PathId,
        direction: PathMetricDirection,
    ) -> Option<TcpNativeObservation> {
        let drain_ready = self.last_inflight_bytes >= TCP_METRIC_DRAIN_FAST_THRESHOLD_BYTES
            && Instant::now() >= self.next_drain_sample_at;
        self.maybe_observe(path_id, direction, drain_ready)
    }

    pub(in crate::runtime) fn maybe_observe(
        &mut self,
        path_id: PathId,
        direction: PathMetricDirection,
        force: bool,
    ) -> Option<TcpNativeObservation> {
        let now = Instant::now();
        if !force && now < self.next_sample_at {
            return None;
        }
        // A missing or failed snapshot must not turn every carrier event into a
        // native syscall. Successful RTT evidence may shorten this backoff.
        self.next_sample_at = now.checked_add(TCP_METRIC_MAX_INTERVAL).unwrap_or(now);
        self.next_drain_sample_at = now
            .checked_add(TCP_METRIC_DRAIN_MIN_INTERVAL)
            .unwrap_or(now);
        let Some(current) = self.socket.snapshot().ok().flatten() else {
            self.last_inflight_bytes = 0;
            return None;
        };
        if self.tracker.is_none() {
            self.tracker = Some(TcpSenderMetricTracker::new(current));
            self.last_inflight_bytes = 0;
            return None;
        }
        let mut observation = self
            .tracker
            .as_mut()
            .expect("native TCP tracker established above")
            .observe(path_id, direction, current);
        observation.timing_epoch = observation
            .srtt_us()
            .and_then(|_| self.timing_epochs.issue());
        let inflight_bytes = observation
            .bytes_in_flight()
            .unwrap_or(0)
            .saturating_add(observation.queue_bytes().unwrap_or(0));
        self.last_inflight_bytes = inflight_bytes;
        let outbound_active =
            observation.newly_acked_bytes().unwrap_or(0) > 0 || inflight_bytes > 0;
        let interval = if outbound_active {
            observation
                .srtt_us()
                .map(|srtt_us| Duration::from_micros(u64::from(srtt_us.max(1))) / 2)
                .unwrap_or(TCP_METRIC_MAX_INTERVAL)
                .clamp(TCP_METRIC_MIN_INTERVAL, TCP_METRIC_MAX_INTERVAL)
        } else {
            TCP_METRIC_MAX_INTERVAL
        };
        self.next_sample_at = now.checked_add(interval).unwrap_or(now);
        Some(observation)
    }
}

fn warn_portable_tcp_capacity_fallback(error: Option<&std::io::Error>) {
    static WARN_ONCE: Once = Once::new();
    WARN_ONCE.call_once(|| {
        crate::observability::process_event!(
            Warn,
            "tcp",
            "portable_capacity_fallback",
            "native TCP flight telemetry unavailable{}; multipath uses the portable Data ACK capacity fallback and may have lower throughput on high-bandwidth, high-latency links",
            error.map_or(String::new(), |error| format!(" ({error})")),
        );
    });
}

/// Deltas one exact TCP sender from a post-authentication baseline.
#[derive(Debug)]
pub(in crate::runtime) struct TcpSenderMetricTracker {
    native_delivery: crate::runtime::path::traffic::NativeDeliveryTracker,
    bytes_acked_baseline: Option<u64>,
    previous_bytes_acked: Option<u64>,
    previous_bytes_transmitted: Option<u64>,
    previous_observed_at: Instant,
    previous_retransmission_counter: Option<u64>,
    delivery_window_floor_bytes: u64,
    loss: Option<TcpLossTracker>,
    #[cfg(test)]
    timing_epochs: DirectionalTimingEpochIssuer,
}

/// Accumulates modular kernel counters so a long-lived fast carrier can cross
/// the 32-bit TCP_INFO boundary without losing its evidence epoch.
#[derive(Debug)]
struct TcpLossTracker {
    previous: TcpNativeLossCounters,
    sent_segments: u64,
    retransmits: u64,
}

impl TcpSenderMetricTracker {
    pub(in crate::runtime) fn new(baseline: TcpNativeSnapshot) -> Self {
        let delivery_window_floor_bytes = baseline
            .flight
            .map(|flight| flight.inflight_limit_bytes)
            .unwrap_or(PATH_OPEN_SCORE_BYTES as u64)
            .max(PATH_OPEN_SCORE_BYTES as u64);
        Self {
            native_delivery: crate::runtime::path::traffic::NativeDeliveryTracker::default(),
            bytes_acked_baseline: baseline.bytes_acked,
            previous_bytes_acked: baseline.bytes_acked,
            previous_bytes_transmitted: baseline.bytes_transmitted,
            previous_observed_at: Instant::now(),
            previous_retransmission_counter: baseline.retransmission_counter,
            delivery_window_floor_bytes,
            loss: baseline.loss.map(|previous| TcpLossTracker {
                previous,
                sent_segments: 0,
                retransmits: 0,
            }),
            #[cfg(test)]
            timing_epochs: DirectionalTimingEpochIssuer::default(),
        }
    }

    /// Restarts cumulative delivery evidence for the same physical socket
    /// without reusing its timing publication identities.
    fn begin_delivery_epoch(&mut self, baseline: TcpNativeSnapshot) {
        let native_delivery = std::mem::take(&mut self.native_delivery);
        #[cfg(test)]
        {
            let timing_epochs = std::mem::take(&mut self.timing_epochs);
            *self = Self::new(baseline);
            self.timing_epochs = timing_epochs;
        }
        #[cfg(not(test))]
        {
            *self = Self::new(baseline);
        }
        self.native_delivery = native_delivery;
    }

    #[cfg(test)]
    pub(in crate::runtime) fn set_next_timing_epoch_for_test(&mut self, next: u64) {
        self.timing_epochs.set_next_for_test(next);
    }

    pub(in crate::runtime) fn observe(
        &mut self,
        path_id: PathId,
        direction: PathMetricDirection,
        current: TcpNativeSnapshot,
    ) -> TcpNativeObservation {
        let observed_at = Instant::now();
        let (srtt_us, rttvar_us) = current
            .rtt
            .map(|rtt| (Some(rtt.srtt_us), rtt.rttvar_us))
            .unwrap_or((None, None));
        #[cfg(test)]
        let timing_epoch = srtt_us.and_then(|_| self.timing_epochs.issue());
        #[cfg(not(test))]
        let timing_epoch = None;
        let (bytes_in_flight, inflight_limit_bytes, inflight_hi_bytes) = current
            .flight
            .map(|flight| {
                (
                    flight.bytes_in_flight,
                    Some(flight.inflight_limit_bytes),
                    Some(
                        flight
                            .inflight_hi_bytes
                            .unwrap_or(flight.inflight_limit_bytes),
                    ),
                )
            })
            .unwrap_or((None, None, None));
        let loss_ppm = current.loss.and_then(|current| {
            let tracker = self.loss.get_or_insert(TcpLossTracker {
                previous: current,
                sent_segments: 0,
                retransmits: 0,
            });
            let sent_segments = current
                .data_segments_out
                .wrapping_sub(tracker.previous.data_segments_out);
            let retransmits = current
                .retransmits
                .wrapping_sub(tracker.previous.retransmits);
            tracker.previous = current;
            tracker.sent_segments = tracker
                .sent_segments
                .saturating_add(u64::from(sent_segments));
            tracker.retransmits = tracker.retransmits.saturating_add(u64::from(retransmits));
            (tracker.sent_segments > 0)
                .then(|| ratio_to_ppm(tracker.retransmits as f64 / tracker.sent_segments as f64))
        });
        let loss_observed = loss_ppm.map(|_| true);
        let acked_bytes_since_epoch = self
            .bytes_acked_baseline
            .zip(current.bytes_acked)
            .map(|(baseline, current)| current.saturating_sub(baseline));
        let confidence_ppm = acked_bytes_since_epoch.map(|acked_bytes| {
            ratio_to_ppm(acked_bytes as f64 / self.delivery_window_floor_bytes.max(1) as f64)
        });
        let newly_acked_bytes = match (self.previous_bytes_acked, current.bytes_acked) {
            (Some(previous), Some(current)) => Some(current.saturating_sub(previous)),
            (None, Some(_)) | (_, None) => None,
        };
        if current.bytes_acked.is_some() {
            self.previous_bytes_acked = current.bytes_acked;
        }
        let retransmitted_bytes = match (
            self.previous_retransmission_counter,
            current.retransmission_counter,
        ) {
            (Some(previous), Some(current)) => Some(current.saturating_sub(previous)),
            _ => None,
        };
        let approximate_delivery_rate_bps = current
            .bytes_acked
            .is_none()
            .then(|| {
                self.previous_bytes_transmitted
                    .zip(current.bytes_transmitted)
            })
            .flatten()
            .and_then(|(previous, current)| {
                let delta = current.saturating_sub(previous);
                let elapsed = observed_at.saturating_duration_since(self.previous_observed_at);
                (delta > 0 && !elapsed.is_zero()).then(|| {
                    (delta as f64 * 8.0 / elapsed.as_secs_f64())
                        .round()
                        .clamp(1.0, u64::MAX as f64) as u64
                })
            });
        let approximate_pacing_rate_bps = current
            .bytes_acked
            .is_none()
            .then_some(current.flight)
            .flatten()
            .and_then(|flight| {
                current.rtt.and_then(|rtt| {
                    (flight.inflight_limit_bytes > 0 && rtt.srtt_us > 0).then(|| {
                        (flight.inflight_limit_bytes as u128)
                            .saturating_mul(8)
                            .saturating_mul(1_000_000)
                            .checked_div(u128::from(rtt.srtt_us))
                            .unwrap_or(0)
                            .min(u128::from(u64::MAX)) as u64
                    })
                })
            });
        let approximate_loss_ppm = current
            .bytes_acked
            .is_none()
            .then(|| {
                self.previous_bytes_transmitted
                    .zip(current.bytes_transmitted)
            })
            .flatten()
            .zip(retransmitted_bytes)
            .and_then(|((previous, current), retransmitted)| {
                let transmitted = current.saturating_sub(previous);
                (transmitted > 0).then(|| ratio_to_ppm(retransmitted as f64 / transmitted as f64))
            });
        if current.bytes_transmitted.is_some() {
            self.previous_bytes_transmitted = current.bytes_transmitted;
        }
        self.previous_observed_at = observed_at;
        let retransmission_advanced = match (
            self.previous_retransmission_counter,
            current.retransmission_counter,
        ) {
            (Some(previous), Some(current)) => Some(current != previous),
            (None, Some(_)) | (_, None) => None,
        };
        if current.retransmission_counter.is_some() {
            self.previous_retransmission_counter = current.retransmission_counter;
        }

        TcpNativeObservation {
            native_delivery: self.native_delivery.observe(
                current.bytes_acked,
                direction,
                Instant::now(),
            ),
            path_id,
            direction,
            timing_epoch,
            srtt_us,
            rttvar_us,
            bytes_in_flight,
            queue_bytes: current.notsent_bytes.map(u64::from),
            inflight_limit_bytes,
            inflight_hi_bytes,
            delivery_rate_bps: current
                .delivery_rate_bytes_per_second
                .map(bytes_per_second_to_bits),
            pacing_rate_bps: current
                .pacing_rate_bytes_per_second
                .filter(|rate| *rate != u64::MAX)
                .map(bytes_per_second_to_bits),
            approximate_delivery_rate_bps,
            approximate_pacing_rate_bps,
            approximate_loss_ppm,
            newly_acked_bytes,
            retransmission_advanced,
            #[cfg(any(test, feature = "lab-diagnostics"))]
            acked_bytes_since_epoch,
            loss_ppm,
            loss_observed,
            confidence_ppm,
            app_limited: current.app_limited,
        }
    }
}

fn bytes_per_second_to_bits(rate: u64) -> u64 {
    rate.saturating_mul(8)
}

#[cfg(test)]
#[path = "tests_metrics.rs"]
mod tests;
