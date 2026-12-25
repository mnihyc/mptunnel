//! Peer timing from authenticated, same-carrier MPP exchanges.
//!
//! This is not a native transport measurement, a one-way delay, or an
//! application response time. One owner belongs to one physical carrier;
//! replacement never inherits its samples. Timing grants no delivery credit.

use crate::model::timing::PeerTiming;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum PeerRoundTripSource {
    Readiness,
    PathProof,
    Heartbeat,
}

impl PeerRoundTripSource {
    pub(in crate::runtime) const fn name(self) -> &'static str {
        match self {
            Self::Readiness => "readiness_exchange",
            Self::PathProof => "path_proof",
            Self::Heartbeat => "heartbeat",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct PeerRoundTripObservation {
    pub(in crate::runtime) elapsed: Duration,
    pub(in crate::runtime) observed_at: Instant,
    pub(in crate::runtime) source: PeerRoundTripSource,
}

impl PeerRoundTripObservation {
    pub(in crate::runtime) fn accept(
        slot: &mut Option<Self>,
        elapsed: Duration,
        observed_at: Instant,
        source: PeerRoundTripSource,
    ) {
        if elapsed.is_zero() || slot.is_some_and(|previous| previous.observed_at >= observed_at) {
            return;
        }
        *slot = Some(Self {
            elapsed,
            observed_at,
            source,
        });
    }
}

static NEXT_PEER_ROUND_TRIP_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

/// Shared by the exact carrier's authenticated reader and sender projections.
/// No Product ACK, native counter or target-open completion can update it.
#[derive(Debug)]
pub(in crate::runtime) struct PeerRoundTrip {
    instance_id: u64,
    max_age: Duration,
    startup: PeerTiming,
    origin: Instant,
    state: Mutex<Option<(PeerRoundTripObservation, PeerTiming)>>,
    // Wait-free seqlock mirror of the latest sample for high-frequency snapshot
    // reads across concurrent response streams. Falls back to `state` if a write
    // is in progress or a synthetic test timestamp predates `origin`.
    fast_seq: AtomicU64,
    fast_valid: AtomicBool,
    fast_observed_offset_ns: AtomicU64,
    fast_srtt_bits: AtomicU64,
    fast_rttvar_bits: AtomicU64,
    changed: std::sync::Arc<tokio::sync::Notify>,
}

/// Read-only capability carried by Product outputs. It cannot record an
/// exchange or obtain the writer held by authenticated carrier owners.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct PeerRoundTripReader(std::sync::Arc<PeerRoundTrip>);

impl PeerRoundTripReader {
    pub(in crate::runtime) fn timing_at(&self, now: Instant) -> PeerTiming {
        self.0.timing_or_prior_at(now)
    }

    /// One cache key for the timing that `timing_at` can actually return.
    /// A sample can age back to its prior without another publication. Avoid
    /// caching when the lock-free mirror cannot supply a stable observation.
    pub(in crate::runtime) fn revision_at(&self, now: Instant) -> Option<u64> {
        let clock = &self.0;
        let seq = clock.fast_seq.load(Ordering::Acquire);
        let id = clock.instance_id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        if seq == 0 {
            return Some(id);
        }
        if seq & 1 != 0 || !clock.fast_valid.load(Ordering::Relaxed) {
            return None;
        }
        let offset = clock.fast_observed_offset_ns.load(Ordering::Relaxed);
        fence(Ordering::Acquire);
        if clock.fast_seq.load(Ordering::Relaxed) != seq {
            return None;
        }
        let observed_at = clock.origin.checked_add(Duration::from_nanos(offset))?;
        // Completed publications are even. Doubling leaves two low bits
        // for the phases before, within and after the inclusive horizon.
        let phase = match now.checked_duration_since(observed_at) {
            None => 0,
            Some(age) if age <= clock.max_age => 1,
            Some(_) => 2,
        };
        Some(id.wrapping_add(seq.wrapping_mul(2)).wrapping_add(phase))
    }

    /// A positive ordered exchange can settle a question before its
    /// silence deadline. This waiter owns no transport or timer. Observe
    /// after registration, including an answer to a shared earlier check.
    pub(super) fn confirmation(
        &self,
        probe: super::proof::PeerProbeWindow,
    ) -> super::proof::PeerConfirmation {
        let clock = self.0.clone();
        Box::pin(async move {
            loop {
                let changed = clock.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if probe.confirmed(clock.last(), tokio::time::Instant::now()) {
                    return;
                }
                changed.await;
            }
        })
    }

    /// Arm before inspecting the current sample. The consumer revalidates
    /// its own clock after arming and never inherits a timing value here.
    pub(super) fn changed(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut published = Box::pin(self.0.changed.clone().notified_owned());
        published.as_mut().enable();
        let boundary = self.0.last().and_then(|sample| {
            let now = Instant::now();
            if now < sample.observed_at {
                return Some(sample.observed_at);
            }
            // timing_at includes max_age itself.
            sample
                .observed_at
                .checked_add(self.0.max_age)?
                .checked_add(Duration::from_nanos(1))
                .filter(|expiry| *expiry > now)
        });
        async move {
            if let Some(at) = boundary {
                tokio::select! {
                    () = published => {}
                    () = tokio::time::sleep_until(at.into()) => {}
                }
            } else {
                published.await;
            }
        }
    }
}

impl PeerRoundTrip {
    pub(in crate::runtime) fn reader(self: &std::sync::Arc<Self>) -> PeerRoundTripReader {
        PeerRoundTripReader(self.clone())
    }

    pub(in crate::runtime) fn new(
        interval: Duration,
        timeout: Duration,
        startup: PeerTiming,
    ) -> Self {
        Self {
            instance_id: NEXT_PEER_ROUND_TRIP_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            // Allow one scheduled challenge and its existing response budget.
            max_age: interval.saturating_add(timeout),
            startup: PeerTiming::prior(startup.srtt_ms(), startup.rttvar_ms()),
            origin: Instant::now(),
            state: Mutex::new(None),
            fast_seq: AtomicU64::new(0),
            fast_valid: AtomicBool::new(false),
            fast_observed_offset_ns: AtomicU64::new(0),
            fast_srtt_bits: AtomicU64::new(0),
            fast_rttvar_bits: AtomicU64::new(0),
            changed: Default::default(),
        }
    }

    /// A converged, carrier-owned peer observation for workflow fixtures.
    #[cfg(test)]
    pub(in crate::runtime) fn for_test(srtt_ms: f64, rttvar_ms: f64) -> std::sync::Arc<Self> {
        let limits = crate::mux::MuxLimits::default();
        let timing = PeerTiming::new(srtt_ms, rttvar_ms);
        let now = Instant::now();
        std::sync::Arc::new(Self {
            instance_id: NEXT_PEER_ROUND_TRIP_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            max_age: limits.tcp_path_heartbeat_interval + limits.tcp_path_heartbeat_timeout,
            startup: PeerTiming::prior(crate::runtime::path::model::default_path_srtt_ms(), 0.0),
            origin: now,
            changed: Default::default(),
            fast_seq: AtomicU64::new(2),
            fast_valid: AtomicBool::new(true),
            fast_observed_offset_ns: AtomicU64::new(0),
            fast_srtt_bits: AtomicU64::new(timing.srtt_ms().to_bits()),
            fast_rttvar_bits: AtomicU64::new(timing.rttvar_ms().to_bits()),
            state: Mutex::new(Some((
                PeerRoundTripObservation {
                    elapsed: Duration::from_secs_f64(srtt_ms / 1000.0),
                    observed_at: now,
                    source: PeerRoundTripSource::PathProof,
                },
                timing,
            ))),
        })
    }

    fn publish_fast_snapshot(&self, observed_at: Instant, timing: PeerTiming) {
        let seq = self.fast_seq.load(Ordering::Relaxed);
        self.fast_seq.store(seq.wrapping_add(1), Ordering::Release);
        fence(Ordering::Release);
        if let Some(offset_ns) = observed_at
            .checked_duration_since(self.origin)
            .and_then(|d| u64::try_from(d.as_nanos()).ok())
        {
            self.fast_observed_offset_ns
                .store(offset_ns, Ordering::Relaxed);
            self.fast_srtt_bits
                .store(timing.srtt_ms().to_bits(), Ordering::Relaxed);
            self.fast_rttvar_bits
                .store(timing.rttvar_ms().to_bits(), Ordering::Relaxed);
            self.fast_valid.store(true, Ordering::Relaxed);
        } else {
            self.fast_valid.store(false, Ordering::Relaxed);
        }
        self.fast_seq.store(seq.wrapping_add(2), Ordering::Release);
    }

    pub(in crate::runtime) fn record(
        &self,
        elapsed: Duration,
        observed_at: Instant,
        source: PeerRoundTripSource,
    ) {
        if elapsed.is_zero() {
            return;
        }
        let mut state = self.state.lock().expect("peer timing lock");
        if state.is_some_and(|(last, _)| last.observed_at >= observed_at) {
            return;
        }
        let sample = elapsed.as_secs_f64() * 1000.0;
        let timing = match *state {
            Some((last, previous))
                if observed_at.saturating_duration_since(last.observed_at) <= self.max_age
                    && !(last.source == PeerRoundTripSource::Readiness
                        && source != PeerRoundTripSource::Readiness) =>
            {
                // RFC 6298's paired estimator (alpha=1/8, beta=1/4), not its
                // TCP retransmission policy. Variation uses the OLD SRTT.
                PeerTiming::new(
                    previous.srtt_ms() * 0.875 + sample * 0.125,
                    previous.rttvar_ms() * 0.75 + (previous.srtt_ms() - sample).abs() * 0.25,
                )
            }
            // Readiness includes admission work. Start steady exchanges with
            // their own estimate instead of carrying that startup work forever.
            _ => PeerTiming::new(sample, sample / 2.0),
        };
        *state = Some((
            PeerRoundTripObservation {
                elapsed,
                observed_at,
                source,
            },
            timing,
        ));
        self.publish_fast_snapshot(observed_at, timing);
        drop(state);
        self.changed.notify_waiters();
    }

    pub(in crate::runtime) fn last(&self) -> Option<PeerRoundTripObservation> {
        self.state
            .lock()
            .expect("peer timing lock")
            .map(|(last, _)| last)
    }

    pub(super) fn fresh_exchange_at(
        &self,
        now: Instant,
    ) -> Option<(PeerRoundTripObservation, PeerTiming)> {
        self.state
            .lock()
            .expect("peer timing lock")
            .filter(|(last, _)| {
                now.checked_duration_since(last.observed_at)
                    .is_some_and(|age| age <= self.max_age)
            })
    }

    /// A busy receipt must be at least as recent as the exchange
    /// behind this quote. Never combine it with a concurrent revision
    /// of the paired estimate. Both sources share one lifetime.
    pub(super) fn opening_exchange(
        &self,
        now: Instant,
        paired: PeerTiming,
    ) -> (Option<f64>, Option<Instant>) {
        let threshold = now.checked_sub(self.max_age);
        let Some((last, timing)) = *self.state.lock().expect("peer timing lock") else {
            return (None, threshold);
        };
        // A publication may have advanced since the health projection.
        // Do not mistake a future stamp for an expired observation.
        if last.observed_at > now {
            return (None, None);
        }
        if threshold.is_some_and(|first| last.observed_at < first) {
            return (None, threshold);
        }
        if timing != paired {
            return (None, None);
        }
        (
            Some(last.elapsed.as_secs_f64() * 1000.0),
            Some(last.observed_at),
        )
    }

    pub(in crate::runtime) fn timing_or_prior_at(&self, now: Instant) -> PeerTiming {
        self.timing_at(now).unwrap_or(self.startup)
    }

    pub(in crate::runtime) fn timing_at(&self, now: Instant) -> Option<PeerTiming> {
        let seq1 = self.fast_seq.load(Ordering::Acquire);
        if seq1 == 0 {
            return None;
        }
        if seq1 & 1 == 0 && self.fast_valid.load(Ordering::Relaxed) {
            let offset_ns = self.fast_observed_offset_ns.load(Ordering::Relaxed);
            let srtt_bits = self.fast_srtt_bits.load(Ordering::Relaxed);
            let rttvar_bits = self.fast_rttvar_bits.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if self.fast_seq.load(Ordering::Relaxed) == seq1 {
                let observed_at = self.origin + Duration::from_nanos(offset_ns);
                return now
                    .checked_duration_since(observed_at)
                    .is_some_and(|age| age <= self.max_age)
                    .then(|| {
                        PeerTiming::new(f64::from_bits(srtt_bits), f64::from_bits(rttvar_bits))
                    });
            }
        }
        self.fresh_exchange_at(now).map(|(_, timing)| timing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timing_revision_tracks_the_inclusive_age_boundary_without_a_new_sample() {
        let timing = std::sync::Arc::new(PeerRoundTrip::new(
            Duration::from_secs(10),
            Duration::from_secs(30),
            PeerTiming::prior(333.0, 0.0),
        ));
        let reader = timing.reader();
        let now = Instant::now();
        let empty = reader.revision_at(now).unwrap();
        let at = now + Duration::from_secs(1);
        timing.record(
            Duration::from_millis(80),
            at,
            PeerRoundTripSource::Heartbeat,
        );
        let before = reader.revision_at(now).unwrap();
        let live = reader.revision_at(at).unwrap();
        assert_ne!(before, empty);
        assert_ne!(live, before);
        let last = at + timing.max_age;
        assert_eq!(reader.revision_at(last), Some(live));
        assert_eq!(reader.timing_at(last).srtt_ms(), 80.0);
        let expired = last + Duration::from_nanos(1);
        assert_ne!(reader.revision_at(expired).unwrap(), live);
        assert_eq!(reader.timing_at(expired).srtt_ms(), 333.0);
    }

    #[tokio::test(start_paused = true)]
    async fn temporal_wait_observes_valid_updates_and_the_inclusive_sample_horizon() {
        use futures::FutureExt;
        let timing = std::sync::Arc::new(PeerRoundTrip::new(
            Duration::from_secs(10),
            Duration::from_secs(30),
            PeerTiming::prior(333.0, 0.0),
        ));
        let reader = timing.reader();
        let initial = reader.changed();
        let observed_at = Instant::now();
        timing.record(
            Duration::from_millis(80),
            observed_at,
            PeerRoundTripSource::Heartbeat,
        );
        assert!(
            initial.now_or_never().is_some(),
            "publication before first poll"
        );

        let mut expiry = Box::pin(reader.changed());
        timing.record(
            Duration::from_millis(1),
            observed_at,
            PeerRoundTripSource::PathProof,
        );
        timing.record(
            Duration::ZERO,
            Instant::now(),
            PeerRoundTripSource::PathProof,
        );
        assert!(expiry.as_mut().now_or_never().is_none());
        let horizon = observed_at + timing.max_age;
        assert!(timing.timing_at(horizon).is_some());
        expiry.await;
        let now = tokio::time::Instant::now().into_std();
        assert!(now > horizon);
        assert!(timing.timing_at(now).is_none());
    }

    #[test]
    fn peer_estimator_restarts_after_readiness_or_expiry_without_renewing_last_sample() {
        let now = Instant::now();
        let prior = PeerTiming::prior(333.0, 0.0);
        let timing = PeerRoundTrip::new(Duration::from_secs(10), Duration::from_secs(30), prior);
        timing.record(Duration::from_secs(2), now, PeerRoundTripSource::Readiness);
        timing.record(
            Duration::from_millis(160),
            now + Duration::from_secs(1),
            PeerRoundTripSource::Heartbeat,
        );
        assert_eq!(
            timing.timing_at(now + Duration::from_secs(1)),
            Some(PeerTiming::new(160.0, 80.0))
        );
        timing.record(
            Duration::from_millis(80),
            now + Duration::from_secs(2),
            PeerRoundTripSource::PathProof,
        );
        assert_eq!(
            timing.timing_at(now + Duration::from_secs(2)),
            Some(PeerTiming::new(150.0, 80.0))
        );
        timing.record(
            Duration::from_millis(1),
            now + Duration::from_secs(2),
            PeerRoundTripSource::Heartbeat,
        );
        timing.record(
            Duration::ZERO,
            now + Duration::from_secs(3),
            PeerRoundTripSource::Heartbeat,
        );
        assert_eq!(timing.last().unwrap().elapsed, Duration::from_millis(80));
        assert_eq!(
            timing.timing_or_prior_at(now + Duration::from_secs(43)),
            prior
        );
        timing.record(
            Duration::from_millis(20),
            now + Duration::from_secs(43),
            PeerRoundTripSource::Heartbeat,
        );
        assert_eq!(
            timing.timing_at(now + Duration::from_secs(43)),
            Some(PeerTiming::new(20.0, 10.0))
        );
    }

    #[test]
    fn last_peer_round_trip_is_not_smoothed_with_another_source() {
        let now = Instant::now();
        let mut sample = None;
        PeerRoundTripObservation::accept(
            &mut sample,
            Duration::from_millis(160),
            now,
            PeerRoundTripSource::Readiness,
        );
        PeerRoundTripObservation::accept(
            &mut sample,
            Duration::from_millis(200),
            now + Duration::from_secs(1),
            PeerRoundTripSource::PathProof,
        );
        assert_eq!(sample.unwrap().elapsed, Duration::from_millis(200));
        assert_eq!(sample.unwrap().source, PeerRoundTripSource::PathProof);
    }

    #[test]
    fn older_and_zero_samples_cannot_replace_last_peer_round_trip() {
        let now = Instant::now();
        let mut sample = None;
        PeerRoundTripObservation::accept(
            &mut sample,
            Duration::from_millis(160),
            now,
            PeerRoundTripSource::Readiness,
        );
        PeerRoundTripObservation::accept(
            &mut sample,
            Duration::from_millis(1),
            now - Duration::from_secs(1),
            PeerRoundTripSource::PathProof,
        );
        PeerRoundTripObservation::accept(
            &mut sample,
            Duration::ZERO,
            now + Duration::from_secs(1),
            PeerRoundTripSource::PathProof,
        );
        assert_eq!(sample.unwrap().elapsed, Duration::from_millis(160));
        assert_eq!(sample.unwrap().observed_at, now);
    }
}
