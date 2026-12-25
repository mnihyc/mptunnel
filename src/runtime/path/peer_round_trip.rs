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

#[derive(Clone, Copy, Debug)]
struct PeerEstimate {
    last: PeerRoundTripObservation,
    timing: PeerTiming,
    // Only an exchange begun after the previous measured round can
    // spend another full pair of estimator gains.
    round_completed: Instant,
    // Shortest measured interval in this round. A second independent
    // round must support any additional time granted for reordering.
    round_ms: f64,
}

/// Shared by the exact carrier's authenticated reader and sender projections.
/// No Product ACK, native counter or target-open completion can update it.
#[derive(Debug)]
pub(in crate::runtime) struct PeerRoundTrip {
    instance_id: u64,
    max_age: Duration,
    startup: PeerTiming,
    origin: Instant,
    state: Mutex<Option<PeerEstimate>>,
    // Wait-free seqlock mirror of the latest sample for high-frequency snapshot
    // reads across concurrent response streams. Falls back to `state` if a write
    // is in progress or a synthetic test timestamp predates `origin`.
    fast_seq: AtomicU64,
    fast_valid: AtomicBool,
    fast_observed_offset_ns: AtomicU64,
    fast_srtt_bits: AtomicU64,
    fast_rttvar_bits: AtomicU64,
    fast_round_basis_bits: AtomicU64,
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
            fast_round_basis_bits: AtomicU64::new(0),
            changed: Default::default(),
        }
    }

    /// A converged, carrier-owned peer observation for workflow fixtures.
    #[cfg(test)]
    pub(in crate::runtime) fn for_test(srtt_ms: f64, rttvar_ms: f64) -> std::sync::Arc<Self> {
        Self::for_test_at(srtt_ms, rttvar_ms, Instant::now())
    }

    #[cfg(test)]
    pub(in crate::runtime) fn for_test_at(
        srtt_ms: f64,
        rttvar_ms: f64,
        now: Instant,
    ) -> std::sync::Arc<Self> {
        let limits = crate::mux::MuxLimits::default();
        let timing = PeerTiming::new(srtt_ms, rttvar_ms);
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
            fast_round_basis_bits: AtomicU64::new(timing.round_basis_ms().to_bits()),
            state: Mutex::new(Some(PeerEstimate {
                last: PeerRoundTripObservation {
                    elapsed: Duration::from_secs_f64(srtt_ms / 1000.0),
                    observed_at: now,
                    source: PeerRoundTripSource::PathProof,
                },
                timing,
                round_completed: now,
                round_ms: srtt_ms,
            })),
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
            self.fast_round_basis_bits
                .store(timing.round_basis_ms().to_bits(), Ordering::Relaxed);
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
        if state.is_some_and(|previous| previous.last.observed_at >= observed_at) {
            return;
        }
        let sample = elapsed.as_secs_f64() * 1000.0;
        let last = PeerRoundTripObservation {
            elapsed,
            observed_at,
            source,
        };
        let estimate = match *state {
            Some(previous)
                if observed_at.saturating_duration_since(previous.round_completed)
                    <= self.max_age
                    && !(previous.last.source == PeerRoundTripSource::Readiness
                        && source != PeerRoundTripSource::Readiness) =>
            {
                if observed_at.duration_since(previous.round_completed) < elapsed {
                    // The exchange was already outstanding at the previous
                    // return. Keep its actual timing and wake, without
                    // counting the same flight once per concurrent caller.
                    PeerEstimate {
                        last,
                        round_ms: previous.round_ms.min(sample),
                        timing: previous
                            .timing
                            .with_round_support_ms(previous.timing.round_basis_ms().min(sample)),
                        ..previous
                    }
                } else {
                    // RFC 6298 paired update. Use the old SRTT for variation.
                    let old = previous.timing;
                    PeerEstimate {
                        last,
                        timing: PeerTiming::new(
                            old.srtt_ms() * 0.875 + sample * 0.125,
                            old.rttvar_ms() * 0.75 + (old.srtt_ms() - sample).abs() * 0.25,
                        )
                        .with_round_support_ms(previous.round_ms.min(sample)),
                        round_completed: observed_at,
                        round_ms: sample,
                    }
                }
            }
            // Readiness includes setup. Start the steady estimator from
            // its own exchange, just as on expiry.
            _ => PeerEstimate {
                last,
                timing: PeerTiming::new(sample, sample / 2.0),
                round_completed: observed_at,
                round_ms: sample,
            },
        };
        *state = Some(estimate);
        self.publish_fast_snapshot(observed_at, estimate.timing);
        drop(state);
        self.changed.notify_waiters();
    }

    pub(in crate::runtime) fn last(&self) -> Option<PeerRoundTripObservation> {
        self.state.lock().expect("peer timing lock").map(|e| e.last)
    }

    pub(super) fn fresh_exchange_at(
        &self,
        now: Instant,
    ) -> Option<(PeerRoundTripObservation, PeerTiming)> {
        self.state
            .lock()
            .expect("peer timing lock")
            .map(|e| (e.last, e.timing))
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
        let Some(PeerEstimate { last, timing, .. }) = *self.state.lock().expect("peer timing lock")
        else {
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
            let basis = self.fast_round_basis_bits.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            if self.fast_seq.load(Ordering::Relaxed) == seq1 {
                let observed_at = self.origin + Duration::from_nanos(offset_ns);
                return now
                    .checked_duration_since(observed_at)
                    .is_some_and(|age| age <= self.max_age)
                    .then(|| {
                        PeerTiming::new(f64::from_bits(srtt_bits), f64::from_bits(rttvar_bits))
                            .with_round_support_ms(f64::from_bits(basis))
                    });
            }
        }
        self.fresh_exchange_at(now).map(|(_, timing)| timing)
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn sustained_slower_service_protects_a_reported_hole_without_moving_fallback() {
        use crate::model::timing::{PathTiming, reliable_data_ack_gap_timing};
        use crate::protocol::{PathId, UnderlayProtocol};
        use crate::scheduler::PathSnapshot;
        let clock = PeerRoundTrip::for_test(40.0, 5.0);
        let start = Instant::now();
        let now = start + Duration::from_millis(650);
        clock.record(
            Duration::from_millis(650),
            now,
            PeerRoundTripSource::PathProof,
        );
        let mut path = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 5., 100_000_000.);
        let near = path.transport_timing();
        let first = clock.timing_at(now).unwrap();
        assert_eq!(first.srtt_ms(), 116.25);
        assert_eq!(first.round_basis_ms(), first.srtt_ms());
        let now = now + Duration::from_millis(650);
        clock.record(
            Duration::from_millis(650),
            now,
            PeerRoundTripSource::Heartbeat,
        );
        let measured = clock.timing_at(now).unwrap();
        assert_eq!(measured.round_basis_ms(), 650.);
        path.set_timing(PathTiming::tcp(near, measured));
        let active = reliable_data_ack_gap_timing(Some(now), None, Some(path)).unwrap();
        path.set_timing(PathTiming::tcp(
            near,
            PeerTiming::new(measured.srtt_ms(), measured.rttvar_ms()),
        ));
        let paired = reliable_data_ack_gap_timing(Some(now), None, Some(path)).unwrap();
        assert_eq!(active.fallback_at, paired.fallback_at);
        assert_eq!(active.loss_at, Some(now + Duration::from_micros(812_500)));
        // A shorter current exchange cannot erase retained history.
        let recovered = now + Duration::from_millis(40);
        clock.record(
            Duration::from_millis(40),
            recovered,
            PeerRoundTripSource::Heartbeat,
        );
        let timing = clock.timing_at(recovered).unwrap();
        path.set_timing(PathTiming::tcp(near, timing));
        let restored = reliable_data_ack_gap_timing(Some(now), None, Some(path)).unwrap();
        assert_eq!(
            restored.loss_at,
            Some(now + Duration::from_secs_f64(timing.srtt_ms() * 1.25 / 1000.))
        );
        assert_eq!(path.transport_timing(), near);
    }

    #[test]
    fn overlapping_exchanges_cannot_turn_one_interruption_into_many_rounds() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        for count in [1, 2, 16, 128] {
            let clock = PeerRoundTrip::for_test(50., 5.);
            let first = start + ms(2100);
            clock.record(ms(2000), first, PeerRoundTripSource::PathProof);
            let once = clock.timing_at(first).unwrap();
            assert_eq!(once, PeerTiming::new(293.75, 491.25));
            let mut last = first;
            for k in 1..count {
                last = first + Duration::from_micros(k);
                clock.record(ms(2000 - k), last, PeerRoundTripSource::PathProof);
            }
            let current = clock.timing_at(last).unwrap();
            assert_eq!(current.srtt_ms(), once.srtt_ms());
            assert_eq!(current.rttvar_ms(), once.rttvar_ms());
            assert_eq!(current.round_basis_ms(), once.srtt_ms());
            let (raw, paired) = clock.fresh_exchange_at(last).unwrap();
            assert_eq!(raw.observed_at, last);
            assert_eq!(raw.elapsed, ms(2001 - count));
            assert_eq!(paired, current);
            assert_eq!(clock.opening_exchange(last, current).1, Some(last));
            // An exchange starting at the first return is a fresh round,
            // even if other old replies arrived after its start.
            let now = first + ms(40);
            clock.record(ms(40), now, PeerRoundTripSource::Heartbeat);
            assert_eq!(
                clock.timing_at(now),
                Some(PeerTiming::new(
                    293.75 * 0.875 + 40. * 0.125,
                    491.25 * 0.75 + 253.75 * 0.25
                ))
            );
        }
    }

    #[test]
    fn only_independent_rounds_can_raise_reordering_protection() {
        let clock = PeerRoundTrip::for_test(40., 5.);
        let ms = Duration::from_millis;
        let base = Instant::now() + ms(2000);
        let record = |at: Duration, rtt: Duration| {
            let time = base + at;
            clock.record(rtt, time, PeerRoundTripSource::PathProof);
            let projected = clock.timing_at(time).unwrap();
            let (raw, locked) = clock.fresh_exchange_at(time).unwrap();
            assert_eq!(raw.elapsed, rtt);
            assert_eq!(projected, locked);
            projected
        };
        let single = record(ms(0), ms(2000));
        assert_eq!(single.round_basis_ms(), single.srtt_ms());
        // Shorter overlapping replies keep their timestamps and cannot
        // make this one physical interruption look persistent.
        for n in 1..=64 {
            let q = record(ms(n), ms(2000 - n));
            assert_eq!(q, single);
        }
        let high = record(ms(650), ms(650));
        assert_eq!(high.round_basis_ms(), 650.);
        let earlier = record(ms(680), ms(500));
        assert_eq!(earlier.round_basis_ms(), 500.);
        let delayed = record(ms(700), ms(800));
        assert_eq!(delayed, earlier);
        let next = record(ms(1500), ms(700));
        assert_eq!(next.round_basis_ms(), 500.);
        let back = record(ms(1550), ms(50));
        assert_eq!(back.round_basis_ms(), back.srtt_ms());
        let one = record(ms(3700), ms(2150));
        assert_eq!(one.round_basis_ms(), one.srtt_ms());
        let expired = record(ms(3701) + clock.max_age, ms(60));
        assert_eq!(expired, PeerTiming::new(60., 30.));
    }

    #[test]
    fn continuous_exchange_overlap_does_not_freeze_a_real_change() {
        let timing = PeerRoundTrip::for_test(40., 5.);
        let serial = PeerRoundTrip::for_test(40., 5.);
        let at = Instant::now();
        let rtt = Duration::from_millis(300);
        for round in 1..=12 {
            serial.record(rtt, at + rtt * round, PeerRoundTripSource::PathProof);
            for offset in 0..10 {
                timing.record(
                    rtt,
                    at + rtt * round + rtt * offset / 10,
                    PeerRoundTripSource::Heartbeat,
                );
            }
            assert_eq!(
                timing.timing_at(at + rtt * (round + 1)),
                serial.timing_at(at + rtt * (round + 1))
            );
        }
        let last = timing.last().unwrap();
        assert_eq!(last.source, PeerRoundTripSource::Heartbeat);
        assert!(timing.timing_at(last.observed_at).unwrap().srtt_ms() > 200.);
        timing.record(
            rtt,
            last.observed_at + timing.max_age + Duration::from_nanos(1),
            PeerRoundTripSource::PathProof,
        );
        assert_eq!(
            timing.timing_at(timing.last().unwrap().observed_at),
            Some(PeerTiming::new(300., 150.))
        );
    }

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
