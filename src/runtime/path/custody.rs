//! Custody of written bytes on one ordered carrier FIFO.
//!
//! An ordered carrier delivers its accepted bytes in order and repairs its own
//! losses, so whether an in-transit Original still needs an MPP copy is a fact
//! of that carrier, not of a Data ACK time threshold. A TCP carrier publishes
//! these facts from its peer-prefix proof tokens (one FIFO per carrier). A
//! QUIC send stream derives them from native acknowledgements of its own
//! stream (one FIFO per stream attachment).

use crate::model::timing::{
    OrderedCarrierCustody, ReliableDataAckGapTiming, ordered_custody_bulk_regime,
    ordered_custody_hold_until, ordered_custody_owns_repair,
};
use crate::protocol::{Frame, UnderlayProtocol};
use crate::scheduler::{PathSnapshot, TrafficClass};
use quinn::SendStreamCustody;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// A single queued repair evaluation. A timing estimate can postpone
/// speculative work. It cannot admit a frame, advance a Data ACK, or
/// change how an eligible writer compares an earlier copy.
#[derive(Clone, Copy)]
pub(in crate::runtime) struct QueuedRepair {
    lane: TrafficClass,
    at: Instant,
    bulk: bool,
    tcp_gap: Option<(ReliableDataAckGapTiming, Duration)>,
    retained_fallback: Option<Instant>,
    credit: bool,
}

impl QueuedRepair {
    pub(in crate::runtime) fn new(lane: TrafficClass, waiting: usize, at: Instant) -> Self {
        Self {
            lane,
            at,
            bulk: ordered_custody_bulk_regime(lane, waiting),
            tcp_gap: None,
            retained_fallback: None,
            credit: false,
        }
    }

    pub(in crate::runtime) fn with_credit(mut self, bytes: usize) -> Self {
        self.credit = bytes > 0;
        self
    }

    /// The original clock applies to delivery even during a final drain.
    /// Only the additional advancing-prefix refusal needs active credit.
    pub(in crate::runtime) fn with_fallback(mut self, fallback: Instant) -> Self {
        self.retained_fallback = Some(
            self.retained_fallback
                .map_or(fallback, |at| at.min(fallback)),
        );
        self
    }

    pub(in crate::runtime) fn credited(self, credit: usize, fallback: Instant) -> Self {
        self.with_credit(credit).with_fallback(fallback)
    }

    fn prefix_fallback(self) -> Option<Instant> {
        self.retained_fallback.filter(|_| self.bulk && self.credit)
    }

    /// The caller has an executable alternate for a reported gap. A tail,
    /// credit rescue or stalled transfer keeps all its existing authority.
    pub(in crate::runtime) fn priced_gap(
        mut self,
        timing: ReliableDataAckGapTiming,
        alternate: Duration,
        credit: usize,
    ) -> Self {
        if self.bulk && credit > 0 && self.at < timing.fallback_at {
            self.tcp_gap = Some((timing, alternate));
        }
        self
    }

    /// Reuse the retained TCP assignment interval. Building a new path
    /// snapshot here would sample another epoch under the Product lock.
    pub(in crate::runtime) fn interval(
        self,
        owner: UnderlayProtocol,
        snapshot: impl FnOnce(TrafficClass) -> Option<PathSnapshot>,
    ) -> Option<Duration> {
        if ordered_custody_owns_repair(owner) {
            return Some(crate::model::timing::reliable_data_retransmission_interval(
                Some(owner),
                snapshot(self.lane),
            ));
        }
        let (timing, _) = self.tcp_gap?;
        timing
            .fallback_at
            .checked_duration_since(timing.assignment_at)
    }

    /// A price for sending a new transaction includes every later byte.
    /// The retained original only waits for bytes through its own mark.
    /// A TCP receipt can defer the queue for one comparison, never extend
    /// the owner's original fallback or confer alternate admission.
    pub(in crate::runtime) fn hold_until(
        self,
        underlay: UnderlayProtocol,
        fifo: CarrierCustody,
        end: u64,
        claimed_at: Instant,
        interval: Duration,
    ) -> Option<Instant> {
        if underlay == UnderlayProtocol::Tcp {
            let (timing, alternate) = self.tcp_gap?;
            if claimed_at != timing.assignment_at || end == 0 || end > fifo.sent_bytes {
                return None;
            }
            if fifo.delivered_bytes >= end {
                return Some(timing.fallback_at);
            }
            if !fifo.sustained {
                return None;
            }
            return fifo.tcp_prefix_recheck(end, timing, interval, alternate, self.at);
        }
        let state =
            fifo.recovery_state(claimed_at, end, interval, self.at, self.prefix_fallback())?;
        let owner_interval = self
            .retained_fallback
            .map_or(interval, |at| at.saturating_duration_since(claimed_at));
        ordered_custody_hold_until(state, claimed_at, owner_interval, self.bulk, self.at)
    }
}

/// Position and clock are sampled together. Staging a later transaction
/// cannot invalidate service or silence of an earlier written mark.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::runtime) struct NativePrefix {
    at: Instant,
    written: u64,
    packetizing_at: Option<Instant>,
}

/// The ordered carrier's custody of written bytes. Recovery projects an
/// in-transit Original from these facts instead of reading cross-carrier
/// reordering as loss. Published before the first rate sample as well.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(in crate::runtime) struct CarrierCustody {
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
    /// Contiguous native receipt during this stream's current busy period.
    pub(in crate::runtime) native_prefix: Option<NativePrefix>,
    /// Backlog has lasted the sustained horizon since the last idle restart.
    pub(in crate::runtime) sustained: bool,
}

impl CarrierCustody {
    /// Resolve service of an outstanding mark once for both producers.
    /// A native loss and a contiguous prefix advance can coexist. Only
    /// the latter proves forward motion in the busy period. An ACK of
    /// disjoint bytes cannot restart service of the ordered prefix.
    pub(in crate::runtime) fn recovery_state(
        self,
        claim: Instant,
        end: u64,
        interval: Duration,
        now: Instant,
        active_fallback: Option<Instant>,
    ) -> Option<OrderedCarrierCustody> {
        if let (Some(prefix), Some(fallback)) = (self.native_prefix, active_fallback)
            && self.delivered_bytes < end
        {
            if end > prefix.written {
                return None;
            }
            let at = prefix.at;
            if at <= claim || at > now {
                return self.project(claim, end, interval, now);
            }
            let period = fallback.saturating_duration_since(claim);
            // An assignment can spend more than an owner interval waiting
            // for the shared packetizer. Give real receipts during that
            // service their own interval. After handoff respect the same
            // backstop as Delivered, plus any grace already earned.
            let origin = fallback.max(prefix.packetizing_at.unwrap_or(fallback));
            let until = at.min(origin).checked_add(period).unwrap_or(fallback);
            return Some(if now < until {
                OrderedCarrierCustody::Advancing { until }
            } else {
                OrderedCarrierCustody::Stalled
            });
        }
        self.project(claim, end, interval, now)
    }

    /// Avoid extracting unreported frames before a bulk fallback.
    /// A reported gap retains its independent earlier loss epoch.
    pub(in crate::runtime) fn unreported_bulk_deadline(
        timing: ReliableDataAckGapTiming,
        projected: Option<OrderedCarrierCustody>,
        waiting: usize,
        now: Instant,
    ) -> Instant {
        match projected {
            Some(OrderedCarrierCustody::Advancing { until }) => until,
            Some(OrderedCarrierCustody::Delivered) => {
                timing.custody_deadline(None, OrderedCarrierCustody::Delivered, false, now)
            }
            Some(OrderedCarrierCustody::Progressing { lapses_at, .. }) if waiting > 0 => {
                timing.fallback_at.min(lapses_at)
            }
            _ => timing.fallback_at,
        }
    }

    pub(in crate::runtime) fn outstanding_bytes(self) -> u64 {
        self.sent_bytes.saturating_sub(self.delivered_bytes)
    }

    /// One actual peer round on the current busy FIFO. A new busy origin
    /// has a progress time but no confirmed marker. Drained work cannot
    /// carry its queue delay over to a future opening.
    pub(super) fn busy_exchange_ms(self, since: Instant, now: Instant) -> Option<f64> {
        let (sent, received) = self.confirmed_marker_at.zip(self.progress_at)?;
        (self.outstanding_bytes() > 0 && sent < received && since <= received && received <= now)
            .then(|| received.duration_since(sent).as_secs_f64() * 1000.0)
    }

    /// Completion of `bytes` appended to this FIFO now: behind every byte it
    /// already holds, at its pace, and never sooner than one base round trip.
    /// `None` before the first pace sample.
    pub(in crate::runtime) fn append_completion(self, bytes: u64) -> Option<Duration> {
        let min_rtt = self.min_rtt?;
        if self.pace_bps <= 0.0 {
            return None;
        }
        let ahead = self.outstanding_bytes().saturating_add(bytes);
        Some(
            Duration::try_from_secs_f64(ahead as f64 * 8.0 / self.pace_bps)
                .ok()?
                .max(min_rtt),
        )
    }

    /// A new busy origin also has a progress time. Only a timed receipt
    /// inside the current busy period can witness ongoing service. Keep the
    /// repair exclusion on the same retransmission clock as ordinary custody.
    pub(in crate::runtime) fn has_tcp_progress(
        self,
        now: Instant,
        repair_interval: impl FnOnce() -> Duration,
    ) -> bool {
        self.delivered_bytes > 0
            && self.outstanding_bytes() > 0
            && self
                .confirmed_marker_at
                .zip(self.progress_at)
                .is_some_and(|(sent, seen)| sent < seen)
            && self.pace_bps.is_finite()
            && self.pace_bps > 0.0
            && self
                .native_repair_at
                .is_none_or(|at| now.saturating_duration_since(at) >= repair_interval())
    }

    /// A later TCP receipt ahead of this exact range discounts the suffix
    /// already queued *behind* it. Estimate time to confirm the range, which
    /// includes the return path. Never extrapolate this receipt across more
    /// than one measured round or beyond the original fallback.
    pub(in crate::runtime) fn tcp_prefix_recheck(
        self,
        fifo_end: u64,
        timing: crate::model::timing::ReliableDataAckGapTiming,
        interval: Duration,
        alternate: Duration,
        now: Instant,
    ) -> Option<Instant> {
        let progress = self.progress_at?;
        let rtt = self.min_rtt?;
        if self.delivered_bytes >= fifo_end
            || fifo_end >= self.sent_bytes
            || now >= timing.fallback_at
            || progress <= timing.assignment_at
            || progress > now
            || !self.has_tcp_progress(now, || interval)
        {
            return None;
        }
        let recheck = progress.checked_add(rtt)?.min(timing.fallback_at);
        if now >= recheck {
            return None;
        }
        let ahead = fifo_end - self.delivered_bytes;
        let drain = Duration::try_from_secs_f64(ahead as f64 * 8.0 / self.pace_bps).ok()?;
        let floor = rtt.saturating_sub(now.saturating_duration_since(timing.assignment_at));
        (drain.max(floor) <= alternate).then_some(recheck)
    }

    /// A reported, uncopied head can block a reader while earlier
    /// bytes on the same established QUIC stream are advancing.
    /// The extra one-way delay alone must pay for a complete alternate
    /// service opportunity. Do not infer queue debt from a high base RTT.
    pub(in crate::runtime) fn delayed_native_head(
        self,
        end: u64,
        timing: ReliableDataAckGapTiming,
        owner: PathSnapshot,
        alternate: Duration,
        due: Instant,
        now: Instant,
    ) -> Option<crate::model::timing::ReportedHeadRace> {
        use crate::model::timing::ReportedHeadRace;
        if owner.underlay != UnderlayProtocol::Udp
            || !owner.peer_timing().is_observed()
            || end <= self.delivered_bytes
            || end > self.sent_bytes
            || alternate.is_zero()
        {
            return None;
        }
        let base = self.min_rtt?;
        let current = Duration::try_from_secs_f64(owner.peer_timing().srtt_ms() / 1000.0).ok()?;
        if base.is_zero() || current.saturating_sub(base) / 2 <= alternate {
            return None;
        }
        let ready_at = timing.assignment_at.checked_add(base.max(alternate))?;
        let expires_at = due.min(timing.fallback_at).checked_sub(alternate)?;
        if now >= expires_at || ready_at >= expires_at {
            None
        } else if now < ready_at {
            Some(ReportedHeadRace::Pending { ready_at })
        } else {
            Some(ReportedHeadRace::Ready { expires_at })
        }
    }

    /// A native repair is a service risk for the marked FIFO, never an
    /// attribution of loss to a stream. Once its delivery is confirmed,
    /// its instance turns over, or the interval ends, the offer lapses.
    pub(in crate::runtime) fn repair_exposure(
        self,
        end: u64,
        interval: Duration,
        now: Instant,
    ) -> Option<Instant> {
        if end > self.sent_bytes || end <= self.delivered_bytes {
            return None;
        }
        let repair = self.native_repair_at.filter(|at| *at <= now)?;
        repair.checked_add(interval).filter(|at| *at > now)
    }

    /// Projects an Original claimed at `claimed_at` whose bytes end at FIFO
    /// position `fifo_end`. `interval` is the carrier's recovery interval
    /// (RFC 6298 RTO over its peer-prefix timing, or the QUIC PTO): silence
    /// that long while bytes are outstanding means the carrier no longer
    /// vouches for them, as a TCP sender restarts its RTO timer on every
    /// advancing ACK. `None` keeps legacy timing before the first timed receipt.
    pub(in crate::runtime) fn project(
        self,
        claimed_at: Instant,
        fifo_end: u64,
        interval: Duration,
        now: Instant,
    ) -> Option<OrderedCarrierCustody> {
        if self.delivered_bytes >= fifo_end
            || self.confirmed_marker_at.is_some_and(|at| at > claimed_at)
        {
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

/// Payload custody of one exclusive native FIFO (a QUIC send stream).
///
/// The writer stages StreamData payload as it enters the stream's next
/// transaction and records each written transaction's native end. Native
/// acknowledgement of a transaction's end then confirms its payload prefix.
/// Offsets differ between the two spaces (MPP framing and adapter headers
/// are native bytes only); transactions are the exact correspondence.
///
/// Unlike a TCP carrier, a stream pausing restarts no native window: the
/// congestion window and pacing belong to the connection, which the stream's
/// siblings keep busy, and the stream's pace is its share of that service.
/// Its busy periods are therefore sustained, and its pace is measured over
/// busy time only: a pause neither resets it nor counts as slow service.
#[derive(Debug, Default)]
pub(in crate::runtime) struct NativeFifoCustody {
    /// StreamData payload in the writer's current, not yet written transaction.
    staged: u64,
    /// Lifetime StreamData payload written to the native stream.
    sent: u64,
    /// Written transactions beyond the acknowledged prefix:
    /// (native end, payload end).
    written: VecDeque<(u64, u64)>,
    delivered: u64,
    /// Start of the current busy period (payload outstanding).
    busy_since: Option<Instant>,
    /// Latest confirmed progress.
    progress_at: Option<Instant>,
    /// Confirmed payload and elapsed time within this busy period.
    sample_bytes: u64,
    sample_busy: Duration,
    pace_bps: f64,
    /// Last native observation cached so lock-hierarchy-sensitive callers
    /// inside `ControllerActivationFence` can read custody without touching
    /// Quinn's `conn.state` mutex.
    observed: bool,
    last_acked_at: Option<Instant>,
    prefix_acked_at: Option<Instant>,
    packetizing_prefix_at: Option<Instant>,
    last_min_rtt: Option<Duration>,
    last_lost_at: Option<Instant>,
}

impl NativeFifoCustody {
    /// Payload position after every byte the writer has staged or written.
    /// A claim made inside the writer's imminent transaction ends at this
    /// position plus its own payload.
    pub(in crate::runtime) fn fifo_position(&self) -> u64 {
        self.sent.saturating_add(self.staged)
    }

    /// The writer added `frame` to its current transaction.
    pub(in crate::runtime) fn stage(&mut self, frame: &Frame, now: Instant) {
        let Frame::StreamData { payload, .. } = frame else {
            return;
        };
        self.begin_payload(now);
        self.staged = self.staged.saturating_add(payload.len() as u64);
    }

    /// `frames` were written and the stream's accepted end is now `native_end`.
    pub(in crate::runtime) fn record_written(
        &mut self,
        frames: &[Frame],
        native_end: u64,
        now: Instant,
    ) {
        let payload = frames
            .iter()
            .map(|frame| match frame {
                Frame::StreamData { payload, .. } => payload.len() as u64,
                _ => 0,
            })
            .sum::<u64>();
        if payload == 0 {
            return;
        }
        // A transaction written without staging is still FIFO payload.
        self.begin_payload(now);
        self.staged = self.staged.saturating_sub(payload);
        self.sent = self.sent.saturating_add(payload);
        self.written.push_back((native_end, self.sent));
    }

    fn begin_payload(&mut self, now: Instant) {
        if self.fifo_position() == self.delivered {
            // A completed rate survives an idle gap. Fragments of a
            // shorter sample cannot price a later burst on their own.
            self.sample_bytes = 0;
            self.sample_busy = Duration::ZERO;
            self.busy_since = Some(now);
        }
    }

    #[cfg(test)]
    fn observe(&mut self, native: SendStreamCustody) -> CarrierCustody {
        // Tests interested only in delivery assume complete packetization.
        self.observe_at_cursor(native, u64::MAX)
    }

    /// The cursor and acknowledgment come from a single native observation.
    pub(in crate::runtime) fn observe_at_cursor(
        &mut self,
        native: SendStreamCustody,
        first_unpacketized: u64,
    ) -> CarrierCustody {
        let delivery = native.delivery;
        let before = self.delivered;
        while let Some(&(native_end, payload_end)) = self.written.front() {
            if native_end > delivery.acked_end {
                break;
            }
            self.delivered = payload_end;
            self.written.pop_front();
        }
        let min_rtt = (!native.min_rtt.is_zero()).then_some(native.min_rtt);
        if self.delivered > before
            && let Some(acked_at) = delivery.acked_at
        {
            // Busy time since the previous confirmation, or since this busy
            // period began when the stream paused in between.
            if let Some(since) = self.progress_at.max(self.busy_since)
                && acked_at > since
            {
                self.sample_bytes += self.delivered - before;
                self.sample_busy += acked_at - since;
                if min_rtt.is_some_and(|min_rtt| self.sample_busy >= min_rtt) {
                    self.pace_bps = self.sample_bytes as f64 * 8.0 / self.sample_busy.as_secs_f64();
                    self.sample_bytes = 0;
                    self.sample_busy = Duration::ZERO;
                }
            }
            self.progress_at = self.progress_at.max(Some(acked_at));
        }
        if self.fifo_position() == self.delivered {
            self.busy_since = None;
        }
        // A later transaction queued behind a fully submitted head
        // cannot extend that head's recovery. A newly confirmed head
        // removes its witness, even if the FIFO remains busy.
        if self.delivered != before || self.written.is_empty() {
            self.packetizing_prefix_at = None;
        }
        if self
            .written
            .front()
            .is_some_and(|(end, _)| *end > first_unpacketized)
        {
            self.packetizing_prefix_at = self.packetizing_prefix_at.max(delivery.prefix_acked_at);
        }
        self.observed = true;
        self.prefix_acked_at = delivery.prefix_acked_at;
        self.last_acked_at = delivery.acked_at;
        self.last_min_rtt = min_rtt;
        self.last_lost_at = delivery.lost_at;
        self.snapshot()
    }

    /// Returns the most recently observed custody without querying Quinn
    /// `conn.state` (safe to call under `ControllerActivationFence` / Product locks).
    pub(in crate::runtime) fn cached_custody(&self) -> Option<CarrierCustody> {
        self.observed.then(|| self.snapshot())
    }

    /// Invalidates cached custody when the underlying native send stream or
    /// connection becomes unobservable / terminated so dead streams never
    /// masquerade as progressing custody in in-fence scheduling or recovery.
    pub(in crate::runtime) fn clear_observed(&mut self) {
        self.observed = false;
    }

    fn snapshot(&self) -> CarrierCustody {
        CarrierCustody {
            sent_bytes: self.fifo_position(),
            delivered_bytes: self.delivered,
            progress_at: self.last_acked_at.max(self.busy_since),
            confirmed_marker_at: None,
            pace_bps: self.pace_bps,
            min_rtt: self.last_min_rtt,
            native_repair_at: self.last_lost_at,
            native_prefix: self
                .prefix_acked_at
                .filter(|at| self.busy_since.is_some_and(|since| *at > since))
                .map(|at| NativePrefix {
                    at,
                    written: self.sent,
                    packetizing_at: self.packetizing_prefix_at,
                }),
            sustained: true,
        }
    }
}

#[cfg(test)]
#[path = "tests_custody.rs"]
mod tests;
