mod max_filter;

#[cfg(test)]
mod tests_ack_cleanup;
#[cfg(test)]
mod tests_acquisition;

use std::any::Any;
use std::collections::{BTreeMap, VecDeque};
use std::mem::size_of;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rand::{RngExt, SeedableRng};
use rand_pcg::Pcg32;

use crate::congestion::bbr3::max_filter::MaxFilter;
use crate::congestion::{
    BandwidthSample, Controller, ControllerFactory, ControllerMetrics, LostPacketOutcome,
    LostPacketTerminal, RecoveryTransactionId, SpaceId,
};
#[cfg(test)]
use crate::congestion::BASE_DATAGRAM_SIZE;
use crate::RttEstimator;
use crate::{Duration, Instant};

/// equivalent to BBR.MaxBwFilterLen <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.5.6>
const MAX_BW_FILTER_LEN: usize = 2;

/// equivalent to BBR.ExtraAckedFilterLen <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.11>
const EXTRA_ACKED_FILTER_LEN: usize = 10;

/// Before BBR has established a full pipe, retain ACK-aggregation evidence for one packet-timed
/// round so a smaller ACK in the same evidence round cannot erase an earlier aggregation peak.
const STARTUP_EXTRA_ACKED_FILTER_LEN: usize = 1;

/// Number of independent low-flight ACK-epoch observations retained for the
/// operational RTT. Three votes give a strict majority while bounding state.
const OPERATIONAL_RTT_FILTER_SAMPLES: usize = 3;

/// the minimum for the maximum datagram size <https://datatracker.ietf.org/doc/html/rfc9000#section-14>
const MIN_MAX_DATAGRAM_SIZE: u16 = 1200;

/// the maximum for the maximum datagram size <https://datatracker.ietf.org/doc/html/rfc9000#section-18.2>
const MAX_DATAGRAM_SIZE: u64 = 65527;

/// RFC 9002 Section 7.2 initial congestion window scaled to the active datagram size:
/// `min(10 * max_datagram_size, max(14720, 2 * max_datagram_size))`.
const fn rfc9002_initial_window(smss: u64) -> u64 {
    let two_smss = 2 * smss;
    let ten_smss = 10 * smss;
    let lower = if two_smss > 14_720 { two_smss } else { 14_720 };
    if ten_smss < lower {
        ten_smss
    } else {
        lower
    }
}

/// 64 KBytes in bytes
/// one of the default high values for `set_send_quantum`
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.6.3>
const HIGH_PACE_MAX_QUANTUM: u64 = 64 * 1024;

/// equivalent to BBR.StartupPacingGain: A constant specifying the minimum gain value for calculating the pacing rate that will allow
/// the sending rate to double each round (4 * ln(2) ~= 2.77)
/// BBRStartupPacingGain; used in Startup mode for BBR.pacing_gain. <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
const STARTUP_PACING_GAIN: f64 = 2.773;

/// default pacing gain is 1, when cruising, probing for RTT or refilling <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
const DEFAULT_PACING_GAIN: f64 = 1.0;

/// pacing gain when probing bandwidth down <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
const PROBE_BW_DOWN_PACING_GAIN: f64 = 0.9;

/// pacing gain when probing bandwidth up <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
const PROBE_BW_UP_PACING_GAIN: f64 = 1.25;

/// equivalent to BBR.PacingMarginPercent: The static discount factor of 1% used to scale BBR.bw to produce C.pacing_rate.
const PACING_MARGIN_PERCENT: f64 = 1.0;

/// equivalent to BBR.DefaultCwndGain: A constant specifying the minimum gain value that allows the sending rate to double each round (2) BBRStartupCwndGain.
/// Used by default in most phases for BBR.cwnd_gain.
const DEFAULT_CWND_GAIN: f64 = 2.0;

/// equivalent to BBR.DrainPacingGain: A constant specifying the pacing gain value used in Drain mode,
/// to attempt to drain the estimated queue at the bottleneck link in one round-trip or less.
/// As noted in BBRDrainPacingGain, any value at or below 1 / BBRStartupCwndGain = 1 / 2 = 0.5 will theoretically achieve this.
/// BBR uses the value 0.5, which has been shown to offer good performance when compared with other alternatives.
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.4>
/// <https://github.com/google/bbr/blob/master/Documentation/startup/gain/analysis/bbr_drain_gain.pdf>
const DRAIN_PACING_GAIN: f64 = 1.0 / DEFAULT_CWND_GAIN;

/// cwnd gain used when probing up <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
const PROBE_BW_UP_CWND_GAIN: f64 = 2.25;

/// cwnd gain used when probing RTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
const PROBE_RTT_CWND_GAIN: f64 = 0.5;

/// equivalent to BBR.ProbeRTTDuration: A constant specifying the minimum duration for which ProbeRTT state holds C.inflight to BBR.MinPipeCwnd or fewer packets: 200 ms.
const PROBE_RTT_DURATION_MS: u64 = 200;

/// equivalent to BBR.ProbeRTTInterval: A constant specifying the minimum time interval between ProbeRTT states: 5 secs.
const PROBE_RTT_INTERVAL_SEC: u64 = 5;

/// equivalent to BBR.LossThresh: A constant specifying the maximum tolerated per-round-trip packet loss rate when probing for bandwidth (the default is 2%).
const LOSS_THRESH: f64 = 0.02;

/// MPTUNNEL's explicit compensated-loss burst envelope, in packet-timed operating rounds. Three
/// nominal rounds is the product risk policy: at `p0 = 10%`, at most `0.3 * E` lost-byte
/// displacement can be carried between classification boundaries. It bounds authorized burst
/// placement, not response time. This is not a BBR draft constant and does not affect the generic
/// zero-compensation controller.
const COMPENSATED_LOSS_BURST_ROUNDS: f64 = 3.0;

/// equivalent to BBR.Beta: A constant specifying the default multiplicative decrease to make upon each round trip during which the connection detects packet loss (the value is 0.7).
const BETA: f64 = 0.7;

/// equivalent to BBR.Headroom: A constant specifying the multiplicative factor to apply to BBR.inflight_longterm when calculating
/// a volume of free headroom to try to leave unused in the path
/// (e.g. free space in the bottleneck buffer or free time slots in the bottleneck link) that can be used by cross traffic (the value is 0.15).
const HEADROOM: f64 = 0.15;

/// equivalent to BBR.MinRTTFilterLen: A constant specifying the length of the BBR.min_rtt min filter window, BBR.MinRTTFilterLen is 10 secs.
const MIN_RTT_FILTER_LEN: u64 = 10;

/// multiplier used to check growth when validating if the full bandwidth has been reached
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.2-6>
const FULL_BW_GROWTH: f64 = 1.25;

/// maximum number of rounds needed before we consider that the pipe is full <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.2-6>
const MAX_FULL_BW_COUNT: u64 = 3;

/// equivalent to BBRStartupFullLossCnt: the minimum number of discontiguous loss
/// events observed within a single round trip before the STARTUP high-loss
/// estimator is allowed to exit STARTUP.
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.1.3>
const STARTUP_FULL_LOSS_CNT: u64 = 6;

/// when setting `bw_probe_up_rounds` when raising our inflight long term slope we don't go above this
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
const MAX_LONG_TERM_PROBE_UP_ROUNDS: u32 = 30;

/// equivalent to T_reno_bound: the two candidate values for the round-trip bound used when
/// deciding to coexist with Reno / CUBIC. The spec picks randomly between them
/// (`T_reno_bound = pick_randomly_either({62, 63})`) for better mixing and fairness
/// convergence <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.3.8.2>
const RENO_ROUNDS_BOUNDS: [u64; 2] = [62, 63];

/// Keep the original scan for small flights, where its simple contiguous pass is cheap. Once a
/// store crosses this physical-record threshold, ACK retirement switches to packed epochs.
const PACKET_EPOCH_UPGRADE_RECORDS: usize = 256;
/// A byte epoch cannot distinguish a tombstone after a full wrap. Sweep before the same tag can
/// be reused; 128 leaves a full half-range of separation for every logically dead tag.
const PACKET_EPOCH_SWEEP_INTERVAL: u16 = 128;
/// Bound interior tombstones to less than one eighth of each packet-number-space deque.
const PACKET_EPOCH_DEAD_DENOMINATOR: usize = 8;

/// minimum amount of time to wait before probing again <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-5>
const MIN_PROBE_WAIT_MS: u64 = 2000;

/// when waiting before probing again we add up to one second of added wait time
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-5>
const MAX_ADDED_PROBE_WAIT_MS: u64 = 1000;

/// Substates when probing bandwidth
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3>
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ProbeBwSubstate {
    /// Deceleration: sends slower than delivery rate to reduce queue
    /// equivalent to ProbeBW_DOWN <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.1>
    Down,

    /// Cruising: sends at delivery rate to maintain high utilization
    /// equivalent to ProbeBW_CRUISE <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.2>
    Cruise,

    /// Refill: sends at BBR.bw for one RTT to fill pipe before probing up
    /// equivalent to ProbeBW_REFILL <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.3>
    Refill,

    /// Acceleration: sends faster than delivery rate to probe for more bandwidth
    /// equivalent to ProbeBW_UP <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.4>
    Up,
}

/// What the current full-pipe search has established about Data service.
/// A bandwidth baseline measured only on handshake traffic cannot price
/// the first flight of a new application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupPace {
    Initial,
    Measured,
    Probing,
}

/// State Machine description from BBR3
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3>
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum BbrState {
    /// Initial state: rapidly probes for bandwidth using high pacing_gain
    /// equivalent to Startup <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1>
    Startup,

    /// Drains queue created during Startup by using low pacing_gain (< 1.0)
    /// equivalent to Drain <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.2>
    Drain,

    /// Steady-state phase that cycles through bandwidth probing tactics
    /// equivalent to ProbeBW states <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3>
    ProbeBw(ProbeBwSubstate),

    /// Temporarily reduces inflight to measure true min_rtt
    /// equivalent to ProbeRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4>
    ProbeRtt,
}

/// Ack phases used during ProbeBW states
/// equivalent to BBR.ack_phase states <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6>
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum AckPhase {
    /// Not probing bandwidth and not receiving probe feedback (`ACKS_INIT`).
    Init,
    /// equivalent to ACKS_PROBE_STARTING
    ProbeStarting,
    /// equivalent to ACKS_PROBE_STOPPING
    ProbeStopping,
    /// equivalent to ACKS_REFILLING
    Refilling,
    /// equivalent to ACKS_PROBE_FEEDBACK
    ProbeFeedback,
}

/// Why a completed ProbeBW_UP is waiting to advance the max-bandwidth epoch.
/// A loss-tagged edge can be cancelled if that exact recovery transaction is
/// proven spurious before a normal round consumes it.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum MaxBwAdvanceSource {
    ProbeUp,
    Loss(RecoveryTransactionId),
}

/// Description of a packet for the purposes of analysis through BBR3
/// all volumes of data use bytes, all rates of data use bytes/sec
/// equivalent to P <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-4.1.2.1.2>
#[derive(Debug, Clone, Copy)]
struct BbrPacket {
    /// equivalent to P.delivered: C.delivered when the packet was sent from transport connection C.
    delivered: u64,
    /// equivalent to P.delivered_time: C.delivered_time when the packet was sent.
    delivered_time: Instant,
    /// equivalent to P.first_send_time: C.first_send_time when the packet was sent.
    first_send_time: Instant,
    /// equivalent to P.send_time: The pacing departure time selected when the packet was scheduled to be sent.
    send_time: Instant,
    /// equivalent to P.is_app_limited: true if C.app_limited was non-zero when the packet was sent, else false.
    is_app_limited: bool,
    /// Whether this packet is the one zero-flight sentinel for an initial/idle
    /// flight, or was sent after ProbeRTT armed its queue-drained hold.
    is_operational_rtt_evidence: bool,
    /// equivalent to P.tx_in_flight: C.inflight immediately after the transmission of packet P.
    tx_in_flight: u64,
    /// packet number from the connection, unique only within `space`
    packet_number: u64,
    /// packet number space the packet was sent in; each space numbers independently from zero, so
    /// `packet_number` only identifies a packet together with this
    space: SpaceId,
    /// packet size in bytes
    size: u16,
    /// equivalent to P.lost: C.lost when the packet was sent
    lost: u64,
    /// used to flag acknowledgement within our VecDeque, a packet can be flagged lost after having been flagged acknowledged
    /// hence the necessity of this flag being set before we remove it from packets.
    acknowledged: bool,
    /// Small mode uses 0/1 as the original stale flag. Packed mode uses this same byte as the ACK
    /// epoch tag, preserving the packet record's size.
    stale: u8,
    /// Logically absent after terminal loss; interior storage is compacted at loss-batch end.
    /// Unlike `stale`, this snapshot must not supply same-ACK ECN or other feedback evidence.
    retired: bool,
    /// Source delivery round, retained for bandwidth-sample provenance.
    round_count: u64,
}

/// Paired cumulative counters from the earliest-sent packet declared lost in the current loss
/// round. Keeping the counters paired with one packet makes the round's final `delivered` and
/// `lost` deltas cover one exact send-to-boundary interval, even when Quinn reports losses from
/// different packet-number spaces in separate batches.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct LossRoundEvidenceAnchor {
    send_time: Instant,
    delivered: u64,
    lost: u64,
}

#[derive(Debug, Clone, Copy)]
struct LossBudgetState {
    balance: f64,
    capacity: f64,
}

/// One actual packet-loss declaration retained long enough to classify it exactly once. The same
/// record is referenced by the open BBR loss round and by the bounded compensated-loss journal, so
/// persistent/unknown raw authority and late-ACK proof cannot disagree about cohort ownership.
#[derive(Debug, Clone)]
struct LossBudgetRecord {
    id: u64,
    transaction: Option<RecoveryTransactionId>,
    bytes: u64,
    space: SpaceId,
    packet_number: u64,
    send_time: Option<Instant>,
    delivered: u64,
    lost: u64,
    tx_in_flight: u64,
    exempt: bool,
    budget_consumed: bool,
    /// Native packet proof, independent of whether its whole episode can be undone.
    late_ack_pending: bool,
    loss_round_open: bool,
    raw_explicit: bool,
    raw_unknown: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum LossBudgetExemption {
    Spurious,
    Unknown,
    Explicit,
}

/// One immutable packet-timed classification tuple. Finalized chronological prefixes are folded
/// into the replay checkpoint while later loss classes can still change.
#[derive(Debug, Clone)]
struct LossBudgetEpoch {
    delivered: u64,
    anonymous_lost: u64,
    record_ids: Vec<u64>,
    is_app_limited: bool,
}

#[derive(Debug, Default)]
struct LossBudgetEpochQueue {
    epochs: VecDeque<LossBudgetEpoch>,
    record_id_capacity_bytes: usize,
}

impl LossBudgetEpochQueue {
    fn new() -> Self {
        Self::default()
    }

    fn clear(&mut self) {
        self.epochs.clear();
        self.record_id_capacity_bytes = 0;
    }

    fn push_back(&mut self, epoch: LossBudgetEpoch) {
        let id_cap_bytes = epoch
            .record_ids
            .capacity()
            .saturating_mul(size_of::<u64>());
        self.epochs.push_back(epoch);
        self.record_id_capacity_bytes = self
            .record_id_capacity_bytes
            .saturating_add(id_cap_bytes);
    }

    fn pop_front(&mut self) -> Option<LossBudgetEpoch> {
        let epoch = self.epochs.pop_front()?;
        let id_cap_bytes = epoch
            .record_ids
            .capacity()
            .saturating_mul(size_of::<u64>());
        self.record_id_capacity_bytes = self
            .record_id_capacity_bytes
            .saturating_sub(id_cap_bytes);
        Some(epoch)
    }

    fn try_reserve_exact(
        &mut self,
        additional: usize,
    ) -> Result<(), std::collections::TryReserveError> {
        self.epochs.try_reserve_exact(additional)
    }

    fn record_id_capacity_bytes(&self) -> usize {
        self.record_id_capacity_bytes
    }
}

impl Clone for LossBudgetEpochQueue {
    fn clone(&self) -> Self {
        let epochs = self.epochs.clone();
        let record_id_capacity_bytes = epochs.iter().fold(0usize, |total, epoch| {
            total.saturating_add(
                epoch
                    .record_ids
                    .capacity()
                    .saturating_mul(size_of::<u64>()),
            )
        });
        Self {
            epochs,
            record_id_capacity_bytes,
        }
    }
}

impl std::ops::Deref for LossBudgetEpochQueue {
    type Target = VecDeque<LossBudgetEpoch>;

    fn deref(&self) -> &Self::Target {
        &self.epochs
    }
}

impl<'a> IntoIterator for &'a LossBudgetEpochQueue {
    type Item = &'a LossBudgetEpoch;
    type IntoIter = std::collections::vec_deque::Iter<'a, LossBudgetEpoch>;

    fn into_iter(self) -> Self::IntoIter {
        self.epochs.iter()
    }
}

/// Description of a per-ack rate sample state that will allow us to determine a short term evolution of the connection
/// equivalent to RS <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.2>
#[derive(Debug, Clone, Copy)]
struct BbrRateSample {
    /// equivalent to RS.delivery_rate: The delivery rate (aka bandwidth) sample obtained from the packet that has just been ACKed.
    delivery_rate: f64,
    /// equivalent to RS.is_app_limited: The P.is_app_limited from the most recent packet
    ///    delivered; indicates whether the rate sample is application-limited.
    is_app_limited: bool,
    /// equivalent to RS.interval: The length of the sampling interval.
    interval: Duration,
    /// equivalent to RS.delivered: The volume of data delivered between the transmission of the packet that has just been ACKed and the current time.
    delivered: u64,
    /// equivalent to RS.prior_delivered: The P.delivered count from the most recent packet delivered.
    prior_delivered: u64,
    /// equivalent to RS.send_elapsed: Send time interval calculated from the most recent
    ///    packet delivered (see the "Send Rate" section above).
    send_elapsed: Duration,
    /// equivalent to RS.ack_elapsed: ACK time interval calculated from the most recent
    ///    packet delivered (see the "ACK Rate" section above).
    ack_elapsed: Duration,
    /// equivalent to RS.rtt: The RTT sample calculated based on the most recently-sent packet of the packets that have just been ACKed.
    rtt: Duration,
    /// equivalent to RS.tx_in_flight: C.inflight at the time of the transmission of the packet that has just been ACKed
    /// (the most recently sent packet among packets ACKed by the ACK that was just received).
    tx_in_flight: u64,
    /// equivalent to RS.newly_acked: The volume of data in bytes cumulatively or selectively acknowledged upon the ACK that was just received.
    newly_acked: u64,
    /// equivalent to RS.lost: The volume of data in bytes that was declared lost between the transmission
    /// and acknowledgment of the packet that has just been ACKed (the most recently sent packet among packets ACKed by the ACK that was just received).
    lost: u64,
    /// equivalent to RS.last_end_seq
    last_end_seq: u64,
    /// represents the last packet that was used in the generation of this rate sample
    last_packet: BbrPacket,
}

/// Provisional operational-delay vote accumulated across one real ACK epoch.
/// The ACK-local newest eligible packet is selected independently of the rate
/// sample, because a newer ineligible packet may share the same ACK.
#[derive(Debug, Clone, Copy)]
struct OperationalRttAckSample {
    send_time: Instant,
    space: SpaceId,
    packet_number: u64,
    rtt: Duration,
}

/// Experimental! Use at your own risk.
///
/// Aims for reduced buffer bloat and improved performance over high bandwidth-delay product networks.
/// Based on <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html>
/// equivalent to a combination of BBR and C states
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.4>
/// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.1>
#[derive(Debug, Clone)]
pub struct Bbr3 {
    /// equivalent to C.SMSS The Sender Maximum Send Size in bytes. <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.1>
    /// <https://www.rfc-editor.org/rfc/rfc9000#name-datagram-size>
    smss: u64,
    /// equivalent to C.InitialCwnd: The initial congestion window set by the transport protocol implementation for the connection at initialization time.
    initial_cwnd: u64,
    /// True when the caller explicitly fixed `initial_window` via `Bbr3Config::initial_window`,
    /// disabling automatic RFC 9002 §7.2 MTU scaling on `on_mtu_update`.
    explicit_initial_window: bool,
    /// Optional sender-local startup target window floor configured via `initial_window_and_pacing_rate`.
    startup_target_window: Option<u64>,
    /// equivalent to C.delivered: The total amount of data delivered so far over the lifetime of the transport connection C.
    /// This MUST NOT include pure ACK packets. It SHOULD include spurious retransmissions that have been acknowledged as delivered.
    delivered: u64,
    /// equivalent to C.inflight: The connection's best estimate of the number of bytes outstanding in the network.
    /// This includes the number of bytes that have been sent and have not been acknowledged or marked as lost since their last transmission
    /// (e.g. "pipe" from RFC6675 or "bytes_in_flight" from RFC9002). This MUST NOT include pure ACK packets.
    inflight: u64,
    /// equivalent to C.is_cwnd_limited: True if the connection has fully utilized C.cwnd at any point in the last packet-timed round trip.
    /// Transport-provided (via `on_cwnd_limited`); snapshotted from `cwnd_limited_this_round` at each round boundary.
    is_cwnd_limited: bool,
    /// ORs every cwnd-blocked send in the current round; snapshotted into `is_cwnd_limited` and cleared when the round advances.
    cwnd_limited_this_round: bool,
    /// equivalent to BBR.cycle_count: The virtual time used by the BBR.max_bw filter window.
    /// since the BBR.max_bw_filter only needs to track samples from two time slots: the previous ProbeBW cycle and the current ProbeBW cycle.
    cycle_count: u64,
    /// A completed ProbeBW_UP whose max-bandwidth epoch boundary has not yet been observed by a
    /// normal, non-application-limited ProbeBW round.
    max_bw_advance_pending: Option<MaxBwAdvanceSource>,
    /// equivalent to C.cwnd: The transport sender's congestion window. When transmitting data, the sending connection ensures that C.inflight does not exceed C.cwnd.
    cwnd: u64,
    /// equivalent to C.pacing_rate: The current pacing rate for a BBR flow, which controls inter-packet spacing.
    pacing_rate: f64,
    /// equivalent to C.send_quantum: The maximum size of a data aggregate scheduled and transmitted together as a unit, e.g., to amortize per-packet transmission overheads.
    send_quantum: u64,
    /// equivalent to BBR.pacing_gain: The dynamic gain factor used to scale BBR.bw to produce C.pacing_rate.
    pacing_gain: f64,
    /// default pacing gain is 1, when cruising, probing for RTT or refilling <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    default_pacing_gain: f64,
    /// pacing gain when probing bandwidth down <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    probe_bw_down_pacing_gain: f64,
    /// pacing gain when probing bandwidth up <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    probe_bw_up_pacing_gain: f64,
    /// equivalent to BBR.StartupPacingGain: A constant specifying the minimum gain value for calculating the pacing rate that will allow
    /// the sending rate to double each round (4 * ln(2) ~= 2.77)
    /// BBRStartupPacingGain; used in Startup mode for BBR.pacing_gain. <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    startup_pacing_gain: f64,
    /// equivalent to BBR.DrainPacingGain: A constant specifying the pacing gain value used in Drain mode,
    /// to attempt to drain the estimated queue at the bottleneck link in one round-trip or less.
    /// As noted in BBRDrainPacingGain, any value at or below 1 / BBRStartupCwndGain = 1 / 2 = 0.5 will theoretically achieve this.
    /// BBR uses the value 0.5, which has been shown to offer good performance when compared with other alternatives.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    drain_pacing_gain: f64,
    /// equivalent to BBR.PacingMarginPercent: The static discount factor of 1% used to scale BBR.bw to produce C.pacing_rate.
    pacing_margin_percent: f64,
    /// equivalent to BBR.cwnd_gain: The dynamic gain factor used to scale the estimated BDP to produce a congestion window (C.cwnd).
    cwnd_gain: f64,
    /// equivalent to BBR.DefaultCwndGain: A constant specifying the minimum gain value that allows the sending rate to double each round (2) BBRStartupCwndGain.
    /// Used by default in most phases for BBR.cwnd_gain.
    default_cwnd_gain: f64,
    /// used to generate random numbers when deciding how long to wait before probing again
    /// using Pcg32 as it's a fast general purpose random number generator and fits our purpose here
    /// these numbers will not be security critical as they're only used to decide when to probe the connection next.
    probe_rng: Pcg32,
    /// cwnd gain used when probing up <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    probe_bw_up_cwnd_gain: f64,
    /// cwnd gain used when probing RTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.1>
    probe_rtt_cwnd_gain: f64,
    /// equivalent to BBR.state: The current state of a BBR flow in the BBR state machine. <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-3.3>
    state: BbrState,
    /// equivalent to BBR.undo_state: a loss-induced state transition to undo if the
    /// current recovery episode is later declared spurious.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-2.15>
    undo_state: Option<BbrState>,
    /// Monotonic identity of the current RFC 9002 recovery episode.
    recovery_transaction: Option<RecoveryTransactionId>,
    /// Cloned migration candidates share the allocator, not mutable model
    /// state. Rollback must not reuse an identity issued by a discarded copy.
    recovery_transaction_sequence: Arc<AtomicU64>,
    /// Transaction that exclusively owns the current loss-undo snapshot.
    undo_transaction: Option<RecoveryTransactionId>,
    /// equivalent to BBR.round_count: Count of packet-timed round trips elapsed so far.
    round_count: u64,
    /// equivalent to BBR.round_start: A boolean that BBR sets to true once per packet-timed round trip, on ACKs that advance BBR.round_count.
    round_start: bool,
    /// equivalent to BBR.next_round_delivered: P.delivered value denoting the end of a packet-timed round trip.
    next_round_delivered: u64,
    /// equivalent to BBR.idle_restart: A boolean that is true if and only if a connection is restarting after being idle.
    idle_restart: bool,
    /// equivalent to BBR.MinPipeCwnd: The minimal C.cwnd value BBR targets, to allow pipelining with endpoints that follow an "ACK every other packet" delayed-ACK policy: 4 * C.SMSS.
    min_pipe_cwnd: u64,
    /// equivalent to BBR.max_bw: The windowed maximum recent bandwidth sample, obtained using the BBR delivery rate sampling algorithm in
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-4.1>,
    /// measured during the current or previous bandwidth probing cycle (or during Startup, if the flow is still in that state). (Part of the long-term model.)
    max_bw: f64,
    /// equivalent to BBR.bw_shortterm: The short-term maximum sending bandwidth that the algorithm estimates is safe for matching the current network path delivery rate,
    /// based on any loss signals in the current bandwidth probing cycle. This is generally lower than max_bw. (Part of the short-term model.)
    bw_shortterm: f64,
    /// equivalent to BBR.undo_bw_shortterm: The short-term maximum sending bandwidth that the algorithm estimates is safe for matching the current network path delivery rate,
    /// based on any loss signals in the current bandwidth probing cycle. This is generally lower than max_bw. (Part of the short-term model.)
    /// saved state in case a loss episode is later declared spurious
    undo_bw_shortterm: f64,
    /// equivalent to BBR.bw: The maximum sending bandwidth that the algorithm estimates is appropriate for matching the current network path delivery rate,
    /// given all available signals in the model, at any time scale. It is the min() of max_bw and bw_shortterm.
    bw: f64,
    /// equivalent to BBR.min_rtt: The windowed minimum round-trip time sample measured over the last BBR.MinRTTFilterLen = 10 seconds.
    /// This attempts to estimate the two-way propagation delay of the network path when all connections sharing a bottleneck are using BBR,
    /// but also allows BBR to estimate the value required for a BBR.bdp estimate that allows full throughput if there are legacy loss-based Reno or CUBIC flows sharing the bottleneck.
    min_rtt: Duration,
    /// equivalent to BBR.bdp: The estimate of the network path's BDP (Bandwidth-Delay Product), computed as: BBR.bdp = BBR.bw * BBR.min_rtt.
    bdp: u64,
    /// equivalent to BBR.extra_acked: A volume of data that is the estimate of the recent degree of aggregation in the network path.
    extra_acked: u64,
    /// equivalent to BBR.offload_budget: The estimate of the minimum volume of data necessary to achieve full throughput when using sender
    /// (TSO/GSO) and receiver (LRO, GRO) host offload mechanisms.
    offload_budget: u64,
    /// equivalent to BBR.max_inflight: The estimate of C.inflight required to fully utilize the bottleneck bandwidth available to the flow,
    /// based on the BDP estimate (BBR.bdp), the aggregation estimate (BBR.extra_acked), the offload budget (BBR.offload_budget), and BBR.MinPipeCwnd.
    max_inflight: u64,
    /// equivalent to BBR.inflight_longterm: The long-term maximum inflight that the algorithm estimates will produce acceptable queue pressure,
    /// based on signals in the current or previous bandwidth probing cycle, as measured by loss. That is, if a flow is probing for bandwidth,
    /// and observes that sending a particular inflight causes a loss rate higher than the loss rate threshold,
    /// it sets inflight_longterm to that volume of data. (Part of the long-term model.)
    inflight_longterm: u64,
    /// equivalent to BBR.inflight_longterm: The long-term maximum inflight that the algorithm estimates will produce acceptable queue pressure,
    /// based on signals in the current or previous bandwidth probing cycle, as measured by loss. That is, if a flow is probing for bandwidth,
    /// and observes that sending a particular inflight causes a loss rate higher than the loss rate threshold,
    /// it sets inflight_longterm to that volume of data. (Part of the long-term model.)
    /// saved state in case a loss episode is later declared spurious
    undo_inflight_longterm: u64,
    /// equivalent to BBR.inflight_shortterm: Analogous to BBR.bw_shortterm,
    /// the short-term maximum inflight that the algorithm estimates is safe for matching the current network path delivery process,
    /// based on any loss signals in the current bandwidth probing cycle. This is generally lower than max_inflight or inflight_longterm. (Part of the short-term model.)
    inflight_shortterm: u64,
    /// equivalent to BBR.undo_inflight_shortterm: Analogous to BBR.bw_shortterm,
    /// the short-term maximum inflight that the algorithm estimates is safe for matching the current network path delivery process,
    /// based on any loss signals in the current bandwidth probing cycle. This is generally lower than max_inflight or inflight_longterm. (Part of the short-term model.)
    /// saved state in case a loss episode is later declared spurious
    undo_inflight_shortterm: u64,
    /// equivalent to BBR.bw_latest: a 1-round-trip max of delivered bandwidth (RS.delivery_rate).
    bw_latest: f64,
    /// equivalent to BBR.inflight_latest: a 1-round-trip max of delivered volume of data (RS.delivered).
    inflight_latest: u64,
    /// equivalent to BBR.max_bw_filter: A windowed max filter for RS.delivery_rate samples, for estimating BBR.max_bw.
    max_bw_filter: MaxFilter,
    /// equivalent to BBR.extra_acked_interval_start: The start of the time interval for estimating the excess amount of data acknowledged due to aggregation effects.
    extra_acked_interval_start: Option<Instant>,
    /// equivalent to BBR.extra_acked_delivered: The volume of data marked as delivered since BBR.extra_acked_interval_start.
    extra_acked_delivered: u64,
    /// equivalent to BBR.extra_acked_filter: A windowed max filter for tracking the degree of aggregation in the path.
    extra_acked_filter: MaxFilter,
    /// equivalent to BBR.full_bw_reached: A boolean that records whether BBR estimates that it has ever fully utilized its available bandwidth over the lifetime of the connection.
    full_bw_reached: bool,
    /// equivalent to BBR.full_bw_now: A boolean that records whether BBR estimates that it has fully utilized its available bandwidth since it most recetly started looking.
    full_bw_now: bool,
    /// equivalent to BBR.full_bw: A recent baseline BBR.max_bw to estimate if BBR has "filled the pipe" in Startup.
    full_bw: f64,
    /// equivalent to BBR.full_bw_count: The number of non-app-limited round trips without large increases in BBR.full_bw.
    full_bw_count: u64,
    startup_pace: StartupPace,
    /// equivalent to BBR.min_rtt_stamp: The wall clock time at which the current BBR.min_rtt sample was obtained.
    min_rtt_stamp: Option<Instant>,
    /// Robust experienced delay used to provision ordinary flight. Raw
    /// `min_rtt` remains the propagation estimate used by ProbeRTT.
    inflight_rtt: Duration,
    /// Recent independent low-flight ACK-epoch votes.
    inflight_rtt_filter: VecDeque<Duration>,
    /// Newest eligible packet observed in the ACK currently being accumulated.
    inflight_rtt_ack_epoch: Option<OperationalRttAckSample>,
    /// equivalent to BBR.ProbeRTTDuration: A constant specifying the minimum duration for which ProbeRTT state holds C.inflight to BBR.MinPipeCwnd or fewer packets: 200 ms.
    probe_rtt_duration: Duration,
    /// equivalent to BBR.ProbeRTTInterval: A constant specifying the minimum time interval between ProbeRTT states: 5 secs.
    probe_rtt_interval: Duration,
    /// equivalent to BBR.probe_rtt_min_delay: The minimum RTT sample recorded in the last ProbeRTTInterval.
    probe_rtt_min_delay: Duration,
    /// equivalent to BBR.probe_rtt_min_stamp: The wall clock time at which the current BBR.probe_rtt_min_delay sample was obtained.
    probe_rtt_min_stamp: Option<Instant>,
    /// equivalent to BBR.probe_rtt_expired: A boolean recording whether the BBR.probe_rtt_min_delay has expired and
    /// is due for a refresh with an application idle period or a transition into ProbeRTT state.
    probe_rtt_expired: bool,
    /// equivalent to C.delivered_time: The wall clock time when C.delivered was last updated. <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-4.1.1.2.1>
    delivered_time: Option<Instant>,
    /// equivalent to C.first_send_time: If packets are in flight, then this holds the send time of the packet that was most recently marked as delivered.
    /// Else, if the connection was recently idle, then this holds the send time of most recently sent packet.
    first_send_time: Option<Instant>,
    /// equivalent to C.app_limited: marks the application-limited phase, or 0 if the connection is
    /// not currently application-limited. A byte index into the delivery stream, so a packet sent
    /// after the marker was taken is recognisable by its `P.delivered` exceeding it.
    app_limited: u64,
    /// equivalent to C.lost: the number of bytes that have been lost during the lifetime of this connection
    lost: u64,
    /// collection of packets in flight or just acknowledged / lost, one queue per packet number
    /// space indexed by `SpaceId as usize`. Packet numbers are only unique and only monotonic
    /// within a space, so the queues must be kept separate for the ordered lookups below to hold.
    packets: [VecDeque<BbrPacket>; 3],
    /// Spaces containing interior loss tombstones awaiting the existing batch-end callback.
    packet_retirement_pending: [bool; 3],
    /// Large-flight ACK snapshot lifetime. `epoch` is global across all packet-number spaces;
    /// tags equal to `epoch` or `epoch + 1` remain visible for ECN and current-ACK processing.
    packet_epochs_enabled: bool,
    packet_epoch: u8,
    packet_epoch_since_sweep: u16,
    packet_epoch_current: [usize; 3],
    packet_epoch_previous: [usize; 3],
    packet_epoch_dead: [usize; 3],
    #[cfg(test)]
    packet_epochs_disabled_for_test: bool,
    #[cfg(test)]
    packet_cleanup_reference_visits: usize,
    #[cfg(test)]
    packet_epoch_cleanup_visits: usize,
    #[cfg(test)]
    packet_epoch_migration_visits: usize,
    /// equivalent to RS: Per-ACK Rate Sample State <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.2>
    rs: Option<BbrRateSample>,
    /// True while per-packet delivery callbacks are accumulating the rate sample for one ACK.
    /// The completed sample remains in `rs` after `on_end_acks` because Quinn performs loss
    /// detection after ending the ACK batch; the first packet callback of the next ACK replaces it.
    ack_epoch_open: bool,
    /// Immutable provenance of the most recently completed delivery-rate sample.
    /// Post-ACK loss processing may mutate `rs`, so external consumers must use
    /// this separately retained record.
    latest_completed_bandwidth_sample: Option<BandwidthSample>,
    /// equivalent to BBR.rounds_since_bw_probe: rounds since last bw probe state.
    rounds_since_bw_probe: u64,
    /// equivalent to BBR.bw_probe_wait: random wait time before entering probing state again
    bw_probe_wait: Duration,
    /// equivalent to BBR.bw_probe_up_rounds: number of rounds that have been executed in probe up state
    bw_probe_up_rounds: u32,
    /// equivalent to BBR.bw_probe_up_acks: volume of data in bytes that has been acknowledged during probe up state
    bw_probe_up_acks: u64,
    /// equivalent to BBR.probe_up_cnt: count of the number of times we've grown the cwnd during probe up state
    probe_up_cnt: u64,
    /// equivalent to BBR.cycle_stamp: timestamp when we start probing down state
    cycle_stamp: Option<Instant>,
    /// equivalent to BBR.ack_phase: ACK phase during probing states
    ack_phase: AckPhase,
    /// equivalent to BBR.bw_probe_samples: <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2>
    bw_probe_samples: bool,
    /// Whether the preceding ProbeBW_UP observed loss above the queue-pressure objective.
    prev_probe_too_high: bool,
    /// Whether the preceding ProbeBW_UP stopped at the remembered risky inflight bound.
    prev_probe_precautionary: bool,
    /// equivalent to BBR.loss_round_delivered: C.delivered during the first loss of the round
    loss_round_delivered: u64,
    /// equivalent to BBR.loss_in_round: flag set to true when loss occurs during the round
    loss_in_round: bool,
    /// Operator-authorized loss fraction corrected in aligned delivery and inflight evidence.
    /// Zero restores the draft BBR3 model; the MPTUNNEL default is 20%.
    loss_compensation_floor: f64,
    /// Immutable retained-journal allocation authority for this native path epoch.
    loss_journal_max_bytes: usize,
    /// Absorbing resource-failure state; unlike a configured zero floor this also disables undo.
    loss_journal_raw_only: bool,
    /// Nonnegative carry-over credit for the configured aggregate loss boundary. Credit absorbs
    /// authorized burst placement and clamps at `loss_budget_capacity`; excess loss never creates
    /// historic debt that could delay later path recovery.
    loss_budget_balance: f64,
    /// Frozen excess-loss credit bound for the current aligned evidence epoch.
    loss_budget_capacity: f64,
    /// Cumulative controller counters consumed by the carry-over budget.
    loss_budget_delivered: u64,
    loss_budget_lost: u64,
    /// Cumulative actual-loss bytes classified outside the ordinary compensated-loss budget.
    /// This is diagnostic accounting; exact late reclassification is performed by journal replay
    /// because token clamping and capacity rebasing are not algebraically invertible.
    loss_budget_exempt_lost: u64,
    /// Canonical retained loss records, the immutable budget epochs that reference them, and the
    /// state immediately before the first retained epoch. Finalized prefixes are reclaimed even
    /// while Quinn retains younger two-PTO loss evidence or a newer BBR loss round remains open.
    loss_budget_records: VecDeque<LossBudgetRecord>,
    loss_budget_epochs: LossBudgetEpochQueue,
    loss_budget_checkpoint: Option<LossBudgetState>,
    loss_budget_next_record_id: u64,
    /// True whenever a record/batch transition may have unlocked prefix compaction.
    /// Avoids O(N) rescans on every lost packet insertion during a single loss burst.
    loss_budget_compaction_needed: bool,
    /// Record IDs accumulated by the current Quinn loss callback batch. Persistence is learned
    /// only in the closing callback, after all per-packet declarations.
    loss_budget_current_batch: Vec<u64>,
    /// A missing-snapshot loss may consume ProbeUP before the rest of the same Quinn callback
    /// batch is delivered. Later declarations in that batch are covered by that one raw action
    /// and must not open or charge a second loss round.
    loss_budget_batch_raw_action_taken: bool,
    /// Raw-authority generation and predecessor state captured by the current native BBR undo
    /// snapshot. Final older evidence is represented by the snapshot; an older cohort still
    /// awaiting its native response or later explicit/unknown attribution makes restoration unsafe.
    loss_budget_raw_authority_generation: u64,
    undo_loss_budget_raw_authority_generation: u64,
    undo_loss_budget_had_open_predecessor: bool,
    /// Loss-range evidence aligned to the classification that set
    /// `completed_loss_round_is_high`; consumed by Startup in the same controller transaction.
    completed_loss_decision_events: u64,
    /// Whether the completed Startup loss decision had congestion authority independent of the
    /// configured erasure contract (explicit ECN, persistent congestion, or unaligned evidence).
    /// A compensated budget crossing alone is not such authority.
    completed_loss_round_raw_authority: bool,
    /// Attributable ECN authority is independent of packet-loss records. Validated ambiguous ECN
    /// abandons undo but does not manufacture exempt loss bytes.
    ecn_congestion_in_round: bool,
    /// Attributable ECN or persistent congestion observed in the current loss round. Such evidence
    /// keeps congestion-control thresholds and actions raw; it does not disable the configured
    /// delivery-estimate correction.
    explicit_congestion_in_round: bool,
    /// Paired cumulative evidence from the earliest-sent lost packet in the current loss round.
    loss_round_evidence_anchor: Option<LossRoundEvidenceAnchor>,
    /// At least one loss in the current round could not be aligned to a retained packet snapshot.
    /// Unknown evidence always keeps the draft's conservative congestion response.
    loss_round_evidence_unknown: bool,
    /// equivalent to BBR.loss_events_in_round: count of discontiguous loss events
    /// observed in the current round trip, used by the STARTUP high-loss exit
    /// (BBRStartupFullLossCnt criterion). Reset at each loss-round boundary.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.1.3>
    loss_events_in_round: u64,
    /// `(space, packet number)` of the most recent packet counted into
    /// `loss_events_in_round`, used to collapse a contiguous run of lost packet numbers into
    /// the single "discontiguous sequence range" the spec counts. Cleared at each loss-round
    /// boundary so the first loss of a round always opens a new range.
    last_lost_packet: Option<(SpaceId, u64)>,
    /// The time when loss was first detected, causing the connection to enter fast recovery. A
    /// congestion event for a packet sent after this time starts a new recovery episode, while
    /// losses of packets sent at or before it belong to the episode already underway.
    /// <https://datatracker.ietf.org/doc/html/rfc9002#section-7.3.2>
    recovery_start_time: Option<Instant>,
    /// `round_count` when `recovery_start_time` was last set, used for the "in fast recovery for
    /// at least one full packet-timed round trip" criterion of the STARTUP high-loss exit
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.1.3>
    recovery_start_round: u64,
    /// Whether the connection is currently in fast recovery, the first criterion of the STARTUP
    /// high-loss exit. Cleared once a packet sent after `recovery_start_time` is acknowledged.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.1.3>
    in_recovery: bool,
    /// equivalent to T_reno_bound: round-trip bound for the Reno-coexistence probe timer,
    /// re-picked from [`RENO_ROUNDS_BOUNDS`] each time the probe wait is randomized
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.3.8.2>
    reno_rounds_bound: u64,
    /// equivalent to BBR.probe_rtt_done_stamp: timestamp when probe RTT state is finished
    probe_rtt_done_stamp: Option<Instant>,
    /// equivalent to BBR.probe_rtt_round_done: set once per round when BBR.probe_rtt_done_stamp to check if we need to switch state
    probe_rtt_round_done: bool,
    /// equivalent to BBR.prior_cwnd: cwnd from last round
    prior_cwnd: u64,
    /// equivalent to BBR.loss_round_start: flag set to true at the very beginning of a round where loss occurred
    loss_round_start: bool,
    /// Whether the loss round completed by the current ACK proved high loss after applying the
    /// configured carry-over policy. This preserves the decision through evidence reset for the
    /// later Startup check in the same controller transaction.
    completed_loss_round_is_high: bool,
    /// Test-only observer at the deterministic classification authority.
    #[cfg(test)]
    loss_budget_exhaustions: u64,
    /// equivalent to BBR.drain_start_round: The value of round_count when Drain state started.
    drain_start_round: u64,
    /// Number of ack-eliciting packets the peer may receive before sending an immediate ACK,
    /// as requested via the QUIC ACK frequency extension. Used when computing `offload_budget`
    /// per <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.8.2>.
    ack_eliciting_threshold: u64,
    /// `max_ack_delay` we requested the peer to use via the QUIC ACK frequency extension.
    /// Used when computing `offload_budget` per
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.8.2>.
    max_ack_delay: Duration,
    /// Learned baseline exogenous loss fraction from cleanly unqueued rounds.
    /// Caps `sample_explained_loss` during standing-queue samples (`rtt > 1.25 * base_rtt`) and
    /// their post-drain loss-detection cooldown so shallow-FIFO tail drops on clean WAN links
    /// cannot falsely inflate `max_bw` above physical capacity and stall `ProbeBW_DOWN` draining,
    /// while flat-RTT random loss retains full compensation.
    low_queue_loss_floor: f64,
    has_low_queue_sample: bool,
    seen_standing_queue: bool,
    saw_standing_queue_in_round: bool,
    consecutive_low_queue_rounds: u32,
    low_queue_clean_rounds: u32,
}

impl Bbr3 {
    #[cfg(test)]
    pub(crate) fn loss_packet_classes_for_test(
        &self,
    ) -> Vec<(SpaceId, u64, Option<RecoveryTransactionId>, bool)> {
        self.loss_budget_records
            .iter()
            .map(|record| {
                (
                    record.space,
                    record.packet_number,
                    record.transaction,
                    record.exempt,
                )
            })
            .collect()
    }

    fn new(config: Arc<Bbr3Config>, current_mtu: u16) -> Self {
        let probe_rng: Pcg32;
        if let Some(probe_seed) = config.probe_rng_seed {
            probe_rng = Pcg32::from_seed(probe_seed);
        } else {
            probe_rng = Pcg32::from_rng(&mut rand::rng());
        }
        let smss = Ord::min(
            Ord::max(MIN_MAX_DATAGRAM_SIZE, current_mtu) as u64,
            MAX_DATAGRAM_SIZE,
        );
        let explicit_initial_window = config.initial_window.is_some();
        let base_initial_window = config
            .initial_window
            .unwrap_or_else(|| rfc9002_initial_window(smss));
        let startup_target = config.startup_target;
        let startup_target_window = startup_target.map(|target| target.window);
        let initial_cwnd = startup_target_window
            .map(|window| base_initial_window.max(window))
            .unwrap_or(base_initial_window);
        let startup_pacing_gain = config.startup_pacing_gain.unwrap_or(STARTUP_PACING_GAIN);
        let default_pacing_gain = config.default_pacing_gain.unwrap_or(DEFAULT_PACING_GAIN);
        let probe_bw_down_pacing_gain = config
            .probe_bw_down_pacing_gain
            .unwrap_or(PROBE_BW_DOWN_PACING_GAIN);
        let probe_bw_up_pacing_gain = config
            .probe_bw_up_pacing_gain
            .unwrap_or(PROBE_BW_UP_PACING_GAIN);
        let drain_pacing_gain = config.drain_pacing_gain.unwrap_or(DRAIN_PACING_GAIN);
        let pacing_margin_percent = config
            .pacing_margin_percent
            .unwrap_or(PACING_MARGIN_PERCENT);
        let default_cwnd_gain = config.default_cwnd_gain.unwrap_or(DEFAULT_CWND_GAIN);
        let probe_bw_up_cwnd_gain = config
            .probe_bw_up_cwnd_gain
            .unwrap_or(PROBE_BW_UP_CWND_GAIN);
        let probe_rtt_cwnd_gain = config.probe_rtt_cwnd_gain.unwrap_or(PROBE_RTT_CWND_GAIN);
        // Without an explicit sender target, retain the initial pacing-rate
        // calculation from <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.2-5>.
        let pacing_rate = startup_target.map_or_else(
            || {
                let nominal_bandwidth = initial_cwnd as f64 / 0.001;
                startup_pacing_gain * nominal_bandwidth
            },
            |target| target.pacing_rate as f64,
        );
        Self {
            smss,
            initial_cwnd,
            explicit_initial_window,
            startup_target_window,
            delivered: 0,
            inflight: 0,
            is_cwnd_limited: false,
            cwnd_limited_this_round: false,
            cycle_count: 0,
            max_bw_advance_pending: None,
            cwnd: initial_cwnd,
            pacing_rate,
            send_quantum: 2 * smss, // we start high, but it will be adjusted in set_send_quantum <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.6.3>
            pacing_gain: startup_pacing_gain,
            startup_pacing_gain,
            default_pacing_gain,
            probe_bw_down_pacing_gain,
            probe_bw_up_pacing_gain,
            drain_pacing_gain,
            pacing_margin_percent,
            cwnd_gain: default_cwnd_gain,
            default_cwnd_gain,
            probe_rng,
            probe_bw_up_cwnd_gain,
            state: BbrState::Startup,
            undo_state: None,
            recovery_transaction: None,
            recovery_transaction_sequence: Arc::new(AtomicU64::new(0)),
            undo_transaction: None,
            round_count: 0,
            round_start: true,
            next_round_delivered: 0,
            idle_restart: false,
            min_pipe_cwnd: 4 * smss, // 4 * C.SMSS as defined in <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.7-4>
            max_bw: 0.0,
            bw_shortterm: f64::INFINITY,
            undo_bw_shortterm: f64::INFINITY,
            bw: 0.0,
            min_rtt: Duration::from_secs(u64::MAX),
            bdp: 0,
            extra_acked: 0,
            offload_budget: 0,
            max_inflight: 0,
            inflight_longterm: u64::MAX,
            undo_inflight_longterm: u64::MAX,
            inflight_shortterm: u64::MAX,
            undo_inflight_shortterm: u64::MAX,
            bw_latest: 0.0,
            inflight_latest: 0,
            // BBR.MaxBwFilterLen counts discrete ProbeBW cycle slots (current
            // and previous), while MaxFilter's raw window is a clock delta.
            max_bw_filter: MaxFilter::new_discrete_slots(MAX_BW_FILTER_LEN as u64),
            extra_acked_interval_start: None,
            extra_acked_delivered: 0,
            extra_acked_filter: MaxFilter::new(EXTRA_ACKED_FILTER_LEN as u64),
            full_bw_reached: false,
            full_bw_now: false,
            full_bw: 0.0,
            full_bw_count: 0,
            startup_pace: StartupPace::Initial,
            min_rtt_stamp: None,
            inflight_rtt: Duration::from_secs(u64::MAX),
            inflight_rtt_filter: VecDeque::with_capacity(OPERATIONAL_RTT_FILTER_SAMPLES),
            inflight_rtt_ack_epoch: None,
            probe_rtt_cwnd_gain,
            probe_rtt_duration: Duration::from_millis(PROBE_RTT_DURATION_MS),
            probe_rtt_interval: Duration::from_secs(PROBE_RTT_INTERVAL_SEC),
            // Infinity, as for `min_rtt`: a min filter zero-initialized is never lowered.
            probe_rtt_min_delay: Duration::from_secs(u64::MAX),
            probe_rtt_min_stamp: None,
            probe_rtt_expired: false,
            delivered_time: None,
            first_send_time: None,
            app_limited: 0,
            lost: 0,
            rs: None,
            ack_epoch_open: false,
            latest_completed_bandwidth_sample: None,
            packets: Default::default(),
            packet_retirement_pending: [false; 3],
            packet_epochs_enabled: false,
            packet_epoch: 0,
            packet_epoch_since_sweep: 0,
            packet_epoch_current: [0; 3],
            packet_epoch_previous: [0; 3],
            packet_epoch_dead: [0; 3],
            #[cfg(test)]
            packet_epochs_disabled_for_test: false,
            #[cfg(test)]
            packet_cleanup_reference_visits: 0,
            #[cfg(test)]
            packet_epoch_cleanup_visits: 0,
            #[cfg(test)]
            packet_epoch_migration_visits: 0,
            rounds_since_bw_probe: 0,
            bw_probe_wait: Duration::ZERO,
            bw_probe_up_rounds: 0,
            bw_probe_up_acks: 0,
            probe_up_cnt: 0,
            cycle_stamp: None,
            ack_phase: AckPhase::Init,
            bw_probe_samples: false,
            prev_probe_too_high: false,
            prev_probe_precautionary: false,
            loss_events_in_round: 0,
            last_lost_packet: None,
            recovery_start_time: None,
            recovery_start_round: 0,
            in_recovery: false,
            reno_rounds_bound: RENO_ROUNDS_BOUNDS[0],
            loss_round_delivered: 0,
            loss_in_round: false,
            loss_compensation_floor: config.loss_compensation_floor,
            loss_journal_max_bytes: config.loss_journal_max_bytes,
            loss_journal_raw_only: false,
            loss_budget_balance: 0.0,
            loss_budget_capacity: 0.0,
            loss_budget_delivered: 0,
            loss_budget_lost: 0,
            loss_budget_exempt_lost: 0,
            loss_budget_records: VecDeque::new(),
            loss_budget_epochs: LossBudgetEpochQueue::new(),
            loss_budget_checkpoint: None,
            loss_budget_next_record_id: 1,
            loss_budget_compaction_needed: false,
            loss_budget_current_batch: Vec::new(),
            loss_budget_batch_raw_action_taken: false,
            loss_budget_raw_authority_generation: 0,
            undo_loss_budget_raw_authority_generation: 0,
            undo_loss_budget_had_open_predecessor: false,
            completed_loss_decision_events: 0,
            completed_loss_round_raw_authority: false,
            ecn_congestion_in_round: false,
            explicit_congestion_in_round: false,
            loss_round_evidence_anchor: None,
            loss_round_evidence_unknown: false,
            probe_rtt_done_stamp: None,
            probe_rtt_round_done: false,
            prior_cwnd: 0,
            loss_round_start: false,
            completed_loss_round_is_high: false,
            #[cfg(test)]
            loss_budget_exhaustions: 0,
            drain_start_round: 0,
            // Conservative defaults that match RFC 9000 §13.2.2 behavior (ACK every other
            // ack-eliciting packet) and the default QUIC `max_ack_delay` of 25ms. Overridden
            // when the connection supplies peer ACK-frequency parameters.
            ack_eliciting_threshold: 1,
            max_ack_delay: Duration::from_millis(25),
            low_queue_loss_floor: 0.0,
            has_low_queue_sample: false,
            seen_standing_queue: false,
            saw_standing_queue_in_round: false,
            consecutive_low_queue_rounds: 0,
            low_queue_clean_rounds: 0,
        }
    }

    /// equivalent to BBRUpdateModelAndState <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.2.3>
    fn update_model_and_state(&mut self, p: BbrPacket, now: Instant) {
        self.update_standing_queue_loss_floor(p);
        self.update_latest_delivery_signals();
        self.update_congestion_signals(p, now);
        self.update_ack_aggregation(now);
        self.check_full_bw_reached();
        self.check_startup_done();
        self.check_drain_done(now);
        self.update_probe_bw_cycle_phase(now);
        self.update_min_rtt(now);
        self.check_probe_rtt(now);
        self.advance_latest_delivery_signals();
        self.bound_bw_for_model();
    }

    /// Loss boundary for bandwidth probing under an explicit sender-local loss policy.
    /// Compensated loss `p0` and the draft congestion objective `q` compose as
    /// `1 - (1 - p0) * (1 - q)`. Explicit ECN or persistent congestion bypasses compensation.
    fn compensated_loss_boundary(&self) -> f64 {
        1.0 - (1.0 - self.loss_compensation_floor) * (1.0 - LOSS_THRESH)
    }

    fn effective_probe_loss_thresh(&self) -> f64 {
        if self.loss_compensation_floor == 0.0
            || self.explicit_congestion_in_round
            || self.loss_round_evidence_unknown
        {
            LOSS_THRESH
        } else {
            self.compensated_loss_boundary()
        }
    }

    fn loss_budget_record(&self, id: u64) -> Option<&LossBudgetRecord> {
        let first = self.loss_budget_records.front()?.id;
        let index = usize::try_from(id.checked_sub(first)?).ok()?;
        self.loss_budget_records
            .get(index)
            .filter(|record| record.id == id)
    }

    fn loss_budget_epoch_loss(&self, epoch: &LossBudgetEpoch) -> Option<u64> {
        epoch
            .record_ids
            .iter()
            .try_fold(epoch.anonymous_lost, |lost, id| {
                let record = self.loss_budget_record(*id)?;
                if record.exempt {
                    Some(lost)
                } else {
                    lost.checked_add(record.bytes)
                }
            })
    }

    fn loss_budget_epoch_initial_reference(&self, epoch: &LossBudgetEpoch) -> u64 {
        epoch
            .record_ids
            .iter()
            .filter_map(|id| self.loss_budget_record(*id))
            .filter(|record| !record.exempt)
            .filter_map(|record| {
                record.send_time.map(|send_time| {
                    (
                        send_time,
                        record.delivered,
                        record.lost,
                        record.tx_in_flight,
                    )
                })
            })
            .min_by_key(|(send_time, delivered, lost, _)| (*send_time, *delivered, *lost))
            .map_or(self.initial_cwnd, |(_, _, _, tx_in_flight)| {
                self.initial_cwnd.max(tx_in_flight)
            })
    }

    fn advance_loss_budget_state(
        &self,
        mut state: LossBudgetState,
        epoch: &LossBudgetEpoch,
    ) -> Option<(LossBudgetState, bool)> {
        let boundary = self.compensated_loss_boundary();
        let initial_reference = self.loss_budget_epoch_initial_reference(epoch);
        let initial_capacity = (1.0 - boundary)
            * COMPENSATED_LOSS_BURST_ROUNDS
            * self.loss_compensation_floor
            * initial_reference as f64;
        if !initial_capacity.is_finite() || initial_capacity <= 0.0 {
            return None;
        }
        if state.capacity == 0.0 {
            state.capacity = initial_capacity;
            state.balance = initial_capacity;
        }

        let ordinary_lost = self.loss_budget_epoch_loss(epoch)?;
        let raw_balance = state.balance + boundary * epoch.delivered as f64
            - (1.0 - boundary) * ordinary_lost as f64;
        let round_high = raw_balance < 0.0;
        let reference_volume = epoch.delivered.checked_add(ordinary_lost)?;
        if !epoch.is_app_limited && reference_volume > 0 {
            let next_capacity = (1.0 - boundary)
                * COMPENSATED_LOSS_BURST_ROUNDS
                * self.loss_compensation_floor
                * reference_volume as f64;
            if !next_capacity.is_finite() || next_capacity <= 0.0 {
                return None;
            }
            state.capacity = next_capacity;
        }
        state.balance = raw_balance.clamp(0.0, state.capacity);
        Some((state, round_high))
    }

    fn loss_budget_record_events<'a>(records: impl Iterator<Item = &'a LossBudgetRecord>) -> u64 {
        let mut stack = [(0usize, 0u64); 32];
        let mut stack_len = 0usize;
        let mut spill = Vec::new();
        let mut monotonic = true;
        let mut prev_seen: Option<(usize, u64)> = None;
        let mut monotonic_events = 0u64;

        for record in records {
            let item = (record.space as usize, record.packet_number);
            if monotonic {
                if let Some(prev) = prev_seen {
                    if item < prev {
                        monotonic = false;
                    } else if item != prev {
                        if prev.0 != item.0 || item.1 != prev.1.saturating_add(1) {
                            monotonic_events = monotonic_events.saturating_add(1);
                        }
                        prev_seen = Some(item);
                    }
                } else {
                    monotonic_events = 1;
                    prev_seen = Some(item);
                }
            }
            if spill.is_empty() && stack_len < stack.len() {
                stack[stack_len] = item;
                stack_len += 1;
            } else if !monotonic {
                if spill.is_empty() {
                    spill.extend_from_slice(&stack[..stack_len]);
                }
                spill.push(item);
            } else {
                // Staying monotonic beyond 32 entries: retain in spill only if we ever lose order.
                // Actually track in spill lazily? Wait: if monotonic fails after 32, we'd need prior items,
                // so keep stack only up to 32 when potentially non-monotonic, and spill into Vec if >32.
                if spill.is_empty() {
                    spill.reserve(64);
                    spill.extend_from_slice(&stack[..stack_len]);
                }
                spill.push(item);
            }
        }
        if monotonic {
            return monotonic_events;
        }
        let slice: &mut [(usize, u64)] = if !spill.is_empty() {
            spill.sort_unstable();
            spill.dedup();
            &mut spill
        } else {
            let s = &mut stack[..stack_len];
            s.sort_unstable();
            s
        };
        let mut events = 0u64;
        let mut previous: Option<(usize, u64)> = None;
        for &packet in slice.iter() {
            if previous == Some(packet) {
                continue;
            }
            if previous.is_none_or(|(space, number)| {
                space != packet.0 || packet.1 != number.saturating_add(1)
            }) {
                events = events.saturating_add(1);
            }
            previous = Some(packet);
        }
        events
    }

    fn loss_budget_epoch_events(&self, epoch: &LossBudgetEpoch) -> u64 {
        u64::from(epoch.anonymous_lost > 0)
            + Self::loss_budget_record_events(
                epoch
                    .record_ids
                    .iter()
                    .filter_map(|id| self.loss_budget_record(*id))
                    .filter(|record| !record.exempt),
            )
    }

    fn open_loss_round_events(&self) -> u64 {
        Self::loss_budget_record_events(
            self.loss_budget_records
                .iter()
                .filter(|record| record.loss_round_open),
        )
    }

    fn ensure_loss_budget_journal(&mut self) {
        if self.loss_budget_checkpoint.is_none() {
            self.loss_budget_checkpoint = Some(LossBudgetState {
                balance: self.loss_budget_balance,
                capacity: self.loss_budget_capacity,
            });
            self.loss_budget_epochs.clear();
            self.loss_budget_compaction_needed = true;
        }
    }

    /// Retained heap storage, including spare collection capacity and each epoch's ID array.
    /// Fixed controller fields do not grow with events. Every heap item occupies at least eight
    /// bytes, so this byte authority also implies a finite item authority without a packet cap.
    fn loss_journal_retained_bytes(&self) -> Option<usize> {
        let entries = [
            (
                self.loss_budget_records.capacity(),
                size_of::<LossBudgetRecord>(),
            ),
            (
                self.loss_budget_epochs.capacity(),
                size_of::<LossBudgetEpoch>(),
            ),
            (self.loss_budget_current_batch.capacity(), size_of::<u64>()),
        ];
        let fixed = entries
            .into_iter()
            .try_fold(0usize, |total, (count, size)| {
                total.checked_add(count.checked_mul(size)?)
            })?;
        fixed.checked_add(self.loss_budget_epochs.record_id_capacity_bytes())
    }

    /// Reserve one atomic insertion's record/epoch/batch storage. Geometric growth
    /// amortizes allocation, but its slack has no right to cross the configured memory authority:
    /// near the boundary reserve only the exact minimum. No traffic or congestion limit changes.
    fn reserve_loss_journal(&mut self, additions: [usize; 3], epoch_id_bytes: usize) -> bool {
        self.maybe_compact_loss_budget_journal();
        if self.loss_compensation_floor == 0.0 {
            return false;
        }
        let lengths = [
            self.loss_budget_records.len(),
            self.loss_budget_epochs.len(),
            self.loss_budget_current_batch.len(),
        ];
        let capacities = [
            self.loss_budget_records.capacity(),
            self.loss_budget_epochs.capacity(),
            self.loss_budget_current_batch.capacity(),
        ];
        let sizes = [
            size_of::<LossBudgetRecord>(),
            size_of::<LossBudgetEpoch>(),
            size_of::<u64>(),
        ];
        let plan = (|| {
            let current = self.loss_journal_retained_bytes()?;
            let mut minimum = capacities;
            let mut geometric = capacities;
            for index in 0..3 {
                let required = lengths[index].checked_add(additions[index])?;
                minimum[index] = capacities[index].max(required);
                if required > capacities[index] {
                    geometric[index] = minimum[index].max(capacities[index].saturating_mul(2));
                }
            }
            let fits = |targets: [usize; 3]| {
                targets
                    .into_iter()
                    .enumerate()
                    .try_fold(
                        current.checked_add(epoch_id_bytes)?,
                        |total, (index, target)| {
                            total.checked_add(
                                target
                                    .checked_sub(capacities[index])?
                                    .checked_mul(sizes[index])?,
                            )
                        },
                    )
                    .filter(|bytes| *bytes <= self.loss_journal_max_bytes)
            };
            if fits(geometric).is_some() {
                Some(geometric)
            } else {
                fits(minimum).map(|_| minimum)
            }
        })();
        let Some(targets) = plan else {
            self.enter_loss_journal_raw_only();
            return false;
        };
        let reserved = self
            .loss_budget_records
            .try_reserve_exact(targets[0] - lengths[0])
            .and_then(|()| {
                self.loss_budget_epochs
                    .try_reserve_exact(targets[1] - lengths[1])
            })
            .and_then(|()| {
                self.loss_budget_current_batch
                    .try_reserve_exact(targets[2] - lengths[2])
            });
        // Allocators may provide more than requested. Validate actual reported capacity before
        // making the insertion visible; a failed reservation also discards all partial reserves.
        if reserved.is_err()
            || self
                .loss_journal_retained_bytes()
                .and_then(|bytes| bytes.checked_add(epoch_id_bytes))
                .is_none_or(|bytes| bytes > self.loss_journal_max_bytes)
        {
            self.enter_loss_journal_raw_only();
            return false;
        }
        true
    }

    /// Absorbing for this native path epoch. Drop replay/undo authority without resetting the
    /// current native rate, window, recovery episode, or a completed ProbeBW advancement edge.
    /// The caller retains responsibility for a real current loss; this transition creates none.
    fn enter_loss_journal_raw_only(&mut self) {
        if self.loss_journal_raw_only {
            return;
        }
        tracing::warn!(
            loss_journal_max_bytes = self.loss_journal_max_bytes,
            "BBR3 loss compensation journal exhausted its storage or arithmetic authority; using raw loss semantics for this path epoch"
        );
        self.loss_journal_raw_only = true;
        self.startup_pace = StartupPace::Initial;
        self.loss_compensation_floor = 0.0;
        self.loss_budget_records = VecDeque::new();
        self.loss_budget_epochs = LossBudgetEpochQueue::new();
        self.loss_budget_current_batch = Vec::new();
        self.loss_budget_checkpoint = None;
        self.loss_budget_balance = 0.0;
        self.loss_budget_capacity = 0.0;
        self.loss_budget_delivered = 0;
        self.loss_budget_lost = 0;
        self.loss_budget_exempt_lost = 0;
        self.loss_budget_next_record_id = 0;
        self.loss_budget_compaction_needed = false;
        self.loss_budget_raw_authority_generation = 0;
        self.undo_loss_budget_raw_authority_generation = 0;
        self.undo_loss_budget_had_open_predecessor = false;
        self.undo_transaction = None;
        self.undo_state = None;
        self.undo_bw_shortterm = 0.0;
        self.undo_inflight_shortterm = 0;
        self.undo_inflight_longterm = 0;
        if matches!(
            self.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::Loss(_))
        ) {
            self.max_bw_advance_pending = Some(MaxBwAdvanceSource::ProbeUp);
        }
        // Keep loss_budget_batch_raw_action_taken until the actual batch-closing callback.
        // Dropping it here would let a later packet reopen an already consumed loss cohort.
        self.clear_loss_round_evidence();
    }

    fn replay_loss_budget_journal(&mut self) -> Option<()> {
        let replayed = (|| {
            let mut state = self.loss_budget_checkpoint?;
            for epoch in &self.loss_budget_epochs {
                state = self.advance_loss_budget_state(state, epoch)?.0;
            }
            Some(state)
        })();
        let Some(state) = replayed else {
            self.enter_loss_journal_raw_only();
            return None;
        };
        self.loss_budget_balance = state.balance;
        self.loss_budget_capacity = state.capacity;
        Some(())
    }

    fn maybe_compact_loss_budget_journal(&mut self) {
        if !self.loss_budget_compaction_needed {
            return;
        }
        self.loss_budget_compaction_needed = false;
        let Some(mut checkpoint) = self.loss_budget_checkpoint else {
            return;
        };
        // Individual native packet proof owns class mutability. Native episode
        // undo can be disqualified while a younger packet's proof is still live.
        let mutable_frontier = self
            .loss_budget_records
            .iter()
            .find(|record| {
                record.loss_round_open
                    || self
                        .loss_budget_current_batch
                        .binary_search(&record.id)
                        .is_ok()
                    || record.late_ack_pending
            })
            .map(|record| record.id);
        while let Some(epoch) = self.loss_budget_epochs.front() {
            if mutable_frontier
                .is_some_and(|frontier| epoch.record_ids.last().is_some_and(|id| *id >= frontier))
            {
                break;
            }
            // Replay the existing recurrence, including clamping and capacity rebasing; adding
            // aggregate credits from the discarded prefix would not preserve its result.
            let Some((next, _)) = self.advance_loss_budget_state(checkpoint, epoch) else {
                self.enter_loss_journal_raw_only();
                return;
            };
            checkpoint = next;
            self.loss_budget_checkpoint = Some(checkpoint);
            self.loss_budget_epochs.pop_front();
        }

        let referenced_frontier = self
            .loss_budget_epochs
            .iter()
            .find_map(|epoch| epoch.record_ids.first().copied());
        // Only pop a contiguous prefix: loss_budget_record indexes by id - front.id. Pending
        // unconsumed records also remain necessary to classify the next lifetime-counter delta.
        while self.loss_budget_records.front().is_some_and(|record| {
            record.budget_consumed
                && mutable_frontier.is_none_or(|frontier| record.id < frontier)
                && referenced_frontier.is_none_or(|frontier| record.id < frontier)
        }) {
            self.loss_budget_records.pop_front();
        }
        if self.loss_budget_records.is_empty() && self.loss_budget_epochs.is_empty() {
            self.loss_budget_checkpoint = None;
            if self.loss_budget_current_batch.is_empty() {
                // clear/pop_front retain allocation high-water marks. A fully finalized
                // journal has no state that needs those allocations until a new loss arrives.
                self.loss_budget_records = VecDeque::new();
                self.loss_budget_epochs = LossBudgetEpochQueue::new();
                self.loss_budget_current_batch = Vec::new();
            }
        }
    }

    /// Advance the deterministic carry-over allowance once for one completed, non-overlapping
    /// packet-timed round. The aggregate boundary earns credit for every resolved byte and a lost
    /// byte spends one unit. The unclamped value below zero is the exact policy crossing; stored
    /// credit then clamps at zero, so the first recovered below-boundary round stops repeated
    /// reductions instead of repaying historic debt.
    ///
    /// The public burst allowance is three rounds of `p0 * E` lost bytes, where `E` is frozen from
    /// the preceding complete non-app-limited operating round. Because each lost byte also earns
    /// `boundary` credit as part of resolved volume, internal excess-loss capacity is
    /// `(1 - boundary) * H * p0 * E`. Capacity changes only at this boundary and never mint credit.
    fn advance_compensated_loss_budget(&mut self, is_app_limited: bool) -> Option<bool> {
        if self.loss_compensation_floor == 0.0 {
            return None;
        }
        let result = self.try_advance_compensated_loss_budget(is_app_limited);
        if result.is_none() {
            self.enter_loss_journal_raw_only();
        }
        result
    }

    fn try_advance_compensated_loss_budget(&mut self, is_app_limited: bool) -> Option<bool> {
        self.maybe_compact_loss_budget_journal();
        if self.loss_compensation_floor == 0.0 {
            return None;
        }
        let delivered = self.delivered.checked_sub(self.loss_budget_delivered)?;
        let lost = self.lost.checked_sub(self.loss_budget_lost)?;
        let record_count = self
            .loss_budget_records
            .iter()
            .filter(|record| !record.budget_consumed)
            .count();
        if self.loss_budget_checkpoint.is_some()
            && !self.reserve_loss_journal([0, 1, 0], record_count.checked_mul(size_of::<u64>())?)
        {
            return None;
        }
        let mut record_ids = Vec::new();
        record_ids.try_reserve_exact(record_count).ok()?;
        if self
            .loss_journal_retained_bytes()?
            .checked_add(record_ids.capacity().checked_mul(size_of::<u64>())?)?
            > self.loss_journal_max_bytes
        {
            return None;
        }
        record_ids.extend(
            self.loss_budget_records
                .iter()
                .filter(|record| !record.budget_consumed)
                .map(|record| record.id),
        );
        let tracked_lost = record_ids.iter().try_fold(0u64, |total, id| {
            total.checked_add(self.loss_budget_record(*id)?.bytes)
        })?;
        let epoch = LossBudgetEpoch {
            delivered,
            anonymous_lost: lost.checked_sub(tracked_lost)?,
            record_ids,
            is_app_limited,
        };
        let current = LossBudgetState {
            balance: self.loss_budget_balance,
            capacity: self.loss_budget_capacity,
        };
        let (next, round_high) = self.advance_loss_budget_state(current, &epoch)?;
        let completed_events = self.loss_budget_epoch_events(&epoch);

        // Commit every cumulative baseline, record-consumption bit, journal tuple, and bucket state
        // only after all checked arithmetic above succeeded.
        self.loss_budget_delivered = self.delivered;
        self.loss_budget_lost = self.lost;
        for record in &mut self.loss_budget_records {
            if !record.budget_consumed {
                record.budget_consumed = true;
            }
        }
        self.loss_budget_compaction_needed = true;
        if self.loss_budget_checkpoint.is_some() {
            self.loss_budget_epochs.push_back(epoch);
        }
        self.loss_budget_balance = next.balance;
        self.loss_budget_capacity = next.capacity;
        self.completed_loss_decision_events = completed_events;
        #[cfg(test)]
        if round_high {
            self.loss_budget_exhaustions = self.loss_budget_exhaustions.saturating_add(1);
        }
        self.maybe_compact_loss_budget_journal();
        (!self.loss_journal_raw_only).then_some(round_high)
    }

    fn standing_queue_reference_rtt(&self) -> Option<Duration> {
        let base = if self.inflight_rtt < Duration::from_secs(u64::MAX) {
            self.inflight_rtt
        } else {
            self.min_rtt
        };
        (base < Duration::from_secs(u64::MAX) && base > Duration::ZERO).then_some(base)
    }

    /// Return the portion of this rate sample's observed loss that the configured floor can
    /// explain. `RS.delivered` and `RS.lost` cover the same packet-send-to-ACK interval. Capping the
    /// configured floor by that observed ratio prevents clean samples from being inflated. An
    /// explicit congestion signal keeps control responses raw, but does not make independent
    /// erasure consume service capacity; delivery estimates therefore retain this correction.
    fn sample_explained_loss(&self, rate_sample: BbrRateSample) -> f64 {
        if self.loss_compensation_floor == 0.0 || rate_sample.lost == 0 {
            return 0.0;
        }
        let volume = rate_sample.delivered.saturating_add(rate_sample.lost);
        if volume == 0 {
            return 0.0;
        }
        let is_currently_queued = rate_sample.last_packet.space == SpaceId::Data
            && self
                .standing_queue_reference_rtt()
                .is_some_and(|base| rate_sample.rtt > base.mul_f64(1.25));
        let queue_tainted = self.has_low_queue_sample
            && (is_currently_queued
                || (self.seen_standing_queue && self.consecutive_low_queue_rounds < 2));
        let effective_floor = if queue_tainted {
            self.loss_compensation_floor.min(self.low_queue_loss_floor)
        } else {
            self.loss_compensation_floor
        };
        effective_floor.min(rate_sample.lost as f64 / volume as f64)
    }

    /// Infer the serviced rate only for bytes covered by the current sample's aligned loss
    /// evidence. With no configured floor or no measured loss this returns the original delivery
    /// sample bit-for-bit.
    fn model_delivery_rate(&self, rate_sample: BbrRateSample) -> f64 {
        let explained = self.sample_explained_loss(rate_sample);
        if explained == 0.0 {
            rate_sample.delivery_rate
        } else {
            rate_sample.delivery_rate / (1.0 - explained)
        }
    }

    /// Infer serviced volume over the same aligned interval as `model_delivery_rate`. This keeps
    /// the short-term inflight model from treating independently erased bytes as unserved bytes.
    /// The zero-correction branch preserves the draft value exactly.
    fn model_delivered(&self, rate_sample: BbrRateSample) -> u64 {
        let explained = self.sample_explained_loss(rate_sample);
        if explained == 0.0 {
            rate_sample.delivered
        } else {
            (rate_sample.delivered as f64 / (1.0 - explained)).round() as u64
        }
    }

    /// Retain the paired cumulative counters of the earliest-sent packet declared lost in this
    /// loss round. Quinn orders loss callbacks within a packet-number space, but not across spaces,
    /// so a later callback can still move the beginning of the aggregate evidence interval earlier.
    fn record_loss_round_evidence(&mut self, packet: BbrPacket) {
        if self.loss_compensation_floor == 0.0 {
            return;
        }
        let candidate = LossRoundEvidenceAnchor {
            send_time: packet.send_time,
            delivered: packet.delivered,
            lost: packet.lost,
        };
        let replace = self.loss_round_evidence_anchor.is_none_or(|current| {
            candidate.send_time < current.send_time
                || (candidate.send_time == current.send_time
                    && (candidate.delivered, candidate.lost) < (current.delivered, current.lost))
        });
        if replace {
            self.loss_round_evidence_anchor = Some(candidate);
        }
    }

    fn clear_loss_round_evidence(&mut self) {
        self.loss_round_evidence_anchor = None;
        self.loss_round_evidence_unknown = false;
    }

    fn record_loss_budget_packet(
        &mut self,
        packet: Option<BbrPacket>,
        transaction: Option<RecoveryTransactionId>,
        bytes: u64,
        space: SpaceId,
        packet_number: u64,
    ) -> Option<u64> {
        debug_assert!(self.loss_compensation_floor > 0.0);
        let id = self.loss_budget_next_record_id;
        let Some(next_id) = id.checked_add(1) else {
            self.enter_loss_journal_raw_only();
            return None;
        };
        if !self.reserve_loss_journal([1, 0, 1], 0) {
            return None;
        }
        self.ensure_loss_budget_journal();
        let (send_time, delivered, lost, tx_in_flight) = packet.map_or((None, 0, 0, 0), |packet| {
            (
                Some(packet.send_time),
                packet.delivered,
                packet.lost,
                packet.tx_in_flight,
            )
        });
        let covered_by_raw_batch = self.loss_budget_batch_raw_action_taken;
        let raw_explicit = self.explicit_congestion_in_round;
        let raw_unknown = self.loss_round_evidence_unknown || covered_by_raw_batch;
        let exempt = raw_explicit || raw_unknown;
        let exempt_lost = if exempt {
            let Some(total) = self.loss_budget_exempt_lost.checked_add(bytes) else {
                self.enter_loss_journal_raw_only();
                return None;
            };
            total
        } else {
            self.loss_budget_exempt_lost
        };
        self.loss_budget_next_record_id = next_id;
        self.loss_budget_records.push_back(LossBudgetRecord {
            id,
            transaction,
            bytes,
            space,
            packet_number,
            send_time,
            delivered,
            lost,
            tx_in_flight,
            exempt,
            budget_consumed: false,
            late_ack_pending: true,
            loss_round_open: !covered_by_raw_batch,
            raw_explicit,
            raw_unknown,
        });
        self.loss_budget_exempt_lost = exempt_lost;
        self.loss_budget_current_batch.push(id);
        Some(id)
    }

    fn exempt_loss_budget_records(&mut self, record_ids: &[u64], authority: LossBudgetExemption) {
        if self.loss_compensation_floor == 0.0 || record_ids.is_empty() {
            return;
        }
        debug_assert!(record_ids.windows(2).all(|pair| pair[0] < pair[1]));
        let mut newly_exempt = 0u64;
        let mut replay = false;
        let mut raw_authority_changed = false;
        let mut ids = record_ids.iter().copied().peekable();
        for record in &mut self.loss_budget_records {
            while ids.peek().is_some_and(|id| *id < record.id) {
                ids.next();
            }
            if ids.peek().copied() != Some(record.id) {
                continue;
            }
            ids.next();
            match authority {
                LossBudgetExemption::Spurious => {}
                LossBudgetExemption::Unknown => {
                    raw_authority_changed |= !record.raw_unknown;
                    record.raw_unknown = true;
                }
                LossBudgetExemption::Explicit => {
                    raw_authority_changed |= !record.raw_explicit;
                    record.raw_explicit = true;
                }
            }
            if !record.exempt {
                record.exempt = true;
                let Some(total) = newly_exempt.checked_add(record.bytes) else {
                    self.enter_loss_journal_raw_only();
                    return;
                };
                newly_exempt = total;
                replay |= record.budget_consumed;
            }
        }
        if raw_authority_changed {
            let Some(next) = self.loss_budget_raw_authority_generation.checked_add(1) else {
                self.enter_loss_journal_raw_only();
                return;
            };
            self.loss_budget_raw_authority_generation = next;
        }
        let Some(total) = self.loss_budget_exempt_lost.checked_add(newly_exempt) else {
            self.enter_loss_journal_raw_only();
            return;
        };
        self.loss_budget_exempt_lost = total;
        if replay {
            self.replay_loss_budget_journal();
        }
        self.loss_budget_compaction_needed = true;
        self.maybe_compact_loss_budget_journal();
    }

    fn exempt_open_loss_round(&mut self, authority: LossBudgetExemption) {
        let mut stack = [0u64; 16];
        let mut stack_len = 0usize;
        let mut spill = Vec::new();
        for record in &self.loss_budget_records {
            if !record.loss_round_open {
                continue;
            }
            if spill.is_empty() && stack_len < stack.len() {
                stack[stack_len] = record.id;
                stack_len += 1;
            } else {
                if spill.is_empty() {
                    spill.extend_from_slice(&stack[..stack_len]);
                }
                spill.push(record.id);
            }
        }
        if !spill.is_empty() {
            self.exempt_loss_budget_records(&spill, authority);
        } else if stack_len > 0 {
            self.exempt_loss_budget_records(&stack[..stack_len], authority);
        }
    }

    fn recompute_open_loss_round(&mut self) {
        if self.loss_compensation_floor == 0.0 {
            return;
        }
        let mut has_open = false;
        let mut evidence_unknown = false;
        let mut best_anchor: Option<LossRoundEvidenceAnchor> = None;
        let mut explicit_congestion = self.ecn_congestion_in_round;
        let mut last_lost_id: Option<(u64, SpaceId, u64)> = None;
        let mut monotonic = true;
        let mut prev_seen: Option<(usize, u64)> = None;
        let mut monotonic_events = 0u64;

        for record in &self.loss_budget_records {
            if !record.loss_round_open {
                continue;
            }
            has_open = true;
            if let Some(send_time) = record.send_time {
                let candidate = LossRoundEvidenceAnchor {
                    send_time,
                    delivered: record.delivered,
                    lost: record.lost,
                };
                if best_anchor.is_none_or(|cur| {
                    (candidate.send_time, candidate.delivered, candidate.lost)
                        < (cur.send_time, cur.delivered, cur.lost)
                }) {
                    best_anchor = Some(candidate);
                }
            } else {
                evidence_unknown = true;
            }
            explicit_congestion |= record.raw_explicit;
            if last_lost_id.is_none_or(|(id, _, _)| record.id > id) {
                last_lost_id = Some((record.id, record.space, record.packet_number));
            }
            if monotonic {
                let item = (record.space as usize, record.packet_number);
                if let Some(prev) = prev_seen {
                    if item < prev {
                        monotonic = false;
                    } else if item != prev {
                        if prev.0 != item.0 || item.1 != prev.1.saturating_add(1) {
                            monotonic_events = monotonic_events.saturating_add(1);
                        }
                        prev_seen = Some(item);
                    }
                } else {
                    monotonic_events = 1;
                    prev_seen = Some(item);
                }
            }
        }

        self.loss_in_round = has_open;
        self.loss_round_evidence_unknown = evidence_unknown;
        self.loss_round_evidence_anchor = best_anchor;
        self.explicit_congestion_in_round = explicit_congestion;
        self.last_lost_packet = last_lost_id.map(|(_, space, pn)| (space, pn));

        if !has_open {
            self.loss_events_in_round = 0;
            return;
        }
        if monotonic {
            self.loss_events_in_round = monotonic_events;
            return;
        }
        self.loss_events_in_round = Self::loss_budget_record_events(
            self.loss_budget_records
                .iter()
                .filter(|record| record.loss_round_open),
        );
    }

    fn close_open_loss_round(&mut self) {
        if self.loss_compensation_floor == 0.0 {
            return;
        }
        for record in &mut self.loss_budget_records {
            record.loss_round_open = false;
        }
        self.ecn_congestion_in_round = false;
        self.loss_in_round = false;
        self.loss_round_evidence_unknown = false;
        self.loss_round_evidence_anchor = None;
        self.explicit_congestion_in_round = false;
        self.loss_events_in_round = 0;
        self.last_lost_packet = None;
        self.loss_budget_compaction_needed = true;
        self.maybe_compact_loss_budget_journal();
    }

    /// Whether the aggregate evidence interval for the current loss round requires a congestion
    /// response. A configured floor composes with the draft objective; explicit congestion and
    /// missing or unalignable evidence retain the conservative draft response. Both ProbeUP and
    /// short-term adaptation consume this one classification before applying their existing
    /// response formulas.
    fn loss_round_requires_congestion_response(&self) -> bool {
        if self.loss_compensation_floor == 0.0
            || self.explicit_congestion_in_round
            || self.loss_round_evidence_unknown
        {
            return true;
        }
        let Some(anchor) = self.loss_round_evidence_anchor else {
            return true;
        };
        let aligned = self.delivered >= anchor.delivered && self.lost >= anchor.lost;
        !aligned
    }

    fn update_standing_queue_loss_floor(&mut self, p: BbrPacket) {
        if self.loss_compensation_floor == 0.0 {
            return;
        }
        let Some(rate_sample) = self.rs else {
            return;
        };
        if rate_sample.rtt == Duration::ZERO || rate_sample.last_packet.space != SpaceId::Data {
            return;
        }
        let round_starting = p.delivered >= self.next_round_delivered;
        let ref_rtt = self.standing_queue_reference_rtt();
        let is_standing_queue = ref_rtt.is_some_and(|base| rate_sample.rtt > base.mul_f64(1.25));
        let is_strict_low_queue = ref_rtt.is_none_or(|base| rate_sample.rtt <= base.mul_f64(1.15));
        if is_standing_queue {
            // Loss alone may be an authorized erasure. An inflated
            // data RTT alone may reflect a path change. A joint signal
            // after a real baseline changes only the pace of exploration.
            if !self.full_bw_reached
                && self.startup_pace == StartupPace::Measured
                && self.has_low_queue_sample
                && rate_sample.lost > 0
                && rate_sample.delivery_rate > 0.0
            {
                self.startup_pace = StartupPace::Probing;
            }
            self.seen_standing_queue = true;
            self.saw_standing_queue_in_round = true;
            self.consecutive_low_queue_rounds = 0;
        } else {
            self.has_low_queue_sample = true;
            if round_starting {
                let round_was_clean_low_queue = !self.saw_standing_queue_in_round;
                self.saw_standing_queue_in_round = false;
                if round_was_clean_low_queue {
                    self.consecutive_low_queue_rounds =
                        self.consecutive_low_queue_rounds.saturating_add(1);
                } else {
                    self.consecutive_low_queue_rounds = 0;
                }
                if round_was_clean_low_queue
                    && is_strict_low_queue
                    && (!self.seen_standing_queue || self.consecutive_low_queue_rounds >= 2)
                {
                    let volume = rate_sample.delivered.saturating_add(rate_sample.lost);
                    if volume > 0 {
                        let sample_loss = (rate_sample.lost as f64 / volume as f64)
                            .min(self.loss_compensation_floor);
                        if sample_loss > 0.0 {
                            self.low_queue_loss_floor = if self.low_queue_loss_floor == 0.0 {
                                sample_loss
                            } else {
                                0.5 * self.low_queue_loss_floor + 0.5 * sample_loss
                            };
                            self.low_queue_clean_rounds = 0;
                        } else {
                            self.low_queue_clean_rounds =
                                self.low_queue_clean_rounds.saturating_add(1);
                            if self.low_queue_clean_rounds >= 4 {
                                self.low_queue_loss_floor *= 0.5;
                                if self.low_queue_loss_floor < 0.001 {
                                    self.low_queue_loss_floor = 0.0;
                                }
                                self.low_queue_clean_rounds = 0;
                            }
                        }
                    }
                }
            }
        }
    }

    /// equivalent to BBRUpdateLatestDeliverySignals <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn update_latest_delivery_signals(&mut self) {
        self.loss_round_start = false;
        self.completed_loss_round_is_high = false;
        self.completed_loss_decision_events = 0;
        self.completed_loss_round_raw_authority = false;
        if let Some(rate_sample) = self.rs {
            self.bw_latest = [self.bw_latest, self.model_delivery_rate(rate_sample)]
                .iter()
                .copied()
                .fold(f64::NAN, f64::max);
            self.inflight_latest =
                Ord::max(self.inflight_latest, self.model_delivered(rate_sample));

            if rate_sample.prior_delivered >= self.loss_round_delivered {
                self.loss_round_delivered = self.delivered;
                self.loss_round_start = true;
            }
        }
    }

    /// equivalent to BBRUpdateCongestionSignals <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn update_congestion_signals(&mut self, p: BbrPacket, now: Instant) {
        self.update_max_bw(p);
        let mut budget_high = false;
        let mut budget_is_app_limited = false;
        if self.round_start && self.loss_compensation_floor > 0.0 {
            budget_is_app_limited = self.rs.is_some_and(|sample| sample.is_app_limited);
            budget_high = self
                .advance_compensated_loss_budget(budget_is_app_limited)
                .unwrap_or(false);
            self.completed_loss_round_is_high = budget_high;
        }
        let requires_raw_response = if self.loss_round_start {
            let raw_loss_round = self.loss_compensation_floor == 0.0
                || self.explicit_congestion_in_round
                || self.loss_round_evidence_unknown;
            self.completed_loss_round_raw_authority = raw_loss_round;
            self.loss_in_round && raw_loss_round && self.loss_round_requires_congestion_response()
        } else {
            false
        };
        if requires_raw_response {
            if self.is_inflight_too_high() {
                self.completed_loss_round_is_high = true;
                // Packet-number spaces are independently ordered. Count canonical open records
                // at the decision boundary instead of treating callback interleaving as ranges.
                self.completed_loss_decision_events = self.open_loss_round_events();
            }
        }
        if budget_high || requires_raw_response {
            // One immutable decision tuple produces at most one lower-bound action. Raw authority
            // takes precedence, while a still-active ProbeUP consumes the completed compensated
            // decision through its deterministic beta-scaled target.
            self.adapt_lower_bounds_from_congestion(true);
        }
        if budget_high {
            self.apply_compensated_probe_response(now, budget_is_app_limited);
        }
        if self.loss_round_start {
            self.close_open_loss_round();
            self.loss_in_round = false;
            self.explicit_congestion_in_round = false;
            self.clear_loss_round_evidence();
        }
    }

    /// equivalent to BBRUpdateMaxBw <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.5>
    fn update_max_bw(&mut self, p: BbrPacket) {
        self.update_round(p);
        if let Some(rate_sample) = self.rs {
            let model_delivery_rate = self.model_delivery_rate(rate_sample);
            if model_delivery_rate > 0.0
                && (model_delivery_rate >= self.max_bw || !rate_sample.is_app_limited)
            {
                self.max_bw_filter
                    .update_max(self.cycle_count, model_delivery_rate.round() as u64);

                self.max_bw = self.max_bw_filter.get_max() as f64;
            }
        }
    }

    /// equivalent to BBRUpdateRound <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.1-9>
    fn update_round(&mut self, packet: BbrPacket) {
        if packet.delivered >= self.next_round_delivered {
            self.start_round();
            // Snapshot the just-ended round's cwnd-limited status for this round's decisions, then
            // reset the accumulator for the new round.
            self.is_cwnd_limited = self.cwnd_limited_this_round;
            self.cwnd_limited_this_round = false;
            self.round_count += 1;
            self.rounds_since_bw_probe += 1;
            self.round_start = true;
        } else {
            self.round_start = false;
        }
    }

    /// equivalent to BBRAdaptLowerBoundsFromCongestion <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn adapt_lower_bounds_from_congestion(&mut self, requires_response: bool) {
        match self.state {
            BbrState::ProbeBw(ProbeBwSubstate::Refill)
            | BbrState::ProbeBw(ProbeBwSubstate::Up)
            | BbrState::Startup => {}
            _ => {
                if requires_response {
                    self.init_lower_bounds();
                    self.loss_lower_bounds();
                }
            }
        }
    }

    /// equivalent to BBRInitLowerBounds <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn init_lower_bounds(&mut self) {
        if self.bw_shortterm == f64::INFINITY {
            self.bw_shortterm = self.max_bw;
        }
        if self.inflight_shortterm == u64::MAX {
            self.inflight_shortterm = self.cwnd;
        }
    }

    /// equivalent to BBRLossLowerBounds <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn loss_lower_bounds(&mut self) {
        // gives max of both f64
        self.bw_shortterm = [self.bw_latest, BETA * self.bw_shortterm]
            .iter()
            .copied()
            .fold(f64::NAN, f64::max);
        self.inflight_shortterm = Ord::max(
            self.inflight_latest,
            (BETA * self.inflight_shortterm as f64) as u64,
        );
    }

    /// equivalent to BBRUpdateACKAggregation <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.9>
    fn update_ack_aggregation(&mut self, now: Instant) {
        let interval;
        if let Some(extra_acked_interval_start) = self.extra_acked_interval_start {
            interval = now - extra_acked_interval_start;
        } else {
            interval = Duration::from_secs(0);
        }
        let mut expected_delivered = (self.bw * interval.as_secs_f64()) as u64;
        if self.extra_acked_delivered <= expected_delivered {
            self.extra_acked_delivered = 0;
            self.extra_acked_interval_start = Some(now);
            expected_delivered = 0;
        }
        if let Some(rate_sample) = self.rs {
            self.extra_acked_delivered += rate_sample.newly_acked;
        }

        let mut extra = self
            .extra_acked_delivered
            .saturating_sub(expected_delivered);
        extra = Ord::min(extra, self.cwnd);
        let filter_len = if self.full_bw_reached {
            EXTRA_ACKED_FILTER_LEN
        } else {
            STARTUP_EXTRA_ACKED_FILTER_LEN
        };
        self.extra_acked_filter
            .update_max_with_window(self.round_count, extra, filter_len as u64);
        self.extra_acked = self.extra_acked_filter.get_max();
    }

    /// equivalent to BBRCheckFullBWReached <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.2-6>
    fn check_full_bw_reached(&mut self) {
        if self.full_bw_now || !self.round_start {
            return;
        }
        if let Some(rate_sample) = self.rs {
            if rate_sample.is_app_limited {
                return;
            }
            // Loss compensation changed max_bw/bw_latest into serviced-rate estimates. Keep the
            // plateau baseline in that same unit; comparing raw delivery here would make a clean
            // 1.25x probe look smaller solely because authorized erasure occurred. With a zero
            // floor, model_delivery_rate is bit-for-bit the draft's raw sample.
            let model_delivery_rate = self.model_delivery_rate(rate_sample);
            if model_delivery_rate >= self.full_bw * FULL_BW_GROWTH {
                self.reset_full_bw();
                self.full_bw = model_delivery_rate;
                if !self.full_bw_reached
                    && self.loss_compensation_floor > 0.0
                    && rate_sample.last_packet.space == SpaceId::Data
                    && model_delivery_rate > 0.0
                {
                    self.startup_pace = StartupPace::Measured;
                }
                return;
            }
        }
        self.full_bw_count += 1;
        self.full_bw_now = self.full_bw_count >= MAX_FULL_BW_COUNT;
        if self.full_bw_now {
            self.full_bw_reached = true;
        }
    }

    /// equivalent to BBRCheckStartupDone <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.1-6>
    fn check_startup_done(&mut self) {
        self.check_startup_high_loss();
        if self.state == BbrState::Startup && self.full_bw_reached {
            self.enter_drain();
        }
    }

    /// equivalent to BBRCheckStartupHighLoss <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.3>
    fn check_startup_high_loss(&mut self) {
        if self.full_bw_reached {
            return;
        }
        // A compensated-budget crossing cannot distinguish authorized erasure
        // from congestion, regardless of whether the completed epoch was
        // application-limited. An app-limited epoch also cannot establish a
        // full-bandwidth plateau. Only independent raw authority may take the
        // high-loss Startup exit; once backlog appears, ordinary plateau
        // detection remains available and can finish acquisition.
        if self.loss_compensation_floor > 0.0 && !self.completed_loss_round_raw_authority {
            return;
        }
        let decision_events = if self.loss_compensation_floor == 0.0 {
            self.loss_events_in_round
        } else {
            self.completed_loss_decision_events
        };
        let decision_is_high = if self.loss_compensation_floor == 0.0 {
            self.is_inflight_too_high()
        } else {
            self.completed_loss_round_is_high
        };

        // All three criteria of section 5.3.1.3 must hold: at least one full packet-timed round
        // trip spent in fast recovery, a round-trip loss rate above `LOSS_THRESH`
        // (`is_inflight_too_high`), and at least `STARTUP_FULL_LOSS_CNT` discontiguous lost
        // sequence ranges within that round trip.
        if self.state == BbrState::Startup
            && self.in_recovery_for_a_full_round()
            && decision_events >= STARTUP_FULL_LOSS_CNT
            && decision_is_high
        {
            // This marker is deliberately set only for the loss-induced
            // Startup exit. A bandwidth-plateau exit must not be undone by a
            // later spurious-loss notification.
            if !self.loss_journal_raw_only {
                self.undo_state = Some(BbrState::Startup);
            }
            let mut new_inflight_hi = self.operational_bdp(self.max_bw).max(self.inflight_latest);
            if let Some(rate_sample) = self.rs {
                if new_inflight_hi < rate_sample.delivered {
                    new_inflight_hi = rate_sample.delivered;
                }
            }
            self.inflight_longterm = new_inflight_hi;
            self.full_bw_reached = true;
            self.full_bw_now = true;
        }

        if self.loss_round_start && self.loss_compensation_floor == 0.0 {
            self.loss_events_in_round = 0;
            self.last_lost_packet = None;
        }
    }

    /// First criterion of BBRCheckStartupHighLoss: "the connection has been in fast recovery
    /// for at least one full packet-timed round trip"
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.1.3>
    fn in_recovery_for_a_full_round(&self) -> bool {
        self.in_recovery && self.round_count > self.recovery_start_round
    }

    /// A packet was declared lost: enter fast recovery, unless that packet was sent at or before
    /// the start of the episode already underway and so belongs to it.
    /// <https://datatracker.ietf.org/doc/html/rfc9002#section-7.3.2>
    fn enter_recovery(&mut self, now: Instant, sent: Instant) -> bool {
        if self.recovery_start_time.is_some_and(|start| sent <= start) {
            return false;
        }
        self.recovery_start_time = Some(now);
        self.recovery_start_round = self.round_count;
        self.in_recovery = true;
        if !self.loss_journal_raw_only {
            let next = self.recovery_transaction_sequence.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |last| last.checked_add(1),
            );
            if let Ok(last) = next {
                self.recovery_transaction = Some(RecoveryTransactionId::new(last + 1));
            } else {
                self.enter_loss_journal_raw_only();
                self.recovery_transaction = None;
            }
        }
        true
    }

    /// Fast recovery ends when a packet sent after it began is acknowledged.
    /// <https://datatracker.ietf.org/doc/html/rfc9002#section-7.3.2>
    fn check_recovery_done(&mut self, sent: Instant) {
        if self.recovery_start_time.is_some_and(|start| sent > start) {
            self.in_recovery = false;
        }
    }

    /// equivalent to BBREnterDrain <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.2>
    fn enter_drain(&mut self) {
        self.state = BbrState::Drain;
        self.pacing_gain = self.drain_pacing_gain;
        self.cwnd_gain = self.default_cwnd_gain;
        self.drain_start_round = self.round_count;
    }

    /// equivalent to BBRCheckDrainDone <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.2-3>
    fn check_drain_done(&mut self, now: Instant) {
        if self.state == BbrState::Drain
            && (self.inflight <= self.get_inflight(1.0)
                || self.round_count > self.drain_start_round + 3)
        {
            self.enter_probe_bw(now);
        }
    }

    /// equivalent to BBREnterProbeBW <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6>
    fn enter_probe_bw(&mut self, now: Instant) {
        self.cwnd_gain = self.default_cwnd_gain;
        // Startup samples occupy epoch zero. Open the first ProbeBW epoch explicitly; initial
        // DOWN is not the end of a ProbeBW_UP and must not own this boundary through ack_phase.
        self.advance_max_bw_filter();
        self.start_probe_bw_down(now);
    }

    /// equivalent to BBRUpdateProbeBWCyclePhase <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-6>
    fn update_probe_bw_cycle_phase(&mut self, now: Instant) {
        if !self.full_bw_reached {
            return;
        }
        // `C.cwnd` was bounded using the preceding `inflight_longterm` model
        // epoch. Preserve that relationship before ACK processing can raise
        // the bound; otherwise comparing the old cwnd with the new bound
        // falsely reports that the sender was not constrained by it.
        let cwnd_limited_by_inflight_longterm =
            self.is_cwnd_limited && self.cwnd >= self.inflight_longterm;
        let inflight_reached_inflight_longterm = self.inflight >= self.inflight_longterm
            || self.inflight.saturating_add(self.smss) > self.inflight_longterm;
        if self.adapt_long_term_model() {
            return;
        }
        let state = self.state;
        match state {
            BbrState::ProbeBw(ProbeBwSubstate::Down) => {
                if self.maybe_enter_probe_bw_refill(now) {
                    return;
                }
                if self.maybe_update_budget_and_time_to_cruise() {
                    self.start_probe_bw_cruise();
                }
            }
            BbrState::ProbeBw(ProbeBwSubstate::Cruise) if self.maybe_enter_probe_bw_refill(now) => {
            }
            BbrState::ProbeBw(ProbeBwSubstate::Refill) if self.round_start => {
                self.bw_probe_samples = true;
                self.start_probe_bw_up();
            }
            BbrState::ProbeBw(ProbeBwSubstate::Up)
                if self.maybe_go_down(
                    inflight_reached_inflight_longterm,
                    cwnd_limited_by_inflight_longterm,
                ) =>
            {
                self.arm_max_bw_advance(MaxBwAdvanceSource::ProbeUp);
                self.prev_probe_too_high = false;
                self.start_probe_bw_down(now);
            }
            _ => {}
        }
    }

    /// equivalent to BBRAdaptLongTermModel <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    fn adapt_long_term_model(&mut self) -> bool {
        let max_bw_advanced = self.maybe_advance_max_bw_filter();
        if self.ack_phase == AckPhase::ProbeStarting && self.round_start {
            self.ack_phase = AckPhase::ProbeFeedback;
        }
        if self.ack_phase == AckPhase::ProbeStopping && self.round_start {
            self.bw_probe_samples = false;
            self.ack_phase = AckPhase::Init;
        }
        // A precautionary ProbeUP requests an accelerated replacement probe, but that request
        // cannot bypass the completed probe's evidence boundary. Tie acceleration to the exact
        // eligible round that consumes the pending edge, independently of ACK-phase cleanup.
        if max_bw_advanced
            && matches!(self.state, BbrState::ProbeBw(_))
            && self.prev_probe_precautionary
            && !self.prev_probe_too_high
        {
            return self.start_probe_bw_refill();
        }
        if !self.is_inflight_too_high() {
            if self.inflight_longterm == u64::MAX {
                return false;
            }
            if let Some(rate_sample) = self.rs {
                if rate_sample.tx_in_flight > self.inflight_longterm {
                    self.inflight_longterm = rate_sample.tx_in_flight;
                }
            }
            if self.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                self.probe_inflight_long_term_upward();
            }
        }
        false
    }

    /// equivalent to BBRAdvanceMaxBwFilter <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.6>
    fn advance_max_bw_filter(&mut self) {
        self.cycle_count = self.cycle_count.saturating_add(1);
    }

    fn arm_max_bw_advance(&mut self, source: MaxBwAdvanceSource) {
        debug_assert!(
            self.max_bw_advance_pending.is_none(),
            "a ProbeBW_UP epoch boundary is already pending"
        );
        self.max_bw_advance_pending = Some(source);
    }

    fn maybe_advance_max_bw_filter(&mut self) -> bool {
        if !self.round_start || !matches!(self.state, BbrState::ProbeBw(_)) {
            return false;
        }
        let Some(rate_sample) = self.rs else {
            return false;
        };
        if rate_sample.is_app_limited || self.max_bw_advance_pending.is_none() {
            return false;
        }

        // This is the first ordinary feedback round after a genuine ProbeBW_UP exit. Once
        // consumed, the boundary is irreversible: rolling cycle_count back after later samples
        // would relabel or discard valid evidence.
        self.max_bw_advance_pending = None;
        self.advance_max_bw_filter();
        true
    }

    fn cancel_spurious_max_bw_advance(&mut self, transaction: RecoveryTransactionId) {
        if self.max_bw_advance_pending == Some(MaxBwAdvanceSource::Loss(transaction)) {
            self.max_bw_advance_pending = None;
        }
    }

    /// equivalent to BBRIsTimeToProbeBW <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-6>
    fn maybe_enter_probe_bw_refill(&mut self, now: Instant) -> bool {
        if self.has_elapsed_in_phase(self.bw_probe_wait, now)
            || self.is_reno_coexistence_probe_time()
        {
            return self.start_probe_bw_refill();
        }
        false
    }

    /// equivalent to BBRHasElapsedInPhase <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    fn has_elapsed_in_phase(&mut self, interval: Duration, now: Instant) -> bool {
        if let Some(cycle_stamp) = self.cycle_stamp {
            now > cycle_stamp.checked_add(interval).unwrap_or(cycle_stamp)
        } else {
            true
        }
    }

    /// equivalent to BBRIsRenoCoexistenceProbeTime <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-6>
    ///
    /// `reno_bdp = min(BBR.bdp, C.cwnd)` is a packet count in the spec, which quotes the BDPs it
    /// bounds against in packets ("25Mbps * 30 ms / (1514 bytes) ~= 62 packets"), so convert from
    /// bytes before comparing against a round count. Without a BDP estimate there is no
    /// Reno-equivalent round count to respect, and probing is left to `bw_probe_wait`.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.3.8.2>
    fn is_reno_coexistence_probe_time(&self) -> bool {
        let reno_rounds = self.target_inflight() / self.smss;
        if reno_rounds == 0 {
            return false;
        }
        let rounds = Ord::min(reno_rounds, self.reno_rounds_bound);
        self.rounds_since_bw_probe >= rounds
    }

    /// equivalent to BBRStartProbeBW_REFILL <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-4>
    fn start_probe_bw_refill(&mut self) -> bool {
        // A completed ProbeUP owns one pending max-BW epoch boundary until the first ordinary
        // non-app-limited feedback round consumes it. Centralizing this gate prevents every
        // time-, Reno-, precautionary-, and recovery-driven entry from starting another probe
        // that could overwrite the first edge's recovery provenance. ProbeRTT remains free to
        // interrupt the wait; its app-limited exit residue cannot bypass this gate either.
        if self.max_bw_advance_pending.is_some() {
            return false;
        }
        self.reset_short_term_model();
        self.bw_probe_up_rounds = 0;
        self.bw_probe_up_acks = 0;
        self.prev_probe_precautionary = false;
        self.ack_phase = AckPhase::Refilling;
        self.start_round();
        self.cwnd_gain = self.default_cwnd_gain;
        self.pacing_gain = self.default_pacing_gain;
        self.state = BbrState::ProbeBw(ProbeBwSubstate::Refill);
        true
    }

    /// equivalent to BBRIsTimeToCruise <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    fn maybe_update_budget_and_time_to_cruise(&mut self) -> bool {
        if self.inflight > self.inflight_with_headroom() {
            return false;
        }
        if self.inflight > self.get_inflight(1.0) {
            return false;
        }
        true
    }

    /// equivalent to BBRInflight <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2-2>
    fn get_inflight(&mut self, gain: f64) -> u64 {
        let inflight_cap = self.operational_bdp_multiple(self.max_bw, gain);
        self.quantization_budget(inflight_cap)
    }

    /// equivalent to BBRIsTimeToGoDown <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-6>
    fn maybe_go_down(
        &mut self,
        inflight_reached_inflight_longterm: bool,
        cwnd_limited_by_inflight_longterm: bool,
    ) -> bool {
        if self.prev_probe_too_high && inflight_reached_inflight_longterm {
            self.prev_probe_precautionary = true;
            return true;
        }
        if cwnd_limited_by_inflight_longterm {
            self.reset_full_bw();
            if let Some(rate_sample) = self.rs {
                self.full_bw = self.model_delivery_rate(rate_sample);
            }
        } else if self.full_bw_now {
            return true;
        }
        false
    }

    /// equivalent to BBRProbeInflightLongtermUpward <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    fn probe_inflight_long_term_upward(&mut self) {
        if !self.is_cwnd_limited || self.cwnd < self.inflight_longterm {
            return;
        }
        if let Some(rate_sample) = self.rs {
            self.bw_probe_up_acks += rate_sample.newly_acked;
        }
        if self.bw_probe_up_acks >= self.probe_up_cnt && self.probe_up_cnt > 0 {
            let delta = self.bw_probe_up_acks / self.probe_up_cnt;
            self.bw_probe_up_acks -= delta * self.probe_up_cnt;
            self.inflight_longterm += delta;
        }
        if self.round_start {
            self.raise_inflight_long_term_slope();
        }
    }

    /// equivalent to BBRUpdateMinRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.4.3>
    ///
    /// The draft stamps `probe_rtt_min_stamp` at connection init, so the first ProbeRTT falls due
    /// one `probe_rtt_interval` later. Before the first ack there is no RTT sample to stamp, so an
    /// unset stamp counts as not yet expired and the first sample starts the interval. Counting it
    /// as expired instead would dip every connection into ProbeRTT on its very first ack, and so
    /// into `min_pipe_cwnd`, since `bw` is still 0.
    fn update_min_rtt(&mut self, now: Instant) {
        self.probe_rtt_expired = match self.probe_rtt_min_stamp {
            Some(probe_rtt_min_stamp) => {
                now > probe_rtt_min_stamp
                    .checked_add(self.probe_rtt_interval)
                    .unwrap_or(probe_rtt_min_stamp)
            }
            None => false,
        };
        if let Some(rate_sample) = self.rs {
            if rate_sample.rtt >= Duration::from_secs(0)
                && (rate_sample.rtt < self.probe_rtt_min_delay || self.probe_rtt_expired)
            {
                self.probe_rtt_min_delay = rate_sample.rtt;
                self.probe_rtt_min_stamp = Some(now);
            }
        }

        let min_rtt_expired;
        if let Some(min_rtt_stamp) = self.min_rtt_stamp {
            min_rtt_expired = now
                > min_rtt_stamp
                    .checked_add(Duration::from_secs(MIN_RTT_FILTER_LEN))
                    .unwrap_or(min_rtt_stamp);
        } else {
            min_rtt_expired = true;
        }
        if self.probe_rtt_min_delay < self.min_rtt || min_rtt_expired {
            self.min_rtt = self.probe_rtt_min_delay;
            self.min_rtt_stamp = self.probe_rtt_min_stamp;
        }
    }

    /// Commit one independent low-flight ACK-epoch observation. Normal queued
    /// Startup/ProbeBW ACKs never reach this function. The bounded upper median
    /// is deliberately symmetric: two consistent votes adapt up or down, while
    /// one sparse/reordered fast-tail or queued outlier cannot move an
    /// established estimate. Before two votes, ordinary flight falls back to
    /// raw `min_rtt`, preserving the pre-extension bootstrap behavior.
    fn update_inflight_rtt(&mut self, sample: Duration) {
        if self.inflight_rtt_filter.len() == OPERATIONAL_RTT_FILTER_SAMPLES {
            self.inflight_rtt_filter.pop_front();
        }
        self.inflight_rtt_filter.push_back(sample);
        if self.inflight_rtt_filter.len() < 2 {
            return;
        }

        let mut samples = [Duration::ZERO; OPERATIONAL_RTT_FILTER_SAMPLES];
        let sample_count = self.inflight_rtt_filter.len();
        for (slot, sample) in samples
            .iter_mut()
            .zip(self.inflight_rtt_filter.iter().copied())
        {
            *slot = sample;
        }
        samples[..sample_count].sort_unstable();
        self.inflight_rtt = samples[sample_count / 2];
    }

    /// Retain the newest eligible packet seen across all callbacks belonging
    /// to one ACK. This is intentionally separate from `RS.last_packet`: the
    /// latter may be a newer ordinary packet sharing the same ACK.
    fn note_inflight_rtt_ack_sample(
        &mut self,
        send_time: Instant,
        space: SpaceId,
        packet_number: u64,
        rtt: Duration,
    ) {
        let replace = self.inflight_rtt_ack_epoch.is_none_or(|current| {
            send_time > current.send_time
                || (send_time == current.send_time
                    && current.space == space
                    && packet_number > current.packet_number)
        });
        if replace {
            self.inflight_rtt_ack_epoch = Some(OperationalRttAckSample {
                send_time,
                space,
                packet_number,
                rtt,
            });
        }
    }

    fn finish_inflight_rtt_ack_epoch(&mut self) {
        if let Some(sample) = self.inflight_rtt_ack_epoch.take() {
            self.update_inflight_rtt(sample.rtt);
        }
    }

    /// equivalent to BBRCheckProbeRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.4.3>
    fn check_probe_rtt(&mut self, now: Instant) {
        if self.state != BbrState::ProbeRtt && self.probe_rtt_expired && !self.idle_restart {
            self.enter_probe_rtt();
            self.save_cwnd();
            self.probe_rtt_done_stamp = None;
            self.ack_phase = AckPhase::ProbeStopping;
            self.start_round();
        }
        // The draft deliberately uses a second independent condition here:
        // HandleProbeRTT must run on the entry ACK so the first reduced-rate
        // flight is marked before it is sent.
        if self.state == BbrState::ProbeRtt {
            self.handle_probe_rtt(now);
        }
        if let Some(rate_sample) = self.rs {
            if rate_sample.delivered > 0 {
                self.idle_restart = false;
            }
        }
    }

    /// equivalent to BBRHandleProbeRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.4.3>
    fn handle_probe_rtt(&mut self, now: Instant) {
        // ProbeRTT intentionally reduces the delivery rate to measure min RTT.
        // Mark packets sent in this phase so those samples cannot lower or age
        // the ordinary max-bandwidth model.
        self.app_limited = Ord::max(self.delivered.saturating_add(self.inflight), 1);
        if self.probe_rtt_done_stamp.is_none() && self.inflight <= self.probe_rtt_cwnd() {
            self.probe_rtt_done_stamp =
                Some(now.checked_add(self.probe_rtt_duration).unwrap_or(now));
            self.probe_rtt_round_done = false;
            self.start_round();
        } else if self.probe_rtt_done_stamp.is_some() {
            if self.round_start {
                self.probe_rtt_round_done = true;
            }
            if self.probe_rtt_round_done {
                self.check_probe_rtt_done(now);
            }
        }
    }

    /// equivalent to BBREnterProbeRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4.3-4>
    fn enter_probe_rtt(&mut self) {
        self.state = BbrState::ProbeRtt;
        self.pacing_gain = self.default_pacing_gain;
        self.cwnd_gain = self.probe_rtt_cwnd_gain;
    }

    /// equivalent to BBRSaveCwnd <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.4-13>
    fn save_cwnd(&mut self) {
        if !self.loss_in_round && self.state != BbrState::ProbeRtt {
            self.prior_cwnd = self.cwnd;
        } else {
            self.prior_cwnd = Ord::max(self.prior_cwnd, self.cwnd);
        }
    }

    /// equivalent to BBRAdvanceLatestDeliverySignals <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn advance_latest_delivery_signals(&mut self) {
        if self.loss_round_start {
            if let Some(rate_sample) = self.rs {
                self.bw_latest = rate_sample.delivery_rate;
                self.inflight_latest = rate_sample.delivered;
            }
        }
    }

    /// equivalent to BBRBoundBWForModel <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn bound_bw_for_model(&mut self) {
        // gives min of both f64
        self.bw = [self.max_bw, self.bw_shortterm]
            .iter()
            .copied()
            .fold(f64::NAN, f64::min);
    }

    /// equivalent to BBRStartProbeBW_UP <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-4>
    fn start_probe_bw_up(&mut self) {
        self.ack_phase = AckPhase::ProbeStarting;
        self.start_round();
        self.reset_full_bw();
        if let Some(rate_sample) = self.rs {
            self.full_bw = self.model_delivery_rate(rate_sample);
        }
        self.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        self.pacing_gain = self.probe_bw_up_pacing_gain;
        self.cwnd_gain = self.probe_bw_up_cwnd_gain;
        self.raise_inflight_long_term_slope();
    }

    /// equivalent to BBRResetFullBW <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.2-4>
    fn reset_full_bw(&mut self) {
        self.startup_pace = StartupPace::Initial;
        self.full_bw = 0.0;
        self.full_bw_count = 0;
        self.full_bw_now = false;
    }

    /// equivalent to BBRRaiseInflightLongtermSlope <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    fn raise_inflight_long_term_slope(&mut self) {
        let growth_this_round = self
            .smss
            .checked_shl(self.bw_probe_up_rounds)
            .unwrap_or(u64::MAX);
        self.bw_probe_up_rounds =
            Ord::min(self.bw_probe_up_rounds + 1, MAX_LONG_TERM_PROBE_UP_ROUNDS);
        self.probe_up_cnt = Ord::max(self.cwnd / growth_this_round, 1);
    }

    /// equivalent to BBRHandleRestartFromIdle <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.4.1>
    fn handle_restart_from_idle(&mut self, now: Instant) {
        if self.inflight == 0 && self.app_limited != 0 {
            self.idle_restart = true;
            self.extra_acked_interval_start = Some(now);
            match self.state {
                BbrState::ProbeBw(_) => {
                    self.set_pacing_rate_with_gain(1.0);
                }
                BbrState::ProbeRtt => {
                    self.check_probe_rtt_done(now);
                }
                _ => {}
            }
        }
    }

    /// equivalent to BBRCheckProbeRTTDone <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4.3-4>
    fn check_probe_rtt_done(&mut self, now: Instant) {
        if let Some(probe_rtt_done_stamp) = self.probe_rtt_done_stamp {
            if now > probe_rtt_done_stamp {
                self.probe_rtt_min_stamp = Some(now);
                self.restore_cwnd();
                self.exit_probe_rtt(now);
            }
        }
    }

    /// equivalent to BBRRestoreCwnd <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.4-13>
    fn restore_cwnd(&mut self) {
        self.cwnd = Ord::max(self.cwnd, self.prior_cwnd);
    }

    /// equivalent to BBRExitProbeRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4.4>
    fn exit_probe_rtt(&mut self, now: Instant) {
        self.reset_short_term_model();
        if self.full_bw_reached {
            self.start_probe_bw_down(now);
            self.start_probe_bw_cruise();
        } else {
            self.enter_startup();
        }
    }

    /// equivalent to BBRStartProbeBW_CRUISE <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4.4-4>
    fn start_probe_bw_cruise(&mut self) {
        self.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        self.pacing_gain = self.default_pacing_gain;
        self.cwnd_gain = self.default_cwnd_gain;
    }

    /// equivalent to BBREnterStartup <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.1.1-3>
    fn enter_startup(&mut self) {
        self.state = BbrState::Startup;
        self.pacing_gain = self.startup_pacing_gain;
        self.cwnd_gain = self.default_cwnd_gain;
    }

    /// equivalent to BBRUpdateControlParameters <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.2.3>
    fn update_control_parameters(&mut self) {
        self.set_pacing_rate();
        self.set_send_quantum();
        self.set_cwnd();
    }

    /// equivalent to BBRSetCwnd <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.6>
    fn set_cwnd(&mut self) {
        self.update_max_inflight();
        if self.full_bw_reached {
            if let Some(rate_sample) = self.rs {
                self.cwnd = Ord::min(
                    self.cwnd.saturating_add(rate_sample.newly_acked),
                    self.max_inflight,
                );
            } else {
                self.cwnd = Ord::min(self.cwnd, self.max_inflight);
            }
        } else if self.cwnd < self.max_inflight || self.delivered < self.initial_cwnd {
            if let Some(rate_sample) = self.rs {
                self.cwnd = self.cwnd.saturating_add(rate_sample.newly_acked);
            }
        }
        self.cwnd = Ord::max(self.cwnd, self.min_pipe_cwnd);
        self.bound_cwnd_for_probe_rtt();
        self.bound_cwnd_for_model();
    }

    /// equivalent to BBRUpdateMaxInflight <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2-2>
    fn update_max_inflight(&mut self) {
        // ProbeRTT alone targets raw propagation BDP. Every ordinary phase
        // applies its full cwnd gain to experienced low-flight BDP; applying
        // gain only to raw headroom would structurally prevent ProbeUP/Startup
        // from realizing their intended gain when raw and operational RTT differ.
        let mut inflight_cap = if self.state == BbrState::ProbeRtt {
            self.bdp_multiple(self.max_bw, self.cwnd_gain)
        } else {
            self.operational_bdp_multiple(self.max_bw, self.cwnd_gain)
        };
        inflight_cap = inflight_cap.saturating_add(self.extra_acked);
        self.max_inflight = self.quantization_budget(inflight_cap);
    }

    /// equivalent to BBRQuantizationBudget <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2-2>
    fn quantization_budget(&mut self, inflight_cap: u64) -> u64 {
        self.update_offload_budget();
        let mut inflight_cap = Ord::max(inflight_cap, self.offload_budget);
        inflight_cap = Ord::max(inflight_cap, self.min_pipe_cwnd);
        if self.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
            inflight_cap = inflight_cap.saturating_add(2 * self.smss);
        }
        inflight_cap
    }

    /// equivalent to BBRUpdateOffloadBudget for QUIC per
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.8.2>.
    ///
    /// The delayed-ACK term accounts for the QUIC ACK frequency extension:
    /// `min(Ack-Eliciting Threshold, Requested Max Ack Delay * BBR.max_bw)`.
    fn update_offload_budget(&mut self) {
        let base = self.send_quantum;

        // Ack-Eliciting Threshold is a packet count in the ACK_FREQUENCY frame; convert to
        // bytes using the current SMSS. A threshold of 0 requires an immediate ACK per packet,
        // so the delayed-ACK term contributes nothing in that case.
        let threshold_bytes = self.ack_eliciting_threshold.saturating_mul(self.smss);
        let delay_bytes = (self.max_ack_delay.as_secs_f64() * self.max_bw).round() as u64;
        let delayed_ack_term = Ord::min(threshold_bytes, delay_bytes);

        self.offload_budget = base.saturating_add(delayed_ack_term);
    }

    /// equivalent to BBRBoundCwndForProbeRTT <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.5-1>
    fn bound_cwnd_for_probe_rtt(&mut self) {
        if self.state == BbrState::ProbeRtt {
            self.cwnd = Ord::min(self.cwnd, self.probe_rtt_cwnd());
        }
    }

    /// equivalent to BBRProbeRTTCwnd <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.5-1>
    fn probe_rtt_cwnd(&mut self) -> u64 {
        let mut probe_rtt_cwnd = self.bdp_multiple(self.bw, self.probe_rtt_cwnd_gain);
        probe_rtt_cwnd = Ord::max(probe_rtt_cwnd, self.min_pipe_cwnd);
        probe_rtt_cwnd
    }

    /// equivalent to BBRBDPMultiple <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2-2>
    fn bdp_multiple(&mut self, bw: f64, gain: f64) -> u64 {
        if self.min_rtt == Duration::from_secs(u64::MAX) {
            return self.initial_cwnd;
        }
        self.bdp = self.propagation_bdp(bw);
        (gain * self.bdp as f64) as u64
    }

    /// Raw propagation BDP retained explicitly for RFC min/probe semantics.
    fn propagation_bdp(&self, bw: f64) -> u64 {
        if self.min_rtt == Duration::from_secs(u64::MAX) {
            return self.initial_cwnd;
        }
        (bw * self.min_rtt.as_secs_f64()).round() as u64
    }

    /// One ordinary feedback flight. Before two credible low-flight ACK
    /// epochs exist, this falls back to raw propagation delay and is therefore
    /// no worse than the pre-extension bootstrap model.
    fn operational_bdp(&self, bw: f64) -> u64 {
        let operational_rtt = if self.inflight_rtt == Duration::from_secs(u64::MAX) {
            self.min_rtt
        } else {
            self.inflight_rtt
        };
        if operational_rtt == Duration::from_secs(u64::MAX) {
            return self.initial_cwnd;
        }
        (bw * operational_rtt.as_secs_f64()).round() as u64
    }

    /// Apply the phase's complete flight gain to the same operational BDP.
    /// This is algebraically identical to draft BBR when operational and raw
    /// RTT agree, while preserving the meaning of 1.25x/2x gains otherwise.
    fn operational_bdp_multiple(&mut self, bw: f64, gain: f64) -> u64 {
        if self.min_rtt == Duration::from_secs(u64::MAX) {
            return self.initial_cwnd;
        }
        self.bdp = self.propagation_bdp(bw);
        (gain * self.operational_bdp(bw) as f64) as u64
    }

    /// equivalent to BBRBoundCwndForModel <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.7>
    fn bound_cwnd_for_model(&mut self) {
        let mut cap = u64::MAX;
        match self.state {
            BbrState::ProbeRtt => {
                cap = self.inflight_with_headroom();
            }
            BbrState::ProbeBw(ProbeBwSubstate::Cruise) => {
                cap = self.inflight_with_headroom();
            }
            BbrState::ProbeBw(_) => {
                cap = self.inflight_longterm;
            }
            _ => {}
        }
        cap = Ord::min(cap, self.inflight_shortterm);
        cap = Ord::max(cap, self.min_pipe_cwnd);
        self.cwnd = Ord::min(self.cwnd, cap);
    }

    /// equivalent to BBRInflightWithHeadroom <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    fn inflight_with_headroom(&self) -> u64 {
        if self.inflight_longterm == u64::MAX {
            return u64::MAX;
        }
        let total_headroom = Ord::max(self.smss, (HEADROOM * self.inflight_longterm as f64) as u64);
        if let Some(inflight_with_headroom) = self.inflight_longterm.checked_sub(total_headroom) {
            Ord::max(inflight_with_headroom, self.min_pipe_cwnd)
        } else {
            self.min_pipe_cwnd
        }
    }

    /// equivalent to BBRSetPacingRate <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.2-7>
    fn set_pacing_rate(&mut self) {
        self.set_pacing_rate_with_gain(self.pacing_gain);
    }

    /// equivalent to BBRSetPacingRateWithGain <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.2-7>
    fn set_pacing_rate_with_gain(&mut self, gain: f64) {
        // The provisional pace can exceed the measured pipe indefinitely
        // while application limitation prevents a full-pipe conclusion.
        // Rebase at the existing upward probe gain, retaining a positive
        // capacity probe and any lower gain such as ProbeRTT.
        let bounded =
            self.startup_pace == StartupPace::Probing && !self.full_bw_reached && self.bw > 0.0;
        let gain = if bounded {
            gain.min(self.probe_bw_up_pacing_gain)
        } else {
            gain
        };
        let rate = gain * self.bw * (100.0 - self.pacing_margin_percent) / 100.0;
        if self.full_bw_reached || bounded || rate > self.pacing_rate {
            self.pacing_rate = rate;
        }
    }

    /// equivalent to BBRSetSendQuantum <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.6.3>
    fn set_send_quantum(&mut self) {
        // C.pacing_rate is in bytes/sec, so multiplying by 1ms is dividing by 1000.
        let mut quantum = (self.pacing_rate / 1000.0) as u64;
        quantum = Ord::min(quantum, HIGH_PACE_MAX_QUANTUM);
        quantum = Ord::max(quantum, 2 * self.smss);
        self.send_quantum = quantum;
    }

    /// equivalent to IsNewestPacket <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-4.1.2.3-3>
    ///
    /// The `P.packet_id > RS.last_acked_packet_id` tie-break only orders two packets of the same
    /// space, since every space numbers independently from zero.
    fn is_newest_packet(&self, send_time: Instant, space: SpaceId, end_seq: u64) -> bool {
        if let Some(first_send_time) = self.first_send_time {
            if send_time > first_send_time {
                return true;
            }
            if send_time == first_send_time {
                if let Some(rate_sample) = self.rs {
                    if rate_sample.last_packet.space == space && end_seq > rate_sample.last_end_seq
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn packet_epoch_next(&self) -> u8 {
        self.packet_epoch.wrapping_add(1)
    }

    fn packet_is_visible(&self, packet: &BbrPacket) -> bool {
        if packet.retired {
            return false;
        }
        !self.packet_epochs_enabled
            || !packet.acknowledged
            || packet.stale == self.packet_epoch
            || packet.stale == self.packet_epoch_next()
    }

    #[cfg(test)]
    fn packet_is_stale_snapshot(&self, packet: &BbrPacket) -> bool {
        if self.packet_epochs_enabled {
            packet.acknowledged && packet.stale == self.packet_epoch
        } else {
            packet.stale != 0
        }
    }

    fn packet_index(&self, space: SpaceId, packet_number: u64) -> Option<usize> {
        let packets = &self.packets[space as usize];
        let front = packets.front()?;
        if packet_number < front.packet_number {
            return None;
        }
        let guess = usize::try_from(packet_number - front.packet_number).ok();
        let index = match guess.and_then(|idx| packets.get(idx).map(|p| (idx, p.packet_number))) {
            Some((idx, pn)) if pn == packet_number => idx,
            _ => packets
                .binary_search_by_key(&packet_number, |packet| packet.packet_number)
                .ok()?,
        };
        self.packet_is_visible(&packets[index]).then_some(index)
    }

    /// Convert the existing queues in place. The byte formerly used as a bool becomes the tag;
    /// no second packet store or per-packet metadata allocation is created.
    fn upgrade_packet_epochs(&mut self) {
        debug_assert!(!self.packet_epochs_enabled);
        #[cfg(test)]
        {
            self.packet_epoch_migration_visits +=
                self.packets.iter().map(VecDeque::len).sum::<usize>();
        }
        self.packet_epochs_enabled = true;
        self.packet_epoch = 0;
        self.packet_epoch_since_sweep = 0;
        self.packet_epoch_current = [0; 3];
        self.packet_epoch_previous = [0; 3];
        self.packet_epoch_dead = [0; 3];

        let next = self.packet_epoch_next();
        for (space, packets) in self.packets.iter_mut().enumerate() {
            for packet in packets {
                if packet.acknowledged {
                    if packet.stale != 0 {
                        packet.stale = self.packet_epoch;
                        if !packet.retired {
                            self.packet_epoch_previous[space] += 1;
                        }
                    } else {
                        packet.stale = next;
                        if !packet.retired {
                            self.packet_epoch_current[space] += 1;
                        }
                    }
                } else {
                    packet.stale = 0;
                }
                if packet.retired {
                    self.packet_epoch_dead[space] += 1;
                }
            }
        }

        for space in 0..self.packets.len() {
            self.compact_packet_epoch_space(space, false);
        }
    }

    fn packet_epoch_remove_authority(&mut self, space: usize, packet: BbrPacket) {
        if !self.packet_epochs_enabled || !packet.acknowledged || packet.retired {
            return;
        }
        if packet.stale == self.packet_epoch_next() {
            self.packet_epoch_current[space] = self.packet_epoch_current[space]
                .checked_sub(1)
                .expect("current ACK epoch count must include every visible tagged packet");
        } else {
            debug_assert_eq!(packet.stale, self.packet_epoch);
            self.packet_epoch_previous[space] = self.packet_epoch_previous[space]
                .checked_sub(1)
                .expect("previous ACK epoch count must include every visible tagged packet");
        }
    }

    fn packet_epoch_absent(packet: &BbrPacket, epoch: u8, next: u8) -> bool {
        packet.retired || (packet.acknowledged && packet.stale != epoch && packet.stale != next)
    }

    fn compact_packet_epoch_space(&mut self, space: usize, force: bool) {
        let epoch = self.packet_epoch;
        let next = self.packet_epoch_next();
        let packets = &mut self.packets[space];
        let dead = &mut self.packet_epoch_dead[space];

        while packets
            .front()
            .is_some_and(|packet| Self::packet_epoch_absent(packet, epoch, next))
        {
            let _ = packets.pop_front();
            *dead = dead.checked_sub(1).expect("front tombstone counted as dead");
        }
        while packets
            .back()
            .is_some_and(|packet| Self::packet_epoch_absent(packet, epoch, next))
        {
            let _ = packets.pop_back();
            *dead = dead.checked_sub(1).expect("back tombstone counted as dead");
        }

        let threshold = packets.len() / PACKET_EPOCH_DEAD_DENOMINATOR
            + usize::from(packets.len() % PACKET_EPOCH_DEAD_DENOMINATOR != 0);
        if *dead != 0 && (force || *dead >= threshold) {
            #[cfg(test)]
            {
                self.packet_epoch_cleanup_visits += packets.len();
            }
            packets.retain(|packet| !Self::packet_epoch_absent(packet, epoch, next));
            *dead = 0;
        }
    }

    fn maybe_demote_empty_packet_epochs(&mut self) {
        if self.packet_epochs_enabled && self.packets.iter().all(VecDeque::is_empty) {
            debug_assert_eq!(self.packet_epoch_current, [0; 3]);
            debug_assert_eq!(self.packet_epoch_previous, [0; 3]);
            debug_assert_eq!(self.packet_epoch_dead, [0; 3]);
            // A pending bit only requests storage compaction at loss-batch end. If terminal
            // endpoints or a density-triggered compaction already emptied every queue, there is
            // no remaining work for that later callback.
            self.packet_retirement_pending = [false; 3];
            self.packet_epochs_enabled = false;
            self.packet_epoch = 0;
            self.packet_epoch_since_sweep = 0;
            self.packet_epoch_current = [0; 3];
            self.packet_epoch_previous = [0; 3];
            self.packet_epoch_dead = [0; 3];
        }
    }

    fn retire_packet_snapshot(&mut self, space: SpaceId, index: usize, actual_loss: bool) {
        let space_index = space as usize;
        let packets_len = self.packets[space_index].len();
        let packet = self.packets[space_index][index];

        if self.packet_epochs_enabled {
            self.packet_epoch_remove_authority(space_index, packet);
            if index == 0 {
                let _ = self.packets[space_index].pop_front();
            } else if index + 1 == packets_len {
                let _ = self.packets[space_index].pop_back();
            } else {
                // Logical absence is immediate. Physical movement is amortized by the 1/8 bound.
                self.packets[space_index][index].retired = true;
                self.packet_epoch_dead[space_index] += 1;
                if actual_loss {
                    self.packet_retirement_pending[space_index] = true;
                }
            }
            self.compact_packet_epoch_space(space_index, false);
            self.maybe_demote_empty_packet_epochs();
        } else {
            let packets = &mut self.packets[space_index];
            if index == 0 {
                let _ = packets.pop_front();
            } else if index + 1 == packets.len() {
                let _ = packets.pop_back();
            } else if actual_loss {
                // Repeated middle removals can move the same retained ACK prefix quadratically.
                // Keep its ordering and evidence intact; compact these terminal slots once below.
                packets[index].retired = true;
                self.packet_retirement_pending[space_index] = true;
            } else {
                // Preserve the original immediate ECN removal in the small-store path.
                let _ = packets.remove(index);
            }
        }
    }

    fn compact_retired_packet_snapshots(&mut self) {
        if self.packet_epochs_enabled {
            for space in 0..self.packets.len() {
                if self.packet_retirement_pending[space] {
                    self.compact_packet_epoch_space(space, false);
                    self.packet_retirement_pending[space] = false;
                }
            }
            self.maybe_demote_empty_packet_epochs();
        } else {
            for (packets, pending) in self
                .packets
                .iter_mut()
                .zip(self.packet_retirement_pending.iter_mut())
            {
                if *pending {
                    packets.retain(|packet| !packet.retired);
                    *pending = false;
                }
            }
        }
    }

    /// equivalent to BBRHandleLostPacket <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-11>
    fn process_lost_packet(
        &mut self,
        packet_index: usize,
        space: SpaceId,
        now: Instant,
        actual_loss: bool,
    ) -> Option<RecoveryTransactionId> {
        let p = self.packets[space as usize][packet_index];
        if self.enter_recovery(now, p.send_time) {
            self.save_state_upon_loss();
        }
        let transaction = (self.undo_transaction == self.recovery_transaction)
            .then_some(self.undo_transaction)
            .flatten();
        let covered_by_raw_batch = self.loss_budget_batch_raw_action_taken;
        if self.loss_compensation_floor > 0.0 && actual_loss {
            self.record_loss_budget_packet(
                Some(p),
                transaction,
                p.size as u64,
                space,
                p.packet_number,
            );
        }
        if covered_by_raw_batch {
            self.retire_packet_snapshot(space, packet_index, actual_loss);
            return self.undo_transaction;
        }
        self.record_loss_round_evidence(p);
        self.note_loss(space, p.packet_number);
        if !self.bw_probe_samples {
            self.retire_packet_snapshot(space, packet_index, actual_loss);
            return self.undo_transaction;
        }
        if let Some(mut rate_sample) = self.rs {
            rate_sample.tx_in_flight = p.tx_in_flight;
            rate_sample.lost = self.lost.saturating_sub(p.lost);
            rate_sample.is_app_limited = p.is_app_limited;
            self.rs = Some(rate_sample);
            if self.is_inflight_too_high() {
                let inflight_at_loss = self.inflight_at_loss(p.size as u64);
                let raw_authority = self.loss_compensation_floor == 0.0
                    || self.explicit_congestion_in_round
                    || self.loss_round_evidence_unknown;
                if raw_authority {
                    rate_sample.tx_in_flight = inflight_at_loss;
                    self.rs = Some(rate_sample);
                    self.handle_inflight_too_high(now);
                }
            }
        }
        self.retire_packet_snapshot(space, packet_index, actual_loss);
        self.undo_transaction
    }

    /// equivalent to BBRNoteLoss <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-11>
    ///
    /// `loss_events_in_round` counts discontiguous lost sequence ranges, not lost packets, so a
    /// contiguous burst of packet numbers is one event. Losses are reported in ascending packet
    /// number order within a packet number space, so a range ends wherever the next lost packet
    /// number is not the successor of the previous one.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.3.1.3>
    fn note_loss(&mut self, space: SpaceId, packet_number: u64) {
        if !self.loss_in_round {
            self.loss_round_delivered = self.delivered;
        }
        self.loss_in_round = true;
        let continues_range = self
            .last_lost_packet
            .is_some_and(|(s, pn)| s == space && packet_number == pn.saturating_add(1));
        if !continues_range {
            self.loss_events_in_round = self.loss_events_in_round.saturating_add(1);
        }
        self.last_lost_packet = Some((space, packet_number));
    }

    /// equivalent to BBRSaveStateUponLoss
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.5.11.1>
    ///
    /// Called exactly once when RFC 9002 starts a recovery episode. The model
    /// snapshot is episode-scoped; individual later packet-loss declarations
    /// in the same episode must not overwrite it.
    fn save_state_upon_loss(&mut self) {
        self.save_cwnd();
        if self.loss_journal_raw_only {
            return;
        }
        self.undo_state = None;
        self.undo_transaction = self.recovery_transaction;
        self.undo_bw_shortterm = self.bw_shortterm;
        self.undo_inflight_shortterm = self.inflight_shortterm;
        self.undo_inflight_longterm = self.inflight_longterm;
        self.undo_loss_budget_raw_authority_generation = self.loss_budget_raw_authority_generation;
        self.undo_loss_budget_had_open_predecessor = self
            .loss_budget_records
            .iter()
            .any(|record| record.loss_round_open);
    }

    /// equivalent to IsInflightTooHigh <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-1>
    fn is_inflight_too_high(&self) -> bool {
        if let Some(rate_sample) = self.rs {
            return rate_sample.lost as f64
                > rate_sample.tx_in_flight as f64 * self.effective_probe_loss_thresh();
        }
        false
    }

    /// Apply one completed-round compensated-loss decision during ProbeUP. The population policy
    /// has no authoritative per-packet crossing point, so it uses the draft's beta-scaled target
    /// rather than retaining an open-round sample that can outlive its evidence epoch.
    fn apply_compensated_probe_response(&mut self, now: Instant, is_app_limited: bool) {
        if !self.bw_probe_samples {
            return;
        }
        self.handle_inflight_too_high_with_sample(now, 0, is_app_limited);
    }

    /// equivalent to BBRInflightAtLoss <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-11>
    /// We check at what prefix of packet did losses exceed `loss_thresh`
    fn inflight_at_loss(&mut self, packet_size: u64) -> u64 {
        let Some(rate_sample) = self.rs else {
            return 0;
        };
        let inflight_prev = rate_sample.tx_in_flight.saturating_sub(packet_size) as f64;
        let lost_prev = rate_sample.lost.saturating_sub(packet_size) as f64;
        let loss_thresh = self.effective_probe_loss_thresh();
        let lost_prefix = (loss_thresh * inflight_prev - lost_prev) / (1.0 - loss_thresh);
        (inflight_prev + lost_prefix) as u64
    }

    /// equivalent to BBRHandleInflightTooHigh <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-1>
    fn handle_inflight_too_high(&mut self, now: Instant) {
        let Some(rate_sample) = self.rs else {
            return;
        };
        self.handle_inflight_too_high_with_sample(
            now,
            rate_sample.tx_in_flight,
            rate_sample.is_app_limited,
        );
    }

    fn handle_inflight_too_high_with_sample(
        &mut self,
        now: Instant,
        tx_in_flight: u64,
        is_app_limited: bool,
    ) {
        self.prev_probe_too_high = true;
        self.bw_probe_samples = false;
        if !is_app_limited {
            self.inflight_longterm =
                Ord::max(tx_in_flight, (self.target_inflight() as f64 * BETA) as u64);
        }

        if self.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
            let source = self
                .undo_transaction
                .map(MaxBwAdvanceSource::Loss)
                .unwrap_or(MaxBwAdvanceSource::ProbeUp);
            self.arm_max_bw_advance(source);
            if !self.loss_journal_raw_only {
                self.undo_state = Some(BbrState::ProbeBw(ProbeBwSubstate::Up));
            }
            self.start_probe_bw_down(now);
        }
    }

    /// equivalent to BBRTargetInflight <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-6>
    fn target_inflight(&self) -> u64 {
        Ord::min(self.operational_bdp(self.max_bw), self.cwnd)
    }

    /// equivalent to BBRResetShortTermModel <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn reset_short_term_model(&mut self) {
        self.bw_shortterm = f64::INFINITY;
        self.inflight_shortterm = u64::MAX;
    }

    /// equivalent to BBRStartProbeBW_DOWN <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-4>
    fn start_probe_bw_down(&mut self, now: Instant) {
        self.reset_congestion_signals();
        self.probe_up_cnt = u64::MAX;
        self.pick_probe_wait();
        self.cycle_stamp = Some(now);
        self.ack_phase = AckPhase::ProbeStopping;
        self.start_round();
        self.pacing_gain = self.probe_bw_down_pacing_gain;
        self.cwnd_gain = self.default_cwnd_gain;
        self.state = BbrState::ProbeBw(ProbeBwSubstate::Down);
    }

    /// equivalent to BBRResetCongestionSignals <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    fn reset_congestion_signals(&mut self) {
        // A ProbeUP decision consumes this loss round. Persistence reported later may re-evaluate
        // its retained probe sample with the raw threshold, but must not resurrect the consumed
        // round and apply a second short-term response.
        self.close_open_loss_round();
        self.loss_in_round = false;
        self.explicit_congestion_in_round = false;
        self.clear_loss_round_evidence();
        self.bw_latest = 0.0;
        self.inflight_latest = 0;
    }

    /// equivalent to BBRPickProbeWait <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-6>
    fn pick_probe_wait(&mut self) {
        // 0 or 1
        self.rounds_since_bw_probe = self.probe_rng.random_bool(0.5) as u64;
        self.bw_probe_wait = Duration::from_millis(
            MIN_PROBE_WAIT_MS + self.probe_rng.random_range(0..=MAX_ADDED_PROBE_WAIT_MS),
        );
        // T_reno_bound = pick_randomly_either({62, 63})
        self.reno_rounds_bound = RENO_ROUNDS_BOUNDS[self.probe_rng.random_bool(0.5) as usize];
    }

    /// equivalent to BBRStartRound <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.1-9>
    fn start_round(&mut self) {
        self.next_round_delivered = self.delivered;
    }

    /// Preserve the upstream draft test harness's compact send call while the local controller
    /// trait carries legacy delivery-snapshot inputs for BBRv1 compatibility.
    #[cfg(test)]
    fn on_packet_sent(&mut self, now: Instant, bytes: u16, packet_number: u64, space: SpaceId) {
        let prior_in_flight = self.inflight;
        // The compact controller harness models an always-backlogged connection unless a test
        // installs C.app_limited directly. Do not feed that internal delivery watermark back as a
        // fresh Quinn signal on every send: the production hook must preserve and snapshot the
        // installed marker, but only an external application state may extend it.
        let _ = <Self as Controller>::on_packet_sent(
            self,
            now,
            bytes,
            prior_in_flight,
            packet_number,
            space,
            false,
        );
    }
}
impl Controller for Bbr3 {
    fn on_packet_sent(
        &mut self,
        now: Instant,
        bytes: u16,
        prior_in_flight: u64,
        packet_number: u64,
        space: SpaceId,
        app_limited: bool,
    ) -> Option<crate::congestion::PacketDeliveryState> {
        let space_index = space as usize;
        if self.packet_epochs_enabled {
            // Reclaim enough accounted tombstones before an allocation can increase the store's
            // physical/live ratio. Empty lifetime boundaries safely return to the small path.
            self.compact_packet_epoch_space(space_index, false);
            // A sparse tombstone below the density threshold can still occupy the final slot in
            // the deque. Remove it before VecDeque grows, avoiding a capacity increase caused only
            // by dead metadata. This capacity boundary can require a full scan even when there
            // are too few tombstones to amortize it under the density rule.
            if self.packet_epoch_dead[space_index] != 0
                && self.packets[space_index].len() == self.packets[space_index].capacity()
            {
                self.compact_packet_epoch_space(space_index, true);
            }
            self.maybe_demote_empty_packet_epochs();
        }
        self.inflight = prior_in_flight;
        // Quinn's send-time signal is authoritative for whether this packet begins or extends an
        // application-limited epoch. Refresh the delivery watermark before idle-restart handling
        // and before taking P.is_app_limited. A false signal must not clear an epoch whose packets
        // are still in flight; GenerateRateSample expires that watermark after their delivery.
        if app_limited {
            self.app_limited = Ord::max(
                self.app_limited,
                Ord::max(self.delivered.saturating_add(prior_in_flight), 1),
            );
        }
        let is_initial_zero_flight =
            self.inflight == 0 && self.delivered == 0 && self.first_send_time.is_none();
        let is_idle_zero_flight = self.inflight == 0 && self.app_limited != 0;
        self.handle_restart_from_idle(now);
        if self.inflight == 0 {
            self.first_send_time = Some(now);
            self.delivered_time = Some(now);
        }
        let added_bytes = bytes as u64;
        self.inflight += added_bytes;
        self.packets[space as usize].push_back(BbrPacket {
            delivered: self.delivered,
            delivered_time: self.delivered_time.unwrap_or(now),
            first_send_time: self.first_send_time.unwrap_or(now),
            send_time: now,
            is_app_limited: self.app_limited != 0,
            is_operational_rtt_evidence: is_initial_zero_flight
                || is_idle_zero_flight
                || (self.state == BbrState::ProbeRtt && self.probe_rtt_done_stamp.is_some()),
            tx_in_flight: self.inflight,
            packet_number,
            space,
            size: bytes,
            lost: self.lost,
            acknowledged: false,
            stale: 0,
            retired: false,
            round_count: self.round_count,
        });
        #[cfg(test)]
        let epochs_disabled_for_test = self.packet_epochs_disabled_for_test;
        #[cfg(not(test))]
        let epochs_disabled_for_test = false;
        if !self.packet_epochs_enabled && !epochs_disabled_for_test {
            let physical_records: usize = self.packets.iter().map(VecDeque::len).sum();
            if physical_records > PACKET_EPOCH_UPGRADE_RECORDS {
                self.upgrade_packet_epochs();
            }
        }
        None
    }

    fn on_cwnd_limited(&mut self) {
        self.cwnd_limited_this_round = true;
    }

    /// UpdateRateSample accumulates `C.delivered` and `C.delivered_time` for every ACKed packet
    /// and chooses the most recently sent packet as the source of the per-ACK sample state.
    /// Model and control updates are deferred until `on_end_acks`, after GenerateRateSample has
    /// produced the current ACK's delivery-rate sample.
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-4.1.2.3>
    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        packet_number: u64,
        space: SpaceId,
        _app_limited: bool,
        _rtt: &RttEstimator,
    ) {
        self.check_recovery_done(sent);
        if !self.ack_epoch_open {
            // InitRateSample: do not carry packet-selection or delivery-rate state across ACKs.
            // The previous completed sample was retained only for loss detection after its ACK.
            self.rs = None;
            self.inflight_rtt_ack_epoch = None;
            self.ack_epoch_open = true;
        }
        self.delivered += bytes;
        self.delivered_time = Some(now);
        if let Some(mut rate_sample) = self.rs {
            rate_sample.newly_acked += bytes;
            self.rs = Some(rate_sample);
        }
        let p_index_result = self.packet_index(space, packet_number);
        let is_newest_packet = self.is_newest_packet(sent, space, packet_number);
        let mut inflight_rtt_sample = None;
        if let Some(p_index) = p_index_result {
            let space_index = space as usize;
            if self.packet_epochs_enabled
                && !self.packets[space_index][p_index].acknowledged
            {
                let next_epoch = self.packet_epoch_next();
                self.packets[space_index][p_index].stale = next_epoch;
                self.packet_epoch_current[space_index] += 1;
            }
            if let Some(p) = self.packets[space as usize].get_mut(p_index) {
                p.acknowledged = true;
                if p.is_operational_rtt_evidence {
                    inflight_rtt_sample =
                        Some((p.send_time, p.space, p.packet_number, now - p.send_time));
                }
                if let Some(mut rate_sample) = self.rs {
                    if is_newest_packet {
                        rate_sample.rtt = now - p.send_time;
                        rate_sample.prior_delivered = p.delivered;
                        rate_sample.is_app_limited = p.is_app_limited;
                        rate_sample.tx_in_flight = p.tx_in_flight;
                        rate_sample.lost = self.lost.saturating_sub(p.lost);
                        rate_sample.send_elapsed = p.send_time - p.first_send_time;
                        rate_sample.ack_elapsed =
                            self.delivered_time.unwrap_or(now) - p.delivered_time;
                        rate_sample.last_end_seq = packet_number;
                        self.first_send_time = Some(p.send_time);
                        rate_sample.last_packet = *p;
                        self.rs = Some(rate_sample);
                    }
                } else {
                    let rate_sample = BbrRateSample {
                        rtt: now - p.send_time,
                        interval: Duration::ZERO,
                        delivery_rate: 0.0,
                        is_app_limited: p.is_app_limited,
                        delivered: 0,
                        prior_delivered: p.delivered,
                        tx_in_flight: p.tx_in_flight,
                        send_elapsed: p.send_time - p.first_send_time,
                        ack_elapsed: self.delivered_time.unwrap_or(now) - p.delivered_time,
                        newly_acked: bytes,
                        lost: self.lost.saturating_sub(p.lost),
                        last_end_seq: packet_number,
                        last_packet: *p,
                    };
                    self.rs = Some(rate_sample);
                    self.first_send_time = Some(p.send_time);
                }
            }
        }
        if let Some((send_time, sample_space, sample_packet_number, sample_rtt)) =
            inflight_rtt_sample
        {
            self.note_inflight_rtt_ack_sample(
                send_time,
                sample_space,
                sample_packet_number,
                sample_rtt,
            );
        }
    }

    fn on_end_acks_with_delay(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest: u64,
        space: SpaceId,
        delay: Duration,
    ) {
        // RFC 9000 §19.3 attributes ACK Delay to the largest packet
        // alone. A later packet in this ACK can be the rate sample
        // even when an earlier one was the only low-flight observation.
        if let Some(sample) = self
            .inflight_rtt_ack_epoch
            .as_mut()
            .filter(|s| space == SpaceId::Data && s.space == space && s.packet_number == largest)
        {
            // Apply the RFC 9002 §5.3 minimum check to this controller's
            // operational vote. Neither the raw RTT nor the delivery
            // interval changes, even when the same packet owns both.
            sample.rtt = sample
                .rtt
                .checked_sub(delay)
                .filter(|net| !net.is_zero() && *net >= self.min_rtt)
                .unwrap_or(sample.rtt);
        }
        self.on_end_acks(now, in_flight, app_limited, Some(largest), space);
    }

    /// equivalent to GenerateRateSample <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-4.1.2.4>
    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        app_limited: bool,
        largest_packet_num_acked: Option<u64>,
        _space: SpaceId,
    ) {
        self.inflight = in_flight;
        if largest_packet_num_acked.is_some() {
            if self.app_limited != 0 && self.delivered > self.app_limited {
                self.app_limited = 0;
            }
            // The current connection state wins after an old watermark expires. Keeping this
            // independent from the expiry branch avoids one ACK-sized unmarked gap during idle
            // control traffic, which can otherwise look like a low non-app-limited Startup round.
            if app_limited {
                self.app_limited = Ord::max(self.delivered.saturating_add(self.inflight), 1);
            }
            if self.packet_epochs_enabled {
                self.packet_epoch = self.packet_epoch_next();
                self.packet_epoch_since_sweep += 1;
                let force_sweep = self.packet_epoch_since_sweep >= PACKET_EPOCH_SWEEP_INTERVAL;
                for space in 0..self.packets.len() {
                    self.packet_epoch_dead[space] += self.packet_epoch_previous[space];
                    self.packet_epoch_previous[space] = self.packet_epoch_current[space];
                    self.packet_epoch_current[space] = 0;
                    self.compact_packet_epoch_space(space, force_sweep);
                }
                if force_sweep {
                    self.packet_epoch_since_sweep = 0;
                }
                self.maybe_demote_empty_packet_epochs();
            } else {
                for packets in self.packets.iter_mut() {
                    // Old stale prefix entries need no tail compaction. Do not pop
                    // newly acknowledged entries: this ACK's ECN callback still
                    // needs their snapshots until the next ACK cleanup epoch.
                    while packets.front().is_some_and(|packet| packet.stale != 0) {
                        let _ = packets.pop_front();
                    }
                    #[cfg(test)]
                    {
                        self.packet_cleanup_reference_visits += packets.len();
                    }
                    packets.retain_mut(|p| {
                        // Retire old evidence before marking this ACK's snapshots;
                        // they must remain available for same-ACK ECN processing.
                        if p.stale != 0 {
                            return false;
                        }
                        // Leave other survivors untouched before retain_mut moves
                        // them across a removed entry during compaction.
                        if p.acknowledged {
                            p.stale = 1;
                        }
                        true
                    });
                }
            }
            if self.ack_epoch_open {
                if let Some(mut rate_sample) = self.rs {
                    rate_sample.interval =
                        Ord::max(rate_sample.send_elapsed, rate_sample.ack_elapsed);
                    rate_sample.delivered =
                        self.delivered.saturating_sub(rate_sample.prior_delivered);
                    // ignore this condition on an initially high min rtt as per <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-4.1.2.3-5>
                    let valid_interval = rate_sample.interval >= self.min_rtt
                        || self.min_rtt == Duration::from_secs(u64::MAX);
                    if valid_interval && rate_sample.interval != Duration::ZERO {
                        rate_sample.delivery_rate =
                            rate_sample.delivered as f64 / rate_sample.interval.as_secs_f64();
                    }
                    self.rs = Some(rate_sample);
                    self.finish_inflight_rtt_ack_epoch();
                    // UpdateOnACK consumes exactly this ACK's completed sample, exactly once.
                    self.update_model_and_state(rate_sample.last_packet, now);
                    self.update_control_parameters();

                    let next_revision =
                        self.latest_completed_bandwidth_sample.map_or(1, |sample| {
                            sample
                                .revision
                                .get()
                                .checked_add(1)
                                .expect("BBR3 bandwidth-sample revision exhausted")
                        });
                    self.latest_completed_bandwidth_sample = Some(BandwidthSample {
                        revision: NonZeroU64::new(next_revision)
                            .expect("BBR3 bandwidth-sample revision must be nonzero"),
                        valid: valid_interval
                            && rate_sample.interval != Duration::ZERO
                            && rate_sample.delivery_rate.is_finite()
                            && rate_sample.delivery_rate > 0.0,
                        source_space: rate_sample.last_packet.space,
                        source_packet_number: rate_sample.last_packet.packet_number,
                        source_round: rate_sample.last_packet.round_count,
                        app_limited: rate_sample.last_packet.is_app_limited,
                    });

                    // Preserve the completed sample for post-ACK loss processing, but close the
                    // ACK-local accounting epoch so the next packet callback replaces it.
                    rate_sample.newly_acked = 0;
                    rate_sample.lost = 0;
                    self.rs = Some(rate_sample);
                }
                self.ack_epoch_open = false;
            }
        }
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        _sent: Instant,
        is_persistent_congestion: bool,
        is_ecn: bool,
        lost_bytes: u64,
        largest_lost: u64,
        space: SpaceId,
    ) {
        if self.loss_compensation_floor > 0.0 {
            if is_ecn {
                self.ecn_congestion_in_round = true;
                self.explicit_congestion_in_round = true;
                self.exempt_open_loss_round(LossBudgetExemption::Explicit);
            }
            if is_persistent_congestion {
                // Quinn reports persistence after all per-packet callbacks. Make the complete
                // batch and any still-active loss round undiscounted. A ProbeUP round already
                // consumed below is not recreated.
                self.explicit_congestion_in_round = true;
                let batch = self.loss_budget_current_batch.clone();
                self.exempt_loss_budget_records(&batch, LossBudgetExemption::Explicit);
                self.exempt_open_loss_round(LossBudgetExemption::Explicit);
            }
        }
        // only process ecn here, regular packet loss is detected per packet in on_packet_lost.
        if is_ecn {
            self.lost += lost_bytes;
            if let Some(p_index) = self.packet_index(space, largest_lost) {
                self.process_lost_packet(p_index, space, now, false);
            }
        }
        if is_persistent_congestion {
            // RFC 9002 persistence is authoritative independently of the last per-packet sample.
            // One persistent batch therefore always terminates an active bandwidth probe; using
            // the last callback's diluted sample would make the outcome callback-order dependent.
            if self.loss_compensation_floor > 0.0 && self.bw_probe_samples {
                self.handle_inflight_too_high_with_sample(now, 0, false);
            }
            self.cwnd = self.min_pipe_cwnd;
        }
        if self.loss_compensation_floor > 0.0
            && (is_ecn || is_persistent_congestion)
            && !self.loss_in_round
        {
            // ProbeUP already consumed this round, or the explicit signal could not be aligned to
            // a retained packet. The flag was needed only for raw processing in this callback;
            // retaining it would taint an unrelated later loss round.
            self.explicit_congestion_in_round = false;
            self.ecn_congestion_in_round = false;
            self.clear_loss_round_evidence();
        }
        // Every real loss batch ends with this callback. ECN processing above may have populated a
        // new pending sample, but ECN was already evaluated with the raw threshold.
        self.loss_budget_current_batch.clear();
        self.loss_budget_batch_raw_action_taken = false;
        self.loss_budget_compaction_needed = true;
        self.maybe_compact_loss_budget_journal();
        self.compact_retired_packet_snapshots();
    }

    fn on_packet_lost(
        &mut self,
        lost_bytes: u16,
        packet_number: u64,
        space: SpaceId,
        now: Instant,
    ) -> Option<RecoveryTransactionId> {
        let lost_bytes_64 = lost_bytes as u64;
        self.inflight = self.inflight.saturating_sub(lost_bytes_64);
        self.lost += lost_bytes_64;
        if let Some(p_index) = self.packet_index(space, packet_number) {
            return self.process_lost_packet(p_index, space, now, true);
        }
        if self.loss_compensation_floor > 0.0 {
            // The transport owns this loss callback, but BBR no longer retains the packet's paired
            // delivery counters. Start/extend the loss round and force its conservative response;
            // omission of the extension preserves the draft's original missing-packet behavior.
            self.record_loss_budget_packet(None, None, lost_bytes_64, space, packet_number);
            if self.loss_budget_batch_raw_action_taken {
                return None;
            }
            self.loss_round_evidence_unknown = true;
            self.note_loss(space, packet_number);
            self.exempt_open_loss_round(LossBudgetExemption::Unknown);
            if self.bw_probe_samples {
                self.loss_budget_batch_raw_action_taken = true;
                self.handle_inflight_too_high_with_sample(now, 0, false);
            }
        }
        None
    }

    fn on_packet_discarded(&mut self, packet_number: u64, space: SpaceId) {
        if let Some(index) = self.packet_index(space, packet_number) {
            // A live storage-only terminal also applies to parked controller copies, which do
            // not receive a matching loss-batch callback. Already retired active losses are absent.
            self.retire_packet_snapshot(space, index, false);
        }
    }

    fn on_lost_packets_retired(&mut self, packets: &[LostPacketTerminal]) {
        if self.loss_compensation_floor == 0.0
            || packets.is_empty()
            || self.loss_budget_records.is_empty()
        {
            return;
        }
        // One batch lookup and one journal walk, not a full replay per packet.
        // Native removal is once-only; duplicates cannot resurrect finalized proof.
        let mut acknowledged = Vec::new();
        let mut matched = false;
        if packets.len() <= 8 {
            for record in &mut self.loss_budget_records {
                if !record.late_ack_pending {
                    continue;
                }
                let Some(terminal) = packets.iter().find(|packet| {
                    packet.space == record.space && packet.packet_number == record.packet_number
                }) else {
                    continue;
                };
                matched = true;
                record.late_ack_pending = false;
                if terminal.outcome == LostPacketOutcome::Acknowledged {
                    acknowledged.push(record.id);
                    record.loss_round_open = false;
                }
            }
        } else {
            let mut outcomes = BTreeMap::new();
            for packet in packets {
                outcomes
                    .entry((packet.space as usize, packet.packet_number))
                    .or_insert(packet.outcome);
            }
            for record in &mut self.loss_budget_records {
                if !record.late_ack_pending {
                    continue;
                }
                let Some(outcome) = outcomes.get(&(record.space as usize, record.packet_number))
                else {
                    continue;
                };
                matched = true;
                record.late_ack_pending = false;
                if *outcome == LostPacketOutcome::Acknowledged {
                    acknowledged.push(record.id);
                    record.loss_round_open = false;
                }
            }
        }
        if matched {
            self.exempt_loss_budget_records(&acknowledged, LossBudgetExemption::Spurious);
            self.recompute_open_loss_round();
            self.loss_budget_compaction_needed = true;
            self.maybe_compact_loss_budget_journal();
        }
    }

    /// equivalent to BBRHandleSpuriousLossDetection:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#section-5.5.11.2>
    fn on_spurious_congestion_event(&mut self, transaction: RecoveryTransactionId) -> bool {
        if self.loss_journal_raw_only {
            return false;
        }
        let budget_transaction = self
            .loss_budget_records
            .iter()
            .any(|record| record.transaction == Some(transaction));
        let unrelated_open_evidence = self
            .loss_budget_records
            .iter()
            .any(|record| record.loss_round_open && record.transaction != Some(transaction));
        let newer_raw_authority = self.loss_budget_raw_authority_generation
            != self.undo_loss_budget_raw_authority_generation;
        if budget_transaction {
            let mut stack = [0u64; 16];
            let mut stack_len = 0usize;
            let mut spill = Vec::new();
            for record in &self.loss_budget_records {
                if record.transaction != Some(transaction) {
                    continue;
                }
                if spill.is_empty() && stack_len < stack.len() {
                    stack[stack_len] = record.id;
                    stack_len += 1;
                } else {
                    if spill.is_empty() {
                        spill.extend_from_slice(&stack[..stack_len]);
                    }
                    spill.push(record.id);
                }
            }
            if !spill.is_empty() {
                self.exempt_loss_budget_records(&spill, LossBudgetExemption::Spurious);
            } else if stack_len > 0 {
                self.exempt_loss_budget_records(&stack[..stack_len], LossBudgetExemption::Spurious);
            }
            for record in &mut self.loss_budget_records {
                if record.transaction == Some(transaction) {
                    record.transaction = None;
                    record.loss_round_open = false;
                    record.late_ack_pending = false;
                }
            }
            self.recompute_open_loss_round();
            self.loss_budget_compaction_needed = true;
            self.maybe_compact_loss_budget_journal();
        }

        if self.loss_journal_raw_only {
            return false;
        }

        if self.undo_transaction != Some(transaction)
            || unrelated_open_evidence
            || newer_raw_authority
            || self.undo_loss_budget_had_open_predecessor
        {
            if self.undo_transaction == Some(transaction) {
                // The proof is valid, but same-ACK loss/unknown evidence now owns newer native
                // state. Discard the obsolete snapshot without rolling that unrelated response
                // back; budget reclassification above remains exact and independent.
                self.undo_transaction = None;
                self.undo_state = None;
            }
            return false;
        }
        self.cancel_spurious_max_bw_advance(transaction);
        self.restore_cwnd();
        if self.loss_compensation_floor == 0.0 {
            self.loss_in_round = false;
            self.explicit_congestion_in_round = false;
            self.clear_loss_round_evidence();
        }
        self.reset_full_bw();
        self.bw_shortterm = [self.bw_shortterm, self.undo_bw_shortterm]
            .iter()
            .copied()
            .fold(f64::NAN, f64::max);
        self.inflight_shortterm = Ord::max(self.inflight_shortterm, self.undo_inflight_shortterm);
        self.inflight_longterm = Ord::max(self.inflight_longterm, self.undo_inflight_longterm);
        match self.undo_state {
            Some(BbrState::Startup) if self.state != BbrState::Startup => {
                self.full_bw_reached = false;
                if self.state != BbrState::ProbeRtt {
                    self.enter_startup();
                }
            }
            Some(BbrState::ProbeBw(ProbeBwSubstate::Up))
                if self.state != BbrState::ProbeBw(ProbeBwSubstate::Up)
                    && self.state != BbrState::ProbeRtt =>
            {
                // Refill before probing again; jumping directly into UP would
                // skip the draft's one-round pipe-fill transition.
                let restarted = self.start_probe_bw_refill();
                debug_assert!(
                    restarted,
                    "spurious ProbeUP loss must cancel its pending edge"
                );
            }
            _ => {}
        }
        self.undo_state = None;
        self.undo_transaction = None;
        true
    }

    fn on_recovery_transaction_abandoned(&mut self, transaction: RecoveryTransactionId) {
        // Native undo is disqualified. Individual packet proof still belongs
        // to the transport and is finalized only by its packet terminal batch.
        for record in &mut self.loss_budget_records {
            if record.transaction == Some(transaction) {
                record.transaction = None;
            }
        }
        self.maybe_compact_loss_budget_journal();
        if self.undo_transaction == Some(transaction) {
            self.undo_transaction = None;
            self.undo_state = None;
        }
    }

    fn on_validated_ecn_congestion_event(&mut self) {
        // CE is genuine congestion evidence, not proof that a packet-loss declaration was
        // spurious. This runs after any attributable ECN loss processing, so it also makes a
        // newly-created CE recovery snapshot ineligible for late-loss undo.
        for record in &mut self.loss_budget_records {
            record.transaction = None;
        }
        self.maybe_compact_loss_budget_journal();
        self.undo_transaction = None;
        self.undo_state = None;
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        let prev_smss = self.smss;
        self.smss = Ord::min(
            Ord::max(MIN_MAX_DATAGRAM_SIZE, new_mtu) as u64,
            MAX_DATAGRAM_SIZE,
        );
        if !self.explicit_initial_window {
            let base_initial_window = rfc9002_initial_window(self.smss);
            self.initial_cwnd = self
                .startup_target_window
                .map_or(base_initial_window, |window| {
                    base_initial_window.max(window)
                });
            if self.smss > prev_smss
                && self.lost == 0
                && self.state == BbrState::Startup
                && !self.full_bw_reached
                && !self.in_recovery
                && self.inflight_longterm == u64::MAX
                && self.inflight_shortterm == u64::MAX
            {
                self.cwnd = self.cwnd.max(self.initial_cwnd);
            }
        }
        self.min_pipe_cwnd = 4 * self.smss;
        self.set_send_quantum();
        // `self.rs` retains the previous ACK batch's rate sample until the next
        // `on_end_acks`; temporarily clear it so `set_cwnd()` recomputes bounds
        // for the new MTU without double-adding `rate_sample.newly_acked`.
        let saved_rs = self.rs.take();
        self.set_cwnd();
        self.rs = saved_rs;
    }

    fn on_ack_frequency_update(
        &mut self,
        ack_eliciting_threshold: u64,
        requested_max_ack_delay: Duration,
    ) {
        self.ack_eliciting_threshold = ack_eliciting_threshold;
        self.max_ack_delay = requested_max_ack_delay;
    }

    fn window(&self) -> u64 {
        self.cwnd
    }

    fn metrics(&self) -> ControllerMetrics {
        ControllerMetrics {
            congestion_window: self.window(),
            ssthresh: None,
            pacing_rate: Some(self.pacing_rate.round() as u64),
            bandwidth_estimate: (self.bw.is_finite() && self.bw > 0.0)
                .then_some(self.bw.round() as u64),
            send_quantum: Some(self.send_quantum),
        }
    }

    fn latest_bandwidth_sample(&self) -> Option<BandwidthSample> {
        self.latest_completed_bandwidth_sample
    }

    fn in_startup(&self) -> bool {
        self.state == BbrState::Startup && !self.full_bw_reached
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.initial_cwnd
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// Configuration for the `Bbr3` congestion controller
/// Different pacing_gains can be set to modify the multiplier used to
/// increase the sending rates.
/// Different cwnd_gains can be set to modify the multiplier used to increase
/// the congestion windows.
/// All of these parameters are specific to different states of the algorithm: see `BbrState`
/// `pacing_margin_percent` is used to set a margin when calculating the `pacing_rate` in order
/// to not send at 100% capacity when calculating pacing.
#[derive(Debug, Clone)]
pub struct Bbr3Config {
    initial_window: Option<u64>,
    startup_target: Option<Bbr3StartupTarget>,
    loss_compensation_floor: f64,
    loss_journal_max_bytes: usize,
    probe_rng_seed: Option<[u8; 16]>,
    startup_pacing_gain: Option<f64>,
    default_pacing_gain: Option<f64>,
    probe_bw_down_pacing_gain: Option<f64>,
    probe_bw_up_pacing_gain: Option<f64>,
    probe_bw_up_cwnd_gain: Option<f64>,
    probe_rtt_cwnd_gain: Option<f64>,
    drain_pacing_gain: Option<f64>,
    pacing_margin_percent: Option<f64>,
    default_cwnd_gain: Option<f64>,
}

/// A sender-local startup geometry contract.
///
/// This deliberately contains no bandwidth-model field. It controls only the
/// initial congestion window and pacer; BBR still starts `bw` and `max_bw` at
/// zero and replaces startup geometry with native delivery observations.
#[derive(Debug, Clone, Copy)]
struct Bbr3StartupTarget {
    window: u64,
    pacing_rate: u64,
}

impl Bbr3Config {
    /// Retained compensation-journal allocation ceiling, per native path epoch.
    /// No memory is preallocated. Exhaustion keeps the connection alive with native raw loss
    /// semantics and disables compensation/undo until a fresh native path epoch.
    pub fn loss_journal_max_bytes(&mut self, value: usize) -> &mut Self {
        self.loss_journal_max_bytes = value;
        self
    }

    /// Explicit override for the initial limit on outstanding data in bytes.
    ///
    /// When unset (the default), BBRv3 computes the RFC 9002 §7.2 initial window dynamically from
    /// the active datagram size: `min(10 * max_datagram_size, max(2 * max_datagram_size, 14720))`.
    pub fn initial_window(&mut self, value: u64) -> &mut Self {
        self.initial_window = Some(value);
        self
    }

    /// Set paired sender-local startup window and pacing targets.
    ///
    /// `window` is a target rather than permission to shrink the generic QUIC
    /// initial window. The pacing rate is exact and expressed in bytes per
    /// second. Neither value seeds BBR's delivery-rate model.
    pub fn initial_window_and_pacing_rate(&mut self, window: u64, pacing_rate: u64) -> &mut Self {
        assert!(window > 0);
        assert!(pacing_rate > 0);
        self.startup_target = Some(Bbr3StartupTarget {
            window,
            pacing_rate,
        });
        self
    }

    /// Compensate an operator-authorized fraction of aligned packet loss in delivery and inflight
    /// estimates. MPTUNNEL selects 20% by default as an aggressive traffic policy. Overstating
    /// this value can conceal genuine congestion; this is policy, not an inferred path fact.
    pub fn loss_compensation_floor(&mut self, value: f64) -> &mut Self {
        assert!(value.is_finite() && (0.0..1.0).contains(&value));
        self.loss_compensation_floor = value;
        self
    }
}

impl Default for Bbr3Config {
    fn default() -> Self {
        Self {
            // Compute the RFC 9002 §7.2 initial window from the live datagram size by default.
            initial_window: None,
            startup_target: None,
            // Keep the generic Quinn controller aligned with the BBR draft. MPTUNNEL's adapter
            // explicitly applies its sender-local policy after resolving path omission/override.
            loss_compensation_floor: 0.0,
            loss_journal_max_bytes: 64 * 1024 * 1024,
            probe_rng_seed: None,
            startup_pacing_gain: None,
            default_pacing_gain: None,
            probe_bw_down_pacing_gain: None,
            probe_bw_up_pacing_gain: None,
            probe_bw_up_cwnd_gain: None,
            probe_rtt_cwnd_gain: None,
            drain_pacing_gain: None,
            pacing_margin_percent: None,
            default_cwnd_gain: None,
        }
    }
}

impl ControllerFactory for Bbr3Config {
    fn build(self: Arc<Self>, _now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(Bbr3::new(self, current_mtu))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use std::cell::Cell;
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;
    use std::ops::ControlFlow;

    /// Model snapshot taken before a (possibly spurious) loss:
    /// (state, bw_shortterm, inflight_shortterm, inflight_longterm).
    type ModelSnapshot = (BbrState, f64, u64, u64);
    /// Episode undo transaction after a possible loss-induced state transition:
    /// (transition marker, bw_shortterm, inflight_shortterm, inflight_longterm).
    type UndoSnapshot = (Option<BbrState>, f64, u64, u64);
    /// A loss episode: (pre-loss undo snapshot, post-loss state, post-loss inflight_longterm).
    type LossEpisode = (UndoSnapshot, BbrState, u64);

    // These callback fixtures model expiry of every packet in a transaction.
    // Native undo disqualification alone must not finalize individual proof.
    fn retire_test_transaction(bbr: &mut Bbr3, transaction: RecoveryTransactionId) {
        let packets: Vec<_> = bbr
            .loss_budget_records
            .iter()
            .filter(|record| record.transaction == Some(transaction))
            .map(|record| LostPacketTerminal {
                space: record.space,
                packet_number: record.packet_number,
                outcome: LostPacketOutcome::Expired,
            })
            .collect();
        bbr.on_lost_packets_retired(&packets);
        bbr.on_recovery_transaction_abandoned(transaction);
    }

    #[test]
    fn packet_class_proof_survives_undo_disqualification_but_not_packet_expiry() {
        for (ecn, expire_packet) in [(false, false), (true, false), (false, true)] {
            let mut bbr = loss_floor_test_controller();
            let sent = Instant::now();
            for number in [11, 12] {
                bbr.on_packet_sent(sent, BASE_DATAGRAM_SIZE as u16, number, SpaceId::Data);
            }
            let lost_at = sent + Duration::from_millis(100);
            let transaction = bbr
                .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 11, SpaceId::Data, lost_at)
                .unwrap();
            assert_eq!(
                bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 12, SpaceId::Data, lost_at),
                Some(transaction)
            );
            bbr.on_congestion_event(
                lost_at,
                sent,
                false,
                false,
                2 * BASE_DATAGRAM_SIZE,
                12,
                SpaceId::Data,
            );
            assert!(bbr.advance_compensated_loss_budget(false).is_some());
            bbr.close_open_loss_round();
            if ecn {
                bbr.on_validated_ecn_congestion_event();
            } else {
                bbr.on_recovery_transaction_abandoned(transaction);
            }
            assert_eq!(
                bbr.loss_budget_records.len(),
                2,
                "undo disqualification cannot erase live packet proof"
            );
            let prior_native = (
                bbr.window(),
                bbr.delivered,
                bbr.lost,
                bbr.metrics().bandwidth_estimate,
            );
            let packet = LostPacketTerminal {
                space: SpaceId::Data,
                packet_number: 11,
                outcome: LostPacketOutcome::Acknowledged,
            };
            if expire_packet {
                bbr.on_lost_packets_retired(&[LostPacketTerminal {
                    outcome: LostPacketOutcome::Expired,
                    ..packet
                }]);
            }
            let mut oracle = bbr.clone();
            if !expire_packet {
                let id = oracle
                    .loss_budget_records
                    .iter()
                    .find(|record| record.packet_number == 11)
                    .unwrap()
                    .id;
                oracle.exempt_loss_budget_records(&[id], LossBudgetExemption::Spurious);
            }
            bbr.on_lost_packets_retired(&[packet, packet]);
            let record_a = bbr
                .loss_budget_records
                .iter()
                .find(|record| record.packet_number == 11);
            // Expired A may already be folded; if present its class cannot change.
            assert_eq!(record_a.is_some_and(|record| record.exempt), !expire_packet);
            let record_b = bbr
                .loss_budget_records
                .iter()
                .find(|record| record.packet_number == 12)
                .unwrap();
            assert!(
                !record_b.exempt && record_b.late_ack_pending,
                "genuine B and its proof remain unchanged"
            );
            assert_eq!(
                bbr.loss_budget_balance.to_bits(),
                oracle.loss_budget_balance.to_bits()
            );
            assert_eq!(
                bbr.loss_budget_capacity.to_bits(),
                oracle.loss_budget_capacity.to_bits()
            );
            assert_eq!(
                (
                    bbr.window(),
                    bbr.delivered,
                    bbr.lost,
                    bbr.metrics().bandwidth_estimate
                ),
                prior_native
            );
            let budget = (
                bbr.loss_budget_balance.to_bits(),
                bbr.loss_budget_capacity.to_bits(),
            );
            bbr.on_lost_packets_retired(&[
                packet,
                LostPacketTerminal {
                    space: SpaceId::Initial,
                    packet_number: 12,
                    ..packet
                },
            ]);
            assert_eq!(
                (
                    bbr.loss_budget_balance.to_bits(),
                    bbr.loss_budget_capacity.to_bits()
                ),
                budget
            );
            assert!(
                !bbr.on_spurious_congestion_event(transaction),
                "disqualified native undo cannot revive"
            );
        }
    }

    #[test]
    fn live_packet_evidence_survives_younger_delivery_rounds() {
        let base = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.1);
        let mut bbr = Bbr3::new(Arc::new(config), smss as u16);
        let rtt = RttEstimator::new(Duration::from_millis(40));
        bbr.on_packet_sent(base, smss as u16, 0, SpaceId::Data);

        // One original stays in transport flight while younger originals are
        // delivered. A learned >640ms loss deadline permits this sequence;
        // neither a terminal callback nor a loss decision exists for packet 0.
        // Each send fits even the minimum congestion window. Rounds advance
        // only through ordinary send/ACK callbacks, never by editing the clock.
        for number in 1..=16 {
            let sent = base + Duration::from_millis(40 * (number - 1));
            let acked = sent + Duration::from_millis(40);
            bbr.on_packet_sent(sent, smss as u16, number, SpaceId::Data);
            bbr.on_ack(acked, sent, smss, number, SpaceId::Data, false, &rtt);
            bbr.on_end_acks(acked, smss, false, Some(number), SpaceId::Data);
        }
        assert!(bbr.round_count >= 16);

        let mut delayed_ack = bbr.clone();
        let lost_at = base + Duration::from_millis(700);
        let transaction = bbr.on_packet_lost(smss as u16, 0, SpaceId::Data, lost_at);
        assert!(
            transaction.is_some() && !bbr.loss_round_evidence_unknown,
            "still-live send evidence was deleted by delivery-round age: transaction={transaction:?}, unknown={}",
            bbr.loss_round_evidence_unknown,
        );
        let record = bbr.loss_budget_records.back().expect("exact loss record");
        assert_eq!(record.send_time, Some(base));
        assert_eq!(record.packet_number, 0);

        delayed_ack.on_ack(lost_at, base, smss, 0, SpaceId::Data, false, &rtt);
        assert_eq!(
            delayed_ack.rs.map(|sample| sample.last_packet.packet_number),
            Some(0),
            "a late but still-live ACK also requires its original send snapshot",
        );
    }

    #[test]
    fn controller_metrics_report_current_bounded_bandwidth() {
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.max_bw = 500_000_000.0;
        bbr.bw_shortterm = 10_000_000.0;
        bbr.bound_bw_for_model();

        assert_eq!(bbr.bw, 10_000_000.0);
        assert_eq!(
            bbr.metrics().bandwidth_estimate,
            Some(10_000_000),
            "the exported sustainable estimate must follow the controller's current bounded bandwidth, not its stale probing maximum",
        );
    }

    #[test]
    fn completed_bandwidth_sample_has_exact_provenance_and_clone_semantics() {
        let base = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let config = Arc::new(Bbr3Config::default());
        let mut bbr = Bbr3::new(Arc::clone(&config), smss as u16);
        let rtt = RttEstimator::new(Duration::from_millis(100));

        assert_eq!(bbr.latest_bandwidth_sample(), None);

        let initial_sent = base;
        let data_sent = base + Duration::from_millis(10);
        let acked_at = base + Duration::from_millis(100);
        // Packet numbers are only unique within a space; the later Data packet
        // must remain distinguishable from Initial packet 7.
        let _ = <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            initial_sent,
            smss as u16,
            0,
            7,
            SpaceId::Initial,
            false,
        );
        let _ = <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            data_sent,
            smss as u16,
            smss,
            7,
            SpaceId::Data,
            false,
        );
        bbr.on_ack(
            acked_at,
            initial_sent,
            smss,
            7,
            SpaceId::Initial,
            false,
            &rtt,
        );
        bbr.on_ack(acked_at, data_sent, smss, 7, SpaceId::Data, false, &rtt);
        assert_eq!(
            bbr.latest_bandwidth_sample(),
            None,
            "a partial ACK epoch must not publish provenance"
        );
        bbr.on_end_acks(acked_at, 0, false, Some(7), SpaceId::Data);

        let first = bbr
            .latest_bandwidth_sample()
            .expect("completed valid sample");
        assert_eq!(first.revision.get(), 1);
        assert!(first.valid);
        assert_eq!(first.source_space, SpaceId::Data);
        assert_eq!(first.source_packet_number, 7);
        assert_eq!(first.source_round, 0);
        assert!(!first.app_limited);

        // A completed sample with an interval below min_rtt is still published,
        // but cannot be mistaken for valid capacity evidence.
        bbr.min_rtt = Duration::from_millis(200);
        let second_sent = base + Duration::from_millis(200);
        let second_acked_at = second_sent + Duration::from_millis(100);
        let _ = <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            second_sent,
            smss as u16,
            0,
            9,
            SpaceId::Handshake,
            true,
        );
        bbr.on_ack(
            second_acked_at,
            second_sent,
            smss,
            9,
            SpaceId::Handshake,
            true,
            &rtt,
        );
        bbr.on_end_acks(second_acked_at, 0, true, Some(9), SpaceId::Handshake);

        let second = bbr
            .latest_bandwidth_sample()
            .expect("completed invalid sample");
        assert_eq!(second.revision.get(), 2);
        assert!(!second.valid);
        assert_eq!(second.source_space, SpaceId::Handshake);
        assert_eq!(second.source_packet_number, 9);
        assert_eq!(second.source_round, 1);
        assert!(second.app_limited);

        // Post-ACK loss handling is allowed to mutate the retained working
        // rate sample, but not the externally published completed record.
        bbr.rs
            .as_mut()
            .expect("retained working sample")
            .is_app_limited = false;
        assert_eq!(bbr.latest_bandwidth_sample(), Some(second));

        assert_eq!(bbr.clone_box().latest_bandwidth_sample(), Some(second));
        let fresh = Bbr3::new(config, smss as u16);
        assert_eq!(fresh.latest_bandwidth_sample(), None);
    }

    pub(super) fn max_bw_epoch_sample(now: Instant, is_app_limited: bool) -> BbrRateSample {
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited,
            is_operational_rtt_evidence: false,
            tx_in_flight: BASE_DATAGRAM_SIZE,
            packet_number: 0,
            space: SpaceId::Data,
            size: BASE_DATAGRAM_SIZE as u16,
            lost: 0,
            acknowledged: true,
            stale: 0,
            retired: false,
            round_count: 0,
        };
        BbrRateSample {
            delivery_rate: 1_000_000.0,
            is_app_limited,
            interval: Duration::from_millis(100),
            delivered: BASE_DATAGRAM_SIZE,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(100),
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: BASE_DATAGRAM_SIZE,
            newly_acked: BASE_DATAGRAM_SIZE,
            lost: 0,
            last_end_seq: 0,
            last_packet: packet,
        }
    }

    fn finish_normal_probe_up(bbr: &mut Bbr3, now: Instant) {
        bbr.full_bw_reached = true;
        bbr.full_bw_now = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.ack_phase = AckPhase::ProbeFeedback;
        bbr.round_start = false;
        bbr.inflight_longterm = u64::MAX;
        bbr.rs = Some(max_bw_epoch_sample(now, false));

        bbr.update_probe_bw_cycle_phase(now);

        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert_eq!(bbr.ack_phase, AckPhase::ProbeStopping);
    }

    #[test]
    fn entering_probe_bw_opens_first_epoch_without_completing_a_probe_up() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.max_bw_filter.update_max(0, 10_000_000);
        bbr.max_bw = 10_000_000.0;
        bbr.full_bw_reached = true;
        bbr.state = BbrState::Drain;

        bbr.enter_probe_bw(now);

        assert_eq!(bbr.cycle_count, 1);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert_eq!(bbr.max_bw_advance_pending, None);

        // Initial DOWN is a state-machine boundary, not a completed ProbeUP.
        // Its first normal feedback round must not open a second epoch.
        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 1);
    }

    #[test]
    fn genuine_probe_up_exit_advances_once_on_next_normal_round() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        finish_normal_probe_up(&mut bbr, now);
        assert_eq!(bbr.cycle_count, 1);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 2);
        assert_eq!(bbr.max_bw_advance_pending, None);

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(200), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 2);
    }

    #[test]
    fn app_limited_round_preserves_probe_up_epoch_until_normal_feedback_resumes() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        finish_normal_probe_up(&mut bbr, now);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), true));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 1);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(200), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 2);
        assert_eq!(bbr.max_bw_advance_pending, None);
    }

    #[test]
    fn long_app_limited_pause_does_not_start_a_second_probe_before_epoch_consumption() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        finish_normal_probe_up(&mut bbr, now);
        let pending = Some(MaxBwAdvanceSource::ProbeUp);
        assert_eq!(bbr.max_bw_advance_pending, pending);

        // Keep receiving only app-limited feedback until well after the wall-clock probe timer.
        // It cannot consume the completed ProbeUP boundary and therefore must not start another
        // Refill/UP cycle whose exit would overwrite that boundary's provenance.
        let late = now + bbr.bw_probe_wait + Duration::from_secs(1);
        for offset_ms in [0, 100] {
            bbr.round_start = true;
            bbr.rs = Some(max_bw_epoch_sample(
                late + Duration::from_millis(offset_ms),
                true,
            ));
            bbr.update_probe_bw_cycle_phase(late + Duration::from_millis(offset_ms));
            assert!(matches!(
                bbr.state,
                BbrState::ProbeBw(ProbeBwSubstate::Down | ProbeBwSubstate::Cruise)
            ));
            assert_eq!(bbr.max_bw_advance_pending, pending);
            assert_eq!(bbr.cycle_count, 1);
        }

        // The first eligible normal round consumes exactly once. Since the probe timer is already
        // due, the same state-machine update may then begin the next Refill safely.
        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(
            late + Duration::from_millis(200),
            false,
        ));
        bbr.update_probe_bw_cycle_phase(late + Duration::from_millis(200));
        assert_eq!(bbr.cycle_count, 2);
        assert_eq!(bbr.max_bw_advance_pending, None);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Refill));
    }

    #[test]
    fn precautionary_app_limited_feedback_defers_acceleration_until_epoch_consumption() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        finish_normal_probe_up(&mut bbr, now);
        bbr.prev_probe_precautionary = true;
        bbr.prev_probe_too_high = false;

        // ProbeStopping feedback can be app-limited. Clear that ACK phase, but preserve both the
        // pending epoch edge and the precautionary re-probe request until eligible evidence arrives.
        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), true));
        bbr.update_probe_bw_cycle_phase(now + Duration::from_millis(100));
        assert!(matches!(
            bbr.state,
            BbrState::ProbeBw(ProbeBwSubstate::Down | ProbeBwSubstate::Cruise)
        ));
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );
        assert!(bbr.prev_probe_precautionary);
        assert_eq!(bbr.cycle_count, 1);

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(200), false));
        bbr.update_probe_bw_cycle_phase(now + Duration::from_millis(200));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Refill));
        assert_eq!(bbr.max_bw_advance_pending, None);
        assert!(!bbr.prev_probe_precautionary);
        assert_eq!(bbr.cycle_count, 2);
    }

    #[test]
    fn probe_rtt_and_exit_residue_preserve_probe_up_epoch_until_normal_feedback() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        finish_normal_probe_up(&mut bbr, now);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );

        bbr.probe_rtt_expired = true;
        bbr.idle_restart = false;
        bbr.inflight = 0;
        bbr.check_probe_rtt(now + Duration::from_millis(10));
        assert_eq!(bbr.state, BbrState::ProbeRtt);

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), true));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 1);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );

        bbr.exit_probe_rtt(now + Duration::from_millis(200));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Cruise));

        // Packets deliberately marked in ProbeRTT can still be acknowledged
        // after exit. They must neither age the filter nor discard the edge.
        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(300), true));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 1);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(400), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 2);
        assert_eq!(bbr.max_bw_advance_pending, None);
    }

    #[test]
    fn spurious_probe_up_loss_cancels_unconsumed_epoch_edge() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.rs = Some(max_bw_epoch_sample(now, false));
        assert!(bbr.enter_recovery(now, now - Duration::from_millis(1)));
        bbr.save_state_upon_loss();
        let transaction = bbr.undo_transaction.expect("loss transaction");

        bbr.handle_inflight_too_high(now);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::Loss(transaction))
        );
        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Refill));
        assert_eq!(bbr.max_bw_advance_pending, None);

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 1);
    }

    #[test]
    fn late_spurious_probe_up_loss_does_not_roll_back_consumed_epoch_edge() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cycle_count = 1;
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.rs = Some(max_bw_epoch_sample(now, false));
        assert!(bbr.enter_recovery(now, now - Duration::from_millis(1)));
        bbr.save_state_upon_loss();
        let transaction = bbr.undo_transaction.expect("loss transaction");

        bbr.handle_inflight_too_high(now);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::Loss(transaction))
        );

        bbr.round_start = true;
        bbr.rs = Some(max_bw_epoch_sample(now + Duration::from_millis(100), false));
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 2);
        assert_eq!(bbr.max_bw_advance_pending, None);

        // Spurious proof after an ordinary round consumed the edge restores the congestion model,
        // but cannot roll back cycle time: that round may already have added valid new evidence.
        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.cycle_count, 2);
        assert_eq!(bbr.max_bw_advance_pending, None);
    }

    #[test]
    fn app_limited_callbacks_refresh_preserve_and_rearm_one_delivery_epoch() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);

        // A send-time application-limited signal starts the BBR delivery epoch before idle
        // restart and before P.is_app_limited are evaluated. `prior_in_flight` is the exact
        // pre-send flight: the packet being reported is not counted in C.app_limited yet.
        bbr.delivered = 10 * smss;
        let prior_in_flight = 2 * smss;
        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            now,
            smss as u16,
            prior_in_flight,
            1,
            SpaceId::Data,
            true,
        );
        assert_eq!(bbr.app_limited, bbr.delivered + prior_in_flight);
        let first = *bbr.packets[SpaceId::Data as usize]
            .back()
            .expect("application-limited packet");
        assert!(first.is_app_limited);
        assert_eq!(first.tx_in_flight, prior_in_flight + smss);

        // A false connection signal does not erase a still-active delivery watermark. Packets
        // sent before the watermark is delivered remain part of the same application-limited
        // epoch.
        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            now + Duration::from_millis(1),
            smss as u16,
            prior_in_flight + smss,
            2,
            SpaceId::Data,
            false,
        );
        assert!(
            bbr.packets[SpaceId::Data as usize]
                .back()
                .expect("packet before delivery boundary")
                .is_app_limited
        );

        // Expiry and the current connection state are independent. If an old watermark expires
        // on an ACK while Quinn is still application-limited, the same callback must immediately
        // re-arm it rather than leave one unmarked ACK epoch.
        bbr.delivered = bbr.app_limited + smss;
        bbr.rs = None;
        bbr.ack_epoch_open = false;
        bbr.on_end_acks(
            now + Duration::from_millis(100),
            smss,
            true,
            Some(1),
            SpaceId::Data,
        );
        assert_eq!(bbr.app_limited, bbr.delivered + smss);

        // A zero-flight application-limited send also reaches idle-restart handling with the
        // marker already installed.
        bbr.app_limited = 0;
        bbr.idle_restart = false;
        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            now + Duration::from_millis(200),
            smss as u16,
            0,
            3,
            SpaceId::Data,
            true,
        );
        assert!(bbr.idle_restart);
        assert!(
            bbr.packets[SpaceId::Data as usize]
                .back()
                .expect("idle restart packet")
                .is_app_limited
        );
    }

    #[test]
    fn idle_control_rounds_cannot_end_startup_before_bulk_growth() {
        let base = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        let rtt_est = RttEstimator::new(Duration::from_millis(100));
        let mut cursor = base;
        let mut packet_number = 0_u64;

        let drive_round = |bbr: &mut Bbr3,
                           cursor: &mut Instant,
                           packet_number: &mut u64,
                           rtt: Duration,
                           packets: u64,
                           send_app_limited: bool,
                           current_app_limited: bool| {
            let sent = *cursor;
            let first_packet = *packet_number;
            for packet_offset in 0..packets {
                <Bbr3 as Controller>::on_packet_sent(
                    bbr,
                    sent,
                    smss as u16,
                    packet_offset * smss,
                    first_packet + packet_offset,
                    SpaceId::Data,
                    send_app_limited,
                );
            }
            let acked = sent + rtt;
            for packet_offset in 0..packets {
                bbr.on_ack(
                    acked,
                    sent,
                    smss,
                    first_packet + packet_offset,
                    SpaceId::Data,
                    send_app_limited,
                    &rtt_est,
                );
            }
            bbr.on_end_acks(
                acked,
                0,
                current_app_limited,
                Some(first_packet + packets - 1),
                SpaceId::Data,
            );
            *cursor = acked + Duration::from_millis(1);
            *packet_number += packets;
        };

        // This reproduces the sparse setup/control phase preceding the r4 bulk transfer. Seven
        // equally slow false non-app-limited rounds are enough to satisfy Startup's plateau exit;
        // authoritative send-time marking must keep every one out of that classifier.
        for _ in 0..8 {
            drive_round(
                &mut bbr,
                &mut cursor,
                &mut packet_number,
                Duration::from_millis(100),
                1,
                true,
                true,
            );
            assert_eq!(bbr.state, BbrState::Startup);
            assert_eq!(bbr.full_bw_count, 0);
            assert!(!bbr.full_bw_reached);
        }

        // The first packet after the application becomes backlogged still belongs to the old
        // delivery epoch. Its ACK crosses and expires that boundary; following packets provide
        // ordinary non-app-limited growth evidence.
        drive_round(
            &mut bbr,
            &mut cursor,
            &mut packet_number,
            Duration::from_millis(100),
            1,
            false,
            false,
        );
        assert_eq!(bbr.app_limited, 0);
        assert_eq!(bbr.state, BbrState::Startup);

        for packets in [1_u64, 2, 4] {
            drive_round(
                &mut bbr,
                &mut cursor,
                &mut packet_number,
                Duration::from_millis(100),
                packets,
                false,
                false,
            );
            assert_eq!(bbr.state, BbrState::Startup);
            assert_eq!(
                bbr.full_bw_count,
                0,
                "bulk growth flight of {packets} packets did not reset the Startup plateau counter; full_bw={}, sample={:?}",
                bbr.full_bw,
                bbr.rs.map(|sample| sample.delivery_rate),
            );
        }
        let grown_full_bw = bbr.full_bw;
        assert!(grown_full_bw > 0.0);

        // Three complete non-app-limited rounds without another 25% bandwidth increase are the
        // normal draft plateau criterion and must still leave Startup.
        for _ in 0..MAX_FULL_BW_COUNT {
            drive_round(
                &mut bbr,
                &mut cursor,
                &mut packet_number,
                Duration::from_millis(100),
                4,
                false,
                false,
            );
        }
        assert!(bbr.full_bw_reached);
        assert_ne!(bbr.state, BbrState::Startup);
        assert_eq!(bbr.full_bw, grown_full_bw);
    }

    #[test]
    fn probe_rtt_entry_marks_the_first_reduced_rate_flight_app_limited() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);

        // Model a full, continuously backlogged ProbeBW connection whose min-RTT
        // evidence has expired. The flight is already below the ProbeRTT cap, so
        // the draft requires entry and HandleProbeRTT to complete on this ACK.
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.full_bw_reached = true;
        bbr.probe_rtt_expired = true;
        bbr.idle_restart = false;
        bbr.bw = 1_000_000.0;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.delivered = 24 * smss;
        bbr.inflight = 2 * smss;
        bbr.app_limited = 0;

        bbr.check_probe_rtt(now);

        assert_eq!(bbr.state, BbrState::ProbeRtt);
        assert_eq!(
            bbr.probe_rtt_done_stamp,
            Some(now + bbr.probe_rtt_duration),
            "ProbeRTT must arm its hold on the entry ACK when flight is already below the cap",
        );
        assert_eq!(
            bbr.app_limited,
            bbr.delivered + bbr.inflight,
            "ProbeRTT must mark its deliberately reduced-rate delivery epoch",
        );

        // The first packet sent after the entry ACK must carry that marker. If
        // HandleProbeRTT is delayed until the next ACK, this first flight can
        // become a false low, non-application-limited max-bw sample.
        bbr.on_packet_sent(
            now + Duration::from_millis(1),
            smss as u16,
            1,
            SpaceId::Data,
        );
        assert!(
            bbr.packets[SpaceId::Data as usize]
                .back()
                .expect("first ProbeRTT packet")
                .is_app_limited,
        );
    }

    #[test]
    fn probe_rtt_rearms_marking_and_low_samples_cannot_age_max_bw() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        let high_rate = 10_000_000u64;
        let low_rate = high_rate / 10;

        bbr.state = BbrState::ProbeRtt;
        bbr.bw = high_rate as f64;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.delivered = 40 * smss;
        bbr.inflight = 2 * smss;
        bbr.app_limited = 0;
        bbr.handle_probe_rtt(now);
        assert_eq!(bbr.app_limited, bbr.delivered + bbr.inflight);

        bbr.on_packet_sent(
            now + Duration::from_millis(1),
            smss as u16,
            7,
            SpaceId::Data,
        );
        let packet = *bbr.packets[SpaceId::Data as usize]
            .back()
            .expect("marked ProbeRTT packet");
        assert!(packet.is_app_limited);

        // Put the previous high sample just beyond the two-cycle max-filter
        // horizon. A low unmarked update would evict it immediately.
        bbr.max_bw_filter.update_max(0, high_rate);
        bbr.max_bw = high_rate as f64;
        bbr.cycle_count = MAX_BW_FILTER_LEN as u64 + 1;
        bbr.rs = Some(BbrRateSample {
            delivery_rate: low_rate as f64,
            is_app_limited: packet.is_app_limited,
            interval: Duration::from_millis(100),
            delivered: smss,
            prior_delivered: packet.delivered,
            send_elapsed: Duration::from_millis(100),
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: packet.tx_in_flight,
            newly_acked: smss,
            lost: 0,
            last_end_seq: packet.packet_number,
            last_packet: packet,
        });
        bbr.update_max_bw(packet);
        assert_eq!(bbr.max_bw, high_rate as f64);

        // Once ProbeRTT exits, the same marked sample may complete the
        // ProbeStopping round. It must not advance the max-bw filter clock.
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.ack_phase = AckPhase::ProbeStopping;
        bbr.round_start = true;
        let cycle_before = bbr.cycle_count;
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, cycle_before);
    }

    #[test]
    fn stretched_ack_consumes_one_current_sample_before_model_and_controls() {
        let base = Instant::now();
        let now = base + Duration::from_millis(100);
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);

        // Three packets from one ACK are reported in a deliberately reordered callback sequence.
        // Their send-time ordering, not callback order, must select packet 3 for RS state and RTT.
        for (packet_number, send_offset_ms) in [(1, 0), (2, 10), (3, 20)] {
            bbr.on_packet_sent(
                base + Duration::from_millis(send_offset_ms),
                smss as u16,
                packet_number,
                SpaceId::Data,
            );
        }

        // Model the completed sample retained after the preceding ACK for post-ACK loss handling.
        // If packet callbacks consume this stale plateau sample, the first callback increments
        // full_bw_count to its threshold and falsely exits STARTUP before the current sample exists.
        // Its newest packet was sent after packets 1 and 2, so the first callback also proves a
        // reordered older packet starts a fresh ACK-local sample rather than extending this one.
        let mut prior_packet = bbr.packets[SpaceId::Data as usize][0];
        prior_packet.packet_number = 0;
        prior_packet.send_time = base + Duration::from_millis(15);
        bbr.rs = Some(BbrRateSample {
            delivery_rate: 10_000.0,
            is_app_limited: false,
            interval: Duration::from_millis(100),
            delivered: smss,
            prior_delivered: 0,
            send_elapsed: Duration::ZERO,
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: smss,
            newly_acked: 0,
            lost: 0,
            last_end_seq: 0,
            last_packet: prior_packet,
        });
        bbr.first_send_time = Some(prior_packet.send_time);
        bbr.full_bw = 10_000.0;
        bbr.full_bw_count = MAX_FULL_BW_COUNT - 1;
        bbr.min_rtt = Duration::from_millis(50);
        bbr.min_rtt_stamp = Some(now);
        bbr.probe_rtt_min_delay = Duration::from_millis(50);
        bbr.probe_rtt_min_stamp = Some(now);

        let rtt = RttEstimator::new(Duration::from_millis(100));
        let cwnd_before = bbr.cwnd;
        for (packet_number, send_offset_ms) in [(1, 0), (3, 20), (2, 10)] {
            bbr.on_ack(
                now,
                base + Duration::from_millis(send_offset_ms),
                smss,
                packet_number,
                SpaceId::Data,
                false,
                &rtt,
            );

            assert_eq!(bbr.state, BbrState::Startup);
            assert_eq!(bbr.round_count, 0);
            assert_eq!(bbr.full_bw_count, MAX_FULL_BW_COUNT - 1);
            assert_eq!(bbr.cwnd, cwnd_before);
        }

        let pending = bbr.rs.expect("current ACK sample");
        assert_eq!(pending.last_end_seq, 3);
        assert_eq!(pending.rtt, Duration::from_millis(80));
        assert_eq!(pending.newly_acked, 3 * smss);
        assert_eq!(pending.delivery_rate, 0.0);

        bbr.on_end_acks(now, 0, false, Some(3), SpaceId::Data);

        let completed = bbr.rs.expect("completed ACK sample");
        assert_eq!(completed.last_end_seq, 3);
        assert_eq!(completed.rtt, Duration::from_millis(80));
        assert_eq!(completed.interval, Duration::from_millis(100));
        assert_eq!(completed.delivery_rate, 3.0 * smss as f64 / 0.1);
        assert_eq!(completed.newly_acked, 0);
        assert_eq!(completed.lost, 0);
        assert_eq!(bbr.round_count, 1);
        assert_eq!(bbr.full_bw_count, 0);
        assert!(!bbr.full_bw_reached);
        assert_eq!(bbr.state, BbrState::Startup);
        assert_eq!(bbr.cwnd, cwnd_before + 3 * smss);

        // The connection applies a probe's final MTU only after ending the ACK transaction.
        // With ACK-local byte credit already consumed and cleared, recomputing controls cannot
        // consume a partial batch or credit the stretched ACK a second time.
        let cwnd_after_ack = bbr.cwnd;
        bbr.on_mtu_update((smss + 100) as u16);
        assert_eq!(bbr.cwnd, cwnd_after_ack);
        let after_mtu = bbr.rs.expect("completed sample survives the MTU callback");
        assert_eq!(after_mtu.newly_acked, 0);
        assert_eq!(after_mtu.last_end_seq, 3);
    }

    #[test]
    fn invalid_ack_sample_still_updates_once_and_closes_epoch() {
        let sent = Instant::now();
        let now = sent + Duration::from_millis(100);
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        bbr.min_rtt = Duration::from_millis(200);
        bbr.min_rtt_stamp = Some(now);
        bbr.probe_rtt_min_delay = Duration::from_millis(200);
        bbr.probe_rtt_min_stamp = Some(now);
        bbr.on_packet_sent(sent, smss as u16, 1, SpaceId::Data);

        let cwnd_before = bbr.cwnd;
        let rtt = RttEstimator::new(Duration::from_millis(100));
        bbr.on_ack(now, sent, smss, 1, SpaceId::Data, false, &rtt);
        assert_eq!(bbr.round_count, 0);
        assert_eq!(bbr.cwnd, cwnd_before);

        bbr.on_end_acks(now, 0, false, Some(1), SpaceId::Data);

        let completed = bbr
            .rs
            .expect("invalid sample remains available to loss handling");
        assert!(!bbr.ack_epoch_open);
        assert_eq!(completed.interval, Duration::from_millis(100));
        assert_eq!(completed.delivery_rate, 0.0);
        assert_eq!(completed.newly_acked, 0);
        assert_eq!(completed.lost, 0);
        assert_eq!(bbr.round_count, 1);
        assert_eq!(bbr.cwnd, cwnd_before + smss);

        // The next ACK replaces the retained invalid sample before accumulating bytes, rather
        // than inheriting its packet selection or zero-rate accounting epoch.
        let second_sent = now + Duration::from_millis(10);
        let second_now = second_sent + Duration::from_millis(100);
        bbr.on_packet_sent(second_sent, smss as u16, 2, SpaceId::Data);
        bbr.on_ack(second_now, second_sent, smss, 2, SpaceId::Data, false, &rtt);
        let second_pending = bbr.rs.expect("second ACK-local sample");
        assert!(bbr.ack_epoch_open);
        assert_eq!(second_pending.last_end_seq, 2);
        assert_eq!(second_pending.prior_delivered, smss);
        assert_eq!(second_pending.newly_acked, smss);
        assert_eq!(second_pending.delivery_rate, 0.0);
        assert_eq!(bbr.cwnd, cwnd_before + smss);

        bbr.on_end_acks(second_now, 0, false, Some(2), SpaceId::Data);
        assert!(!bbr.ack_epoch_open);
        assert_eq!(bbr.round_count, 2);
        assert_eq!(bbr.cwnd, cwnd_before + 2 * smss);
    }

    #[test]
    fn completed_sample_serves_loss_then_next_ack_replaces_it() {
        let sent = Instant::now();
        let now = sent + Duration::from_millis(100);
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        bbr.min_rtt = Duration::from_millis(50);
        bbr.min_rtt_stamp = Some(now);
        bbr.probe_rtt_min_delay = Duration::from_millis(50);
        bbr.probe_rtt_min_stamp = Some(now);
        let rtt = RttEstimator::new(Duration::from_millis(100));

        bbr.on_packet_sent(sent, smss as u16, 1, SpaceId::Data);
        bbr.on_ack(now, sent, smss, 1, SpaceId::Data, false, &rtt);
        bbr.on_end_acks(now, 0, false, Some(1), SpaceId::Data);
        let completed = bbr.rs.expect("completed sample");
        assert_eq!(completed.last_end_seq, 1);
        assert_eq!(completed.lost, 0);

        // Quinn detects packet loss after on_end_acks (and timers can detect it before the next
        // ACK), so the completed sample must remain available to attribute the loss volume and
        // send-time inflight while ProbeBW is sampling congestion.
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        let lost_sent = now + Duration::from_millis(10);
        // Keep one packet loss below the ProbeBW high-loss threshold so the sample retains the
        // packet's direct send-time inflight value rather than the loss-prefix crossing point.
        bbr.inflight = 100 * smss;
        bbr.on_packet_sent(lost_sent, smss as u16, 2, SpaceId::Data);
        let loss_transaction = bbr.on_packet_lost(
            smss as u16,
            2,
            SpaceId::Data,
            lost_sent + Duration::from_millis(100),
        );
        assert!(loss_transaction.is_some());
        let after_loss = bbr.rs.expect("completed sample remains the loss workspace");
        assert_eq!(after_loss.last_end_seq, 1);
        assert_eq!(after_loss.tx_in_flight, 101 * smss);
        assert_eq!(after_loss.lost, smss);

        // Mirror the connection's in-flight removal, then start the next ACK. Its first packet
        // callback must replace all loss-workspace fields with a fresh ACK-local sample.
        bbr.inflight = 0;
        let next_sent = lost_sent + Duration::from_millis(110);
        let next_now = next_sent + Duration::from_millis(100);
        bbr.on_packet_sent(next_sent, smss as u16, 3, SpaceId::Data);
        bbr.on_ack(next_now, next_sent, smss, 3, SpaceId::Data, false, &rtt);
        let next_pending = bbr.rs.expect("next ACK replaces loss workspace");
        assert_eq!(next_pending.last_end_seq, 3);
        assert_eq!(next_pending.newly_acked, smss);
        assert_eq!(next_pending.lost, 0);
        assert_eq!(next_pending.delivery_rate, 0.0);

        bbr.on_end_acks(next_now, 0, false, Some(3), SpaceId::Data);
        assert!(!bbr.ack_epoch_open);
    }

    #[test]
    fn production_callbacks_keep_inflight_authoritative_across_loss_and_send() {
        let first_sent = Instant::now();
        let second_sent = first_sent + Duration::from_millis(1);
        let acked_at = second_sent + Duration::from_millis(100);
        let third_sent = acked_at + Duration::from_millis(1);
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        let rtt = RttEstimator::new(Duration::from_millis(100));

        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            first_sent,
            smss as u16,
            0,
            1,
            SpaceId::Data,
            false,
        );
        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            second_sent,
            smss as u16,
            smss,
            2,
            SpaceId::Data,
            false,
        );
        bbr.on_ack(acked_at, first_sent, smss, 1, SpaceId::Data, false, &rtt);
        bbr.on_end_acks(acked_at, smss, false, Some(1), SpaceId::Data);

        bbr.on_packet_lost(smss as u16, 2, SpaceId::Data, acked_at);
        assert_eq!(bbr.inflight, 0);
        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            third_sent,
            smss as u16,
            0,
            3,
            SpaceId::Data,
            false,
        );

        let third = bbr.packets[SpaceId::Data as usize]
            .back()
            .expect("third packet");
        assert_eq!(bbr.inflight, smss);
        assert_eq!(third.tx_in_flight, smss);
        assert_eq!(third.first_send_time, third_sent);
        assert_eq!(third.delivered_time, third_sent);
    }

    #[test]
    fn probe_stopping_without_a_completed_probe_up_does_not_advance_max_bw_filter() {
        let now = Instant::now();
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: false,
            is_operational_rtt_evidence: false,
            tx_in_flight: BASE_DATAGRAM_SIZE,
            packet_number: 0,
            space: SpaceId::Data,
            size: BASE_DATAGRAM_SIZE as u16,
            lost: 0,
            acknowledged: true,
            stale: 0,
            retired: false,
            round_count: 0,
        };
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);

        assert_eq!(bbr.ack_phase, AckPhase::Init);
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.ack_phase = AckPhase::ProbeStopping;
        bbr.bw_probe_samples = true;
        bbr.round_start = true;
        bbr.rs = Some(BbrRateSample {
            delivery_rate: 1_000_000.0,
            is_app_limited: false,
            interval: Duration::from_millis(1),
            delivered: BASE_DATAGRAM_SIZE,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(1),
            ack_elapsed: Duration::from_millis(1),
            rtt: Duration::from_millis(1),
            tx_in_flight: BASE_DATAGRAM_SIZE,
            newly_acked: BASE_DATAGRAM_SIZE,
            lost: 0,
            last_end_seq: 0,
            last_packet: packet,
        });

        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, 0);
        assert_eq!(bbr.ack_phase, AckPhase::Init);
        assert!(!bbr.bw_probe_samples);

        for _ in 0..3 {
            bbr.round_start = true;
            assert!(!bbr.adapt_long_term_model());
        }
        assert_eq!(bbr.cycle_count, 0);
    }

    #[test]
    fn app_limited_probe_loss_warns_without_inventing_an_inflight_cap() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let sample_inflight = 64 * smss;
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: true,
            is_operational_rtt_evidence: false,
            tx_in_flight: sample_inflight,
            packet_number: 0,
            space: SpaceId::Data,
            size: smss as u16,
            lost: 0,
            acknowledged: false,
            stale: 0,
            retired: false,
            round_count: 0,
        };

        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.cwnd = sample_inflight;
        bbr.bdp = sample_inflight;
        bbr.rs = Some(BbrRateSample {
            delivery_rate: 1_000_000.0,
            is_app_limited: true,
            interval: Duration::from_millis(100),
            delivered: smss,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(100),
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: sample_inflight,
            newly_acked: 0,
            lost: smss,
            last_end_seq: 0,
            last_packet: packet,
        });

        bbr.handle_inflight_too_high(now);

        // Draft-06 records the high-loss probe but refuses an application-limited
        // sample as evidence for a finite safe inflight volume.
        assert!(bbr.prev_probe_too_high);
        assert!(!bbr.bw_probe_samples);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert_eq!(bbr.inflight_longterm, u64::MAX);

        // With no finite prior bound to reach, the warning is intentionally inert.
        assert!(!bbr.maybe_go_down(false, false));
    }

    #[test]
    fn spurious_probe_loss_restores_unset_cap_but_retains_inert_warning() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let finite_loss_cap = 64 * smss;
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: false,
            is_operational_rtt_evidence: false,
            tx_in_flight: finite_loss_cap,
            packet_number: 0,
            space: SpaceId::Data,
            size: smss as u16,
            lost: 0,
            acknowledged: false,
            stale: 0,
            retired: false,
            round_count: 0,
        };

        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.cwnd = finite_loss_cap;
        bbr.bdp = finite_loss_cap;
        bbr.rs = Some(BbrRateSample {
            delivery_rate: 1_000_000.0,
            is_app_limited: false,
            interval: Duration::from_millis(100),
            delivered: smss,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(100),
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: finite_loss_cap,
            newly_acked: 0,
            lost: smss,
            last_end_seq: 0,
            last_packet: packet,
        });

        assert!(bbr.enter_recovery(now, now - Duration::from_millis(1)));
        bbr.save_state_upon_loss();
        assert_eq!(bbr.undo_state, None);
        let saved_cwnd = bbr.cwnd;
        bbr.handle_inflight_too_high(now);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert!(bbr.inflight_longterm < u64::MAX);
        assert!(bbr.prev_probe_too_high);
        assert_eq!(bbr.undo_state, Some(BbrState::ProbeBw(ProbeBwSubstate::Up)));

        // Draft-06's undo set restores the model cap but deliberately does not
        // include the precautionary-probe history flags.
        bbr.cwnd = bbr.min_pipe_cwnd;
        let transaction = bbr
            .undo_transaction
            .expect("loss snapshot must own a recovery transaction");
        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Refill));
        assert_eq!(bbr.inflight_longterm, u64::MAX);
        assert_eq!(bbr.cwnd, saved_cwnd);
        assert_eq!(bbr.undo_state, None);
        assert!(bbr.prev_probe_too_high);

        // The retained warning cannot decelerate against an infinite cap.
        assert!(!bbr.maybe_go_down(false, false));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Refill));
    }

    #[test]
    fn later_losses_in_same_recovery_do_not_overwrite_undo_transaction() {
        let now = Instant::now();
        let first_sent = now - Duration::from_millis(100);
        let later_sent = now - Duration::from_millis(50);
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.cwnd = 240_000;
        bbr.bw_shortterm = 8_000_000.0;
        bbr.inflight_shortterm = 220_000;
        bbr.inflight_longterm = 230_000;

        assert!(bbr.enter_recovery(now, first_sent));
        bbr.save_state_upon_loss();
        bbr.handle_inflight_too_high_with_sample(now, 0, false);
        assert_eq!(bbr.undo_state, Some(BbrState::ProbeBw(ProbeBwSubstate::Up)));

        // A later packet declaration from the same RFC 9002 recovery episode
        // observes post-transition values. It must not replace the episode's
        // pre-loss model or transition marker.
        bbr.bw_shortterm = 1_000_000.0;
        bbr.inflight_shortterm = 20_000;
        bbr.inflight_longterm = 30_000;
        bbr.cwnd = 40_000;
        assert!(!bbr.enter_recovery(now + Duration::from_millis(1), later_sent));
        bbr.note_loss(SpaceId::Data, 1);

        assert_eq!(bbr.undo_state, Some(BbrState::ProbeBw(ProbeBwSubstate::Up)));
        assert_eq!(bbr.undo_bw_shortterm, 8_000_000.0);
        assert_eq!(bbr.undo_inflight_shortterm, 220_000);
        assert_eq!(bbr.undo_inflight_longterm, 230_000);
        assert_eq!(bbr.prior_cwnd, 240_000);
    }

    #[test]
    fn startup_loss_exit_is_marked_and_spurious_recovery_restores_startup() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: false,
            is_operational_rtt_evidence: false,
            tx_in_flight: 100 * smss,
            packet_number: 0,
            space: SpaceId::Data,
            size: smss as u16,
            lost: 0,
            acknowledged: false,
            stale: 0,
            retired: false,
            round_count: 0,
        };
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        bbr.cwnd = 240_000;
        bbr.max_bw = 6_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_micros(12_490);
        bbr.inflight_rtt = Duration::from_millis(100);
        assert!(bbr.enter_recovery(now, now - Duration::from_millis(100)));
        bbr.save_state_upon_loss();
        bbr.round_count = 2;
        bbr.recovery_start_round = 0;
        bbr.loss_round_start = true;
        bbr.loss_events_in_round = STARTUP_FULL_LOSS_CNT;
        bbr.rs = Some(BbrRateSample {
            delivery_rate: 1_000_000.0,
            is_app_limited: false,
            interval: Duration::from_millis(100),
            delivered: 100 * smss,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(100),
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: 100 * smss,
            newly_acked: 0,
            lost: 3 * smss,
            last_end_seq: 0,
            last_packet: packet,
        });

        bbr.check_startup_done();
        assert_eq!(bbr.state, BbrState::Drain);
        assert!(bbr.full_bw_reached);
        assert_eq!(bbr.undo_state, Some(BbrState::Startup));
        assert_eq!(
            bbr.inflight_longterm, 600_000,
            "Startup high-loss initialization must not fall back to raw fast-tail BDP"
        );

        bbr.cwnd = bbr.min_pipe_cwnd;
        let transaction = bbr
            .undo_transaction
            .expect("Startup loss snapshot must own a recovery transaction");
        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.state, BbrState::Startup);
        assert!(!bbr.full_bw_reached);
        assert_eq!(bbr.cwnd, 240_000);
        assert_eq!(bbr.undo_state, None);
    }

    fn startup_loss_gate_controller(config: Bbr3Config, sample_app_limited: bool) -> Bbr3 {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(config), smss as u16);
        bbr.cwnd = 240_000;
        bbr.max_bw = 6_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.inflight_rtt = Duration::from_millis(100);
        assert!(bbr.enter_recovery(now, now - Duration::from_millis(100)));
        bbr.save_state_upon_loss();
        bbr.round_count = 2;
        bbr.recovery_start_round = 0;
        bbr.loss_round_start = true;
        bbr.loss_events_in_round = STARTUP_FULL_LOSS_CNT;
        let mut sample = max_bw_epoch_sample(now, sample_app_limited);
        sample.delivered = 100 * smss;
        sample.tx_in_flight = 100 * smss;
        sample.lost = 20 * smss;
        sample.last_packet.is_app_limited = sample_app_limited;
        bbr.rs = Some(sample);
        bbr
    }

    #[test]
    fn compensated_app_limited_completed_decision_cannot_end_startup() {
        let mut bbr = startup_loss_gate_controller(mptunnel_loss_profile_config(), true);
        bbr.full_bw = bbr.max_bw / 6.0;
        bbr.completed_loss_round_is_high = true;
        bbr.completed_loss_decision_events = STARTUP_FULL_LOSS_CNT;
        bbr.completed_loss_round_raw_authority = false;

        bbr.check_startup_done();

        assert_eq!(
            (
                bbr.state,
                bbr.full_bw_reached,
                bbr.full_bw_now,
                bbr.undo_state,
                bbr.full_bw,
                bbr.max_bw,
            ),
            (
                BbrState::Startup,
                false,
                false,
                None,
                1_000_000.0,
                6_000_000.0,
            ),
            "an application-limited compensated-loss epoch has no Startup-exit authority and must not freeze its low full-bandwidth baseline",
        );
    }

    #[test]
    fn compensated_non_app_limited_completed_decision_defers_to_plateau() {
        let mut bbr = startup_loss_gate_controller(mptunnel_loss_profile_config(), false);
        bbr.completed_loss_round_is_high = true;
        bbr.completed_loss_decision_events = STARTUP_FULL_LOSS_CNT;
        bbr.completed_loss_round_raw_authority = false;

        bbr.check_startup_done();

        assert_eq!(bbr.state, BbrState::Startup);
        assert!(!bbr.full_bw_reached);
        assert_eq!(bbr.undo_state, None);
    }

    #[test]
    fn compensated_completed_epoch_never_derives_startup_authority_from_app_limited_state() {
        let now = Instant::now();
        for sample_app_limited in [false, true] {
            let mut bbr = Bbr3::new(
                Arc::new(mptunnel_loss_profile_config()),
                BASE_DATAGRAM_SIZE as u16,
            );
            let sample = max_bw_epoch_sample(now, sample_app_limited);
            bbr.delivered = sample.delivered;
            bbr.rs = Some(sample);
            bbr.update_latest_delivery_signals();
            bbr.update_congestion_signals(sample.last_packet, now);
            bbr.in_recovery = true;
            bbr.recovery_start_round = 0;
            bbr.round_count = 2;
            bbr.completed_loss_round_is_high = true;
            bbr.completed_loss_decision_events = STARTUP_FULL_LOSS_CNT;
            bbr.check_startup_done();
            assert_eq!(
                bbr.state,
                BbrState::Startup,
                "compensated loss has no Startup-exit authority regardless of application-limited state"
            );
        }
    }

    #[test]
    fn raw_and_zero_policy_startup_loss_authority_is_preserved() {
        let mut raw = startup_loss_gate_controller(mptunnel_loss_profile_config(), false);
        raw.completed_loss_round_is_high = true;
        raw.completed_loss_decision_events = STARTUP_FULL_LOSS_CNT;
        raw.completed_loss_round_raw_authority = true;
        raw.check_startup_done();
        assert_eq!(raw.state, BbrState::Drain);

        let mut zero = startup_loss_gate_controller(draft_bbr3_config(), false);
        zero.completed_loss_round_raw_authority = false;
        zero.check_startup_done();
        assert_eq!(zero.state, BbrState::Drain);
    }

    #[test]
    fn spurious_episode_without_loss_transition_restores_model_but_not_state() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.cwnd = 240_000;
        bbr.bw_shortterm = 8_000_000.0;
        bbr.inflight_shortterm = 220_000;
        bbr.inflight_longterm = 230_000;
        assert!(bbr.enter_recovery(now, now - Duration::from_millis(100)));
        bbr.save_state_upon_loss();
        assert_eq!(bbr.undo_state, None);

        bbr.cwnd = 40_000;
        bbr.bw_shortterm = 1_000_000.0;
        bbr.inflight_shortterm = 20_000;
        bbr.inflight_longterm = 30_000;
        let transaction = bbr
            .undo_transaction
            .expect("loss snapshot must own a recovery transaction");
        assert!(bbr.on_spurious_congestion_event(transaction));

        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Cruise));
        assert_eq!(bbr.cwnd, 240_000);
        assert_eq!(bbr.bw_shortterm, 8_000_000.0);
        assert_eq!(bbr.inflight_shortterm, 220_000);
        assert_eq!(bbr.inflight_longterm, 230_000);
        assert_eq!(bbr.undo_state, None);
    }

    #[test]
    fn packet_losses_share_one_recovery_transaction_until_it_is_abandoned() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.on_packet_sent(
            now - Duration::from_millis(2),
            BASE_DATAGRAM_SIZE as u16,
            1,
            SpaceId::Data,
        );
        bbr.on_packet_sent(
            now - Duration::from_millis(1),
            BASE_DATAGRAM_SIZE as u16,
            2,
            SpaceId::Data,
        );

        let first = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("first loss starts an undo-eligible recovery transaction");
        let second = bbr
            .on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                2,
                SpaceId::Data,
                now + Duration::from_nanos(1),
            )
            .expect("later loss in the same recovery remains in the transaction");
        assert_eq!(first, second);

        retire_test_transaction(&mut bbr, first);
        bbr.on_packet_sent(
            now - Duration::from_nanos(1),
            BASE_DATAGRAM_SIZE as u16,
            3,
            SpaceId::Data,
        );
        assert_eq!(
            bbr.on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                3,
                SpaceId::Data,
                now + Duration::from_nanos(2),
            ),
            None,
            "later same-recovery losses cannot revive an abandoned undo transaction"
        );
    }

    #[test]
    fn validated_ecn_in_same_recovery_taints_completed_late_loss_undo() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cwnd = 240_000;
        bbr.on_packet_sent(
            now - Duration::from_millis(2),
            BASE_DATAGRAM_SIZE as u16,
            1,
            SpaceId::Data,
        );
        bbr.on_packet_sent(
            now - Duration::from_millis(1),
            BASE_DATAGRAM_SIZE as u16,
            2,
            SpaceId::Data,
        );
        let loss_transaction = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("packet loss starts a recovery transaction");

        // The CE-marked packet predates recovery_start_time, so ECN does not start a new RFC 9002
        // episode. It is nevertheless genuine congestion evidence and must invalidate loss undo.
        bbr.on_congestion_event(
            now + Duration::from_nanos(1),
            now - Duration::from_millis(1),
            false,
            true,
            0,
            2,
            SpaceId::Data,
        );
        assert_eq!(bbr.undo_transaction, Some(loss_transaction));
        bbr.on_validated_ecn_congestion_event();

        let cwnd_after_ecn = bbr.cwnd;
        assert!(!bbr.on_spurious_congestion_event(loss_transaction));
        assert_eq!(bbr.cwnd, cwnd_after_ecn);
    }

    #[test]
    fn newer_ecn_recovery_supersedes_old_late_loss_transaction() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.cwnd = 240_000;
        bbr.on_packet_sent(
            now - Duration::from_millis(1),
            BASE_DATAGRAM_SIZE as u16,
            1,
            SpaceId::Data,
        );
        let old_transaction = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("first packet loss starts a recovery transaction");

        let newer_sent = now + Duration::from_millis(1);
        bbr.check_recovery_done(newer_sent);
        bbr.on_packet_sent(newer_sent, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        bbr.on_congestion_event(
            now + Duration::from_millis(2),
            newer_sent,
            false,
            true,
            0,
            2,
            SpaceId::Data,
        );
        let newer_transaction = bbr
            .undo_transaction
            .expect("attributable CE starts its own recovery snapshot");
        assert_ne!(old_transaction, newer_transaction);

        // Production validates and responds to CE before attempting the deferred late-ACK undo.
        // The valid CE then taints its own snapshot, and the older transaction cannot restore it.
        bbr.on_validated_ecn_congestion_event();
        bbr.cwnd = 80_000;
        assert!(!bbr.on_spurious_congestion_event(old_transaction));
        assert_eq!(bbr.cwnd, 80_000);
        assert_eq!(bbr.undo_transaction, None);
    }

    #[test]
    fn ambiguous_valid_ecn_taints_loss_undo_without_controller_attribution() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        assert!(bbr.enter_recovery(now, now - Duration::from_millis(1)));
        bbr.save_state_upon_loss();
        let transaction = bbr.undo_transaction.expect("loss undo transaction");

        // The connection invokes only this validation hook when cumulative ECN feedback is valid
        // but cannot be attributed to a wholly current controller cohort.
        bbr.on_validated_ecn_congestion_event();
        assert!(!bbr.on_spurious_congestion_event(transaction));
    }

    #[test]
    fn precautionary_probe_uses_pre_adapt_packetized_cap_and_accelerates() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let packetized_inflight = 75 * smss;
        // A loss-derived byte bound need not be an exact multiple of SMSS. The
        // bound has been reached when no additional full packet can fit.
        let loss_derived_bound = packetized_inflight + smss / 2;
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: false,
            is_operational_rtt_evidence: false,
            tx_in_flight: loss_derived_bound,
            packet_number: 0,
            space: SpaceId::Data,
            size: smss as u16,
            lost: 0,
            acknowledged: true,
            stale: 0,
            retired: false,
            round_count: 0,
        };
        let sample = |newly_acked| BbrRateSample {
            delivery_rate: 1_000_000.0,
            is_app_limited: false,
            interval: Duration::from_millis(100),
            delivered: smss,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(100),
            ack_elapsed: Duration::from_millis(100),
            rtt: Duration::from_millis(100),
            tx_in_flight: loss_derived_bound,
            newly_acked,
            lost: 0,
            last_end_seq: 0,
            last_packet: packet,
        };

        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        assert_eq!(bbr.ack_phase, AckPhase::Init);
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.ack_phase = AckPhase::ProbeFeedback;
        bbr.bw_probe_samples = true;
        bbr.prev_probe_too_high = true;
        bbr.inflight_longterm = loss_derived_bound;
        bbr.inflight = packetized_inflight;
        bbr.cwnd = loss_derived_bound;
        bbr.is_cwnd_limited = true;
        bbr.probe_up_cnt = u64::MAX;
        bbr.rs = Some(sample(0));

        bbr.update_probe_bw_cycle_phase(now);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert_eq!(bbr.ack_phase, AckPhase::ProbeStopping);
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );
        assert!(bbr.prev_probe_precautionary);
        assert!(!bbr.prev_probe_too_high);

        // One safe feedback round starts the second, persistent probe.
        let cycle_before_feedback = bbr.cycle_count;
        bbr.round_start = true;
        bbr.rs = Some(sample(0));
        bbr.update_probe_bw_cycle_phase(now + Duration::from_millis(100));
        assert_eq!(bbr.cycle_count, cycle_before_feedback + 1);
        assert_eq!(bbr.max_bw_advance_pending, None);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Refill));
        assert_eq!(bbr.ack_phase, AckPhase::Refilling);
        assert!(!bbr.bw_probe_samples);
        assert!(!bbr.prev_probe_precautionary);

        // Clearing ACKS_PROBE_STOPPING has no max-BW clock side effect; the completed ProbeUP
        // boundary was already consumed by the first ordinary feedback round above.
        assert!(!bbr.adapt_long_term_model());
        assert_eq!(bbr.cycle_count, cycle_before_feedback + 1);

        bbr.round_start = true;
        bbr.rs = Some(sample(0));
        bbr.update_probe_bw_cycle_phase(now + Duration::from_millis(200));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert_eq!(bbr.ack_phase, AckPhase::ProbeStarting);
        assert!(bbr.bw_probe_samples);

        // ACK processing can raise the bound, but the old cwnd still proves the
        // preceding model epoch constrained the probe. Do not end ProbeUP on a
        // false plateau.
        let old_bound = bbr.inflight_longterm;
        bbr.ack_phase = AckPhase::ProbeFeedback;
        bbr.round_start = true;
        bbr.is_cwnd_limited = true;
        bbr.cwnd = old_bound;
        bbr.inflight = old_bound.saturating_sub(smss / 2);
        bbr.probe_up_cnt = 1;
        bbr.full_bw_now = true;
        bbr.full_bw_count = MAX_FULL_BW_COUNT;
        bbr.rs = Some(sample(smss));
        bbr.update_probe_bw_cycle_phase(now + Duration::from_millis(300));
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert!(bbr.inflight_longterm > old_bound);
        assert!(!bbr.full_bw_now);
        assert_eq!(bbr.full_bw_count, 0);
    }

    /// A packet in flight in the link simulator: its packet number and the
    /// simulator-nanosecond timestamps at which it was sent and will be acked.
    struct SimPacket {
        pn: u64,
        send_ns: u64,
        ack_ns: u64,
    }

    /// Single-bottleneck FIFO link simulator driving the real BBR
    /// `on_packet_sent`/`on_ack`/`on_end_acks` path against a constant bandwidth
    /// `bw`, constant propagation `rtt_ns`, and an infinite buffer (no loss).
    /// Packets queue at the bottleneck and are served at `bw`. The sender always
    /// has data, paced at BBR's chosen rate, so it is cwnd-limited (never
    /// application-limited). Shared harness for the constant-link tests
    /// (A.1/A.3/A.5/A.8/A.9/A.10); tests needing loss, app-limiting, a mid-flight
    /// bandwidth change, idle periods, or ACK aggregation use their own loops.
    struct Sim {
        bbr: Bbr3,
        base: Instant,
        rtt_est: RttEstimator,
        flight: VecDeque<SimPacket>,
        now_ns: u64,
        next_send_ns: u64,
        // time at which the bottleneck finishes serving everything queued so far
        btl_free_ns: u64,
        inflight: u64,
        pn: u64,
        mss: u64,
        fwd_ns: u64,
        ret_ns: u64,
        // bottleneck serialization time for one MSS-sized packet
        btl_service_ns: u64,
    }

    impl Sim {
        fn new(config: Bbr3Config, mss: u64, bw: f64, rtt_ns: u64) -> Self {
            Self {
                bbr: Bbr3::new(Arc::new(config), mss as u16),
                base: Instant::now(),
                rtt_est: RttEstimator::new(Duration::from_nanos(rtt_ns)),
                flight: VecDeque::new(),
                now_ns: 0,
                next_send_ns: 0,
                btl_free_ns: 0,
                inflight: 0,
                pn: 0,
                mss,
                fwd_ns: rtt_ns / 2,
                ret_ns: rtt_ns / 2,
                btl_service_ns: (mss as f64 / bw * 1e9).round() as u64,
            }
        }

        /// Convert a simulator-nanosecond offset into an `Instant`.
        fn at(&self, off_ns: u64) -> Instant {
            self.base + Duration::from_nanos(off_ns)
        }

        /// Drive the send/ack loop for up to `max_iters` steps. On each step the
        /// sender sends if the window allows and a send is due no later than the
        /// next ack, otherwise it processes the next ack. `on_send` runs after each
        /// send, `on_ack` after each `on_end_acks`; either returning
        /// `ControlFlow::Break` stops the loop. Panics if the window fills with
        /// nothing in flight, or if `max_iters` elapses without a break.
        fn run(
            &mut self,
            max_iters: u64,
            mut on_send: impl FnMut(&mut Bbr3) -> ControlFlow<()>,
            mut on_ack: impl FnMut(&mut Bbr3, u64, u64, u64) -> ControlFlow<()>,
        ) {
            for _ in 0..max_iters {
                let can_send = self.inflight + self.mss <= self.bbr.window();
                // Report the cwnd-blocked signal as the connection layer does: always-backlogged,
                // so whenever the window (not pacing) is what stops the send, the flow is cwnd-limited.
                if !can_send {
                    self.bbr.on_cwnd_limited();
                }
                let next_ack = self.flight.front().map(|p| p.ack_ns);
                let do_send = can_send && next_ack.is_none_or(|ack| self.next_send_ns <= ack);

                if do_send {
                    self.now_ns = self.now_ns.max(self.next_send_ns);
                    let send_ns = self.now_ns;
                    // enqueue at the FIFO bottleneck, served at bw
                    let arrival = send_ns + self.fwd_ns;
                    let service_start = arrival.max(self.btl_free_ns);
                    let finish = service_start + self.btl_service_ns;
                    self.btl_free_ns = finish;
                    let ack_ns = finish + self.ret_ns;

                    self.bbr.on_packet_sent(
                        self.base + Duration::from_nanos(send_ns),
                        self.mss as u16,
                        self.pn,
                        SpaceId::Data,
                    );
                    self.inflight += self.mss;
                    self.flight.push_back(SimPacket {
                        pn: self.pn,
                        send_ns,
                        ack_ns,
                    });

                    // pace the next send at BBR's chosen pacing rate
                    let pacing = self.bbr.pacing_rate.max(1.0);
                    self.next_send_ns = send_ns + (self.mss as f64 / pacing * 1e9).round() as u64;
                    self.pn += 1;

                    if on_send(&mut self.bbr).is_break() {
                        return;
                    }
                } else if let Some(p) = self.flight.pop_front() {
                    self.now_ns = self.now_ns.max(p.ack_ns);
                    self.inflight -= self.mss;
                    let now_at = self.base + Duration::from_nanos(self.now_ns);
                    let send_at = self.base + Duration::from_nanos(p.send_ns);
                    self.rtt_est.update(
                        Duration::ZERO,
                        Duration::from_nanos(self.now_ns - p.send_ns),
                    );
                    self.bbr.on_ack(
                        now_at,
                        send_at,
                        self.mss,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &self.rtt_est,
                    );
                    self.bbr
                        .on_end_acks(now_at, self.inflight, false, Some(p.pn), SpaceId::Data);

                    if on_ack(&mut self.bbr, self.now_ns, self.inflight, p.pn).is_break() {
                        return;
                    }
                } else {
                    panic!("simulation stalled: window full but nothing in flight");
                }
            }
            panic!("simulation exceeded {max_iters} iterations without reaching the target state");
        }
    }

    #[test]
    fn recovery_transaction_identity_does_not_rewind_across_clones() {
        let now = Instant::now();
        let mut original = Bbr3::new(Arc::new(Bbr3Config::default()), 1200);
        assert!(original.enter_recovery(now, now));
        let common = original.recovery_transaction.unwrap();
        let mut candidate = original.clone();
        assert_eq!(candidate.recovery_transaction, Some(common));
        assert!(
            candidate.enter_recovery(now + Duration::from_secs(1), now + Duration::from_millis(1))
        );
        assert!(original.enter_recovery(now + Duration::from_secs(2), now + Duration::from_secs(1)));
        assert_ne!(
            candidate.recovery_transaction, original.recovery_transaction,
            "rollback must not reuse a transaction still retained from a candidate"
        );
        candidate
            .recovery_transaction_sequence
            .store(u64::MAX, Ordering::Relaxed);
        assert!(original.enter_recovery(now + Duration::from_secs(3), now + Duration::from_secs(3)));
        assert!(original.loss_journal_raw_only);
        assert_eq!(
            original.recovery_transaction, None,
            "lineage identity exhaustion cannot wrap and revive old proof"
        );
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct VariableDelayPoint {
        at_ns: u64,
        delivered: u64,
        min_rtt: Duration,
        inflight_rtt: Duration,
        max_bw: f64,
        pacing_rate: f64,
        cwnd: u64,
        state: BbrState,
    }

    struct VariableDelayRun {
        trace: Vec<VariableDelayPoint>,
        state_transitions: Vec<(u64, BbrState)>,
    }

    impl std::ops::Deref for VariableDelayRun {
        type Target = [VariableDelayPoint];

        fn deref(&self) -> &Self::Target {
            &self.trace
        }
    }

    /// Drive one always-backlogged, lossless connection over a constant-rate
    /// bottleneck. The data path and bottleneck are identical in both arms. In
    /// the experimental arm exactly one ACK has a short return delay, modeling
    /// netem's `reorder` behavior where one selected packet bypasses the normal
    /// delay queue. All packets are eventually acknowledged; only ACK timing is
    /// changed, so delivered capacity and loss evidence are identical.
    fn run_scripted_fast_tail(
        fast_tail: bool,
        emulate_legacy_min_rtt_inflight: bool,
    ) -> VariableDelayRun {
        const MSS: u64 = 1452;
        const BW: f64 = 6_000_000.0; // 48 Mbit/s
        const FWD_NS: u64 = 6_000_000;
        const NORMAL_RET_NS: u64 = 93_758_000;
        const FAST_RET_NS: u64 = 6_248_000;
        const FAST_TAIL_AT_NS: u64 = 8_000_000_000;
        const END_NS: u64 = 23_000_000_000;
        const SAMPLE_NS: u64 = 250_000_000;

        let config = Bbr3Config {
            probe_rng_seed: Some([0x5a; 16]),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        let base = Instant::now();
        let mut rtt_est = RttEstimator::new(Duration::from_millis(100));
        // (ACK time, packet number, send time). A heap is required because the
        // fast-tail ACK overtakes earlier ACKs by design.
        let mut flight: BinaryHeap<Reverse<(u64, u64, u64)>> = BinaryHeap::new();
        let mut now_ns = 0u64;
        let mut next_send_ns = 0u64;
        let mut btl_free_ns = 0u64;
        let mut inflight = 0u64;
        let mut pn = 0u64;
        let service_ns = (MSS as f64 / BW * 1e9).round() as u64;
        let mut injected = false;
        let mut next_sample_ns = SAMPLE_NS;
        let mut trace = Vec::new();
        let mut state_transitions = vec![(0, bbr.state)];

        for _ in 0..5_000_000u64 {
            if now_ns >= END_NS {
                break;
            }
            let can_send = inflight + MSS <= bbr.window();
            let next_ack = flight.peek().map(|entry| entry.0 .0);
            let next_send_event = can_send.then_some(now_ns.max(next_send_ns));
            let next_ack_event = next_ack.map(|ack_ns| now_ns.max(ack_ns));
            let do_send = next_send_event
                .is_some_and(|send_ns| next_ack_event.is_none_or(|ack_ns| send_ns <= ack_ns));
            let next_event_ns = if do_send {
                next_send_event.expect("send event")
            } else {
                next_ack_event
                    .expect("scripted variable-delay simulation stalled without packets in flight")
            };

            // Sampling is its own simulator event. Record the state before the
            // first network event after the exact deadline; if an event lands
            // exactly on the deadline, process all same-time events first.
            if next_sample_ns < next_event_ns {
                now_ns = next_sample_ns;
                trace.push(VariableDelayPoint {
                    at_ns: next_sample_ns,
                    delivered: bbr.delivered,
                    min_rtt: bbr.min_rtt,
                    inflight_rtt: bbr.inflight_rtt,
                    max_bw: bbr.max_bw,
                    pacing_rate: bbr.pacing_rate,
                    cwnd: bbr.cwnd,
                    state: bbr.state,
                });
                next_sample_ns += SAMPLE_NS;
                continue;
            }

            if !can_send {
                bbr.on_cwnd_limited();
            }

            if do_send {
                now_ns = next_event_ns;
                let send_ns = now_ns;
                let arrival_ns = send_ns + FWD_NS;
                let service_start_ns = arrival_ns.max(btl_free_ns);
                let finish_ns = service_start_ns + service_ns;
                btl_free_ns = finish_ns;
                let short = fast_tail && !injected && send_ns >= FAST_TAIL_AT_NS;
                if short {
                    injected = true;
                }
                let return_ns = if short { FAST_RET_NS } else { NORMAL_RET_NS };
                let ack_ns = finish_ns + return_ns;

                bbr.on_packet_sent(
                    base + Duration::from_nanos(send_ns),
                    MSS as u16,
                    pn,
                    SpaceId::Data,
                );
                inflight += MSS;
                flight.push(Reverse((ack_ns, pn, send_ns)));
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(Reverse((ack_ns, acked_pn, send_ns))) = flight.pop() {
                now_ns = next_event_ns;
                debug_assert_eq!(now_ns, now_ns.max(ack_ns));
                inflight -= MSS;
                let sample_rtt = Duration::from_nanos(now_ns - send_ns);
                rtt_est.update(Duration::ZERO, sample_rtt);
                let now = base + Duration::from_nanos(now_ns);
                bbr.on_ack(
                    now,
                    base + Duration::from_nanos(send_ns),
                    MSS,
                    acked_pn,
                    SpaceId::Data,
                    false,
                    &rtt_est,
                );
                bbr.on_end_acks(now, inflight, false, Some(acked_pn), SpaceId::Data);
                if emulate_legacy_min_rtt_inflight {
                    // Recompute the next send opportunity with the pre-candidate
                    // one-delay model. `on_end_acks` has already consumed and
                    // cleared ACK byte credit, so this cannot double-count cwnd
                    // growth; it only removes the operational-flight lift.
                    bbr.inflight_rtt = bbr.min_rtt;
                    bbr.update_control_parameters();
                }
            } else {
                panic!("scripted variable-delay simulation stalled without packets in flight");
            }

            if state_transitions
                .last()
                .is_none_or(|(_, state)| *state != bbr.state)
            {
                state_transitions.push((now_ns, bbr.state));
            }
        }

        assert!(
            now_ns >= END_NS,
            "scripted simulation did not reach its deadline"
        );
        assert_eq!(
            bbr.lost, 0,
            "the scripted variable-delay ablation is lossless"
        );
        assert_eq!(
            injected, fast_tail,
            "fast-tail script did not match its arm"
        );
        VariableDelayRun {
            trace,
            state_transitions,
        }
    }

    fn trace_min_rate(trace: &[VariableDelayPoint], from_s: u64, to_s: u64) -> f64 {
        trace
            .iter()
            .filter(|point| {
                point.at_ns >= from_s * 1_000_000_000 && point.at_ns < to_s * 1_000_000_000
            })
            .map(|point| point.pacing_rate)
            .fold(f64::INFINITY, f64::min)
    }

    fn trace_max_rate(trace: &[VariableDelayPoint], from_s: u64, to_s: u64) -> f64 {
        trace
            .iter()
            .filter(|point| {
                point.at_ns >= from_s * 1_000_000_000 && point.at_ns < to_s * 1_000_000_000
            })
            .map(|point| point.pacing_rate)
            .fold(0.0, f64::max)
    }

    fn trace_delivered_at(trace: &[VariableDelayPoint], at_ns: u64) -> u64 {
        trace
            .iter()
            .find(|point| point.at_ns == at_ns)
            .expect("trace did not reach requested delivery checkpoint")
            .delivered
    }

    fn max_trace_down_residence_ns(
        transitions: &[(u64, BbrState)],
        from_ns: u64,
        to_ns: u64,
    ) -> u64 {
        transitions
            .iter()
            .enumerate()
            .filter_map(|(index, &(entered_ns, state))| {
                let exited_ns = transitions
                    .get(index + 1)
                    .map_or(to_ns, |(transition_ns, _)| *transition_ns);
                let clipped_entry_ns = entered_ns.max(from_ns);
                let clipped_exit_ns = exited_ns.min(to_ns);
                (state == BbrState::ProbeBw(ProbeBwSubstate::Down)
                    && clipped_entry_ns < clipped_exit_ns)
                    .then(|| clipped_exit_ns - clipped_entry_ns)
            })
            .max()
            .unwrap_or(0)
    }

    #[test]
    fn operating_ack_delay_belongs_only_to_the_exact_low_flight_sample() {
        let ms = Duration::from_millis;
        for (largest, space, hold, expected) in [
            (5, SpaceId::Data, 18, 141),
            (5, SpaceId::Data, 19, 140),
            (5, SpaceId::Data, 20, 159), // below the observed minimum
            (5, SpaceId::Data, 160, 159),
            (5, SpaceId::Data, 0, 159),
            (6, SpaceId::Data, 18, 159), // another packet owns the delay
            (5, SpaceId::Handshake, 18, 159),
        ] {
            let at = Instant::now();
            let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), 1200);
            bbr.min_rtt = ms(140);
            bbr.min_rtt_stamp = Some(at);
            bbr.probe_rtt_min_delay = ms(140);
            bbr.probe_rtt_min_stamp = Some(at);
            let rtt = RttEstimator::new(ms(140));
            let ack = at + ms(159);
            bbr.on_packet_sent(at, 1200, 5, SpaceId::Data);
            bbr.on_ack(ack, at, 1200, 5, SpaceId::Data, false, &rtt);
            bbr.on_end_acks_with_delay(ack, 0, false, largest, space, ms(hold));
            assert_eq!(bbr.inflight_rtt_filter.len(), 1);
            assert_eq!(bbr.inflight_rtt_filter[0], ms(expected));
            assert_eq!(bbr.min_rtt, ms(140));
            assert_eq!(bbr.rs.unwrap().rtt, ms(159));
        }
    }

    #[test]
    fn operating_ack_delay_does_not_create_a_vote_or_replace_an_unknown_minimum() {
        let at = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), 1200);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let ack = at + Duration::from_millis(150);
        bbr.on_packet_sent(at, 1200, 1, SpaceId::Data);
        bbr.on_ack(ack, at, 1200, 1, SpaceId::Data, false, &rtt);
        bbr.on_end_acks_with_delay(ack, 0, false, 1, SpaceId::Data, Duration::from_millis(20));
        assert_eq!(bbr.inflight_rtt_filter[0], ack - at);
        assert!(bbr.inflight_rtt_ack_epoch.is_none());

        // A real busy flight has no operational vote, even with ACK Delay.
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.full_bw_reached = true;
        bbr.inflight = 1200;
        bbr.app_limited = 0;
        bbr.on_packet_sent(ack, 1200, 2, SpaceId::Data);
        let next = ack + Duration::from_millis(175);
        bbr.on_ack(next, ack, 1200, 2, SpaceId::Data, false, &rtt);
        bbr.on_end_acks_with_delay(
            next,
            1200,
            false,
            2,
            SpaceId::Data,
            Duration::from_millis(25),
        );
        assert_eq!(bbr.inflight_rtt_filter.len(), 1);
    }

    #[test]
    fn inflight_rtt_rejects_fast_tail_and_ignores_standing_queue_samples() {
        let base = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.max_bw = 6_000_000.0;
        bbr.min_rtt = Duration::from_micros(12_490);
        bbr.update_inflight_rtt(Duration::from_millis(100));
        bbr.update_inflight_rtt(Duration::from_millis(100));
        assert_eq!(bbr.inflight_rtt, Duration::from_millis(100));

        // A real normal ProbeBW ACK with 300ms of standing queue is not tagged
        // and therefore cannot feed the low-flight evidence filter.
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.full_bw_reached = true;
        bbr.bw = bbr.max_bw;
        bbr.delivered = 1;
        bbr.delivered_time = Some(base);
        bbr.first_send_time = Some(base);
        bbr.probe_rtt_min_delay = bbr.min_rtt;
        bbr.probe_rtt_min_stamp = Some(base);
        let mut rtt = RttEstimator::new(Duration::from_millis(300));
        bbr.on_packet_sent(base, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let ack_at = base + Duration::from_millis(300);
        rtt.update(Duration::ZERO, Duration::from_millis(300));
        bbr.on_ack(
            ack_at,
            base,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
            false,
            &rtt,
        );
        bbr.on_end_acks(ack_at, 0, false, Some(1), SpaceId::Data);
        assert_eq!(bbr.inflight_rtt, Duration::from_millis(100));
        assert_eq!(bbr.inflight_rtt_filter.len(), 2);
    }

    #[test]
    fn established_operational_rtt_rejects_one_low_flight_fast_tail() {
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.max_bw = 6_000_000.0;
        bbr.min_rtt = Duration::from_micros(12_490);
        bbr.update_inflight_rtt(Duration::from_millis(100));
        bbr.update_inflight_rtt(Duration::from_millis(100));
        bbr.update_inflight_rtt(Duration::from_micros(12_490));

        assert_eq!(
            bbr.inflight_rtt,
            Duration::from_millis(100),
            "one sparse/reordered low-flight sample must not lower an established operational RTT"
        );
    }

    #[test]
    fn operational_rtt_evidence_is_exactly_zero_flight_or_armed_probe_rtt() {
        const MSS: u64 = 1200;
        let base = Instant::now();

        let mut initial = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        initial.on_packet_sent(base, MSS as u16, 0, SpaceId::Data);
        initial.on_packet_sent(
            base + Duration::from_millis(1),
            MSS as u16,
            1,
            SpaceId::Data,
        );
        assert!(initial.packets[SpaceId::Data as usize][0].is_operational_rtt_evidence);
        assert!(!initial.packets[SpaceId::Data as usize][1].is_operational_rtt_evidence);

        let mut pre_hold = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        pre_hold.state = BbrState::ProbeRtt;
        pre_hold.delivered = 1;
        pre_hold.delivered_time = Some(base);
        pre_hold.first_send_time = Some(base);
        pre_hold.on_packet_sent(base, MSS as u16, 0, SpaceId::Data);
        assert!(
            !pre_hold.packets[SpaceId::Data as usize][0].is_operational_rtt_evidence,
            "ProbeRTT packets sent before reaching the raw cap must not carry queued evidence"
        );

        let mut armed = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        armed.state = BbrState::ProbeRtt;
        armed.delivered = 1;
        armed.delivered_time = Some(base);
        armed.first_send_time = Some(base);
        armed.probe_rtt_done_stamp = Some(base + Duration::from_millis(200));
        armed.on_packet_sent(base, MSS as u16, 0, SpaceId::Data);
        assert!(armed.packets[SpaceId::Data as usize][0].is_operational_rtt_evidence);
    }

    #[test]
    fn ack_epoch_batching_uses_real_newest_packet_rtt_without_index_serialization() {
        const MSS: u64 = 1200;
        let base = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        let mut rtt = RttEstimator::new(Duration::from_micros(99_500));
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.full_bw_reached = true;
        bbr.max_bw = 1_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_micros(99_500);
        bbr.probe_rtt_min_delay = bbr.min_rtt;
        bbr.probe_rtt_min_stamp = Some(base);
        bbr.delivered = 1;
        bbr.delivered_time = Some(base);
        bbr.first_send_time = Some(base);

        for epoch in 0..2u64 {
            let epoch_start = base + Duration::from_millis(epoch * 102);
            bbr.app_limited = bbr.delivered.saturating_add(1);
            // Only this zero-flight sentinel is eligible. The second packet is
            // newer but ordinary, and shares the same real ACK.
            bbr.on_packet_sent(epoch_start, MSS as u16, epoch * 2, SpaceId::Data);
            bbr.on_packet_sent(
                epoch_start + Duration::from_millis(1),
                MSS as u16,
                epoch * 2 + 1,
                SpaceId::Data,
            );
            let ack_at = epoch_start + Duration::from_millis(101);
            rtt.update(Duration::ZERO, Duration::from_millis(100));
            bbr.on_ack(
                ack_at,
                epoch_start,
                MSS,
                epoch * 2,
                SpaceId::Data,
                false,
                &rtt,
            );
            bbr.on_ack(
                ack_at,
                epoch_start + Duration::from_millis(1),
                MSS,
                epoch * 2 + 1,
                SpaceId::Data,
                false,
                &rtt,
            );
            bbr.on_end_acks(ack_at, 0, true, Some(epoch * 2 + 1), SpaceId::Data);
        }
        assert_eq!(
            bbr.inflight_rtt,
            Duration::from_millis(101),
            "one newest eligible observation per real ACK epoch must survive a newer ineligible packet without synthetic index normalization"
        );
    }

    #[test]
    fn one_ack_with_two_eligible_packets_commits_only_newest_vote() {
        const MSS: u64 = 1200;
        let base = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        let mut rtt = RttEstimator::new(Duration::from_millis(100));
        bbr.state = BbrState::ProbeRtt;
        bbr.full_bw_reached = true;
        bbr.max_bw = 1_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.probe_rtt_min_delay = bbr.min_rtt;
        bbr.probe_rtt_min_stamp = Some(base);
        bbr.delivered = 1;
        bbr.delivered_time = Some(base);
        bbr.first_send_time = Some(base);
        bbr.app_limited = 2;

        // The first packet is the idle zero-flight sentinel. Arm ProbeRTT
        // before the second packet so both callbacks are independently
        // eligible for different reasons, but still belong to one ACK epoch.
        bbr.on_packet_sent(base, MSS as u16, 0, SpaceId::Data);
        bbr.probe_rtt_done_stamp = Some(base + Duration::from_secs(10));
        bbr.on_packet_sent(
            base + Duration::from_millis(1),
            MSS as u16,
            1,
            SpaceId::Data,
        );
        let ack_at = base + Duration::from_millis(101);
        rtt.update(Duration::ZERO, Duration::from_millis(100));
        bbr.on_ack(ack_at, base, MSS, 0, SpaceId::Data, true, &rtt);
        bbr.on_ack(
            ack_at,
            base + Duration::from_millis(1),
            MSS,
            1,
            SpaceId::Data,
            true,
            &rtt,
        );
        bbr.on_end_acks(ack_at, 0, true, Some(1), SpaceId::Data);

        assert_eq!(bbr.inflight_rtt_filter.len(), 1);
        assert_eq!(
            bbr.inflight_rtt_filter.front(),
            Some(&Duration::from_millis(100))
        );
        assert_eq!(bbr.inflight_rtt, Duration::from_secs(u64::MAX));
    }

    #[test]
    fn repeated_long_idle_restarts_refresh_stale_operational_rtt() {
        const MSS: u64 = 1200;
        let base = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        let mut rtt = RttEstimator::new(Duration::from_millis(50));
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.full_bw_reached = true;
        bbr.max_bw = 6_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_millis(50);
        bbr.probe_rtt_min_delay = bbr.min_rtt;
        bbr.probe_rtt_min_stamp = Some(base);
        bbr.round_count = 10;
        bbr.update_inflight_rtt(Duration::from_millis(200));
        bbr.update_inflight_rtt(Duration::from_millis(200));

        for epoch in 1..=2u64 {
            let sent = base + Duration::from_secs(epoch * 6);
            let ack_at = sent + Duration::from_millis(50);
            bbr.app_limited = bbr.delivered.saturating_add(1);
            bbr.on_packet_sent(sent, MSS as u16, epoch, SpaceId::Data);
            rtt.update(Duration::ZERO, Duration::from_millis(50));
            bbr.on_ack(ack_at, sent, MSS, epoch, SpaceId::Data, true, &rtt);
            bbr.on_end_acks(ack_at, 0, true, Some(epoch), SpaceId::Data);
        }

        assert_eq!(
            bbr.inflight_rtt,
            Duration::from_millis(50),
            "independent zero-flight resumes after >ProbeRTTInterval must age stale high operational delay"
        );
    }

    #[test]
    fn every_ordinary_consumer_applies_full_gain_to_operational_bdp() {
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.max_bw = 6_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_micros(12_490);
        bbr.inflight_rtt = Duration::from_millis(100);
        bbr.cwnd = 2_000_000;
        let operational_base = 600_000;

        for state in [
            BbrState::Startup,
            BbrState::Drain,
            BbrState::ProbeBw(ProbeBwSubstate::Cruise),
        ] {
            bbr.state = state;
            bbr.cwnd_gain = 2.0;
            bbr.update_max_inflight();
            assert!(
                bbr.max_inflight >= 2 * operational_base,
                "{state:?} max_inflight did not apply its complete gain to operational BDP"
            );
            assert!(
                bbr.get_inflight(1.0) >= operational_base,
                "{state:?} gain-1 flight used raw propagation delay"
            );
            assert!(
                bbr.target_inflight() >= operational_base,
                "{state:?} target/Reno flight used raw propagation delay"
            );
            for gain in [1.25, 2.0] {
                assert!(
                    bbr.get_inflight(gain) >= (gain * operational_base as f64) as u64,
                    "{state:?} gain-{gain} flight did not preserve the intended full operational gain"
                );
            }
        }
        assert_eq!(
            bbr.bdp,
            (bbr.max_bw * bbr.min_rtt.as_secs_f64()).round() as u64,
            "the cached propagation BDP must remain raw even when ordinary flight is operational"
        );
    }

    #[test]
    fn inflight_rtt_ages_up_only_after_two_low_flight_ack_epochs() {
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.max_bw = 6_000_000.0;
        bbr.min_rtt = Duration::from_millis(100);
        bbr.update_inflight_rtt(Duration::from_millis(100));
        bbr.update_inflight_rtt(Duration::from_millis(100));
        bbr.update_inflight_rtt(Duration::from_millis(200));
        assert_eq!(
            bbr.inflight_rtt,
            Duration::from_millis(100),
            "one higher low-flight ACK epoch must not evict the established majority"
        );
        bbr.update_inflight_rtt(Duration::from_millis(200));
        assert_eq!(bbr.inflight_rtt, Duration::from_millis(200));
    }

    #[test]
    fn inflight_rtt_is_low_jitter_neutral_and_probe_rtt_remains_raw() {
        let mut conventional =
            Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        conventional.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        conventional.max_bw = 6_000_000.0;
        conventional.bw = conventional.max_bw;
        conventional.min_rtt = Duration::from_millis(100);
        conventional.inflight_rtt = Duration::from_secs(u64::MAX);
        conventional.cwnd_gain = conventional.default_cwnd_gain;
        conventional.extra_acked = 12_345;
        let mut equal_delays = conventional.clone();
        equal_delays.inflight_rtt = equal_delays.min_rtt;

        conventional.update_max_inflight();
        equal_delays.update_max_inflight();
        assert_eq!(equal_delays.bdp, conventional.bdp);
        assert_eq!(equal_delays.offload_budget, conventional.offload_budget);
        assert_eq!(equal_delays.max_inflight, conventional.max_inflight);

        // Even with a much larger operational flight estimate, ProbeRTT keeps
        // the draft's raw 0.5*bw*min_rtt cap exactly.
        conventional.state = BbrState::ProbeRtt;
        conventional.cwnd_gain = conventional.probe_rtt_cwnd_gain;
        conventional.min_rtt = Duration::from_micros(12_490);
        conventional.inflight_rtt = Duration::from_secs(u64::MAX);
        equal_delays = conventional.clone();
        equal_delays.inflight_rtt = Duration::from_millis(100);
        conventional.update_max_inflight();
        equal_delays.update_max_inflight();
        assert_eq!(equal_delays.max_inflight, conventional.max_inflight);
        assert_eq!(equal_delays.probe_rtt_cwnd(), conventional.probe_rtt_cwnd());
        assert_eq!(
            equal_delays.probe_rtt_cwnd(),
            Ord::max(
                (equal_delays.bw
                    * equal_delays.min_rtt.as_secs_f64()
                    * equal_delays.probe_rtt_cwnd_gain) as u64,
                equal_delays.min_pipe_cwnd,
            ),
            "ProbeRTT must remain capped by raw propagation delay"
        );
    }

    #[test]
    fn operational_flight_remains_below_existing_loss_caps() {
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        bbr.full_bw_reached = true;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.max_bw = 6_000_000.0;
        bbr.bw = bbr.max_bw;
        bbr.min_rtt = Duration::from_micros(12_490);
        bbr.inflight_rtt = Duration::from_millis(100);
        bbr.inflight_longterm = 300_000;
        bbr.inflight_shortterm = 200_000;
        bbr.cwnd = 2_000_000;
        bbr.rs = None;

        bbr.set_cwnd();
        assert!(bbr.max_inflight > bbr.inflight_shortterm);
        assert_eq!(bbr.cwnd, bbr.inflight_shortterm);
    }

    /// The legacy one-delay model reproduces the no-loss collapse from one
    /// fast-tail RTT sample, while the two-delay model keeps the robust base
    /// flight and preserves max bandwidth. Both arms retain the same raw
    /// `min_rtt`, proving ProbeRTT/propagation semantics were not replaced.
    #[test]
    fn operational_inflight_rtt_prevents_fast_tail_bdp_collapse() {
        let stable = run_scripted_fast_tail(false, false);
        let stable_legacy = run_scripted_fast_tail(false, true);
        let legacy_fast_tail = run_scripted_fast_tail(true, true);
        let protected_fast_tail = run_scripted_fast_tail(true, false);

        assert_eq!(stable.len(), stable_legacy.len());
        for (candidate, legacy) in stable.iter().zip(stable_legacy.iter()) {
            assert_eq!(candidate.at_ns, legacy.at_ns);
            assert_eq!(candidate.delivered, legacy.delivered);
            assert_eq!(candidate.min_rtt, legacy.min_rtt);
            assert_eq!(candidate.max_bw, legacy.max_bw);
            assert_eq!(candidate.pacing_rate, legacy.pacing_rate);
            assert_eq!(candidate.cwnd, legacy.cwnd);
            assert_eq!(candidate.state, legacy.state);
        }

        let stable_pre = trace_max_rate(&stable, 6, 8);
        let fast_pre = trace_max_rate(&legacy_fast_tail, 6, 8);
        let stable_during = trace_min_rate(&stable, 11, 18);
        let legacy_during = trace_min_rate(&legacy_fast_tail, 11, 18);
        let legacy_recovered = trace_max_rate(&legacy_fast_tail, 19, 23);
        let protected_during = trace_min_rate(&protected_fast_tail, 11, 18);
        let stable_min_rtt = stable
            .iter()
            .map(|point| point.min_rtt)
            .min()
            .expect("stable trace");
        let legacy_min_rtt = legacy_fast_tail
            .iter()
            .filter(|point| point.at_ns >= 8_000_000_000)
            .map(|point| point.min_rtt)
            .min()
            .expect("legacy fast-tail trace");
        let protected_min_rtt = protected_fast_tail
            .iter()
            .filter(|point| point.at_ns >= 8_000_000_000)
            .map(|point| point.min_rtt)
            .min()
            .expect("protected fast-tail trace");
        let protected_inflight_rtt = protected_fast_tail
            .iter()
            .filter(|point| point.at_ns >= 8_000_000_000)
            .map(|point| point.inflight_rtt)
            .min()
            .expect("protected inflight-rtt trace");
        const DELIVERY_CHECKPOINT_NS: u64 = 22_750_000_000;
        let legacy_delivered = trace_delivered_at(&legacy_fast_tail, DELIVERY_CHECKPOINT_NS);
        let protected_delivered = trace_delivered_at(&protected_fast_tail, DELIVERY_CHECKPOINT_NS);
        let stable_same_time = trace_delivered_at(&stable, DELIVERY_CHECKPOINT_NS);
        let protected_same_time = protected_delivered;
        let stable_down_ns =
            max_trace_down_residence_ns(&stable.state_transitions, 8_000_000_000, 19_000_000_000);
        let protected_down_ns = max_trace_down_residence_ns(
            &protected_fast_tail.state_transitions,
            8_000_000_000,
            19_000_000_000,
        );

        eprintln!(
            "stable pre={stable_pre:.0} during_min={stable_during:.0} min_rtt={stable_min_rtt:?}; \
             legacy-fast pre={fast_pre:.0} during_min={legacy_during:.0} recovered={legacy_recovered:.0} \
             min_rtt={legacy_min_rtt:?}; protected during_min={protected_during:.0} \
             min_rtt={protected_min_rtt:?} inflight_rtt={protected_inflight_rtt:?}"
        );
        for point in protected_fast_tail
            .iter()
            .filter(|point| point.at_ns % 1_000_000_000 < 250_000_000)
        {
            eprintln!(
                "t={:.3}s delivered={} min_rtt={:?} inflight_rtt={:?} \
                 max_bw={:.0} pace={:.0} cwnd={} state={:?}",
                point.at_ns as f64 / 1e9,
                point.delivered,
                point.min_rtt,
                point.inflight_rtt,
                point.max_bw,
                point.pacing_rate,
                point.cwnd,
                point.state,
            );
        }

        assert!(stable_min_rtt >= Duration::from_millis(95));
        assert!(legacy_min_rtt < Duration::from_millis(20));
        assert_eq!(protected_min_rtt, legacy_min_rtt);
        assert!(protected_inflight_rtt >= Duration::from_millis(95));
        assert!(
            protected_same_time >= stable_same_time,
            "protected same-time delivery regressed at 22.75s: protected {protected_same_time} vs stable {stable_same_time}"
        );
        assert!(
            protected_down_ns
                <= stable_down_ns.saturating_add(2 * protected_inflight_rtt.as_nanos() as u64),
            "protected DOWN residence materially exceeded stable: protected {protected_down_ns}ns vs stable {stable_down_ns}ns"
        );
        assert!(
            protected_delivered > legacy_delivered,
            "operational flight did not improve useful delivery on the same capacity: \
             protected {protected_delivered} vs legacy {legacy_delivered}"
        );
        assert!(stable_pre > 0.0 && fast_pre >= 0.9 * stable_pre);
        assert!(
            stable_during >= 0.75 * stable_pre,
            "stable RTT arm unexpectedly declined: {stable_during} vs {stable_pre}"
        );
        assert!(
            legacy_during <= 0.45 * fast_pre,
            "legacy fast-tail arm did not reproduce a decisive decline: \
             {legacy_during} vs {fast_pre}"
        );
        assert!(
            legacy_recovered >= 0.75 * fast_pre,
            "legacy fast-tail arm did not recover after the 10s min-rtt expiry: \
             {legacy_recovered} vs {fast_pre}"
        );
        assert!(
            protected_during >= stable_during,
            "operational inflight floor did not preserve the stable-link regime: \
             {protected_during} vs stable {stable_during}"
        );
    }

    #[test]
    fn test_probe_rng() {
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let config = Bbr3Config {
            initial_window: None,
            startup_target: None,
            loss_compensation_floor: 0.0,
            loss_journal_max_bytes: Bbr3Config::default().loss_journal_max_bytes,
            probe_rng_seed: Some(seed),
            startup_pacing_gain: None,
            default_pacing_gain: None,
            probe_bw_down_pacing_gain: None,
            probe_bw_up_pacing_gain: None,
            probe_bw_up_cwnd_gain: None,
            probe_rtt_cwnd_gain: None,
            drain_pacing_gain: None,
            pacing_margin_percent: None,
            default_cwnd_gain: None,
        };
        let mut bbr3 = Bbr3::new(Arc::new(config), 2500);
        bbr3.pick_probe_wait();
        assert_eq!(bbr3.rounds_since_bw_probe, 1);
        assert_eq!(bbr3.bw_probe_wait, Duration::from_millis(2652));
        // T_reno_bound is re-drawn on every pick, alongside the wall-clock bound
        assert_eq!(bbr3.reno_rounds_bound, 63);
        bbr3.pick_probe_wait();
        assert_eq!(bbr3.rounds_since_bw_probe, 0);
        assert_eq!(bbr3.bw_probe_wait, Duration::from_millis(2461));
        assert_eq!(bbr3.reno_rounds_bound, 63);
    }

    #[test]
    fn startup_target_changes_geometry_without_seeding_bandwidth_model() {
        let mut config = Bbr3Config::default();
        config.initial_window_and_pacing_rate(315_626, 3_125_001);
        let bbr = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);

        assert_eq!(bbr.initial_cwnd, 315_626);
        assert_eq!(bbr.cwnd, 315_626);
        assert_eq!(bbr.pacing_rate, 3_125_001.0);
        assert_eq!(bbr.bw, 0.0);
        assert_eq!(bbr.max_bw, 0.0);
        assert_eq!(bbr.metrics().bandwidth_estimate, None);
    }

    #[test]
    fn startup_target_window_cannot_shrink_generic_initial_window() {
        let default = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        let mut config = Bbr3Config::default();
        config.initial_window_and_pacing_rate(1, 1);
        let targeted = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);

        assert_eq!(targeted.initial_cwnd, default.initial_cwnd);
        assert_eq!(targeted.cwnd, default.cwnd);
        assert_eq!(targeted.pacing_rate, 1.0);
        assert_eq!(targeted.metrics().bandwidth_estimate, None);
    }

    #[test]
    fn startup_target_first_ack_saturates_window_arithmetic() {
        let now = Instant::now();
        let mut config = Bbr3Config::default();
        config.initial_window_and_pacing_rate(u64::MAX - 600, 1);
        let mut bbr = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: false,
            is_operational_rtt_evidence: false,
            tx_in_flight: bbr.initial_cwnd,
            packet_number: 0,
            space: SpaceId::Data,
            size: BASE_DATAGRAM_SIZE as u16,
            lost: 0,
            acknowledged: true,
            stale: 0,
            retired: false,
            round_count: 0,
        };
        bbr.rs = Some(BbrRateSample {
            delivery_rate: 1.0,
            is_app_limited: false,
            interval: Duration::from_millis(1),
            delivered: BASE_DATAGRAM_SIZE,
            prior_delivered: 0,
            send_elapsed: Duration::from_millis(1),
            ack_elapsed: Duration::from_millis(1),
            rtt: Duration::from_millis(1),
            tx_in_flight: bbr.initial_cwnd,
            newly_acked: BASE_DATAGRAM_SIZE,
            lost: 0,
            last_end_seq: 0,
            last_packet: packet,
        });

        bbr.set_cwnd();

        assert_eq!(bbr.cwnd, u64::MAX);
    }

    fn loss_floor_test_controller() -> Bbr3 {
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.05);
        Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16)
    }

    fn draft_bbr3_config() -> Bbr3Config {
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.0);
        config
    }

    fn mptunnel_loss_profile_config() -> Bbr3Config {
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.10);
        config
    }

    #[test]
    fn full_bandwidth_growth_uses_the_loss_compensated_delivery_model() {
        const MSS: u64 = 1_000;
        const HELD_DELIVERED: u64 = 119;
        const HELD_LOST: u64 = 13;
        const SEED_DELIVERED: u64 = 100;
        let base = Instant::now();
        let at = |millis| base + Duration::from_millis(millis);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = Bbr3::new(Arc::new(mptunnel_loss_profile_config()), MSS as u16);

        // This is a reachable ProbeBW refill snapshot with enough window for the deliberately
        // reordered flight below. The seed ACK enters ProbeUP through the production state path.
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Refill);
        bbr.ack_phase = AckPhase::Refilling;
        bbr.full_bw_reached = true;
        bbr.cwnd = 512 * MSS;

        // Keep one older Handshake-space flight outstanding. A later Handshake ACK will deliver
        // most of it and loss detection will run only after that ACK transaction, exactly as
        // Connection::on_ack_received orders on_end_acks before detect_lost_packets. The separate
        // packet-number space keeps the held flight independent from the Data ACKs used below.
        for packet_number in 0..HELD_LOST + HELD_DELIVERED {
            bbr.on_packet_sent(base, MSS as u16, packet_number, SpaceId::Handshake);
        }
        for packet_number in 0..SEED_DELIVERED {
            bbr.on_packet_sent(base, MSS as u16, packet_number, SpaceId::Data);
        }
        for packet_number in 0..SEED_DELIVERED {
            bbr.on_ack(
                at(100),
                base,
                MSS,
                packet_number,
                SpaceId::Data,
                false,
                &rtt,
            );
        }
        bbr.on_end_acks(
            at(100),
            (HELD_LOST + HELD_DELIVERED) * MSS,
            false,
            Some(SEED_DELIVERED - 1),
            SpaceId::Data,
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert_eq!(bbr.full_bw, 1_000_000.0);

        // Two clean, internally generated 100,000-byte/100ms epochs approach the ordinary
        // three-round plateau boundary. A configured allowance cannot alter either clean epoch.
        for epoch in 1..=2 {
            let first_packet = epoch * SEED_DELIVERED;
            let sent = at(epoch * 100);
            let acked = at((epoch + 1) * 100);
            for packet_number in first_packet..first_packet + SEED_DELIVERED {
                bbr.on_packet_sent(sent, MSS as u16, packet_number, SpaceId::Data);
            }
            for packet_number in first_packet..first_packet + SEED_DELIVERED {
                bbr.on_ack(acked, sent, MSS, packet_number, SpaceId::Data, false, &rtt);
            }
            bbr.on_end_acks(
                acked,
                (HELD_LOST + HELD_DELIVERED) * MSS,
                false,
                Some(first_packet + SEED_DELIVERED - 1),
                SpaceId::Data,
            );
            assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
            assert_eq!(bbr.full_bw_count, epoch);
            assert_eq!(bbr.full_bw, 1_000_000.0);
        }

        // This packet starts the deciding round after the clean plateau epochs, but is retained
        // until the held flight resolves. It therefore snapshots both the current round boundary
        // and the pre-loss cumulative counter.
        let deciding_packet = 3 * SEED_DELIVERED;
        bbr.on_packet_sent(at(300), MSS as u16, deciding_packet, SpaceId::Data);

        // The Handshake ACK first delivers 119,000 bytes. Its old send snapshot cannot start the
        // current packet-timed round. Loss detection then declares 13,000 bytes from the same held
        // flight, leaving a genuine sub-threshold 9.77% aligned erasure observation.
        for packet_number in HELD_LOST..HELD_LOST + HELD_DELIVERED {
            bbr.on_ack(
                at(350),
                base,
                MSS,
                packet_number,
                SpaceId::Handshake,
                false,
                &rtt,
            );
        }
        bbr.on_end_acks(
            at(350),
            (HELD_LOST + 1) * MSS,
            false,
            Some(HELD_LOST + HELD_DELIVERED - 1),
            SpaceId::Handshake,
        );
        assert_eq!(bbr.full_bw_count, MAX_FULL_BW_COUNT - 1);
        for packet_number in 0..HELD_LOST {
            bbr.on_packet_lost(MSS as u16, packet_number, SpaceId::Handshake, at(350));
        }
        bbr.on_congestion_event(
            at(350),
            base,
            false,
            false,
            HELD_LOST * MSS,
            HELD_LOST - 1,
            SpaceId::Handshake,
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));

        // The deciding ACK completes a production-generated 120,000-byte/100ms sample carrying
        // those 13,000 aligned lost bytes. Raw delivery grew only 1.20x, while serviced rate grew
        // 1.33x. Mixing those units would declare a false plateau and leave ProbeUP prematurely.
        bbr.on_ack(
            at(400),
            at(300),
            MSS,
            deciding_packet,
            SpaceId::Data,
            false,
            &rtt,
        );
        bbr.on_end_acks(at(400), 0, false, Some(deciding_packet), SpaceId::Data);

        let deciding_sample = bbr.rs.expect("deciding production sample");
        assert_eq!(deciding_sample.delivered, 120 * MSS);
        assert_eq!(deciding_sample.interval, Duration::from_millis(100));
        assert_eq!(deciding_sample.delivery_rate, 1_200_000.0);
        assert_eq!(bbr.lost, HELD_LOST * MSS);
        assert_eq!(bbr.full_bw_count, 0);
        assert!(!bbr.full_bw_now);
        assert!(bbr.full_bw_reached);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert!((bbr.full_bw - 1_330_000.0).abs() < 1.0);
    }

    fn send_test_flight(bbr: &mut Bbr3, base: Instant, packets: u64) {
        for packet_number in 0..packets {
            bbr.on_packet_sent(
                base + Duration::from_micros(packet_number),
                BASE_DATAGRAM_SIZE as u16,
                packet_number,
                SpaceId::Data,
            );
        }
    }

    fn ack_test_packet(
        bbr: &mut Bbr3,
        rtt: &RttEstimator,
        now: Instant,
        sent: Instant,
        packet_number: u64,
    ) {
        bbr.on_ack(
            now,
            sent,
            BASE_DATAGRAM_SIZE,
            packet_number,
            SpaceId::Data,
            false,
            rtt,
        );
    }

    #[test]
    fn packet_retirement_preserves_same_ack_ecn_and_live_discard_owners() {
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.20);
        let mut bbr = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
        bbr.on_packet_sent(base, BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Initial);
        send_test_flight(&mut bbr, base, 9);
        // Initial P0 remains live independently of Data loss detection; this Data ACK's
        // snapshots surround the missing P3..P5 without exempting an older Data packet.
        for packet in [0, 1, 2, 6, 7, 8] {
            ack_test_packet(
                &mut bbr,
                &rtt,
                ack_at,
                base + Duration::from_micros(packet),
                packet,
            );
        }
        bbr.on_end_acks(
            ack_at,
            4 * BASE_DATAGRAM_SIZE,
            false,
            Some(8),
            SpaceId::Data,
        );
        let mut parked = bbr.clone();
        let parked_delivered = parked.delivered;
        let parked_lost = parked.lost;
        for packet in 3..6 {
            bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, packet, SpaceId::Data, ack_at);
            assert_eq!(bbr.packet_index(SpaceId::Data, packet), None);
            bbr.on_packet_discarded(packet, SpaceId::Data);
            assert_eq!(bbr.packets[SpaceId::Data as usize].len(), 9);
            // Native dispatches storage-only terminals to the parked copy, with no batch end.
            parked.on_packet_discarded(packet, SpaceId::Data);
            assert_eq!(
                parked.packets[SpaceId::Data as usize].len(),
                11 - packet as usize
            );
        }
        assert_eq!(
            (parked.delivered, parked.lost),
            (parked_delivered, parked_lost)
        );
        assert_eq!(parked.packet_retirement_pending, [false; 3]);
        bbr.on_congestion_event(
            ack_at,
            base,
            false,
            false,
            3 * BASE_DATAGRAM_SIZE,
            5,
            SpaceId::Data,
        );
        assert_eq!(bbr.packet_retirement_pending, [false; 3]);
        let retained: Vec<_> = bbr.packets[SpaceId::Data as usize]
            .iter()
            .map(|packet| packet.packet_number)
            .collect();
        assert_eq!(retained, [0, 1, 2, 6, 7, 8]);
        let ecn_index = bbr
            .packet_index(SpaceId::Data, 8)
            .expect("same-ACK ECN snapshot");
        assert_ne!(bbr.packets[SpaceId::Data as usize][ecn_index].stale, 0);
        bbr.on_congestion_event(ack_at, base, false, true, 0, 8, SpaceId::Data);
        assert_eq!(bbr.packet_index(SpaceId::Data, 8), None);
        assert!(bbr.packet_index(SpaceId::Initial, 0).is_some());

        let next_sent = ack_at + Duration::from_millis(1);
        bbr.on_packet_sent(next_sent, BASE_DATAGRAM_SIZE as u16, 9, SpaceId::Data);
        ack_test_packet(
            &mut bbr,
            &rtt,
            next_sent + Duration::from_millis(100),
            next_sent,
            9,
        );
        bbr.on_end_acks(
            next_sent + Duration::from_millis(100),
            BASE_DATAGRAM_SIZE,
            false,
            Some(9),
            SpaceId::Data,
        );
        let retained: Vec<_> = bbr.packets[SpaceId::Data as usize]
            .iter()
            .map(|packet| packet.packet_number)
            .collect();
        assert_eq!(
            retained,
            [9],
            "the next Data ACK retires only the previous ACK's snapshots"
        );
        assert!(bbr.packet_index(SpaceId::Initial, 0).is_some());
    }

    #[test]
    fn packet_retirement_matches_physical_absence_for_intermediate_feedback() {
        let base = Instant::now();
        let at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.20);
        let mut pending = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
        send_test_flight(&mut pending, base, 3);
        pending.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, at);
        assert!(pending.packets[SpaceId::Data as usize][1].retired);
        let mut absent = pending.clone();
        // Oracle: the old representation physically removed this exact terminal snapshot.
        absent.packets[SpaceId::Data as usize].remove(1);
        absent.packet_retirement_pending[SpaceId::Data as usize] = false;
        for feedback in 0..4 {
            let mut actual = pending.clone();
            let mut expected = absent.clone();
            for controller in [&mut actual, &mut expected] {
                match feedback {
                    0 => ack_test_packet(controller, &rtt, at, base + Duration::from_micros(1), 1),
                    1 => {
                        controller.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, at);
                    }
                    2 => controller.on_congestion_event(at, base, false, true, 0, 1, SpaceId::Data),
                    _ => controller.on_packet_discarded(1, SpaceId::Data),
                }
                controller.on_congestion_event(
                    at,
                    base,
                    false,
                    false,
                    BASE_DATAGRAM_SIZE,
                    1,
                    SpaceId::Data,
                );
            }
            // Entire controller state, including rate/RTT evidence, counters, journals and
            // recovery identity, must match once the representations reach the same boundary.
            assert_eq!(
                format!("{actual:?}"),
                format!("{expected:?}"),
                "feedback {feedback}"
            );
        }
    }

    #[test]
    fn packet_retirement_covers_loss_exits_and_independent_spaces() {
        let base = Instant::now();
        let at = base + Duration::from_millis(100);
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.20);
        let mut bbr = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
        for space in [SpaceId::Initial, SpaceId::Handshake, SpaceId::Data] {
            for packet in 0..3 {
                bbr.on_packet_sent(base, BASE_DATAGRAM_SIZE as u16, packet, space);
            }
        }
        for (branch, space) in [SpaceId::Initial, SpaceId::Handshake, SpaceId::Data]
            .into_iter()
            .enumerate()
        {
            // Select the three pre-existing policy exits; generated packet snapshots and all
            // terminal processing still use callbacks. This is branch coverage, not path growth.
            bbr.bw_probe_samples = branch != 0;
            bbr.loss_budget_batch_raw_action_taken = branch == 2;
            bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, space, at);
            bbr.on_packet_discarded(1, space);
            assert_eq!(bbr.packet_index(space, 1), None);
            assert_eq!(bbr.packets[space as usize].len(), 3);
            bbr.on_congestion_event(at, base, false, false, BASE_DATAGRAM_SIZE, 1, space);
            let retained: Vec<_> = bbr.packets[space as usize]
                .iter()
                .map(|packet| packet.packet_number)
                .collect();
            assert_eq!(retained, [0, 2]);
            assert_eq!(bbr.packet_retirement_pending, [false; 3]);
        }
    }

    #[test]
    fn loss_floor_round_uses_all_paired_evidence_before_clean_boundary_ack() {
        const PACKETS: u64 = 40;
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = loss_floor_test_controller();
        send_test_flight(&mut bbr, base, PACKETS);

        // Quinn completes the ACK batch before detecting the two losses from the same flight.
        for packet_number in 0..PACKETS {
            if packet_number != 0 && packet_number != 20 {
                ack_test_packet(
                    &mut bbr,
                    &rtt,
                    ack_at,
                    base + Duration::from_micros(packet_number),
                    packet_number,
                );
            }
        }
        bbr.on_end_acks(
            ack_at,
            2 * BASE_DATAGRAM_SIZE,
            false,
            Some(PACKETS - 1),
            SpaceId::Data,
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.bw_probe_samples = false;
        bbr.bw_shortterm = f64::INFINITY;
        bbr.inflight_shortterm = u64::MAX;

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 20, SpaceId::Data, ack_at);
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Data, ack_at);
        bbr.on_congestion_event(
            ack_at,
            base,
            false,
            false,
            2 * BASE_DATAGRAM_SIZE,
            20,
            SpaceId::Data,
        );

        let evidence = bbr
            .loss_round_evidence_anchor
            .expect("paired loss-round evidence");
        assert_eq!(evidence.send_time, base);
        assert_eq!((evidence.delivered, evidence.lost), (0, 0));
        assert!(!bbr.loss_round_evidence_unknown);

        // This packet is sent after both losses, so its clean RS cannot describe the preceding
        // loss round. The paired interval includes all 38 earlier deliveries, both losses, and this
        // boundary delivery, keeping the aggregate below the composed 6.9% objective.
        let boundary_packet = PACKETS;
        let boundary_sent = ack_at + Duration::from_millis(1);
        bbr.on_packet_sent(
            boundary_sent,
            BASE_DATAGRAM_SIZE as u16,
            boundary_packet,
            SpaceId::Data,
        );
        ack_test_packet(
            &mut bbr,
            &rtt,
            boundary_sent + Duration::from_millis(100),
            boundary_sent,
            boundary_packet,
        );
        bbr.on_end_acks(
            boundary_sent + Duration::from_millis(100),
            0,
            false,
            Some(boundary_packet),
            SpaceId::Data,
        );

        assert_eq!(bbr.rs.expect("boundary rate sample").lost, 0);
        assert_eq!(bbr.bw_shortterm, f64::INFINITY);
        assert_eq!(bbr.loss_budget_exhaustions, 0);
        assert_eq!(bbr.loss_budget_delivered, bbr.delivered);
        assert_eq!(bbr.loss_budget_lost, bbr.lost);
        assert!(!bbr.loss_in_round);
        assert_eq!(bbr.loss_round_evidence_anchor, None);
        assert!(!bbr.loss_round_evidence_unknown);
    }

    #[test]
    fn loss_floor_anchor_uses_earliest_send_across_packet_number_spaces() {
        let base = Instant::now();
        let later = base + Duration::from_millis(1);
        let mut bbr = loss_floor_test_controller();
        bbr.on_packet_sent(base, BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Initial);
        bbr.on_packet_sent(later, BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Handshake);

        // Packet numbers are scoped to their spaces. Quinn may report the later-sent loss first,
        // so the aggregate anchor must be ordered by send time rather than callback order or PN.
        bbr.on_packet_lost(
            BASE_DATAGRAM_SIZE as u16,
            0,
            SpaceId::Handshake,
            later + Duration::from_millis(100),
        );
        assert_eq!(
            bbr.loss_round_evidence_anchor
                .expect("later loss evidence")
                .send_time,
            later
        );
        bbr.on_packet_lost(
            BASE_DATAGRAM_SIZE as u16,
            0,
            SpaceId::Initial,
            later + Duration::from_millis(100),
        );
        assert_eq!(
            bbr.loss_round_evidence_anchor
                .expect("cross-space loss evidence")
                .send_time,
            base
        );
        assert!(!bbr.loss_round_evidence_unknown);
    }

    #[test]
    fn loss_floor_probe_up_ignores_local_spike_below_aligned_round_threshold() {
        const PACKETS: u64 = 40;
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = loss_floor_test_controller();
        send_test_flight(&mut bbr, base, PACKETS);

        for packet_number in 1..PACKETS {
            ack_test_packet(
                &mut bbr,
                &rtt,
                ack_at,
                base + Duration::from_micros(packet_number),
                packet_number,
            );
        }
        bbr.on_end_acks(
            ack_at,
            BASE_DATAGRAM_SIZE,
            false,
            Some(PACKETS - 1),
            SpaceId::Data,
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.inflight_longterm = u64::MAX;

        // P0's local RS sees one lost packet over one packet of tx_in_flight, but its paired
        // loss-round interval contains the 39 delivered packets too: 1/40 is below p_eff=6.9%.
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Data, ack_at);
        assert!(
            bbr.is_inflight_too_high(),
            "the local RS spike must be present"
        );
        assert!(!bbr.loss_round_requires_congestion_response());
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert_eq!(bbr.inflight_longterm, u64::MAX);
        assert!(!bbr.prev_probe_too_high);

        bbr.on_congestion_event(
            ack_at,
            base,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            0,
            SpaceId::Data,
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
    }

    #[test]
    fn loss_floor_probe_up_responds_only_after_completed_budget_exhaustion() {
        const PACKETS: u64 = 20;
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = loss_floor_test_controller();
        send_test_flight(&mut bbr, base, PACKETS);

        for packet_number in 2..PACKETS {
            ack_test_packet(
                &mut bbr,
                &rtt,
                ack_at,
                base + Duration::from_micros(packet_number),
                packet_number,
            );
        }
        bbr.on_end_acks(
            ack_at,
            2 * BASE_DATAGRAM_SIZE,
            false,
            Some(PACKETS - 1),
            SpaceId::Data,
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.inflight_longterm = u64::MAX;
        assert!(bbr.loss_budget_capacity > 0.0);
        bbr.loss_budget_balance = 0.0;

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Data, ack_at);
        assert!(!bbr.loss_round_requires_congestion_response());
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));

        // Even though the second loss makes the open interval 2/20=10%, above p_eff=6.9%, the
        // callback must not act on an open-round point estimate. Classification and the
        // deterministic beta response belong to the completed non-overlapping budget round.
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, ack_at);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));

        bbr.on_congestion_event(
            ack_at,
            base,
            false,
            false,
            2 * BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );

        let boundary_packet = PACKETS;
        let boundary_sent = ack_at + Duration::from_millis(1);
        bbr.on_packet_sent(
            boundary_sent,
            BASE_DATAGRAM_SIZE as u16,
            boundary_packet,
            SpaceId::Data,
        );
        ack_test_packet(
            &mut bbr,
            &rtt,
            boundary_sent + Duration::from_millis(100),
            boundary_sent,
            boundary_packet,
        );
        bbr.on_end_acks(
            boundary_sent + Duration::from_millis(100),
            0,
            false,
            Some(boundary_packet),
            SpaceId::Data,
        );

        assert_eq!(bbr.loss_budget_exhaustions, 1);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert!(bbr.inflight_longterm < u64::MAX);
        assert!(bbr.prev_probe_too_high);
    }

    #[test]
    fn loss_floor_persistent_callback_marks_existing_round_undiscounted() {
        const PACKETS: u64 = 20;
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = loss_floor_test_controller();
        send_test_flight(&mut bbr, base, PACKETS);

        for packet_number in 1..PACKETS {
            ack_test_packet(
                &mut bbr,
                &rtt,
                ack_at,
                base + Duration::from_micros(packet_number),
                packet_number,
            );
        }
        bbr.on_end_acks(
            ack_at,
            BASE_DATAGRAM_SIZE,
            false,
            Some(PACKETS - 1),
            SpaceId::Data,
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.bw_probe_samples = false;
        bbr.bw_shortterm = f64::INFINITY;
        bbr.inflight_shortterm = u64::MAX;

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 0, SpaceId::Data, ack_at);
        bbr.on_congestion_event(
            ack_at,
            base,
            true,
            false,
            BASE_DATAGRAM_SIZE,
            0,
            SpaceId::Data,
        );
        assert!(bbr.loss_in_round);
        assert!(bbr.explicit_congestion_in_round);

        let boundary_packet = PACKETS;
        let boundary_sent = ack_at + Duration::from_millis(1);
        bbr.on_packet_sent(
            boundary_sent,
            BASE_DATAGRAM_SIZE as u16,
            boundary_packet,
            SpaceId::Data,
        );
        ack_test_packet(
            &mut bbr,
            &rtt,
            boundary_sent + Duration::from_millis(100),
            boundary_sent,
            boundary_packet,
        );
        bbr.on_end_acks(
            boundary_sent + Duration::from_millis(100),
            0,
            false,
            Some(boundary_packet),
            SpaceId::Data,
        );
        assert!(bbr.bw_shortterm.is_finite());
        assert!(!bbr.loss_in_round);
        assert!(!bbr.explicit_congestion_in_round);
        assert_eq!(bbr.loss_round_evidence_anchor, None);
    }

    #[test]
    fn loss_floor_persistent_callback_terminates_probe_without_resurrecting_round() {
        const PACKETS: u64 = 20;
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = loss_floor_test_controller();
        send_test_flight(&mut bbr, base, PACKETS);

        for packet_number in 0..PACKETS - 1 {
            ack_test_packet(
                &mut bbr,
                &rtt,
                ack_at,
                base + Duration::from_micros(packet_number),
                packet_number,
            );
        }
        bbr.on_end_acks(
            ack_at,
            BASE_DATAGRAM_SIZE,
            false,
            Some(PACKETS - 2),
            SpaceId::Data,
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.bw_shortterm = f64::INFINITY;
        bbr.inflight_shortterm = u64::MAX;

        bbr.on_packet_lost(
            BASE_DATAGRAM_SIZE as u16,
            PACKETS - 1,
            SpaceId::Data,
            ack_at,
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert!(bbr.loss_in_round);
        assert!(!bbr.loss_round_requires_congestion_response());
        let persistent_target = (bbr.target_inflight() as f64 * BETA) as u64;

        // Quinn supplies persistence only after the per-packet callbacks and batch response.
        bbr.on_congestion_event(
            ack_at,
            base + Duration::from_micros(PACKETS - 1),
            true,
            false,
            BASE_DATAGRAM_SIZE,
            PACKETS - 1,
            SpaceId::Data,
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        assert_eq!(bbr.cwnd, bbr.min_pipe_cwnd);
        assert_eq!(bbr.inflight_longterm, persistent_target);
        assert!(!bbr.explicit_congestion_in_round);
        assert!(!bbr.loss_in_round);
        assert!(!bbr.loss_round_evidence_unknown);

        let boundary_packet = PACKETS;
        let boundary_sent = ack_at + Duration::from_millis(1);
        bbr.on_packet_sent(
            boundary_sent,
            BASE_DATAGRAM_SIZE as u16,
            boundary_packet,
            SpaceId::Data,
        );
        ack_test_packet(
            &mut bbr,
            &rtt,
            boundary_sent + Duration::from_millis(100),
            boundary_sent,
            boundary_packet,
        );
        bbr.on_end_acks(
            boundary_sent + Duration::from_millis(100),
            0,
            false,
            Some(boundary_packet),
            SpaceId::Data,
        );
        assert_eq!(
            bbr.bw_shortterm,
            f64::INFINITY,
            "the consumed ProbeUP loss round must not receive a second short-term response"
        );
        assert!(!bbr.explicit_congestion_in_round);
        assert!(!bbr.loss_in_round);
        assert_eq!(bbr.loss_round_evidence_anchor, None);
        assert!(!bbr.loss_round_evidence_unknown);
    }

    #[test]
    fn loss_floor_persistent_probe_up_is_not_diluted_by_last_sample() {
        const PACKETS: u64 = 100;
        let base = Instant::now();
        let ack_at = base + Duration::from_millis(100);
        let rtt = RttEstimator::new(Duration::from_millis(100));
        let mut bbr = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );
        send_test_flight(&mut bbr, base, PACKETS);

        // Retain packet 9 and packet 99 for one loss callback. Their send snapshots make the
        // first loss a 1/10 raw-threshold crossing and the final loss only 2/100, exactly at the
        // strict raw threshold. Both remain below the composed 11.8% ordinary-loss objective.
        for packet_number in 0..PACKETS - 1 {
            if packet_number != 9 {
                ack_test_packet(
                    &mut bbr,
                    &rtt,
                    ack_at,
                    base + Duration::from_micros(packet_number),
                    packet_number,
                );
            }
        }
        bbr.on_end_acks(
            ack_at,
            2 * BASE_DATAGRAM_SIZE,
            false,
            Some(PACKETS - 2),
            SpaceId::Data,
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 9, SpaceId::Data, ack_at);
        let first_sample = bbr.rs.expect("first retained loss sample");
        assert!(
            first_sample.lost as f64 > first_sample.tx_in_flight as f64 * LOSS_THRESH,
            "the first loss must cross the raw ProbeUP threshold"
        );
        assert!(
            !bbr.is_inflight_too_high(),
            "ordinary loss must remain below the composed objective"
        );

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 99, SpaceId::Data, ack_at);
        let final_sample = bbr.rs.expect("diluted final loss sample");
        assert!(
            final_sample.lost as f64 <= final_sample.tx_in_flight as f64 * LOSS_THRESH,
            "the final sample must not independently cross the raw threshold"
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Up));

        bbr.on_congestion_event(
            ack_at,
            base + Duration::from_micros(PACKETS - 1),
            true,
            false,
            2 * BASE_DATAGRAM_SIZE,
            PACKETS - 1,
            SpaceId::Data,
        );

        assert_eq!(
            bbr.state,
            BbrState::ProbeBw(ProbeBwSubstate::Down),
            "persistent authority must terminate ProbeUP for the batch even when its final sample is diluted"
        );
        assert!(bbr.prev_probe_too_high);
        assert!(!bbr.bw_probe_samples);
    }

    #[test]
    fn loss_floor_explicit_control_stays_raw_while_delivery_model_stays_corrected() {
        let now = Instant::now();
        let mut model = loss_floor_test_controller();
        let mut sample = max_bw_epoch_sample(now, false);
        sample.delivered = 95 * BASE_DATAGRAM_SIZE;
        sample.lost = 5 * BASE_DATAGRAM_SIZE;
        model.explicit_congestion_in_round = true;
        model.rs = Some(sample);

        assert_eq!(model.effective_probe_loss_thresh(), LOSS_THRESH);
        assert!((model.sample_explained_loss(sample) - 0.05).abs() < f64::EPSILON);
        assert!(model.model_delivery_rate(sample) > sample.delivery_rate);
        model.update_latest_delivery_signals();
        assert_eq!(model.inflight_latest, 100 * BASE_DATAGRAM_SIZE);
        assert!(model.bw_latest > sample.delivery_rate);
        model.delivered = sample.delivered;
        model.lost = sample.lost;
        assert_eq!(model.advance_compensated_loss_budget(false), Some(false));
        let composed_boundary = model.compensated_loss_boundary();
        let expected_capacity = (1.0 - composed_boundary)
            * COMPENSATED_LOSS_BURST_ROUNDS
            * model.loss_compensation_floor
            * (sample.delivered + sample.lost) as f64;
        assert!((model.loss_budget_capacity - expected_capacity).abs() < f64::EPSILON);

        // Quinn reports an attributable ECN event with zero lost bytes. Loss compensation must not
        // manufacture a packet loss or retain an exemption across that native callback. The
        // controller's existing ECN response is deliberately unchanged by this extension.
        let mut compensated = loss_floor_test_controller();
        let mut draft = Bbr3::new(Arc::new(draft_bbr3_config()), BASE_DATAGRAM_SIZE as u16);
        for controller in [&mut compensated, &mut draft] {
            controller.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
            controller.bw_probe_samples = true;
            controller.on_congestion_event(now, now, false, true, 0, 0, SpaceId::Data);
            controller.on_validated_ecn_congestion_event();
        }
        assert_eq!(compensated.state, draft.state);
        assert_eq!(compensated.lost, draft.lost);
        assert_eq!(compensated.loss_in_round, draft.loss_in_round);
        assert!(!compensated.explicit_congestion_in_round);
    }

    #[test]
    fn loss_floor_missing_snapshot_is_conservative_without_changing_zero_default() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();
        bbr.delivered = 100 * BASE_DATAGRAM_SIZE;
        bbr.max_bw = 1_000_000.0;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 999, SpaceId::Data, now);
        assert!(bbr.loss_in_round);
        assert!(bbr.loss_round_evidence_unknown);
        assert_eq!(bbr.loss_round_evidence_anchor, None);
        assert!(bbr.loss_round_requires_congestion_response());
        assert_eq!(bbr.effective_probe_loss_thresh(), LOSS_THRESH);

        bbr.loss_round_start = true;
        bbr.update_congestion_signals(max_bw_epoch_sample(now, false).last_packet, now);
        assert!(bbr.bw_shortterm.is_finite());
        assert!(!bbr.loss_in_round);
        assert!(!bbr.loss_round_evidence_unknown);

        let mut unaligned_ecn = loss_floor_test_controller();
        unaligned_ecn.on_congestion_event(now, now, false, true, 0, 999, SpaceId::Data);
        assert!(!unaligned_ecn.loss_in_round);
        assert!(!unaligned_ecn.explicit_congestion_in_round);
        assert!(!unaligned_ecn.ecn_congestion_in_round);

        let mut zero = Bbr3::new(Arc::new(draft_bbr3_config()), BASE_DATAGRAM_SIZE as u16);
        zero.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 999, SpaceId::Data, now);
        assert!(!zero.loss_in_round);
        assert!(!zero.loss_round_evidence_unknown);
        assert_eq!(zero.loss_round_evidence_anchor, None);
    }

    #[test]
    fn raw_startup_loss_ranges_are_independent_across_packet_number_spaces() {
        let base = Instant::now();
        let now = base + Duration::from_millis(100);
        let mut bbr = loss_floor_test_controller();

        bbr.on_packet_sent(base, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        bbr.on_packet_sent(
            base + Duration::from_micros(1),
            BASE_DATAGRAM_SIZE as u16,
            1,
            SpaceId::Handshake,
        );
        bbr.on_packet_sent(
            base + Duration::from_micros(2),
            BASE_DATAGRAM_SIZE as u16,
            2,
            SpaceId::Data,
        );

        // Quinn orders declarations within each packet-number space, not across spaces. These
        // callbacks describe exactly two ranges: Data 1..=2 and Handshake 1.
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now);
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Handshake, now);
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data, now);

        bbr.explicit_congestion_in_round = true;
        bbr.loss_round_start = true;
        let mut sample = max_bw_epoch_sample(now, false);
        sample.lost = 3 * BASE_DATAGRAM_SIZE;
        sample.tx_in_flight = 3 * BASE_DATAGRAM_SIZE;
        bbr.rs = Some(sample);
        bbr.update_congestion_signals(sample.last_packet, now);

        assert_eq!(
            bbr.completed_loss_decision_events, 2,
            "raw Startup classification must count ranges per packet-number space, not callback interleaving"
        );
    }

    #[test]
    fn probe_up_missing_and_retained_same_batch_is_order_invariant() {
        fn run_batch(missing_first: bool) -> Bbr3 {
            let now = Instant::now();
            let mut bbr = loss_floor_test_controller();
            bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
            bbr.bw_probe_samples = true;

            let retained_packet = if missing_first { 2 } else { 1 };
            bbr.on_packet_sent(
                now - Duration::from_millis(1),
                BASE_DATAGRAM_SIZE as u16,
                retained_packet,
                SpaceId::Data,
            );
            for packet_number in 1..=2 {
                bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, packet_number, SpaceId::Data, now);
            }
            bbr.on_congestion_event(
                now,
                now - Duration::from_millis(1),
                false,
                false,
                2 * BASE_DATAGRAM_SIZE,
                2,
                SpaceId::Data,
            );
            bbr
        }

        let missing_then_retained = run_batch(true);
        let retained_then_missing = run_batch(false);
        for bbr in [&missing_then_retained, &retained_then_missing] {
            assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
            assert_eq!(bbr.loss_budget_records.len(), 2);
            assert!(bbr.loss_budget_records.iter().all(|record| record.exempt));
            assert!(bbr
                .loss_budget_records
                .iter()
                .all(|record| !record.loss_round_open));
            assert!(!bbr.loss_in_round);
            assert_eq!(bbr.loss_budget_exempt_lost, 2 * BASE_DATAGRAM_SIZE);
        }
    }

    #[test]
    fn loss_floor_missing_persistent_batch_exempts_each_byte_once() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 999, SpaceId::Data, now);
        assert_eq!(bbr.loss_budget_exempt_lost, BASE_DATAGRAM_SIZE);
        assert_eq!(bbr.loss_budget_current_batch.len(), 1);
        assert!(bbr
            .loss_budget_records
            .front()
            .is_some_and(|record| record.exempt));

        bbr.on_congestion_event(
            now,
            now,
            true,
            false,
            BASE_DATAGRAM_SIZE,
            999,
            SpaceId::Data,
        );
        assert_eq!(bbr.loss_budget_exempt_lost, BASE_DATAGRAM_SIZE);
        assert!(bbr.loss_budget_current_batch.is_empty());
    }

    #[test]
    fn loss_floor_spurious_persistent_transaction_is_not_exempted_twice() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();
        bbr.on_packet_sent(
            now - Duration::from_millis(1),
            BASE_DATAGRAM_SIZE as u16,
            1,
            SpaceId::Data,
        );
        let transaction = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("loss transaction");
        bbr.on_congestion_event(
            now,
            now - Duration::from_millis(1),
            true,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );
        assert_eq!(bbr.loss_budget_exempt_lost, BASE_DATAGRAM_SIZE);
        assert!(bbr
            .loss_budget_records
            .front()
            .is_some_and(|record| record.exempt));

        // The packet bytes are reclassified exactly once, but genuine persistent authority is
        // newer than the recovery snapshot and must not be rolled back with the late loss proof.
        assert!(!bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.loss_budget_exempt_lost, BASE_DATAGRAM_SIZE);
    }

    #[test]
    fn zero_loss_floor_retains_draft_threshold_rate_and_shortterm_response() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(Arc::new(draft_bbr3_config()), BASE_DATAGRAM_SIZE as u16);
        let mut sample = max_bw_epoch_sample(now, false);
        sample.delivered = 95 * BASE_DATAGRAM_SIZE;
        sample.lost = 5 * BASE_DATAGRAM_SIZE;
        sample.tx_in_flight = 100 * BASE_DATAGRAM_SIZE;
        bbr.rs = Some(sample);
        bbr.loss_in_round = true;

        assert_eq!(bbr.effective_probe_loss_thresh(), LOSS_THRESH);
        assert_eq!(bbr.model_delivery_rate(sample), sample.delivery_rate);
        assert!(bbr.loss_round_requires_congestion_response());
        assert_eq!(bbr.advance_compensated_loss_budget(false), None);
        assert_eq!(bbr.loss_budget_balance, 0.0);
        assert_eq!(bbr.loss_budget_capacity, 0.0);
        assert_eq!(bbr.loss_budget_delivered, 0);
        assert_eq!(bbr.loss_budget_lost, 0);
        assert_eq!(bbr.loss_budget_exempt_lost, 0);
        assert!(bbr.loss_budget_records.is_empty());
        assert!(bbr.loss_budget_checkpoint.is_none());

        // The extension's delayed explicit-congestion latch is unnecessary when the floor is
        // disabled. Preserve the draft reset transition even if QUIC reports persistence after
        // the packet-loss callbacks.
        bbr.on_congestion_event(now, now, true, false, 0, 0, SpaceId::Data);
        assert!(!bbr.explicit_congestion_in_round);
        bbr.reset_congestion_signals();
        assert!(!bbr.loss_in_round);
    }

    #[test]
    fn generic_bbr3_default_retains_draft_zero_loss_compensation() {
        let bbr = Bbr3::new(Arc::new(Bbr3Config::default()), BASE_DATAGRAM_SIZE as u16);
        assert_eq!(bbr.loss_compensation_floor, 0.0);
        assert_eq!(bbr.effective_probe_loss_thresh(), LOSS_THRESH);
    }

    #[test]
    fn mptunnel_loss_compensation_is_ten_percent_with_draft_residual_objective() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );
        let mut sample = max_bw_epoch_sample(now, false);
        sample.delivered = 90 * BASE_DATAGRAM_SIZE;
        sample.lost = 10 * BASE_DATAGRAM_SIZE;
        sample.tx_in_flight = 100 * BASE_DATAGRAM_SIZE;
        bbr.rs = Some(sample);
        bbr.delivered = sample.delivered;
        bbr.lost = sample.lost;
        bbr.loss_in_round = true;
        bbr.loss_round_evidence_anchor = Some(LossRoundEvidenceAnchor {
            send_time: now,
            delivered: 0,
            lost: 0,
        });

        assert!((bbr.loss_compensation_floor - 0.10).abs() < f64::EPSILON);
        assert!((bbr.effective_probe_loss_thresh() - 0.118).abs() < f64::EPSILON);
        assert!((bbr.sample_explained_loss(sample) - 0.10).abs() < f64::EPSILON);
        assert_eq!(bbr.model_delivered(sample), 100 * BASE_DATAGRAM_SIZE);
        assert_eq!(bbr.advance_compensated_loss_budget(false), Some(false));
        assert!(!bbr.loss_round_requires_congestion_response());

        // Prime a stable 100-packet operating round and fill its explicit three-round burst
        // envelope. This capacity is carry-over credit, not a raised loss boundary.
        let mut above = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );
        for _ in 0..3 {
            above.delivered += 100 * BASE_DATAGRAM_SIZE;
            assert_eq!(above.advance_compensated_loss_budget(false), Some(false));
        }
        assert_eq!(above.loss_budget_balance, above.loss_budget_capacity);

        // Fourteen percent is above the 11.8% default boundary but below the 16.7% boundary a
        // disguised 15% policy lift would create. Sustained evidence must therefore exhaust the
        // finite envelope and retain the real congestion response.
        let boundary = above.compensated_loss_boundary();
        let round_deficit = (1.0 - boundary) * (14 * BASE_DATAGRAM_SIZE) as f64
            - boundary * (86 * BASE_DATAGRAM_SIZE) as f64;
        let expected_response_round =
            (above.loss_budget_balance / round_deficit).floor() as u64 + 1;
        let mut response_round = None;
        for round in 1..=expected_response_round {
            above.delivered += 86 * BASE_DATAGRAM_SIZE;
            above.lost += 14 * BASE_DATAGRAM_SIZE;
            if above.advance_compensated_loss_budget(false) == Some(true) {
                response_round = Some(round);
                break;
            }
        }
        assert_eq!(
            response_round,
            Some(expected_response_round),
            "14% sustained loss must exhaust at the exact credit-derived round"
        );
        assert_eq!(above.loss_budget_exhaustions, 1);
    }

    #[test]
    fn spurious_loss_refunds_only_its_transaction_bytes() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );

        bbr.delivered = 100 * BASE_DATAGRAM_SIZE;
        assert_eq!(bbr.advance_compensated_loss_budget(false), Some(false));
        bbr.loss_budget_balance = bbr.loss_budget_capacity / 2.0;
        let balance_before_loss = bbr.loss_budget_balance;

        bbr.on_packet_sent(
            now - Duration::from_millis(1),
            BASE_DATAGRAM_SIZE as u16,
            1,
            SpaceId::Data,
        );
        let transaction = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("loss transaction");
        assert!(bbr.loss_budget_records.iter().any(|record| {
            record.transaction == Some(transaction) && record.bytes == BASE_DATAGRAM_SIZE
        }));

        // Consume the declaration before its late-ACK proof arrives. App-limited here freezes the
        // reference volume so the assertion isolates balance accounting from capacity rebasing.
        assert_eq!(bbr.advance_compensated_loss_budget(true), Some(false));
        let boundary = bbr.compensated_loss_boundary();
        let charged_balance = balance_before_loss - (1.0 - boundary) * BASE_DATAGRAM_SIZE as f64;
        assert!((bbr.loss_budget_balance - charged_balance).abs() < f64::EPSILON);

        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.loss_budget_exempt_lost, BASE_DATAGRAM_SIZE);
        assert_eq!(bbr.advance_compensated_loss_budget(true), Some(false));
        assert!((bbr.loss_budget_balance - balance_before_loss).abs() < f64::EPSILON);

        // A later authorized round remains ordinary evidence; undo refunded no unrelated epoch.
        bbr.delivered += 90 * BASE_DATAGRAM_SIZE;
        bbr.lost += 10 * BASE_DATAGRAM_SIZE;
        assert_eq!(bbr.advance_compensated_loss_budget(false), Some(false));
        assert!(bbr.loss_budget_balance > balance_before_loss);
        assert_eq!(bbr.loss_budget_exhaustions, 0);
    }

    #[test]
    fn overlapping_spurious_transactions_replay_without_clamp_overcredit() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );
        bbr.delivered = 100 * BASE_DATAGRAM_SIZE;
        assert_eq!(bbr.advance_compensated_loss_budget(false), Some(false));
        let debit = (1.0 - bbr.compensated_loss_boundary()) * BASE_DATAGRAM_SIZE as f64;
        let original_balance = 1.5 * debit;
        bbr.loss_budget_balance = original_balance;

        let first_sent = now - Duration::from_millis(1);
        bbr.on_packet_sent(first_sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let first = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("first retained transaction");
        bbr.on_congestion_event(
            now,
            first_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );
        assert_eq!(bbr.advance_compensated_loss_budget(true), Some(false));
        assert!((bbr.loss_budget_balance - 0.5 * debit).abs() < f64::EPSILON);

        let second_sent = now + Duration::from_millis(1);
        bbr.check_recovery_done(second_sent);
        bbr.on_packet_sent(second_sent, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        let second = bbr
            .on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                2,
                SpaceId::Data,
                now + Duration::from_millis(2),
            )
            .expect("second retained transaction");
        bbr.on_congestion_event(
            now + Duration::from_millis(2),
            second_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            2,
            SpaceId::Data,
        );
        assert_ne!(first, second);
        assert_eq!(bbr.advance_compensated_loss_budget(true), Some(true));
        assert_eq!(bbr.loss_budget_balance, 0.0);

        // The older proof cannot roll back the newer native BBR snapshot, but replay removes its
        // exact loss from both epochs and leaves the newer transaction's single debit.
        assert!(!bbr.on_spurious_congestion_event(first));
        assert!((bbr.loss_budget_balance - 0.5 * debit).abs() < f64::EPSILON);

        // Removing the second transaction composes with the first removal. Native rollback stays
        // conservative because T1 was still an open predecessor at T2's snapshot, while the
        // independent bucket journal still returns the exact pre-loss state after the clamp.
        assert!(!bbr.on_spurious_congestion_event(second));
        assert!((bbr.loss_budget_balance - original_balance).abs() < f64::EPSILON);
        assert!(bbr.loss_budget_checkpoint.is_none());
    }

    #[test]
    fn spurious_cold_anchor_replays_from_next_real_loss() {
        let now = Instant::now();
        let mut bbr = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );

        // The earliest declaration carries a much larger transmit flight than the later real loss
        // and therefore owns the cold envelope only while its evidence remains valid.
        bbr.inflight = 100 * BASE_DATAGRAM_SIZE;
        let first_sent = now;
        bbr.on_packet_sent(first_sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let first = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("high-flight cold transaction");
        bbr.on_congestion_event(
            now,
            first_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );

        let second_sent = now + Duration::from_millis(1);
        bbr.check_recovery_done(second_sent);
        bbr.inflight = 0;
        bbr.on_packet_sent(second_sent, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        let second = bbr
            .on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                2,
                SpaceId::Data,
                now + Duration::from_millis(2),
            )
            .expect("ordinary cold transaction");
        bbr.on_congestion_event(
            now + Duration::from_millis(2),
            second_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            2,
            SpaceId::Data,
        );
        assert_ne!(first, second);
        assert_eq!(bbr.advance_compensated_loss_budget(true), Some(false));

        assert!(!bbr.on_spurious_congestion_event(first));
        let boundary = bbr.compensated_loss_boundary();
        let expected_capacity = (1.0 - boundary)
            * COMPENSATED_LOSS_BURST_ROUNDS
            * bbr.loss_compensation_floor
            * bbr.initial_cwnd as f64;
        let expected_balance = expected_capacity - (1.0 - boundary) * BASE_DATAGRAM_SIZE as f64;
        assert!((bbr.loss_budget_capacity - expected_capacity).abs() < f64::EPSILON);
        assert!((bbr.loss_budget_balance - expected_balance).abs() < f64::EPSILON);
    }

    #[test]
    fn older_spurious_proof_preserves_same_ack_missing_loss_authority() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();
        let old_sent = now - Duration::from_millis(1);
        bbr.on_packet_sent(old_sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let old = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("old retained transaction");
        bbr.on_congestion_event(
            now,
            old_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );

        // Connection callback order permits a new missing-snapshot loss before the same ACK proves
        // the old transaction. Missing evidence has no transaction ID and must survive old undo.
        bbr.on_packet_lost(
            BASE_DATAGRAM_SIZE as u16,
            999,
            SpaceId::Data,
            now + Duration::from_millis(1),
        );
        bbr.on_congestion_event(
            now + Duration::from_millis(1),
            now,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            999,
            SpaceId::Data,
        );
        assert!(!bbr.on_spurious_congestion_event(old));
        assert!(bbr.loss_in_round);
        assert!(bbr.loss_round_evidence_unknown);
        assert!(bbr.loss_round_requires_congestion_response());
        assert!(bbr
            .loss_budget_records
            .iter()
            .any(|record| record.packet_number == 999 && record.exempt));
    }

    #[test]
    fn loss_journal_resource_exhaustion_drops_pinned_history_before_current_loss() {
        let mut config = mptunnel_loss_profile_config();
        // Exactly one record, one epoch, and the batch/epoch ID entries.
        let limit = size_of::<LossBudgetRecord>()
            + size_of::<LossBudgetEpoch>()
            + 2 * size_of::<u64>();
        config.loss_journal_max_bytes(limit);
        let mut bbr = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
        let sent = Instant::now();
        bbr.on_packet_sent(sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let first = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, sent)
            .expect("retained first transaction");
        bbr.on_congestion_event(
            sent,
            sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );
        assert!(bbr.advance_compensated_loss_budget(true).is_some());
        bbr.close_open_loss_round();
        assert!(!bbr.loss_journal_raw_only);
        assert_eq!(bbr.loss_journal_retained_bytes(), Some(limit));

        let next = sent + Duration::from_millis(1);
        bbr.on_packet_sent(next, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        assert_eq!(
            bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data, next),
            None
        );
        assert!(bbr.loss_journal_raw_only);
        assert_eq!(bbr.loss_compensation_floor, 0.0);
        assert_eq!(bbr.loss_journal_retained_bytes(), Some(0));
        assert_eq!(bbr.lost, 2 * BASE_DATAGRAM_SIZE);
        assert!(!bbr.on_spurious_congestion_event(first));
        assert!(bbr.undo_transaction.is_none());
        assert!(bbr.undo_state.is_none());
    }

    #[test]
    fn loss_journal_clean_epoch_exhaustion_has_no_synthetic_congestion_response() {
        let mut bbr = loss_floor_test_controller();
        let now = Instant::now();
        bbr.on_packet_sent(now, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now);
        bbr.on_congestion_event(now, now, false, false, BASE_DATAGRAM_SIZE, 1, SpaceId::Data);
        assert!(bbr.advance_compensated_loss_budget(true).is_some());
        bbr.close_open_loss_round();
        bbr.loss_journal_max_bytes = bbr
            .loss_journal_retained_bytes()
            .expect("current allocation");
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.bw_latest = 1.0;
        bbr.inflight_latest = 1;
        bbr.bw_shortterm = 1_000_000.0;
        bbr.inflight_shortterm = 1_000_000;
        bbr.delivered += BASE_DATAGRAM_SIZE;
        let sample = max_bw_epoch_sample(now + Duration::from_millis(100), false);
        bbr.rs = Some(sample);
        bbr.next_round_delivered = 0;
        let mut raw = bbr.clone();
        raw.loss_compensation_floor = 0.0;

        bbr.update_congestion_signals(sample.last_packet, now);
        raw.update_congestion_signals(sample.last_packet, now);
        assert!(bbr.loss_journal_raw_only);
        assert!(!bbr.completed_loss_round_is_high);
        assert_eq!(bbr.bw_shortterm.to_bits(), raw.bw_shortterm.to_bits());
        assert_eq!(bbr.inflight_shortterm, raw.inflight_shortterm);
        assert_eq!(bbr.inflight_longterm, raw.inflight_longterm);
        assert_eq!(bbr.cwnd, raw.cwnd);
        assert_eq!(bbr.lost, raw.lost);
    }

    #[test]
    fn loss_journal_exhaustion_preserves_consumed_missing_loss_batch() {
        let mut bbr = loss_floor_test_controller();
        let now = Instant::now();
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Up);
        bbr.bw_probe_samples = true;
        bbr.cwnd = 100 * BASE_DATAGRAM_SIZE;
        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now);
        assert!(bbr.loss_budget_batch_raw_action_taken);
        assert!(!bbr.loss_in_round);
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));
        let inflight_bound = bbr.inflight_longterm;
        bbr.loss_journal_max_bytes = bbr
            .loss_journal_retained_bytes()
            .expect("first missing record");

        bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data, now);
        assert!(bbr.loss_journal_raw_only);
        assert!(bbr.loss_budget_batch_raw_action_taken);
        assert!(
            !bbr.loss_in_round,
            "same batch must not resurrect its consumed cohort"
        );
        assert_eq!(bbr.inflight_longterm, inflight_bound);
        assert_eq!(bbr.lost, 2 * BASE_DATAGRAM_SIZE);
        bbr.on_congestion_event(
            now,
            now,
            false,
            false,
            2 * BASE_DATAGRAM_SIZE,
            2,
            SpaceId::Data,
        );
        assert!(!bbr.loss_budget_batch_raw_action_taken);
    }

    #[test]
    fn loss_journal_raw_only_preserves_native_edge_and_never_reopens_undo() {
        let mut bbr = loss_floor_test_controller();
        let now = Instant::now();
        bbr.on_packet_sent(now, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let transaction = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("native transaction");
        bbr.max_bw_advance_pending = Some(MaxBwAdvanceSource::Loss(transaction));
        bbr.undo_state = Some(BbrState::Startup);
        let window = bbr.cwnd;
        let bandwidth = bbr.bw;
        bbr.enter_loss_journal_raw_only();
        assert_eq!(bbr.cwnd, window);
        assert_eq!(bbr.bw.to_bits(), bandwidth.to_bits());
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );
        assert!(!bbr.on_spurious_congestion_event(transaction));
        let next = now + Duration::from_millis(1);
        bbr.on_packet_sent(next, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        assert_eq!(
            bbr.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data, next),
            None
        );
        assert!(bbr.undo_transaction.is_none());
        assert!(bbr.undo_state.is_none());
        assert!(!bbr.on_spurious_congestion_event(transaction));
        assert_eq!(
            bbr.max_bw_advance_pending,
            Some(MaxBwAdvanceSource::ProbeUp)
        );
        assert_eq!(bbr.loss_journal_retained_bytes(), Some(0));
    }

    #[test]
    fn loss_journal_zero_capacity_and_counter_exhaustion_enter_raw_without_panicking() {
        let now = Instant::now();
        let mut zero = loss_floor_test_controller();
        zero.loss_journal_max_bytes = 0;
        zero.on_packet_sent(now, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        assert!(
            !zero.loss_journal_raw_only,
            "clean traffic needs no journal allocation"
        );
        zero.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now);
        assert!(zero.loss_journal_raw_only);
        assert_eq!(zero.loss_journal_retained_bytes(), Some(0));

        let mut record_id = loss_floor_test_controller();
        record_id.loss_budget_next_record_id = u64::MAX;
        record_id.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now);
        assert!(record_id.loss_journal_raw_only);
        assert_eq!(record_id.loss_journal_retained_bytes(), Some(0));

        let mut generation = loss_floor_test_controller();
        generation.on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now);
        generation.loss_budget_raw_authority_generation = u64::MAX;
        generation.exempt_open_loss_round(LossBudgetExemption::Explicit);
        assert!(generation.loss_journal_raw_only);

        let mut frontier = loss_floor_test_controller();
        frontier.loss_budget_delivered = 1;
        let window = frontier.cwnd;
        assert_eq!(frontier.advance_compensated_loss_budget(false), None);
        assert!(frontier.loss_journal_raw_only);
        assert_eq!(frontier.cwnd, window);
        assert_eq!(frontier.lost, 0);
    }

    #[test]
    fn loss_budget_prefix_folding_matches_uncompacted_late_ack_replay() {
        let mut bbr = loss_floor_test_controller();
        bbr.delivered = 100 * BASE_DATAGRAM_SIZE;
        assert_eq!(bbr.advance_compensated_loss_budget(false), Some(false));
        let debit = (1.0 - bbr.compensated_loss_boundary()) * BASE_DATAGRAM_SIZE as f64;
        bbr.loss_budget_balance = 1.5 * debit;
        let base = Instant::now();
        let mut transactions = Vec::new();

        // The first two epochs exhaust and clamp the bucket. The third earns new credit and
        // rebases its capacity. Refunding their totals without chronological replay is wrong.
        for packet_number in 1..=3 {
            let sent = base + Duration::from_millis(2 * packet_number);
            bbr.check_recovery_done(sent);
            bbr.on_packet_sent(
                sent,
                BASE_DATAGRAM_SIZE as u16,
                packet_number,
                SpaceId::Data,
            );
            let transaction = bbr
                .on_packet_lost(
                    BASE_DATAGRAM_SIZE as u16,
                    packet_number,
                    SpaceId::Data,
                    sent + Duration::from_millis(1),
                )
                .expect("distinct retained recovery transaction");
            transactions.push(transaction);
            bbr.on_congestion_event(
                sent + Duration::from_millis(1),
                sent,
                false,
                false,
                BASE_DATAGRAM_SIZE,
                packet_number,
                SpaceId::Data,
            );
            if packet_number == 3 {
                bbr.delivered += 50 * BASE_DATAGRAM_SIZE;
            }
            assert_eq!(
                bbr.advance_compensated_loss_budget(packet_number != 3),
                Some(packet_number == 2)
            );
            if packet_number != 3 {
                bbr.close_open_loss_round();
            }
        }
        assert_eq!(bbr.loss_budget_epochs.len(), 3);
        let mut uncollected = bbr.clone();
        let delivered_frontier = bbr.loss_budget_delivered;
        let lost_frontier = bbr.loss_budget_lost;

        // Keep the oracle's two old transactions alive solely to retain the original full replay
        // history. Their final loss classifications are the same in both controllers.
        retire_test_transaction(&mut bbr, transactions[0]);
        retire_test_transaction(&mut bbr, transactions[1]);
        assert!(
            bbr.loss_in_round,
            "the newer open cohort must not pin older epochs"
        );
        assert_eq!(bbr.loss_budget_epochs.len(), 1);
        assert_eq!(bbr.loss_budget_records.len(), 1);
        let remaining = bbr.loss_budget_records.front().expect("mutable suffix");
        assert_eq!(remaining.id, 3);
        assert!(bbr.loss_budget_record(3).is_some());
        assert!(bbr.loss_budget_record(1).is_none());
        assert_eq!(
            bbr.loss_budget_balance.to_bits(),
            uncollected.loss_budget_balance.to_bits()
        );
        assert_eq!(
            bbr.loss_budget_capacity.to_bits(),
            uncollected.loss_budget_capacity.to_bits()
        );

        bbr.on_spurious_congestion_event(transactions[2]);
        uncollected.on_spurious_congestion_event(transactions[2]);
        assert_eq!(
            bbr.loss_budget_balance.to_bits(),
            uncollected.loss_budget_balance.to_bits()
        );
        assert_eq!(
            bbr.loss_budget_capacity.to_bits(),
            uncollected.loss_budget_capacity.to_bits()
        );
        assert_eq!(bbr.loss_budget_delivered, delivered_frontier);
        assert_eq!(bbr.loss_budget_lost, lost_frontier);
        assert!(bbr.loss_budget_records.is_empty());
        assert!(bbr.loss_budget_epochs.is_empty());
    }

    #[test]
    fn loss_budget_prefix_retains_open_cohort_and_current_callback_batch() {
        let mut bbr = loss_floor_test_controller();
        let sent = Instant::now();
        bbr.on_packet_sent(sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let transaction = bbr
            .on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                1,
                SpaceId::Data,
                sent + Duration::from_millis(1),
            )
            .expect("retained transaction");
        assert!(bbr.advance_compensated_loss_budget(true).is_some());
        retire_test_transaction(&mut bbr, transaction);
        assert_eq!(bbr.loss_budget_records.len(), 1);
        assert_eq!(bbr.loss_budget_epochs.len(), 1);

        // Closing the open cohort does not discard records that the closing persistence callback
        // can still reclassify. After that callback, no independent retention owner remains.
        bbr.close_open_loss_round();
        assert_eq!(bbr.loss_budget_records.len(), 1);
        assert_eq!(bbr.loss_budget_epochs.len(), 1);
        bbr.on_congestion_event(
            sent + Duration::from_millis(1),
            sent,
            true,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );
        assert!(bbr.loss_budget_records.is_empty());
        assert!(bbr.loss_budget_epochs.is_empty());
        assert_eq!(bbr.loss_budget_exempt_lost, BASE_DATAGRAM_SIZE);
    }

    #[test]
    fn loss_budget_journal_compacts_expired_prefix_with_live_suffix() {
        const PACKETS_PER_ROUND: u64 = 10;
        const PACKET_BYTES: u16 = 100;
        let rounds = std::env::var("MPP_DIAG_LOSS_ROUNDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(256);
        let mut bbr = Bbr3::new(
            Arc::new(mptunnel_loss_profile_config()),
            BASE_DATAGRAM_SIZE as u16,
        );
        let mut rtt = RttEstimator::new(Duration::from_millis(100));
        let mut retained = VecDeque::<(Instant, RecoveryTransactionId)>::new();
        let mut cursor = Instant::now();
        let mut packet_number = 0;
        let mut block_started = Instant::now();
        let mut block_first_round = 0;

        for round in 0..rounds {
            let sent = cursor;
            let acked = sent + Duration::from_millis(if round % 2 == 0 { 80 } else { 120 });
            let first_packet = packet_number;
            assert!(PACKETS_PER_ROUND * u64::from(PACKET_BYTES) <= bbr.window());
            for _ in 0..PACKETS_PER_ROUND {
                let prior_in_flight = bbr.inflight;
                <Bbr3 as Controller>::on_packet_sent(
                    &mut bbr,
                    sent,
                    PACKET_BYTES,
                    prior_in_flight,
                    packet_number,
                    SpaceId::Data,
                    true,
                );
                packet_number += 1;
            }

            // Match Connection::on_ack_received: expire native late-ACK
            // evidence, process ACKs, end the ACK epoch, update measured RTT,
            // then declare the one missing packet lost. Every transaction
            // has the measured finite 2PTO lifetime; alternating 80/120ms
            // observations retain real jitter rather than an initial RTTvar.
            let retention = 2 * rtt.pto_base();
            while retained
                .front()
                .is_some_and(|(at, _)| acked > *at + retention)
            {
                let (_, transaction) = retained.pop_front().expect("expired transaction");
                retire_test_transaction(&mut bbr, transaction);
            }
            for acknowledged in first_packet + 1..packet_number {
                bbr.on_ack(
                    acked,
                    sent,
                    u64::from(PACKET_BYTES),
                    acknowledged,
                    SpaceId::Data,
                    true,
                    &rtt,
                );
            }
            bbr.on_end_acks(
                acked,
                u64::from(PACKET_BYTES),
                true,
                Some(packet_number - 1),
                SpaceId::Data,
            );
            rtt.update(Duration::ZERO, acked - sent);
            let transaction = bbr
                .on_packet_lost(PACKET_BYTES, first_packet, SpaceId::Data, acked)
                .expect("ordinary packet loss creates a recovery transaction");
            assert!(retained
                .iter()
                .all(|(_, previous)| *previous != transaction));
            retained.push_back((sent, transaction));
            bbr.on_congestion_event(
                acked,
                sent,
                false,
                false,
                u64::from(PACKET_BYTES),
                first_packet,
                SpaceId::Data,
            );
            assert_eq!(
                bbr.loss_budget_records
                    .iter()
                    .filter(|record| record.late_ack_pending)
                    .count(),
                retained.len()
            );
            assert!(
                bbr.loss_budget_records.len() <= retained.len() + 1,
                "expired prefix retained during rolling loss at round {round}"
            );
            assert!(bbr.loss_budget_epochs.len() <= retained.len() + 1);
            for record in &bbr.loss_budget_records {
                assert!(bbr.loss_budget_record(record.id).is_some());
            }
            if [63, 127, 255, 1023, 4095, 8191].contains(&round) || round + 1 == rounds {
                let block_us = block_started.elapsed().as_micros();
                let block_rounds = round + 1 - block_first_round;
                let clone_started = Instant::now();
                let cloned = bbr.clone();
                let clone_us = clone_started.elapsed().as_micros();
                assert_eq!(
                    cloned.loss_budget_records.len(),
                    bbr.loss_budget_records.len()
                );
                eprintln!(
                    "rounds={} retained_transactions={} records={} epochs={} record_size={} epoch_size={} record_capacity={} epoch_capacity={} retention_us={} block_rounds={} block_us={} per_round_us={} clone_us={}",
                    round + 1,
                    retained.len(),
                    bbr.loss_budget_records.len(),
                    bbr.loss_budget_epochs.len(),
                    std::mem::size_of::<LossBudgetRecord>(),
                    std::mem::size_of::<LossBudgetEpoch>(),
                    bbr.loss_budget_records.capacity(),
                    bbr.loss_budget_epochs.capacity(),
                    retention.as_micros(),
                    block_rounds,
                    block_us,
                    block_us / u128::from(block_rounds),
                    clone_us,
                );
                drop(cloned);
                block_first_round = round + 1;
                block_started = Instant::now();
            }
            cursor = acked + Duration::from_millis(1);
        }

        assert!(retained.len() < 10, "native evidence remains bounded");
        let retained_transactions = retained.len();
        let records = bbr.loss_budget_records.len();
        let epochs = bbr.loss_budget_epochs.len();
        let clone_started = Instant::now();
        let clone = bbr.clone();
        eprintln!(
            "clone_us={} cloned_records={} cloned_epochs={}",
            clone_started.elapsed().as_micros(),
            clone.loss_budget_records.len(),
            clone.loss_budget_epochs.len(),
        );

        // A loss-free interval expires the remaining native evidence. A
        // subsequent real ACK closes the final budget/loss round and releases
        // the journal's allocation high-water marks.
        for (_, transaction) in retained.drain(..) {
            retire_test_transaction(&mut bbr, transaction);
        }
        let sent = cursor + 2 * rtt.pto_base();
        let acked = sent + Duration::from_millis(100);
        <Bbr3 as Controller>::on_packet_sent(
            &mut bbr,
            sent,
            PACKET_BYTES,
            0,
            packet_number,
            SpaceId::Data,
            true,
        );
        bbr.on_ack(
            acked,
            sent,
            u64::from(PACKET_BYTES),
            packet_number,
            SpaceId::Data,
            true,
            &rtt,
        );
        bbr.on_end_acks(acked, 0, true, Some(packet_number), SpaceId::Data);
        rtt.update(Duration::ZERO, acked - sent);
        assert!(bbr.loss_budget_records.is_empty());
        assert!(bbr.loss_budget_epochs.is_empty());
        assert_eq!(bbr.loss_budget_records.capacity(), 0);
        assert_eq!(bbr.loss_budget_epochs.capacity(), 0);
        assert_eq!(bbr.loss_budget_current_batch.capacity(), 0);
        eprintln!(
            "after_clean_round records={} epochs={} record_capacity={} epoch_capacity={}",
            bbr.loss_budget_records.len(),
            bbr.loss_budget_epochs.len(),
            bbr.loss_budget_records.capacity(),
            bbr.loss_budget_epochs.capacity(),
        );
        // One record belongs to each retained transaction and at most one
        // further packet-timed epoch may straddle the immutable prefix.
        assert!(
            records <= retained_transactions + 1,
            "expired immutable prefix retained: {} records for {} live transactions",
            records,
            retained_transactions,
        );
        assert!(epochs <= retained_transactions + 1);
    }

    #[test]
    fn preconsumption_spurious_record_compacts_after_its_budget_epoch() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();
        let sent = now - Duration::from_millis(1);
        bbr.on_packet_sent(sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let transaction = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("retained transaction");
        bbr.on_congestion_event(
            now,
            sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );

        // A late ACK may prove the declaration spurious before the next packet-timed budget
        // boundary. The record must remain until that boundary consumes the lifetime-counter
        // delta, then disappear immediately rather than burdening every later clean round.
        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.loss_budget_records.len(), 1);
        assert!(bbr
            .loss_budget_records
            .front()
            .is_some_and(|record| record.exempt && !record.budget_consumed));
        assert_eq!(bbr.advance_compensated_loss_budget(true), Some(false));
        assert!(bbr.loss_budget_records.is_empty());
        assert!(bbr.loss_budget_epochs.is_empty());
        assert!(bbr.loss_budget_checkpoint.is_none());
    }

    #[test]
    fn current_spurious_undo_cannot_erase_deferred_open_predecessor_response() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();

        // Prime a finite envelope, then exhaust its available balance so either one of the losses
        // below independently requires the completed-boundary native response.
        bbr.delivered = 100 * BASE_DATAGRAM_SIZE;
        assert_eq!(bbr.advance_compensated_loss_budget(false), Some(false));
        bbr.loss_budget_balance = 0.0;
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        bbr.cwnd = 240_000;
        bbr.bw_shortterm = 8_000_000.0;
        bbr.inflight_shortterm = 220_000;
        bbr.inflight_longterm = 230_000;

        let older_sent = now - Duration::from_millis(1);
        bbr.on_packet_sent(older_sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let older = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("older retained transaction");
        bbr.on_congestion_event(
            now,
            older_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );
        assert!(
            bbr.loss_in_round,
            "the older native response must still be pending"
        );

        // A packet sent after T1's recovery start can be declared lost by a later timer before an
        // ACK closes T1's BBR loss round. T2 therefore snapshots model values that do not yet
        // contain T1's deferred lower-bound response.
        let current_sent = now + Duration::from_millis(1);
        bbr.on_packet_sent(current_sent, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        let current = bbr
            .on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                2,
                SpaceId::Data,
                now + Duration::from_millis(2),
            )
            .expect("current retained transaction");
        assert_ne!(older, current);
        bbr.on_congestion_event(
            now + Duration::from_millis(2),
            current_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            2,
            SpaceId::Data,
        );
        assert!(bbr.undo_loss_budget_had_open_predecessor);

        // The next ACK is the production decision boundary: it applies a response still required
        // by T1 alone, then closes the cohort before connection-level late-ACK processing invokes
        // T2's spurious callback.
        let mut sample = max_bw_epoch_sample(now + Duration::from_millis(100), false);
        sample.prior_delivered = bbr.delivered;
        sample.last_packet.delivered = bbr.delivered;
        bbr.delivered += BASE_DATAGRAM_SIZE;
        bbr.rs = Some(sample);
        bbr.update_latest_delivery_signals();
        assert!(bbr.loss_round_start);
        bbr.update_congestion_signals(sample.last_packet, now + Duration::from_millis(100));
        assert!(!bbr.loss_in_round);
        let responded_bw = bbr.bw_shortterm;
        let responded_inflight = bbr.inflight_shortterm;
        assert!(responded_bw < 8_000_000.0);
        assert!(responded_inflight < 220_000);

        assert!(
            !bbr.on_spurious_congestion_event(current),
            "T2 proof must not restore a snapshot predating T1's native response"
        );
        assert_eq!(bbr.bw_shortterm, responded_bw);
        assert_eq!(bbr.inflight_shortterm, responded_inflight);
        assert!(bbr
            .loss_budget_records
            .iter()
            .any(|record| { record.transaction == Some(older) && !record.exempt }));
    }

    #[test]
    fn current_spurious_undo_preserves_final_older_evidence_captured_by_its_snapshot() {
        let now = Instant::now();
        let mut bbr = loss_floor_test_controller();
        let older_sent = now - Duration::from_millis(1);
        bbr.on_packet_sent(older_sent, BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data);
        let older = bbr
            .on_packet_lost(BASE_DATAGRAM_SIZE as u16, 1, SpaceId::Data, now)
            .expect("older retained transaction");
        bbr.on_congestion_event(
            now,
            older_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            1,
            SpaceId::Data,
        );
        // Model an older decision that is final before the next recovery snapshot. Its retained
        // record may still await a late ACK, but no older native response remains pending.
        bbr.close_open_loss_round();
        assert!(!bbr.loss_in_round);

        // A packet sent after the first recovery start opens a new transaction. Its native undo
        // snapshot already contains the final older state, so undoing only this newer proof is
        // safe and must not be rejected merely because older late-ACK evidence remains retained.
        let current_sent = now + Duration::from_millis(1);
        bbr.check_recovery_done(current_sent);
        bbr.cwnd = 240_000;
        bbr.bw_shortterm = 8_000_000.0;
        bbr.inflight_shortterm = 220_000;
        bbr.inflight_longterm = 230_000;
        bbr.on_packet_sent(current_sent, BASE_DATAGRAM_SIZE as u16, 2, SpaceId::Data);
        let current = bbr
            .on_packet_lost(
                BASE_DATAGRAM_SIZE as u16,
                2,
                SpaceId::Data,
                now + Duration::from_millis(2),
            )
            .expect("current retained transaction");
        assert_ne!(older, current);
        bbr.on_congestion_event(
            now + Duration::from_millis(2),
            current_sent,
            false,
            false,
            BASE_DATAGRAM_SIZE,
            2,
            SpaceId::Data,
        );
        bbr.cwnd = 40_000;
        bbr.bw_shortterm = 1_000_000.0;
        bbr.inflight_shortterm = 20_000;
        bbr.inflight_longterm = 30_000;

        assert!(bbr.on_spurious_congestion_event(current));
        assert_eq!(bbr.cwnd, 240_000);
        assert_eq!(bbr.bw_shortterm, 8_000_000.0);
        assert_eq!(bbr.inflight_shortterm, 220_000);
        assert_eq!(bbr.inflight_longterm, 230_000);
        assert!(!bbr.loss_in_round);
        assert!(bbr.loss_budget_records.iter().any(|record| {
            record.transaction == Some(older) && !record.loss_round_open && !record.exempt
        }));
        assert!(!bbr
            .loss_budget_records
            .iter()
            .any(|record| { record.transaction == Some(current) && record.loss_round_open }));
    }

    /// A.1: Exiting STARTUP on a bandwidth plateau.
    /// equivalent to: <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#name-exiting-startup-on-bandwidt>
    /// Drives a flow through the real `on_packet_sent`/`on_ack`/`on_end_acks`
    /// path against a single-bottleneck simulator: constant bandwidth `BW`,
    /// constant propagation `RTT`, infinite buffer (no loss). Packets queue and
    /// are served at `BW`, so once the pipe fills the delivery-rate samples
    /// plateau at `BW`. The sender always has data, so it is never app-limited.
    ///
    /// Asserts that once the delivery rate stops growing by >=25% for 3
    /// consecutive rounds (`full_bw_count` == `MAX_FULL_BW_COUNT`),
    /// `full_bw_now`/`full_bw_reached` are set, `max_bw` sits within 2% of the
    /// simulated bandwidth, and the flow transitions STARTUP -> DRAIN.
    #[test]
    fn startup_exits_to_drain_on_bandwidth_plateau() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// Simulated propagation RTT. Kept large (100ms) so the transient
        /// ProbeRTT BBR enters on the first ack (its `probe_rtt_min_stamp`
        /// starts unset, initializing `min_rtt`) spans fewer than
        /// `MAX_FULL_BW_COUNT` rounds and cannot falsely complete the plateau
        /// there; the flow bounces back to STARTUP and ramps cleanly.
        const RTT_NS: u64 = 100_000_000;

        // Drive the production default configuration.
        let mut sim = Sim::new(Bbr3Config::default(), MSS, BW, RTT_NS);
        assert_eq!(sim.bbr.state, BbrState::Startup);

        // captured on the STARTUP -> DRAIN edge (DRAIN is only ever entered from
        // STARTUP, via check_startup_done). BBR dips through a transient ProbeRTT
        // right after the first ack, so we run until DRAIN rather than breaking on
        // the first non-STARTUP state.
        let mut transition: Option<(u64, bool, bool, f64)> = None;
        sim.run(
            1_000_000,
            |_| ControlFlow::Continue(()),
            |bbr, _now_ns, _inflight, _pn| {
                if bbr.state == BbrState::Drain {
                    transition = Some((
                        bbr.full_bw_count,
                        bbr.full_bw_now,
                        bbr.full_bw_reached,
                        bbr.max_bw,
                    ));
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        );

        // The break condition guarantees we landed on the STARTUP -> DRAIN edge.
        let (full_bw_count, full_bw_now, full_bw_reached, max_bw) =
            transition.expect("BBR never left STARTUP");

        // Plateau detected: 3 consecutive rounds with <25% delivery-rate growth.
        assert_eq!(full_bw_count, MAX_FULL_BW_COUNT);
        assert!(full_bw_now, "full_bw_now should be set on plateau");
        assert!(full_bw_reached, "full_bw_reached should be set on plateau");
        // Bandwidth estimate within 2% of the simulated link bandwidth.
        let err = (max_bw - BW).abs() / BW;
        assert!(
            err < 0.02,
            "max_bw {max_bw} not within 2% of simulated {BW} (rel err {err})"
        );
    }

    /// A.2: Exiting STARTUP on loss when application-limited.
    /// equivalent to: <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#name-exiting-startup-on-loss-whe>
    ///
    /// Drives a STARTUP flow whose delivery-rate samples are all app-limited (the
    /// app keeps only `APP_WINDOW` bytes outstanding, well below cwnd), so
    /// `check_full_bw_reached` bails every round (`rate_sample.is_app_limited`
    /// short-circuit) and the bandwidth-plateau path can never end STARTUP. Loss
    /// is then injected above `LOSS_THRESH` (2%), with at least
    /// `STARTUP_FULL_LOSS_CNT` discontiguous losses per round trip, so
    /// `check_startup_high_loss` observes the high loss rate and ends STARTUP:
    /// `full_bw_now`/`full_bw_reached` become true and the flow transitions
    /// STARTUP -> DRAIN, purely from loss.
    #[test]
    fn startup_exits_to_drain_on_loss_when_app_limited() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// application window: bytes the app keeps outstanding. Fixed and well
        /// below the STARTUP cwnd so the sender is application-limited (never
        /// cwnd-limited), which blocks the bandwidth-plateau exit and isolates
        /// the loss path. Sized so a single round trip carries at least
        /// `STARTUP_FULL_LOSS_CNT` losses at the `LOSS_PERIOD` rate below.
        const APP_WINDOW: u64 = 200 * MSS;
        /// drop 1 in every `LOSS_PERIOD` packets -> 4% loss, above `LOSS_THRESH`
        /// (2%), spread evenly so each round trip carries loss over its full
        /// sequence range.
        const LOSS_PERIOD: u64 = 25;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // A.2 specifies the draft's raw 2% objective. The MPTUNNEL production profile applies
        // a separate sender-local loss allowance and is covered by dedicated composition tests.
        let mut bbr = Bbr3::new(Arc::new(draft_bbr3_config()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
            lost: bool,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Whether BBRCheckStartupHighLoss ever observed a too-high loss rate
        // (the A.2 signal). Sampled right after each ack is processed.
        let mut observed_high_loss = false;

        // Counts of STARTUP delivery-rate samples by app-limited flag. The
        // app-limited samples are the precondition A.2 relies on: they are what
        // check_full_bw_reached short-circuits on, blocking the bandwidth-plateau
        // exit so that loss is the only thing that can end STARTUP.
        let mut startup_app_limited_samples = 0u64;
        let mut startup_non_app_limited_samples = 0u64;

        // captured on the STARTUP -> DRAIN edge (DRAIN is only ever entered from
        // STARTUP, via check_startup_done). A transient ProbeRTT dip right after
        // the first ack bounces back to STARTUP, so we run until DRAIN.
        let mut transition: Option<(u64, bool, bool)> = None;

        for _ in 0..1_000_000 {
            // Application-limited: only send while the (small) app window has
            // room, independent of cwnd.
            let can_send = inflight + MSS <= APP_WINDOW.min(bbr.window());
            let next_ack = flight.front().map(|p| p.ack_ns);

            if can_send && next_ack.is_none_or(|ack| now_ns <= ack) {
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;
                let lost = pn % LOSS_PERIOD == LOSS_PERIOD - 1;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                    lost,
                });
                // Emulate MarkConnectionAppLimited. `on_end_acks` only stamps the marker
                // when the caller reports app-limited, so drive it here as a genuinely
                // app-limited quinn connection would.
                bbr.app_limited = Ord::max(bbr.delivered + bbr.inflight, 1);
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                if p.lost {
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        true,
                        &rtt_est,
                    );
                    if bbr.state == BbrState::Startup {
                        match bbr.rs.map(|rs| rs.is_app_limited) {
                            Some(true) => {
                                startup_app_limited_samples =
                                    startup_app_limited_samples.saturating_add(1)
                            }
                            Some(false) => {
                                startup_non_app_limited_samples =
                                    startup_non_app_limited_samples.saturating_add(1)
                            }
                            None => {}
                        }
                    }
                }
                // Sample before on_end_acks clears the rate sample's loss fields.
                observed_high_loss |= bbr.is_inflight_too_high();
                bbr.on_end_acks(at(now_ns), inflight, true, Some(p.pn), SpaceId::Data);
                if bbr.state == BbrState::Drain {
                    transition = Some((bbr.full_bw_count, bbr.full_bw_now, bbr.full_bw_reached));
                    break;
                }
            } else {
                // app window drained and nothing left to ack: advance to next send
                now_ns += btl_service_ns;
            }
        }

        // Landed on the STARTUP -> DRAIN edge.
        let (full_bw_count, full_bw_now, full_bw_reached) =
            transition.expect("BBR never left STARTUP on loss");

        // Loss, not the plateau path, drove the exit: the plateau path is
        // blocked by app-limited samples, so full_bw_count stayed below the
        // 3-round plateau threshold.
        assert!(
            full_bw_count < MAX_FULL_BW_COUNT,
            "expected loss-driven exit, but plateau counter reached {full_bw_count}"
        );
        assert!(
            observed_high_loss,
            "BBRCheckStartupHighLoss never observed a too-high loss rate"
        );
        // The app-limited precondition held: STARTUP delivery-rate samples were
        // app-limited, so app-limiting (not a race with loss) kept the plateau
        // path from completing. The only packets sent non-app-limited are
        // the two warmup packets (pn 0 and 1, before app_limited was first set
        // nonzero); the bound tolerates them in case they are acked in STARTUP (in
        // practice they land in the transient first-ack ProbeRTT and are not counted).
        assert!(
            startup_app_limited_samples > 0,
            "no app-limited STARTUP samples observed"
        );
        assert!(
            startup_non_app_limited_samples <= 2,
            "expected app-limited samples throughout STARTUP, saw \
             {startup_non_app_limited_samples} non-app-limited"
        );
        assert!(
            full_bw_reached,
            "full_bw_reached should be set on high loss"
        );
        assert!(full_bw_now, "full_bw_now should be set on high loss");
    }

    /// A.3: Exiting DRAIN based on inflight.
    /// equivalent to: <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#name-exiting-drain-based-on-infl>
    ///
    /// Drives a flow STARTUP -> DRAIN on the same infinite-buffer simulator as
    /// A.1, then keeps running through DRAIN. Entering DRAIN sets `pacing_gain`
    /// to `DrainPacingGain` (0.5) while `cwnd_gain` stays at the default, so the
    /// window stays wide but pacing sends slower than the link delivers. The
    /// queue built during STARTUP drains and `C.inflight` falls.
    ///
    /// Asserts that on the STARTUP -> DRAIN edge `pacing_gain == DRAIN_PACING_GAIN`
    /// (0.5), and that DRAIN ends via the inflight branch of `check_drain_done`
    /// (`C.inflight <= BBRInflight(1.0)`, i.e. `get_inflight(1.0)`, the estimated
    /// BDP at unit gain) rather than the `drain_start_round + 3` round fallback,
    /// transitioning to PROBE_BW (substate DOWN).
    #[test]
    fn drain_exits_to_probe_bw_on_inflight() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;

        // Drive the production default configuration.
        let mut sim = Sim::new(Bbr3Config::default(), MSS, BW, RTT_NS);
        assert_eq!(sim.bbr.state, BbrState::Startup);

        // pacing_gain observed on the STARTUP -> DRAIN edge (0.5), and the round
        // in which DRAIN started, captured once when DRAIN is first entered.
        let mut drain_pacing_gain: Option<f64> = None;
        let mut drain_start_round: u64 = 0;
        // captured on the DRAIN -> PROBE_BW edge: (state, inflight at exit,
        // BBRInflight(1.0) == get_inflight(1.0), round_count).
        let mut probe_bw_transition: Option<(BbrState, u64, u64, u64)> = None;

        sim.run(
            1_000_000,
            |_| ControlFlow::Continue(()),
            |bbr, _now_ns, inflight, _pn| {
                // Capture the STARTUP -> DRAIN edge: entering DRAIN sets
                // pacing_gain to DrainPacingGain (0.5) and records the round.
                if bbr.state == BbrState::Drain && drain_pacing_gain.is_none() {
                    drain_pacing_gain = Some(bbr.pacing_gain);
                    drain_start_round = bbr.drain_start_round;
                }

                // Capture the DRAIN -> PROBE_BW edge. get_inflight(1.0) is
                // BBRInflight(1.0), the estimated BDP at unit gain that
                // check_drain_done compares C.inflight against.
                if matches!(bbr.state, BbrState::ProbeBw(_)) {
                    let bdp = bbr.get_inflight(1.0);
                    probe_bw_transition = Some((bbr.state, inflight, bdp, bbr.round_count));
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        );

        // Entered DRAIN with the drain pacing gain (0.5).
        let drain_pacing_gain = drain_pacing_gain.expect("BBR never entered DRAIN");
        assert_eq!(
            drain_pacing_gain, DRAIN_PACING_GAIN,
            "DRAIN pacing_gain should be DrainPacingGain (0.5)"
        );

        // Landed on the DRAIN -> PROBE_BW edge.
        let (state, inflight_at_exit, bdp, round_count) =
            probe_bw_transition.expect("BBR never left DRAIN");

        // DRAIN enters PROBE_BW at DOWN, but the same ack may advance DOWN ->
        // CRUISE (the inflight condition that ends DRAIN also opens the
        // time-to-cruise gate). Refill can't fire on entry, so DOWN and CRUISE are
        // the only legitimate entry substates.
        assert!(
            matches!(
                state,
                BbrState::ProbeBw(ProbeBwSubstate::Down | ProbeBwSubstate::Cruise)
            ),
            "DRAIN should transition to PROBE_BW (DOWN or same-ack CRUISE), got {state:?}"
        );

        // The inflight branch of check_drain_done drove the exit: C.inflight fell
        // to/below BBRInflight(1.0), and it happened within the 3-round window so
        // the `drain_start_round + 3` fallback did not fire.
        assert!(
            inflight_at_exit <= bdp,
            "expected inflight-driven DRAIN exit: inflight {inflight_at_exit} > BBRInflight(1.0) {bdp}"
        );
        assert!(
            round_count <= drain_start_round + 3,
            "expected inflight-driven exit, but the round fallback fired \
             (round_count {round_count} > drain_start_round {drain_start_round} + 3)"
        );
    }

    /// A.4: Exiting DRAIN based on time.
    /// equivalent to: <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-06.html#name-exiting-drain-based-on-time>
    ///
    /// Same simulator as A.1/A.3, driven STARTUP -> DRAIN. On the DRAIN edge the
    /// link is cut, simulating a STARTUP bandwidth over-estimate: DRAIN keeps
    /// pacing off the stale (too-high) `max_bw`, so the queue never drains and
    /// `C.inflight` stays above `BBRInflight(1.0)` (`get_inflight(1.0)`) for
    /// several rounds. The inflight branch of `check_drain_done` never fires, so
    /// the time fallback exits DRAIN once `round_count > drain_start_round + 3`,
    /// even though `C.inflight` has not reached the target BDP.
    #[test]
    fn drain_exits_to_probe_bw_on_time() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// STARTUP bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// propagation round-trip time (100ms), matching A.1/A.3
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// Fraction of STARTUP bandwidth surviving into DRAIN. `max_bw` holds its STARTUP
        /// peak, so DRAIN paces at `DRAIN_PACING_GAIN * BW`; the surviving link must stay
        /// below that for the queue to persist (the draft's 10% cut leaves the link
        /// outrunning drain pacing). Derived from the constant (0.8x → 0.4 today) so it
        /// tracks it.
        const DRAIN_BW_FACTOR: f64 = 0.8 * DRAIN_PACING_GAIN;

        // Drive the production default configuration.
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // bottleneck serialization time per MSS; cut on the DRAIN edge
        let mut btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        let mut drain_start_round: Option<u64> = None;
        // per-round (round_count, inflight, bdp) while in DRAIN
        let mut drain_round_samples: Vec<(u64, u64, u64)> = Vec::new();
        let mut last_sampled_round: Option<u64> = None;
        // DRAIN -> PROBE_BW edge: (state, inflight, bdp, round)
        let mut probe_bw_transition: Option<(BbrState, u64, u64, u64)> = None;

        for _ in 0..1_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            let next_ack = flight.front().map(|p| p.ack_ns);

            // The sender always has data; send whenever the window allows and a
            // send is due no later than the next ack, otherwise process an ack.
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at the current rate
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                bbr.on_ack(
                    at(now_ns),
                    at(p.send_ns),
                    MSS,
                    p.pn,
                    SpaceId::Data,
                    false,
                    &rtt_est,
                );
                bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);

                // STARTUP -> DRAIN edge: cut the link (over-estimate), record round
                if bbr.state == BbrState::Drain && drain_start_round.is_none() {
                    drain_start_round = Some(bbr.drain_start_round);
                    btl_service_ns = (MSS as f64 / (BW * DRAIN_BW_FACTOR) * 1e9).round() as u64;
                    // Re-drain the queued STARTUP backlog at the new (slower) link
                    // rate. A FIFO bottleneck serves already-queued packets at the
                    // rate in force when they are served, not the rate at enqueue,
                    // so the pre-cut fast ack times must be recomputed. Without this
                    // the backlog drains at the old STARTUP rate and inflight
                    // collapses to BBRInflight(1.0) within a single round, firing the
                    // inflight-branch exit and masking the time fallback under test.
                    let mut serve = now_ns;
                    for q in flight.iter_mut() {
                        let service_start = (q.send_ns + FWD_NS).max(serve);
                        let finish = service_start + btl_service_ns;
                        serve = finish;
                        q.ack_ns = finish + RET_NS;
                    }
                    btl_free_ns = serve;
                }

                // sample inflight vs BBRInflight(1.0) once per DRAIN round
                if bbr.state == BbrState::Drain && last_sampled_round != Some(bbr.round_count) {
                    let bdp = bbr.get_inflight(1.0);
                    drain_round_samples.push((bbr.round_count, inflight, bdp));
                    last_sampled_round = Some(bbr.round_count);
                }

                if matches!(bbr.state, BbrState::ProbeBw(_)) {
                    let bdp = bbr.get_inflight(1.0);
                    probe_bw_transition = Some((bbr.state, inflight, bdp, bbr.round_count));
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let drain_start_round = drain_start_round.expect("BBR never entered DRAIN");
        let (state, inflight_at_exit, bdp_at_exit, round_count) =
            probe_bw_transition.expect("BBR never left DRAIN");

        // DRAIN exits to PROBE_BW.
        assert!(
            matches!(
                state,
                BbrState::ProbeBw(ProbeBwSubstate::Down | ProbeBwSubstate::Cruise)
            ),
            "DRAIN should transition to PROBE_BW, got {state:?}"
        );

        // Time fallback drove the exit: after 3 full DRAIN rounds...
        assert!(
            round_count > drain_start_round + 3,
            "expected time-driven DRAIN exit at round_count > drain_start_round + 3, \
             got round_count {round_count}, drain_start_round {drain_start_round}"
        );

        // ...with C.inflight still above target (inflight branch never fired).
        assert!(
            inflight_at_exit > bdp_at_exit,
            "expected time-driven exit with inflight still above target: \
             inflight {inflight_at_exit} <= BBRInflight(1.0) {bdp_at_exit}"
        );

        // inflight stayed above target every round in DRAIN
        assert!(
            drain_round_samples.iter().all(|&(_, ifl, bdp)| ifl > bdp),
            "C.inflight dropped to/below BBRInflight(1.0) during DRAIN: {drain_round_samples:?}"
        );
        assert!(
            drain_round_samples.len() >= 3,
            "expected several round trips observed in DRAIN, got {}",
            drain_round_samples.len()
        );
    }

    /// A.5: Exiting PROBE_UP on a bandwidth plateau.
    /// equivalent to BBRIsTimeToGoDown:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-6>
    ///
    /// Same infinite-buffer simulator as A.1/A.3 (constant `BW`, constant `RTT`,
    /// no loss), driven STARTUP -> DRAIN -> PROBE_BW until PROBE_BW cycles into
    /// its PROBE_UP phase. In PROBE_UP `pacing_gain` is `ProbeBwUpPacingGain`
    /// (1.25), so the sender pushes above the link rate and a standing queue
    /// forms. `inflight_longterm`/`cwnd` grow to fully utilize that queue with no
    /// loss, but the measured delivery rate is pinned at `BW` and plateaus.
    ///
    /// Asserts that once the delivery rate grows by <25% for 3 consecutive rounds
    /// (`check_full_bw_reached` drives `full_bw_count` to `MAX_FULL_BW_COUNT` and
    /// sets `full_bw_now`), `BBRIsTimeToGoDown()` (`maybe_go_down`) fires and the
    /// flow transitions PROBE_UP -> PROBE_DOWN. On the deciding round-start ack
    /// `is_cwnd_limited` has just been cleared by `start_round`, so the "keep
    /// probing" branch of `maybe_go_down` is skipped and the plateau drives the
    /// exit.
    #[test]
    fn probe_bw_exits_probe_up_to_probe_down_on_bandwidth_plateau() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.3
        const RTT_NS: u64 = 100_000_000;

        // Drive the production default configuration.
        let mut sim = Sim::new(Bbr3Config::default(), MSS, BW, RTT_NS);
        assert_eq!(sim.bbr.state, BbrState::Startup);

        // Whether the flow has reached the PROBE_UP phase of PROBE_BW; the go-down
        // edge we care about is PROBE_UP -> PROBE_DOWN, distinct from the initial
        // DRAIN -> PROBE_BW(DOWN) entry.
        let mut reached_probe_up = false;
        // Captured on the PROBE_UP -> PROBE_DOWN edge: (state, full_bw_count,
        // full_bw_now). start_probe_bw_down leaves full_bw_count/full_bw_now
        // untouched, so they still read the plateau values right after the edge.
        let mut go_down_transition: Option<(BbrState, u64, bool)> = None;

        sim.run(
            1_000_000,
            |_| ControlFlow::Continue(()),
            |bbr, _now_ns, _inflight, _pn| {
                if bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    reached_probe_up = true;
                }

                // Capture the PROBE_UP -> PROBE_DOWN edge (only meaningful once
                // PROBE_UP has actually been entered).
                if reached_probe_up && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Down) {
                    go_down_transition = Some((bbr.state, bbr.full_bw_count, bbr.full_bw_now));
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        );

        // Landed on the PROBE_UP -> PROBE_DOWN edge.
        assert!(reached_probe_up, "BBR never reached the PROBE_UP phase");
        let (state, full_bw_count, full_bw_now) =
            go_down_transition.expect("BBR never left PROBE_UP");

        // Plateau drove the exit: 3 consecutive rounds with <25% delivery-rate
        // growth set full_bw_now, and BBRIsTimeToGoDown() moved to PROBE_DOWN.
        assert_eq!(
            full_bw_count, MAX_FULL_BW_COUNT,
            "full_bw_count should reach MAX_FULL_BW_COUNT on the plateau"
        );
        assert!(full_bw_now, "full_bw_now should be set on the plateau");
        assert_eq!(
            state,
            BbrState::ProbeBw(ProbeBwSubstate::Down),
            "PROBE_UP should transition to PROBE_DOWN on the plateau"
        );
    }

    /// A.6: Exiting PROBE_UP on loss when application-limited.
    /// equivalent to BBRHandleInflightTooHigh:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-1>
    ///
    /// NOTE: the loss-driven PROBE_UP exit runs through `handle_inflight_too_high`
    /// (BBRHandleInflightTooHigh), reached per-lost-packet from
    /// `process_lost_packet`, NOT through `maybe_go_down` (BBRIsTimeToGoDown).
    /// BBRIsTimeToGoDown only inspects the cwnd-limited/plateau signals
    /// (`full_bw_now`) and never the loss rate, so high loss cannot trigger it;
    /// the plateau path (A.5) is what BBRIsTimeToGoDown covers. This test drives
    /// the code path that ends PROBE_UP on excess loss.
    ///
    /// Same simulator as A.1/A.3/A.5, in two phases:
    ///  1. Not app-limited, no loss, full-cwnd (identical to A.5) until the flow
    ///     cycles STARTUP -> DRAIN -> PROBE_BW -> PROBE_UP.
    ///  2. Once PROBE_UP is entered, the app is throttled to a small fixed window
    ///     (`APP_WINDOW`, well below cwnd) so every fresh sample is app-limited,
    ///     and 1-in-`LOSS_PERIOD` packets are dropped -> a per-round loss rate
    ///     (4%) above `BBR.LossThresh` (2%).
    ///
    /// In PROBE_UP `bw_probe_samples` is true, so each lost packet is fed through
    /// `process_lost_packet`; `is_inflight_too_high()` sees the loss exceed
    /// `LOSS_THRESH * tx_in_flight` and calls `handle_inflight_too_high`. Because
    /// the deciding sample is app-limited, the `!is_app_limited` guard in
    /// `handle_inflight_too_high` skips the `inflight_longterm` reduction (an
    /// app-limited loss sample is not trusted to lower the long-term model), yet
    /// the `state == PROBE_UP` branch still runs `start_probe_bw_down`
    /// unconditionally.
    ///
    /// Asserts that, purely from loss, the flow transitions PROBE_UP ->
    /// PROBE_DOWN with the deciding sample flagged app-limited, that the plateau
    /// path did NOT drive it (`full_bw_now` stays false, blocked by the
    /// app-limited short-circuit in `check_full_bw_reached`), and that
    /// `inflight_longterm` is updated appropriately for an app-limited sample,
    /// i.e. left unchanged across the transition rather than lowered.
    #[test]
    fn probe_bw_exits_probe_up_to_probe_down_on_loss_when_app_limited() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.3/A.5
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// application window once PROBE_UP is reached: bytes the app keeps
        /// outstanding. Well below the PROBE_UP cwnd (~2*BDP, ~1000 packets here)
        /// so the sender is app-limited (never cwnd-limited), keeping every sample
        /// app-limited and isolating the loss path. Matches A.2's window.
        const APP_WINDOW: u64 = 200 * MSS;
        /// drop 1 in every `LOSS_PERIOD` packets -> 4% loss, above `LOSS_THRESH`
        /// (2%), spread evenly so each round trip carries loss over its full
        /// sequence range.
        const LOSS_PERIOD: u64 = 25;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // A.6 specifies the draft's raw 2% objective. The MPTUNNEL production profile applies
        // a separate sender-local loss allowance and is covered by dedicated composition tests.
        let mut bbr = Bbr3::new(Arc::new(draft_bbr3_config()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
            lost: bool,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Phase 2 begins once PROBE_UP is reached: from then the app is limited
        // to APP_WINDOW and packets are dropped at the LOSS_PERIOD rate.
        let mut app_limited_phase = false;
        let mut reached_probe_up = false;
        // Captured on the loss-driven PROBE_UP -> PROBE_DOWN edge:
        // (inflight_longterm before/after the deciding loss, whether the deciding
        // sample was app-limited, full_bw_now at the edge).
        let mut go_down: Option<(u64, u64, bool, bool)> = None;

        for _ in 0..1_000_000 {
            let cwnd = bbr.window();
            let window_cap = if app_limited_phase {
                APP_WINDOW.min(cwnd)
            } else {
                cwnd
            };
            let can_send = inflight + MSS <= window_cap;
            let next_ack = flight.front().map(|p| p.ack_ns);

            // Send whenever the window allows and a paced send is due no later
            // than the next ack; otherwise process an ack. In the app-limited
            // phase the small window is the binding limit, not cwnd.
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;
                // Only drop packets once app-limited (phase 2); phase 1 is loss
                // free so the flow reaches PROBE_UP exactly as in A.5.
                let lost = app_limited_phase && pn % LOSS_PERIOD == LOSS_PERIOD - 1;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                    lost,
                });

                if app_limited_phase {
                    // Emulate MarkConnectionAppLimited so the next packet is stamped
                    // app-limited at send time. Same shape as A.2.
                    bbr.app_limited = Ord::max(bbr.delivered + bbr.inflight, 1);
                }

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                if p.lost {
                    // Capture the loss-driven PROBE_UP -> PROBE_DOWN edge. The
                    // transition happens inside on_packet_lost (via
                    // handle_inflight_too_high), never on an ack, so any Up->Down
                    // move seen here is attributable to this loss.
                    let before_ilt = bbr.inflight_longterm;
                    let was_up = bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up);
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                    if was_up && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Down) {
                        let app_lim = bbr.rs.is_some_and(|rs| rs.is_app_limited);
                        go_down =
                            Some((before_ilt, bbr.inflight_longterm, app_lim, bbr.full_bw_now));
                        break;
                    }
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        app_limited_phase,
                        &rtt_est,
                    );
                    bbr.on_end_acks(
                        at(now_ns),
                        inflight,
                        app_limited_phase,
                        Some(p.pn),
                        SpaceId::Data,
                    );

                    // Flip to the application-limited, lossy phase the moment
                    // PROBE_BW is entered, so that by the time the cycle reaches
                    // PROBE_UP the pipe has already drained to APP_WINDOW and
                    // every in-flight sample is app-limited (the plateau path
                    // cannot fire on stale non-app-limited samples).
                    if !app_limited_phase && matches!(bbr.state, BbrState::ProbeBw(_)) {
                        app_limited_phase = true;
                    }
                    if bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                        reached_probe_up = true;
                    }
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // Landed on the loss-driven PROBE_UP -> PROBE_DOWN edge.
        assert!(reached_probe_up, "BBR never reached the PROBE_UP phase");
        let (before_ilt, after_ilt, app_lim, full_bw_now) =
            go_down.expect("BBR never left PROBE_UP on loss");

        // The deciding loss sample was application-limited.
        assert!(
            app_lim,
            "deciding loss sample should be application-limited"
        );
        // Loss, not the plateau path, drove the exit: check_full_bw_reached bails
        // on app-limited samples, so full_bw_now (BBRIsTimeToGoDown's plateau
        // signal) never got set.
        assert!(
            !full_bw_now,
            "expected loss-driven exit, but the plateau signal full_bw_now was set"
        );
        // Updated appropriately for an app-limited sample: handle_inflight_too_high
        // skips the reduction (the !is_app_limited guard), so inflight_longterm is
        // left unchanged across the transition rather than lowered toward
        // max(tx_in_flight, target_inflight * BETA). A non-app-limited loss would
        // instead set it here.
        assert_eq!(
            before_ilt, after_ilt,
            "inflight_longterm should be unchanged on an app-limited loss exit"
        );
    }

    /// A.7: Never exiting STARTUP when application-limited with no loss.
    ///
    /// The negative counterpart to A.1 (plateau exit) and A.2 (loss exit): with
    /// neither signal present, STARTUP must persist. STARTUP leaves for DRAIN only
    /// via `check_startup_done`, which requires `full_bw_reached`
    /// (`self.state == Startup && self.full_bw_reached` -> `enter_drain`), plus the
    /// high-loss escape in `check_startup_high_loss`. When every round is
    /// app-limited, `check_full_bw_reached` bails on the `is_app_limited` guard, so
    /// `full_bw_now`/`full_bw_reached` are never set; with zero loss the high-loss
    /// escape never fires either. Both STARTUP -> DRAIN triggers are closed.
    ///
    /// The one state change that still occurs is the scheduled min-RTT refresh:
    /// with a constant RTT the min-RTT filter expires every `probe_rtt_interval`
    /// (5s) and `check_probe_rtt` moves STARTUP -> PROBE_RTT. This is orthogonal to
    /// the app-limited/loss exits A.7 concerns, and because `full_bw_reached` is
    /// still false, `exit_probe_rtt` routes back to STARTUP (`enter_startup`)
    /// rather than on to PROBE_BW. So the flow oscillates STARTUP <-> PROBE_RTT and
    /// never advances past STARTUP, i.e. it stays in STARTUP indefinitely.
    ///
    /// Same infinite-buffer simulator as A.1/A.2, but the app is limited to a
    /// small fixed window (`APP_WINDOW`, well below cwnd) from the first packet so
    /// every sample is app-limited, and no packet is ever dropped.
    ///
    /// Runs long enough (`ROUNDS_TO_OBSERVE`, several `probe_rtt_interval`s) to
    /// cover multiple PROBE_RTT interludes, and asserts that: the flow only ever
    /// occupies STARTUP or PROBE_RTT (never DRAIN/PROBE_BW), at least one
    /// PROBE_RTT interlude was exercised and returned to STARTUP, every observed
    /// sample was application-limited, `full_bw_reached`/`full_bw_now` were never
    /// set, and `full_bw_count` never reached `MAX_FULL_BW_COUNT`.
    #[test]
    fn startup_never_exits_when_app_limited_without_loss() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.2
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// bytes the app keeps outstanding, from the first packet on. Well below
        /// cwnd (initial cwnd ~109*MSS, and the app-limited delivery rate keeps
        /// cwnd = cwnd_gain*bdp ~= 2.77*APP_WINDOW thereafter) so the sender is
        /// app-limited, never cwnd-limited. Comfortably above `min_pipe_cwnd`
        /// (4*MSS).
        const APP_WINDOW: u64 = 20 * MSS;
        /// rounds to observe before declaring "indefinitely". Each round is ~1 RTT
        /// (100ms), so this spans ~16s (several `probe_rtt_interval`s of 5s) and
        /// covers multiple STARTUP <-> PROBE_RTT oscillations.
        const ROUNDS_TO_OBSERVE: u64 = 160;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Drive the production default configuration.
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        // From 1: `C.app_limited` uses 0 to mean "not app-limited", so packet number 0 could
        // never be stamped app-limited and would break the premise below.
        let mut pn: u64 = 1;

        // Signals gathered over the run; every assertion is checked after the loop.
        // The set of states ever visited (must stay within {Startup, ProbeRtt}).
        let mut saw_probe_rtt = false;
        // A PROBE_RTT interlude was seen and the flow subsequently returned to
        // STARTUP: proof exit_probe_rtt routed back to STARTUP, not on to
        // PROBE_BW.
        let mut returned_to_startup = false;
        // Set true the moment any forbidden (past-STARTUP) state is entered.
        let mut advanced_past_startup: Option<BbrState> = None;
        // Whether every ack we processed carried an application-limited sample.
        let mut all_samples_app_limited = true;
        let mut samples_seen: u64 = 0;
        // Highest full_bw_count / whether full_bw_now/full_bw_reached ever set.
        let mut max_full_bw_count: u64 = 0;
        let mut full_bw_now_ever = false;
        let mut full_bw_reached_ever = false;

        for _ in 0..1_000_000 {
            let cwnd = bbr.window();
            // The app never wants more than APP_WINDOW outstanding.
            let window_cap = APP_WINDOW.min(cwnd);
            let can_send = inflight + MSS <= window_cap;
            let next_ack = flight.front().map(|p| p.ack_ns);

            // Send whenever the small app window allows and a paced send is due no
            // later than the next ack; otherwise process an ack. The app window is
            // always the binding limit, not cwnd.
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW (infinite buffer, no
                // loss)
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                // Emulate MarkConnectionAppLimited before the send, so this packet is
                // stamped app-limited at send time: the app is limited from the very
                // first packet on. Same shape as A.2/A.6.
                bbr.app_limited = Ord::max(bbr.delivered + bbr.inflight, 1);

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                bbr.on_ack(
                    at(now_ns),
                    at(p.send_ns),
                    MSS,
                    p.pn,
                    SpaceId::Data,
                    true,
                    &rtt_est,
                );
                bbr.on_end_acks(at(now_ns), inflight, true, Some(p.pn), SpaceId::Data);

                // Record the sample's app-limited flag, but only for STARTUP
                // rounds: PROBE_RTT deliberately clamps cwnd to min_pipe_cwnd
                // (below APP_WINDOW), so its samples are cwnd-limited by design and
                // are not part of the app-limited premise.
                if let Some(rs) = bbr.rs {
                    if bbr.state == BbrState::Startup {
                        samples_seen += 1;
                        all_samples_app_limited &= rs.is_app_limited;
                    }
                }
                max_full_bw_count = max_full_bw_count.max(bbr.full_bw_count);
                full_bw_now_ever |= bbr.full_bw_now;
                full_bw_reached_ever |= bbr.full_bw_reached;

                match bbr.state {
                    BbrState::Startup => {
                        // Returning to STARTUP after a PROBE_RTT interlude confirms
                        // exit_probe_rtt routed back here (full_bw_reached false).
                        if saw_probe_rtt {
                            returned_to_startup = true;
                        }
                    }
                    BbrState::ProbeRtt => {
                        saw_probe_rtt = true;
                    }
                    // Any of these means STARTUP was actually left for the next
                    // phase: the failure A.7 guards against.
                    other => {
                        advanced_past_startup.get_or_insert(other);
                    }
                }

                if advanced_past_startup.is_some() || bbr.round_count >= ROUNDS_TO_OBSERVE {
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // Never advanced past STARTUP: only STARTUP and the scheduled PROBE_RTT
        // min-RTT refresh were ever entered.
        assert!(
            advanced_past_startup.is_none(),
            "BBR left STARTUP for {:?} while application-limited with no loss",
            advanced_past_startup,
        );
        // The run was long enough to actually exercise the oscillation.
        assert!(
            bbr.round_count >= ROUNDS_TO_OBSERVE,
            "simulation ended early ({} rounds) before observing enough rounds",
            bbr.round_count,
        );
        // The min-RTT refresh fired and returned to STARTUP (not on to PROBE_BW),
        // proving STARTUP is genuinely re-entered rather than merely never left
        // because time stood still.
        assert!(saw_probe_rtt, "expected a scheduled PROBE_RTT interlude");
        assert!(
            returned_to_startup,
            "PROBE_RTT should route back to STARTUP while full_bw_reached is false"
        );
        assert_eq!(
            bbr.state,
            BbrState::Startup,
            "BBR should still be in STARTUP at the end of the run"
        );
        // The premise held: every sample really was application-limited.
        assert!(samples_seen > 0, "no samples were observed");
        assert!(
            all_samples_app_limited,
            "every sample should be application-limited"
        );
        // The plateau path never armed: check_full_bw_reached short-circuits on
        // app-limited samples, so full_bw_reached/full_bw_now stayed false and
        // full_bw_count never reached MAX_FULL_BW_COUNT.
        assert!(
            !full_bw_reached_ever,
            "full_bw_reached must never be set on application-limited samples"
        );
        assert!(
            !full_bw_now_ever,
            "full_bw_now must never be set on application-limited samples"
        );
        assert!(
            max_full_bw_count < MAX_FULL_BW_COUNT,
            "full_bw_count must never reach MAX_FULL_BW_COUNT on application-limited samples (was {max_full_bw_count})"
        );
    }

    /// A.8: Exiting PROBE_DOWN on inflight.
    /// equivalent to BBRIsTimeToCruise:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    ///
    /// Same infinite-buffer simulator as A.5 (constant `BW`, constant `RTT`, no
    /// loss, sender always has data), driven STARTUP -> DRAIN -> PROBE_BW until
    /// PROBE_BW has cycled through PROBE_UP and back into a PROBE_DOWN phase.
    /// PROBE_UP paces at `ProbeBwUpPacingGain` (1.25) and builds a standing queue,
    /// so on the PROBE_UP -> PROBE_DOWN edge `C.inflight` sits well above both
    /// cruise thresholds: a genuine queue to drain (distinct from the first
    /// DRAIN -> PROBE_DOWN entry, where DRAIN has already emptied the pipe).
    ///
    /// In PROBE_DOWN `pacing_gain` is `ProbeDownPacingGain` (0.90), so the sender
    /// paces below the link rate and the standing queue drains at ~0.1*`BW`. Each
    /// ack runs `update_probe_bw_cycle_phase`, whose PROBE_DOWN arm first checks
    /// `maybe_enter_probe_bw_refill` (still false: `bw_probe_wait` is 2-3s and
    /// `rounds_since_bw_probe` was reset at down entry, so neither the elapsed-time
    /// nor the Reno-coexistence trigger fires within the short drain) and then
    /// `maybe_update_budget_and_time_to_cruise` (`BBRIsTimeToCruise`). The latter
    /// returns true only once `C.inflight` has fallen to <= both
    /// `BBRInflightWithHeadroom()` and `BBRInflight(1.0)`, at which point
    /// `start_probe_bw_cruise` moves PROBE_DOWN -> PROBE_CRUISE.
    ///
    /// `update_probe_bw_cycle_phase` reads `self.inflight`, which the previous
    /// `on_end_acks` set from the simulator's `inflight` one tick earlier, so the
    /// deciding value lags the loop's `inflight` by a single MSS: the same lag
    /// A.3's `check_drain_done` relies on. Because the queue only shrinks, the
    /// post-transition `C.inflight` (slightly smaller still) is likewise <= both
    /// thresholds, so the thresholds recomputed right after the edge witness the
    /// same condition that fired it (`start_probe_bw_cruise` touches neither
    /// `max_bw`, `min_rtt`, `inflight_longterm`, nor `C.inflight`).
    ///
    /// Asserts that: the flow entered PROBE_DOWN via PROBE_UP with
    /// `pacing_gain == ProbeDownPacingGain` (0.90) and `C.inflight` above at least
    /// one cruise threshold (a real queue to drain); the flow then transitioned to
    /// PROBE_CRUISE with `pacing_gain` back at `DefaultPacingGain`; and at that
    /// edge `C.inflight` was <= both `BBRInflightWithHeadroom()` and
    /// `BBRInflight(1.0)`.
    #[test]
    fn probe_bw_exits_probe_down_to_probe_cruise_on_inflight() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.3/A.5
        const RTT_NS: u64 = 100_000_000;

        // Drive the production default configuration.
        let mut sim = Sim::new(Bbr3Config::default(), MSS, BW, RTT_NS);
        assert_eq!(sim.bbr.state, BbrState::Startup);

        // Whether the flow has reached the PROBE_UP phase; the PROBE_DOWN we care
        // about is the one PROBE_UP cycles back into (it carries the standing queue
        // PROBE_UP built), not the initial DRAIN -> PROBE_DOWN entry.
        let mut reached_probe_up = false;
        // Captured on the PROBE_UP -> PROBE_DOWN edge: (pacing_gain, C.inflight,
        // BBRInflightWithHeadroom(), BBRInflight(1.0)) at entry, before any drain.
        let mut down_entry: Option<(f64, u64, u64, u64)> = None;
        // Captured on the PROBE_DOWN -> PROBE_CRUISE edge: (pacing_gain,
        // C.inflight, BBRInflightWithHeadroom(), BBRInflight(1.0)).
        let mut cruise_edge: Option<(f64, u64, u64, u64)> = None;

        sim.run(
            1_000_000,
            |_| ControlFlow::Continue(()),
            |bbr, _now_ns, _inflight, _pn| {
                if bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    reached_probe_up = true;
                }

                // Capture the PROBE_UP -> PROBE_DOWN entry (only meaningful once
                // PROBE_UP has actually been entered, and only the first time).
                if reached_probe_up
                    && down_entry.is_none()
                    && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Down)
                {
                    down_entry = Some((
                        bbr.pacing_gain,
                        bbr.inflight,
                        bbr.inflight_with_headroom(),
                        bbr.get_inflight(1.0),
                    ));
                }

                // Capture the PROBE_DOWN -> PROBE_CRUISE edge and stop. Reachable
                // only after the down entry has been recorded.
                if down_entry.is_some() && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Cruise) {
                    cruise_edge = Some((
                        bbr.pacing_gain,
                        bbr.inflight,
                        bbr.inflight_with_headroom(),
                        bbr.get_inflight(1.0),
                    ));
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        );
        let bbr = &mut sim.bbr;

        // Entered PROBE_DOWN via PROBE_UP, pacing at ProbeDownPacingGain (0.90),
        // with a genuine queue still to drain.
        assert!(reached_probe_up, "BBR never reached the PROBE_UP phase");
        let (down_gain, down_inflight, down_headroom, down_inflight_1) =
            down_entry.expect("BBR never entered PROBE_DOWN after PROBE_UP");
        assert_eq!(
            down_gain, bbr.probe_bw_down_pacing_gain,
            "PROBE_DOWN pacing_gain should be ProbeDownPacingGain"
        );
        assert_eq!(
            down_gain, PROBE_BW_DOWN_PACING_GAIN,
            "ProbeDownPacingGain should be 0.90"
        );
        // Standing queue at entry: C.inflight exceeded the binding cruise threshold
        // BBRInflight(1.0), so cruise couldn't fire immediately. (Loss-free here, so
        // inflight_longterm stays u64::MAX and BBRInflightWithHeadroom() never binds; cf. A.9.)
        assert!(
            down_inflight > down_inflight_1,
            "expected a standing queue at PROBE_DOWN entry (inflight {down_inflight} vs \
             inflight(1.0) {down_inflight_1}; headroom {down_headroom} unbounded)"
        );

        // Drained into PROBE_CRUISE.
        let (cruise_gain, cruise_inflight, cruise_headroom, cruise_inflight_1) =
            cruise_edge.expect("PROBE_DOWN never transitioned to PROBE_CRUISE");
        assert_eq!(
            bbr.state,
            BbrState::ProbeBw(ProbeBwSubstate::Cruise),
            "flow should have transitioned to PROBE_CRUISE"
        );
        // Cruise resets pacing_gain to DefaultPacingGain.
        assert_eq!(
            cruise_gain, bbr.default_pacing_gain,
            "PROBE_CRUISE pacing_gain should be DefaultPacingGain"
        );
        // BBRIsTimeToCruise held: C.inflight fell to <= BBRInflight(1.0), the binding
        // threshold. The queue only shrinks, so the post-edge recompute still holds.
        // (Headroom is unbounded here, inflight_longterm == u64::MAX, so it never binds; cf. A.9.)
        assert!(
            cruise_inflight <= cruise_inflight_1,
            "at PROBE_CRUISE, inflight ({cruise_inflight}) should be <= BBRInflight(1.0) \
             ({cruise_inflight_1}); headroom {cruise_headroom} unbounded"
        );
    }

    /// A.9: Exiting PROBE_DOWN after max time, direct to PROBE_REFILL, bypassing
    /// PROBE_CRUISE.
    /// equivalent to BBRIsTimeToProbeBW:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.5.3-6>
    ///
    /// Drives the same single-bottleneck simulator as A.8 through
    /// STARTUP -> DRAIN -> PROBE_BW and on into the PROBE_DOWN that PROBE_UP cycles
    /// back into (carrying the standing queue PROBE_UP built), breaking on that
    /// PROBE_UP -> PROBE_DOWN edge while `C.inflight` is still well above the cruise
    /// threshold `BBRInflight(1.0)` (~BDP). That standing queue is exactly the state
    /// A.9 constructs by "decreasing available bandwidth 10% on entering PROBE_DOWN so
    /// C.inflight never drops below the cruise threshold". (In this loss-free single
    /// flow `inflight_longterm` stays at its `u64::MAX` init, so
    /// `BBRInflightWithHeadroom()` is unbounded and `BBRInflight(1.0)` is the only
    /// binding cruise threshold.)
    ///
    /// From that state it isolates the elapsed-time exit: it refreshes
    /// `probe_rtt_min_stamp` so the periodic min-RTT re-probe (PROBE_RTT, cf. A.10)
    /// cannot preempt, advances `now` just past `cycle_stamp + bw_probe_wait`, and
    /// drives `update_probe_bw_cycle_phase`. Because that function checks
    /// `BBRIsTimeToProbeBW` (the timer) *before* `BBRIsTimeToCruise`, and `C.inflight`
    /// is above the cruise threshold, the flow moves in a single cycle step DIRECTLY
    /// from PROBE_DOWN to PROBE_REFILL, bypassing PROBE_CRUISE. The Reno-coexistence
    /// disjunct is not the trigger: `rounds_since_bw_probe` was reset at down entry and
    /// stays below the `min(target_inflight() / SMSS, reno_rounds_bound)` threshold.
    ///
    /// Asserts that: the flow entered PROBE_DOWN via PROBE_UP with
    /// `pacing_gain == ProbeDownPacingGain` (0.90); at the exit `C.inflight` was above
    /// `BBRInflight(1.0)` so cruise was not an available exit; the single cycle step
    /// took PROBE_DOWN straight to PROBE_REFILL (no intervening PROBE_CRUISE); and
    /// PROBE_REFILL reset `pacing_gain` to `DefaultPacingGain`.
    #[test]
    fn probe_bw_exits_probe_down_to_probe_refill_on_max_time() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.3/A.5/A.8
        const RTT_NS: u64 = 100_000_000;

        // Drive the production default configuration with a fixed probe RNG seed so
        // bw_probe_wait is deterministic; its exact value does not matter here since
        // the deadline is computed from it below.
        let config = Bbr3Config {
            probe_rng_seed: Some([6; 16]),
            ..Bbr3Config::default()
        };
        let mut sim = Sim::new(config, MSS, BW, RTT_NS);
        assert_eq!(sim.bbr.state, BbrState::Startup);

        // Whether the flow has reached the PROBE_UP phase; the PROBE_DOWN we care
        // about is the one PROBE_UP cycles back into (it carries the standing queue),
        // not the initial DRAIN -> PROBE_DOWN entry.
        let mut reached_probe_up = false;
        // pacing_gain captured on the PROBE_UP -> PROBE_DOWN edge; also the break
        // signal (Some once we have landed in the PROBE_DOWN we care about).
        let mut down_gain: Option<f64> = None;
        // Deadline after which BBRIsTimeToProbeBW's elapsed-time trigger fires:
        // cycle_stamp + bw_probe_wait, in simulator nanoseconds.
        let mut probe_deadline_ns: u64 = 0;

        sim.run(
            1_000_000,
            |_| ControlFlow::Continue(()),
            |bbr, now_ns, _inflight, _pn| {
                if bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    reached_probe_up = true;
                }

                // Break on the PROBE_UP -> PROBE_DOWN edge (only once PROBE_UP has been
                // entered, so not the initial DRAIN -> PROBE_DOWN entry). At this point
                // the queue PROBE_UP built is still standing, so C.inflight is above the
                // cruise threshold. Capture the pacing gain and the bw_probe_wait
                // deadline stamped by start_probe_bw_down (cycle_stamp == at(now_ns)).
                if reached_probe_up && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Down) {
                    down_gain = Some(bbr.pacing_gain);
                    probe_deadline_ns = now_ns + bbr.bw_probe_wait.as_nanos() as u64;
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
        );

        // Entered PROBE_DOWN via PROBE_UP, pacing at ProbeDownPacingGain (0.90).
        assert!(reached_probe_up, "BBR never reached the PROBE_UP phase");
        let down_gain = down_gain.expect("BBR never entered PROBE_DOWN after PROBE_UP");
        // Instant for the elapsed-time fire, computed before borrowing bbr below.
        let fire_at = sim.at(probe_deadline_ns + 1);
        let bbr = &mut sim.bbr;
        assert_eq!(
            down_gain, bbr.probe_bw_down_pacing_gain,
            "PROBE_DOWN pacing_gain should be ProbeDownPacingGain"
        );
        assert_eq!(
            down_gain, PROBE_BW_DOWN_PACING_GAIN,
            "ProbeDownPacingGain should be 0.90"
        );

        // The standing PROBE_UP queue keeps C.inflight above the cruise threshold
        // BBRInflight(1.0), so BBRIsTimeToCruise is false and PROBE_CRUISE is not an
        // available exit: the state A.9 sets up by decreasing bandwidth 10% on
        // PROBE_DOWN entry so inflight never drops below the threshold.
        let cruise_threshold = bbr.get_inflight(1.0);
        assert!(
            bbr.inflight > cruise_threshold,
            "C.inflight ({}) should be above the cruise threshold BBRInflight(1.0) ({cruise_threshold})",
            bbr.inflight
        );
        assert_eq!(bbr.state, BbrState::ProbeBw(ProbeBwSubstate::Down));

        // The Reno-coexistence disjunct is not the trigger either: this link's TargetInflight()
        // is ~1000 packets, so the round bound is T_reno_bound and rounds_since_bw_probe, reset
        // at PROBE_DOWN entry, is far below it. The elapsed-time exit is left as the only one.
        assert!(
            !bbr.is_reno_coexistence_probe_time(),
            "rounds_since_bw_probe ({}) should be below the Reno-coexistence bound ({})",
            bbr.rounds_since_bw_probe,
            bbr.reno_rounds_bound
        );

        // Isolate the elapsed-time exit. Refresh probe_rtt_min_stamp so the periodic
        // min-RTT re-probe (PROBE_RTT, cf. A.10) cannot preempt, then advance now just
        // past cycle_stamp + bw_probe_wait (has_elapsed_in_phase is a strict `>`) and
        // drive one cycle-phase step.
        bbr.probe_rtt_min_stamp = Some(fire_at);
        bbr.update_probe_bw_cycle_phase(fire_at);

        // A single cycle step took PROBE_DOWN straight to PROBE_REFILL, bypassing
        // PROBE_CRUISE, because update_probe_bw_cycle_phase checks BBRIsTimeToProbeBW
        // (the timer) before BBRIsTimeToCruise. Refill resets pacing_gain to
        // DefaultPacingGain.
        assert_eq!(
            bbr.state,
            BbrState::ProbeBw(ProbeBwSubstate::Refill),
            "PROBE_DOWN should transition directly to PROBE_REFILL"
        );
        assert_eq!(
            bbr.pacing_gain, bbr.default_pacing_gain,
            "PROBE_REFILL pacing_gain should be DefaultPacingGain"
        );
    }

    /// A.10: Entering and exiting PROBE_RTT.
    /// equivalent to BBRCheckProbeRTT / BBRHandleProbeRTT / BBRExitProbeRTT:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4.3>
    ///
    /// Same infinite-buffer FIFO simulator as A.1/A.8 (constant link rate,
    /// constant propagation delay), driven STARTUP -> DRAIN -> PROBE_BW and then
    /// left to run for more than `BBR.ProbeRTTInterval` (5 s). This is the
    /// periodic min-RTT re-probe: once `BBR.probe_rtt_min_delay` has not been
    /// lowered for a full ProbeRTTInterval, `update_min_rtt` flips
    /// `BBR.probe_rtt_expired` true and `check_probe_rtt` enters PROBE_RTT.
    ///
    /// Why `probe_rtt_min_delay` stays put for the whole 5 s: with a constant link
    /// rate and propagation delay, the smallest achievable RTT is the fixed floor
    /// `FWD + service + RET`, hit whenever the bottleneck queue is empty (every
    /// PROBE_DOWN drains to it). `update_min_rtt` only refreshes
    /// `probe_rtt_min_stamp` on a *strictly* lower sample (`rtt < probe_rtt_min_delay`),
    /// so repeated floor-equal samples never move the stamp. The first ack stamps the
    /// floor (~t=100 ms via the `probe_rtt_expired`-on-None branch); nothing beats it
    /// afterward, so the stamp is frozen and expiry fires ~5 s later, comfortably
    /// after STARTUP/DRAIN have handed off to PROBE_BW with `full_bw_reached` true.
    ///
    /// On entry `check_probe_rtt` calls `enter_probe_rtt` (state -> ProbeRtt,
    /// `cwnd_gain` -> `ProbeRTTCwndGain` = 0.5), saves the cwnd, clears
    /// `probe_rtt_done_stamp`, and starts a round. `bound_cwnd_for_probe_rtt` then
    /// caps `C.cwnd` at `BBRProbeRTTCwnd` (~0.5·BDP), so the sender stalls until
    /// `C.inflight` drains below that cap. When it does, `handle_probe_rtt` stamps
    /// `probe_rtt_done_stamp = now + ProbeRTTDuration` (200 ms) and starts a fresh
    /// round; PROBE_RTT then holds until *both* one packet-timed round has elapsed
    /// (`probe_rtt_round_done`) *and* `now > probe_rtt_done_stamp`. `check_probe_rtt_done`
    /// then restores the cwnd and calls `exit_probe_rtt`, which (because
    /// `full_bw_reached` is true) runs `start_probe_bw_down` then
    /// `start_probe_bw_cruise`, landing back in PROBE_BW (Cruise) and lifting the
    /// cwnd cap so the sender resumes.
    ///
    /// Asserts that: the flow reached PROBE_BW with `full_bw_reached` true before any
    /// PROBE_RTT entry; PROBE_RTT was entered only after ProbeRTTInterval (5 s) had
    /// elapsed, with `cwnd_gain == ProbeRTTCwndGain` (0.5); the exit came at least
    /// ProbeRTTDuration (200 ms) *and* one round after `probe_rtt_done_stamp` was
    /// armed; and the flow transitioned back to PROBE_BW (Cruise) with
    /// `full_bw_reached` still true and resumed sending.
    #[test]
    fn probe_bw_enters_and_exits_probe_rtt() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.8
        const RTT_NS: u64 = 100_000_000;

        // Held constant (no queue-shaping hacks) so the min RTT floor is deterministic.
        let mut sim = Sim::new(Bbr3Config::default(), MSS, BW, RTT_NS);
        assert_eq!(sim.bbr.state, BbrState::Startup);

        // Whether the flow reached PROBE_BW with full_bw_reached before PROBE_RTT.
        let mut reached_probe_bw = false;
        // Captured on the first transition into PROBE_RTT: (now_ns, cwnd_gain, round).
        let mut probe_rtt_entry: Option<(u64, f64, u64)> = None;
        // Captured when probe_rtt_done_stamp is first armed inside PROBE_RTT (i.e.
        // once C.inflight has drained below the ProbeRTT cwnd cap): (now_ns, round).
        let mut done_armed: Option<(u64, u64)> = None;
        // Captured on the PROBE_RTT -> PROBE_BW exit edge:
        // (now_ns, state, round, full_bw_reached).
        let mut probe_rtt_exit: Option<(u64, BbrState, u64, bool)> = None;
        // Whether the exit has happened (shared with the send hook via a Cell so
        // both closures can read it without aliasing probe_rtt_exit).
        let exited = Cell::new(false);
        // Sends observed after the exit, proving the flow resumed transmitting.
        let mut sends_after_exit: u64 = 0;

        sim.run(
            2_000_000,
            |_bbr| {
                if exited.get() {
                    sends_after_exit += 1;
                }
                // Stop a few sends after the exit, enough to prove sending resumed.
                if sends_after_exit >= 3 {
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            },
            |bbr, now_ns, _inflight, _pn| {
                // Note the first time PROBE_BW is reached with the bandwidth model
                // considered full: the precondition for PROBE_RTT's full_bw exit.
                if !reached_probe_bw
                    && bbr.full_bw_reached
                    && matches!(bbr.state, BbrState::ProbeBw(_))
                {
                    reached_probe_bw = true;
                }

                // Entry edge into PROBE_RTT: the periodic min-RTT re-probe we care
                // about, i.e. the one after PROBE_BW. (A transient PROBE_RTT also
                // fires on the very first ack, because probe_rtt_min_stamp starts
                // unset so probe_rtt_expired is true at t=0; that one happens during
                // STARTUP, exits straight back to STARTUP via !full_bw_reached, and
                // is filtered out by the reached_probe_bw guard.)
                if reached_probe_bw && probe_rtt_entry.is_none() && bbr.state == BbrState::ProbeRtt
                {
                    probe_rtt_entry = Some((now_ns, bbr.cwnd_gain, bbr.round_count));
                }

                // The moment probe_rtt_done_stamp is armed: C.inflight has drained
                // below the ProbeRTT cwnd cap and the ProbeRTTDuration clock starts.
                if probe_rtt_entry.is_some()
                    && done_armed.is_none()
                    && bbr.state == BbrState::ProbeRtt
                    && bbr.probe_rtt_done_stamp.is_some()
                {
                    done_armed = Some((now_ns, bbr.round_count));
                }

                // Exit edge: PROBE_RTT -> PROBE_BW.
                if probe_rtt_entry.is_some()
                    && probe_rtt_exit.is_none()
                    && matches!(bbr.state, BbrState::ProbeBw(_))
                {
                    probe_rtt_exit =
                        Some((now_ns, bbr.state, bbr.round_count, bbr.full_bw_reached));
                    exited.set(true);
                }
                ControlFlow::Continue(())
            },
        );
        let bbr = &sim.bbr;

        // Reached PROBE_BW with a full bandwidth model before probing RTT.
        assert!(
            reached_probe_bw,
            "BBR never reached PROBE_BW with full_bw_reached before PROBE_RTT"
        );

        // Entered PROBE_RTT, and only after ProbeRTTInterval (5 s) elapsed with
        // probe_rtt_min_delay never lowered.
        let (entry_ns, entry_cwnd_gain, entry_round) =
            probe_rtt_entry.expect("BBR never entered PROBE_RTT");
        assert!(
            entry_ns >= PROBE_RTT_INTERVAL_SEC * 1_000_000_000,
            "PROBE_RTT entered before ProbeRTTInterval elapsed \
             (entry {entry_ns} ns vs interval {}s)",
            PROBE_RTT_INTERVAL_SEC
        );
        // cwnd_gain was set to ProbeRTTCwndGain (0.5) on entry.
        assert_eq!(
            entry_cwnd_gain, bbr.probe_rtt_cwnd_gain,
            "PROBE_RTT cwnd_gain should be ProbeRTTCwndGain"
        );
        assert_eq!(
            entry_cwnd_gain, PROBE_RTT_CWND_GAIN,
            "ProbeRTTCwndGain should be 0.5"
        );

        // The ProbeRTTDuration clock was armed once inflight drained below the cap.
        let (done_ns, done_round) = done_armed.expect("PROBE_RTT never armed probe_rtt_done_stamp");

        // Exited PROBE_RTT back to PROBE_BW (Cruise), full_bw_reached still true.
        let (exit_ns, exit_state, exit_round, exit_full_bw) =
            probe_rtt_exit.expect("BBR never exited PROBE_RTT");
        assert_eq!(
            exit_state,
            BbrState::ProbeBw(ProbeBwSubstate::Cruise),
            "PROBE_RTT should exit to PROBE_BW (Cruise) when full_bw_reached"
        );
        assert!(
            exit_full_bw,
            "full_bw_reached should remain true across the PROBE_RTT exit"
        );

        // Held for at least ProbeRTTDuration (200 ms) after the clock was armed
        // (check_probe_rtt_done uses a strict `now > probe_rtt_done_stamp`).
        assert!(
            exit_ns - done_ns >= PROBE_RTT_DURATION_MS * 1_000_000,
            "PROBE_RTT exited before ProbeRTTDuration elapsed \
             (held {} ns vs duration {} ms)",
            exit_ns - done_ns,
            PROBE_RTT_DURATION_MS
        );
        // ...and for at least one packet-timed round after arming.
        assert!(
            exit_round > done_round,
            "PROBE_RTT should hold at least one round after arming \
             (arm round {done_round} vs exit round {exit_round})"
        );
        // Sanity: entry preceded the exit.
        assert!(exit_round >= entry_round && exit_ns > entry_ns);

        // The flow resumed sending after exiting PROBE_RTT (cwnd cap lifted).
        assert!(
            sends_after_exit > 0,
            "flow did not resume sending after exiting PROBE_RTT"
        );
    }

    /// A.11: Skipping PROBE_RTT due to application-limited (restart-from-idle) sending.
    /// equivalent to BBRHandleRestartFromIdle / BBRCheckProbeRTT:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.4.1>
    ///
    /// Same infinite-buffer FIFO simulator as A.10 (constant link rate, constant
    /// propagation delay), driven STARTUP -> DRAIN -> PROBE_BW. Then the
    /// application stops offering data: every in-flight packet is acked with no new
    /// sends, so `C.inflight` drains to 0 and the connection goes idle. Virtual time is
    /// then advanced past `BBR.ProbeRTTInterval` (5 s) with nothing in flight, long
    /// enough that the periodic min-RTT re-probe is due (`probe_rtt_expired` becomes
    /// true on the next `update_min_rtt`), exactly the condition that drove the PROBE_RTT
    /// entry in A.10.
    ///
    /// The difference here is the idle gap. When the application resumes and sends the
    /// first packet, `on_packet_sent` calls `handle_restart_from_idle`: because
    /// `C.inflight` was 0 and the connection is application-limited (`C.app_limited != 0`),
    /// it sets `BBR.idle_restart = true`. On the resulting ack, `check_probe_rtt` sees
    /// `probe_rtt_expired` true but refuses to `enter_probe_rtt` because of the
    /// `!idle_restart` guard: an idle period is itself deemed a sufficient drain of the
    /// bottleneck queue, so a formal PROBE_RTT is unnecessary. `idle_restart` is then
    /// cleared once a delivering ack arrives, and the refreshed `probe_rtt_min_stamp`
    /// keeps expiry from re-firing on the following acks.
    ///
    /// Asserts that: the flow reached PROBE_BW with `full_bw_reached` and then drained to
    /// idle (`C.inflight == 0`) while still in PROBE_BW; more than ProbeRTTInterval (5 s)
    /// elapsed during the idle gap; the first send after idle set `BBR.idle_restart`; and
    /// although the min-RTT re-probe was due at that point (`probe_rtt_expired` true), the
    /// connection never entered PROBE_RTT over the subsequent rounds.
    #[test]
    fn probe_bw_skips_probe_rtt_on_restart_from_idle() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.10
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;

        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Phase 1: drive STARTUP -> DRAIN -> PROBE_BW, stopping as soon as the flow is in
        // PROBE_BW with the bandwidth model considered full. The application then stops.
        let mut reached_probe_bw = false;
        for _ in 0..2_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            let next_ack = flight.front().map(|p| p.ack_ns);
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                bbr.on_ack(
                    at(now_ns),
                    at(p.send_ns),
                    MSS,
                    p.pn,
                    SpaceId::Data,
                    false,
                    &rtt_est,
                );
                bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);

                if bbr.full_bw_reached && matches!(bbr.state, BbrState::ProbeBw(_)) {
                    reached_probe_bw = true;
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }
        assert!(
            reached_probe_bw,
            "BBR never reached PROBE_BW with full_bw_reached"
        );

        // Phase 2: the application pauses. Ack every remaining in-flight packet without
        // sending anything new, so the connection goes fully idle (C.inflight == 0).
        while let Some(p) = flight.pop_front() {
            now_ns = now_ns.max(p.ack_ns);
            inflight -= MSS;
            rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
            bbr.on_ack(
                at(now_ns),
                at(p.send_ns),
                MSS,
                p.pn,
                SpaceId::Data,
                false,
                &rtt_est,
            );
            bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
        }
        assert_eq!(
            inflight, 0,
            "harness should have drained all in-flight data"
        );
        assert_eq!(
            bbr.inflight, 0,
            "C.inflight should be 0 once the app goes idle"
        );
        assert!(
            matches!(bbr.state, BbrState::ProbeBw(_)),
            "flow should still be in PROBE_BW when it goes idle, got {:?}",
            bbr.state
        );
        let idle_start_ns = now_ns;

        // Phase 3: stay idle past BBR.ProbeRTTInterval (5 s), so the periodic min-RTT
        // re-probe becomes due. Nothing is in flight, so no BBR callbacks fire; time just
        // advances. With no data to send during the gap, the connection is app-limited.
        now_ns = idle_start_ns + PROBE_RTT_INTERVAL_SEC * 1_000_000_000 + 2 * RTT_NS;
        bbr.app_limited = Ord::max(bbr.delivered + bbr.inflight, 1);
        assert!(
            now_ns - idle_start_ns >= PROBE_RTT_INTERVAL_SEC * 1_000_000_000,
            "idle gap must exceed ProbeRTTInterval (5 s)"
        );

        // Phase 4: the application resumes and sends one packet. handle_restart_from_idle
        // runs on this transmit and must set BBR.idle_restart because C.inflight was 0 and
        // the connection is app-limited.
        let resume_pn = pn;
        {
            let send_ns = now_ns;
            let arrival = send_ns + FWD_NS;
            let service_start = arrival.max(btl_free_ns);
            let finish = service_start + btl_service_ns;
            btl_free_ns = finish;
            let ack_ns = finish + RET_NS;

            bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
            inflight += MSS;
            flight.push_back(InFlight {
                pn,
                send_ns,
                ack_ns,
            });
            next_send_ns = now_ns;
            pn += 1;
        }
        assert!(
            bbr.idle_restart,
            "handle_restart_from_idle should set BBR.idle_restart on the first send \
             after an idle, app-limited period"
        );

        // Phase 5: keep sending/acking. On the resume packet's ack the min-RTT re-probe is
        // due (probe_rtt_expired true), yet PROBE_RTT must be skipped because idle_restart
        // is set. Run enough rounds to prove it stays skipped.
        let mut probe_rtt_expired_at_resume: Option<bool> = None;
        let mut entered_probe_rtt = false;
        let mut acks_after_resume: u64 = 0;
        for _ in 0..2_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            let next_ack = flight.front().map(|p| p.ack_ns);
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                bbr.on_ack(
                    at(now_ns),
                    at(p.send_ns),
                    MSS,
                    p.pn,
                    SpaceId::Data,
                    false,
                    &rtt_est,
                );
                bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);

                if p.pn == resume_pn {
                    // Snapshot right after the restarting packet's ack: the re-probe was
                    // due (probe_rtt_expired) so only idle_restart could suppress entry.
                    probe_rtt_expired_at_resume = Some(bbr.probe_rtt_expired);
                }
                acks_after_resume += 1;

                if bbr.state == BbrState::ProbeRtt {
                    entered_probe_rtt = true;
                    break;
                }
                if acks_after_resume >= 40 {
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // The min-RTT re-probe was due at resume (the same trigger that entered
        // PROBE_RTT in A.10), so idle_restart is the only thing that could suppress entry.
        assert_eq!(
            probe_rtt_expired_at_resume,
            Some(true),
            "probe_rtt_expired should be true at resume (5 s elapsed), making the \
             PROBE_RTT skip attributable to idle_restart"
        );
        // The connection skipped PROBE_RTT: idleness was a sufficient queue drain.
        assert!(
            !entered_probe_rtt,
            "connection must skip PROBE_RTT after restarting from idle (idle_restart set)"
        );
    }

    #[test]
    fn startup_extra_acked_retains_peak_for_exactly_one_evidence_round() {
        let now = Instant::now();
        let smss = BASE_DATAGRAM_SIZE;
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), smss as u16);
        bbr.bw = 1_000.0;
        bbr.cwnd = 10_000;
        bbr.round_count = 7;
        bbr.extra_acked_interval_start = Some(now);

        let packet = BbrPacket {
            delivered: 0,
            delivered_time: now,
            first_send_time: now,
            send_time: now,
            is_app_limited: false,
            is_operational_rtt_evidence: false,
            tx_in_flight: smss,
            packet_number: 0,
            space: SpaceId::Data,
            size: smss as u16,
            lost: 0,
            acknowledged: true,
            stale: 0,
            retired: false,
            round_count: 7,
        };
        let sample = |newly_acked| BbrRateSample {
            delivery_rate: 1_000.0,
            is_app_limited: false,
            interval: Duration::from_secs(1),
            delivered: newly_acked,
            prior_delivered: 0,
            send_elapsed: Duration::from_secs(1),
            ack_elapsed: Duration::from_secs(1),
            rtt: Duration::from_millis(100),
            tx_in_flight: smss,
            newly_acked,
            lost: 0,
            last_end_seq: 0,
            last_packet: packet,
        };

        // Establish a large aggregation peak in round 7.
        bbr.rs = Some(sample(1_000));
        bbr.update_ack_aggregation(now);
        assert_eq!(bbr.extra_acked, 1_000);

        // One second later, expected delivery catches the epoch total and resets the aggregation
        // epoch. The small ACK that starts the replacement epoch must not erase the peak while
        // the filter clock is still in the same packet-timed round. The pre-fix direct assignment
        // produced 100 here and deterministically failed this assertion.
        bbr.rs = Some(sample(100));
        bbr.update_ack_aggregation(now + Duration::from_secs(1));
        assert_eq!(bbr.extra_acked, 1_000);

        // The one-round Startup window keeps that peak for the following evidence round, then
        // expires it when the clock advances a second round beyond its origin.
        bbr.round_count = 8;
        bbr.rs = Some(sample(80));
        bbr.update_ack_aggregation(now + Duration::from_secs(2));
        assert_eq!(bbr.extra_acked, 1_000);

        bbr.round_count = 9;
        bbr.rs = Some(sample(60));
        bbr.update_ack_aggregation(now + Duration::from_secs(3));
        assert_eq!(bbr.extra_acked, 80);

        // Expanding the window on the first post-full-pipe ACK retains the still-current Startup
        // evidence rather than resetting the filter at the phase boundary.
        bbr.full_bw_reached = true;
        bbr.round_count = 10;
        bbr.rs = Some(sample(70));
        bbr.update_ack_aggregation(now + Duration::from_secs(4));
        assert_eq!(bbr.extra_acked, 80);

        // Establish a new peak under the ten-round horizon.
        bbr.extra_acked_delivered = 0;
        bbr.extra_acked_interval_start = Some(now + Duration::from_secs(4));
        bbr.rs = Some(sample(2_000));
        bbr.update_ack_aggregation(now + Duration::from_secs(4));
        assert_eq!(bbr.extra_acked, 2_000);

        // A spurious Startup loss recovery returns full_bw_reached to false. The next atomic
        // filter update must therefore shrink the horizon back to one round: retain the peak in
        // its immediate evidence round, then expire it one further round later.
        let transaction = RecoveryTransactionId::new(1);
        bbr.undo_transaction = Some(transaction);
        bbr.undo_state = Some(BbrState::Startup);
        bbr.state = BbrState::Drain;
        bbr.prior_cwnd = bbr.cwnd;
        assert!(bbr.on_spurious_congestion_event(transaction));
        assert_eq!(bbr.state, BbrState::Startup);
        assert!(!bbr.full_bw_reached);

        bbr.round_count = 11;
        bbr.extra_acked_delivered = 0;
        bbr.extra_acked_interval_start = Some(now + Duration::from_secs(5));
        bbr.rs = Some(sample(50));
        bbr.update_ack_aggregation(now + Duration::from_secs(5));
        assert_eq!(bbr.extra_acked, 2_000);

        bbr.round_count = 12;
        bbr.extra_acked_delivered = 0;
        bbr.extra_acked_interval_start = Some(now + Duration::from_secs(6));
        bbr.rs = Some(sample(40));
        bbr.update_ack_aggregation(now + Duration::from_secs(6));
        assert_eq!(bbr.extra_acked, 50);
    }

    /// A.12: Achieving expected STARTUP bandwidth on a link with ACK aggregation.
    /// equivalent to BBRUpdateACKAggregation / BBRUpdateMaxInflight:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.9>
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2>
    ///
    /// Same constant-rate FIFO simulator as A.1, with one change: the path
    /// aggregates ACKs. Instead of each served packet being acked as soon as it clears
    /// the bottleneck (+propagation), completed packets are held and released in bursts on a
    /// fixed `AGG_NS` epoch grid, modelling the L2 batching / radio-DRX behaviour of a
    /// cellular link, where the receiver's ACKs for many packets arrive bunched at one
    /// instant. Every packet whose service finishes inside the same `AGG_NS` window shares a
    /// single delivery instant, so the sender sees one ACK "event" cover many packets. The
    /// bottleneck still drains at exactly `BW`, so the *average* delivery rate is unchanged;
    /// only its arrival timing is bursty.
    ///
    /// Each aggregation burst is fed to BBR exactly as the connection layer would (cf.
    /// `Connection::on_packet_acked` looping over the newly-acked packets, then a single
    /// `on_end_acks`): one `on_ack` per packet in the burst, all stamped with the same ack
    /// instant `now`, followed by one `on_end_acks` carrying the burst's largest packet
    /// number.
    ///
    /// This exercises two mechanisms the draft calls for on aggregating paths:
    ///  1. The delivery-rate sampler must not be fooled by the burst. A burst delivers
    ///     `K*MSS` over a near-zero ACK-arrival span, but the underlying packets were *sent*
    ///     over a much longer span; because `RS.interval = max(send_elapsed, ack_elapsed)`
    ///     uses the (longer) send span, the sampled rate is capped at the send rate and
    ///     `BBR.max_bw` tracks the true bottleneck `BW` rather than the instantaneous burst
    ///     rate. Asserted via `max_bw` staying within a few percent of `BW`.
    ///  2. `BBRUpdateACKAggregation` must estimate the excess data delivered by aggregation
    ///     (`BBR.extra_acked`) and `BBRUpdateMaxInflight` must add it to the cwnd budget, so
    ///     that inflight does not throttle throughput on the bursty path. With STARTUP's
    ///     `cwnd_gain` of 2, `max_inflight = 2*BDP + extra_acked`, so a positive
    ///     `extra_acked` drives `C.cwnd` above `2 * BDP`. Asserted directly.
    ///
    /// Despite the aggregation, STARTUP must still ramp (pacing_gain 2.773 doubles the send
    /// rate each round) and discover the full bottleneck bandwidth, exiting to DRAIN on the
    /// delivery-rate plateau with `full_bw_reached` and `max_bw` ~= `BW`, exactly as A.1.
    #[test]
    fn startup_reaches_full_bw_with_ack_aggregation() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// ACK-aggregation epoch. All packets whose bottleneck service finishes within the
        /// same `AGG_NS` window have their ACKs released together. 1ms is ~10 MSS-times at
        /// BW (bursty, cellular-like) yet well under the 100ms RTT, so bursts stay within a
        /// round trip.
        const AGG_NS: u64 = 1_000_000;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Drive the production default configuration.
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Signals gathered while still in STARTUP; asserted after the loop.
        // Largest ACK burst (packets acked at one instant) actually produced; proves the
        // path aggregated rather than degenerating to one-packet acks.
        let mut max_burst: usize = 0;
        // Highest BBR.extra_acked observed in STARTUP (aggregation estimate).
        let mut max_extra_acked: u64 = 0;
        // A STARTUP burst where extra_acked>0 pushed C.cwnd strictly above 2*BDP.
        let mut cwnd_exceeded_2bdp = false;
        // Peak max_bw seen in STARTUP; must stay ~BW, proving the burst didn't inflate the
        // delivery-rate estimate above the send rate.
        let mut peak_startup_max_bw: f64 = 0.0;
        // Captured on the STARTUP -> DRAIN edge, as in A.1.
        let mut transition: Option<(bool, f64)> = None;

        for _ in 0..2_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            let next_ack = flight.front().map(|p| p.ack_ns);
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                // ACK aggregation: hold the completed packet until the next AGG_NS epoch
                // boundary at/after `finish`, so packets finishing in the same window are
                // released to the sender together (identical ack_ns == one ACK event).
                let ack_ns = finish.div_ceil(AGG_NS) * AGG_NS + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(first) = flight.pop_front() {
                // Gather the whole aggregation burst: every in-flight packet sharing this
                // release instant is acknowledged by the same ACK event.
                let burst_ack_ns = first.ack_ns;
                let mut burst = vec![first];
                while flight.front().is_some_and(|p| p.ack_ns == burst_ack_ns) {
                    burst.push(flight.pop_front().unwrap());
                }
                now_ns = now_ns.max(burst_ack_ns);
                max_burst = max_burst.max(burst.len());

                // Feed the burst as the connection layer does: one on_ack per packet (same
                // ack instant), then a single on_end_acks with the largest pn in the burst.
                let largest_pn = burst.last().map(|p| p.pn).unwrap();
                for p in &burst {
                    inflight -= MSS;
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                }
                bbr.on_end_acks(at(now_ns), inflight, false, Some(largest_pn), SpaceId::Data);

                if bbr.state == BbrState::Startup {
                    max_extra_acked = max_extra_acked.max(bbr.extra_acked);
                    peak_startup_max_bw = peak_startup_max_bw.max(bbr.max_bw);
                    // bbr.bdp is refreshed to max_bw*min_rtt on every set_cwnd; once the
                    // aggregation estimate is positive it should lift cwnd past 2*BDP.
                    if bbr.extra_acked > 0 && bbr.bdp > 0 && bbr.cwnd > 2 * bbr.bdp {
                        cwnd_exceeded_2bdp = true;
                    }
                }
                if bbr.state == BbrState::Drain {
                    transition = Some((bbr.full_bw_reached, bbr.max_bw));
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // The path genuinely aggregated: at least one ACK event covered many packets.
        assert!(
            max_burst > 1,
            "harness should have produced aggregated ACK bursts, max burst was {max_burst}"
        );
        // BBRUpdateACKAggregation estimated a positive excess from the bursts.
        assert!(
            max_extra_acked > 0,
            "extra_acked should be positive on an aggregating path"
        );
        // The extra_acked budget lifted the cwnd above 2*BDP (BBRUpdateMaxInflight adds
        // extra_acked on top of cwnd_gain*BDP, cwnd_gain being 2 in STARTUP).
        assert!(
            cwnd_exceeded_2bdp,
            "C.cwnd should exceed 2*BDP while extra_acked>0 in STARTUP (max_extra_acked {max_extra_acked})"
        );
        // The delivery-rate sampler was not fooled by the bursts: interval =
        // max(send_elapsed, ack_elapsed) caps the sample at the send rate, so max_bw never
        // ran far above the true bottleneck BW during STARTUP.
        let startup_bw_err = (peak_startup_max_bw - BW).abs() / BW;
        assert!(
            peak_startup_max_bw <= BW * 1.05,
            "max_bw {peak_startup_max_bw} inflated above send rate {BW} by bursts (rel {startup_bw_err})"
        );

        // STARTUP still ramped and discovered the full bottleneck bandwidth: it exited to
        // DRAIN on the plateau with full_bw_reached and max_bw ~= BW, as in A.1.
        let (full_bw_reached, max_bw) = transition.expect("BBR never left STARTUP");
        assert!(
            full_bw_reached,
            "full_bw_reached should be set on the bandwidth plateau"
        );
        let err = (max_bw - BW).abs() / BW;
        assert!(
            err < 0.05,
            "max_bw {max_bw} not within 5% of simulated {BW} (rel err {err})"
        );
    }

    /// A.13: Achieving expected cruise bandwidth on a link with ACK aggregation.
    /// equivalent to BBRUpdateACKAggregation / BBRUpdateMaxInflight:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.9>
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2>
    ///
    /// The aggregation-in-STARTUP counterpart is A.12; this covers the same excess-data
    /// mechanism in the steady-state PROBE_BW cruise phase, where the aggregation estimate
    /// is drawn from the windowed max filter rather than a single round.
    ///
    /// Two phases over the same constant-rate FIFO simulator as A.1:
    ///  1. Reach steady state with plain (unaggregated) delivery, one ACK per packet, as in
    ///     `probe_bw_exits_probe_down_to_probe_cruise_on_inflight`, driving
    ///     STARTUP -> DRAIN -> PROBE_BW and on into PROBE_CRUISE.
    ///  2. On entering PROBE_CRUISE, switch the path to aggregate ACKs: completed packets are
    ///     held and released in bursts on a fixed `AGG_NS` epoch grid (the L2 batching /
    ///     radio-DRX behaviour A.12 models), so many packets share one delivery instant and
    ///     the sender sees one ACK "event" cover a burst. The bottleneck still drains at
    ///     exactly `BW`, so only ACK arrival *timing* is bursty; the average rate is unchanged.
    ///
    /// Each burst is fed exactly as the connection layer would (cf. `Connection::on_packet_acked`
    /// looping over the newly-acked packets, then a single `on_end_acks`): one `on_ack` per
    /// packet, all stamped with the same ack instant, followed by one `on_end_acks` carrying
    /// the burst's largest packet number.
    ///
    /// Once `full_bw_reached` (true throughout PROBE_BW), `BBRUpdateACKAggregation` tracks the
    /// per-round excess in a windowed max filter over the last `BBR.ExtraAckedFilterLen`
    /// (`EXTRA_ACKED_FILTER_LEN`, 10) rounds and sets `BBR.extra_acked` to that max, unlike
    /// STARTUP, which just remembers one round (A.12). `BBRUpdateMaxInflight` then adds
    /// `extra_acked` on top of `cwnd_gain*BDP` (cruise `cwnd_gain` is `DefaultCwndGain` = 2),
    /// so `C.cwnd` is lifted above `2*BDP`.
    ///
    /// Asserts that, in PROBE_CRUISE on the aggregating path:
    ///  - the path genuinely aggregated (some ACK event covered many packets);
    ///  - `extra_acked` became positive and equalled `extra_acked_filter.get_max()` on every
    ///    ack, i.e. it is sourced from the windowed max filter, not the instantaneous round;
    ///  - the windowed max held: within `EXTRA_ACKED_FILTER_LEN` rounds of the peak, a
    ///    lower-excess round (an inter-ACK silence) never knocked `extra_acked` below that
    ///    peak (the filter retained it), so the cwnd budget did not collapse between bursts;
    ///  - `C.cwnd` exceeded `2*BDP` while `extra_acked>0` (the augmentation), and actual
    ///    inflight rose above `2*BDP` too: the sender kept the pipe full across the silences
    ///    rather than stalling at the un-augmented budget.
    #[test]
    fn probe_cruise_reaches_full_bw_with_ack_aggregation() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.1/A.12
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// ACK-aggregation epoch (enabled only once in PROBE_CRUISE). All packets whose
        /// bottleneck service finishes within the same `AGG_NS` window have their ACKs
        /// released together. 1ms is ~10 MSS-times at BW (bursty) yet well under the 100ms
        /// RTT, so bursts stay within a round trip. Matches A.12.
        const AGG_NS: u64 = 1_000_000;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Drive the production default configuration.
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Aggregation is off until the flow reaches PROBE_CRUISE; before that the path acks
        // one packet at a time (distinct ack_ns), exactly like the cruise-reaching harness in
        // probe_bw_exits_probe_down_to_probe_cruise_on_inflight.
        let mut agg_on = false;
        let mut cruise_start_round: Option<u64> = None;

        // Signals gathered while in PROBE_CRUISE; asserted after the loop.
        // Largest ACK burst (packets acked at one instant) actually produced.
        let mut max_burst: usize = 0;
        // Highest BBR.extra_acked observed in cruise, and the round it was first seen.
        let mut max_extra_acked: u64 = 0;
        let mut peak_round: Option<u64> = None;
        // extra_acked must be sourced from the windowed max filter on every cruise ack.
        let mut extra_acked_is_filter_max = true;
        // Largest amount by which C.cwnd sat above the un-augmented cruise budget (2*BDP),
        // i.e. the headroom BBRUpdateMaxInflight added from extra_acked.
        let mut max_cwnd_augmentation: u64 = 0;
        // The sender was never cwnd-blocked in cruise (cwnd stayed strictly above inflight on
        // every ack); a stall would show up as inflight catching the cwnd cap.
        let mut never_cwnd_blocked = true;
        // Peak inflight seen in cruise; should stay near a full BDP (pipe kept full).
        let mut max_inflight: u64 = 0;
        // Peak max_bw in cruise; must stay ~BW, proving the bursts didn't inflate the
        // delivery-rate estimate above the send rate (same sampler guard as A.12).
        let mut peak_cruise_max_bw: f64 = 0.0;
        // (round_count, extra_acked) at every cruise ack, for the windowed-retention check.
        let mut cruise_samples: Vec<(u64, u64)> = Vec::new();

        for _ in 0..3_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            let next_ack = flight.front().map(|p| p.ack_ns);
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                // Once aggregating, hold the completed packet until the next AGG_NS epoch
                // boundary at/after `finish` so packets finishing in the same window release
                // together (identical ack_ns == one ACK event); otherwise ack as soon as it
                // clears the bottleneck (+propagation), one ack per packet.
                let ack_ns = if agg_on {
                    finish.div_ceil(AGG_NS) * AGG_NS + RET_NS
                } else {
                    finish + RET_NS
                };

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(first) = flight.pop_front() {
                // Gather the whole aggregation burst: every in-flight packet sharing this
                // release instant is acknowledged by the same ACK event. Off the aggregating
                // path each ack_ns is unique, so bursts degenerate to a single packet.
                let burst_ack_ns = first.ack_ns;
                let mut burst = vec![first];
                while flight.front().is_some_and(|p| p.ack_ns == burst_ack_ns) {
                    burst.push(flight.pop_front().unwrap());
                }
                now_ns = now_ns.max(burst_ack_ns);

                // Feed the burst as the connection layer does: one on_ack per packet (same
                // ack instant), then a single on_end_acks with the largest pn in the burst.
                let largest_pn = burst.last().map(|p| p.pn).unwrap();
                for p in &burst {
                    inflight -= MSS;
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                }
                bbr.on_end_acks(at(now_ns), inflight, false, Some(largest_pn), SpaceId::Data);

                let in_cruise = bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Cruise);

                // On the first cruise ack, turn the path aggregating for all subsequent sends.
                if in_cruise && cruise_start_round.is_none() {
                    agg_on = true;
                    cruise_start_round = Some(bbr.round_count);
                }

                if in_cruise && agg_on {
                    max_burst = max_burst.max(burst.len());

                    let ea = bbr.extra_acked;
                    // extra_acked is fed from the windowed max filter (full_bw_reached arm of
                    // BBRUpdateACKAggregation), not the raw per-round excess.
                    if ea != bbr.extra_acked_filter.get_max() {
                        extra_acked_is_filter_max = false;
                    }
                    if ea > max_extra_acked {
                        max_extra_acked = ea;
                        peak_round = Some(bbr.round_count);
                    }
                    cruise_samples.push((bbr.round_count, ea));

                    peak_cruise_max_bw = peak_cruise_max_bw.max(bbr.max_bw);
                    max_inflight = max_inflight.max(inflight);
                    if bbr.cwnd <= inflight {
                        never_cwnd_blocked = false;
                    }
                    // bbr.bdp is refreshed to max_bw*min_rtt inside update_max_inflight on
                    // every set_cwnd; 2*bdp is the un-augmented cruise budget (cwnd_gain 2), so
                    // any excess of cwnd over 2*bdp is exactly the extra_acked headroom
                    // BBRUpdateMaxInflight added.
                    if bbr.bdp > 0 {
                        max_cwnd_augmentation =
                            max_cwnd_augmentation.max(bbr.cwnd.saturating_sub(2 * bbr.bdp));
                    }

                    // Gathered a couple of filter windows' worth of cruise rounds.
                    if bbr.round_count - cruise_start_round.unwrap()
                        >= 2 * EXTRA_ACKED_FILTER_LEN as u64
                    {
                        break;
                    }
                } else if cruise_start_round.is_some() && !in_cruise {
                    // Left PROBE_CRUISE (on to PROBE_REFILL/UP); stop gathering.
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // The flow reached PROBE_CRUISE and we gathered acks there.
        let cruise_start_round = cruise_start_round.expect("flow never reached PROBE_CRUISE");
        assert!(
            !cruise_samples.is_empty(),
            "no acks gathered in PROBE_CRUISE"
        );
        // The cruise sojourn spanned at least one full filter window, so the windowed-max
        // behaviour was actually exercised.
        let last_round = cruise_samples.last().unwrap().0;
        assert!(
            last_round - cruise_start_round >= EXTRA_ACKED_FILTER_LEN as u64,
            "cruise spanned only {} rounds, need >= {EXTRA_ACKED_FILTER_LEN} to exercise the filter",
            last_round - cruise_start_round
        );

        // The path genuinely aggregated: at least one ACK event covered many packets.
        assert!(
            max_burst > 1,
            "harness should have produced aggregated ACK bursts, max burst was {max_burst}"
        );
        // BBRUpdateACKAggregation estimated a positive excess from the bursts.
        assert!(
            max_extra_acked > 0,
            "extra_acked should be positive on an aggregating path in cruise"
        );
        // extra_acked was sourced from the windowed max filter on every cruise ack.
        assert!(
            extra_acked_is_filter_max,
            "extra_acked should equal extra_acked_filter.get_max() throughout cruise"
        );

        // Windowed max held: within EXTRA_ACKED_FILTER_LEN rounds of the peak, no lower-excess
        // round (inter-ACK silence) drove extra_acked below the peak: the max filter retained
        // it over its window, keeping the cwnd budget from collapsing between bursts.
        let peak_round = peak_round.expect("no positive extra_acked observed in cruise");
        for &(round, ea) in &cruise_samples {
            if round > peak_round && round <= peak_round + EXTRA_ACKED_FILTER_LEN as u64 {
                assert!(
                    ea >= max_extra_acked,
                    "extra_acked {ea} at round {round} fell below the peak {max_extra_acked} \
                     (peak round {peak_round}) still inside the {EXTRA_ACKED_FILTER_LEN}-round filter window"
                );
            }
        }

        // C.cwnd carried the extra_acked headroom: BBRUpdateMaxInflight adds extra_acked on top
        // of cwnd_gain*BDP (=2*BDP in cruise). Both sides are peak maxima reduced independently
        // over the sojourn (not necessarily the same round), so this asserts peak augmentation
        // >= peak extra_acked, enough to catch dropping the `+ extra_acked` term.
        assert!(
            max_cwnd_augmentation >= max_extra_acked,
            "C.cwnd should sit >= max_extra_acked ({max_extra_acked}) above 2*BDP in cruise, \
             observed augmentation {max_cwnd_augmentation}"
        );
        // That augmentation is what prevents an inter-ACK stall: cwnd stayed strictly above
        // inflight on every cruise ack, so the sender was never cwnd-blocked despite the bursty,
        // silence-punctuated acks; without the extra_acked headroom a burst could push inflight
        // into the cwnd cap and stall the flow.
        assert!(
            never_cwnd_blocked,
            "cwnd should stay above inflight throughout cruise (no cwnd-induced stall)"
        );
        // Full utilization was maintained: inflight stayed near a full BDP (the pipe never
        // drained empty between bursts).
        assert!(
            max_inflight * 10 >= bbr.bdp * 9,
            "inflight ({max_inflight}) should stay near a full BDP ({}) in cruise",
            bbr.bdp
        );
        // The delivery-rate sampler was not fooled by the bursts: max_bw tracked the true
        // bottleneck BW rather than the instantaneous burst rate (interval =
        // max(send_elapsed, ack_elapsed) caps the sample at the send rate).
        let cruise_bw_err = (peak_cruise_max_bw - BW).abs() / BW;
        assert!(
            cruise_bw_err < 0.05,
            "max_bw {peak_cruise_max_bw} not within 5% of simulated {BW} (rel err {cruise_bw_err})"
        );
    }

    /// A.14: Correctly managing sub-packet BDPs.
    /// equivalent to BBRInflight / BBRQuantizationBudget (the BBR.MinPipeCwnd floor):
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.6.4.2>
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-2.7-4>
    ///
    /// On a very slow bottleneck the model-derived congestion window collapses below the
    /// pipelining minimum. `BBR.MinPipeCwnd` (4 * SMSS) is the floor that keeps enough packets
    /// outstanding to tolerate an "ACK every other packet" delayed-ACK receiver without
    /// stalling. This test drives that regime and asserts the floor governs `C.cwnd` while the
    /// pacing rate still tracks the low link bandwidth.
    ///
    /// A single-bottleneck FIFO link at `BW` = 1 MB/s with a small propagation delay. Because
    /// the bottleneck serialization of one MSS (`MSS/BW` = 1.2ms) dominates the measured
    /// min-RTT, the model's BDP estimate (`bw*min_rtt`) sits near a single packet (the
    /// propagation BDP `bw*prop` is well under one packet). Either way the cruise inflight
    /// budget `cwnd_gain*BDP` (cwnd_gain = DefaultCwndGain = 2) falls below `MinPipeCwnd`
    /// (4 packets), so `MinPipeCwnd` is the binding floor on `C.cwnd`.
    ///
    /// Two phases over one bespoke loop (the shared `Sim` acks one packet per ack; this needs a
    /// delayed-ACK receiver, so it drives the send/ack path directly like A.12/A.13):
    ///  1. Reach steady-state PROBE_BW/PROBE_CRUISE with a plain receiver (one ACK per packet),
    ///     driving STARTUP -> DRAIN -> PROBE_BW -> PROBE_CRUISE. Capture BDP, `C.cwnd`, the
    ///     pacing rate and `MinPipeCwnd` at cruise entry.
    ///  2. Switch to an "ACK every other packet" receiver: completed packets are released in
    ///     pairs (the second packet's arrival triggers one ACK covering both), the delayed-ACK
    ///     policy `MinPipeCwnd` exists to serve. Because the 4-packet floor keeps ~4 packets
    ///     outstanding, a pair is always forming, so the bottleneck never idles waiting on a
    ///     held ACK, so the pipeline does not stall and throughput stays at `BW`. With only the
    ///     sub-packet model budget (~1 packet) the receiver would hold its lone packet's ACK
    ///     forever and the flow would deadlock; the floor is what prevents that. The measurement
    ///     runs across whole PROBE_BW cycles rather than one cruise sojourn: `TargetInflight()` is
    ///     a single packet here, so the Reno-coexistence time scale makes every round a probe
    ///     round. `MinPipeCwnd` is a lower bound on `C.cwnd` in every state, so this does not
    ///     weaken the check.
    ///
    /// Asserts:
    ///  - at cruise entry the model budget was genuinely sub-floor (`cwnd_gain*BDP <
    ///    MinPipeCwnd`, BDP no more than ~2 packets) and `MinPipeCwnd == 4*MSS`;
    ///  - `C.cwnd` sat exactly at `MinPipeCwnd` (the floor, not the tiny model budget, governs);
    ///  - the pacing rate matched the low link bandwidth (within 5% of `BW`);
    ///  - under the delayed-ACK receiver the pipeline never stalled: pairs genuinely formed,
    ///    `C.cwnd` never fell below the 4-packet floor, and achieved throughput stayed at
    ///    `BW` (within 10%).
    #[test]
    fn probe_bw_floors_sub_packet_bdp_at_min_pipe_cwnd() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// bottleneck bandwidth: 8 Mbit/s (1 MB/s) in bytes/sec. Two constraints pin this:
        ///  - cruise pacing (~0.99*BW) times 1ms (~990 B) must stay under the `2*SMSS`
        ///    `set_send_quantum` floor, so `send_quantum` sits at that floor and
        ///    `offload_budget` (send_quantum + delayed-ACK term) stays below `MinPipeCwnd`
        ///    (4*SMSS); otherwise the floor can't bind.
        ///  - it must still be fast enough to reach PROBE_CRUISE well within the 10s min-RTT
        ///    filter window, so the clean (drained) min-RTT sample from DRAIN survives to cruise
        ///    rather than aging out and re-latching to a queued value.
        const BW: f64 = 1_000_000.0;
        /// small propagation round-trip time (0.4ms): the propagation BDP `bw*prop` = 400 bytes is
        /// under one packet ("sub-packet BDP"). The measured clean min-RTT is `prop + MSS/BW`
        /// (one packet serializes through the bottleneck), so the model BDP lands near a single
        /// packet and the cruise budget `2*BDP` stays below the 4-packet `MinPipeCwnd`.
        const PROP_NS: u64 = 400_000;
        const FWD_NS: u64 = PROP_NS / 2;
        const RET_NS: u64 = PROP_NS / 2;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Seed the probe RNG so the PROBE_BW bw-probe wait (hence the cruise sojourn length) is
        // deterministic and the pair-count target below is not flaky.
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(PROP_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Delayed-ACK receiver is off until PROBE_CRUISE; before that one ACK per packet, as in
        // probe_bw_exits_probe_down_to_probe_cruise_on_inflight.
        let mut delayed_on = false;
        // Packet number of the first packet of a pair still waiting for its partner (the
        // "every other packet" hold). When the partner is sent, both are stamped with the
        // partner's (later) arrival so they share one ACK instant.
        let mut pending_first: Option<u64> = None;

        // Captured at the first PROBE_CRUISE ack (plain receiver).
        let mut cruise_capture: Option<(u64, u64, u64, f64, f64)> = None;

        // Delayed-phase signals, asserted after the loop.
        // Largest ACK event size (packets acked at one instant) on the delayed path.
        let mut max_burst: usize = 0;
        // Number of ACK events that covered exactly a pair (the every-other-packet policy).
        let mut pair_events: usize = 0;
        // C.cwnd never dropped below the 4-packet floor on any delayed ack.
        let mut cwnd_floor_held = true;
        // Bytes delivered, and the first/last delivery instant, while in the delayed phase, for
        // the achieved-throughput (no-stall) check.
        let mut delayed_delivered: u64 = 0;
        let mut delayed_first_ns: Option<u64> = None;
        let mut delayed_last_ns: u64 = 0;

        for _ in 0..3_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            let next_ack = flight.front().map(|p| p.ack_ns);
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let arrival_ns = finish + RET_NS;

                // Delayed-ACK ("every other packet") pairing, assigned at send time so a pair
                // shares one ACK instant without stalling paced sends in between: the first of a
                // pair is provisionally stamped with its own arrival, then lifted to the second's
                // (later) arrival when the partner is sent; both then release together. Off the
                // delayed path each packet acks on its own arrival.
                let ack_ns = if delayed_on {
                    if let Some(first_pn) = pending_first.take() {
                        // second of the pair: lift the held first to this (later) arrival
                        for p in flight.iter_mut() {
                            if p.pn == first_pn {
                                p.ack_ns = arrival_ns;
                            }
                        }
                        arrival_ns
                    } else {
                        pending_first = Some(pn);
                        arrival_ns
                    }
                } else {
                    arrival_ns
                };

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(first) = flight.pop_front() {
                // Gather every packet sharing this release instant: a delayed-ACK pair carries
                // one ACK instant (equal ack_ns), so both release together; off the delayed path
                // each ack_ns is unique and the burst degenerates to a single packet.
                let burst_ack_ns = first.ack_ns;
                let mut burst = vec![first];
                while flight.front().is_some_and(|p| p.ack_ns == burst_ack_ns) {
                    burst.push(flight.pop_front().unwrap());
                }
                now_ns = now_ns.max(burst_ack_ns);

                let largest_pn = burst.iter().map(|p| p.pn).max().unwrap();
                for p in &burst {
                    inflight -= MSS;
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                }
                bbr.on_end_acks(at(now_ns), inflight, false, Some(largest_pn), SpaceId::Data);

                let in_cruise = bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Cruise);

                // First cruise ack (plain receiver): capture the model state, then turn the
                // receiver delayed for the rest of the run.
                if in_cruise && cruise_capture.is_none() {
                    cruise_capture = Some((
                        bbr.bdp,
                        bbr.cwnd,
                        bbr.min_pipe_cwnd,
                        bbr.pacing_rate,
                        bbr.default_cwnd_gain,
                    ));
                    delayed_on = true;
                    continue;
                }

                if delayed_on {
                    // The measured window spans whole PROBE_BW cycles rather than one cruise
                    // sojourn: `target_inflight` here is a single packet, so the Reno-coexistence
                    // timer makes every round a probe round and cruise never lasts. The floor is a
                    // lower bound on `C.cwnd` in every state, so the checks below still hold.
                    max_burst = max_burst.max(burst.len());
                    if burst.len() == 2 {
                        pair_events += 1;
                    }
                    // The floor is a lower bound; delayed (paired) ACKs read as ACK aggregation,
                    // so extra_acked may lift cwnd above it (as in A.13), but never below.
                    if bbr.cwnd < bbr.min_pipe_cwnd {
                        cwnd_floor_held = false;
                    }
                    delayed_delivered += burst.len() as u64 * MSS;
                    delayed_first_ns.get_or_insert(now_ns);
                    delayed_last_ns = now_ns;

                    // Cap well above one cruise sojourn; in practice the loop exits earlier when
                    // the flow leaves PROBE_CRUISE (the `!in_cruise` break above).
                    if pair_events >= 40 {
                        break;
                    }
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let (bdp, cwnd, min_pipe_cwnd, pacing_rate, cwnd_gain) =
            cruise_capture.expect("flow never reached PROBE_CRUISE");

        // The model budget was genuinely sub-floor: a very low, near-single-packet BDP whose
        // cruise inflight target (cwnd_gain*BDP) sits below the 4-packet MinPipeCwnd.
        assert!(bdp > 0, "BDP should be defined once min-RTT is known");
        assert!(
            bdp <= 2 * MSS,
            "expected a sub-two-packet BDP on this slow link, got {bdp} ({} packets)",
            bdp as f64 / MSS as f64
        );
        assert!(
            (cwnd_gain * bdp as f64) < min_pipe_cwnd as f64,
            "model cruise budget cwnd_gain*BDP ({}) should be below MinPipeCwnd ({min_pipe_cwnd}) \
             for the floor to bind",
            cwnd_gain * bdp as f64
        );
        // MinPipeCwnd is 4 * SMSS.
        assert_eq!(min_pipe_cwnd, 4 * MSS, "MinPipeCwnd should be 4 packets");
        // The floor, not the tiny model budget, governs C.cwnd.
        assert_eq!(
            cwnd, min_pipe_cwnd,
            "C.cwnd should sit at the MinPipeCwnd floor on a sub-packet BDP"
        );
        // Pacing still tracks the low link bandwidth (cruise pacing_gain = 1, 1% margin).
        let pacing_err = (pacing_rate - BW).abs() / BW;
        assert!(
            pacing_err < 0.05,
            "pacing_rate {pacing_rate} should match low link BW {BW} (rel err {pacing_err})"
        );

        // The delayed-ACK receiver was genuinely exercised: ACK events covered pairs.
        assert!(
            max_burst == 2 && pair_events >= 10,
            "expected the every-other-packet receiver to produce ACK pairs \
             (max_burst {max_burst}, pair_events {pair_events})"
        );
        // C.cwnd never dropped below the 4-packet floor throughout the delayed phase.
        assert!(
            cwnd_floor_held,
            "C.cwnd should never drop below the MinPipeCwnd floor during the delayed-ACK phase"
        );
        // No stall: with 4 packets outstanding a pair is always forming, so the bottleneck never
        // idled waiting on a held ACK: achieved throughput stayed at the link rate. A stall
        // (as a sub-floor cwnd would cause) would collapse this far below BW.
        let first_ns = delayed_first_ns.expect("no delayed-phase acks gathered");
        let elapsed_s = (delayed_last_ns - first_ns) as f64 / 1e9;
        assert!(elapsed_s > 0.0, "delayed phase had no elapsed time");
        let throughput = delayed_delivered as f64 / elapsed_s;
        let throughput_err = (throughput - BW).abs() / BW;
        assert!(
            throughput_err < 0.10,
            "delayed-ACK throughput {throughput} should hold at link BW {BW} \
             (rel err {throughput_err}); a stalled pipeline would fall well below"
        );
    }

    /// A.15: Increasing bandwidth 10x and ensuring full bandwidth is reached.
    /// equivalent to BBRRaiseInflightLongtermSlope / BBRProbeInflightLongtermUpward:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.3.6-8>
    ///
    /// After PROBE_BW is reached at a low link rate, the bottleneck bandwidth jumps 10x. In
    /// PROBE_UP BBR grows `inflight_longterm` with an exponentially increasing per-round step so
    /// it rediscovers a much larger BDP in O(log(BDP)) round trips rather than linearly.
    ///
    /// The step doubling comes from `raise_inflight_long_term_slope`, called once per round-start
    /// while probing up: `growth_this_round = SMSS << bw_probe_up_rounds` and `bw_probe_up_rounds`
    /// increments each round, so the unit of growth doubles every round. `probe_up_cnt` (bytes to
    /// ack per +1 byte of `inflight_longterm`) is set to `cwnd / growth_this_round`, so over one
    /// round (~cwnd bytes acked) `inflight_longterm` climbs by ~`growth_this_round`, a per-round
    /// increment that doubles each round.
    ///
    /// The growth path only engages when the flow is genuinely cwnd-limited. That signal is
    /// spec-defined as connection-provided (`C.is_cwnd_limited`), so the harness reports it exactly
    /// as the connection layer does: calling `on_cwnd_limited` whenever a send is blocked by the
    /// window rather than by pacing.
    ///
    /// A bespoke single-bottleneck FIFO loop (bandwidth changes mid-flight, which the shared `Sim`
    /// can't express; cf. A.12/A.13/A.14, which also drive the path directly) with an always-
    /// backlogged, paced sender. In PROBE_UP the pacing gain (1.25) drives sends above the delivery
    /// rate, so the flow rides at cwnd (cwnd-limited) and the 25% surplus probes for more bandwidth.
    ///  1. `BW_LO` = 10 Mbit/s. Ramp cleanly to `BW_LO` in PROBE_BW, then a brief 1-in-`LOSS_PERIOD`
    ///     loss seeds a finite `inflight_longterm` (a PROBE_UP loss runs `handle_inflight_too_high`);
    ///     the loss is switched off the instant it fires. Only a finite `inflight_longterm` gives the
    ///     exponential slope a base to grow from.
    ///  2. Jump the bottleneck rate 10x (`BW_HI` = 100 Mbit/s). PROBE_BW cycles into PROBE_UP, where
    ///     `inflight_longterm` is grown back up. Record it at each PROBE_UP round-start; run until
    ///     `max_bw` reaches `BW_HI`.
    ///
    /// Asserts:
    ///  - at the bump the flow was in the low-rate regime (`max_bw` well below `BW_HI`);
    ///  - the additive step added to `inflight_longterm` doubles each round trip: `bw_probe_up_rounds`
    ///    (the `SMSS << bw_probe_up_rounds` slope) advances once per cwnd-limited round, and the
    ///    per-round `inflight_longterm` increment grows geometrically (a sustained ~2x run);
    ///  - the full 100 Mbit/s is rediscovered (`max_bw` >= 97% of `BW_HI`) within a small,
    ///    O(log(BDP)) number of PROBE_UP round trips.
    #[test]
    fn probe_up_rediscovers_full_bw_after_10x_increase() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;
        /// low link rate before the jump: 10 Mbit/s in bytes/sec
        const BW_LO: f64 = 1_250_000.0;
        /// high link rate after the jump: 100 Mbit/s in bytes/sec (10x)
        const BW_HI: f64 = 12_500_000.0;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// drop 1 in every `LOSS_PERIOD` packets during the low-rate PROBE_BW phase, until the
        /// first loss taken in PROBE_UP drives `handle_inflight_too_high`. That is what pulls
        /// `inflight_longterm` down from its `u64::MAX` init to a finite value; only once it is
        /// finite does the exponential-slope machinery (`raise_inflight_long_term_slope`) have a
        /// base to grow. The loss is switched off the instant it fires (see `loss_active`), so the
        /// post-jump probing sees a clean, loss-free 100 Mbit/s link.
        const LOSS_PERIOD: u64 = 25;

        // Seed the probe RNG so the PROBE_BW cycle timing (hence when PROBE_UP is entered) is
        // deterministic.
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            // time this packet resolves: its ACK arrival, or (for a seeded drop) the instant its
            // loss is detected.
            event_ns: u64,
            lost: bool,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // bottleneck serialization time for one MSS-sized packet; lowered 10x at the bump.
        let mut btl_service_ns: u64 = (MSS as f64 / BW_LO * 1e9).round() as u64;
        // The 10x jump fires once PROBE_BW has been reached AND inflight_longterm is finite (the
        // seeding loss has set it). Only then does the exponential-slope machinery have a base.
        let mut bumped = false;
        // Low-rate seeding loss: off until the flow has ramped cleanly to BW_LO in PROBE_BW, then
        // on until inflight_longterm is first set finite (so it is seeded from a healthy operating
        // point ~BDP_LO rather than a loss-depressed one).
        let mut loss_active = false;
        // max_bw captured at the bump (the low-rate operating point) and the round it happened.
        let mut bump_max_bw = 0.0f64;
        let mut bump_round: u64 = 0;
        // Round the first post-bump PROBE_UP began, for the O(log) discovery bound.
        let mut first_up_round: Option<u64> = None;
        // (inflight_longterm, bw_probe_up_rounds) at each post-bump PROBE_UP round-start.
        let mut up_rounds: Vec<(u64, u32)> = Vec::new();
        // PROBE_UP rounds from first probe to rediscovering the full BW_HI.
        let mut discover_rounds: Option<u64> = None;

        for _ in 0..5_000_000 {
            let cwnd = bbr.window();
            // Always-backlogged, paced sender: it offers data continuously and is paced at BBR's
            // chosen rate (in PROBE_UP that is 1.25x the delivery rate, the probe that drives the
            // bandwidth search). Whenever the congestion window (not pacing) is what stops the
            // next send, report the cwnd-blocked signal exactly as the connection layer does.
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.event_ns);
            let do_send = can_send && next_ack.is_none_or(|ev| next_send_ns <= ev);

            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let event_ns = finish + RET_NS;

                // Low-rate loss to seed a finite inflight_longterm: drop 1-in-LOSS_PERIOD only
                // while in PROBE_BW and inflight_longterm is still unset. A drop taken in PROBE_UP
                // runs handle_inflight_too_high, which sets inflight_longterm and stops the loss.
                let lost = loss_active
                    && matches!(bbr.state, BbrState::ProbeBw(_))
                    && pn % LOSS_PERIOD == LOSS_PERIOD - 1;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    event_ns,
                    lost,
                });
                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.event_ns);
                inflight -= MSS;
                if p.lost {
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }

                // Turn the seeding loss on once cleanly ramped to BW_LO, off the instant
                // inflight_longterm is set finite.
                if !bumped && matches!(bbr.state, BbrState::ProbeBw(_)) && bbr.max_bw >= 0.9 * BW_LO
                {
                    loss_active = true;
                }
                if bbr.inflight_longterm != u64::MAX {
                    loss_active = false;
                }

                // Phase 1 -> 2: once settled in PROBE_BW at the low rate (max_bw near BW_LO) with a
                // finite inflight_longterm (a low-rate PROBE_UP overshoot has hit the buffer), jump
                // the link 10x. Only a finite inflight_longterm gives the exponential slope a base.
                if !bumped
                    && matches!(bbr.state, BbrState::ProbeBw(_))
                    && bbr.inflight_longterm != u64::MAX
                {
                    bumped = true;
                    bump_max_bw = bbr.max_bw;
                    bump_round = bbr.round_count;
                    up_rounds.push((bbr.inflight_longterm, bbr.bw_probe_up_rounds));
                    btl_service_ns = (MSS as f64 / BW_HI * 1e9).round() as u64;
                }

                // Record (inflight_longterm, bw_probe_up_rounds) once per PROBE_UP round-start after
                // the bump, and the round the first post-bump PROBE_UP began.
                if bumped && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) && bbr.round_start
                {
                    first_up_round.get_or_insert(bbr.round_count);
                    up_rounds.push((bbr.inflight_longterm, bbr.bw_probe_up_rounds));
                }

                // Full BW_HI rediscovered.
                if bumped && bbr.max_bw >= 0.97 * BW_HI {
                    discover_rounds = Some(bbr.round_count - first_up_round.unwrap_or(bump_round));
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // The flow was jumped 10x while genuinely in the low-rate regime (well below BW_HI).
        assert!(
            bumped,
            "flow never reached PROBE_BW with a finite inflight_longterm to bump"
        );
        assert!(
            bump_max_bw > 0.0 && bump_max_bw < 0.3 * BW_HI,
            "at the bump the flow should be in the low-rate regime, got max_bw {bump_max_bw}"
        );

        // The full 100 Mbit/s was discovered, and within a small, O(log(BDP)) number of PROBE_UP
        // round trips (BDP_HI is ~1041 packets, log2 ~= 10; the bound leaves generous headroom for
        // constant factors and the rounds where the paced sender briefly wasn't cwnd-limited).
        let discover_rounds = discover_rounds.expect("BBR never rediscovered the full 100 Mbit/s");
        assert!(
            discover_rounds <= 25,
            "expected O(log(BDP)) PROBE_UP rounds to rediscover BW_HI, took {discover_rounds}"
        );

        // The additive step added to inflight_longterm doubles each round trip: bw_probe_up_rounds
        // is raised once per cwnd-limited round (the `SMSS << bw_probe_up_rounds` slope), and the
        // per-round inflight_longterm increment grows geometrically as a result.
        let max_probe_up_rounds = up_rounds.iter().map(|&(_, r)| r).max().unwrap_or(0);
        assert!(
            max_probe_up_rounds >= 6,
            "the slope should be raised each cwnd-limited round; bw_probe_up_rounds only reached {max_probe_up_rounds}"
        );

        // Per-round inflight_longterm increments (over the rounds where growth actually occurred).
        let steps: Vec<u64> = up_rounds
            .windows(2)
            .map(|w| w[1].0.saturating_sub(w[0].0))
            .filter(|&d| d > 0)
            .collect();
        // Find the longest run of consecutive increments that each at least ~1.6x the previous:
        // the exponential doubling (a linear ramp would hold the step constant, ratio ~1).
        let mut best_run = 1usize;
        let mut run = 1usize;
        for w in steps.windows(2) {
            if w[1] as f64 >= 1.6 * w[0] as f64 {
                run += 1;
                best_run = best_run.max(run);
            } else {
                run = 1;
            }
        }
        assert!(
            best_run >= 4,
            "expected a sustained per-round doubling of the inflight_longterm step, \
             longest ~2x run was {best_run} over steps {steps:?}"
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum ExogenousLossPattern {
        Periodic,
        Burst,
        Randomized,
        BlockBalanced(u64),
    }

    impl ExogenousLossPattern {
        fn drops(self, packet_number: u64, percent: u64) -> bool {
            assert!((1..100).contains(&percent));
            match self {
                Self::Periodic => {
                    assert_eq!(100 % percent, 0);
                    let period = 100 / percent;
                    packet_number % period == period - 1
                }
                Self::Burst => packet_number % 100 >= 100 - percent,
                Self::Randomized => {
                    // Deterministic SplitMix64 output gives the simulator an independent-looking
                    // Bernoulli sequence without introducing a second RNG or a flaky test seed.
                    let mut sample = packet_number.wrapping_add(0x9e37_79b9_7f4a_7c15);
                    sample = (sample ^ (sample >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    sample = (sample ^ (sample >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    sample ^= sample >> 31;
                    sample % 10_000 < percent * 100
                }
                Self::BlockBalanced(seed) => {
                    // Each 100-packet block contains exactly `percent` losses, while an affine
                    // permutation and per-block SplitMix rotation vary their local round placement.
                    let block = packet_number / 100;
                    let mut rotation = block.wrapping_add(seed).wrapping_add(0x9e37_79b9_7f4a_7c15);
                    rotation = (rotation ^ (rotation >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    rotation = (rotation ^ (rotation >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    rotation ^= rotation >> 31;
                    ((packet_number % 100) * 37 + rotation % 100) % 100 < percent
                }
            }
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct ExogenousLossPoint {
        second: u64,
        goodput: f64,
        pacing_rate: f64,
        max_bw: f64,
        cwnd: u64,
        lost_packets: u64,
        resolved_packets: u64,
        state: BbrState,
        full_bw_reached: bool,
    }

    #[derive(Debug)]
    struct ExogenousLossRun {
        points: Vec<ExogenousLossPoint>,
        observed_loss: f64,
        budget_exhaustions: u64,
    }

    /// Drive the real controller through a constant-rate FIFO followed by a deterministic erasure
    /// stage. Lost packets consume bottleneck service before erasure, so neither pattern changes
    /// capacity, queue service, or RTT. Loss starts after an eight-second clean warm-up.
    fn run_sustained_exogenous_loss(
        config: Bbr3Config,
        pattern: ExogenousLossPattern,
        loss_percent: u64,
    ) -> ExogenousLossRun {
        run_sustained_exogenous_loss_scenario(config, pattern, loss_percent, None, 40)
    }

    fn run_sustained_exogenous_loss_scenario(
        config: Bbr3Config,
        pattern: ExogenousLossPattern,
        loss_percent: u64,
        service_step: Option<(u64, f64)>,
        total_seconds: u64,
    ) -> ExogenousLossRun {
        run_sustained_exogenous_loss_scenario_with_link(
            config,
            pattern,
            loss_percent,
            1_250_000.0,
            8,
            service_step,
            total_seconds,
        )
    }

    fn run_sustained_exogenous_loss_scenario_with_link(
        mut config: Bbr3Config,
        pattern: ExogenousLossPattern,
        loss_percent: u64,
        initial_service_bytes_per_second: f64,
        loss_start_second: u64,
        service_step: Option<(u64, f64)>,
        total_seconds: u64,
    ) -> ExogenousLossRun {
        const MSS: u64 = 1200;
        const RTT_NS: u64 = 100_000_000;
        const SAMPLE_NS: u64 = 1_000_000_000;
        let loss_start_ns = loss_start_second.saturating_mul(SAMPLE_NS);
        let total_ns = total_seconds.saturating_mul(SAMPLE_NS);

        struct InFlight {
            pn: u64,
            send_ns: u64,
            event_ns: u64,
            lost: bool,
        }

        config.probe_rng_seed = Some([0x5a; 16]);
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));
        let mut flight: VecDeque<InFlight> = VecDeque::new();
        let mut btl_free_ns = 0u64;
        let mut now_ns = 0u64;
        let mut next_send_ns = 0u64;
        let mut inflight = 0u64;
        let mut pn = 0u64;
        let mut next_sample_ns = SAMPLE_NS;
        let mut sample_delivered = 0u64;
        let mut lost_packets = 0u64;
        let mut resolved_packets = 0u64;
        let mut points = Vec::new();

        for _ in 0..5_000_000u64 {
            if now_ns >= total_ns {
                break;
            }
            let can_send = inflight + MSS <= bbr.window();
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_event = flight.front().map(|packet| packet.event_ns);
            let do_send = can_send && next_event.is_none_or(|event| next_send_ns <= event);
            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival_ns = send_ns + RTT_NS / 2;
                let service_start_ns = arrival_ns.max(btl_free_ns);
                let service_bw = service_step
                    .filter(|(at_second, _)| send_ns >= at_second.saturating_mul(SAMPLE_NS))
                    .map_or(initial_service_bytes_per_second, |(_, bandwidth)| bandwidth);
                let service_ns = (MSS as f64 / service_bw * 1e9).round() as u64;
                let finish_ns = service_start_ns + service_ns;
                btl_free_ns = finish_ns;
                let lost = send_ns >= loss_start_ns && pattern.drops(pn, loss_percent);
                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    event_ns: finish_ns + RTT_NS / 2,
                    lost,
                });
                next_send_ns =
                    send_ns + (MSS as f64 / bbr.pacing_rate.max(1.0) * 1e9).round() as u64;
                pn += 1;
            } else if let Some(packet) = flight.pop_front() {
                now_ns = now_ns.max(packet.event_ns);
                inflight -= MSS;
                let loss_stage = packet.send_ns >= loss_start_ns;
                if loss_stage {
                    resolved_packets += 1;
                }
                if packet.lost {
                    if loss_stage {
                        lost_packets += 1;
                    }
                    bbr.on_packet_lost(MSS as u16, packet.pn, SpaceId::Data, at(now_ns));
                } else {
                    rtt_est.update(
                        Duration::ZERO,
                        Duration::from_nanos(now_ns - packet.send_ns),
                    );
                    bbr.on_ack(
                        at(now_ns),
                        at(packet.send_ns),
                        MSS,
                        packet.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(packet.pn), SpaceId::Data);
                }
            } else {
                panic!("exogenous-loss simulation stalled without packets in flight");
            }

            while now_ns >= next_sample_ns {
                let delivered = bbr.delivered;
                points.push(ExogenousLossPoint {
                    second: next_sample_ns / SAMPLE_NS,
                    goodput: delivered.saturating_sub(sample_delivered) as f64,
                    pacing_rate: bbr.pacing_rate,
                    max_bw: bbr.max_bw,
                    cwnd: bbr.cwnd,
                    lost_packets,
                    resolved_packets,
                    state: bbr.state,
                    full_bw_reached: bbr.full_bw_reached,
                });
                sample_delivered = delivered;
                next_sample_ns += SAMPLE_NS;
            }
        }
        assert!(now_ns >= total_ns);
        ExogenousLossRun {
            points,
            observed_loss: lost_packets as f64 / resolved_packets.max(1) as f64,
            budget_exhaustions: bbr.loss_budget_exhaustions,
        }
    }

    fn mean_goodput(run: &ExogenousLossRun, start_second: u64, end_second: u64) -> f64 {
        let selected: Vec<f64> = run
            .points
            .iter()
            .filter(|point| (start_second..=end_second).contains(&point.second))
            .map(|point| point.goodput)
            .collect();
        assert!(!selected.is_empty());
        selected.iter().sum::<f64>() / selected.len() as f64
    }

    fn observed_loss_between(run: &ExogenousLossRun, start_second: u64, end_second: u64) -> f64 {
        let end = run
            .points
            .iter()
            .find(|point| point.second == end_second)
            .expect("loss window end");
        let before = run
            .points
            .iter()
            .find(|point| point.second == start_second.saturating_sub(1))
            .expect("loss window beginning");
        let lost = end.lost_packets.saturating_sub(before.lost_packets);
        let resolved = end.resolved_packets.saturating_sub(before.resolved_packets);
        lost as f64 / resolved.max(1) as f64
    }

    fn exogenous_goodput_model_floor(observed_loss: f64, service_bytes_per_second: f64) -> f64 {
        let probe_rtt_duty =
            1.0 - (PROBE_RTT_DURATION_MS as f64 / 1_000.0) / PROBE_RTT_INTERVAL_SEC as f64;
        let pacing_duty = 1.0 - PACING_MARGIN_PERCENT / 100.0;
        service_bytes_per_second * (1.0 - observed_loss) * probe_rtt_duty * pacing_duty
    }

    fn assert_exogenous_goodput_model(
        goodput: f64,
        observed_loss: f64,
        service_bytes_per_second: f64,
        window_quantum: f64,
    ) {
        let floor = exogenous_goodput_model_floor(observed_loss, service_bytes_per_second);
        let ceiling = service_bytes_per_second * (1.0 - observed_loss);
        assert!(
            goodput + window_quantum >= floor && goodput <= ceiling + window_quantum,
            "goodput {goodput} outside physical/model interval [{floor}, {ceiling}]",
        );
    }

    #[test]
    fn sustained_exogenous_loss_reproduces_progressive_decline_without_a_floor() {
        for pattern in [ExogenousLossPattern::Periodic, ExogenousLossPattern::Burst] {
            let run = run_sustained_exogenous_loss(draft_bbr3_config(), pattern, 5);
            let early = mean_goodput(&run, 9, 13);
            let late = mean_goodput(&run, 36, 40);
            eprintln!(
                "{pattern:?}: loss={:.4}, early={:.3}Mbps, late={:.3}Mbps, trace={:?}",
                run.observed_loss,
                early * 8.0 / 1e6,
                late * 8.0 / 1e6,
                run.points
                    .iter()
                    .map(|point| (
                        point.second,
                        point.goodput * 8.0 / 1e6,
                        point.pacing_rate * 8.0 / 1e6,
                        point.max_bw * 8.0 / 1e6,
                        point.cwnd,
                    ))
                    .collect::<Vec<_>>()
            );
            assert!(late < 0.85 * early);
        }
    }

    #[test]
    fn explicit_loss_floor_sustains_periodic_and_burst_erasure() {
        for pattern in [ExogenousLossPattern::Periodic, ExogenousLossPattern::Burst] {
            let mut config = Bbr3Config::default();
            config.loss_compensation_floor(0.05);
            let run = run_sustained_exogenous_loss(config, pattern, 5);
            let early = mean_goodput(&run, 9, 13);
            let late = mean_goodput(&run, 36, 40);
            eprintln!(
                "floor/{pattern:?}: loss={:.4}, early={:.3}Mbps, late={:.3}Mbps, trace={:?}",
                run.observed_loss,
                early * 8.0 / 1e6,
                late * 8.0 / 1e6,
                run.points
                    .iter()
                    .map(|point| (
                        point.second,
                        point.goodput * 8.0 / 1e6,
                        point.pacing_rate * 8.0 / 1e6,
                        point.max_bw * 8.0 / 1e6,
                        point.cwnd,
                    ))
                    .collect::<Vec<_>>()
            );
            let late_loss = observed_loss_between(&run, 36, 40);
            let window_quantum = 2.0 * BASE_DATAGRAM_SIZE as f64 / 5.0;
            assert_exogenous_goodput_model(late, late_loss, 1_250_000.0, window_quantum);
            assert_eq!(run.budget_exhaustions, 0);
        }
    }

    #[test]
    fn mptunnel_default_ten_percent_compensation_sustains_ten_percent_erasure() {
        for pattern in [
            ExogenousLossPattern::Periodic,
            ExogenousLossPattern::Burst,
            ExogenousLossPattern::Randomized,
            ExogenousLossPattern::BlockBalanced(0),
        ] {
            let run = run_sustained_exogenous_loss(mptunnel_loss_profile_config(), pattern, 10);
            let early = mean_goodput(&run, 9, 13);
            let late = mean_goodput(&run, 36, 40);
            eprintln!(
                "default/{pattern:?}: loss={:.4}, early={:.3}Mbps, late={:.3}Mbps",
                run.observed_loss,
                early * 8.0 / 1e6,
                late * 8.0 / 1e6,
            );
            let late_loss = observed_loss_between(&run, 36, 40);
            let window_quantum = 2.0 * BASE_DATAGRAM_SIZE as f64 / 5.0;
            assert_exogenous_goodput_model(late, late_loss, 1_250_000.0, window_quantum);
            assert_eq!(run.budget_exhaustions, 0);
        }
    }

    #[test]
    fn mptunnel_default_budget_rejects_sustained_twenty_percent_loss() {
        let run = run_sustained_exogenous_loss(
            mptunnel_loss_profile_config(),
            ExogenousLossPattern::BlockBalanced(20),
            20,
        );
        assert!(run.budget_exhaustions > 0);
    }

    #[test]
    fn mptunnel_default_compensation_sustains_randomized_eleven_percent_erasure() {
        let run = run_sustained_exogenous_loss(
            mptunnel_loss_profile_config(),
            ExogenousLossPattern::Randomized,
            11,
        );
        let early = mean_goodput(&run, 9, 13);
        let late = mean_goodput(&run, 36, 40);
        eprintln!(
            "default/Randomized: loss={:.4}, exhaustions={}, early={:.3}Mbps, late={:.3}Mbps, trace={:?}",
            run.observed_loss,
            run.budget_exhaustions,
            early * 8.0 / 1e6,
            late * 8.0 / 1e6,
            run.points
                .iter()
                .map(|point| (
                    point.second,
                    point.goodput * 8.0 / 1e6,
                    point.pacing_rate * 8.0 / 1e6,
                    point.max_bw * 8.0 / 1e6,
                    point.cwnd,
                ))
                .collect::<Vec<_>>()
        );
        let late_loss = observed_loss_between(&run, 36, 40);
        let window_quantum = 2.0 * BASE_DATAGRAM_SIZE as f64 / 5.0;
        let boundary = 1.0 - (1.0 - 0.10) * (1.0 - LOSS_THRESH);
        assert!(
            late_loss > 0.10 && late_loss < boundary,
            "randomized late loss {late_loss} did not exercise residual headroom (0.10, {boundary})",
        );
        assert_exogenous_goodput_model(late, late_loss, 1_250_000.0, window_quantum);
        assert_eq!(run.budget_exhaustions, 0);
    }

    #[test]
    fn mptunnel_default_cold_start_acquires_service_under_authorized_random_loss() {
        const SERVICE_BYTES_PER_SECOND: f64 = 62_500_000.0;
        let run = run_sustained_exogenous_loss_scenario_with_link(
            mptunnel_loss_profile_config(),
            ExogenousLossPattern::Randomized,
            11,
            SERVICE_BYTES_PER_SECOND,
            0,
            None,
            5,
        );
        eprintln!(
            "cold-green: loss={:.4} exhaustions={} points={:?}",
            run.observed_loss, run.budget_exhaustions, run.points
        );
        let boundary = 1.0 - (1.0 - 0.10) * (1.0 - LOSS_THRESH);
        assert!(
            run.observed_loss > 0.10 && run.observed_loss < boundary,
            "cold randomized loss {} did not exercise residual headroom (0.10, {boundary})",
            run.observed_loss,
        );
        let transition = run
            .points
            .iter()
            .find(|point| point.full_bw_reached)
            .expect("authorized cold acquisition never left Startup");
        assert_ne!(transition.state, BbrState::Startup);
        assert!(
            transition.max_bw >= 0.8 * SERVICE_BYTES_PER_SECOND,
            "authorized startup loss prematurely ended bandwidth acquisition: {:?}",
            run.points,
        );
        assert!(run.points.iter().all(|point| {
            !point.full_bw_reached || point.max_bw >= 0.8 * SERVICE_BYTES_PER_SECOND
        }));
        let late = mean_goodput(&run, 4, 5);
        let late_loss = observed_loss_between(&run, 4, 5);
        let window_quantum = 2.0 * BASE_DATAGRAM_SIZE as f64 / 2.0;
        assert_exogenous_goodput_model(late, late_loss, SERVICE_BYTES_PER_SECOND, window_quantum);
    }

    #[test]
    fn mptunnel_default_rediscovers_bandwidth_with_randomized_loss() {
        let run = run_sustained_exogenous_loss_scenario(
            mptunnel_loss_profile_config(),
            ExogenousLossPattern::Randomized,
            11,
            Some((20, 12_500_000.0)),
            60,
        );
        let before = mean_goodput(&run, 16, 20);
        let recovered = mean_goodput(&run, 56, 60);
        eprintln!(
            "step/Randomized: loss={:.4}, exhaustions={}, before={:.3}Mbps, recovered={:.3}Mbps, trace={:?}",
            run.observed_loss,
            run.budget_exhaustions,
            before * 8.0 / 1e6,
            recovered * 8.0 / 1e6,
            run.points
                .iter()
                .map(|point| (
                    point.second,
                    point.goodput * 8.0 / 1e6,
                    point.pacing_rate * 8.0 / 1e6,
                    point.max_bw * 8.0 / 1e6,
                    point.cwnd,
                ))
                .collect::<Vec<_>>()
        );
        const STEPPED_SERVICE_BYTES_PER_SECOND: f64 = 12_500_000.0;
        const ONE_MSS_PER_RTT: f64 = 1200.0 / 0.1;
        let final_max_bw = run.points.last().map_or(0.0, |point| point.max_bw);
        assert!(
            final_max_bw + ONE_MSS_PER_RTT >= STEPPED_SERVICE_BYTES_PER_SECOND
                && final_max_bw <= STEPPED_SERVICE_BYTES_PER_SECOND + ONE_MSS_PER_RTT,
            "controller failed to rediscover recovered service: max_bw {final_max_bw}"
        );
        let late_loss = observed_loss_between(&run, 56, 60);
        let window_quantum = 2.0 * BASE_DATAGRAM_SIZE as f64 / 5.0;
        assert!(
            late_loss > 0.10 && late_loss < 1.0 - (1.0 - 0.10) * (1.0 - LOSS_THRESH),
            "stepped randomized late loss {late_loss} did not exercise residual headroom",
        );
        assert_exogenous_goodput_model(
            recovered,
            late_loss,
            STEPPED_SERVICE_BYTES_PER_SECOND,
            window_quantum,
        );
        assert_eq!(run.budget_exhaustions, 0);
    }

    /// A.16: Genuine congestion response followed by capacity recovery without restart.
    /// One always-backlogged controller runs over a finite FIFO at 100 Mbit/s, is cut to 10 Mbit/s
    /// until real tail drop drives both the short- and long-term models down, then has the original
    /// service restored without resetting the controller, queue, packet sequence, or flight.
    /// The low-rate compensated estimate may rise to service/(1-p0), while the clean restored
    /// window must remain within one MSS/RTT of physical service on every observation. Recovered
    /// goodput is bounded by the configured ProbeRTT/pacing duty and physical service.
    fn run_max_bw_adapts_down_after_10x_decrease(loss_compensation_floor: Option<f64>) {
        const MSS: u64 = 1200;
        const RTT_NS: u64 = 100_000_000;
        const BW_HI: f64 = 12_500_000.0;
        const BW_LO: f64 = 1_250_000.0;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        const RECOVERY_WINDOW_NS: u64 = PROBE_RTT_INTERVAL_SEC * 1_000_000_000;
        const BUFFER_BYTES: f64 = BW_HI * (RTT_NS as f64 / 1e9);
        let high_service_ns = (MSS as f64 / BW_HI * 1e9).round() as u64;
        let low_service_ns = (MSS as f64 / BW_LO * 1e9).round() as u64;
        let high_service = MSS as f64 * 1e9 / high_service_ns as f64;
        let low_service = MSS as f64 * 1e9 / low_service_ns as f64;
        let rate_quantum = MSS as f64 / (RTT_NS as f64 / 1e9);
        let delivery_correction = 1.0 - loss_compensation_floor.unwrap_or(0.0);
        let high_model_ceiling = high_service / delivery_correction;
        let low_model_ceiling = low_service / delivery_correction;

        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let mut config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        if let Some(value) = loss_compensation_floor {
            config.loss_compensation_floor(value);
        }
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            // time this packet resolves: its ACK arrival, or (for a tail drop) the instant its
            // loss is detected.
            event_ns: u64,
            lost: bool,
            post_restore: bool,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        let mut btl_service_ns = high_service_ns;
        let mut cut = false;
        let mut restored = false;
        let mut cut_max_bw = 0.0f64;
        let mut cut_round: u64 = 0;
        let mut cut_delivered: u64 = 0;
        let mut exhaustions_at_cut: u64 = 0;
        let mut min_shortterm_after = f64::INFINITY;
        let mut post_cut_tail_drop_bytes: u64 = 0;
        let mut low_max_bw: Option<f64> = None;
        let mut restore_round: u64 = 0;
        let mut restore_delivered: u64 = 0;
        let mut recovery_window_start: Option<(u64, u64, u64)> = None;
        let mut recovery_window_end_delivered: Option<u64> = None;
        let mut recovery_window_tail_drop_bytes: u64 = 0;
        let mut recovery_window_min_bw = f64::INFINITY;
        let mut recovery_window_max_bw = 0.0f64;

        for _ in 0..5_000_000 {
            let cwnd = bbr.window();
            // Always-backlogged, paced sender, as in A.15. Report the cwnd-blocked signal exactly
            // as the connection layer does whenever the window (not pacing) stops the next send.
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.event_ns);
            let do_send = can_send && next_ack.is_none_or(|ev| next_send_ns <= ev);

            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                // Bytes already queued behind the bottleneck when this packet arrives. A tail drop
                // occurs if the standing queue already exceeds the buffer.
                let queue_bytes = service_start.saturating_sub(arrival) as f64
                    / btl_service_ns as f64
                    * MSS as f64;
                let lost = queue_bytes > BUFFER_BYTES;
                if lost && cut && !restored {
                    post_cut_tail_drop_bytes = post_cut_tail_drop_bytes.saturating_add(MSS);
                }
                if lost && recovery_window_start.is_some() {
                    recovery_window_tail_drop_bytes =
                        recovery_window_tail_drop_bytes.saturating_add(MSS);
                }

                let event_ns = if lost {
                    // Dropped: never served, so the bottleneck is not advanced. Its loss is detected
                    // roughly when the packets around it would have been served/acked.
                    service_start + RET_NS
                } else {
                    let finish = service_start + btl_service_ns;
                    btl_free_ns = finish;
                    finish + RET_NS
                };

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    event_ns,
                    lost,
                    post_restore: restored,
                });
                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.event_ns);
                inflight -= MSS;
                if p.lost {
                    let transaction =
                        bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                    bbr.on_congestion_event(
                        at(now_ns),
                        at(p.send_ns),
                        false,
                        false,
                        MSS,
                        p.pn,
                        SpaceId::Data,
                    );
                    if let Some(transaction) = transaction {
                        retire_test_transaction(&mut bbr, transaction);
                    }
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }

                if !cut
                    && matches!(bbr.state, BbrState::ProbeBw(_))
                    && (high_service - rate_quantum..=high_model_ceiling + rate_quantum)
                        .contains(&bbr.max_bw)
                {
                    cut = true;
                    cut_max_bw = bbr.max_bw;
                    cut_round = bbr.round_count;
                    cut_delivered = bbr.delivered;
                    exhaustions_at_cut = bbr.loss_budget_exhaustions;
                    btl_service_ns = low_service_ns;
                }

                if cut && !restored {
                    if bbr.bw_shortterm.is_finite() {
                        min_shortterm_after = min_shortterm_after.min(bbr.bw_shortterm);
                    }
                    let genuine_response = post_cut_tail_drop_bytes > 0
                        && min_shortterm_after < cut_max_bw
                        && (loss_compensation_floor.is_none()
                            || bbr.loss_budget_exhaustions > exhaustions_at_cut);
                    if genuine_response
                        && (low_service - rate_quantum..=low_model_ceiling + rate_quantum)
                            .contains(&bbr.max_bw)
                    {
                        low_max_bw = Some(bbr.max_bw);
                        restored = true;
                        restore_round = bbr.round_count;
                        restore_delivered = bbr.delivered;
                        btl_service_ns = high_service_ns;
                    }
                }

                if restored {
                    let high_rediscovered = (high_service - rate_quantum
                        ..=high_service + rate_quantum)
                        .contains(&bbr.max_bw);
                    let old_flight_drained = flight
                        .iter()
                        .all(|packet| packet.post_restore && !packet.lost);
                    if recovery_window_start.is_none() && high_rediscovered && old_flight_drained {
                        recovery_window_start =
                            Some((now_ns, bbr.delivered, bbr.loss_budget_exhaustions));
                    }
                    if recovery_window_start.is_some() {
                        recovery_window_min_bw = recovery_window_min_bw.min(bbr.max_bw);
                        recovery_window_max_bw = recovery_window_max_bw.max(bbr.max_bw);
                    }
                    if let Some((start_ns, _, _)) = recovery_window_start {
                        if now_ns >= start_ns.saturating_add(RECOVERY_WINDOW_NS) {
                            recovery_window_end_delivered = Some(bbr.delivered);
                            break;
                        }
                    }
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        assert!(cut, "flow never reached PROBE_BW at the high rate to cut");
        assert!(
            post_cut_tail_drop_bytes > 0,
            "the cut produced no genuine tail drop"
        );
        assert!(
            min_shortterm_after < cut_max_bw,
            "short-term loss response never engaged"
        );
        if loss_compensation_floor.is_some() {
            assert!(
                bbr.loss_budget_exhaustions > exhaustions_at_cut,
                "the compensated budget never classified the genuine congestion"
            );
        }
        let low_max_bw = low_max_bw.expect("controller never converged to reduced service");
        assert!(
            (low_service - rate_quantum..=low_model_ceiling + rate_quantum).contains(&low_max_bw),
            "low-service estimate {low_max_bw} is outside the corrected service model"
        );
        assert!(restore_delivered > cut_delivered && restore_round > cut_round);
        let (window_start_ns, window_start_delivered, exhaustions_at_recovery) =
            recovery_window_start.expect("controller never rediscovered restored service");
        let window_end_delivered =
            recovery_window_end_delivered.expect("recovered observation window did not finish");
        assert!(bbr.delivered > restore_delivered && bbr.round_count > restore_round);
        let recovered_bw = high_service - rate_quantum..=high_service + rate_quantum;
        assert!(
            recovered_bw.contains(&recovery_window_min_bw)
                && recovered_bw.contains(&recovery_window_max_bw),
            "recovered max_bw left the physical-service band: [{recovery_window_min_bw}, {recovery_window_max_bw}]",
        );
        if loss_compensation_floor.is_some() {
            assert_eq!(recovery_window_tail_drop_bytes, 0);
            assert_eq!(bbr.loss_budget_exhaustions, exhaustions_at_recovery);
        }

        let window_seconds = RECOVERY_WINDOW_NS as f64 / 1e9;
        let recovered_goodput =
            window_end_delivered.saturating_sub(window_start_delivered) as f64 / window_seconds;
        let probe_rtt_duty =
            1.0 - (PROBE_RTT_DURATION_MS as f64 / 1_000.0) / PROBE_RTT_INTERVAL_SEC as f64;
        let pacing_duty = 1.0 - PACING_MARGIN_PERCENT / 100.0;
        let goodput_floor = high_service * probe_rtt_duty * pacing_duty;
        let window_quantum = MSS as f64 / window_seconds;
        assert!(
            recovered_goodput + window_quantum >= goodput_floor
                && recovered_goodput <= high_service + window_quantum,
            "recovered goodput {recovered_goodput} outside model [{goodput_floor}, {high_service}]"
        );
        assert!(now_ns >= window_start_ns.saturating_add(RECOVERY_WINDOW_NS));
    }

    #[test]
    fn max_bw_adapts_down_after_10x_decrease() {
        run_max_bw_adapts_down_after_10x_decrease(None);
    }

    #[test]
    fn mptunnel_loss_profile_preserves_10x_step_down_response() {
        run_max_bw_adapts_down_after_10x_decrease(Some(0.10));
    }

    /// A.17: Handling token bucket policers.
    /// Exercises the short-term loss response (`init_lower_bounds` + `loss_lower_bounds`, driven from
    /// `adapt_lower_bounds_from_congestion`) settling the flow to a token-bucket policer's token rate:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.3-8>
    ///
    /// A token-bucket policer is not a queue. It holds a bucket of `BURST` bytes that refills at the
    /// token rate, admits a packet only if a token is available, and *drops* (never buffers) any
    /// packet that arrives with the bucket empty. This is the classic BBR failure mode: during the
    /// initial burst every packet passes at line rate, so BBR's `max_bw` filter latches onto a
    /// delivery rate well above the token rate; once the burst is spent the policer starts dropping,
    /// and (because the policer adds no delay, so RTT never grows and there is no queueing signal)
    /// only the short-term model's loss response can pull the flow back down to the token rate.
    ///
    ///  1. The short-term model reacts within the PROBE_BW cruise/down cycle. A loss round there runs
    ///     `init_lower_bounds` (seeding `bw_shortterm`/`inflight_shortterm` finite from the current
    ///     `max_bw`/`cwnd`) then `loss_lower_bounds`, decaying `bw_shortterm` by `BETA` toward the
    ///     measured `bw_latest` and `inflight_shortterm` by `BETA` toward `inflight_latest`. Because
    ///     `bw = min(max_bw, bw_shortterm)` and the window is capped at `inflight_shortterm`, this
    ///     throttles pacing and inflight even though the stale-high `max_bw` never moves.
    ///  2. Repeated across cycles the short-term bounds settle the flow so its send rate matches the
    ///     token rate: the bucket stays near empty but drops become rare rather than continuous.
    ///
    /// Bespoke single-bottleneck loop in the spirit of A.15/A.16, with the FIFO buffer replaced by a
    /// token bucket (refill at `TOKEN_RATE`, cap `BURST`, no queue). A packet passes iff a token is
    /// available on arrival, otherwise it is dropped with only propagation delay (no serialization,
    /// no queueing), so RTT is constant and loss is the only congestion signal. Run for a fixed
    /// simulated duration; the last `WINDOW_NS` is the stable-point measurement window.
    ///
    /// Asserts:
    ///  - the flow reaches PROBE_BW (past STARTUP) with a burst-inflated `max_bw` above the token rate;
    ///  - once the burst is exhausted and the policer drops, the short-term model engages:
    ///    `bw_shortterm` drops below the stale-high `max_bw` and `inflight_shortterm` becomes finite;
    ///  - the flow settles to a stable operating point conforming to the token rate: over the late
    ///    window the delivered goodput tracks `TOKEN_RATE` and the loss rate stays low (no excessive
    ///    continuous loss).
    fn run_probe_bw_settles_to_token_rate_under_policer(loss_compensation_floor: Option<f64>) {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;
        /// policer token (fill) rate: 10 Mbit/s in bytes/sec
        const TOKEN_RATE: f64 = 1_250_000.0;
        /// initial (and maximum) bucket depth in bytes. ~2 BDP of the token rate: big enough that
        /// STARTUP's ramp passes cleanly (the flow reaches PROBE_BW with a healthy, burst-inflated
        /// bw estimate), small enough that continued over-sending in PROBE_BW spends it and exposes
        /// the policer.
        const BURST: f64 = 2.0 * TOKEN_RATE * (RTT_NS as f64 / 1e9);
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// total simulated time and the trailing stable-point measurement window.
        const TOTAL_NS: u64 = 20_000_000_000;
        const WINDOW_NS: u64 = 5_000_000_000;

        // Seed the probe RNG so the PROBE_BW cycle timing is deterministic.
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let mut config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        if let Some(value) = loss_compensation_floor {
            config.loss_compensation_floor(value);
        }
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            // time this packet resolves: its ACK arrival, or (for a policed drop) the instant its
            // loss is detected.
            event_ns: u64,
            lost: bool,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Token bucket: starts full, refills at TOKEN_RATE up to BURST, drained MSS per admitted
        // packet. Advanced by packet arrival time (send_ns + FWD_NS), which is monotonic in send_ns.
        let mut tokens: f64 = BURST;
        let mut last_refill_ns: u64 = 0;

        let mut reached_probe_bw = false;
        // max_bw captured when PROBE_BW is first reached (the burst-inflated operating point).
        let mut max_bw_at_probe_bw = 0.0f64;
        // short-term model signals after the burst first drives loss in PROBE_BW.
        let mut min_shortterm_after = f64::INFINITY;
        let mut inflight_shortterm_engaged = false;

        // late-window goodput/loss accounting.
        let mut win_start_ns: Option<u64> = None;
        let mut win_last_ns: u64 = 0;
        let mut win_acked: u64 = 0;
        let mut win_lost: u64 = 0;

        for _ in 0..50_000_000 {
            if now_ns >= TOTAL_NS {
                break;
            }
            let cwnd = bbr.window();
            // Always-backlogged, paced sender, as in A.15/A.16. Report the cwnd-blocked signal
            // exactly as the connection layer does whenever the window (not pacing) stops the send.
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.event_ns);
            let do_send = can_send && next_ack.is_none_or(|ev| next_send_ns <= ev);

            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;

                // Refill the bucket up to its arrival time, cap at BURST, then admit-or-drop.
                tokens = (tokens + TOKEN_RATE * (arrival - last_refill_ns) as f64 / 1e9).min(BURST);
                last_refill_ns = arrival;
                let lost = tokens < MSS as f64;
                if !lost {
                    tokens -= MSS as f64;
                }
                // Policer adds no queueing/serialization delay: passed packets are acked, dropped
                // packets are detected, purely after propagation.
                let event_ns = arrival + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    event_ns,
                    lost,
                });
                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.event_ns);
                inflight -= MSS;
                if p.lost {
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }

                if !reached_probe_bw && matches!(bbr.state, BbrState::ProbeBw(_)) {
                    reached_probe_bw = true;
                    max_bw_at_probe_bw = bbr.max_bw;
                }
                // After PROBE_BW, watch the short-term model react to the policer's drops.
                if reached_probe_bw {
                    if bbr.bw_shortterm.is_finite() {
                        min_shortterm_after = min_shortterm_after.min(bbr.bw_shortterm);
                    }
                    if bbr.inflight_shortterm != u64::MAX {
                        inflight_shortterm_engaged = true;
                    }
                }

                // Late-window goodput/loss accounting.
                if now_ns >= TOTAL_NS - WINDOW_NS {
                    win_start_ns.get_or_insert(now_ns);
                    win_last_ns = now_ns;
                    if p.lost {
                        win_lost += MSS;
                    } else {
                        win_acked += MSS;
                    }
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let win_start = win_start_ns.expect("no packets resolved in the measurement window");
        let win_secs = (win_last_ns - win_start) as f64 / 1e9;
        let goodput = win_acked as f64 / win_secs.max(1e-9);
        let loss_rate = win_lost as f64 / (win_acked + win_lost).max(1) as f64;

        // The flow reached PROBE_BW past STARTUP, with a burst-inflated max_bw above the token rate.
        assert!(reached_probe_bw, "flow never reached PROBE_BW");
        assert!(
            max_bw_at_probe_bw > TOKEN_RATE,
            "the burst should inflate max_bw above the token rate on reaching PROBE_BW, got {max_bw_at_probe_bw}"
        );

        // The short-term model engaged on the policer's drops: bw_shortterm fell below the stale-high
        // max_bw (throttling via bw = min(max_bw, bw_shortterm)), and inflight_shortterm went finite
        // (capping the window).
        assert!(
            min_shortterm_after < max_bw_at_probe_bw,
            "bw_shortterm should drop below the stale-high max_bw {max_bw_at_probe_bw}, got {min_shortterm_after}"
        );
        assert!(
            inflight_shortterm_engaged,
            "inflight_shortterm should become finite when the policer drops packets"
        );

        // goodput tracks TOKEN_RATE, loss stays low. The lower bound is load-bearing (BBR
        // keeps the pipe full); the upper bound is the policer's own cap, so it corroborates
        // rather than tests BBR.
        assert!(
            (0.75 * TOKEN_RATE..=1.25 * TOKEN_RATE).contains(&goodput),
            "late-window goodput should track the token rate, got {goodput} ({:.2}x)",
            goodput / TOKEN_RATE
        );
        assert!(
            loss_rate <= 0.10,
            "policer loss should settle to a low rate, got {loss_rate}"
        );
    }

    #[test]
    fn probe_bw_settles_to_token_rate_under_policer() {
        run_probe_bw_settles_to_token_rate_under_policer(None);
    }

    #[test]
    fn mptunnel_loss_profile_preserves_token_bucket_response() {
        run_probe_bw_settles_to_token_rate_under_policer(Some(0.10));
    }

    /// A.18: Handling spurious Fast Recovery (the loss-undo path).
    /// Exercises `save_state_upon_loss` (BBRSaveStateUponLoss) and `on_spurious_congestion_event`
    /// (BBRHandleSpuriousLossDetection):
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.11>
    ///
    /// Packet reordering (later packets delivered while earlier ones sit apparently missing) makes
    /// the transport's loss detector declare a Fast Recovery that never really happened: the "lost"
    /// packets were only reordered, and arrive (or are DSACK'd) shortly after. BBR guards against this
    /// by snapshotting the pre-loss model once when RFC 9002 starts the recovery episode and
    /// restoring it if the transport later reports the episode spurious (in QUIC, the original
    /// packet's delivery is confirmed by packet number / a DSACK-equivalent, so the retransmission was
    /// spurious). The connection layer signals this via `Controller::on_spurious_congestion_event`.
    ///
    /// The reordering is introduced while the flow is in PROBE_UP:
    ///  1. Reach PROBE_UP loss-free, so the short-term model is at its reset sentinels
    ///     (`bw_shortterm` = +inf, `inflight_shortterm` = u64::MAX) and `inflight_longterm` is still
    ///     u64::MAX (only a loss makes it finite). Snapshot those.
    ///  2. Declare the oldest still-in-flight packets lost, a reordering picture: later packets are
    ///     being delivered while these earlier ones look missing. Feed them one at a time until the
    ///     accumulated loss trips `is_inflight_too_high` (> `LOSS_THRESH` of tx_in_flight): that runs
    ///     `handle_inflight_too_high`, which clamps `inflight_longterm` to a finite value and moves
    ///     PROBE_UP -> PROBE_DOWN and marks `undo_state = Some(PROBE_UP)`. Later loss declarations in
    ///     the same recovery episode retain the original model snapshot and transition marker.
    ///  3. The transport detects the loss was spurious -> `on_spurious_congestion_event`.
    ///
    /// Asserts:
    ///  - `save_state_upon_loss` captured the pre-loss model and `handle_inflight_too_high` marked
    ///    `undo_state = Some(PROBE_UP)` for the loss-induced transition.
    ///  - the spurious Fast Recovery actually moved the flow off PROBE_UP and clamped
    ///    `inflight_longterm` finite.
    ///  - `on_spurious_congestion_event` restored the saved model: `bw_shortterm`/`inflight_shortterm`
    ///    to `max(current, undo)` (their +inf/u64::MAX sentinels) and `inflight_longterm` back to
    ///    u64::MAX, restarted the probe through PROBE_REFILL, and cleared the undo marker.
    ///
    /// Note on the short-term fields: for a spurious episode that restores to PROBE_UP they are
    /// necessarily at their sentinels. `adapt_lower_bounds_from_congestion` skips PROBE_UP, so no
    /// loss taken in PROBE_UP moves them. The meaningful restored quantities here are
    /// `inflight_longterm` and the state; the short-term fields are verified saved and restored at
    /// their reset sentinels.
    #[test]
    fn probe_up_restores_state_on_spurious_loss_detection() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;
        /// bottleneck bandwidth: 10 Mbit/s in bytes/sec. Modest BDP keeps `LOSS_THRESH` (2% of
        /// tx_in_flight) small, so a short reordering burst trips `is_inflight_too_high`.
        const BW: f64 = 1_250_000.0;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;

        // Seed the probe RNG so the PROBE_BW cycle timing (hence when PROBE_UP is entered) is
        // deterministic.
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Pre-loss PROBE_UP snapshot, taken the first time the flow is in PROBE_UP,
        // before any reordering is introduced.
        let mut pre: Option<ModelSnapshot> = None;
        // Set once the reordering-induced loss has moved the flow off PROBE_UP; carries the
        // undo snapshot + post-loss state/inflight_longterm for the assertions below.
        let mut episode: Option<LossEpisode> = None;

        for _ in 0..5_000_000 {
            if episode.is_some() {
                break;
            }
            let cwnd = bbr.window();
            // Always-backlogged, paced sender (as in A.15/A.16/A.17): report the cwnd-blocked signal
            // exactly as the connection layer does whenever the window (not pacing) stops the send.
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.ack_ns);
            // Once in PROBE_UP we stop sending and drain the reordering burst out of the queue, so a
            // send is only due while we have not yet snapshotted PROBE_UP.
            let do_send =
                pre.is_none() && can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });
                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;

                // First time in PROBE_UP: snapshot the pre-loss model, then stop sending and begin
                // introducing reordering on the packets already in flight.
                if pre.is_none() && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    pre = Some((
                        bbr.state,
                        bbr.bw_shortterm,
                        bbr.inflight_shortterm,
                        bbr.inflight_longterm,
                    ));
                }
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;

                // Before PROBE_UP: normal delivery, ramping the flow up.
                // In PROBE_UP: introduce reordering by declaring the oldest still-in-flight packets
                // lost (later packets are being delivered while these look missing). Keep declaring
                // until the accumulated loss trips is_inflight_too_high and the flow leaves PROBE_UP;
                // these declarations are spurious: the packets were only reordered.
                let reordering =
                    pre.is_some() && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up);
                if reordering {
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));

                    // The moment handle_inflight_too_high moves us off PROBE_UP, record the episode:
                    // recovery entry captured the model once, and the loss-induced transition marked
                    // undo_state = Some(PROBE_UP).
                    if bbr.state != BbrState::ProbeBw(ProbeBwSubstate::Up) {
                        episode = Some((
                            (
                                bbr.undo_state,
                                bbr.undo_bw_shortterm,
                                bbr.undo_inflight_shortterm,
                                bbr.undo_inflight_longterm,
                            ),
                            bbr.state,
                            bbr.inflight_longterm,
                        ));
                    }
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let (pre_state, pre_bw_st, pre_inflight_st, pre_inflight_lt) =
            pre.expect("flow never reached PROBE_UP");
        let ((undo_state, undo_bw_st, undo_inflight_st, undo_inflight_lt), post_state, post_lt) =
            episode.expect("reordering never triggered a Fast Recovery out of PROBE_UP");

        // The pre-loss PROBE_UP model was at its reset sentinels (loss-free ramp).
        assert_eq!(pre_state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert_eq!(
            pre_bw_st,
            f64::INFINITY,
            "bw_shortterm should be at its reset sentinel entering PROBE_UP"
        );
        assert_eq!(
            pre_inflight_st,
            u64::MAX,
            "inflight_shortterm should be at its reset sentinel entering PROBE_UP"
        );
        assert_eq!(
            pre_inflight_lt,
            u64::MAX,
            "inflight_longterm should still be unset (u64::MAX) before any loss"
        );

        // Recovery entry captured the pre-loss model and the loss-induced transition marked UP.
        assert_eq!(
            undo_state,
            Some(BbrState::ProbeBw(ProbeBwSubstate::Up)),
            "loss-induced exit should mark BBR.undo_state = Some(PROBE_UP)"
        );
        assert_eq!(
            undo_bw_st, pre_bw_st,
            "save_state_upon_loss should have saved BBR.bw_shortterm"
        );
        assert_eq!(
            undo_inflight_st, pre_inflight_st,
            "save_state_upon_loss should have saved BBR.inflight_shortterm to undo_inflight_shortterm"
        );
        assert_eq!(
            undo_inflight_lt, pre_inflight_lt,
            "save_state_upon_loss should have saved BBR.inflight_longterm to undo_inflight_longterm"
        );

        // The spurious Fast Recovery actually moved the flow off PROBE_UP (into PROBE_DOWN) and
        // clamped inflight_longterm to a finite value.
        assert_eq!(
            post_state,
            BbrState::ProbeBw(ProbeBwSubstate::Down),
            "the loss should drive PROBE_UP -> PROBE_DOWN via handle_inflight_too_high"
        );
        assert!(
            post_lt < u64::MAX,
            "handle_inflight_too_high should clamp inflight_longterm finite, got u64::MAX"
        );

        // The transport detects the loss was spurious (original packet delivered; the Fast Recovery
        // should never have happened) and reports it.
        let transaction = bbr
            .undo_transaction
            .expect("Fast Recovery snapshot must own a recovery transaction");
        assert!(bbr.on_spurious_congestion_event(transaction));

        // Spurious recovery restores the saved model and restarts probing through REFILL.
        assert_eq!(
            bbr.state,
            BbrState::ProbeBw(ProbeBwSubstate::Refill),
            "on_spurious_congestion_event should restart the probe through PROBE_REFILL"
        );
        assert_eq!(bbr.undo_state, None);
        assert_eq!(
            bbr.inflight_longterm,
            u64::MAX,
            "inflight_longterm should be restored to max(current, undo) = u64::MAX"
        );
        assert_eq!(
            bbr.bw_shortterm,
            f64::INFINITY,
            "bw_shortterm should be restored to max(current, undo) = +inf"
        );
        assert_eq!(
            bbr.inflight_shortterm,
            u64::MAX,
            "inflight_shortterm should be restored to max(current, undo) = u64::MAX"
        );
    }

    /// A.19: Handling spurious RTO Recovery (the loss-undo path, RTO variant).
    /// Exercises `save_state_upon_loss` (BBRSaveStateUponLoss) and `on_spurious_congestion_event`
    /// (BBRHandleSpuriousLossDetection):
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.11>
    ///
    /// Where A.18 covers a spurious *Fast* Recovery (later packets keep being delivered while a few
    /// earlier ones look missing), this covers a spurious *RTO* Recovery: acknowledgements stop
    /// arriving entirely, the transport's PTO/RTO timer fires, and the whole outstanding tail is
    /// declared lost in one burst. The tail was not really lost: the ACKs (or the packets) were only
    /// delayed by reordering on the path, so once the delayed acknowledgements arrive (in QUIC the
    /// original packet numbers confirm the delivery, a DSACK-equivalent), the episode is reported
    /// spurious and the model must be rolled back.
    ///
    /// Both recovery kinds reach BBR through the same loss path: the connection layer calls
    /// `on_packet_lost` per timed-out packet. The first packet starts recovery and snapshots the model;
    /// later packets remain in that same episode. (bbr3's `on_congestion_event` only acts on ECN, so a non-ECN RTO /
    /// persistent-congestion batch reaches BBR purely as these per-packet losses; see the trait note
    /// on `on_congestion_event`.) The RTO character here is the *shape* of the loss: a single tail
    /// burst with no interleaved deliveries, i.e. a timeout, not a SACK-driven Fast Recovery.
    ///
    /// The timeout is introduced while the flow is in PROBE_UP:
    ///  1. Reach PROBE_UP loss-free with a full window outstanding, so the short-term model is at its
    ///     reset sentinels (`bw_shortterm` = +inf, `inflight_shortterm` = u64::MAX) and
    ///     `inflight_longterm` is still u64::MAX (only a loss makes it finite). Snapshot those.
    ///  2. Simulate the RTO: stop delivering ACKs and time out the entire outstanding tail, declaring
    ///     the packets lost oldest-first in one burst. Feed them until the accumulated loss trips
    ///     `is_inflight_too_high` (> `LOSS_THRESH` of tx_in_flight): that runs
    ///     `handle_inflight_too_high`, which clamps `inflight_longterm` to a finite value and moves
    ///     PROBE_UP -> PROBE_DOWN and marks `undo_state = Some(PROBE_UP)` without replacing the
    ///     episode's original model snapshot.
    ///  3. The delayed acknowledgements arrive; the transport detects the RTO was spurious ->
    ///     `on_spurious_congestion_event`.
    ///
    /// Asserts:
    ///  - recovery entry captured the pre-loss model and `handle_inflight_too_high` marked
    ///    `undo_state = Some(PROBE_UP)` for the loss-induced transition.
    ///  - the spurious RTO actually moved the flow off PROBE_UP and clamped `inflight_longterm` finite.
    ///  - `on_spurious_congestion_event` restored the saved model: `bw_shortterm`/`inflight_shortterm`
    ///    to `max(current, undo)` (their +inf/u64::MAX sentinels) and `inflight_longterm` back to
    ///    u64::MAX, restarted the probe through PROBE_REFILL, and cleared the undo marker.
    ///
    /// Note on the short-term fields: as in A.18, for a spurious episode that restores to PROBE_UP they
    /// are necessarily at their sentinels (`adapt_lower_bounds_from_congestion` skips PROBE_UP). The
    /// meaningful restored quantities here are `inflight_longterm` and the state; the short-term
    /// fields are verified saved and restored at their reset sentinels.
    #[test]
    fn probe_up_restores_state_on_spurious_rto_detection() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated propagation round-trip time (100ms), matching A.1
        const RTT_NS: u64 = 100_000_000;
        /// bottleneck bandwidth: 10 Mbit/s in bytes/sec. Modest BDP keeps `LOSS_THRESH` (2% of
        /// tx_in_flight) small, so a short tail burst trips `is_inflight_too_high`.
        const BW: f64 = 1_250_000.0;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;

        // Seed the probe RNG so the PROBE_BW cycle timing (hence when PROBE_UP is entered) is
        // deterministic.
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Pre-loss PROBE_UP snapshot, taken the first time the flow is in PROBE_UP,
        // before the RTO is introduced.
        let mut pre: Option<ModelSnapshot> = None;
        // Set once the RTO-induced loss burst has moved the flow off PROBE_UP; carries the
        // undo snapshot + post-loss state/inflight_longterm for the assertions below.
        let mut episode: Option<LossEpisode> = None;

        for _ in 0..5_000_000 {
            if episode.is_some() {
                break;
            }
            let cwnd = bbr.window();
            // Always-backlogged, paced sender (as in A.15/A.16/A.17/A.18): report the cwnd-blocked
            // signal exactly as the connection layer does whenever the window (not pacing) stops the
            // send.
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.ack_ns);
            // Once in PROBE_UP we stop sending: the RTO scenario is a *silence*, no more packets go
            // out and no ACKs come back while the outstanding tail times out. A send is only due while
            // we have not yet snapshotted PROBE_UP.
            let do_send =
                pre.is_none() && can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });
                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;

                // First time in PROBE_UP: snapshot the pre-loss model, then stop sending so a full
                // window is left outstanding for the RTO to time out.
                if pre.is_none() && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    pre = Some((
                        bbr.state,
                        bbr.bw_shortterm,
                        bbr.inflight_shortterm,
                        bbr.inflight_longterm,
                    ));
                }
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;

                // Before PROBE_UP: normal delivery, ramping the flow up.
                // In PROBE_UP: the RTO has fired, no ACKs are arriving, so the whole outstanding tail
                // times out. Declare the packets lost oldest-first, in one burst with no interleaved
                // deliveries (a timeout, not a Fast Recovery). Keep declaring until the accumulated
                // loss trips is_inflight_too_high and the flow leaves PROBE_UP; these declarations are
                // spurious: the tail was only delayed by reordering, not lost.
                let rto_timeout =
                    pre.is_some() && bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up);
                if rto_timeout {
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));

                    // The moment handle_inflight_too_high moves us off PROBE_UP, record the episode:
                    // recovery entry captured the model once, and the loss-induced transition marked
                    // undo_state = Some(PROBE_UP).
                    if bbr.state != BbrState::ProbeBw(ProbeBwSubstate::Up) {
                        episode = Some((
                            (
                                bbr.undo_state,
                                bbr.undo_bw_shortterm,
                                bbr.undo_inflight_shortterm,
                                bbr.undo_inflight_longterm,
                            ),
                            bbr.state,
                            bbr.inflight_longterm,
                        ));
                    }
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let (pre_state, pre_bw_st, pre_inflight_st, pre_inflight_lt) =
            pre.expect("flow never reached PROBE_UP");
        let ((undo_state, undo_bw_st, undo_inflight_st, undo_inflight_lt), post_state, post_lt) =
            episode.expect("RTO tail burst never triggered a recovery out of PROBE_UP");

        // The pre-loss PROBE_UP model was at its reset sentinels (loss-free ramp).
        assert_eq!(pre_state, BbrState::ProbeBw(ProbeBwSubstate::Up));
        assert_eq!(
            pre_bw_st,
            f64::INFINITY,
            "bw_shortterm should be at its reset sentinel entering PROBE_UP"
        );
        assert_eq!(
            pre_inflight_st,
            u64::MAX,
            "inflight_shortterm should be at its reset sentinel entering PROBE_UP"
        );
        assert_eq!(
            pre_inflight_lt,
            u64::MAX,
            "inflight_longterm should still be unset (u64::MAX) before any loss"
        );

        // Recovery entry captured the pre-loss model and the loss-induced transition marked UP.
        assert_eq!(
            undo_state,
            Some(BbrState::ProbeBw(ProbeBwSubstate::Up)),
            "loss-induced exit should mark BBR.undo_state = Some(PROBE_UP)"
        );
        assert_eq!(
            undo_bw_st, pre_bw_st,
            "save_state_upon_loss should have saved BBR.bw_shortterm"
        );
        assert_eq!(
            undo_inflight_st, pre_inflight_st,
            "save_state_upon_loss should have saved BBR.inflight_shortterm to undo_inflight_shortterm"
        );
        assert_eq!(
            undo_inflight_lt, pre_inflight_lt,
            "save_state_upon_loss should have saved BBR.inflight_longterm to undo_inflight_longterm"
        );

        // The spurious RTO actually moved the flow off PROBE_UP (into PROBE_DOWN) and clamped
        // inflight_longterm to a finite value.
        assert_eq!(
            post_state,
            BbrState::ProbeBw(ProbeBwSubstate::Down),
            "the RTO loss should drive PROBE_UP -> PROBE_DOWN via handle_inflight_too_high"
        );
        assert!(
            post_lt < u64::MAX,
            "handle_inflight_too_high should clamp inflight_longterm finite, got u64::MAX"
        );

        // The delayed acknowledgements arrive: the transport detects the RTO was spurious (original
        // packets delivered; the RTO recovery should never have happened) and reports it.
        let transaction = bbr
            .undo_transaction
            .expect("RTO recovery snapshot must own a recovery transaction");
        assert!(bbr.on_spurious_congestion_event(transaction));

        // Spurious recovery restores the saved model and restarts probing through REFILL.
        assert_eq!(
            bbr.state,
            BbrState::ProbeBw(ProbeBwSubstate::Refill),
            "on_spurious_congestion_event should restart the probe through PROBE_REFILL"
        );
        assert_eq!(bbr.undo_state, None);
        assert_eq!(
            bbr.inflight_longterm,
            u64::MAX,
            "inflight_longterm should be restored to max(current, undo) = u64::MAX"
        );
        assert_eq!(
            bbr.bw_shortterm,
            f64::INFINITY,
            "bw_shortterm should be restored to max(current, undo) = +inf"
        );
        assert_eq!(
            bbr.inflight_shortterm,
            u64::MAX,
            "inflight_shortterm should be restored to max(current, undo) = u64::MAX"
        );
    }

    /// A.20: Entering and exiting PROBE_RTT during STARTUP.
    /// equivalent to BBRCheckProbeRTT / BBRHandleProbeRTT / BBRExitProbeRTT:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.3.4.3>
    ///
    /// A.10 covers the PROBE_RTT interlude that fires *after* PROBE_BW, where
    /// `full_bw_reached` is true and `exit_probe_rtt` therefore routes on to
    /// PROBE_BW. This is the STARTUP-phase counterpart: the periodic min-RTT
    /// re-probe fires while the flow is *still in STARTUP* with `full_bw_reached`
    /// false, so `exit_probe_rtt` must route back to STARTUP (`enter_startup`) to
    /// keep searching for the max bandwidth, never forward to PROBE_BW. A.7 shows
    /// this same STARTUP <-> PROBE_RTT oscillation as a side effect of its "never
    /// exits STARTUP" premise; A.20 isolates and asserts the entry / duration /
    /// exit mechanics of one such interlude.
    ///
    /// Extended, slow STARTUP (same construction as A.7): the app is held to a
    /// small fixed window (`APP_WINDOW`, well below cwnd) from the first packet, so
    /// every sample is application-limited and `check_full_bw_reached` bails on its
    /// `is_app_limited` guard, `full_bw_reached` never arms and STARTUP persists.
    /// With a constant RTT the min-RTT floor never drops, so `update_min_rtt`
    /// freezes `probe_rtt_min_stamp` and flips `BBR.probe_rtt_expired` true one
    /// `BBR.ProbeRTTInterval` (5 s) after it was last stamped; `check_probe_rtt`
    /// then enters PROBE_RTT, all while `full_bw_reached` is still false.
    ///
    /// A transient PROBE_RTT also fires on the very first ack (`probe_rtt_min_stamp`
    /// starts unset, so `probe_rtt_expired` is true at t~0); its exit re-stamps
    /// `probe_rtt_min_stamp`, so the *next* expiry (the one this test targets)
    /// lands a full ProbeRTTInterval later, ~5 s into the still-running STARTUP.
    /// The t~0 transient is filtered out by requiring the entry at
    /// >= ProbeRTTInterval.
    ///
    /// On entry `check_probe_rtt` runs `enter_probe_rtt` (state -> ProbeRtt,
    /// `cwnd_gain` -> ProbeRTTCwndGain 0.5) and clears `probe_rtt_done_stamp`;
    /// `bound_cwnd_for_probe_rtt` caps cwnd at `BBRProbeRTTCwnd` (~0.5*BDP) so the
    /// sender stalls until `C.inflight` drains below the cap. When it does,
    /// `handle_probe_rtt` arms `probe_rtt_done_stamp = now + ProbeRTTDuration`
    /// (200 ms) and starts a fresh round; PROBE_RTT then holds until *both* one
    /// packet-timed round has elapsed (`probe_rtt_round_done`) *and*
    /// `now > probe_rtt_done_stamp`. `check_probe_rtt_done` then restores the cwnd
    /// and calls `exit_probe_rtt`, which (`full_bw_reached` being false) runs
    /// `enter_startup`, returning the flow to STARTUP.
    ///
    /// Asserts that: the flow only ever occupied STARTUP or PROBE_RTT (never
    /// advanced to DRAIN/PROBE_BW) and `full_bw_reached` was never set; the targeted
    /// PROBE_RTT was entered only after ProbeRTTInterval (5 s) had elapsed, with
    /// `cwnd_gain == ProbeRTTCwndGain` (0.5) and `full_bw_reached` still false;
    /// `probe_rtt_done_stamp` armed once inflight drained below the cap; the
    /// interlude held for at least ProbeRTTDuration (200 ms) *and* one round after
    /// arming; and the exit returned to STARTUP (not PROBE_BW) with
    /// `full_bw_reached` still false.
    #[test]
    fn startup_enters_and_exits_probe_rtt_back_to_startup() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.7/A.10
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// bytes the app keeps outstanding, from the first packet on. Fixed and
        /// well below cwnd so the sender is application-limited, never cwnd-limited,
        /// keeping `full_bw_reached` false and STARTUP alive (cf. A.7). Comfortably
        /// above `min_pipe_cwnd` (4*MSS).
        const APP_WINDOW: u64 = 20 * MSS;
        /// round cap (~1 RTT each, so ~12 s): more than one ProbeRTTInterval (5 s)
        /// plus a ProbeRTTDuration (200 ms), enough to capture the interval-expiry
        /// interlude and its exit if the loop does not break earlier.
        const ROUNDS_CAP: u64 = 120;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Drive the production default configuration.
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Captured on the targeted PROBE_RTT entry edge (first entry at or after
        // ProbeRTTInterval, i.e. the genuine interval-expiry interlude, not the t~0
        // transient): (now_ns, cwnd_gain, full_bw_reached).
        let mut entry: Option<(u64, f64, bool)> = None;
        // Captured when probe_rtt_done_stamp is first armed inside that interlude
        // (C.inflight has drained below the ProbeRTT cwnd cap): (now_ns, round).
        let mut done_armed: Option<(u64, u64)> = None;
        // Captured on the PROBE_RTT -> STARTUP exit edge:
        // (now_ns, state, round, full_bw_reached).
        let mut exit: Option<(u64, BbrState, u64, bool)> = None;
        // Set the moment any forbidden (past-STARTUP) state is entered.
        let mut advanced_past_startup: Option<BbrState> = None;
        // Whether full_bw_reached was ever set (must stay false throughout).
        let mut full_bw_reached_ever = false;

        for _ in 0..1_000_000 {
            let cwnd = bbr.window();
            // The app never wants more than APP_WINDOW outstanding.
            let window_cap = APP_WINDOW.min(cwnd);
            let can_send = inflight + MSS <= window_cap;
            let next_ack = flight.front().map(|p| p.ack_ns);

            // Send whenever the small app window allows and a paced send is due no
            // later than the next ack; otherwise process an ack. The app window is
            // always the binding limit, not cwnd (cf. A.7).
            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                // Emulate MarkConnectionAppLimited so the next packet is stamped
                // app-limited at send time (same shape as A.7).
                bbr.app_limited = Ord::max(bbr.delivered + bbr.inflight, 1);

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                bbr.on_ack(
                    at(now_ns),
                    at(p.send_ns),
                    MSS,
                    p.pn,
                    SpaceId::Data,
                    true,
                    &rtt_est,
                );
                bbr.on_end_acks(at(now_ns), inflight, true, Some(p.pn), SpaceId::Data);

                full_bw_reached_ever |= bbr.full_bw_reached;

                match bbr.state {
                    BbrState::Startup => {
                        // Once the targeted interlude has been entered, the next time
                        // we are back in STARTUP is the PROBE_RTT -> STARTUP exit.
                        if entry.is_some() && exit.is_none() {
                            exit = Some((now_ns, bbr.state, bbr.round_count, bbr.full_bw_reached));
                        }
                    }
                    BbrState::ProbeRtt => {
                        // Target only the interval-expiry interlude (>= ProbeRTTInterval),
                        // skipping the t~0 unset-stamp transient.
                        if entry.is_none() && now_ns >= PROBE_RTT_INTERVAL_SEC * 1_000_000_000 {
                            entry = Some((now_ns, bbr.cwnd_gain, bbr.full_bw_reached));
                        }
                        // The moment probe_rtt_done_stamp is armed inside that interlude:
                        // C.inflight has drained below the ProbeRTT cwnd cap.
                        if entry.is_some()
                            && done_armed.is_none()
                            && bbr.probe_rtt_done_stamp.is_some()
                        {
                            done_armed = Some((now_ns, bbr.round_count));
                        }
                    }
                    // Any other state means STARTUP was actually left for the next
                    // phase: the failure this test guards against.
                    other => {
                        advanced_past_startup.get_or_insert(other);
                    }
                }

                if advanced_past_startup.is_some()
                    || exit.is_some()
                    || bbr.round_count >= ROUNDS_CAP
                {
                    break;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        // Never advanced past STARTUP: only STARTUP and the scheduled PROBE_RTT
        // min-RTT refresh were ever entered.
        assert!(
            advanced_past_startup.is_none(),
            "BBR left STARTUP for {:?} during the extended slow-STARTUP PROBE_RTT interlude",
            advanced_past_startup,
        );
        // The plateau path never armed: check_full_bw_reached short-circuits on
        // app-limited samples, so full_bw_reached stayed false: the precondition
        // for PROBE_RTT routing back to STARTUP rather than on to PROBE_BW.
        assert!(
            !full_bw_reached_ever,
            "full_bw_reached must never be set on application-limited samples"
        );

        // Entered PROBE_RTT only after ProbeRTTInterval (5 s), still in STARTUP. `entry`
        // is only set inside the `>= ProbeRTTInterval` guard above, so a successful
        // `expect` already pins the interval-expiry timing.
        let (entry_ns, entry_cwnd_gain, entry_full_bw) =
            entry.expect("BBR never entered the interval-expiry PROBE_RTT during STARTUP");
        assert!(
            !entry_full_bw,
            "full_bw_reached should be false on the STARTUP-phase PROBE_RTT entry"
        );
        // cwnd_gain was set to ProbeRTTCwndGain (0.5) on entry.
        assert_eq!(
            entry_cwnd_gain, bbr.probe_rtt_cwnd_gain,
            "PROBE_RTT cwnd_gain should be ProbeRTTCwndGain"
        );
        assert_eq!(
            entry_cwnd_gain, PROBE_RTT_CWND_GAIN,
            "ProbeRTTCwndGain should be 0.5"
        );

        // The ProbeRTTDuration clock was armed once inflight drained below the cap.
        let (done_ns, done_round) = done_armed.expect("PROBE_RTT never armed probe_rtt_done_stamp");

        // Exited PROBE_RTT back to STARTUP (not PROBE_BW), full_bw_reached still false.
        let (exit_ns, exit_state, exit_round, exit_full_bw) =
            exit.expect("BBR never exited PROBE_RTT back to STARTUP");
        assert_eq!(
            exit_state,
            BbrState::Startup,
            "PROBE_RTT should exit back to STARTUP when full_bw_reached is false"
        );
        assert!(
            !exit_full_bw,
            "full_bw_reached should remain false across the PROBE_RTT -> STARTUP exit"
        );

        // Held for at least ProbeRTTDuration (200 ms) after the clock was armed
        // (check_probe_rtt_done uses a strict `now > probe_rtt_done_stamp`)...
        assert!(
            exit_ns - done_ns >= PROBE_RTT_DURATION_MS * 1_000_000,
            "PROBE_RTT exited before ProbeRTTDuration elapsed \
             (held {} ns vs duration {} ms)",
            exit_ns - done_ns,
            PROBE_RTT_DURATION_MS
        );
        // ...and for at least one packet-timed round after arming.
        assert!(
            exit_round > done_round,
            "PROBE_RTT should hold at least one round after arming \
             (arm round {done_round} vs exit round {exit_round})"
        );
        // Sanity: entry preceded the exit.
        assert!(exit_ns > entry_ns);

        // Ends in STARTUP, still searching for max bandwidth.
        assert_eq!(
            bbr.state,
            BbrState::Startup,
            "BBR should be back in STARTUP after the PROBE_RTT interlude"
        );
    }

    /// A.21: Handling loss during PROBE_UP after `inflight_longterm` is set.
    /// equivalent to BBRHandleInflightTooHigh:
    /// <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.10.2-1>
    ///
    /// The counterpart to A.6 (loss in PROBE_UP while application-limited, where the
    /// `!is_app_limited` guard makes `handle_inflight_too_high` leave
    /// `inflight_longterm` untouched) and to A.18/A.19 (loss in PROBE_UP while
    /// `inflight_longterm` is still at its `u64::MAX` init, where the loss merely
    /// clamps it *from infinity* to a finite value for the first time). A.21 isolates
    /// the remaining case: a non-application-limited loss in PROBE_UP while
    /// `inflight_longterm` is **already established finite**, so the loss actively
    /// scales the standing long-term estimate *down* via the beta-scaled reduction
    /// rule `inflight_longterm = max(tx_in_flight, target_inflight * BETA)`.
    ///
    /// Loss cannot make `inflight_longterm` finite except through a loss: in PROBE_UP
    /// `adapt_long_term_model` short-circuits on `inflight_longterm == u64::MAX`, so
    /// nothing raises it until a first loss (`handle_inflight_too_high`) or the
    /// STARTUP high-loss escape seeds it. The scenario therefore runs two loss
    /// episodes over one non-app-limited, full-window flow (bottleneck bandwidth
    /// modest, as in A.18/A.19, so a short oldest-first loss burst trips
    /// `is_inflight_too_high`, `lost > LOSS_THRESH * tx_in_flight`):
    ///
    ///  1. Establish. Reach PROBE_UP loss-free, then declare the oldest in-flight
    ///     packets lost until the accumulated loss trips `is_inflight_too_high`.
    ///     `handle_inflight_too_high` clamps `inflight_longterm` from `u64::MAX` to a
    ///     finite value and moves PROBE_UP -> PROBE_DOWN. Loss injection then stops;
    ///     this is the "established `inflight_longterm`" precondition.
    ///  2. Ride loss-free back up. PROBE_DOWN -> (cruise) -> refill -> PROBE_UP again.
    ///     With `inflight_longterm` now finite, `adapt_long_term_model` /
    ///     `probe_inflight_long_term_upward` carry it forward (it only ever grows) as
    ///     the standing long-term operating point.
    ///  3. Deciding loss. In this second PROBE_UP, before any bandwidth plateau forms
    ///     (`start_probe_bw_up` resets `full_bw`, and a plateau needs
    ///     `MAX_FULL_BW_COUNT` rounds, so injecting immediately keeps `full_bw_now`
    ///     false, `BBRIsTimeToGoDown`/`maybe_go_down` never fires), declare the
    ///     oldest in-flight packets lost until `is_inflight_too_high` trips again.
    ///     Because the sample is non-app-limited, `handle_inflight_too_high` runs the
    ///     reduction and resets `inflight_longterm` to
    ///     `max(tx_in_flight, target_inflight * BETA)` (below the established value)
    ///     then aborts PROBE_UP straight into PROBE_DOWN.
    ///
    /// Asserts on the deciding loss that: `inflight_longterm` was established finite
    /// (and, only ever growing, was still >= that value entering the loss); the
    /// deciding sample was non-app-limited; `inflight_longterm` was reset exactly to
    /// the beta-scaled rule `max(tx_in_flight, target_inflight * BETA)` and strictly
    /// lower than before the loss (scaled down); the exit was loss-driven, not the
    /// plateau path (`full_bw_now` false); and PROBE_UP aborted immediately to
    /// PROBE_DOWN.
    #[test]
    fn probe_up_loss_scales_down_established_inflight_longterm() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated propagation round-trip time (100ms), matching A.18/A.19
        const RTT_NS: u64 = 100_000_000;
        /// bottleneck bandwidth: 10 Mbit/s in bytes/sec. Modest BDP keeps `LOSS_THRESH`
        /// (2% of tx_in_flight) small, so a short oldest-first loss burst trips
        /// `is_inflight_too_high`.
        const BW: f64 = 1_250_000.0;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;

        // Seed the probe RNG so the PROBE_BW cycle timing (hence when each PROBE_UP is
        // entered) is deterministic.
        let seed: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let config = Bbr3Config {
            probe_rng_seed: Some(seed),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Episode 1: the value inflight_longterm was clamped to when the first PROBE_UP loss made it
        // finite (from u64::MAX). Marks the "established" precondition and switches episode 1 off.
        let mut established: Option<u64> = None;
        // Episode 2 (deciding loss): (inflight_longterm before/after the deciding loss, the deciding
        // sample's tx_in_flight, target_inflight = min(bdp, cwnd) at the loss, whether the sample was
        // app-limited, full_bw_now at the edge, and the post-loss state).
        let mut ep2: Option<(u64, u64, u64, u64, bool, bool, BbrState)> = None;

        for _ in 0..5_000_000 {
            if ep2.is_some() {
                break;
            }
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.ack_ns);

            let in_up = bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up);
            // Drop (declare oldest-first lost) whenever in PROBE_UP and the relevant episode is still
            // pending: episode 1 while inflight_longterm is unset, episode 2 (still pending, ep2 None)
            // on the next PROBE_UP. Between the two (any non-PROBE_UP state) delivery is loss-free,
            // so inflight_longterm carries forward untouched and the flow rides back up to PROBE_UP.
            let dropping = in_up && (established.is_none() || ep2.is_none());
            let do_send = !dropping && can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                if dropping {
                    // The PROBE_UP -> PROBE_DOWN transition happens inside on_packet_lost (via
                    // handle_inflight_too_high), never on an ack, so any Up->Down move here is
                    // attributable to this loss. inflight_longterm is only touched by the tripping
                    // loss (non-tripping burst losses leave it unchanged), so `before` captured here
                    // is exactly the pre-reduction value.
                    let before = bbr.inflight_longterm;
                    let was_up = bbr.state == BbrState::ProbeBw(ProbeBwSubstate::Up);
                    bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                    if was_up && bbr.state != BbrState::ProbeBw(ProbeBwSubstate::Up) {
                        if established.is_none() {
                            // Episode 1: the first loss clamped inflight_longterm finite.
                            established = Some(bbr.inflight_longterm);
                        } else {
                            // Episode 2: the deciding loss scaled the established value down. Read the
                            // formula inputs (tx_in_flight was set to inflight_at_loss, target_inflight
                            // = min(bdp, cwnd)) live: set_cwnd does not run inside the loss path, so
                            // bdp/cwnd match what handle_inflight_too_high used.
                            let txif = bbr.rs.map(|rs| rs.tx_in_flight).unwrap();
                            let target = Ord::min(bbr.bdp, bbr.cwnd);
                            ep2 = Some((
                                before,
                                bbr.inflight_longterm,
                                txif,
                                target,
                                bbr.rs.is_some_and(|rs| rs.is_app_limited),
                                bbr.full_bw_now,
                                bbr.state,
                            ));
                        }
                    }
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let established =
            established.expect("episode 1 never established a finite inflight_longterm");
        let (before, after, txif, target, app_lim, full_bw_now, post_state) =
            ep2.expect("episode 2 deciding loss never fired out of PROBE_UP");

        // Precondition: inflight_longterm was established finite by episode 1, and (only ever growing
        // between the episodes, loss-free) was still >= that value entering the deciding loss.
        assert!(
            established < u64::MAX,
            "episode 1 should have clamped inflight_longterm finite"
        );
        assert!(
            before >= established && before < u64::MAX,
            "the standing inflight_longterm entering the deciding loss should be the established \
             finite value carried forward (before {before} vs established {established})"
        );

        // The deciding loss sample was non-application-limited, so handle_inflight_too_high runs the
        // reduction rather than skipping it (the A.6 path).
        assert!(
            !app_lim,
            "deciding loss sample should be non-application-limited so the reduction applies"
        );

        // handle_inflight_too_high reset inflight_longterm to the beta-scaled rule
        // max(tx_in_flight, target_inflight * BETA)...
        assert_eq!(
            after,
            Ord::max(txif, (target as f64 * BETA) as u64),
            "inflight_longterm should be reset to max(tx_in_flight, target_inflight * BETA)"
        );
        // ...scaling the established estimate strictly down.
        assert!(
            after < before,
            "inflight_longterm should be scaled down from its established value \
             (after {after} vs before {before})"
        );

        // Loss, not the plateau path, drove the exit: the deciding loss was injected before any
        // bandwidth plateau formed, so full_bw_now (BBRIsTimeToGoDown's signal) never got set.
        assert!(
            !full_bw_now,
            "expected a loss-driven exit, but the plateau signal full_bw_now was set"
        );
        // PROBE_UP aborted immediately into PROBE_DOWN.
        assert_eq!(
            post_state,
            BbrState::ProbeBw(ProbeBwSubstate::Down),
            "the loss should abort PROBE_UP straight to PROBE_DOWN via handle_inflight_too_high"
        );
    }

    /// A.22: Handling application-limited sending during PROBE_REFILL.
    /// equivalent to BBRUpdateMaxBw <https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-05.html#section-5.5.5>
    ///
    /// The `!is_app_limited` half of the `update_max_bw` guard
    /// (`delivery_rate >= BBR.max_bw || !RS.is_app_limited`) in isolation: an
    /// application-limited delivery-rate sample whose rate is *below* the standing
    /// `max_bw` must NOT be folded into the max-bandwidth filter, so a pause in the
    /// application during a probe cannot pull the bandwidth estimate down toward the
    /// artificially low app-limited rate. (The complementary half, an app-limited
    /// sample that is `>= max_bw` still trusted to raise it, is not exercised
    /// here; only the "ignore low app-limited samples" behavior is.)
    ///
    /// Same single-bottleneck simulator as A.5/A.6, run in two phases:
    ///  1. Not application-limited, no loss, full-cwnd until the flow cycles
    ///     STARTUP -> DRAIN -> PROBE_BW, which establishes `max_bw` at ~`BW` (set
    ///     from the non-app-limited STARTUP delivery-rate samples).
    ///  2. The moment PROBE_BW is entered the app is throttled to a small fixed
    ///     window (`APP_WINDOW`, far below the ~1*BDP..2*BDP cwnd) and every sent
    ///     packet is stamped app-limited, exactly as A.6. The pipe drains to
    ///     `APP_WINDOW` during the PROBE_DOWN phase, so by the time the probe timer
    ///     fires the cycle into PROBE_REFILL every in-flight sample is app-limited
    ///     and its delivery rate (~`APP_WINDOW / RTT`) sits well below `max_bw`.
    ///
    /// Across that PROBE_REFILL round trip each ack carries an app-limited sample
    /// with `RS.delivery_rate < BBR.max_bw`, so `update_max_bw`'s guard is false and
    /// `max_bw` is left untouched, asserted both per-ack (the estimate does not move
    /// across any blocked sample) and across the whole round (its value on entering
    /// PROBE_UP equals its value on entering PROBE_REFILL). Note the max-bw filter's
    /// cycle counter only advances on non-app-limited round-start samples
    /// (`adapt_long_term_model`), so the established estimate cannot even age out
    /// while the app stays limited.
    ///
    /// PROBE_REFILL then advances to PROBE_UP on its round boundary
    /// (`update_probe_bw_cycle_phase`). At that edge the app un-pauses (full sending
    /// resumes); a purely app-limited PROBE_UP would never plateau nor be
    /// cwnd-limited (`maybe_go_down` could never fire), so resuming is what lets
    /// probing proceed. Asserts the estimate survived (`max_bw` still ~`BW`, never
    /// collapsed toward the app-limited rate) and the ProbeBW cycle keeps turning:
    /// the flow leaves that PROBE_UP and re-enters a fresh one. (On this constant-RTT,
    /// infinite-buffer link PROBE_UP is exited by the periodic min-RTT probe rather
    /// than a queue plateau, so the re-probe is the "still probing" signal.)
    #[test]
    fn probe_refill_ignores_app_limited_low_bw_samples() {
        /// packet size in bytes
        const MSS: u64 = 1200;
        /// simulated bottleneck bandwidth: 100 Mbit/s in bytes/sec
        const BW: f64 = 12_500_000.0;
        /// simulated propagation round-trip time (100ms), matching A.5/A.6
        const RTT_NS: u64 = 100_000_000;
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        /// application window used once PROBE_BW is reached: bytes the app keeps
        /// outstanding. Fixed and far below the PROBE_BW cwnd (~1000 packets here) so
        /// the sender is application-limited (never cwnd-limited) and the resulting
        /// delivery-rate samples (~`APP_WINDOW / RTT`) sit well below `max_bw`.
        /// Matches A.6's window.
        const APP_WINDOW: u64 = 200 * MSS;

        // bottleneck serialization time for one MSS-sized packet
        let btl_service_ns: u64 = (MSS as f64 / BW * 1e9).round() as u64;

        // Production default, but pin the probe RNG: once app-limiting lifts at the
        // PROBE_REFILL -> PROBE_UP edge the flow does genuine PROBE_BW cycling, whose
        // phase timing is RNG-driven, and default() seeds from entropy (cf. sibling
        // probing tests).
        let config = Bbr3Config {
            probe_rng_seed: Some([6; 16]),
            ..Bbr3Config::default()
        };
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        assert_eq!(bbr.state, BbrState::Startup);

        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));

        struct InFlight {
            pn: u64,
            send_ns: u64,
            ack_ns: u64,
        }
        let mut flight: VecDeque<InFlight> = VecDeque::new();

        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        // time at which the bottleneck finishes serving everything queued so far
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;

        // Phase 2 begins once PROBE_BW is entered: from then the app is limited to
        // APP_WINDOW and every sent packet is stamped app-limited. Flipped back off at
        // the PROBE_REFILL -> PROBE_UP edge so subsequent probing runs full-cwnd.
        let mut app_limited_phase = false;
        // One-shot latch: arm app-limiting exactly once, on first PROBE_BW entry.
        // Otherwise the check below re-fires next ack (still PROBE_BW) and undoes the
        // reset at the REFILL -> UP edge, trapping the flow app-limited forever.
        let mut app_limited_armed = false;

        // max_bw sampled right as PROBE_REFILL is entered and right as it advances to
        // PROBE_UP; equal iff the app-limited round left the estimate untouched.
        let mut max_bw_at_refill_entry: Option<f64> = None;
        let mut max_bw_at_up: Option<f64> = None;
        // app-limited PROBE_REFILL samples whose delivery_rate < max_bw (the guard's
        // target case), and the largest such rate seen (to show it really was below
        // max_bw). Each of these acks is asserted inline to not move max_bw.
        let mut blocked_samples: u64 = 0;
        let mut max_app_limited_dr: f64 = 0.0;
        // Whether the flow advanced PROBE_REFILL -> PROBE_UP, then (after full sending
        // resumed) reached the plateau-driven PROBE_UP -> PROBE_DOWN exit.
        let mut refill_to_up = false;
        // Set once the flow leaves that first post-refill PROBE_UP, then again when it
        // re-enters a fresh PROBE_UP, i.e. the ProbeBW cycle kept turning.
        let mut left_post_refill_up = false;
        let mut post_refill_reprobed = false;
        let mut max_bw_final: f64 = 0.0;

        for _ in 0..3_000_000 {
            if post_refill_reprobed {
                break;
            }
            let cwnd = bbr.window();
            let window_cap = if app_limited_phase {
                APP_WINDOW.min(cwnd)
            } else {
                cwnd
            };
            let can_send = inflight + MSS <= window_cap;
            // In the full-cwnd phases a blocked send is a genuine cwnd limit; in the
            // app-limited phase the small window is the binding limit, not cwnd, so it
            // must not be reported as cwnd-limited.
            if !app_limited_phase && !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.ack_ns);

            let do_send = can_send && next_ack.is_none_or(|ack| next_send_ns <= ack);

            if do_send {
                now_ns = now_ns.max(next_send_ns);
                let send_ns = now_ns;
                // enqueue at the FIFO bottleneck, served at BW
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let finish = service_start + btl_service_ns;
                btl_free_ns = finish;
                let ack_ns = finish + RET_NS;

                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(InFlight {
                    pn,
                    send_ns,
                    ack_ns,
                });

                if app_limited_phase {
                    // Emulate MarkConnectionAppLimited so the next packet is stamped
                    // app-limited at send time. Same shape as A.2/A.6.
                    bbr.app_limited = Ord::max(bbr.delivered + bbr.inflight, 1);
                }

                // pace the next send at BBR's chosen pacing rate
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.ack_ns);
                inflight -= MSS;
                rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));

                // GenerateRateSample and update_max_bw run once at on_end_acks. Snapshot max_bw
                // and state around the complete ACK transaction, then inspect the completed
                // current sample that update_max_bw's app-limited guard consumed.
                let state_before = bbr.state;
                let max_bw_before = bbr.max_bw;
                bbr.on_ack(
                    at(now_ns),
                    at(p.send_ns),
                    MSS,
                    p.pn,
                    SpaceId::Data,
                    app_limited_phase,
                    &rtt_est,
                );
                bbr.on_end_acks(
                    at(now_ns),
                    inflight,
                    app_limited_phase,
                    Some(p.pn),
                    SpaceId::Data,
                );
                let max_bw_after = bbr.max_bw;
                let state_after = bbr.state;
                let sample = bbr.rs;

                // Flip to the application-limited phase the moment PROBE_BW is entered,
                // so the pipe drains to APP_WINDOW during PROBE_DOWN and the first
                // PROBE_REFILL round is entirely app-limited. Same timing as A.6.
                if !app_limited_armed && matches!(bbr.state, BbrState::ProbeBw(_)) {
                    app_limited_armed = true;
                    app_limited_phase = true;
                }

                // Capture max_bw as the first PROBE_REFILL is entered.
                if state_after == BbrState::ProbeBw(ProbeBwSubstate::Refill)
                    && max_bw_at_refill_entry.is_none()
                {
                    max_bw_at_refill_entry = Some(bbr.max_bw);
                }

                // Acks processed while already in PROBE_REFILL carry this round's
                // samples. Every one is app-limited and low, so the guard must leave
                // max_bw untouched.
                if state_before == BbrState::ProbeBw(ProbeBwSubstate::Refill) {
                    if let Some(rs) = sample
                        .filter(|rs| rs.is_app_limited)
                        .filter(|rs| rs.delivery_rate > 0.0)
                        .filter(|rs| rs.delivery_rate < max_bw_before)
                    {
                        blocked_samples += 1;
                        max_app_limited_dr = max_app_limited_dr.max(rs.delivery_rate);
                        assert_eq!(
                            max_bw_after, max_bw_before,
                            "a low app-limited PROBE_REFILL sample \
                             (delivery_rate {} < max_bw {max_bw_before}) must not update max_bw",
                            rs.delivery_rate
                        );
                    }
                    // PROBE_REFILL -> PROBE_UP fires on this round's boundary ack. Snapshot
                    // max_bw and un-pause the app so subsequent probing runs full-cwnd.
                    if state_after == BbrState::ProbeBw(ProbeBwSubstate::Up) && !refill_to_up {
                        refill_to_up = true;
                        max_bw_at_up = Some(bbr.max_bw);
                        app_limited_phase = false;
                    }
                }

                // Subsequent probing: with full sending resumed, the ProbeBW cycle must
                // keep turning. Once the flow leaves the first post-refill PROBE_UP and
                // then re-enters a fresh PROBE_UP, it is probing normally again. (This
                // constant-RTT, infinite-buffer link exits PROBE_UP via the periodic
                // min-RTT probe rather than a queue plateau, so the re-probe (not a
                // PROBE_UP -> PROBE_DOWN edge) is the signal to check.)
                if refill_to_up && state_after != BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    left_post_refill_up = true;
                }
                if left_post_refill_up && state_after == BbrState::ProbeBw(ProbeBwSubstate::Up) {
                    post_refill_reprobed = true;
                    max_bw_final = bbr.max_bw;
                }
            } else {
                panic!("simulation stalled: window full but nothing in flight");
            }
        }

        let max_bw_at_refill_entry =
            max_bw_at_refill_entry.expect("flow never entered PROBE_REFILL");
        let max_bw_at_up = max_bw_at_up.expect("PROBE_REFILL never advanced to PROBE_UP");

        // Precondition: PROBE_REFILL was reached with max_bw established at ~BW by the
        // non-app-limited STARTUP samples.
        let entry_err = (max_bw_at_refill_entry - BW).abs() / BW;
        assert!(
            entry_err < 0.05,
            "max_bw entering PROBE_REFILL ({max_bw_at_refill_entry}) should be within 5% of the \
             simulated {BW} (rel err {entry_err})"
        );

        // The app-limited round produced the guard's target case: samples flagged
        // app-limited with delivery_rate strictly below max_bw.
        assert!(
            blocked_samples > 0,
            "expected app-limited PROBE_REFILL samples with delivery_rate < max_bw"
        );
        assert!(
            max_app_limited_dr < max_bw_at_refill_entry,
            "the app-limited PROBE_REFILL rate ({max_app_limited_dr}) should sit below max_bw \
             ({max_bw_at_refill_entry})"
        );

        // Across the whole PROBE_REFILL round the artificially low app-limited samples
        // left max_bw exactly unchanged (the guard rejected every one; the max-bw
        // filter's cycle counter also never advanced on app-limited samples, so the
        // estimate could not age out either).
        assert_eq!(
            max_bw_at_up, max_bw_at_refill_entry,
            "max_bw must be unchanged across the app-limited PROBE_REFILL round \
             (entry {max_bw_at_refill_entry}, PROBE_UP {max_bw_at_up})"
        );

        // Subsequent probing was handled correctly: PROBE_REFILL advanced to PROBE_UP
        // and, once full sending resumed, the ProbeBW cycle kept turning: the flow
        // left that PROBE_UP and re-entered a fresh one, with the bandwidth estimate
        // intact (~BW, never collapsed to the app-limited rate).
        assert!(
            refill_to_up,
            "PROBE_REFILL should advance to PROBE_UP after its round trip"
        );
        assert!(
            post_refill_reprobed,
            "flow should keep probing: re-enter PROBE_UP after the PROBE_REFILL round"
        );
        // "Estimate intact" bar: genuine PROBE_BW cycling leaves max_bw a few % below the
        // bottleneck (samples taken while pacing_gain < 1), so this guards against collapse
        // to the app-limited rate (~0.19*BW), not tight tracking. 10% keeps ~4.7x margin;
        // exact preservation across the app-limited round is asserted strictly above.
        let final_err = (max_bw_final - BW).abs() / BW;
        assert!(
            final_err < 0.10,
            "max_bw after subsequent probing ({max_bw_final}) should still be within 10% of the \
             simulated {BW} (rel err {final_err})"
        );
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum CapacityRankingArm {
        /// Quinn runs normally, with no multipath allocator above it.
        NativeBacklogged,
        /// The controller's current bounded estimate participates in the next allocation decision.
        LiveBounded,
        /// The same estimate is observed but does not participate in allocation.
        ShadowOnly,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct QosDiscriminatorPoint {
        rtt: u16,
        service_mbps: u16,
        backlog_bytes: u64,
        assigned_quic_bytes: u64,
        sent_quic_bytes: u64,
        app_limited: bool,
        cwnd_limited: bool,
        cwnd: u64,
        pending_bytes: u64,
        flight_bytes: u64,
        exported_bytes_per_second: Option<u64>,
        retained_max_bytes_per_second: u64,
        pacing_bytes_per_second: u64,
        configured_loss_percent: u8,
        lost_packets: u32,
        resolved_packets: u32,
        delivered_mbps: u16,
        selected_path: &'static str,
        state: BbrState,
        round_count: u64,
        budget_exhaustions: u64,
    }

    /// Deterministic packet quantum placement with exactly `percent` losses in every complete
    /// 100-packet block. The round-dependent SplitMix rotation makes the 3--10% trace seeded rather
    /// than periodically aligned with BBR's round boundary.
    fn qos_discriminator_lost(rtt: u64, packet_in_service: u64, percent: u8) -> bool {
        let mut rotation = rtt
            .wrapping_add(0x6a09_e667_f3bc_c909)
            .wrapping_add(0x9e37_79b9_7f4a_7c15);
        rotation = (rotation ^ (rotation >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        rotation = (rotation ^ (rotation >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        rotation ^= rotation >> 31;
        ((packet_in_service % 100) * 37 + rotation % 100) % 100 < u64::from(percent)
    }

    /// Drives the real Quinn controller one ACK batch per 100ms packet-timed round. Packets that
    /// cannot be served stay in native flight, so the single controller instance carries its queue,
    /// delivery model, recovery state, and probe state across the 500 -> 10 -> 500 Mbit/s trace.
    ///
    /// The allocator is deliberately only a test surrogate: the companion mptunnel test proves that
    /// the real projection and scheduler make the same high/low *ranking* decisions. This crate
    /// cannot call that scheduler without a dependency cycle, so no claim is made about production
    /// queue ownership or exact byte shares.
    fn run_qos_discriminator(ranking: CapacityRankingArm) -> Vec<QosDiscriminatorPoint> {
        const MSS: u64 = 1200;
        const RTT_NS: u64 = 100_000_000;
        const HIGH_BYTES_PER_SECOND: u64 = 62_500_000; // 500 Mbit/s
        const LOW_BYTES_PER_SECOND: u64 = 1_250_000; // 10 Mbit/s
        const ALTERNATE_BYTES_PER_SECOND: u64 = 12_500_000; // 100 Mbit/s
        const BACKLOG_BYTES: u64 = 8 * 1024 * 1024 * 1024;
        const TRACE_RTTS: u16 = 140;
        const LOW_START_RTT: u16 = 40;
        const RECOVERY_START_RTT: u16 = 70;
        // Spans 3--10% and has an exact 6% arithmetic mean over each ten RTTs.
        const LOSS_PERCENT: [u8; 10] = [3, 10, 4, 9, 5, 8, 6, 7, 3, 5];

        #[derive(Clone, Copy)]
        struct Packet {
            number: u64,
            sent_ns: u64,
        }

        let mut config = mptunnel_loss_profile_config();
        config.probe_rng_seed = Some([0x6a; 16]);
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        let base = Instant::now();
        let at = |offset_ns: u64| base + Duration::from_nanos(offset_ns);
        let mut rtt_estimator = RttEstimator::new(Duration::from_nanos(RTT_NS));
        let mut native_flight = 0u64;
        let mut packets = VecDeque::<Packet>::new();
        let mut tail_drops = VecDeque::<Packet>::new();
        let mut next_packet_number = 0u64;
        let mut previous_connection_app_limited = false;
        let mut trace = Vec::with_capacity(usize::from(TRACE_RTTS));

        for rtt in 0..TRACE_RTTS {
            let now_ns = u64::from(rtt + 1) * RTT_NS;
            let service_bytes_per_second = if (LOW_START_RTT..RECOVERY_START_RTT).contains(&rtt) {
                LOW_BYTES_PER_SECOND
            } else {
                HIGH_BYTES_PER_SECOND
            };
            let loss_percent = LOSS_PERCENT[usize::from(rtt) % LOSS_PERCENT.len()];
            // The QoS queue keeps two BDPs at its current service contract. A 500 -> 10 Mbit/s
            // reconfiguration therefore drops excess queued work immediately instead of retaining
            // ten seconds of the old high-rate flight and mislabeling that drain as controller
            // recovery.
            let buffer_packets = (2 * service_bytes_per_second as u128 * RTT_NS as u128
                / 1_000_000_000
                / MSS as u128) as usize;
            let mut capacity_tail_drops = Vec::new();
            while packets.len() > buffer_packets {
                capacity_tail_drops.push(packets.pop_back().expect("queue above current buffer"));
            }
            let service_packets = (service_bytes_per_second as u128 * RTT_NS as u128
                / 1_000_000_000
                / MSS as u128) as usize;
            let resolved = service_packets.min(packets.len());
            let mut acked = Vec::with_capacity(resolved);
            // Tail drops are declared one RTT after enqueue, while randomized erasures consume
            // bottleneck service before being declared in the current ACK/loss batch.
            let mut lost = tail_drops.drain(..).collect::<Vec<_>>();
            lost.append(&mut capacity_tail_drops);
            for packet_in_service in 0..resolved {
                let packet = packets.pop_front().expect("bounded service population");
                if qos_discriminator_lost(u64::from(rtt), packet_in_service as u64, loss_percent) {
                    lost.push(packet);
                } else {
                    acked.push(packet);
                }
            }
            lost.sort_unstable_by_key(|packet| packet.number);

            for packet in &acked {
                native_flight = native_flight.saturating_sub(MSS);
                let sample_rtt = Duration::from_nanos(now_ns.saturating_sub(packet.sent_ns));
                rtt_estimator.update(Duration::ZERO, sample_rtt);
                bbr.on_ack(
                    at(now_ns),
                    at(packet.sent_ns),
                    MSS,
                    packet.number,
                    SpaceId::Data,
                    previous_connection_app_limited,
                    &rtt_estimator,
                );
            }
            if let Some(largest_acked) = acked.last().map(|packet| packet.number) {
                bbr.on_end_acks(
                    at(now_ns),
                    native_flight,
                    previous_connection_app_limited,
                    Some(largest_acked),
                    SpaceId::Data,
                );
            }

            let mut loss_transactions = Vec::new();
            for packet in &lost {
                native_flight = native_flight.saturating_sub(MSS);
                if let Some(transaction) =
                    bbr.on_packet_lost(MSS as u16, packet.number, SpaceId::Data, at(now_ns))
                {
                    loss_transactions.push(transaction);
                }
            }
            if let Some(largest_lost) = lost.last() {
                bbr.on_congestion_event(
                    at(now_ns),
                    at(largest_lost.sent_ns),
                    false,
                    false,
                    lost.len() as u64 * MSS,
                    largest_lost.number,
                    SpaceId::Data,
                );
                for transaction in loss_transactions {
                    retire_test_transaction(&mut bbr, transaction);
                }
            }

            let controller_metrics = bbr.metrics();
            let bounded_rate = controller_metrics
                .bandwidth_estimate
                .unwrap_or(HIGH_BYTES_PER_SECOND);
            let selected_path = match ranking {
                CapacityRankingArm::NativeBacklogged => "native-quic",
                CapacityRankingArm::ShadowOnly => "quic",
                CapacityRankingArm::LiveBounded if bounded_rate >= ALTERNATE_BYTES_PER_SECOND => {
                    "quic"
                }
                CapacityRankingArm::LiveBounded => "tcp",
            };
            let assigned_quic_bytes = match ranking {
                CapacityRankingArm::NativeBacklogged => BACKLOG_BYTES,
                _ if selected_path == "quic" => bbr.window().saturating_mul(4),
                _ => 4 * MSS,
            };
            let available_window = bbr.window().saturating_sub(native_flight);
            let pacing_budget = controller_metrics
                .pacing_rate
                .unwrap_or(HIGH_BYTES_PER_SECOND)
                .saturating_mul(RTT_NS)
                / 1_000_000_000;
            let sent_quic_bytes =
                assigned_quic_bytes.min(available_window).min(pacing_budget) / MSS * MSS;
            let app_limited = sent_quic_bytes == assigned_quic_bytes;
            let cwnd_limited = sent_quic_bytes < assigned_quic_bytes
                && available_window <= pacing_budget
                && available_window < assigned_quic_bytes;
            if cwnd_limited {
                bbr.on_cwnd_limited();
            }
            let send_packets = sent_quic_bytes / MSS;
            for packet_index in 0..send_packets {
                let marks_app_limited = app_limited && packet_index + 1 == send_packets;
                let _ = <Bbr3 as Controller>::on_packet_sent(
                    &mut bbr,
                    at(now_ns),
                    MSS as u16,
                    native_flight,
                    next_packet_number,
                    SpaceId::Data,
                    marks_app_limited,
                );
                let packet = Packet {
                    number: next_packet_number,
                    sent_ns: now_ns,
                };
                if packets.len() < buffer_packets {
                    packets.push_back(packet);
                } else {
                    tail_drops.push_back(packet);
                }
                native_flight = native_flight.saturating_add(MSS);
                next_packet_number = next_packet_number.saturating_add(1);
            }
            previous_connection_app_limited = app_limited;

            trace.push(QosDiscriminatorPoint {
                rtt,
                service_mbps: (service_bytes_per_second * 8 / 1_000_000) as u16,
                backlog_bytes: BACKLOG_BYTES,
                assigned_quic_bytes,
                sent_quic_bytes,
                app_limited,
                cwnd_limited,
                cwnd: bbr.window(),
                pending_bytes: assigned_quic_bytes.saturating_sub(sent_quic_bytes),
                flight_bytes: native_flight,
                exported_bytes_per_second: controller_metrics.bandwidth_estimate,
                retained_max_bytes_per_second: bbr.max_bw.max(0.0).round() as u64,
                pacing_bytes_per_second: controller_metrics.pacing_rate.unwrap_or(0),
                configured_loss_percent: loss_percent,
                lost_packets: lost.len() as u32,
                resolved_packets: (acked.len() + lost.len()) as u32,
                delivered_mbps: ((acked.len() as u64 * MSS * 8 * 1_000_000_000
                    / RTT_NS
                    / 1_000_000)
                    .min(u64::from(u16::MAX))) as u16,
                selected_path,
                state: bbr.state,
                round_count: bbr.round_count,
                budget_exhaustions: bbr.loss_budget_exhaustions,
            });
        }
        trace
    }

    #[test]
    fn qos_trace_discriminates_startup_escape_from_live_ranking_feedback() {
        let native = run_qos_discriminator(CapacityRankingArm::NativeBacklogged);
        let live = run_qos_discriminator(CapacityRankingArm::LiveBounded);
        let shadow = run_qos_discriminator(CapacityRankingArm::ShadowOnly);

        for (name, points) in [("native", &native), ("live", &live), ("shadow", &shadow)] {
            eprintln!("{name}: {} per-RTT records", points.len());
            assert_eq!(points.len(), 140);
            assert_eq!(
                points
                    .iter()
                    .map(|point| u64::from(point.configured_loss_percent))
                    .sum::<u64>(),
                840,
                "the 3--10% trace must retain an exact 6% configured mean",
            );
            assert_eq!(
                points
                    .iter()
                    .map(|point| point.configured_loss_percent)
                    .min(),
                Some(3)
            );
            assert_eq!(
                points
                    .iter()
                    .map(|point| point.configured_loss_percent)
                    .max(),
                Some(10)
            );
        }

        // The underfed live arm never exhausts its authorized 3--10% erasure
        // budget. This keeps the trace focused on the allocator feedback loop,
        // independently of Startup's raw-authority rule.
        assert!(
            live.iter().all(|point| point.budget_exhaustions == 0),
            "the underfed live arm unexpectedly exhausted its authorized erasure budget",
        );

        // The native always-backlogged control must traverse the QoS step without losing its one
        // controller lifetime, and must expose at least one cwnd-limited ProbeUp recovery round.
        assert!(native.iter().all(|point| !point.app_limited));
        let recovery_probe = native
            .iter()
            .find(|point| {
                point.rtt >= 70
                    && point.cwnd_limited
                    && point.state == BbrState::ProbeBw(ProbeBwSubstate::Up)
            })
            .expect("native controller never entered a cwnd-limited ProbeUp after recovery");
        let recovered = native
            .iter()
            .skip_while(|point| point.rtt < recovery_probe.rtt)
            .find(|point| point.flight_bytes >= 6_250_000)
            .expect("native controller never rebuilt one 500 Mbit/s by 100ms BDP of flight");
        let recovery_start_rtt = native
            .windows(2)
            .find(|points| points[0].service_mbps < points[1].service_mbps)
            .map(|points| points[1].rtt)
            .expect("QoS trace never restored service");
        let probe_end = native
            .iter()
            .skip_while(|point| point.rtt <= recovery_probe.rtt)
            .find(|point| point.state != BbrState::ProbeBw(ProbeBwSubstate::Up))
            .expect("recovery ProbeUp never reached an exit/abort observation");
        let recovery_delta = recovered.rtt.saturating_sub(recovery_probe.rtt);
        let recovery_sent_bytes = native
            .iter()
            .filter(|point| (recovery_start_rtt..=recovered.rtt).contains(&point.rtt))
            .map(|point| point.sent_quic_bytes)
            .sum::<u64>();
        let observation_sent_bytes = native
            .iter()
            .filter(|point| (recovery_start_rtt..=recovery_probe.rtt).contains(&point.rtt))
            .map(|point| point.sent_quic_bytes)
            .sum::<u64>();
        let achieved_handoff = native
            .iter()
            .filter(|point| point.rtt >= recovery_start_rtt)
            .find(|point| point.delivered_mbps > 100)
            .expect("native delivery never exceeded the 100 Mbit/s alternate");
        let handoff_sent_bytes = native
            .iter()
            .filter(|point| (recovery_start_rtt..=achieved_handoff.rtt).contains(&point.rtt))
            .map(|point| point.sent_quic_bytes)
            .sum::<u64>();
        assert!(
            (12..=16).contains(&recovery_delta),
            "ProbeUp recovery must follow its exponential cwnd-limited slope, not an invented slow linear ramp: {recovery_delta} RTTs",
        );
        let low_bounded = native
            .iter()
            .filter(|point| (40..84).contains(&point.rtt))
            .filter_map(|point| point.exported_bytes_per_second)
            .min()
            .expect("low-service bounded estimate");
        assert!(
            recovery_probe.retained_max_bytes_per_second > low_bounded.saturating_mul(10),
            "the retained maximum did not separate from the current low-service bound",
        );
        assert!(
            recovery_probe.flight_bytes < 6_250_000
                && recovery_probe.exported_bytes_per_second
                    == Some(recovery_probe.retained_max_bytes_per_second),
            "the ranking scalar did not expose the retained-max-versus-recovery-opportunity ambiguity",
        );
        let probe_timeline = native
            .iter()
            .filter(|point| (recovery_probe.rtt..=probe_end.rtt).contains(&point.rtt))
            .map(|point| {
                (
                    point.rtt,
                    point.state,
                    point.app_limited,
                    point.cwnd_limited,
                    point.cwnd,
                    point.flight_bytes,
                    point.exported_bytes_per_second,
                    point.pacing_bytes_per_second,
                    point.configured_loss_percent,
                    point.selected_path,
                )
            })
            .collect::<Vec<_>>();
        eprintln!(
            "native recovery: low bounded={}B/s, retained={}B/s, ProbeUp RTT {}, sent {}B through ProbeUp entry, achieved >100Mbps at RTT {} after {}B sent, one-BDP RTT {}, delta {} RTTs, sent {}B through one-BDP recovery, exit/abort RTT {}, timeline={probe_timeline:?}",
            low_bounded,
            recovery_probe.retained_max_bytes_per_second,
            recovery_probe.rtt,
            observation_sent_bytes,
            achieved_handoff.rtt,
            handoff_sent_bytes,
            recovered.rtt,
            recovery_delta,
            recovery_sent_bytes,
            probe_end.rtt,
        );

        // Y is causal in this bounded surrogate: feeding a cold, lower-bound controller scalar back
        // into ranking removes QUIC work, while observing the same scalar in shadow leaves Quinn fed.
        // The companion test proves the real scheduler's ranking direction, not this byte allocation.
        assert!(live
            .iter()
            .skip(1)
            .any(|point| point.selected_path == "tcp" && point.app_limited));
        let live_late_peak = live
            .iter()
            .filter(|point| point.rtt >= 120)
            .filter_map(|point| point.exported_bytes_per_second)
            .max()
            .unwrap_or(0);
        let shadow_late_peak = shadow
            .iter()
            .filter(|point| point.rtt >= 120)
            .filter_map(|point| point.exported_bytes_per_second)
            .max()
            .unwrap_or(0);
        let first_live_tcp = live
            .iter()
            .find(|point| point.selected_path == "tcp")
            .map(|point| point.rtt);
        eprintln!(
            "surrogate allocation separation: first live TCP RTT={first_live_tcp:?}, live late peak={live_late_peak}B/s, shadow late peak={shadow_late_peak}B/s"
        );
        assert!(
            shadow_late_peak > live_late_peak.saturating_mul(4),
            "shadow-fed Quinn did not separate from circular live underfeeding: live={live_late_peak}, shadow={shadow_late_peak}",
        );
    }

    #[test]
    fn standing_queue_limits_only_the_service_credit_supported_by_low_delay_rounds() {
        let mut config = Bbr3Config::default();
        config.loss_compensation_floor(0.20);
        let mut bbr = Bbr3::new(Arc::new(config), BASE_DATAGRAM_SIZE as u16);
        let mut sample = max_bw_epoch_sample(Instant::now(), false);
        bbr.inflight_rtt = sample.rtt;
        let low = sample.rtt;
        let mut round = |controller: &mut Bbr3, rtt, lost| {
            sample.rtt = rtt;
            sample.lost = lost;
            sample.delivered = 100 - lost;
            sample.last_packet.delivered = controller.next_round_delivered;
            controller.rs = Some(sample);
            controller.update_standing_queue_loss_floor(sample.last_packet);
            controller.sample_explained_loss(sample)
        };
        // At the reference RTT the configured cap applies. During a
        // standing queue only the independently observed fraction survives.
        assert_eq!(round(&mut bbr, low, 5), 0.05);
        assert_eq!(round(&mut bbr, low * 2, 25), 0.05);
        assert_eq!(round(&mut bbr, low * 2, 1), 0.01);
        assert_eq!(round(&mut bbr, low, 20), 0.05);
        assert_eq!(round(&mut bbr, low, 20), 0.05);
        assert_eq!(round(&mut bbr, low, 25), 0.20);
        assert_eq!(round(&mut bbr, low, 0), 0.0);
        assert_eq!(bbr.loss_compensation_floor, 0.20);

        let mut raw = Bbr3::new(Arc::new(draft_bbr3_config()), BASE_DATAGRAM_SIZE as u16);
        raw.inflight_rtt = low;
        assert_eq!(round(&mut raw, low, 20), 0.0);
        assert_eq!(round(&mut raw, low * 2, 20), 0.0);
        assert!(!raw.has_low_queue_sample);
    }

    #[test]
    fn shallow_fifo_wan_500m_default_loss_profile_does_not_collapse() {
        const MSS: u64 = 1200;
        const RTT_NS: u64 = 80_000_000;
        const BW: f64 = 62_500_000.0; // 500 Mbps
        const BUFFER_BYTES: f64 = 4.0 * 1024.0 * 1024.0; // 4 MiB = 0.84 BDP
        const FWD_NS: u64 = RTT_NS / 2;
        const RET_NS: u64 = RTT_NS / 2;
        let service_ns = (MSS as f64 / BW * 1e9).round() as u64;
        let mut config = Bbr3Config {
            probe_rng_seed: Some([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            ..Bbr3Config::default()
        };
        config.loss_compensation_floor(0.20);
        let mut bbr = Bbr3::new(Arc::new(config), MSS as u16);
        let base = Instant::now();
        let at = |off_ns: u64| base + Duration::from_nanos(off_ns);
        let mut rtt_est = RttEstimator::new(Duration::from_nanos(RTT_NS));
        struct Pkt {
            pn: u64,
            send_ns: u64,
            event_ns: u64,
            lost: bool,
        }
        let mut flight: VecDeque<Pkt> = VecDeque::new();
        let mut now_ns: u64 = 0;
        let mut next_send_ns: u64 = 0;
        let mut btl_free_ns: u64 = 0;
        let mut inflight: u64 = 0;
        let mut pn: u64 = 0;
        let mut total_lost: u64 = 0;
        let mut total_sent: u64 = 0;

        while now_ns < 10_000_000_000 {
            let cwnd = bbr.window();
            let can_send = inflight + MSS <= cwnd;
            if !can_send {
                bbr.on_cwnd_limited();
            }
            let next_ack = flight.front().map(|p| p.event_ns);
            let do_send = can_send && next_ack.is_none_or(|ev| next_send_ns <= ev);
            if do_send {
                let send_ns = now_ns.max(next_send_ns);
                now_ns = send_ns;
                let arrival = send_ns + FWD_NS;
                let service_start = arrival.max(btl_free_ns);
                let queue_bytes =
                    service_start.saturating_sub(arrival) as f64 / service_ns as f64 * MSS as f64;
                let lost = queue_bytes > BUFFER_BYTES;
                if lost {
                    total_lost += MSS;
                }
                total_sent += MSS;
                let event_ns = if lost {
                    service_start + RET_NS
                } else {
                    let finish = service_start + service_ns;
                    btl_free_ns = finish;
                    finish + RET_NS
                };
                bbr.on_packet_sent(at(send_ns), MSS as u16, pn, SpaceId::Data);
                inflight += MSS;
                flight.push_back(Pkt {
                    pn,
                    send_ns,
                    event_ns,
                    lost,
                });
                let pacing = bbr.pacing_rate.max(1.0);
                next_send_ns = send_ns + (MSS as f64 / pacing * 1e9).round() as u64;
                pn += 1;
            } else if let Some(p) = flight.pop_front() {
                now_ns = now_ns.max(p.event_ns);
                inflight -= MSS;
                if p.lost {
                    let tx = bbr.on_packet_lost(MSS as u16, p.pn, SpaceId::Data, at(now_ns));
                    bbr.on_congestion_event(
                        at(now_ns),
                        at(p.send_ns),
                        false,
                        false,
                        MSS,
                        p.pn,
                        SpaceId::Data,
                    );
                    if let Some(tx) = tx {
                        retire_test_transaction(&mut bbr, tx);
                    }
                } else {
                    rtt_est.update(Duration::ZERO, Duration::from_nanos(now_ns - p.send_ns));
                    bbr.on_ack(
                        at(now_ns),
                        at(p.send_ns),
                        MSS,
                        p.pn,
                        SpaceId::Data,
                        false,
                        &rtt_est,
                    );
                    bbr.on_end_acks(at(now_ns), inflight, false, Some(p.pn), SpaceId::Data);
                }
            }
        }
        let loss_frac = total_lost as f64 / total_sent.max(1) as f64;
        let avg_goodput_mbps = bbr.delivered as f64 * 8.0 / 10e6;
        assert!(loss_frac < 0.05, "excessive tail-drop loss {loss_frac:.4}");
        assert!(
            avg_goodput_mbps > 420.0,
            "shallow FIFO goodput collapsed: {avg_goodput_mbps:.1} Mbps"
        );
    }

    #[test]
    fn initial_window_scales_with_active_mtu_per_rfc9002_and_honors_explicit_override() {
        let default = Arc::new(Bbr3Config::default());
        assert_eq!(Bbr3::new(default.clone(), 1200).initial_window(), 12_000);
        assert_eq!(Bbr3::new(default.clone(), 1232).initial_window(), 12_320);
        assert_eq!(Bbr3::new(default.clone(), 1452).initial_window(), 14_520);
        assert_eq!(Bbr3::new(default.clone(), 1472).initial_window(), 14_720);
        assert_eq!(Bbr3::new(default.clone(), 9000).initial_window(), 18_000);

        // DPLPMTUD discovery during uncongested Startup upgrades initial_cwnd and cwnd.
        let mut bbr = Bbr3::new(default.clone(), 1200);
        assert_eq!(bbr.cwnd, 12_000);
        bbr.on_mtu_update(1452);
        assert_eq!(bbr.initial_window(), 14_520);
        assert_eq!(bbr.cwnd, 14_520);

        // Once congestion bounds or recovery are active, on_mtu_update updates initial_cwnd
        // metadata but must never override congestion-bounded cwnd.
        let mut congested = Bbr3::new(default.clone(), 1200);
        congested.in_recovery = true;
        congested.cwnd = 9_600;
        congested.on_mtu_update(1452);
        assert_eq!(congested.initial_window(), 14_520);
        assert_eq!(congested.cwnd, 9_600);

        // Explicit Bbr3Config::initial_window disables automatic MTU scaling.
        let mut explicit_cfg = Bbr3Config::default();
        explicit_cfg.initial_window(10_000);
        let mut explicit = Bbr3::new(Arc::new(explicit_cfg), 1452);
        assert_eq!(explicit.initial_window(), 10_000);
        assert_eq!(explicit.cwnd, 10_000);
        explicit.on_mtu_update(9000);
        assert_eq!(explicit.initial_window(), 10_000);

        // MTU shrink (e.g. DPLPMTUD black-hole recovery) must never inflate a reduced cwnd.
        let mut shrunk = Bbr3::new(default.clone(), 1452);
        shrunk.cwnd = 6_000;
        shrunk.on_mtu_update(1200);
        assert_eq!(shrunk.initial_window(), 12_000);
        assert_eq!(shrunk.cwnd, 6_000);

        // Persistent congestion or any loss in Startup (`lost > 0`) must prevent
        // `on_mtu_update` from inflating cwnd back to `initial_cwnd`, even after
        // exiting recovery while still in Startup.
        let mut post_loss = Bbr3::new(default.clone(), 1200);
        post_loss.lost = 1200;
        post_loss.cwnd = post_loss.min_pipe_cwnd;
        post_loss.in_recovery = false;
        post_loss.on_mtu_update(1452);
        assert_eq!(post_loss.initial_window(), 14_520);
        assert_eq!(post_loss.cwnd, post_loss.min_pipe_cwnd);

        // `startup_target_window` floor is preserved across MTU updates.
        let mut targeted_cfg = Bbr3Config::default();
        targeted_cfg.startup_target = Some(Bbr3StartupTarget {
            window: 32_000,
            pacing_rate: 10_000_000,
        });
        let mut targeted = Bbr3::new(Arc::new(targeted_cfg), 1200);
        assert_eq!(targeted.initial_window(), 32_000);
        targeted.on_mtu_update(1452);
        assert_eq!(targeted.initial_window(), 32_000);
        assert_eq!(targeted.cwnd, 32_000);

        // `on_mtu_update` after an ACK batch must not double-add stale
        // `self.rs.newly_acked` when recomputing cwnd bounds.
        let mut post_ack = Bbr3::new(default, 1200);
        let t0 = Instant::now();
        let mut rtt = RttEstimator::new(Duration::from_millis(20));
        post_ack.on_packet_sent(t0, 1200, 1, SpaceId::Data);
        let t1 = t0 + Duration::from_millis(20);
        rtt.update(Duration::ZERO, Duration::from_millis(20));
        post_ack.on_ack(t1, t0, 1200, 1, SpaceId::Data, false, &rtt);
        post_ack.on_end_acks(t1, 0, false, Some(1), SpaceId::Data);
        let cwnd_after_ack = post_ack.cwnd;
        assert!(post_ack.rs.is_some());
        post_ack.on_mtu_update(1452);
        assert_eq!(
            post_ack.cwnd,
            cwnd_after_ack.max(14_520),
            "on_mtu_update must not double-add stale rs.newly_acked"
        );
        // Repeating on_mtu_update at the same MTU must be strictly idempotent.
        let cwnd_after_mtu = post_ack.cwnd;
        post_ack.on_mtu_update(1452);
        assert_eq!(post_ack.cwnd, cwnd_after_mtu);
    }

    #[test]
    fn in_startup_is_true_while_ramping_and_false_after_full_bw_reached() {
        let mut bbr = Bbr3::new(Arc::new(Bbr3Config::default()), 1200);
        assert!(
            bbr.in_startup(),
            "fresh Bbr3 controller in BbrState::Startup must report in_startup() == true"
        );
        bbr.full_bw_reached = true;
        assert!(
            !bbr.in_startup(),
            "once full_bw_reached is set, in_startup() must flip false"
        );
        bbr.state = BbrState::ProbeBw(ProbeBwSubstate::Cruise);
        assert!(!bbr.in_startup());
    }
}
