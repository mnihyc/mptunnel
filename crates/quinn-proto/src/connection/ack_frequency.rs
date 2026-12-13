use crate::Duration;
use crate::connection::spaces::PendingAcks;
use crate::frame::AckFrequency;
use crate::transport_parameters::TransportParameters;
use crate::{AckFrequencyConfig, TIMER_GRANULARITY, TransportError, VarInt};

/// Parameters carried by an outgoing `ACK_FREQUENCY` frame
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct AckFrequencyParams {
    pub(super) ack_eliciting_threshold: VarInt,
    pub(super) max_ack_delay: Duration,
    pub(super) reordering_threshold: VarInt,
}

/// State associated to ACK frequency
pub(super) struct AckFrequencyState {
    //
    // Sending ACK_FREQUENCY frames
    //
    in_flight_ack_frequency_frame: Option<(u64, AckFrequencyParams)>,
    next_outgoing_sequence_number: VarInt,
    initial_peer_max_ack_delay: Duration,
    pub(super) peer_max_ack_delay: Duration,
    peer_ack_eliciting_threshold: VarInt,
    peer_reordering_threshold: VarInt,

    //
    // Receiving ACK_FREQUENCY frames
    //
    last_ack_frequency_frame: Option<u64>,
    pub(super) max_ack_delay: Duration,
}

impl AckFrequencyState {
    pub(super) fn new(default_max_ack_delay: Duration) -> Self {
        Self {
            in_flight_ack_frequency_frame: None,
            next_outgoing_sequence_number: VarInt(0),
            initial_peer_max_ack_delay: default_max_ack_delay,
            peer_max_ack_delay: default_max_ack_delay,
            peer_ack_eliciting_threshold: VarInt(1),
            peer_reordering_threshold: VarInt(1),

            last_ack_frequency_frame: None,
            max_ack_delay: default_max_ack_delay,
        }
    }

    /// Returns the `ACK_FREQUENCY` parameters that should be requested of the peer
    pub(super) fn candidate_params(
        &self,
        rtt: Duration,
        cwnd: u64,
        mtu: u16,
        packet_threshold_enabled: bool,
        config: &AckFrequencyConfig,
        peer_params: &TransportParameters,
    ) -> AckFrequencyParams {
        let min_ack_delay =
            Duration::from_micros(peer_params.min_ack_delay.map_or(0, |x| x.into()));
        let max_ack_delay = if let Some(divisor) =
            config.max_ack_delay_rtt_divisor.filter(|&d| d > 0)
        {
            let cap = config
                .max_ack_delay
                .unwrap_or(self.initial_peer_max_ack_delay)
                .max(min_ack_delay);
            (rtt / divisor).clamp(min_ack_delay, cap)
        } else {
            // Use the peer's max_ack_delay if no custom max_ack_delay was provided in the config
            config
                .max_ack_delay
                .unwrap_or(self.peer_max_ack_delay)
                .clamp(min_ack_delay, rtt.max(MIN_AUTOMATIC_ACK_DELAY))
        };

        let base = config.ack_eliciting_threshold.into_inner();
        let ack_eliciting_threshold = match config.max_ack_eliciting_threshold {
            Some(max_threshold) if max_threshold.into_inner() > base => {
                let max_t = max_threshold.into_inner();
                let cwnd_packets = cwnd / u64::from(mtu.max(1));
                // Keep RFC 9000 ACK-every-2 cadence during Startup and low-cwnd
                // recovery (< 64 packets), then scale in power-of-two steps at
                // ~cwnd/32 so BBR/congestion control always receives >=21-32
                // ACK samples per RTT without bursty ACK decimation.
                let desired = if cwnd_packets < 64 {
                    base
                } else {
                    let raw = cwnd_packets / 32;
                    let step = 1u64 << (63 - raw.leading_zeros());
                    step.clamp(base, max_t)
                };
                VarInt::from_u64(desired).unwrap_or(max_threshold)
            }
            _ => config.ack_eliciting_threshold,
        };

        let reordering_threshold = if config.adapt_reordering_threshold && !packet_threshold_enabled
        {
            VarInt(0)
        } else {
            config.reordering_threshold
        };

        AckFrequencyParams {
            ack_eliciting_threshold,
            max_ack_delay,
            reordering_threshold,
        }
    }

    /// Returns the `max_ack_delay` for the purposes of calculating the PTO
    ///
    /// This `max_ack_delay` is defined as the maximum of the peer's current `max_ack_delay` and all
    /// in-flight `max_ack_delay`s (i.e. proposed values that haven't been acknowledged yet, but
    /// might be already in use by the peer).
    pub(super) fn max_ack_delay_for_pto(&self) -> Duration {
        // Note: we have at most one in-flight ACK_FREQUENCY frame
        if let Some((_, params)) = self.in_flight_ack_frequency_frame {
            self.peer_max_ack_delay.max(params.max_ack_delay)
        } else {
            self.peer_max_ack_delay
        }
    }

    /// Returns the next sequence number for an ACK_FREQUENCY frame
    pub(super) fn next_sequence_number(&mut self) -> VarInt {
        assert!(self.next_outgoing_sequence_number <= VarInt::MAX);

        let seq = self.next_outgoing_sequence_number;
        self.next_outgoing_sequence_number.0 += 1;
        seq
    }

    /// Returns true if we should send an ACK_FREQUENCY frame
    pub(super) fn should_send_ack_frequency(
        &self,
        rtt: Duration,
        cwnd: u64,
        mtu: u16,
        packet_threshold_enabled: bool,
        config: &AckFrequencyConfig,
        peer_params: &TransportParameters,
    ) -> bool {
        if self.next_outgoing_sequence_number.0 == 0 {
            // Always send at startup
            return true;
        }
        let current = self.in_flight_ack_frequency_frame.map_or(
            AckFrequencyParams {
                ack_eliciting_threshold: self.peer_ack_eliciting_threshold,
                max_ack_delay: self.peer_max_ack_delay,
                reordering_threshold: self.peer_reordering_threshold,
            },
            |(_, pending)| pending,
        );
        let desired =
            self.candidate_params(rtt, cwnd, mtu, packet_threshold_enabled, config, peer_params);

        if desired.reordering_threshold != current.reordering_threshold {
            return true;
        }

        if desired.ack_eliciting_threshold != current.ack_eliciting_threshold {
            if desired.ack_eliciting_threshold > current.ack_eliciting_threshold
                || desired.ack_eliciting_threshold == config.ack_eliciting_threshold
            {
                return true;
            }
            // Hysteresis on downward step to prevent oscillations near power-of-two cwnd edges.
            let cwnd_packets = cwnd / u64::from(mtu.max(1));
            let lower_edge = current.ack_eliciting_threshold.into_inner().saturating_mul(32);
            if cwnd_packets <= (lower_edge * 3) / 4 {
                return true;
            }
        }

        let current_secs = current.max_ack_delay.as_secs_f32();
        if current_secs == 0.0 {
            return !desired.max_ack_delay.is_zero();
        }
        let error = (desired.max_ack_delay.as_secs_f32() / current_secs) - 1.0;
        error.abs() > MAX_RTT_ERROR
    }

    /// Notifies the [`AckFrequencyState`] that a packet containing an ACK_FREQUENCY frame was sent
    pub(super) fn ack_frequency_sent(&mut self, pn: u64, requested: AckFrequencyParams) {
        self.in_flight_ack_frequency_frame = Some((pn, requested));
    }

    /// Notifies the [`AckFrequencyState`] that a packet has been ACKed
    pub(super) fn on_acked(&mut self, pn: u64) {
        match self.in_flight_ack_frequency_frame {
            Some((number, requested)) if number == pn => {
                self.in_flight_ack_frequency_frame = None;
                self.peer_max_ack_delay = requested.max_ack_delay;
                self.peer_ack_eliciting_threshold = requested.ack_eliciting_threshold;
                self.peer_reordering_threshold = requested.reordering_threshold;
            }
            _ => {}
        }
    }

    /// Notifies the [`AckFrequencyState`] that an ACK_FREQUENCY frame was received
    ///
    /// Updates the endpoint's params according to the payload of the ACK_FREQUENCY frame, or
    /// returns an error in case the requested `max_ack_delay` is invalid.
    ///
    /// Returns `true` if the frame was processed and `false` if it was ignored because of being
    /// stale.
    pub(super) fn ack_frequency_received(
        &mut self,
        frame: &AckFrequency,
        pending_acks: &mut PendingAcks,
    ) -> Result<bool, TransportError> {
        if self
            .last_ack_frequency_frame
            .is_some_and(|highest_sequence_nr| frame.sequence.into_inner() <= highest_sequence_nr)
        {
            return Ok(false);
        }

        self.last_ack_frequency_frame = Some(frame.sequence.into_inner());

        // Update max_ack_delay
        let max_ack_delay = Duration::from_micros(frame.request_max_ack_delay.into_inner());
        if max_ack_delay < TIMER_GRANULARITY {
            return Err(TransportError::PROTOCOL_VIOLATION(
                "Requested Max Ack Delay in ACK_FREQUENCY frame is less than min_ack_delay",
            ));
        }
        self.max_ack_delay = max_ack_delay;

        // Update the rest of the params
        pending_acks.set_ack_frequency_params(frame);

        Ok(true)
    }
}

/// Maximum proportion difference between the most recently requested max ACK delay and the
/// currently desired one before a new request is sent, when the peer supports the ACK frequency
/// extension and an explicit max ACK delay is not configured.
const MAX_RTT_ERROR: f32 = 0.2;

/// Minimum value to request the peer set max ACK delay to when the peer supports the ACK frequency
/// extension and an explicit max ACK delay is not configured.
// Keep in sync with `AckFrequencyConfig::max_ack_delay` documentation
const MIN_AUTOMATIC_ACK_DELAY: Duration = Duration::from_millis(25);
