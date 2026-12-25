use std::{
    cmp,
    collections::{BTreeSet, VecDeque},
    convert::TryFrom,
    fmt, io, mem,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

use bytes::{Bytes, BytesMut};
use frame::StreamMetaVec;

use rand::{RngExt, SeedableRng, rngs::StdRng};
use thiserror::Error;
use tracing::{debug, error, trace, trace_span, warn};

use crate::{
    Dir, Duration, EndpointConfig, Frame, INITIAL_MTU, Instant, MAX_CID_SIZE, MAX_STREAM_COUNT,
    MIN_INITIAL_SIZE, Side, StreamId, TIMER_GRANULARITY, TokenStore, Transmit, TransportError,
    TransportErrorCode, VarInt,
    cid_generator::ConnectionIdGenerator,
    cid_queue::CidQueue,
    coding::BufMutExt,
    config::{ServerConfig, TransportConfig},
    congestion::{self, LostPacketOutcome, LostPacketTerminal, RecoveryTransactionId},
    crypto::{self, KeyPair, Keys, PacketKey},
    frame::{self, Close, Datagram, FrameStruct, NewConnectionId, NewToken},
    packet::{
        FixedLengthConnectionIdParser, Header, InitialHeader, InitialPacket, LongType, Packet,
        PacketNumber, PartialDecode, SpaceId,
    },
    shared::{
        ConnectionEvent, ConnectionEventInner, ConnectionId, DatagramConnectionEvent, EcnCodepoint,
        EndpointEvent, EndpointEventInner,
    },
    token::{ResetToken, Token, TokenPayload},
    transport_parameters::TransportParameters,
};

mod ack_frequency;
use ack_frequency::AckFrequencyState;

mod assembler;
pub use assembler::Chunk;

mod cid_state;
use cid_state::CidState;

mod datagrams;
use datagrams::DatagramState;
pub use datagrams::{
    DatagramBatchCharge, DatagramCapacitySnapshot, Datagrams, SendDatagramBatchError,
    SendDatagramError, timed_datagram_batch_charge,
};

mod mtud;
mod pacing;
mod reordering;

mod packet_builder;
use packet_builder::PacketBuilder;

mod packet_crypto;
use packet_crypto::{PrevCrypto, ZeroRttCrypto};

mod paths;
pub use paths::RttEstimator;
use paths::{PathData, PathResponses};

pub(crate) mod qlog;

mod send_buffer;

mod spaces;
#[cfg(fuzzing)]
pub use spaces::Retransmits;
#[cfg(not(fuzzing))]
use spaces::Retransmits;
use spaces::{
    EcnValidation, LostPacket, PacketNumberFilter, PacketSpace, RetainedLosses, SendableFrames,
    SentPacket, ThinRetransmits,
};

mod stats;
pub use stats::{ConnectionStats, FrameStats, PathStats, UdpStats};

mod streams;
#[cfg(fuzzing)]
pub use streams::StreamsState;
#[cfg(not(fuzzing))]
use streams::StreamsState;
pub use streams::{
    Chunks, ClosedStream, FinishError, ReadError, ReadableError, RecvStream, SendStream,
    SendStreamDelivery, SendStreamProgress, ShouldTransmit, StreamEvent, Streams, WriteError,
    Written,
};

mod timer;
use crate::congestion::Controller;
use timer::{Timer, TimerTable};

// Initial and Handshake send immediate ACKs. Only Data owns this deadline.
fn finish_ack(space: &mut PacketSpace, id: SpaceId, timers: &mut TimerTable) {
    space.pending_acks.acks_sent();
    if id == SpaceId::Data {
        timers.stop(Timer::MaxAckDelay);
    }
}

#[cfg(test)]
mod tests_ack_deadline;

fn sample_keep_alive_interval(config: &TransportConfig, rng: &mut StdRng) -> Option<Duration> {
    let maximum = config.keep_alive_interval?;
    let minimum = config.keep_alive_interval_min.unwrap_or(maximum);
    if minimum == maximum {
        return Some(maximum);
    }
    Some(bounded_renewal_delay(minimum, maximum, rng.random::<u64>()))
}

pub(crate) fn bounded_renewal_delay(minimum: Duration, maximum: Duration, sample: u64) -> Duration {
    debug_assert!(minimum <= maximum);
    let minimum_nanos = minimum.as_nanos();
    let maximum_nanos = maximum.as_nanos();
    let span = maximum_nanos.saturating_sub(minimum_nanos);
    let offset = (u128::from(sample).saturating_mul(span.saturating_add(1))) >> 64;
    duration_from_nanos(minimum_nanos.saturating_add(offset).min(maximum_nanos))
}

fn duration_from_nanos(nanos: u128) -> Duration {
    const NANOS_PER_SECOND: u128 = 1_000_000_000;
    Duration::new(
        u64::try_from(nanos / NANOS_PER_SECOND).unwrap_or(u64::MAX),
        (nanos % NANOS_PER_SECOND) as u32,
    )
}

/// Protocol state and logic for a single QUIC connection
///
/// Objects of this type receive [`ConnectionEvent`]s and emit [`EndpointEvent`]s and application
/// [`Event`]s to make progress. To handle timeouts, a `Connection` returns timer updates and
/// expects timeouts through various methods. A number of simple getter methods are exposed
/// to allow callers to inspect some of the connection state.
///
/// `Connection` has roughly 4 types of methods:
///
/// - A. Simple getters, taking `&self`
/// - B. Handlers for incoming events from the network or system, named `handle_*`.
/// - C. State machine mutators, for incoming commands from the application. For convenience we
///   refer to this as "performing I/O" below, however as per the design of this library none of the
///   functions actually perform system-level I/O. For example, [`read`](RecvStream::read) and
///   [`write`](SendStream::write), but also things like [`reset`](SendStream::reset).
/// - D. Polling functions for outgoing events or actions for the caller to
///   take, named `poll_*`.
///
/// The simplest way to use this API correctly is to call (B) and (C) whenever
/// appropriate, then after each of those calls, as soon as feasible call all
/// polling methods (D) and deal with their outputs appropriately, e.g. by
/// passing it to the application or by making a system-level I/O call. You
/// should call the polling functions in this order:
///
/// 1. [`poll_transmit`](Self::poll_transmit)
/// 2. [`poll_timeout`](Self::poll_timeout)
/// 3. [`poll_endpoint_events`](Self::poll_endpoint_events)
/// 4. [`poll`](Self::poll)
///
/// Currently the only actual dependency is from (2) to (1), however additional
/// dependencies may be added in future, so the above order is recommended.
///
/// (A) may be called whenever desired.
///
/// Care should be made to ensure that the input events represent monotonically
/// increasing time. Specifically, calling [`handle_timeout`](Self::handle_timeout)
/// with events of the same [`Instant`] may be interleaved in any order with a
/// call to [`handle_event`](Self::handle_event) at that same instant; however
/// events or timeouts with different instants must not be interleaved.
pub struct Connection {
    endpoint_config: Arc<EndpointConfig>,
    config: Arc<TransportConfig>,
    rng: StdRng,
    crypto: Box<dyn crypto::Session>,
    /// The CID we initially chose, for use during the handshake
    handshake_cid: ConnectionId,
    /// The CID the peer initially chose, for use during the handshake
    rem_handshake_cid: ConnectionId,
    /// The "real" local IP address which was was used to receive the initial packet.
    /// This is only populated for the server case, and if known
    local_ip: Option<IpAddr>,
    path: PathData,
    validated_remote: Option<(u64, SocketAddr)>,
    /// Incremented every time we see a new path
    ///
    /// Stored separately from `path.generation` to account for aborted migrations
    path_counter: u64,
    /// Whether MTU detection is supported in this environment
    allow_mtud: bool,
    prev_path: Option<(ConnectionId, PathData)>,
    state: State,
    side: ConnectionSide,
    /// Whether or not 0-RTT was enabled during the handshake. Does not imply acceptance.
    zero_rtt_enabled: bool,
    /// Set if 0-RTT is supported, then cleared when no longer needed.
    zero_rtt_crypto: Option<ZeroRttCrypto>,
    key_phase: bool,
    /// How many packets are in the current key phase. Used only for `Data` space.
    key_phase_size: u64,
    /// Transport parameters set by the peer
    peer_params: TransportParameters,
    /// Source ConnectionId of the first packet received from the peer
    orig_rem_cid: ConnectionId,
    /// Destination ConnectionId sent by the client on the first Initial
    initial_dst_cid: ConnectionId,
    /// The value that the server included in the Source Connection ID field of a Retry packet, if
    /// one was received
    retry_src_cid: Option<ConnectionId>,
    events: VecDeque<Event>,
    endpoint_events: VecDeque<EndpointEventInner>,
    /// Whether the spin bit is in use for this connection
    spin_enabled: bool,
    /// Outgoing spin bit state
    spin: bool,
    /// Packet number spaces: initial, handshake, 1-RTT
    spaces: [PacketSpace; 3],
    /// Highest usable packet number space
    highest_space: SpaceId,
    /// 1-RTT keys used prior to a key update
    prev_crypto: Option<PrevCrypto>,
    /// 1-RTT keys to be used for the next key update
    ///
    /// These are generated in advance to prevent timing attacks and/or DoS by third-party attackers
    /// spoofing key updates.
    next_crypto: Option<KeyPair<Box<dyn PacketKey>>>,
    accepted_0rtt: bool,
    /// Whether the idle timer should be reset the next time an ack-eliciting packet is transmitted.
    permit_idle_reset: bool,
    /// Current bounded-renewal keep-alive delay. Authenticated traffic defers
    /// this value; only an expired keep-alive draws the next value.
    current_keep_alive_interval: Option<Duration>,
    /// Negotiated idle timeout
    idle_timeout: Option<Duration>,
    timers: TimerTable,
    /// Number of packets received which could not be authenticated
    authentication_failures: u64,
    /// Why the connection was lost, if it has been
    error: Option<ConnectionError>,
    /// Identifies Data-space packet numbers to skip. Not used in earlier spaces.
    packet_number_filter: PacketNumberFilter,

    //
    // Queued non-retransmittable 1-RTT data
    //
    /// Responses to PATH_CHALLENGE frames
    path_responses: PathResponses,
    close: bool,

    //
    // ACK frequency
    //
    ack_frequency: AckFrequencyState,

    //
    // Loss Detection
    //
    /// The number of times a PTO has been sent without receiving an ack.
    pto_count: u32,

    //
    // Congestion Control
    //
    /// Whether the most recently received packet had an ECN codepoint set
    receiving_ecn: bool,
    /// Number of packets authenticated
    total_authed_packets: u64,
    /// Whether the last `poll_transmit` call yielded no data because there was
    /// no outgoing application data.
    app_limited: bool,

    streams: StreamsState,
    /// Surplus remote CIDs for future use on new paths
    rem_cids: CidQueue,
    // Attributes of CIDs generated by local peer
    local_cid_state: CidState,
    /// State of the unreliable datagram extension
    datagrams: DatagramState,
    /// Connection level statistics
    stats: ConnectionStats,
    /// QUIC version used for the connection.
    version: u32,
}

/// Coherent snapshot of the exact active transmission path.
///
/// This deliberately returns the active controller clone together with the
/// path fields that controller does not own. Runtime adapters that need to
/// bind controller identity or authority to RTT and flight must consume this
/// snapshot instead of joining separate [`Connection::stats`] and
/// [`Connection::congestion_state`] reads across a possible path transition.
pub struct ActivePathSnapshot {
    /// Smoothed RTT used by the active path's recovery model.
    pub smoothed_rtt: Duration,
    /// Whether this estimator has a native sample beyond its startup prior.
    pub rtt_sampled: bool,
    /// RTT variation used by the active path's recovery model.
    pub rtt_variance: Duration,
    /// Exact ack-eliciting bytes currently in flight on the active path.
    pub bytes_in_flight: u64,
    /// Current MTU owned by this exact active path.
    pub current_mtu: u16,
    /// Whether the connection is currently application limited.
    pub app_limited: bool,
    /// Clone of the exact controller installed on this active path.
    pub congestion: Box<dyn congestion::Controller>,
}

/// Borrowed view of active-path scalar state and its exact installed
/// congestion controller.
///
/// The reference is valid only during `Connection::with_active_path_snapshot`.
/// This type exists for synchronous observations that need coherent active
/// path/controller facts without cloning controller-owned history.
#[derive(Clone, Copy)]
pub struct ActivePathSnapshotRef<'a> {
    /// Smoothed RTT used by the active path's recovery model.
    pub smoothed_rtt: Duration,
    /// Whether this estimator has a native sample beyond its startup prior.
    pub rtt_sampled: bool,
    /// RTT variation used by the active path's recovery model.
    pub rtt_variance: Duration,
    /// Exact ack-eliciting bytes currently in flight on the active path.
    pub bytes_in_flight: u64,
    /// Current MTU owned by this exact active path.
    pub current_mtu: u16,
    /// Whether the connection is currently application limited.
    pub app_limited: bool,
    /// Borrowed controller installed on this exact active path.
    pub congestion: &'a dyn congestion::Controller,
}

impl Connection {
    pub(crate) fn new(
        endpoint_config: Arc<EndpointConfig>,
        config: Arc<TransportConfig>,
        init_cid: ConnectionId,
        loc_cid: ConnectionId,
        rem_cid: ConnectionId,
        remote: SocketAddr,
        local_ip: Option<IpAddr>,
        crypto: Box<dyn crypto::Session>,
        cid_gen: &dyn ConnectionIdGenerator,
        now: Instant,
        version: u32,
        allow_mtud: bool,
        rng_seed: [u8; 32],
        side_args: SideArgs,
    ) -> Self {
        let pref_addr_cid = side_args.pref_addr_cid();
        let path_validated = side_args.path_validated();
        let connection_side = ConnectionSide::from(side_args);
        let side = connection_side.side();
        let initial_space = PacketSpace {
            crypto: Some(crypto.initial_keys(&init_cid, side)),
            ..PacketSpace::new(now)
        };
        let state = State::Handshake(state::Handshake {
            rem_cid_set: side.is_server(),
            expected_token: Bytes::new(),
            client_hello: None,
        });
        let mut rng = StdRng::from_seed(rng_seed);
        let current_keep_alive_interval = sample_keep_alive_interval(&config, &mut rng);
        let mut this = Self {
            endpoint_config,
            crypto,
            handshake_cid: loc_cid,
            rem_handshake_cid: rem_cid,
            local_cid_state: CidState::new(
                cid_gen.cid_len(),
                cid_gen.cid_lifetime(),
                now,
                if pref_addr_cid.is_some() { 2 } else { 1 },
            ),
            path: PathData::new(remote, allow_mtud, None, 0, now, &config),
            validated_remote: None,
            path_counter: 0,
            allow_mtud,
            local_ip,
            prev_path: None,
            state,
            side: connection_side,
            zero_rtt_enabled: false,
            zero_rtt_crypto: None,
            key_phase: false,
            // A small initial key phase size ensures peers that don't handle key updates correctly
            // fail sooner rather than later. It's okay for both peers to do this, as the first one
            // to perform an update will reset the other's key phase size in `update_keys`, and a
            // simultaneous key update by both is just like a regular key update with a really fast
            // response. Inspired by quic-go's similar behavior of performing the first key update
            // at the 100th short-header packet.
            key_phase_size: rng.random_range(10..1000),
            peer_params: TransportParameters::default(),
            orig_rem_cid: rem_cid,
            initial_dst_cid: init_cid,
            retry_src_cid: None,
            events: VecDeque::new(),
            endpoint_events: VecDeque::new(),
            spin_enabled: config.allow_spin && rng.random_ratio(7, 8),
            spin: false,
            spaces: [initial_space, PacketSpace::new(now), PacketSpace::new(now)],
            highest_space: SpaceId::Initial,
            prev_crypto: None,
            next_crypto: None,
            accepted_0rtt: false,
            permit_idle_reset: true,
            current_keep_alive_interval,
            idle_timeout: match config.max_idle_timeout {
                None | Some(VarInt(0)) => None,
                Some(dur) => Some(Duration::from_millis(dur.0)),
            },
            timers: TimerTable::default(),
            authentication_failures: 0,
            error: None,
            #[cfg(test)]
            packet_number_filter: match config.deterministic_packet_numbers {
                false => PacketNumberFilter::new(&mut rng),
                true => PacketNumberFilter::disabled(),
            },
            #[cfg(not(test))]
            packet_number_filter: PacketNumberFilter::new(&mut rng),

            path_responses: PathResponses::default(),
            close: false,

            ack_frequency: AckFrequencyState::new(get_max_ack_delay(
                &TransportParameters::default(),
            )),

            pto_count: 0,

            app_limited: false,
            receiving_ecn: false,
            total_authed_packets: 0,

            streams: StreamsState::new(
                side,
                config.max_concurrent_uni_streams,
                config.max_concurrent_bidi_streams,
                config.send_window,
                config.receive_window,
                config.stream_receive_window,
            ),
            datagrams: DatagramState::default(),
            config,
            rem_cids: CidQueue::new(rem_cid),
            rng,
            stats: ConnectionStats::default(),
            version,
        };
        if this.path.activate_initial().is_err() {
            this.kill(
                TransportError::INTERNAL_ERROR("congestion-controller activation failed").into(),
            );
            return this;
        }
        if path_validated {
            this.on_path_validated();
        }
        if side.is_client() {
            // Kick off the connection
            this.write_crypto();
            this.init_0rtt();
        }
        this
    }

    /// Returns the next time at which `handle_timeout` should be called
    ///
    /// The value returned may change after:
    /// - the application performed some I/O on the connection
    /// - a call was made to `handle_event`
    /// - a call to `poll_transmit` returned `Some`
    /// - a call was made to `handle_timeout`
    #[must_use]
    pub fn poll_timeout(&mut self) -> Option<Instant> {
        self.timers.next_timeout()
    }

    /// Returns application-facing events
    ///
    /// Connections should be polled for events after:
    /// - a call was made to `handle_event`
    /// - a call was made to `handle_timeout`
    #[must_use]
    pub fn poll(&mut self) -> Option<Event> {
        if let Some(x) = self.events.pop_front() {
            return Some(x);
        }

        if let Some(event) = self.streams.poll() {
            return Some(Event::Stream(event));
        }

        if let Some(err) = self.error.take() {
            return Some(Event::ConnectionLost { reason: err });
        }

        None
    }

    /// Return endpoint-facing events
    #[must_use]
    pub fn poll_endpoint_events(&mut self) -> Option<EndpointEvent> {
        self.endpoint_events.pop_front().map(EndpointEvent)
    }

    /// Provide control over streams
    #[must_use]
    pub fn streams(&mut self) -> Streams<'_> {
        Streams {
            state: &mut self.streams,
            conn_state: &self.state,
        }
    }

    /// Provide control over streams
    #[must_use]
    pub fn recv_stream(&mut self, id: StreamId) -> RecvStream<'_> {
        assert!(id.dir() == Dir::Bi || id.initiator() != self.side.side());
        self.streams.materialize_remote(id);
        RecvStream {
            id,
            state: &mut self.streams,
            pending: &mut self.spaces[SpaceId::Data].pending,
        }
    }

    /// Provide control over streams
    #[must_use]
    pub fn send_stream(&mut self, id: StreamId) -> SendStream<'_> {
        assert!(id.dir() == Dir::Bi || id.initiator() == self.side.side());
        self.streams.materialize_remote(id);
        SendStream {
            id,
            state: &mut self.streams,
            pending: &mut self.spaces[SpaceId::Data].pending,
            conn_state: &self.state,
        }
    }

    /// Returns packets to transmit
    ///
    /// Connections should be polled for transmit after:
    /// - the application performed some I/O on the connection
    /// - a call was made to `handle_event`
    /// - a call was made to `handle_timeout`
    ///
    /// `max_datagrams` specifies how many datagrams can be returned inside a
    /// single Transmit using GSO. This must be at least 1.
    #[must_use]
    pub fn poll_transmit(
        &mut self,
        now: Instant,
        max_datagrams: usize,
        buf: &mut Vec<u8>,
    ) -> Option<Transmit> {
        assert!(max_datagrams != 0);
        let max_datagrams = match self.config.enable_segmentation_offload {
            false => 1,
            true => max_datagrams,
        };
        let controller_metrics = self.path.congestion.metrics();
        let max_datagrams = match controller_metrics.send_quantum {
            Some(send_quantum) => {
                let datagrams = send_quantum / u64::from(self.path.current_mtu());
                max_datagrams.min(usize::try_from(datagrams).unwrap_or(usize::MAX).max(1))
            }
            None => max_datagrams,
        };

        let mut num_datagrams = 0;
        // Position in `buf` of the first byte of the current UDP datagram. When coalescing QUIC
        // packets, this can be earlier than the start of the current QUIC packet.
        let mut datagram_start = 0;
        let mut segment_size = usize::from(self.path.current_mtu());

        if let Some(challenge) = self.send_path_challenge(now, buf) {
            return Some(challenge);
        }
        // Every normally emitted datagram in this poll uses this exact codepoint. Pass the same
        // decision into packet tracking so later ECN validation counts only packets that were
        // actually marked on the wire.
        let transmit_ecn = self.path.sending_ecn.then_some(EcnCodepoint::Ect0);

        // If we need to send a probe, make sure we have something to send.
        for space in SpaceId::iter() {
            let request_immediate_ack =
                space == SpaceId::Data && self.peer_supports_ack_frequency();
            self.spaces[space].maybe_queue_probe(request_immediate_ack, &self.streams);
        }

        // Check whether we need to send a close message
        let close = match self.state {
            State::Drained => {
                self.app_limited = true;
                return None;
            }
            State::Draining | State::Closed(_) => {
                // self.close is only reset once the associated packet had been
                // encoded successfully
                if !self.close {
                    self.app_limited = true;
                    return None;
                }
                true
            }
            _ => false,
        };

        // Check whether we need to send an ACK_FREQUENCY frame
        if let Some(config) = &self.config.ack_frequency_config {
            if self.highest_space == SpaceId::Data
                && self.peer_supports_ack_frequency()
                && self.ack_frequency.should_send_ack_frequency(
                    self.path.rtt.get(),
                    self.path.congestion.window(),
                    self.path.current_mtu(),
                    self.path.reordering.packet_threshold_enabled(),
                    config,
                    &self.peer_params,
                )
            {
                self.spaces[SpaceId::Data].pending.ack_frequency = true;
            }
        }

        // Reserving capacity can provide more capacity than we asked for. However, we are not
        // allowed to write more than `segment_size`. Therefore the maximum capacity is tracked
        // separately.
        let mut buf_capacity = 0;

        let mut coalesce = true;
        let mut builder_storage: Option<PacketBuilder> = None;
        let mut sent_frames = None;
        let mut pad_datagram = false;
        let mut pad_datagram_to_mtu = false;
        // Pacing and congestion-window stalls both mean the application was not the limiter.
        let mut send_blocked = false;
        // Only a full congestion window supplies BBR's C.is_cwnd_limited signal.
        let mut cwnd_blocked = false;

        // Iterate over all spaces and find data to send
        let mut space_idx = 0;
        let spaces = [SpaceId::Initial, SpaceId::Handshake, SpaceId::Data];
        // This loop will potentially spend multiple iterations in the same `SpaceId`,
        // so we cannot trivially rewrite it to take advantage of `SpaceId::iter()`.
        while space_idx < spaces.len() {
            let space_id = spaces[space_idx];
            // Number of bytes available for frames if this is a 1-RTT packet. We're guaranteed to
            // be able to send an individual frame at least this large in the next 1-RTT
            // packet. This could be generalized to support every space, but it's only needed to
            // handle large fixed-size frames, which only exist in 1-RTT (application datagrams). We
            // don't account for coalesced packets potentially occupying space because frames can
            // always spill into the next datagram.
            let pn = self.packet_number_filter.peek(&self.spaces[SpaceId::Data]);
            let frame_space_1rtt =
                segment_size.saturating_sub(self.predict_1rtt_overhead(Some(pn)));

            // Is there data or a close message to send in this space?
            let can_send = self.space_can_send(now, space_id, frame_space_1rtt);
            if can_send.is_empty() && (!close || self.spaces[space_id].crypto.is_none()) {
                space_idx += 1;
                continue;
            }

            let mut ack_eliciting = !self.spaces[space_id].pending.is_empty(&self.streams)
                || self.spaces[space_id].ping_pending
                || self.spaces[space_id].immediate_ack_pending;
            if space_id == SpaceId::Data {
                ack_eliciting |= self.can_send_1rtt(now, frame_space_1rtt);
            }
            let mut ack_only = false;

            pad_datagram_to_mtu |= space_id == SpaceId::Data && self.config.pad_to_mtu;

            // Can we append more data into the current buffer?
            // It is not safe to assume that `buf.len()` is the end of the data,
            // since the last packet might not have been finished.
            let buf_end = if let Some(builder) = &builder_storage {
                buf.len().max(builder.min_size) + builder.tag_len
            } else {
                buf.len()
            };

            let tag_len = if let Some(ref crypto) = self.spaces[space_id].crypto {
                crypto.packet.local.tag_len()
            } else if space_id == SpaceId::Data {
                self.zero_rtt_crypto.as_ref().expect(
                    "sending packets in the application data space requires known 0-RTT or 1-RTT keys",
                ).packet.tag_len()
            } else {
                unreachable!("tried to send {:?} packet without keys", space_id)
            };
            if !coalesce || buf_capacity - buf_end < MIN_PACKET_SPACE + tag_len {
                // We need to send 1 more datagram and extend the buffer for that.

                // Is 1 more datagram allowed?
                if num_datagrams >= max_datagrams {
                    // No more datagrams allowed
                    break;
                }

                // Anti-amplification is only based on `total_sent`, which gets
                // updated at the end of this method. Therefore we pass the amount
                // of bytes for datagrams that are already created, as well as 1 byte
                // for starting another datagram. If there is any anti-amplification
                // budget left, we always allow a full MTU to be sent
                // (see https://github.com/quinn-rs/quinn/issues/1082)
                if self
                    .path
                    .anti_amplification_blocked(segment_size as u64 * (num_datagrams as u64) + 1)
                {
                    trace!("blocked by anti-amplification");
                    break;
                }

                // Congestion control and pacing checks
                // Tail loss probes must not be blocked by congestion, or a deadlock could arise
                // Closing emits only ACK/CONNECTION_CLOSE, not the pending data
                // used to compute ack_eliciting. The closed state cannot process
                // ACKs to reopen this gate. Upstream Quinn #2787.
                if ack_eliciting && self.spaces[space_id].loss_probes == 0 && !close {
                    // Assume the current packet will get padded to fill the segment
                    let untracked_bytes = if let Some(builder) = &builder_storage {
                        buf_capacity - builder.partial_encode.start
                    } else {
                        0
                    } as u64;
                    debug_assert!(untracked_bytes <= segment_size as u64);

                    let bytes_to_send = segment_size as u64 + untracked_bytes;
                    let full =
                        self.path.in_flight.bytes + bytes_to_send > self.path.congestion.window();
                    let blocked = if full {
                        cwnd_blocked = true;
                        true
                    } else if let Some(delay) = self.path.pacing.delay(
                        self.path.rtt.get(),
                        bytes_to_send,
                        self.path.current_mtu(),
                        now,
                        &controller_metrics,
                    ) {
                        self.timers.set(Timer::Pacing, delay);
                        true
                    } else {
                        false
                    };
                    if blocked {
                        send_blocked = true;
                        // RFC 9002 Sections 7 and 7.7. Only a separate, unpadded
                        // ACK can bypass either gate. Never amend a GSO batch,
                        // send an ACK in 0-RTT or bypass client Initial padding.
                        if can_send.acks
                            && self.spaces[space_id].crypto.is_some()
                            && builder_storage.is_none()
                            && num_datagrams == 0
                            && !(space_id == SpaceId::Initial && self.side.is_client())
                        {
                            ack_eliciting = false;
                            ack_only = true;
                            pad_datagram_to_mtu = false;
                            trace!("blocked sender releasing due ACK");
                        } else if full {
                            // Higher spaces may have loss probes.
                            trace!("blocked by congestion control");
                            space_idx += 1;
                            continue;
                        } else {
                            trace!("blocked by pacing");
                            break;
                        }
                    }
                }

                // Finish current packet
                if let Some(mut builder) = builder_storage.take() {
                    if pad_datagram {
                        builder.pad_to(MIN_INITIAL_SIZE);
                    }

                    if num_datagrams > 1 || pad_datagram_to_mtu {
                        // If too many padding bytes would be required to continue the GSO batch
                        // after this packet, end the GSO batch here. Ensures that fixed-size frames
                        // with heterogeneous sizes (e.g. application datagrams) won't inadvertently
                        // waste large amounts of bandwidth. The exact threshold is a bit arbitrary
                        // and might benefit from further tuning, though there's no universally
                        // optimal value.
                        //
                        // Additionally, if this datagram is a loss probe and `segment_size` is
                        // larger than `INITIAL_MTU`, then padding it to `segment_size` to continue
                        // the GSO batch would risk failure to recover from a reduction in path
                        // MTU. Loss probes are the only packets for which we might grow
                        // `buf_capacity` by less than `segment_size`.
                        const MAX_PADDING: usize = 16;
                        let packet_len_unpadded = cmp::max(builder.min_size, buf.len())
                            - datagram_start
                            + builder.tag_len;
                        if (packet_len_unpadded + MAX_PADDING < segment_size
                            && !pad_datagram_to_mtu)
                            || datagram_start + segment_size > buf_capacity
                        {
                            trace!(
                                "GSO truncated by demand for {} padding bytes or loss probe",
                                segment_size - packet_len_unpadded
                            );
                            builder_storage = Some(builder);
                            break;
                        }

                        // Pad the current datagram to GSO segment size so it can be included in the
                        // GSO batch.
                        builder.pad_to(segment_size as u16);
                    }

                    builder.finish_and_track(now, transmit_ecn, self, sent_frames.take(), buf);

                    if num_datagrams == 1 {
                        // Set the segment size for this GSO batch to the size of the first UDP
                        // datagram in the batch. Larger data that cannot be fragmented
                        // (e.g. application datagrams) will be included in a future batch. When
                        // sending large enough volumes of data for GSO to be useful, we expect
                        // packet sizes to usually be consistent, e.g. populated by max-size STREAM
                        // frames or uniformly sized datagrams.
                        segment_size = buf.len();
                        // Clip the unused capacity out of the buffer so future packets don't
                        // overrun
                        buf_capacity = buf.len();

                        // Check whether the data we planned to send will fit in the reduced segment
                        // size. If not, bail out and leave it for the next GSO batch so we don't
                        // end up trying to send an empty packet. We can't easily compute the right
                        // segment size before the original call to `space_can_send`, because at
                        // that time we haven't determined whether we're going to coalesce with the
                        // first datagram or potentially pad it to `MIN_INITIAL_SIZE`.
                        if space_id == SpaceId::Data {
                            let frame_space_1rtt =
                                segment_size.saturating_sub(self.predict_1rtt_overhead(Some(pn)));
                            if self
                                .space_can_send(now, space_id, frame_space_1rtt)
                                .is_empty()
                            {
                                break;
                            }
                        }
                    }
                }

                // Allocate space for another datagram
                let next_datagram_size_limit = match self.spaces[space_id].loss_probes {
                    0 => segment_size,
                    _ => {
                        self.spaces[space_id].loss_probes -= 1;
                        // Clamp the datagram to at most the minimum MTU to ensure that loss probes
                        // can get through and enable recovery even if the path MTU has shrank
                        // unexpectedly.
                        std::cmp::min(segment_size, usize::from(INITIAL_MTU))
                    }
                };
                buf_capacity += next_datagram_size_limit;
                if buf.capacity() < buf_capacity {
                    // We reserve the maximum space for sending `max_datagrams` upfront
                    // to avoid any reallocations if more datagrams have to be appended later on.
                    // Benchmarks have shown shown a 5-10% throughput improvement
                    // compared to continuously resizing the datagram buffer.
                    // While this will lead to over-allocation for small transmits
                    // (e.g. purely containing ACKs), modern memory allocators
                    // (e.g. mimalloc and jemalloc) will pool certain allocation sizes
                    // and therefore this is still rather efficient.
                    buf.reserve(max_datagrams * segment_size);
                }
                num_datagrams += 1;
                coalesce = true;
                pad_datagram = false;
                datagram_start = buf.len();

                debug_assert_eq!(
                    datagram_start % segment_size,
                    0,
                    "datagrams in a GSO batch must be aligned to the segment size"
                );
            } else {
                // We can append/coalesce the next packet into the current
                // datagram.
                // Finish current packet without adding extra padding
                if let Some(builder) = builder_storage.take() {
                    builder.finish_and_track(now, transmit_ecn, self, sent_frames.take(), buf);
                }
            }

            debug_assert!(buf_capacity - buf.len() >= MIN_PACKET_SPACE);

            //
            // From here on, we've determined that a packet will definitely be sent.
            //

            if self.spaces[SpaceId::Initial].crypto.is_some()
                && space_id == SpaceId::Handshake
                && self.side.is_client()
            {
                // A client stops both sending and processing Initial packets when it
                // sends its first Handshake packet.
                self.discard_space(now, SpaceId::Initial);
            }
            if let Some(ref mut prev) = self.prev_crypto {
                prev.update_unacked = false;
            }

            debug_assert!(
                builder_storage.is_none() && sent_frames.is_none(),
                "Previous packet must have been finished"
            );

            let builder = builder_storage.insert(PacketBuilder::new(
                now,
                space_id,
                self.rem_cids.active(),
                buf,
                buf_capacity,
                datagram_start,
                ack_eliciting,
                self,
            )?);
            coalesce = coalesce && !builder.short_header;

            // https://tools.ietf.org/html/draft-ietf-quic-transport-34#section-14.1
            pad_datagram |=
                space_id == SpaceId::Initial && (self.side.is_client() || ack_eliciting);

            if close {
                trace!("sending CONNECTION_CLOSE");
                // Encode ACKs before the ConnectionClose message, to give the receiver
                // a better approximate on what data has been processed. This is
                // especially important with ack delay, since the peer might not
                // have gotten any other ACK for the data earlier on.
                if !self.spaces[space_id].pending_acks.ranges().is_empty() {
                    let ack_budget = builder
                        .max_size
                        .saturating_sub(buf.len())
                        .saturating_sub(frame::ConnectionClose::SIZE_BOUND + 1);
                    Self::populate_acks(
                        now,
                        self.receiving_ecn,
                        &mut SentFrames::default(),
                        &mut self.spaces[space_id],
                        buf,
                        ack_budget,
                        &mut self.stats,
                    );
                }

                // Since there only 64 ACK frames there will always be enough space
                // to encode the ConnectionClose frame too. However we still have the
                // check here to prevent crashes if something changes.
                debug_assert!(
                    buf.len() + frame::ConnectionClose::SIZE_BOUND < builder.max_size,
                    "ACKs should leave space for ConnectionClose"
                );
                if buf.len() + frame::ConnectionClose::SIZE_BOUND < builder.max_size {
                    let max_frame_size = builder.max_size - buf.len();
                    match self.state {
                        State::Closed(state::Closed { ref reason }) => {
                            if space_id == SpaceId::Data || reason.is_transport_layer() {
                                reason.encode(buf, max_frame_size)
                            } else {
                                frame::ConnectionClose {
                                    error_code: TransportErrorCode::APPLICATION_ERROR,
                                    frame_type: None,
                                    reason: Bytes::new(),
                                }
                                .encode(buf, max_frame_size)
                            }
                        }
                        State::Draining => frame::ConnectionClose {
                            error_code: TransportErrorCode::NO_ERROR,
                            frame_type: None,
                            reason: Bytes::new(),
                        }
                        .encode(buf, max_frame_size),
                        _ => unreachable!(
                            "tried to make a close packet when the connection wasn't closed"
                        ),
                    }
                }
                if space_id == self.highest_space {
                    // Don't send another close packet
                    self.close = false;
                    // `CONNECTION_CLOSE` is the final packet
                    break;
                } else {
                    // Send a close frame in every possible space for robustness, per RFC9000
                    // "Immediate Close during the Handshake". Don't bother trying to send anything
                    // else.
                    space_idx += 1;
                    continue;
                }
            }

            // Send an off-path PATH_RESPONSE. Prioritized over on-path data to ensure that path
            // validation can occur while the link is saturated.
            if !ack_only && space_id == SpaceId::Data && num_datagrams == 1 {
                if let Some((token, remote)) = self.path_responses.pop_off_path(self.path.remote) {
                    // `unwrap` guaranteed to succeed because `builder_storage` was populated just
                    // above.
                    let mut builder = builder_storage.take().unwrap();
                    trace!("PATH_RESPONSE {:08x} (off-path)", token);
                    buf.write(frame::FrameType::PATH_RESPONSE);
                    buf.write(token);
                    self.stats.frame_tx.path_response += 1;
                    builder.pad_to(MIN_INITIAL_SIZE);
                    builder.finish_and_track(
                        now,
                        None,
                        self,
                        Some(SentFrames {
                            non_retransmits: true,
                            ..SentFrames::default()
                        }),
                        buf,
                    );
                    self.stats.udp_tx.on_sent(1, buf.len());
                    return Some(Transmit {
                        destination: remote,
                        size: buf.len(),
                        ecn: None,
                        segment_size: None,
                        src_ip: self.local_ip,
                    });
                }
            }

            let sent = if ack_only {
                let mut sent = SentFrames::default();
                let ack_budget = builder.max_size.saturating_sub(buf.len());
                Self::populate_acks(
                    now,
                    self.receiving_ecn,
                    &mut sent,
                    &mut self.spaces[space_id],
                    buf,
                    ack_budget,
                    &mut self.stats,
                );
                sent
            } else {
                self.populate_packet(now, space_id, buf, builder.max_size, builder.exact_number)
            };

            // ACK-only packets should only be sent when explicitly allowed. If we write them due to
            // any other reason, there is a bug which leads to one component announcing write
            // readiness while not writing any data. This degrades performance. The condition is
            // only checked if the full MTU is available and when potentially large fixed-size
            // frames aren't queued, so that lack of space in the datagram isn't the reason for just
            // writing ACKs.
            debug_assert!(
                !(sent.is_ack_only(&self.streams)
                    && !can_send.acks
                    && can_send.other
                    && (buf_capacity - builder.datagram_start) == self.path.current_mtu() as usize
                    && self.datagrams.outgoing.is_empty()),
                "SendableFrames was {can_send:?}, but only ACKs have been written"
            );
            pad_datagram |= sent.requires_padding;

            if sent.largest_acked.is_some() {
                finish_ack(&mut self.spaces[space_id], space_id, &mut self.timers);
            }

            // Keep information about the packet around until it gets finalized
            sent_frames = Some(sent);

            if ack_only {
                // End this transmit after the single ACK-only datagram so its
                // small wire length does not become a GSO segment size for any
                // subsequent packet.
                break;
            }

            // Don't increment space_idx.
            // We stay in the current space and check if there is more data to send.
        }

        // Finish the last packet
        if let Some(mut builder) = builder_storage {
            if pad_datagram {
                builder.pad_to(MIN_INITIAL_SIZE);
            }

            // If this datagram is a loss probe and `segment_size` is larger than `INITIAL_MTU`,
            // then padding it to `segment_size` would risk failure to recover from a reduction in
            // path MTU.
            // Loss probes are the only packets for which we might grow `buf_capacity`
            // by less than `segment_size`.
            if pad_datagram_to_mtu && buf_capacity >= datagram_start + segment_size {
                builder.pad_to(segment_size as u16);
            }

            let last_packet_number = builder.exact_number;
            builder.finish_and_track(now, transmit_ecn, self, sent_frames, buf);
            self.path
                .congestion
                .on_sent(now, buf.len() as u64, last_packet_number);

            self.config.qlog_sink.emit_recovery_metrics(
                self.pto_count,
                &mut self.path,
                now,
                self.orig_rem_cid,
            );
        }

        self.app_limited = buf.is_empty() && !send_blocked;

        if cwnd_blocked {
            self.path.congestion.on_cwnd_limited();
        }

        // Send MTU probe if necessary
        if buf.is_empty() && self.state.is_established() {
            let space_id = SpaceId::Data;
            let probe_size = self
                .path
                .mtud
                .poll_transmit(now, self.packet_number_filter.peek(&self.spaces[space_id]))?;

            let buf_capacity = probe_size as usize;
            buf.reserve(buf_capacity);

            let mut builder = PacketBuilder::new(
                now,
                space_id,
                self.rem_cids.active(),
                buf,
                buf_capacity,
                0,
                true,
                self,
            )?;

            // We implement MTU probes as ping packets padded up to the probe size
            buf.write(frame::FrameType::PING);
            self.stats.frame_tx.ping += 1;

            // If supported by the peer, we want no delays to the probe's ACK
            if self.peer_supports_ack_frequency() {
                buf.write(frame::FrameType::IMMEDIATE_ACK);
                self.stats.frame_tx.immediate_ack += 1;
            }

            builder.pad_to(probe_size);
            let sent_frames = SentFrames {
                non_retransmits: true,
                ..Default::default()
            };
            builder.finish_and_track(now, transmit_ecn, self, Some(sent_frames), buf);

            self.stats.path.sent_plpmtud_probes += 1;
            num_datagrams = 1;

            trace!(?probe_size, "writing MTUD probe");
        }

        if buf.is_empty() {
            return None;
        }

        trace!("sending {} bytes in {} datagrams", buf.len(), num_datagrams);
        self.path.total_sent = self.path.total_sent.saturating_add(buf.len() as u64);

        self.stats.udp_tx.on_sent(num_datagrams as u64, buf.len());

        Some(Transmit {
            destination: self.path.remote,
            size: buf.len(),
            ecn: transmit_ecn,
            segment_size: match num_datagrams {
                1 => None,
                _ => Some(segment_size),
            },
            src_ip: self.local_ip,
        })
    }

    /// Send PATH_CHALLENGE for a previous path if necessary
    fn send_path_challenge(&mut self, now: Instant, buf: &mut Vec<u8>) -> Option<Transmit> {
        let (prev_cid, prev_path) = self.prev_path.as_mut()?;
        if !prev_path.challenge_pending {
            return None;
        }
        prev_path.challenge_pending = false;
        let token = prev_path
            .challenge
            .expect("previous path challenge pending without token");
        let destination = prev_path.remote;
        debug_assert_eq!(
            self.highest_space,
            SpaceId::Data,
            "PATH_CHALLENGE queued without 1-RTT keys"
        );
        buf.reserve(MIN_INITIAL_SIZE as usize);

        let buf_capacity = buf.capacity();

        // Use the previous CID to avoid linking the new path with the previous path. We
        // don't bother accounting for possible retirement of that prev_cid because this is
        // sent once, immediately after migration, when the CID is known to be valid. Even
        // if a post-migration packet caused the CID to be retired, it's fair to pretend
        // this is sent first.
        let mut builder = PacketBuilder::new(
            now,
            SpaceId::Data,
            *prev_cid,
            buf,
            buf_capacity,
            0,
            false,
            self,
        )?;
        trace!("validating previous path with PATH_CHALLENGE {:08x}", token);
        buf.write(frame::FrameType::PATH_CHALLENGE);
        buf.write(token);
        self.stats.frame_tx.path_challenge += 1;

        // An endpoint MUST expand datagrams that contain a PATH_CHALLENGE frame
        // to at least the smallest allowed maximum datagram size of 1200 bytes,
        // unless the anti-amplification limit for the path does not permit
        // sending a datagram of this size
        builder.pad_to(MIN_INITIAL_SIZE);

        builder.finish(self, now, buf);
        self.stats.udp_tx.on_sent(1, buf.len());

        Some(Transmit {
            destination,
            size: buf.len(),
            ecn: None,
            segment_size: None,
            src_ip: self.local_ip,
        })
    }

    /// Indicate what types of frames are ready to send for the given space
    fn space_can_send(
        &self,
        now: Instant,
        space_id: SpaceId,
        frame_space_1rtt: usize,
    ) -> SendableFrames {
        if self.spaces[space_id].crypto.is_none()
            && (space_id != SpaceId::Data
                || self.zero_rtt_crypto.is_none()
                || self.side.is_server())
        {
            // No keys available for this space
            return SendableFrames::empty();
        }
        let mut can_send = self.spaces[space_id].can_send(&self.streams);
        if space_id == SpaceId::Data {
            can_send.other |= self.can_send_1rtt(now, frame_space_1rtt);
        }
        can_send
    }

    /// Process `ConnectionEvent`s generated by the associated `Endpoint`
    ///
    /// Will execute protocol logic upon receipt of a connection event, in turn preparing signals
    /// (including application `Event`s, `EndpointEvent`s and outgoing datagrams) that should be
    /// extracted through the relevant methods.
    pub fn handle_event(&mut self, event: ConnectionEvent) {
        use ConnectionEventInner::*;
        match event.0 {
            Datagram(DatagramConnectionEvent {
                now,
                remote,
                ecn,
                first_decode,
                remaining,
            }) => {
                // If this packet could initiate a migration and we're a client or a server that
                // forbids migration, drop the datagram. This could be relaxed to heuristically
                // permit NAT-rebinding-like migration.
                if remote != self.path.remote && !self.side.remote_may_migrate() {
                    trace!("discarding packet from unrecognized peer {}", remote);
                    return;
                }

                let was_anti_amplification_blocked = self.path.anti_amplification_blocked(1);

                self.stats.udp_rx.datagrams += 1;
                self.stats.udp_rx.bytes += first_decode.len() as u64;
                let data_len = first_decode.len();

                self.handle_decode(now, remote, ecn, first_decode);
                // The current `path` might have changed inside `handle_decode`,
                // since the packet could have triggered a migration. Make sure
                // the data received is accounted for the most recent path by accessing
                // `path` after `handle_decode`.
                self.path.total_recvd = self.path.total_recvd.saturating_add(data_len as u64);

                if let Some(data) = remaining {
                    self.stats.udp_rx.bytes += data.len() as u64;
                    self.handle_coalesced(now, remote, ecn, data);
                }

                self.config.qlog_sink.emit_recovery_metrics(
                    self.pto_count,
                    &mut self.path,
                    now,
                    self.orig_rem_cid,
                );

                if was_anti_amplification_blocked {
                    // A prior attempt to set the loss detection timer may have failed due to
                    // anti-amplification, so ensure it's set now. Prevents a handshake deadlock if
                    // the server's first flight is lost.
                    self.set_loss_detection_timer(now);
                }
            }
            NewIdentifiers(ids, now) => {
                self.local_cid_state.new_cids(&ids, now);
                ids.into_iter().rev().for_each(|frame| {
                    self.spaces[SpaceId::Data].pending.new_cids.push(frame);
                });
                // Update Timer::PushNewCid
                if self.timers.get(Timer::PushNewCid).is_none_or(|x| x <= now) {
                    self.reset_cid_retirement();
                }
            }
        }
    }

    /// Process timer expirations
    ///
    /// Executes protocol logic, potentially preparing signals (including application `Event`s,
    /// `EndpointEvent`s and outgoing datagrams) that should be extracted through the relevant
    /// methods.
    ///
    /// It is most efficient to call this immediately after the system clock reaches the latest
    /// `Instant` that was output by `poll_timeout`; however spurious extra calls will simply
    /// no-op and therefore are safe.
    pub fn handle_timeout(&mut self, now: Instant) {
        // One bounded removal step for runtimes using the original timeout API.
        // If more are due, poll_timeout stays ready and the reactor must revisit it.
        self.handle_timeout_with_datagram_budget(now, &mut 1);
    }

    /// Process timeouts using the caller's remaining local DATAGRAM cleanup allowance.
    ///
    /// The allowance counts removed queue entries, including empty payloads. Carry it across
    /// all inline work in one reactor turn. Other protocol timers are processed at zero budget;
    /// remaining due DATAGRAM entries keep the expiry timer ready for the next turn.
    pub fn handle_timeout_with_datagram_budget(&mut self, now: Instant, remaining: &mut usize) {
        for &timer in &Timer::VALUES {
            if !self.timers.is_expired(timer, now) {
                continue;
            }
            self.timers.stop(timer);
            trace!(timer = ?timer, "timeout");
            match timer {
                Timer::Close => {
                    self.state = State::Drained;
                    self.endpoint_events.push_back(EndpointEventInner::Drained);
                }
                Timer::Idle => {
                    self.kill(ConnectionError::TimedOut);
                }
                Timer::KeepAlive => {
                    trace!("sending keep-alive");
                    self.current_keep_alive_interval =
                        sample_keep_alive_interval(&self.config, &mut self.rng);
                    self.ping();
                }
                Timer::LossDetection => {
                    self.on_loss_detection_timeout(now);

                    self.config.qlog_sink.emit_recovery_metrics(
                        self.pto_count,
                        &mut self.path,
                        now,
                        self.orig_rem_cid,
                    );
                }
                Timer::KeyDiscard => {
                    self.zero_rtt_crypto = None;
                    self.prev_crypto = None;
                }
                Timer::PathValidation => {
                    debug!("path validation failed");
                    if let Some((_, prev)) = self.prev_path.take() {
                        if self.path.replace_with_activated(prev).is_err() {
                            self.kill(
                                TransportError::INTERNAL_ERROR(
                                    "congestion-controller activation failed",
                                )
                                .into(),
                            );
                            return;
                        }
                    }
                    self.path.challenge = None;
                    self.path.challenge_pending = false;
                }
                Timer::Pacing => trace!("pacing timer expired"),
                Timer::DatagramExpiry => self.expire_datagrams(now, remaining),
                Timer::PushNewCid => {
                    // Update `retire_prior_to` field in NEW_CONNECTION_ID frame
                    let num_new_cid = self.local_cid_state.on_cid_timeout().into();
                    if !self.state.is_closed() {
                        trace!(
                            "push a new cid to peer RETIRE_PRIOR_TO field {}",
                            self.local_cid_state.retire_prior_to()
                        );
                        self.endpoint_events
                            .push_back(EndpointEventInner::NeedIdentifiers(now, num_new_cid));
                    }
                }
                Timer::MaxAckDelay => {
                    trace!("max ack delay reached");
                    // This timer is only armed in the Data space
                    self.spaces[SpaceId::Data]
                        .pending_acks
                        .on_max_ack_delay_timeout()
                }
            }
        }
    }

    /// Close a connection immediately
    ///
    /// This does not ensure delivery of outstanding data. It is the application's responsibility to
    /// call this only when all important communications have been completed, e.g. by calling
    /// [`SendStream::finish`] on outstanding streams and waiting for the corresponding
    /// [`StreamEvent::Finished`] event.
    ///
    /// If [`Streams::send_streams`] returns 0, all outstanding stream data has been
    /// delivered. There may still be data from the peer that has not been received.
    ///
    /// [`StreamEvent::Finished`]: crate::StreamEvent::Finished
    pub fn close(&mut self, now: Instant, error_code: VarInt, reason: Bytes) {
        self.close_inner(
            now,
            Close::Application(frame::ApplicationClose { error_code, reason }),
        )
    }

    fn close_inner(&mut self, now: Instant, reason: Close) {
        let was_closed = self.state.is_closed();
        if !was_closed {
            self.close_common();
            self.set_close_timer(now);
            self.close = true;
            self.state = State::Closed(state::Closed { reason });
        }
    }

    /// Control datagrams
    pub fn datagrams(&mut self) -> Datagrams<'_> {
        Datagrams { conn: self }
    }

    /// Returns connection statistics
    pub fn stats(&self) -> ConnectionStats {
        let mut stats = self.stats;
        stats.path.rtt = self.path.rtt.get();
        stats.path.cwnd = self.path.congestion.window();
        stats.path.bandwidth_estimate = self.path.congestion.metrics().bandwidth_estimate;
        stats.path.current_mtu = self.path.mtud.current_mtu();

        stats
    }

    /// Ping the remote endpoint
    ///
    /// Causes an ACK-eliciting packet to be transmitted.
    pub fn ping(&mut self) {
        self.spaces[self.highest_space].ping_pending = true;
    }

    /// Request a congestion-controlled timing sample for a drained path.
    ///
    /// One shared request per STREAM activity. Without further activity,
    /// only a strictly improving RTT can fund another sample. PINGs do
    /// not advance STREAM activity. No timer or application work is armed.
    pub fn request_idle_rtt(&mut self) -> bool {
        if self.is_handshaking()
            || self.is_closed()
            || !self.path.validated
            || self.path.in_flight.bytes != 0
            || self.spaces[SpaceId::Data].can_send(&self.streams).other
            || self.has_stream_or_path_work()
            // Leave all the space to an already queued DATAGRAM. Its
            // packet may fit exactly and elicits its own feedback.
            || !self.datagrams.outgoing.is_empty()
        {
            return false;
        }
        let srtt = self.rtt();
        let stream_frames = self.stats.frame_tx.stream;
        if srtt <= self.min_rtt()
            || self.path.idle_rtt_request.as_ref().is_some_and(|last| {
                last.stream_frames == stream_frames && srtt >= last.srtt
            })
        {
            return false;
        }
        self.path.idle_rtt_request = Some(paths::IdleRttRequest {
            stream_frames,
            srtt,
            pending: true,
        });
        self.ping();
        true
    }

    /// Update traffic keys spontaneously
    ///
    /// This can be useful for testing key updates, as they otherwise only happen infrequently.
    pub fn force_key_update(&mut self) {
        if !self.state.is_established() {
            debug!("ignoring forced key update in illegal state");
            return;
        }
        if self.prev_crypto.is_some() {
            // We already just updated, or are currently updating, the keys. Concurrent key updates
            // are illegal.
            debug!("ignoring redundant forced key update");
            return;
        }
        self.update_keys(None, false);
    }

    // Compatibility wrapper for quinn < 0.11.7. Remove for 0.12.
    #[doc(hidden)]
    #[deprecated]
    pub fn initiate_key_update(&mut self) {
        self.force_key_update();
    }

    /// Get a session reference
    pub fn crypto_session(&self) -> &dyn crypto::Session {
        &*self.crypto
    }

    /// Whether the connection is in the process of being established
    ///
    /// If this returns `false`, the connection may be either established or closed, signaled by the
    /// emission of a `Connected` or `ConnectionLost` message respectively.
    pub fn is_handshaking(&self) -> bool {
        self.state.is_handshake()
    }

    /// Whether the connection is closed
    ///
    /// Closed connections cannot transport any further data. A connection becomes closed when
    /// either peer application intentionally closes it, or when either transport layer detects an
    /// error such as a time-out or certificate validation failure.
    ///
    /// A `ConnectionLost` event is emitted with details when the connection becomes closed.
    pub fn is_closed(&self) -> bool {
        self.state.is_closed()
    }

    /// Whether there is no longer any need to keep the connection around
    ///
    /// Closed connections become drained after a brief timeout to absorb any remaining in-flight
    /// packets from the peer. All drained connections have been closed.
    pub fn is_drained(&self) -> bool {
        self.state.is_drained()
    }

    /// For clients, if the peer accepted the 0-RTT data packets
    ///
    /// The value is meaningless until after the handshake completes.
    pub fn accepted_0rtt(&self) -> bool {
        self.accepted_0rtt
    }

    /// Whether 0-RTT is/was possible during the handshake
    pub fn has_0rtt(&self) -> bool {
        self.zero_rtt_enabled
    }

    /// Whether there are any pending retransmits
    pub fn has_pending_retransmits(&self) -> bool {
        !self.spaces[SpaceId::Data].pending.is_empty(&self.streams)
    }

    /// Look up whether we're the client or server of this Connection
    pub fn side(&self) -> Side {
        self.side.side()
    }

    /// The latest socket address for this connection's peer
    pub fn remote_address(&self) -> SocketAddr {
        self.path.remote
    }

    /// The last validated peer address and its observation revision.
    ///
    /// Unlike `remote_address`, this does not expose an unvalidated migration
    /// candidate. Initial validation is revision one; only confirmed address
    /// changes increment it. Failed validation/rollback preserves this value.
    pub fn validated_remote_address(&self) -> Option<(u64, SocketAddr)> {
        self.validated_remote
    }

    /// The local IP address which was used when the peer established
    /// the connection
    ///
    /// This can be different from the address the endpoint is bound to, in case
    /// the endpoint is bound to a wildcard address like `0.0.0.0` or `::`.
    ///
    /// This will return `None` for clients, or when no `local_ip` was passed to
    /// [`Endpoint::handle()`](crate::Endpoint::handle) for the datagrams establishing this
    /// connection.
    pub fn local_ip(&self) -> Option<IpAddr> {
        self.local_ip
    }

    /// Current best estimate of this connection's latency (round-trip-time)
    pub fn rtt(&self) -> Duration {
        self.path.rtt.get()
    }

    /// Minimum round-trip time observed on the current path
    pub fn min_rtt(&self) -> Duration {
        self.path.rtt.min()
    }

    /// Current state of this connection's congestion controller, for debugging purposes
    pub fn congestion_state(&self) -> &dyn Controller {
        self.path.congestion.as_ref()
    }

    /// Snapshot the exact active path and its controller in one state read.
    ///
    /// This is narrower than general connection statistics: it exists so a
    /// controller activation identity cannot be fused with RTT or flight from
    /// the predecessor/successor `PathData` during migration or rollback.
    pub fn active_path_snapshot(&self) -> ActivePathSnapshot {
        ActivePathSnapshot {
            smoothed_rtt: self.path.rtt.get(),
            rtt_sampled: self.path.rtt.sampled(),
            rtt_variance: self.path.rtt.variance(),
            bytes_in_flight: self.path.in_flight.bytes,
            current_mtu: self.path.mtud.current_mtu(),
            app_limited: self.app_limited,
            congestion: self.path.congestion.clone_box(),
        }
    }

    /// Observe active path and controller state through a borrowed view.
    ///
    /// The callback must be synchronous and return owned data; the controller
    /// borrow cannot escape it. Callers should keep the callback short and
    /// must not re-enter the connection while observing, since the runtime
    /// wrapper may hold its connection-state lock for this call.
    pub fn with_active_path_snapshot<R>(
        &self,
        observe: impl for<'a> FnOnce(ActivePathSnapshotRef<'a>) -> R,
    ) -> R {
        let path = &self.path;
        observe(ActivePathSnapshotRef {
            smoothed_rtt: path.rtt.get(),
            rtt_sampled: path.rtt.sampled(),
            rtt_variance: path.rtt.variance(),
            bytes_in_flight: path.in_flight.bytes,
            current_mtu: path.mtud.current_mtu(),
            app_limited: self.app_limited,
            congestion: path.congestion.as_ref(),
        })
    }

    /// Notify the active congestion controller that authenticated application
    /// traffic may now be offered on this connection.
    pub fn mark_application_ready(&mut self) {
        self.path.congestion.on_application_ready();
    }

    /// Resets path-specific settings.
    ///
    /// This will force-reset several subsystems related to a specific network path.
    /// Currently this is the congestion controller, round-trip estimator, and the MTU
    /// discovery.
    ///
    /// This is useful when it is known the underlying network path has changed and the old
    /// state of these subsystems is no longer valid or optimal. In this case it might be
    /// faster or reduce loss to settle on optimal values by restarting from the initial
    /// configuration in the [`TransportConfig`].
    pub fn path_changed(&mut self, now: Instant) {
        self.path_counter = self.path_counter.wrapping_add(1);
        if self
            .path
            .reset(now, &self.config, self.path_counter)
            .is_err()
        {
            self.kill(
                TransportError::INTERNAL_ERROR("congestion-controller activation failed").into(),
            );
        }
    }

    /// Modify the number of remotely initiated streams that may be concurrently open
    ///
    /// No streams may be opened by the peer unless fewer than `count` are already open. Large
    /// `count`s increase both minimum and worst-case memory consumption.
    pub fn set_max_concurrent_streams(&mut self, dir: Dir, count: VarInt) {
        self.streams.set_max_concurrent(dir, count);
        // If the limit was reduced, then a flow control update previously deemed insignificant may
        // now be significant.
        let pending = &mut self.spaces[SpaceId::Data].pending;
        self.streams.queue_max_stream_id(pending);
    }

    /// Current number of remotely initiated streams that may be concurrently open
    ///
    /// If the target for this limit is reduced using [`set_max_concurrent_streams`](Self::set_max_concurrent_streams),
    /// it will not change immediately, even if fewer streams are open. Instead, it will
    /// decrement by one for each time a remotely initiated stream of matching directionality is closed.
    pub fn max_concurrent_streams(&self, dir: Dir) -> u64 {
        self.streams.max_concurrent(dir)
    }

    /// See [`TransportConfig::send_window()`]
    pub fn set_send_window(&mut self, send_window: u64) {
        self.streams.set_send_window(send_window);
    }

    /// See [`TransportConfig::receive_window()`]
    pub fn set_receive_window(&mut self, receive_window: VarInt) {
        if self.streams.set_receive_window(receive_window) {
            self.spaces[SpaceId::Data].pending.max_data = true;
        }
    }

    fn on_ack_received(
        &mut self,
        now: Instant,
        space: SpaceId,
        ack: frame::Ack,
    ) -> Result<(), TransportError> {
        if ack.largest >= self.spaces[space].next_packet_number {
            return Err(TransportError::PROTOCOL_VIOLATION("unsent packet acked"));
        }
        let new_largest = {
            let space = &mut self.spaces[space];
            if space.largest_acked_packet.is_none_or(|pn| ack.largest > pn) {
                space.largest_acked_packet = Some(ack.largest);
                true
            } else {
                false
            }
        };

        let retained_ack = self.detect_spurious_loss(now, &ack, space);
        settle_lost_packet_owners(
            &mut self.path,
            self.prev_path.as_mut().map(|(_, path)| path),
            &retained_ack.retired_packets,
        );
        for &transaction in &retained_ack.abandoned_transactions {
            settle_retained_loss_owners(
                &mut self.path,
                self.prev_path.as_mut().map(|(_, path)| path),
                transaction,
                RetainedLossTerminal::Abandoned,
            );
        }
        // Avoid DoS from unreasonably huge ack ranges by filtering out just the new acks.
        let sent_bounds = self.spaces[space].sent_packets.bounds();
        let mut ack_ranges_stack = [(0u64, 0u64); 8];
        let mut ack_ranges_stack_len = 0usize;
        let mut ack_ranges_spill = Vec::new();
        for range in ack.iter() {
            self.packet_number_filter.check_ack(space, range.clone())?;
            if let Some((min_pn, max_pn)) = sent_bounds {
                let start = *range.start();
                let end = *range.end();
                if end < min_pn || start > max_pn {
                    continue;
                }
                if ack_ranges_spill.is_empty() && ack_ranges_stack_len < ack_ranges_stack.len() {
                    ack_ranges_stack[ack_ranges_stack_len] = (start, end);
                    ack_ranges_stack_len += 1;
                } else {
                    if ack_ranges_spill.is_empty() {
                        ack_ranges_spill.extend_from_slice(&ack_ranges_stack[..ack_ranges_stack_len]);
                    }
                    ack_ranges_spill.push((start, end));
                }
            }
        }
        let overlapping: &[(u64, u64)] = if !ack_ranges_spill.is_empty() {
            &ack_ranges_spill
        } else {
            &ack_ranges_stack[..ack_ranges_stack_len]
        };
        let mut newly_acked_stack = [0u64; 32];
        let mut newly_acked_stack_len = 0usize;
        let mut newly_acked_spill = Vec::new();
        // `ack.iter()` yields strictly disjoint ranges in descending order; iterating in reverse
        // visits every newly acknowledged packet in strictly ascending PN order without sorting
        // or index-0 shifts in `ArrayRangeSet`.
        for &(start, end) in overlapping.iter().rev() {
            self.spaces[space]
                .sent_packets
                .for_each_key_in_inclusive(start, end, |pn| {
                    if newly_acked_spill.is_empty()
                        && newly_acked_stack_len < newly_acked_stack.len()
                    {
                        newly_acked_stack[newly_acked_stack_len] = pn;
                        newly_acked_stack_len += 1;
                    } else {
                        if newly_acked_spill.is_empty() {
                            newly_acked_spill.reserve(64);
                            newly_acked_spill
                                .extend_from_slice(&newly_acked_stack[..newly_acked_stack_len]);
                        }
                        newly_acked_spill.push(pn);
                    }
                });
        }
        let newly_acked: &[u64] = if !newly_acked_spill.is_empty() {
            &newly_acked_spill
        } else {
            &newly_acked_stack[..newly_acked_stack_len]
        };

        if newly_acked.is_empty() {
            self.publish_reordering_evidence(now, None, retained_ack.oldest_reordered_send);
            // A late ACK can acknowledge retained loss evidence after the live sent-packet entry
            // was removed. It still advances the packet-space ECN baseline when it is the newest
            // ACK and the retained packet was actually sent ECT(0), but it has no live packet
            // identity that the current controller can consume.
            if new_largest && self.path.sending_ecn {
                if let Some(ecn) = ack.ecn {
                    self.process_ecn(now, space, retained_ack.ecn_marked_packets, ecn, None);
                } else if retained_ack.ecn_marked_packets != 0 {
                    debug!("ECN not acknowledged by peer");
                    self.path.sending_ecn = false;
                }
            }
            self.finish_spurious_loss_detection(&retained_ack);
            return Ok(());
        }

        let mut largest_current_controller_acked = None;
        let mut largest_current_rtt_acked = None;
        let mut live_ecn_marked_packets = 0u64;
        let mut live_ecn_marked_noncurrent_epoch = false;
        let mut largest_current_live_ecn_acked = None;
        let mut mtu_updated = false;
        for &packet in newly_acked {
            if let Some(info) = self.spaces[space].take(packet) {
                let ecn_marked = info.ecn_marked;
                if ecn_marked {
                    live_ecn_marked_packets = live_ecn_marked_packets.saturating_add(1);
                    live_ecn_marked_noncurrent_epoch |=
                        info.controller_epoch != self.path.controller_epoch();
                }
                if let Some(acked) = info.largest_acked {
                    // Assume ACKs for all packets below the largest acknowledged in `packet` have
                    // been received. This can cause the peer to spuriously retransmit if some of
                    // our earlier ACKs were lost, but allows for simpler state tracking. See
                    // discussion at
                    // https://www.rfc-editor.org/rfc/rfc9000.html#name-limiting-ranges-by-tracking
                    self.spaces[space].pending_acks.subtract_below(acked);
                }
                if path_owns_rtt_sample(&info, self.path.generation(), self.path.controller_epoch())
                {
                    largest_current_rtt_acked = Some((packet, info.time_sent));
                }

                // Notify MTU discovery that a packet was acked, because it might be an MTU probe
                mtu_updated |= self.path.mtud.on_acked(space, packet, info.size);

                // Notify ack frequency that a packet was acked, because it might contain an ACK_FREQUENCY frame
                self.ack_frequency.on_acked(packet);

                if let Some(sent) = self.on_packet_acked(now, packet, space, info) {
                    largest_current_controller_acked = Some((packet, sent));
                    if ecn_marked {
                        largest_current_live_ecn_acked = Some((packet, sent));
                    }
                }
            }
        }

        let (ecn_marked_packets, current_controller_ecn_ack) = ecn_ack_accounting(
            retained_ack.ecn_marked_packets,
            retained_ack.ecn_marked_noncurrent_epoch,
            live_ecn_marked_packets,
            live_ecn_marked_noncurrent_epoch,
            largest_current_live_ecn_acked,
        );

        let ack_delay =
            if new_largest && largest_current_rtt_acked.is_some() && space == SpaceId::Data {
                cmp::min(
                    self.ack_frequency.peer_max_ack_delay,
                    Duration::from_micros(ack.delay << self.peer_params.ack_delay_exponent.0),
                )
            } else {
                Duration::ZERO
            };
        if let Some((largest, _)) = largest_current_controller_acked {
            // The controller can still own packets from an earlier path.
            // Attribute delay only after handshake confirmation, when the
            // newly acknowledged largest packet also owns current-path RTT.
            let owns_delay = largest == ack.largest
                && largest_current_rtt_acked.is_some_and(|(pn, _)| pn == largest)
                && self.state.is_established()
                && self.spaces[SpaceId::Handshake].crypto.is_none();
            self.path.congestion.on_end_acks_with_delay(
                now,
                self.path.in_flight.bytes,
                self.app_limited,
                largest,
                space,
                if owns_delay {
                    ack_delay
                } else {
                    Duration::ZERO
                },
            );
        }
        if mtu_updated {
            // MTUD state changes immediately, but congestion-controller callbacks are serialized:
            // one received ACK is one complete controller transaction, followed by at most one
            // notification carrying the final MTU reached by that ACK.
            self.path
                .congestion
                .on_mtu_update(self.path.mtud.current_mtu());
        }

        if new_largest {
            if let Some((_, current_sent)) = largest_current_rtt_acked {
                let rtt = now.saturating_duration_since(current_sent);
                self.path.rtt.update(ack_delay, rtt);
                if self
                    .path
                    .idle_rtt_request
                    .as_mut()
                    .is_some_and(|request| mem::take(&mut request.pending))
                {
                    self.events.push_back(Event::IdleRttSampled);
                }
                if self.path.first_packet_after_rtt_sample.is_none() {
                    self.path.first_packet_after_rtt_sample =
                        Some((space, self.spaces[space].next_packet_number));
                }
            }
        }

        // Learn differential delay against this ACK transaction's current RTT.
        // Publishing before the RTT update retains a common queue increase as
        // future reordering allowance (and undercounts it when RTT falls).
        self.publish_reordering_evidence(
            now,
            largest_current_controller_acked.map(|(_, sent)| sent),
            retained_ack.oldest_reordered_send,
        );

        // Must be called before crypto/pto_count are clobbered
        self.detect_lost_packets(now, space, true);

        if self.peer_completed_address_validation() {
            self.pto_count = 0;
        }

        // Explicit congestion notification
        if self.path.sending_ecn {
            if let Some(ecn) = ack.ecn {
                // We only examine ECN counters from ACKs that we are certain we received in transmit
                // order, allowing us to compute an increase in ECN counts to compare against the number
                // of newly acked packets that remains well-defined in the presence of arbitrary packet
                // reordering.
                if new_largest {
                    self.process_ecn(
                        now,
                        space,
                        ecn_marked_packets,
                        ecn,
                        current_controller_ecn_ack,
                    );
                }
            } else if ecn_marked_packets != 0 {
                // Only a packet actually emitted with ECT(0) supplies evidence that the peer or
                // path failed to acknowledge ECN.
                debug!("ECN not acknowledged by peer");
                self.path.sending_ecn = false;
            }
        }

        // This ACK can both finish old evidence and introduce a new loss or valid CE. Resolve those
        // signals first, then accept undo only if the exact transaction still owns a complete
        // cross-space proof.
        self.finish_spurious_loss_detection(&retained_ack);
        self.set_loss_detection_timer(now);
        Ok(())
    }

    fn detect_spurious_loss(
        &mut self,
        now: Instant,
        ack: &frame::Ack,
        space: SpaceId,
    ) -> SpuriousLossDetection {
        let retention = 2 * self.path.rtt.pto_base();
        let controller_epoch = self.path.controller_epoch();
        detect_spurious_loss_in_spaces(
            &mut self.spaces,
            now,
            retention,
            ack,
            space,
            controller_epoch,
        )
    }

    fn publish_reordering_evidence(
        &mut self,
        now: Instant,
        newest_live_send: Option<Instant>,
        oldest_reordered_send: Option<Instant>,
    ) {
        if let Some(sent) = newest_live_send.max(oldest_reordered_send) {
            self.path.reordering.on_ack(sent);
        }
        if let Some(sent) = oldest_reordered_send {
            self.path
                .reordering
                .on_late_original(now, sent, self.path.rtt.conservative());
        }
        // Rebinding/rollback is one learned network-path lineage. An unrelated
        // network path has another epoch and must not inherit this evidence.
        if let Some((_, previous)) = self.prev_path.as_mut() {
            if previous.controller_epoch() == self.path.controller_epoch() {
                previous.reordering = self.path.reordering;
            }
        }
    }

    fn finish_spurious_loss_detection(&mut self, detection: &SpuriousLossDetection) {
        for &(controller_epoch, transaction) in &detection.matched_transactions {
            if has_retained_loss_for_transaction(&self.spaces, controller_epoch, transaction) {
                continue;
            }
            if settle_retained_loss_owners(
                &mut self.path,
                self.prev_path.as_mut().map(|(_, path)| path),
                (controller_epoch, transaction),
                RetainedLossTerminal::Spurious,
            ) {
                self.stats.path.spurious_congestion_events =
                    self.stats.path.spurious_congestion_events.saturating_add(1);
            }
        }
    }

    /// Expire retained loss evidence after two PTOs, matching current-main Quinn.
    fn drain_lost_packets(&mut self, now: Instant) {
        let two_pto = 2 * self.path.rtt.pto_base();
        let expired = expire_retained_losses_in_spaces(&mut self.spaces, now, two_pto);
        settle_lost_packet_owners(
            &mut self.path,
            self.prev_path.as_mut().map(|(_, path)| path),
            &expired.retired_packets,
        );
        for transaction in expired.abandoned_transactions {
            settle_retained_loss_owners(
                &mut self.path,
                self.prev_path.as_mut().map(|(_, path)| path),
                transaction,
                RetainedLossTerminal::Abandoned,
            );
        }
    }

    /// Process a new ECN block from an in-order ACK
    fn process_ecn(
        &mut self,
        now: Instant,
        space: SpaceId,
        accounted_ect0: u64,
        ecn: frame::EcnCounts,
        current_controller_ack: Option<(u64, Instant)>,
    ) {
        match self.spaces[space].detect_ecn(accounted_ect0, ecn) {
            Err(e) => {
                debug!("halting ECN due to verification failure: {}", e);
                self.path.sending_ecn = false;
                // Wipe out the existing value because it might be garbage and could interfere with
                // future attempts to use ECN on new paths.
                self.spaces[space].ecn_feedback = frame::EcnCounts::ZERO;
            }
            Ok(validation) => {
                if validation.congestion_experienced {
                    // CE is transport evidence even when its cumulative cohort cannot be safely
                    // attributed to the current congestion-controller epoch.
                    self.stats.path.congestion_events =
                        self.stats.path.congestion_events.saturating_add(1);
                }
                if let Some((largest_sent, largest_sent_time)) = ecn_congestion_controller_ack(
                    validation,
                    accounted_ect0,
                    current_controller_ack,
                ) {
                    self.path.congestion.on_congestion_event(
                        now,
                        largest_sent_time,
                        false,
                        true,
                        0,
                        largest_sent,
                        space,
                    );
                } else if validation.congestion_experienced {
                    trace!(
                        accounted = accounted_ect0,
                        cumulative_delta = validation.total_increase,
                        "withholding ambiguously attributed ECN congestion signal"
                    );
                }
                if validation.congestion_experienced {
                    // Any transport-valid CE interval makes a packet-loss undo ambiguous. Run this
                    // after an attributable controller response so even a CE-created snapshot is
                    // ineligible, while invalid ECN feedback above does not taint anything.
                    let controller_epoch = self.path.controller_epoch();
                    for transaction in
                        abandon_retained_transactions_for_epoch(&mut self.spaces, controller_epoch)
                    {
                        settle_retained_loss_owners(
                            &mut self.path,
                            self.prev_path.as_mut().map(|(_, path)| path),
                            transaction,
                            RetainedLossTerminal::Abandoned,
                        );
                    }
                    self.path.congestion.on_validated_ecn_congestion_event();
                }
            }
        }
    }

    // Not timing-aware, so it's safe to call this for inferred acks, such as arise from
    // high-latency handshakes
    fn on_packet_acked(
        &mut self,
        now: Instant,
        packet_number: u64,
        space: SpaceId,
        info: SentPacket,
    ) -> Option<Instant> {
        let time_sent = info.time_sent;
        self.remove_in_flight(&info);
        let current_controller_owned = controller_owns_packet(&info, self.path.controller_epoch())
            && self.path.challenge.is_none();
        if current_controller_owned {
            // Only pass ACKs to the congestion controller if we are not validating the current
            // path, so as to ignore any ACKs from older paths still coming in.
            self.path.congestion.on_ack_with_packet_state(
                now,
                info.time_sent,
                info.size.into(),
                info.app_limited,
                packet_number,
                space,
                info.delivery_state(),
                &self.path.rtt,
            );
        }
        self.discard_packet_metadata(packet_number, space, &info, current_controller_owned);

        // Update state for confirmed delivery of frames
        if let Some(retransmits) = info.retransmits.get() {
            for (id, _) in retransmits.reset_stream.iter() {
                self.streams.reset_acked(*id);
            }
        }

        for frame in info.stream_frames {
            self.streams.received_ack_of_at(frame, now);
        }

        current_controller_owned.then_some(time_sent)
    }

    fn set_key_discard_timer(&mut self, now: Instant, space: SpaceId) {
        let start = if self.zero_rtt_crypto.is_some() {
            now
        } else {
            self.prev_crypto
                .as_ref()
                .expect("no previous keys")
                .end_packet
                .as_ref()
                .expect("update not acknowledged yet")
                .1
        };
        self.timers
            .set(Timer::KeyDiscard, start + self.pto(space) * 3);
    }

    fn on_loss_detection_timeout(&mut self, now: Instant) {
        if let Some((_, pn_space)) = self.loss_time_and_space() {
            // Time threshold loss Detection
            self.detect_lost_packets(now, pn_space, false);
            self.set_loss_detection_timer(now);
            return;
        }

        let (_, space) = match self.pto_time_and_space(now) {
            Some(x) => x,
            None => {
                error!("PTO expired while unset");
                return;
            }
        };
        trace!(
            in_flight = self.path.in_flight.bytes,
            count = self.pto_count,
            ?space,
            "PTO fired"
        );

        let count = match self.path.in_flight.ack_eliciting {
            // A PTO when we're not expecting any ACKs must be due to handshake anti-amplification
            // deadlock preventions
            0 => {
                debug_assert!(!self.peer_completed_address_validation());
                1
            }
            // Conventional loss probe
            _ => 2,
        };
        self.spaces[space].loss_probes = self.spaces[space].loss_probes.saturating_add(count);
        self.pto_count = self.pto_count.saturating_add(1);
        self.set_loss_detection_timer(now);
    }

    fn detect_lost_packets(&mut self, now: Instant, pn_space: SpaceId, due_to_ack: bool) {
        let mut lost_packets = Vec::<u64>::new();
        let mut lost_mtu_probe = None;
        let in_flight_mtu_probe = self.path.mtud.in_flight_mtu_probe();
        let rtt = self.path.rtt.conservative();
        let loss_delay = self.path.reordering.loss_delay(
            cmp::max(rtt.mul_f32(self.config.time_threshold), TIMER_GRANULARITY),
            rtt,
        );

        let largest_acked_packet = self.spaces[pn_space].largest_acked_packet.unwrap();
        let packet_threshold = self.config.packet_threshold as u64;
        let packet_threshold_enabled = self.path.reordering.packet_threshold_enabled();
        let mut size_of_lost_packets = 0u64;
        let controller_epoch = self.path.controller_epoch();
        let mut controller_lost_bytes = 0u64;
        let mut controller_largest_lost = None;

        // InPersistentCongestion: Determine if all packets in the time period before the newest
        // lost packet, including the edges, are marked lost. PTO computation must always
        // include max ACK delay, i.e. operate as if in Data space (see RFC9001 §7.6.1).
        let congestion_period =
            self.pto(SpaceId::Data) * self.config.persistent_congestion_threshold;
        let mut persistent_congestion_start: Option<Instant> = None;
        let mut prev_packet = None;
        let mut in_persistent_congestion = false;

        let space = &mut self.spaces[pn_space];
        space.loss_time = None;
        let first_packet_after_rtt_sample = self.path.first_packet_after_rtt_sample;
        let sent_times_monotonic = space.sent_times_monotonic;
        let mut loss_time = None;

        space
            .sent_packets
            .for_each_before(largest_acked_packet, |packet, info| {
                let current_controller_owned = info.controller_epoch == controller_epoch;
                if !current_controller_owned || prev_packet != Some(packet.wrapping_sub(1)) {
                    // An intervening packet was acknowledged
                    persistent_congestion_start = None;
                }

                // Packets sent before now - loss_delay are deemed lost.
                // However, we avoid this subtraction as it can panic and there's no
                // saturating equivalent of this substraction operation with a Duration.
                let packet_too_old = now.saturating_duration_since(info.time_sent) >= loss_delay;
                if packet_too_old
                    || (packet_threshold_enabled
                        && largest_acked_packet >= packet + packet_threshold)
                {
                    if Some(packet) == in_flight_mtu_probe {
                        // Lost MTU probes are not included in `lost_packets`, because they should not
                        // trigger a congestion control response
                        lost_mtu_probe = in_flight_mtu_probe;
                    } else {
                        lost_packets.push(packet);
                        size_of_lost_packets += info.size as u64;
                        if current_controller_owned && info.ack_eliciting {
                            controller_lost_bytes =
                                controller_lost_bytes.saturating_add(info.size as u64);
                            controller_largest_lost = Some((packet, info.time_sent));
                        }
                        if current_controller_owned && info.ack_eliciting && due_to_ack {
                            match persistent_congestion_start {
                                // Two ACK-eliciting packets lost more than congestion_period apart, with no
                                // ACKed packets in between
                                Some(start) if info.time_sent - start > congestion_period => {
                                    in_persistent_congestion = true;
                                }
                                // Persistent congestion must start after the first RTT sample
                                None if first_packet_after_rtt_sample
                                    .is_some_and(|x| x < (pn_space, packet)) =>
                                {
                                    persistent_congestion_start = Some(info.time_sent);
                                }
                                _ => {}
                            }
                        }
                    }
                } else {
                    let next_loss_time = info.time_sent + loss_delay;
                    loss_time = Some(
                        loss_time.map_or(next_loss_time, |x| cmp::min(x, next_loss_time)),
                    );
                    if current_controller_owned {
                        persistent_congestion_start = None;
                    }
                    if sent_times_monotonic {
                        // All remaining packets have higher packet numbers and send times >= info.time_sent,
                        // so none can satisfy packet_too_old or packet_threshold or yield an earlier loss_time.
                        return std::ops::ControlFlow::Break(());
                    }
                }

                prev_packet = current_controller_owned.then_some(packet);
                std::ops::ControlFlow::Continue(())
            });
        space.loss_time = loss_time;

        self.drain_lost_packets(now);

        // OnPacketsLost
        if !lost_packets.is_empty() {
            self.stats.path.lost_packets += lost_packets.len() as u64;
            self.stats.path.lost_bytes += size_of_lost_packets;
            trace!(
                "packets lost: {:?}, bytes lost: {}",
                lost_packets, size_of_lost_packets
            );

            for &packet in &lost_packets {
                let info = self.spaces[pn_space].take(packet).unwrap(); // safe: lost_packets is populated just above
                let current_controller_owned = controller_owns_packet(&info, controller_epoch);
                let recovery_transaction = current_controller_owned
                    .then(|| {
                        self.path
                            .congestion
                            .on_packet_lost(info.size, packet, pn_space, now)
                    })
                    .flatten();
                self.config.qlog_sink.emit_packet_lost(
                    packet,
                    &info,
                    loss_delay,
                    pn_space,
                    now,
                    self.orig_rem_cid,
                );
                self.remove_in_flight(&info);
                self.discard_packet_metadata(packet, pn_space, &info, false);
                for frame in info.stream_frames {
                    self.streams.retransmit_at(frame, now);
                }
                self.spaces[pn_space].pending |= info.retransmits;
                self.path.mtud.on_non_probe_lost(packet, info.size);
                if current_controller_owned {
                    self.spaces[pn_space].lost_packets.insert(
                        packet,
                        LostPacket::new(
                            info.time_sent,
                            info.controller_epoch,
                            recovery_transaction,
                            info.ecn_marked,
                        ),
                    );
                }
            }

            if self.path.mtud.black_hole_detected(now) {
                self.stats.path.black_holes_detected += 1;
                self.path
                    .congestion
                    .on_mtu_update(self.path.mtud.current_mtu());
                if let Some(max_datagram_size) = self.datagrams().max_size() {
                    self.datagrams.drop_oversized(max_datagram_size);
                    self.refresh_datagram_expiry_timer();
                }
            }

            if let Some((controller_largest_lost, controller_largest_lost_sent)) =
                controller_largest_lost
            {
                self.stats.path.congestion_events += 1;
                self.path
                    .reordering
                    .on_loss(now, controller_largest_lost_sent);
                self.publish_reordering_evidence(now, None, None);
                self.path.congestion.on_congestion_event(
                    now,
                    controller_largest_lost_sent,
                    in_persistent_congestion,
                    false,
                    controller_lost_bytes,
                    controller_largest_lost,
                    pn_space,
                );
            }
        }

        // Handle a lost MTU probe
        if let Some(packet) = lost_mtu_probe {
            let info = self.spaces[SpaceId::Data].take(packet).unwrap(); // safe: lost_mtu_probe is omitted from lost_packets, and therefore must not have been removed yet
            self.remove_in_flight(&info);
            self.discard_packet_metadata(packet, SpaceId::Data, &info, false);
            self.path.mtud.on_probe_lost();
            self.stats.path.lost_plpmtud_probes += 1;
        }
    }

    fn loss_time_and_space(&self) -> Option<(Instant, SpaceId)> {
        SpaceId::iter()
            .filter_map(|id| Some((self.spaces[id].loss_time?, id)))
            .min_by_key(|&(time, _)| time)
    }

    fn pto_time_and_space(&self, now: Instant) -> Option<(Instant, SpaceId)> {
        let backoff = 2u32.pow(self.pto_count.min(MAX_BACKOFF_EXPONENT));
        let mut duration = self.path.rtt.pto_base() * backoff;

        if self.path.in_flight.ack_eliciting == 0 {
            debug_assert!(!self.peer_completed_address_validation());
            let space = match self.highest_space {
                SpaceId::Handshake => SpaceId::Handshake,
                _ => SpaceId::Initial,
            };
            return Some((now + duration, space));
        }

        let mut result = None;
        for space in SpaceId::iter() {
            if !self.spaces[space].has_in_flight() {
                continue;
            }
            if space == SpaceId::Data {
                // Skip ApplicationData until handshake completes.
                if self.is_handshaking() {
                    return result;
                }
                // Include max_ack_delay and backoff for ApplicationData.
                duration += self.ack_frequency.max_ack_delay_for_pto() * backoff;
            }
            let last_ack_eliciting = match self.spaces[space].time_of_last_ack_eliciting_packet {
                Some(time) => time,
                None => continue,
            };
            let pto = last_ack_eliciting + duration;
            if result.is_none_or(|(earliest_pto, _)| pto < earliest_pto) {
                result = Some((pto, space));
            }
        }
        result
    }

    fn peer_completed_address_validation(&self) -> bool {
        if self.side.is_server() || self.state.is_closed() {
            return true;
        }
        // The server is guaranteed to have validated our address if any of our handshake or 1-RTT
        // packets are acknowledged or we've seen HANDSHAKE_DONE and discarded handshake keys.
        self.spaces[SpaceId::Handshake]
            .largest_acked_packet
            .is_some()
            || self.spaces[SpaceId::Data].largest_acked_packet.is_some()
            || (self.spaces[SpaceId::Data].crypto.is_some()
                && self.spaces[SpaceId::Handshake].crypto.is_none())
    }

    fn set_loss_detection_timer(&mut self, now: Instant) {
        if self.state.is_closed() {
            // No loss detection takes place on closed connections, and `close_common` already
            // stopped time timer. Ensure we don't restart it inadvertently, e.g. in response to a
            // reordered packet being handled by state-insensitive code.
            return;
        }

        if let Some((loss_time, _)) = self.loss_time_and_space() {
            // Time threshold loss detection.
            self.timers.set(Timer::LossDetection, loss_time);
            return;
        }

        if self.path.anti_amplification_blocked(1) {
            // We wouldn't be able to send anything, so don't bother.
            self.timers.stop(Timer::LossDetection);
            return;
        }

        if self.path.in_flight.ack_eliciting == 0 && self.peer_completed_address_validation() {
            // There is nothing to detect lost, so no timer is set. However, the client needs to arm
            // the timer if the server might be blocked by the anti-amplification limit.
            self.timers.stop(Timer::LossDetection);
            return;
        }

        // Determine which PN space to arm PTO for.
        // Calculate PTO duration
        if let Some((timeout, _)) = self.pto_time_and_space(now) {
            self.timers.set(Timer::LossDetection, timeout);
        } else {
            self.timers.stop(Timer::LossDetection);
        }
    }

    /// Probe Timeout
    fn pto(&self, space: SpaceId) -> Duration {
        let max_ack_delay = match space {
            SpaceId::Initial | SpaceId::Handshake => Duration::ZERO,
            SpaceId::Data => self.ack_frequency.max_ack_delay_for_pto(),
        };
        self.path.rtt.pto_base() + max_ack_delay
    }

    fn on_packet_authenticated(
        &mut self,
        now: Instant,
        space_id: SpaceId,
        ecn: Option<EcnCodepoint>,
        packet: Option<u64>,
        spin: bool,
        is_1rtt: bool,
    ) {
        self.total_authed_packets += 1;
        self.reset_keep_alive(now);
        self.reset_idle_timeout(now, space_id);
        self.permit_idle_reset = true;
        self.receiving_ecn |= ecn.is_some();
        if let Some(x) = ecn {
            let space = &mut self.spaces[space_id];
            space.ecn_counters += x;

            if x.is_ce() {
                space.pending_acks.set_immediate_ack_required();
            }
        }

        let packet = match packet {
            Some(x) => x,
            None => return,
        };
        if self.side.is_server() {
            if self.spaces[SpaceId::Initial].crypto.is_some() && space_id == SpaceId::Handshake {
                // A server stops sending and processing Initial packets when it receives its first Handshake packet.
                self.discard_space(now, SpaceId::Initial);
            }
            if self.zero_rtt_crypto.is_some() && is_1rtt {
                // Discard 0-RTT keys soon after receiving a 1-RTT packet
                self.set_key_discard_timer(now, space_id)
            }
        }
        let space = &mut self.spaces[space_id];
        space.pending_acks.insert_one(packet, now);
        if packet >= space.rx_packet {
            space.rx_packet = packet;
            // Update outgoing spin bit, inverting iff we're the client
            self.spin = self.side.is_client() ^ spin;
        }

        self.config.qlog_sink.emit_packet_received(
            packet,
            space_id,
            !is_1rtt,
            now,
            self.orig_rem_cid,
        );
    }

    fn reset_idle_timeout(&mut self, now: Instant, space: SpaceId) {
        let timeout = match self.idle_timeout {
            None => return,
            Some(dur) => dur,
        };
        if self.state.is_closed() {
            self.timers.stop(Timer::Idle);
            return;
        }
        let dt = cmp::max(timeout, 3 * self.pto(space));
        self.timers.set(Timer::Idle, now + dt);
    }

    fn reset_keep_alive(&mut self, now: Instant) {
        let interval = match self.current_keep_alive_interval {
            Some(x) if self.state.is_established() => x,
            _ => return,
        };
        self.timers.set(Timer::KeepAlive, now + interval);
    }

    fn reset_cid_retirement(&mut self) {
        if let Some(t) = self.local_cid_state.next_timeout() {
            self.timers.set(Timer::PushNewCid, t);
        }
    }

    /// Handle the already-decrypted first packet from the client
    ///
    /// Decrypting the first packet in the `Endpoint` allows stateless packet handling to be more
    /// efficient.
    pub(crate) fn handle_first_packet(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        ecn: Option<EcnCodepoint>,
        packet_number: u64,
        packet: InitialPacket,
        remaining: Option<BytesMut>,
    ) -> Result<(), ConnectionError> {
        let span = trace_span!("first recv");
        let _guard = span.enter();
        debug_assert!(self.side.is_server());
        let len = packet.header_data.len() + packet.payload.len();
        self.path.total_recvd = len as u64;

        match self.state {
            State::Handshake(ref mut state) => {
                state.expected_token = packet.header.token.clone();
            }
            _ => unreachable!("first packet must be delivered in Handshake state"),
        }

        self.on_packet_authenticated(
            now,
            SpaceId::Initial,
            ecn,
            Some(packet_number),
            false,
            false,
        );

        self.process_decrypted_packet(now, remote, Some(packet_number), packet.into())?;
        if let Some(data) = remaining {
            self.handle_coalesced(now, remote, ecn, data);
        }

        self.config.qlog_sink.emit_recovery_metrics(
            self.pto_count,
            &mut self.path,
            now,
            self.orig_rem_cid,
        );

        Ok(())
    }

    fn init_0rtt(&mut self) {
        let (header, packet) = match self.crypto.early_crypto() {
            Some(x) => x,
            None => return,
        };
        if self.side.is_client() {
            match self.crypto.transport_parameters() {
                Ok(params) => {
                    let params = params
                        .expect("crypto layer didn't supply transport parameters with ticket");
                    // Certain values must not be cached
                    let params = TransportParameters {
                        initial_src_cid: None,
                        original_dst_cid: None,
                        preferred_address: None,
                        retry_src_cid: None,
                        stateless_reset_token: None,
                        min_ack_delay: None,
                        ack_delay_exponent: TransportParameters::default().ack_delay_exponent,
                        max_ack_delay: TransportParameters::default().max_ack_delay,
                        ..params
                    };
                    self.set_peer_params(params);
                }
                Err(e) => {
                    error!("session ticket has malformed transport parameters: {}", e);
                    return;
                }
            }
        }
        trace!("0-RTT enabled");
        self.zero_rtt_enabled = true;
        self.zero_rtt_crypto = Some(ZeroRttCrypto { header, packet });
    }

    fn read_crypto(
        &mut self,
        space: SpaceId,
        crypto: &frame::Crypto,
        payload_len: usize,
    ) -> Result<(), TransportError> {
        let expected = if !self.state.is_handshake() {
            SpaceId::Data
        } else if self.highest_space == SpaceId::Initial {
            SpaceId::Initial
        } else {
            // On the server, self.highest_space can be Data after receiving the client's first
            // flight, but we expect Handshake CRYPTO until the handshake is complete.
            SpaceId::Handshake
        };
        // We can't decrypt Handshake packets when highest_space is Initial, CRYPTO frames in 0-RTT
        // packets are illegal, and we don't process 1-RTT packets until the handshake is
        // complete. Therefore, we will never see CRYPTO data from a later-than-expected space.
        debug_assert!(space <= expected, "received out-of-order CRYPTO data");

        let end = crypto.offset + crypto.data.len() as u64;
        if space < expected && end > self.spaces[space].crypto_stream.bytes_read() {
            warn!(
                "received new {:?} CRYPTO data when expecting {:?}",
                space, expected
            );
            return Err(TransportError::PROTOCOL_VIOLATION(
                "new data at unexpected encryption level",
            ));
        }

        let space = &mut self.spaces[space];
        let max = end.saturating_sub(space.crypto_stream.bytes_read());
        if max > self.config.crypto_buffer_size as u64 {
            return Err(TransportError::CRYPTO_BUFFER_EXCEEDED(""));
        }

        space
            .crypto_stream
            .insert(crypto.offset, crypto.data.clone(), payload_len)
            .map_err(|_| TransportError::INTERNAL_ERROR("too many gaps in crypto stream buffer"))?;

        while let Some(chunk) = space.crypto_stream.read(usize::MAX, true) {
            trace!("consumed {} CRYPTO bytes", chunk.bytes.len());
            if self.crypto.read_handshake(&chunk.bytes)? {
                self.events.push_back(Event::HandshakeDataReady);
            }
        }

        Ok(())
    }

    fn write_crypto(&mut self) {
        loop {
            let space = self.highest_space;
            let mut outgoing = Vec::new();
            if let Some(crypto) = self.crypto.write_handshake(&mut outgoing) {
                match space {
                    SpaceId::Initial => {
                        self.upgrade_crypto(SpaceId::Handshake, crypto);
                    }
                    SpaceId::Handshake => {
                        self.upgrade_crypto(SpaceId::Data, crypto);
                    }
                    _ => unreachable!("got updated secrets during 1-RTT"),
                }
            }
            if outgoing.is_empty() {
                if space == self.highest_space {
                    break;
                } else {
                    // Keys updated, check for more data to send
                    continue;
                }
            }
            let offset = self.spaces[space].crypto_offset;
            let outgoing = Bytes::from(outgoing);
            if let State::Handshake(ref mut state) = self.state {
                if space == SpaceId::Initial && offset == 0 && self.side.is_client() {
                    state.client_hello = Some(outgoing.clone());
                }
            }
            self.spaces[space].crypto_offset += outgoing.len() as u64;
            trace!("wrote {} {:?} CRYPTO bytes", outgoing.len(), space);
            self.spaces[space].pending.crypto.push_back(frame::Crypto {
                offset,
                data: outgoing,
            });
        }
    }

    /// Switch to stronger cryptography during handshake
    fn upgrade_crypto(&mut self, space: SpaceId, crypto: Keys) {
        debug_assert!(
            self.spaces[space].crypto.is_none(),
            "already reached packet space {space:?}"
        );
        trace!("{:?} keys ready", space);
        if space == SpaceId::Data {
            // Precompute the first key update
            self.next_crypto = Some(
                self.crypto
                    .next_1rtt_keys()
                    .expect("handshake should be complete"),
            );
        }

        self.spaces[space].crypto = Some(crypto);
        debug_assert!(space as usize > self.highest_space as usize);
        self.highest_space = space;
        if space == SpaceId::Data && self.side.is_client() {
            // Discard 0-RTT keys because 1-RTT keys are available.
            self.zero_rtt_crypto = None;
        }
    }

    fn discard_space(&mut self, now: Instant, space_id: SpaceId) {
        debug_assert!(space_id != SpaceId::Data);
        trace!("discarding {:?} keys", space_id);
        if space_id == SpaceId::Initial {
            // No longer needed
            if let ConnectionSide::Client { token, .. } = &mut self.side {
                *token = Bytes::new();
            }
        }
        let space = &mut self.spaces[space_id];
        space.crypto = None;
        space.time_of_last_ack_eliciting_packet = None;
        space.loss_time = None;
        let sent_packets = mem::take(&mut space.sent_packets).into_vec();
        for (number, packet) in sent_packets {
            self.remove_in_flight(&packet);
            self.discard_packet_metadata(number, space_id, &packet, false);
        }
        self.set_loss_detection_timer(now)
    }

    fn handle_coalesced(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        ecn: Option<EcnCodepoint>,
        data: BytesMut,
    ) {
        self.path.total_recvd = self.path.total_recvd.saturating_add(data.len() as u64);
        let mut remaining = Some(data);
        while let Some(data) = remaining {
            match PartialDecode::new(
                data,
                &FixedLengthConnectionIdParser::new(self.local_cid_state.cid_len()),
                &[self.version],
                self.endpoint_config.grease_quic_bit,
            ) {
                Ok((partial_decode, rest)) => {
                    remaining = rest;
                    self.handle_decode(now, remote, ecn, partial_decode);
                }
                Err(e) => {
                    trace!("malformed header: {}", e);
                    return;
                }
            }
        }
    }

    fn handle_decode(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        ecn: Option<EcnCodepoint>,
        partial_decode: PartialDecode,
    ) {
        if let Some(decoded) = packet_crypto::unprotect_header(
            partial_decode,
            &self.spaces,
            self.zero_rtt_crypto.as_ref(),
            self.peer_params.stateless_reset_token,
        ) {
            self.handle_packet(now, remote, ecn, decoded.packet, decoded.stateless_reset);
        }
    }

    fn handle_packet(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        ecn: Option<EcnCodepoint>,
        packet: Option<Packet>,
        stateless_reset: bool,
    ) {
        self.stats.udp_rx.ios += 1;
        if let Some(ref packet) = packet {
            trace!(
                "got {:?} packet ({} bytes) from {} using id {}",
                packet.header.space(),
                packet.payload.len() + packet.header_data.len(),
                remote,
                packet.header.dst_cid(),
            );
        }

        if self.is_handshaking() && remote != self.path.remote {
            debug!("discarding packet with unexpected remote during handshake");
            return;
        }

        let was_closed = self.state.is_closed();
        let was_drained = self.state.is_drained();

        let decrypted = match packet {
            None => Err(None),
            Some(mut packet) => self
                .decrypt_packet(now, &mut packet)
                .map(move |number| (packet, number)),
        };
        let result = match decrypted {
            _ if stateless_reset => {
                debug!("got stateless reset");
                Err(ConnectionError::Reset)
            }
            Err(Some(e)) => {
                warn!("illegal packet: {}", e);
                Err(e.into())
            }
            Err(None) => {
                debug!("failed to authenticate packet");
                self.authentication_failures += 1;
                let integrity_limit = self.spaces[self.highest_space]
                    .crypto
                    .as_ref()
                    .unwrap()
                    .packet
                    .local
                    .integrity_limit();
                if self.authentication_failures > integrity_limit {
                    Err(TransportError::AEAD_LIMIT_REACHED("integrity limit violated").into())
                } else {
                    return;
                }
            }
            Ok((packet, number)) => {
                let span = match number {
                    Some(pn) => trace_span!("recv", space = ?packet.header.space(), pn),
                    None => trace_span!("recv", space = ?packet.header.space()),
                };
                let _guard = span.enter();

                let is_duplicate = |n| self.spaces[packet.header.space()].dedup.insert(n);
                if number.is_some_and(is_duplicate) {
                    debug!("discarding possible duplicate packet");
                    return;
                } else if self.state.is_handshake() && packet.header.is_short() {
                    // TODO: SHOULD buffer these to improve reordering tolerance.
                    trace!("dropping short packet during handshake");
                    return;
                } else {
                    if let Header::Initial(InitialHeader { ref token, .. }) = packet.header {
                        if let State::Handshake(ref hs) = self.state {
                            if self.side.is_server() && token != &hs.expected_token {
                                // Clients must send the same retry token in every Initial. Initial
                                // packets can be spoofed, so we discard rather than killing the
                                // connection.
                                warn!("discarding Initial with invalid retry token");
                                return;
                            }
                        }
                    }

                    if !self.state.is_closed() {
                        let spin = match packet.header {
                            Header::Short { spin, .. } => spin,
                            _ => false,
                        };
                        self.on_packet_authenticated(
                            now,
                            packet.header.space(),
                            ecn,
                            number,
                            spin,
                            packet.header.is_1rtt(),
                        );
                    }

                    self.process_decrypted_packet(now, remote, number, packet)
                }
            }
        };

        // State transitions for error cases
        if let Err(conn_err) = result {
            self.error = Some(conn_err.clone());
            self.state = match conn_err {
                ConnectionError::ApplicationClosed(reason) => State::closed(reason),
                ConnectionError::ConnectionClosed(reason) => State::closed(reason),
                ConnectionError::Reset
                | ConnectionError::TransportError(TransportError {
                    code: TransportErrorCode::AEAD_LIMIT_REACHED,
                    ..
                }) => State::Drained,
                ConnectionError::TimedOut => {
                    unreachable!("timeouts aren't generated by packet processing");
                }
                ConnectionError::TransportError(err) => {
                    debug!("closing connection due to transport error: {}", err);
                    State::closed(err)
                }
                ConnectionError::VersionMismatch => State::Draining,
                ConnectionError::LocallyClosed => {
                    unreachable!("LocallyClosed isn't generated by packet processing");
                }
                ConnectionError::CidsExhausted => {
                    unreachable!("CidsExhausted isn't generated by packet processing");
                }
            };
        }

        if !was_closed && self.state.is_closed() {
            self.close_common();
            if !self.state.is_drained() {
                self.set_close_timer(now);
            }
        }
        if !was_drained && self.state.is_drained() {
            self.endpoint_events.push_back(EndpointEventInner::Drained);
            // Close timer may have been started previously, e.g. if we sent a close and got a
            // stateless reset in response
            self.timers.stop(Timer::Close);
        }

        // Transmit CONNECTION_CLOSE if necessary
        if let State::Closed(_) = self.state {
            self.close = remote == self.path.remote;
        }
    }

    fn process_decrypted_packet(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        number: Option<u64>,
        packet: Packet,
    ) -> Result<(), ConnectionError> {
        let state = match self.state {
            State::Established => {
                match packet.header.space() {
                    SpaceId::Data => self.process_payload(now, remote, number.unwrap(), packet)?,
                    _ if packet.header.has_frames() => self.process_early_payload(now, packet)?,
                    _ => {
                        trace!("discarding unexpected pre-handshake packet");
                    }
                }
                return Ok(());
            }
            State::Closed(_) => {
                for result in frame::Iter::new(packet.payload.freeze())? {
                    let frame = match result {
                        Ok(frame) => frame,
                        Err(err) => {
                            debug!("frame decoding error: {err:?}");
                            continue;
                        }
                    };

                    if let Frame::Padding = frame {
                        continue;
                    };

                    self.stats.frame_rx.record(&frame);

                    if let Frame::Close(_) = frame {
                        trace!("draining");
                        self.state = State::Draining;
                        break;
                    }
                }
                return Ok(());
            }
            State::Draining | State::Drained => return Ok(()),
            State::Handshake(ref mut state) => state,
        };

        match packet.header {
            Header::Retry {
                src_cid: rem_cid, ..
            } => {
                if self.side.is_server() {
                    return Err(TransportError::PROTOCOL_VIOLATION("client sent Retry").into());
                }

                if self.total_authed_packets > 1
                            || packet.payload.len() <= 16 // token + 16 byte tag
                            || !self.crypto.is_valid_retry(
                                &self.rem_cids.active(),
                                &packet.header_data,
                                &packet.payload,
                            )
                {
                    trace!("discarding invalid Retry");
                    // - After the client has received and processed an Initial or Retry
                    //   packet from the server, it MUST discard any subsequent Retry
                    //   packets that it receives.
                    // - A client MUST discard a Retry packet with a zero-length Retry Token
                    //   field.
                    // - Clients MUST discard Retry packets that have a Retry Integrity Tag
                    //   that cannot be validated
                    return Ok(());
                }

                trace!("retrying with CID {}", rem_cid);
                let client_hello = state.client_hello.take().unwrap();
                self.retry_src_cid = Some(rem_cid);
                self.rem_cids.update_initial_cid(rem_cid);
                self.rem_handshake_cid = rem_cid;

                let space = &mut self.spaces[SpaceId::Initial];
                if let Some(info) = space.take(0) {
                    if self
                        .on_packet_acked(now, 0, SpaceId::Initial, info)
                        .is_some()
                    {
                        // Retry implicitly acknowledges the first Initial. Pair the synthetic
                        // per-packet callback with the same ACK-batch boundary as a wire ACK so
                        // rate-sampling controllers never retain an open Initial-space epoch.
                        self.path.congestion.on_end_acks(
                            now,
                            self.path.in_flight.bytes,
                            self.app_limited,
                            Some(0),
                            SpaceId::Initial,
                        );
                    }
                };

                self.discard_space(now, SpaceId::Initial); // Make sure we clean up after any retransmitted Initials
                self.spaces[SpaceId::Initial] = PacketSpace {
                    crypto: Some(self.crypto.initial_keys(&rem_cid, self.side.side())),
                    next_packet_number: self.spaces[SpaceId::Initial].next_packet_number,
                    crypto_offset: client_hello.len() as u64,
                    ..PacketSpace::new(now)
                };
                self.spaces[SpaceId::Initial]
                    .pending
                    .crypto
                    .push_back(frame::Crypto {
                        offset: 0,
                        data: client_hello,
                    });

                // Retransmit all 0-RTT data
                let zero_rtt = mem::take(&mut self.spaces[SpaceId::Data].sent_packets).into_vec();
                for (number, info) in zero_rtt {
                    self.remove_in_flight(&info);
                    self.discard_packet_metadata(number, SpaceId::Data, &info, false);
                    self.spaces[SpaceId::Data].pending |= info.retransmits;
                }
                self.streams.retransmit_all_for_0rtt();

                let token_len = packet.payload.len() - 16;
                let ConnectionSide::Client { ref mut token, .. } = self.side else {
                    unreachable!("we already short-circuited if we're server");
                };
                *token = packet.payload.freeze().split_to(token_len);
                self.state = State::Handshake(state::Handshake {
                    expected_token: Bytes::new(),
                    rem_cid_set: false,
                    client_hello: None,
                });
                Ok(())
            }
            Header::Long {
                ty: LongType::Handshake,
                src_cid: rem_cid,
                ..
            } => {
                if rem_cid != self.rem_handshake_cid {
                    debug!(
                        "discarding packet with mismatched remote CID: {} != {}",
                        self.rem_handshake_cid, rem_cid
                    );
                    return Ok(());
                }
                self.on_path_validated();

                self.process_early_payload(now, packet)?;
                if self.state.is_closed() {
                    return Ok(());
                }

                if self.crypto.is_handshaking() {
                    trace!("handshake ongoing");
                    return Ok(());
                }

                if self.side.is_client() {
                    // Client-only because server params were set from the client's Initial
                    let params =
                        self.crypto
                            .transport_parameters()?
                            .ok_or_else(|| TransportError {
                                code: TransportErrorCode::crypto(0x6d),
                                frame: None,
                                reason: "transport parameters missing".into(),
                            })?;

                    if self.has_0rtt() {
                        if !self.crypto.early_data_accepted().unwrap() {
                            debug_assert!(self.side.is_client());
                            debug!("0-RTT rejected");
                            self.accepted_0rtt = false;
                            self.streams.zero_rtt_rejected();

                            // Discard already-queued frames
                            self.spaces[SpaceId::Data].pending = Retransmits::default();

                            // Discard 0-RTT packets
                            let sent_packets =
                                mem::take(&mut self.spaces[SpaceId::Data].sent_packets).into_vec();
                            for (number, packet) in sent_packets {
                                self.remove_in_flight(&packet);
                                self.discard_packet_metadata(number, SpaceId::Data, &packet, false);
                            }
                        } else {
                            self.accepted_0rtt = true;
                            params.validate_resumption_from(&self.peer_params)?;
                        }
                    }
                    if let Some(token) = params.stateless_reset_token {
                        self.endpoint_events
                            .push_back(EndpointEventInner::ResetToken(self.path.remote, token));
                    }
                    self.handle_peer_params(params)?;
                    self.issue_first_cids(now);
                } else {
                    // Server-only
                    self.spaces[SpaceId::Data].pending.handshake_done = true;
                    self.discard_space(now, SpaceId::Handshake);
                }

                self.events.push_back(Event::Connected);
                self.state = State::Established;
                trace!("established");
                Ok(())
            }
            Header::Initial(InitialHeader {
                src_cid: rem_cid, ..
            }) => {
                if !state.rem_cid_set {
                    trace!("switching remote CID to {}", rem_cid);
                    let mut state = state.clone();
                    self.rem_cids.update_initial_cid(rem_cid);
                    self.rem_handshake_cid = rem_cid;
                    self.orig_rem_cid = rem_cid;
                    state.rem_cid_set = true;
                    self.state = State::Handshake(state);
                } else if rem_cid != self.rem_handshake_cid {
                    debug!(
                        "discarding packet with mismatched remote CID: {} != {}",
                        self.rem_handshake_cid, rem_cid
                    );
                    return Ok(());
                }

                let starting_space = self.highest_space;
                self.process_early_payload(now, packet)?;

                if self.side.is_server()
                    && starting_space == SpaceId::Initial
                    && self.highest_space != SpaceId::Initial
                {
                    let params =
                        self.crypto
                            .transport_parameters()?
                            .ok_or_else(|| TransportError {
                                code: TransportErrorCode::crypto(0x6d),
                                frame: None,
                                reason: "transport parameters missing".into(),
                            })?;
                    self.handle_peer_params(params)?;
                    self.issue_first_cids(now);
                    self.init_0rtt();
                }
                Ok(())
            }
            Header::Long {
                ty: LongType::ZeroRtt,
                ..
            } => {
                self.process_payload(now, remote, number.unwrap(), packet)?;
                Ok(())
            }
            Header::VersionNegotiate { .. } => {
                if self.total_authed_packets > 1 {
                    return Ok(());
                }
                let supported = packet
                    .payload
                    .chunks(4)
                    .any(|x| match <[u8; 4]>::try_from(x) {
                        Ok(version) => self.version == u32::from_be_bytes(version),
                        Err(_) => false,
                    });
                if supported {
                    return Ok(());
                }
                debug!("remote doesn't support our version");
                Err(ConnectionError::VersionMismatch)
            }
            Header::Short { .. } => unreachable!(
                "short packets received during handshake are discarded in handle_packet"
            ),
        }
    }

    /// Process an Initial or Handshake packet payload
    fn process_early_payload(
        &mut self,
        now: Instant,
        packet: Packet,
    ) -> Result<(), TransportError> {
        debug_assert_ne!(packet.header.space(), SpaceId::Data);
        let payload_len = packet.payload.len();
        let mut ack_eliciting = false;
        for result in frame::Iter::new(packet.payload.freeze())? {
            let frame = result?;
            let span = match frame {
                Frame::Padding => continue,
                _ => Some(trace_span!("frame", ty = %frame.ty())),
            };

            self.stats.frame_rx.record(&frame);

            let _guard = span.as_ref().map(|x| x.enter());
            ack_eliciting |= frame.is_ack_eliciting();

            // Process frames
            match frame {
                Frame::Padding | Frame::Ping => {}
                Frame::Crypto(frame) => {
                    self.read_crypto(packet.header.space(), &frame, payload_len)?;
                }
                Frame::Ack(ack) => {
                    self.on_ack_received(now, packet.header.space(), ack)?;
                }
                Frame::Close(reason) => {
                    self.error = Some(reason.into());
                    self.state = State::Draining;
                    return Ok(());
                }
                _ => {
                    let mut err =
                        TransportError::PROTOCOL_VIOLATION("illegal frame type in handshake");
                    err.frame = Some(frame.ty());
                    return Err(err);
                }
            }
        }

        if ack_eliciting {
            // In the initial and handshake spaces, ACKs must be sent immediately
            self.spaces[packet.header.space()]
                .pending_acks
                .set_immediate_ack_required();
        }

        self.write_crypto();
        Ok(())
    }

    fn process_payload(
        &mut self,
        now: Instant,
        remote: SocketAddr,
        number: u64,
        packet: Packet,
    ) -> Result<(), TransportError> {
        let payload = packet.payload.freeze();
        let mut is_probing_packet = true;
        let mut close = None;
        let payload_len = payload.len();
        let mut ack_eliciting = false;
        for result in frame::Iter::new(payload)? {
            let frame = result?;
            let span = match frame {
                Frame::Padding => continue,
                _ => Some(trace_span!("frame", ty = %frame.ty())),
            };

            self.stats.frame_rx.record(&frame);
            // Crypto, Stream and Datagram frames are special cased in order no pollute
            // the log with payload data
            match &frame {
                Frame::Crypto(f) => {
                    trace!(offset = f.offset, len = f.data.len(), "got crypto frame");
                }
                Frame::Stream(f) => {
                    trace!(id = %f.id, offset = f.offset, len = f.data.len(), fin = f.fin, "got stream frame");
                }
                Frame::Datagram(f) => {
                    trace!(len = f.data.len(), "got datagram frame");
                }
                f => {
                    trace!("got frame {:?}", f);
                }
            }

            let _guard = span.as_ref().map(|x| x.enter());
            if packet.header.is_0rtt() {
                match frame {
                    Frame::Crypto(_) | Frame::Close(Close::Application(_)) => {
                        return Err(TransportError::PROTOCOL_VIOLATION(
                            "illegal frame type in 0-RTT",
                        ));
                    }
                    _ => {}
                }
            }
            ack_eliciting |= frame.is_ack_eliciting();

            // Check whether this could be a probing packet
            match frame {
                Frame::Padding
                | Frame::PathChallenge(_)
                | Frame::PathResponse(_)
                | Frame::NewConnectionId(_) => {}
                _ => {
                    is_probing_packet = false;
                }
            }
            match frame {
                Frame::Crypto(frame) => {
                    self.read_crypto(SpaceId::Data, &frame, payload_len)?;
                }
                Frame::Stream(frame) => {
                    if self.streams.received(frame, payload_len)?.should_transmit() {
                        self.spaces[SpaceId::Data].pending.max_data = true;
                    }
                }
                Frame::Ack(ack) => {
                    self.on_ack_received(now, SpaceId::Data, ack)?;
                }
                Frame::Padding | Frame::Ping => {}
                Frame::Close(reason) => {
                    close = Some(reason);
                }
                Frame::PathChallenge(token) => {
                    self.path_responses.push(number, token, remote);
                    if remote == self.path.remote {
                        // PATH_CHALLENGE on active path, possible off-path packet forwarding
                        // attack. Send a non-probing packet to recover the active path.
                        match self.peer_supports_ack_frequency() {
                            true => self.immediate_ack(),
                            false => self.ping(),
                        }
                    }
                }
                Frame::PathResponse(token) => {
                    if self.path.challenge == Some(token) && remote == self.path.remote {
                        trace!("new path validated");
                        self.timers.stop(Timer::PathValidation);
                        self.path.challenge = None;
                        self.path.validated = true;
                        self.record_validated_remote_address();
                        if let Some((_, ref mut prev_path)) = self.prev_path {
                            prev_path.challenge = None;
                            prev_path.challenge_pending = false;
                        }
                    } else {
                        debug!(token, "ignoring invalid PATH_RESPONSE");
                    }
                }
                Frame::MaxData(bytes) => {
                    self.streams.received_max_data(bytes);
                }
                Frame::MaxStreamData { id, offset } => {
                    self.streams.received_max_stream_data(id, offset)?;
                }
                Frame::MaxStreams { dir, count } => {
                    self.streams.received_max_streams(dir, count)?;
                }
                Frame::ResetStream(frame) => {
                    if self.streams.received_reset(frame)?.should_transmit() {
                        self.spaces[SpaceId::Data].pending.max_data = true;
                    }
                }
                Frame::DataBlocked { offset } => {
                    debug!(offset, "peer claims to be blocked at connection level");
                }
                Frame::StreamDataBlocked { id, offset } => {
                    if id.initiator() == self.side.side() && id.dir() == Dir::Uni {
                        debug!("got STREAM_DATA_BLOCKED on send-only {}", id);
                        return Err(TransportError::STREAM_STATE_ERROR(
                            "STREAM_DATA_BLOCKED on send-only stream",
                        ));
                    }
                    debug!(
                        stream = %id,
                        offset, "peer claims to be blocked at stream level"
                    );
                }
                Frame::StreamsBlocked { dir, limit } => {
                    if limit > MAX_STREAM_COUNT {
                        return Err(TransportError::FRAME_ENCODING_ERROR(
                            "unrepresentable stream limit",
                        ));
                    }
                    debug!(
                        "peer claims to be blocked opening more than {} {} streams",
                        limit, dir
                    );
                }
                Frame::StopSending(frame::StopSending { id, error_code }) => {
                    if id.initiator() != self.side.side() {
                        if id.dir() == Dir::Uni {
                            debug!("got STOP_SENDING on recv-only {}", id);
                            return Err(TransportError::STREAM_STATE_ERROR(
                                "STOP_SENDING on recv-only stream",
                            ));
                        }
                    } else if self.streams.is_local_unopened(id) {
                        return Err(TransportError::STREAM_STATE_ERROR(
                            "STOP_SENDING on unopened stream",
                        ));
                    }
                    self.streams.received_stop_sending(id, error_code);
                }
                Frame::RetireConnectionId { sequence } => {
                    let allow_more_cids = self
                        .local_cid_state
                        .on_cid_retirement(sequence, self.peer_params.issue_cids_limit())?;
                    self.endpoint_events
                        .push_back(EndpointEventInner::RetireConnectionId(
                            now,
                            sequence,
                            allow_more_cids,
                        ));
                }
                Frame::NewConnectionId(frame) => {
                    trace!(
                        sequence = frame.sequence,
                        id = %frame.id,
                        retire_prior_to = frame.retire_prior_to,
                    );
                    if self.rem_cids.active().is_empty() {
                        return Err(TransportError::PROTOCOL_VIOLATION(
                            "NEW_CONNECTION_ID when CIDs aren't in use",
                        ));
                    }
                    if frame.retire_prior_to > frame.sequence {
                        return Err(TransportError::PROTOCOL_VIOLATION(
                            "NEW_CONNECTION_ID retiring unissued CIDs",
                        ));
                    }

                    use crate::cid_queue::InsertError;
                    match self.rem_cids.insert(frame) {
                        Ok(None) => {}
                        Ok(Some((retired, reset_token))) => {
                            self.spaces[SpaceId::Data].pending.retire_cids(retired)?;
                            self.set_reset_token(reset_token);
                        }
                        Err(InsertError::ExceedsLimit) => {
                            return Err(TransportError::CONNECTION_ID_LIMIT_ERROR(""));
                        }
                        Err(InsertError::Retired) => {
                            trace!("discarding already-retired");
                            // RETIRE_CONNECTION_ID might not have been previously sent if e.g. a
                            // range of connection IDs larger than the active connection ID limit
                            // was retired all at once via retire_prior_to.
                            self.spaces[SpaceId::Data]
                                .pending
                                .retire_cids(frame.sequence..frame.sequence.saturating_add(1))?;
                            continue;
                        }
                    };

                    if self.side.is_server() && self.rem_cids.active_seq() == 0 {
                        // We're a server still using the initial remote CID for the client, so
                        // let's switch immediately to enable clientside stateless resets.
                        self.update_rem_cid();
                    }
                }
                Frame::NewToken(NewToken { token }) => {
                    let ConnectionSide::Client {
                        token_store,
                        server_name,
                        ..
                    } = &self.side
                    else {
                        return Err(TransportError::PROTOCOL_VIOLATION("client sent NEW_TOKEN"));
                    };
                    if token.is_empty() {
                        return Err(TransportError::FRAME_ENCODING_ERROR("empty token"));
                    }
                    trace!("got new token");
                    token_store.insert(server_name, token);
                }
                Frame::Datagram(datagram) => {
                    if self
                        .datagrams
                        .received(datagram, &self.config.datagram_receive_buffer_size)?
                    {
                        self.events.push_back(Event::DatagramReceived);
                    }
                }
                Frame::AckFrequency(ack_frequency) => {
                    // This frame can only be sent in the Data space
                    let space = &mut self.spaces[SpaceId::Data];

                    if !self
                        .ack_frequency
                        .ack_frequency_received(&ack_frequency, &mut space.pending_acks)?
                    {
                        // The AckFrequency frame is stale (we have already received a more recent one)
                        continue;
                    }

                    // Our `max_ack_delay` has been updated, so we may need to adjust its associated
                    // timeout
                    if let Some(timeout) = space
                        .pending_acks
                        .max_ack_delay_timeout(self.ack_frequency.max_ack_delay)
                    {
                        self.timers.set(Timer::MaxAckDelay, timeout);
                    }
                }
                Frame::ImmediateAck => {
                    // This frame can only be sent in the Data space
                    self.spaces[SpaceId::Data]
                        .pending_acks
                        .set_immediate_ack_required();
                }
                Frame::HandshakeDone => {
                    if self.side.is_server() {
                        return Err(TransportError::PROTOCOL_VIOLATION(
                            "client sent HANDSHAKE_DONE",
                        ));
                    }
                    if self.spaces[SpaceId::Handshake].crypto.is_some() {
                        self.discard_space(now, SpaceId::Handshake);
                    }
                }
            }
        }

        let space = &mut self.spaces[SpaceId::Data];
        if space
            .pending_acks
            .packet_received(now, number, ack_eliciting, &space.dedup)
        {
            self.timers
                .set(Timer::MaxAckDelay, now + self.ack_frequency.max_ack_delay);
        }

        // Issue stream ID credit due to ACKs of outgoing finish/resets and incoming finish/resets
        // on stopped streams. Incoming finishes/resets on open streams are not handled here as they
        // are only freed, and hence only issue credit, once the application has been notified
        // during a read on the stream.
        let pending = &mut self.spaces[SpaceId::Data].pending;
        self.streams.queue_max_stream_id(pending);

        if let Some(reason) = close {
            self.error = Some(reason.into());
            self.state = State::Draining;
            self.close = true;
        }

        if remote != self.path.remote
            && !is_probing_packet
            && number == self.spaces[SpaceId::Data].rx_packet
        {
            let ConnectionSide::Server { ref server_config } = self.side else {
                panic!("packets from unknown remote should be dropped by clients");
            };
            debug_assert!(
                server_config.migration,
                "migration-initiating packets should have been dropped immediately"
            );
            self.migrate(now, remote);
            // Break linkability, if possible
            self.update_rem_cid();
            self.spin = false;
        }

        Ok(())
    }

    fn migrate(&mut self, now: Instant, remote: SocketAddr) {
        trace!(%remote, "migration initiated");
        self.path_counter = self.path_counter.wrapping_add(1);
        // Reset rtt/congestion state for new path unless it looks like a NAT rebinding.
        // Note that the congestion window will not grow until validation terminates. Helps mitigate
        // amplification attacks performed by spoofing source addresses.
        let mut new_path = if remote.is_ipv4() && remote.ip() == self.path.remote.ip() {
            PathData::from_previous(remote, &self.path, self.path_counter, now)
        } else {
            let peer_max_udp_payload_size =
                u16::try_from(self.peer_params.max_udp_payload_size.into_inner())
                    .unwrap_or(u16::MAX);
            PathData::for_new_network_path(
                remote,
                &self.path,
                self.allow_mtud,
                Some(peer_max_udp_payload_size),
                self.path_counter,
                now,
                &self.config,
            )
        };
        new_path.challenge = Some(self.rng.random());
        new_path.challenge_pending = true;
        let prev_pto = self.pto(SpaceId::Data);

        let Ok(mut prev) = self.path.replace_with_activated(new_path) else {
            self.kill(
                TransportError::INTERNAL_ERROR("congestion-controller activation failed").into(),
            );
            return;
        };
        // Don't clobber the original path if the previous one hasn't been validated yet
        if prev.challenge.is_none() {
            prev.challenge = Some(self.rng.random());
            prev.challenge_pending = true;
            // We haven't updated the remote CID yet, this captures the remote CID we were using on
            // the previous path.
            self.prev_path = Some((self.rem_cids.active(), prev));
        }

        self.timers.set(
            Timer::PathValidation,
            now + 3 * cmp::max(self.pto(SpaceId::Data), prev_pto),
        );
    }

    /// Handle a change in the local address, i.e. an active migration
    pub fn local_address_changed(&mut self) {
        self.update_rem_cid();
        self.ping();
    }

    /// Switch to a previously unused remote connection ID, if possible
    fn update_rem_cid(&mut self) {
        let (reset_token, retired) = match self.rem_cids.next() {
            Some(x) => x,
            None => return,
        };

        // Retire the current remote CID and any CIDs we had to skip.
        self.spaces[SpaceId::Data]
            .pending
            .retire_cids
            .extend(retired);
        self.set_reset_token(reset_token);
    }

    fn set_reset_token(&mut self, reset_token: ResetToken) {
        self.endpoint_events
            .push_back(EndpointEventInner::ResetToken(
                self.path.remote,
                reset_token,
            ));
        self.peer_params.stateless_reset_token = Some(reset_token);
    }

    /// Issue an initial set of connection IDs to the peer upon connection
    fn issue_first_cids(&mut self, now: Instant) {
        if self.local_cid_state.cid_len() == 0 {
            return;
        }

        // Subtract 1 to account for the CID we supplied while handshaking
        let mut n = self.peer_params.issue_cids_limit() - 1;
        if let ConnectionSide::Server { server_config } = &self.side {
            if server_config.has_preferred_address() {
                // We also sent a CID in the transport parameters
                n -= 1;
            }
        }
        self.endpoint_events
            .push_back(EndpointEventInner::NeedIdentifiers(now, n));
    }

    fn populate_packet(
        &mut self,
        now: Instant,
        space_id: SpaceId,
        buf: &mut Vec<u8>,
        max_size: usize,
        pn: u64,
    ) -> SentFrames {
        let mut sent = SentFrames::default();
        let space = &mut self.spaces[space_id];
        let is_0rtt = space_id == SpaceId::Data && space.crypto.is_none();
        space.pending_acks.maybe_ack_non_eliciting();

        // HANDSHAKE_DONE
        if !is_0rtt && mem::replace(&mut space.pending.handshake_done, false) {
            buf.write(frame::FrameType::HANDSHAKE_DONE);
            sent.retransmits.get_or_create().handshake_done = true;
            // This is just a u8 counter and the frame is typically just sent once
            self.stats.frame_tx.handshake_done =
                self.stats.frame_tx.handshake_done.saturating_add(1);
        }

        // PING
        if mem::replace(&mut space.ping_pending, false) {
            trace!("PING");
            buf.write(frame::FrameType::PING);
            sent.non_retransmits = true;
            self.stats.frame_tx.ping += 1;
        }

        // IMMEDIATE_ACK
        if mem::replace(&mut space.immediate_ack_pending, false) {
            trace!("IMMEDIATE_ACK");
            buf.write(frame::FrameType::IMMEDIATE_ACK);
            sent.non_retransmits = true;
            self.stats.frame_tx.immediate_ack += 1;
        }

        // ACK
        if space.pending_acks.can_send() {
            // Reserve headroom for a trailing ACK_FREQUENCY frame if queued in this packet.
            let reserve = if space.pending.ack_frequency { 40 } else { 0 };
            let ack_budget = max_size.saturating_sub(buf.len()).saturating_sub(reserve);
            Self::populate_acks(
                now,
                self.receiving_ecn,
                &mut sent,
                space,
                buf,
                ack_budget,
                &mut self.stats,
            );
        }

        // ACK_FREQUENCY
        if mem::replace(&mut space.pending.ack_frequency, false) {
            let sequence_number = self.ack_frequency.next_sequence_number();

            // Safe to unwrap because this is always provided when ACK frequency is enabled
            let config = self.config.ack_frequency_config.as_ref().unwrap();

            // Ensure the parameters are within bounds to avoid a PROTOCOL_VIOLATION error
            let params = self.ack_frequency.candidate_params(
                self.path.rtt.get(),
                self.path.congestion.window(),
                self.path.current_mtu(),
                self.path.reordering.packet_threshold_enabled(),
                config,
                &self.peer_params,
            );

            trace!(?params, "ACK_FREQUENCY");

            frame::AckFrequency {
                sequence: sequence_number,
                ack_eliciting_threshold: params.ack_eliciting_threshold,
                request_max_ack_delay: params
                    .max_ack_delay
                    .as_micros()
                    .try_into()
                    .unwrap_or(VarInt::MAX),
                reordering_threshold: params.reordering_threshold,
            }
            .encode(buf);

            sent.retransmits.get_or_create().ack_frequency = true;

            self.ack_frequency.ack_frequency_sent(pn, params);
            self.path.congestion.on_ack_frequency_update(
                params.ack_eliciting_threshold.into_inner(),
                params.max_ack_delay,
            );
            self.stats.frame_tx.ack_frequency += 1;
        }

        // PATH_CHALLENGE
        if buf.len() + 9 < max_size && space_id == SpaceId::Data {
            // Transmit challenges with every outgoing frame on an unvalidated path
            if let Some(token) = self.path.challenge {
                // But only send a packet solely for that purpose at most once
                self.path.challenge_pending = false;
                sent.non_retransmits = true;
                sent.requires_padding = true;
                trace!("PATH_CHALLENGE {:08x}", token);
                buf.write(frame::FrameType::PATH_CHALLENGE);
                buf.write(token);
                self.stats.frame_tx.path_challenge += 1;
            }
        }

        // PATH_RESPONSE
        if buf.len() + 9 < max_size && space_id == SpaceId::Data {
            if let Some(token) = self.path_responses.pop_on_path(self.path.remote) {
                sent.non_retransmits = true;
                sent.requires_padding = true;
                trace!("PATH_RESPONSE {:08x}", token);
                buf.write(frame::FrameType::PATH_RESPONSE);
                buf.write(token);
                self.stats.frame_tx.path_response += 1;
            }
        }

        // CRYPTO
        while buf.len() + frame::Crypto::SIZE_BOUND < max_size && !is_0rtt {
            let mut frame = match space.pending.crypto.pop_front() {
                Some(x) => x,
                None => break,
            };

            // Calculate the maximum amount of crypto data we can store in the buffer.
            // Since the offset is known, we can reserve the exact size required to encode it.
            // For length we reserve 2bytes which allows to encode up to 2^14,
            // which is more than what fits into normally sized QUIC frames.
            let max_crypto_data_size = max_size
                - buf.len()
                - 1 // Frame Type
                - VarInt::size(unsafe { VarInt::from_u64_unchecked(frame.offset) })
                - 2; // Maximum encoded length for frame size, given we send less than 2^14 bytes

            let len = frame
                .data
                .len()
                .min(2usize.pow(14) - 1)
                .min(max_crypto_data_size);

            let data = frame.data.split_to(len);
            let truncated = frame::Crypto {
                offset: frame.offset,
                data,
            };
            trace!(
                "CRYPTO: off {} len {}",
                truncated.offset,
                truncated.data.len()
            );
            truncated.encode(buf);
            self.stats.frame_tx.crypto += 1;
            sent.retransmits.get_or_create().crypto.push_back(truncated);
            if !frame.data.is_empty() {
                frame.offset += len as u64;
                space.pending.crypto.push_front(frame);
            }
        }

        if space_id == SpaceId::Data {
            self.streams.write_control_frames(
                buf,
                &mut space.pending,
                &mut sent.retransmits,
                &mut self.stats.frame_tx,
                max_size,
            );
        }

        // NEW_CONNECTION_ID
        while buf.len() + NewConnectionId::SIZE_BOUND < max_size {
            let issued = match space.pending.new_cids.pop() {
                Some(x) => x,
                None => break,
            };
            trace!(
                sequence = issued.sequence,
                id = %issued.id,
                "NEW_CONNECTION_ID"
            );
            frame::NewConnectionId {
                sequence: issued.sequence,
                retire_prior_to: self.local_cid_state.retire_prior_to(),
                id: issued.id,
                reset_token: issued.reset_token,
            }
            .encode(buf);
            sent.retransmits.get_or_create().new_cids.push(issued);
            self.stats.frame_tx.new_connection_id += 1;
        }

        // RETIRE_CONNECTION_ID
        while buf.len() + frame::RETIRE_CONNECTION_ID_SIZE_BOUND < max_size {
            let seq = match space.pending.retire_cids.pop() {
                Some(x) => x,
                None => break,
            };
            trace!(sequence = seq, "RETIRE_CONNECTION_ID");
            buf.write(frame::FrameType::RETIRE_CONNECTION_ID);
            buf.write_var(seq);
            sent.retransmits.get_or_create().retire_cids.push(seq);
            self.stats.frame_tx.retire_connection_id += 1;
        }

        // DATAGRAM
        let mut sent_datagrams = false;
        while buf.len() + Datagram::SIZE_BOUND < max_size && space_id == SpaceId::Data {
            match self.datagrams.write(now, buf, max_size) {
                true => {
                    sent_datagrams = true;
                    sent.non_retransmits = true;
                    self.stats.frame_tx.datagram += 1;
                }
                false => break,
            }
        }
        // Distinct fields stay disjoint from the live packet-space borrow.
        let datagram_expiry = if self.state.is_closed() {
            None
        } else {
            self.datagrams.outgoing.next_expiry()
        };
        match datagram_expiry {
            Some(deadline) => self.timers.set(Timer::DatagramExpiry, deadline),
            None => self.timers.stop(Timer::DatagramExpiry),
        }
        if self.datagrams.send_blocked && sent_datagrams {
            self.events.push_back(Event::DatagramsUnblocked);
            self.datagrams.send_blocked = false;
        }

        // NEW_TOKEN
        while let Some(remote_addr) = space.pending.new_tokens.pop() {
            debug_assert_eq!(space_id, SpaceId::Data);
            let ConnectionSide::Server { server_config } = &self.side else {
                panic!("NEW_TOKEN frames should not be enqueued by clients");
            };

            if remote_addr != self.path.remote {
                // NEW_TOKEN frames contain tokens bound to a client's IP address, and are only
                // useful if used from the same IP address.  Thus, we abandon enqueued NEW_TOKEN
                // frames upon an path change. Instead, when the new path becomes validated,
                // NEW_TOKEN frames may be enqueued for the new path instead.
                continue;
            }

            let token = Token::new(
                TokenPayload::Validation {
                    ip: remote_addr.ip(),
                    issued: server_config.time_source.now(),
                },
                &mut self.rng,
            );
            let new_token = NewToken {
                token: token.encode(&*server_config.token_key).into(),
            };

            if buf.len() + new_token.size() >= max_size {
                space.pending.new_tokens.push(remote_addr);
                break;
            }

            new_token.encode(buf);
            sent.retransmits
                .get_or_create()
                .new_tokens
                .push(remote_addr);
            self.stats.frame_tx.new_token += 1;
        }

        // STREAM
        if space_id == SpaceId::Data {
            sent.stream_frames =
                self.streams
                    .write_stream_frames(buf, max_size, self.config.send_fairness);
            self.stats.frame_tx.stream += sent.stream_frames.len() as u64;
        }

        sent
    }

    /// Write pending ACKs into a buffer
    ///
    /// This method assumes ACKs are pending, and should only be called if
    /// `!PendingAcks::ranges().is_empty()` returns `true`.
    fn populate_acks(
        now: Instant,
        receiving_ecn: bool,
        sent: &mut SentFrames,
        space: &mut PacketSpace,
        buf: &mut Vec<u8>,
        max_bytes: usize,
        stats: &mut ConnectionStats,
    ) {
        debug_assert!(!space.pending_acks.ranges().is_empty());

        // 0-RTT packets must never carry acks (which would have to be of handshake packets)
        debug_assert!(space.crypto.is_some(), "tried to send ACK in 0-RTT");
        let ecn = if receiving_ecn {
            Some(&space.ecn_counters)
        } else {
            None
        };
        sent.largest_acked = space.pending_acks.ranges().max();

        let delay_micros = space.pending_acks.ack_delay(now).as_micros() as u64;

        // TODO: This should come from `TransportConfig` if that gets configurable.
        let ack_delay_exp = TransportParameters::default().ack_delay_exponent;
        let delay = delay_micros >> ack_delay_exp.into_inner();

        trace!(
            "ACK {:?}, Delay = {}us",
            space.pending_acks.ranges(),
            delay_micros
        );

        frame::Ack::encode_bounded(delay as _, space.pending_acks.ranges(), ecn, max_bytes, buf);
        stats.frame_tx.acks += 1;
    }

    fn close_common(&mut self) {
        trace!("connection closed");
        self.path
            .terminalize_activation(congestion::ControllerActivationTerminal::ConnectionClosed);
        for &timer in &Timer::VALUES {
            self.timers.stop(timer);
        }
    }

    fn set_close_timer(&mut self, now: Instant) {
        self.timers
            .set(Timer::Close, now + 3 * self.pto(self.highest_space));
    }

    /// Handle transport parameters received from the peer
    fn handle_peer_params(&mut self, params: TransportParameters) -> Result<(), TransportError> {
        if Some(self.orig_rem_cid) != params.initial_src_cid
            || (self.side.is_client()
                && (Some(self.initial_dst_cid) != params.original_dst_cid
                    || self.retry_src_cid != params.retry_src_cid))
        {
            return Err(TransportError::TRANSPORT_PARAMETER_ERROR(
                "CID authentication failure",
            ));
        }

        self.set_peer_params(params);

        Ok(())
    }

    fn set_peer_params(&mut self, params: TransportParameters) {
        self.streams.set_params(&params);
        self.idle_timeout =
            negotiate_max_idle_timeout(self.config.max_idle_timeout, Some(params.max_idle_timeout));
        trace!("negotiated max idle timeout {:?}", self.idle_timeout);
        if let Some(ref info) = params.preferred_address {
            self.rem_cids.insert(frame::NewConnectionId {
                sequence: 1,
                id: info.connection_id,
                reset_token: info.stateless_reset_token,
                retire_prior_to: 0,
            }).expect("preferred address CID is the first received, and hence is guaranteed to be legal");
        }
        self.ack_frequency.peer_max_ack_delay = get_max_ack_delay(&params);
        self.peer_params = params;
        self.path.mtud.on_peer_max_udp_payload_size_received(
            u16::try_from(self.peer_params.max_udp_payload_size.into_inner()).unwrap_or(u16::MAX),
        );
    }

    fn decrypt_packet(
        &mut self,
        now: Instant,
        packet: &mut Packet,
    ) -> Result<Option<u64>, Option<TransportError>> {
        let result = packet_crypto::decrypt_packet_body(
            packet,
            &self.spaces,
            self.zero_rtt_crypto.as_ref(),
            self.key_phase,
            self.prev_crypto.as_ref(),
            self.next_crypto.as_ref(),
        )?;

        let result = match result {
            Some(r) => r,
            None => return Ok(None),
        };

        if result.outgoing_key_update_acked {
            if let Some(prev) = self.prev_crypto.as_mut() {
                prev.end_packet = Some((result.number, now));
                self.set_key_discard_timer(now, packet.header.space());
            }
        }

        if result.incoming_key_update {
            trace!("key update authenticated");
            self.update_keys(Some((result.number, now)), true);
            self.set_key_discard_timer(now, packet.header.space());
        }

        Ok(Some(result.number))
    }

    fn update_keys(&mut self, end_packet: Option<(u64, Instant)>, remote: bool) {
        trace!("executing key update");
        // Generate keys for the key phase after the one we're switching to, store them in
        // `next_crypto`, make the contents of `next_crypto` current, and move the current keys into
        // `prev_crypto`.
        let new = self
            .crypto
            .next_1rtt_keys()
            .expect("only called for `Data` packets");
        self.key_phase_size = new
            .local
            .confidentiality_limit()
            .saturating_sub(KEY_UPDATE_MARGIN);
        let old = mem::replace(
            &mut self.spaces[SpaceId::Data]
                .crypto
                .as_mut()
                .unwrap() // safe because update_keys() can only be triggered by short packets
                .packet,
            mem::replace(self.next_crypto.as_mut().unwrap(), new),
        );
        self.spaces[SpaceId::Data].sent_with_keys = 0;
        self.prev_crypto = Some(PrevCrypto {
            crypto: old,
            end_packet,
            update_unacked: remote,
        });
        self.key_phase = !self.key_phase;
    }

    fn peer_supports_ack_frequency(&self) -> bool {
        self.peer_params.min_ack_delay.is_some()
    }

    /// Send an IMMEDIATE_ACK frame to the remote endpoint
    ///
    /// According to the spec, this will result in an error if the remote endpoint does not support
    /// the Acknowledgement Frequency extension
    pub(crate) fn immediate_ack(&mut self) {
        self.spaces[self.highest_space].immediate_ack_pending = true;
    }

    /// Decodes a packet, returning its decrypted payload, so it can be inspected in tests
    #[cfg(test)]
    pub(crate) fn decode_packet(&self, event: &ConnectionEvent) -> Option<Vec<u8>> {
        let (first_decode, remaining) = match &event.0 {
            ConnectionEventInner::Datagram(DatagramConnectionEvent {
                first_decode,
                remaining,
                ..
            }) => (first_decode, remaining),
            _ => return None,
        };

        if remaining.is_some() {
            panic!("Packets should never be coalesced in tests");
        }

        let decrypted_header = packet_crypto::unprotect_header(
            first_decode.clone(),
            &self.spaces,
            self.zero_rtt_crypto.as_ref(),
            self.peer_params.stateless_reset_token,
        )?;

        let mut packet = decrypted_header.packet?;
        packet_crypto::decrypt_packet_body(
            &mut packet,
            &self.spaces,
            self.zero_rtt_crypto.as_ref(),
            self.key_phase,
            self.prev_crypto.as_ref(),
            self.next_crypto.as_ref(),
        )
        .ok()?;

        Some(packet.payload.to_vec())
    }

    /// The number of bytes of packets containing retransmittable frames that have not been
    /// acknowledged or declared lost.
    #[cfg(test)]
    pub(crate) fn bytes_in_flight(&self) -> u64 {
        self.path.in_flight.bytes
    }

    #[cfg(test)]
    pub(crate) fn reordering_loss_delay(&self) -> (Duration, Duration) {
        let rtt = self.path.rtt.conservative();
        (rtt, self.path.reordering.loss_delay(Duration::ZERO, rtt))
    }

    /// Number of bytes worth of non-ack-only packets that may be sent
    #[cfg(test)]
    pub(crate) fn congestion_window(&self) -> u64 {
        self.path
            .congestion
            .window()
            .saturating_sub(self.path.in_flight.bytes)
    }

    /// Whether no timers but keepalive, idle, rtt, pushnewcid, and key discard are running
    #[cfg(test)]
    pub(crate) fn is_idle(&self) -> bool {
        Timer::VALUES
            .iter()
            .filter(|&&t| !matches!(t, Timer::KeepAlive | Timer::PushNewCid | Timer::KeyDiscard))
            .filter_map(|&t| Some((t, self.timers.get(t)?)))
            .min_by_key(|&(_, time)| time)
            .is_none_or(|(timer, _)| timer == Timer::Idle)
    }

    /// Whether explicit congestion notification is in use on outgoing packets.
    #[cfg(test)]
    pub(crate) fn using_ecn(&self) -> bool {
        self.path.sending_ecn
    }

    /// The number of received bytes in the current path
    #[cfg(test)]
    pub(crate) fn total_recvd(&self) -> u64 {
        self.path.total_recvd
    }

    /// Identity of the controller attached to the currently active path.
    #[cfg(test)]
    pub(crate) fn active_controller_epoch(&self) -> u64 {
        self.path.controller_epoch()
    }

    #[cfg(test)]
    pub(crate) fn active_local_cid_seq(&self) -> (u64, u64) {
        self.local_cid_state.active_seq()
    }

    /// Instruct the peer to replace previously issued CIDs by sending a NEW_CONNECTION_ID frame
    /// with updated `retire_prior_to` field set to `v`
    #[cfg(test)]
    pub(crate) fn rotate_local_cid(&mut self, v: u64, now: Instant) {
        let n = self.local_cid_state.assign_retire_seq(v);
        self.endpoint_events
            .push_back(EndpointEventInner::NeedIdentifiers(now, n));
    }

    /// Check the current active remote CID sequence
    #[cfg(test)]
    pub(crate) fn active_rem_cid_seq(&self) -> u64 {
        self.rem_cids.active_seq()
    }

    /// Returns the detected maximum udp payload size for the current path
    #[cfg(test)]
    pub(crate) fn path_mtu(&self) -> u16 {
        self.path.current_mtu()
    }

    /// Whether we have 1-RTT data to send
    ///
    /// See also `self.space(SpaceId::Data).can_send()`
    fn can_send_1rtt(&self, now: Instant, max_size: usize) -> bool {
        self.has_stream_or_path_work() || self.datagrams.outgoing.can_send_1rtt(now, max_size)
    }

    fn has_stream_or_path_work(&self) -> bool {
        self.streams.can_send_stream_data()
            || self.path.challenge_pending
            || self
                .prev_path
                .as_ref()
                .is_some_and(|(_, x)| x.challenge_pending)
            || !self.path_responses.is_empty()
    }

    /// Update counters to account for a packet becoming acknowledged, lost, or abandoned
    fn remove_in_flight(&mut self, packet: &SentPacket) {
        // Visit known paths from newest to oldest to find the one `packet` was sent on
        for path in [&mut self.path]
            .into_iter()
            .chain(self.prev_path.as_mut().map(|(_, data)| data))
        {
            if path.remove_in_flight(packet) {
                return;
            }
        }
    }

    /// Retire send metadata in every extant owner that receives no feedback.
    /// The active ACK recipient keeps its snapshot through same-ACK ECN; its
    /// existing ACK-batch reclamation owns that terminal. Parked copies never
    /// receive synthetic delivery/loss or retain the dead packet until rollback.
    fn discard_packet_metadata(
        &mut self,
        packet_number: u64,
        space: SpaceId,
        packet: &SentPacket,
        keep_active_ack: bool,
    ) {
        discard_packet_metadata_owners(
            (!keep_active_ack).then_some(&mut self.path),
            self.prev_path.as_mut().map(|(_, path)| path),
            packet,
            packet_number,
            space,
        );
    }

    /// Terminate the connection instantly, without sending a close packet
    fn kill(&mut self, reason: ConnectionError) {
        self.close_common();
        self.error = Some(reason);
        self.state = State::Drained;
        self.endpoint_events.push_back(EndpointEventInner::Drained);
    }

    /// Storage size required for the largest packet known to be supported by the current path
    ///
    /// Buffers passed to [`Connection::poll_transmit`] should be at least this large.
    pub fn current_mtu(&self) -> u16 {
        self.path.current_mtu()
    }

    /// Size of non-frame data for a 1-RTT packet
    ///
    /// Quantifies space consumed by the QUIC header and AEAD tag. All other bytes in a packet are
    /// frames. Changes if the length of the remote connection ID changes, which is expected to be
    /// rare. If `pn` is specified, may additionally change unpredictably due to variations in
    /// latency and packet loss.
    fn predict_1rtt_overhead(&self, pn: Option<u64>) -> usize {
        let pn_len = match pn {
            Some(pn) => PacketNumber::new(
                pn,
                self.spaces[SpaceId::Data].largest_acked_packet.unwrap_or(0),
            )
            .len(),
            // Upper bound
            None => 4,
        };

        // 1 byte for flags
        1 + self.rem_cids.active().len() + pn_len + self.tag_len_1rtt()
    }

    fn tag_len_1rtt(&self) -> usize {
        let key = match self.spaces[SpaceId::Data].crypto.as_ref() {
            Some(crypto) => Some(&*crypto.packet.local),
            None => self.zero_rtt_crypto.as_ref().map(|x| &*x.packet),
        };
        // If neither Data nor 0-RTT keys are available, make a reasonable tag length guess. As of
        // this writing, all QUIC cipher suites use 16-byte tags. We could return `None` instead,
        // but that would needlessly prevent sending datagrams during 0-RTT.
        key.map_or(16, |x| x.tag_len())
    }

    fn record_validated_remote_address(&mut self) {
        match self.validated_remote {
            None => self.validated_remote = Some((1, self.path.remote)),
            Some((_, previous)) if previous == self.path.remote => {}
            Some((revision, _)) => {
                self.validated_remote = Some((revision.saturating_add(1), self.path.remote));
                self.events.push_back(Event::ValidatedRemoteAddressChanged);
            }
        }
    }

    /// Mark the path as validated, and enqueue NEW_TOKEN frames to be sent as appropriate
    fn on_path_validated(&mut self) {
        self.path.validated = true;
        self.record_validated_remote_address();
        let ConnectionSide::Server { server_config } = &self.side else {
            return;
        };
        let new_tokens = &mut self.spaces[SpaceId::Data as usize].pending.new_tokens;
        new_tokens.clear();
        for _ in 0..server_config.validation_token.sent {
            new_tokens.push(self.path.remote);
        }
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("Connection")
            .field("handshake_cid", &self.handshake_cid)
            .finish()
    }
}

/// Fields of `Connection` specific to it being client-side or server-side
enum ConnectionSide {
    Client {
        /// Sent in every outgoing Initial packet. Always empty after Initial keys are discarded
        token: Bytes,
        token_store: Arc<dyn TokenStore>,
        server_name: String,
    },
    Server {
        server_config: Arc<ServerConfig>,
    },
}

impl ConnectionSide {
    fn remote_may_migrate(&self) -> bool {
        match self {
            Self::Server { server_config } => server_config.migration,
            Self::Client { .. } => false,
        }
    }

    fn is_client(&self) -> bool {
        self.side().is_client()
    }

    fn is_server(&self) -> bool {
        self.side().is_server()
    }

    fn side(&self) -> Side {
        match *self {
            Self::Client { .. } => Side::Client,
            Self::Server { .. } => Side::Server,
        }
    }
}

impl From<SideArgs> for ConnectionSide {
    fn from(side: SideArgs) -> Self {
        match side {
            SideArgs::Client {
                token_store,
                server_name,
            } => Self::Client {
                token: token_store.take(&server_name).unwrap_or_default(),
                token_store,
                server_name,
            },
            SideArgs::Server {
                server_config,
                pref_addr_cid: _,
                path_validated: _,
            } => Self::Server { server_config },
        }
    }
}

/// Parameters to `Connection::new` specific to it being client-side or server-side
pub(crate) enum SideArgs {
    Client {
        token_store: Arc<dyn TokenStore>,
        server_name: String,
    },
    Server {
        server_config: Arc<ServerConfig>,
        pref_addr_cid: Option<ConnectionId>,
        path_validated: bool,
    },
}

impl SideArgs {
    pub(crate) fn pref_addr_cid(&self) -> Option<ConnectionId> {
        match *self {
            Self::Client { .. } => None,
            Self::Server { pref_addr_cid, .. } => pref_addr_cid,
        }
    }

    pub(crate) fn path_validated(&self) -> bool {
        match *self {
            Self::Client { .. } => true,
            Self::Server { path_validated, .. } => path_validated,
        }
    }

    pub(crate) fn side(&self) -> Side {
        match *self {
            Self::Client { .. } => Side::Client,
            Self::Server { .. } => Side::Server,
        }
    }
}

/// Reasons why a connection might be lost
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConnectionError {
    /// The peer doesn't implement any supported version
    #[error("peer doesn't implement any supported version")]
    VersionMismatch,
    /// The peer violated the QUIC specification as understood by this implementation
    #[error(transparent)]
    TransportError(#[from] TransportError),
    /// The peer's QUIC stack aborted the connection automatically
    #[error("aborted by peer: {0}")]
    ConnectionClosed(frame::ConnectionClose),
    /// The peer closed the connection
    #[error("closed by peer: {0}")]
    ApplicationClosed(frame::ApplicationClose),
    /// The peer is unable to continue processing this connection, usually due to having restarted
    #[error("reset by peer")]
    Reset,
    /// Communication with the peer has lapsed for longer than the negotiated idle timeout
    ///
    /// If neither side is sending keep-alives, a connection will time out after a long enough idle
    /// period even if the peer is still reachable. See also [`TransportConfig::max_idle_timeout()`]
    /// and [`TransportConfig::keep_alive_interval()`].
    #[error("timed out")]
    TimedOut,
    /// The local application closed the connection
    #[error("closed")]
    LocallyClosed,
    /// The connection could not be created because not enough of the CID space is available
    ///
    /// Try using longer connection IDs.
    #[error("CIDs exhausted")]
    CidsExhausted,
}

impl From<Close> for ConnectionError {
    fn from(x: Close) -> Self {
        match x {
            Close::Connection(reason) => Self::ConnectionClosed(reason),
            Close::Application(reason) => Self::ApplicationClosed(reason),
        }
    }
}

// For compatibility with API consumers
impl From<ConnectionError> for io::Error {
    fn from(x: ConnectionError) -> Self {
        use ConnectionError::*;
        let kind = match x {
            TimedOut => io::ErrorKind::TimedOut,
            Reset => io::ErrorKind::ConnectionReset,
            ApplicationClosed(_) | ConnectionClosed(_) => io::ErrorKind::ConnectionAborted,
            TransportError(_) | VersionMismatch | LocallyClosed | CidsExhausted => {
                io::ErrorKind::Other
            }
        };
        Self::new(kind, x)
    }
}

#[allow(unreachable_pub)] // fuzzing only
#[derive(Clone)]
pub enum State {
    Handshake(state::Handshake),
    Established,
    Closed(state::Closed),
    Draining,
    /// Waiting for application to call close so we can dispose of the resources
    Drained,
}

impl State {
    fn closed<R: Into<Close>>(reason: R) -> Self {
        Self::Closed(state::Closed {
            reason: reason.into(),
        })
    }

    fn is_handshake(&self) -> bool {
        matches!(*self, Self::Handshake(_))
    }

    fn is_established(&self) -> bool {
        matches!(*self, Self::Established)
    }

    fn is_closed(&self) -> bool {
        matches!(*self, Self::Closed(_) | Self::Draining | Self::Drained)
    }

    fn is_drained(&self) -> bool {
        matches!(*self, Self::Drained)
    }
}

mod state {
    use super::*;

    #[allow(unreachable_pub)] // fuzzing only
    #[derive(Clone)]
    pub struct Handshake {
        /// Whether the remote CID has been set by the peer yet
        ///
        /// Always set for servers
        pub(super) rem_cid_set: bool,
        /// Stateless retry token received in the first Initial by a server.
        ///
        /// Must be present in every Initial. Always empty for clients.
        pub(super) expected_token: Bytes,
        /// First cryptographic message
        ///
        /// Only set for clients
        pub(super) client_hello: Option<Bytes>,
    }

    #[allow(unreachable_pub)] // fuzzing only
    #[derive(Clone)]
    pub struct Closed {
        pub(super) reason: Close,
    }
}

/// Events of interest to the application
#[derive(Debug)]
pub enum Event {
    /// The connection's handshake data is ready
    HandshakeDataReady,
    /// The connection was successfully established
    Connected,
    /// The connection was lost
    ///
    /// Emitted if the peer closes the connection or an error is encountered.
    ConnectionLost {
        /// Reason that the connection was closed
        reason: ConnectionError,
    },
    /// The confirmed remote address changed after successful path validation.
    /// Read the latest observation with `Connection::validated_remote_address`.
    ValidatedRemoteAddressChanged,
    /// The current path collected a timing sample after an idle RTT request.
    /// This does not identify which frame elicited the acknowledgement.
    IdleRttSampled,
    /// Stream events
    Stream(StreamEvent),
    /// One or more application datagrams have been received
    DatagramReceived,
    /// One or more application datagrams have been sent after blocking
    DatagramsUnblocked,
}

fn get_max_ack_delay(params: &TransportParameters) -> Duration {
    Duration::from_micros(params.max_ack_delay.0 * 1000)
}

// Prevents overflow and improves behavior in extreme circumstances
const MAX_BACKOFF_EXPONENT: u32 = 16;

/// Minimal remaining size to allow packet coalescing, excluding cryptographic tag
///
/// This must be at least as large as the header for a well-formed empty packet to be coalesced,
/// plus some space for frames. We only care about handshake headers because short header packets
/// necessarily have smaller headers, and initial packets are only ever the first packet in a
/// datagram (because we coalesce in ascending packet space order and the only reason to split a
/// packet is when packet space changes).
fn controller_owns_packet(packet: &SentPacket, controller_epoch: u64) -> bool {
    packet.ack_eliciting && packet.controller_epoch == controller_epoch
}

fn discard_packet_metadata_owners(
    active: Option<&mut PathData>,
    previous: Option<&mut PathData>,
    packet: &SentPacket,
    packet_number: u64,
    space: SpaceId,
) {
    for path in active.into_iter().chain(previous) {
        if controller_owns_packet(packet, path.controller_epoch()) {
            path.congestion.on_packet_discarded(packet_number, space);
        }
    }
}

fn ecn_controller_ack(
    all_newly_acked_current_controller: bool,
    largest_current_controller_acked: Option<(u64, Instant)>,
) -> Option<(u64, Instant)> {
    all_newly_acked_current_controller
        .then_some(largest_current_controller_acked)
        .flatten()
}

fn ecn_ack_accounting(
    retained_marked_packets: u64,
    retained_marked_noncurrent_epoch: bool,
    live_marked_packets: u64,
    live_marked_noncurrent_epoch: bool,
    largest_current_live_ack: Option<(u64, Instant)>,
) -> (u64, Option<(u64, Instant)>) {
    let marked_packets = retained_marked_packets.saturating_add(live_marked_packets);
    let all_marked_current_controller =
        !retained_marked_noncurrent_epoch && !live_marked_noncurrent_epoch;
    (
        marked_packets,
        ecn_controller_ack(all_marked_current_controller, largest_current_live_ack),
    )
}

fn ecn_congestion_controller_ack(
    validation: EcnValidation,
    accounted_ect0: u64,
    current_controller_ack: Option<(u64, Instant)>,
) -> Option<(u64, Instant)> {
    (validation.congestion_experienced && validation.total_increase == accounted_ect0)
        .then_some(current_controller_ack)
        .flatten()
}

type RetainedRecoveryTransaction = (u64, RecoveryTransactionId);

#[derive(Clone, Copy)]
enum RetainedLossTerminal {
    Abandoned,
    Spurious,
}

/// Native evidence belongs to a controller epoch, not only the active path.
/// A parked rollback copy must observe the same terminal fact. Ordinary ACK,
/// RTT and delivery callbacks remain strictly on their existing active owner.
fn settle_retained_loss_owners(
    active: &mut PathData,
    parked: Option<&mut PathData>,
    (controller_epoch, transaction): RetainedRecoveryTransaction,
    outcome: RetainedLossTerminal,
) -> bool {
    let mut undone = false;
    for path in std::iter::once(active).chain(parked) {
        if path.controller_epoch() != controller_epoch {
            continue;
        }
        match outcome {
            RetainedLossTerminal::Abandoned => {
                path.congestion
                    .on_recovery_transaction_abandoned(transaction);
            }
            RetainedLossTerminal::Spurious => {
                undone |= path.congestion.on_spurious_congestion_event(transaction);
            }
        }
    }
    undone
}

fn settle_lost_packet_owners(
    active: &mut PathData,
    previous: Option<&mut PathData>,
    packets: &[(u64, LostPacketTerminal)],
) {
    if packets.is_empty() {
        return;
    }
    let mut stack = [LostPacketTerminal {
        space: SpaceId::Initial,
        packet_number: 0,
        outcome: LostPacketOutcome::Expired,
    }; 16];
    for path in std::iter::once(active).chain(previous) {
        let epoch = path.controller_epoch();
        let mut stack_len = 0usize;
        let mut spill = Vec::new();
        for &(owner, terminal) in packets {
            if owner != epoch {
                continue;
            }
            if spill.is_empty() && stack_len < stack.len() {
                stack[stack_len] = terminal;
                stack_len += 1;
            } else {
                if spill.is_empty() {
                    spill.reserve(packets.len());
                    spill.extend_from_slice(&stack[..stack_len]);
                }
                spill.push(terminal);
            }
        }
        let owned: &[LostPacketTerminal] = if !spill.is_empty() {
            &spill
        } else {
            &stack[..stack_len]
        };
        if !owned.is_empty() {
            path.congestion.on_lost_packets_retired(owned);
        }
    }
}

#[derive(Debug, Default, Clone, Eq, PartialEq)]
struct RetainedLossExpiry {
    retired_packets: Vec<(u64, LostPacketTerminal)>,
    abandoned_transactions: Vec<RetainedRecoveryTransaction>,
    #[cfg(test)]
    record_visits: usize,
}

#[derive(Debug, Default, Clone, Eq, PartialEq)]
struct RetainedAckMatch {
    retired_packets: Vec<(u64, LostPacketTerminal)>,
    oldest_reordered_send: Option<Instant>,
    matched_transactions: BTreeSet<RetainedRecoveryTransaction>,
    ecn_marked_packets: u64,
    ecn_marked_noncurrent_epoch: bool,
}

#[derive(Debug, Default, Clone, Eq, PartialEq)]
struct SpuriousLossDetection {
    retired_packets: Vec<(u64, LostPacketTerminal)>,
    oldest_reordered_send: Option<Instant>,
    matched_transactions: Vec<RetainedRecoveryTransaction>,
    abandoned_transactions: Vec<RetainedRecoveryTransaction>,
    ecn_marked_packets: u64,
    ecn_marked_noncurrent_epoch: bool,
}

fn path_owns_rtt_sample(packet: &SentPacket, path_generation: u64, controller_epoch: u64) -> bool {
    controller_owns_packet(packet, controller_epoch) && packet.path_generation == path_generation
}

fn acknowledge_retained_losses(
    lost_packets: &mut RetainedLosses,
    ack: &frame::Ack,
    space: SpaceId,
    current_controller_epoch: u64,
) -> RetainedAckMatch {
    let Some(min_lost) = lost_packets.min_packet_number() else {
        return RetainedAckMatch::default();
    };
    let max_lost = lost_packets.max_packet_number().unwrap_or(min_lost);

    let mut matched = RetainedAckMatch::default();
    let mut acknowledged_stack = [0u64; 16];
    let mut acknowledged_spill = Vec::new();
    for range in ack.iter() {
        let start = *range.start();
        let end = *range.end();
        if end < min_lost || start > max_lost {
            continue;
        }
        let mut stack_len = 0usize;
        acknowledged_spill.clear();
        lost_packets.for_each_key_in_inclusive(start, end, |pn| {
            if acknowledged_spill.is_empty() && stack_len < acknowledged_stack.len() {
                acknowledged_stack[stack_len] = pn;
                stack_len += 1;
            } else {
                if acknowledged_spill.is_empty() {
                    acknowledged_spill.extend_from_slice(&acknowledged_stack[..stack_len]);
                }
                acknowledged_spill.push(pn);
            }
        });
        let matched_pns: &[u64] = if !acknowledged_spill.is_empty() {
            &acknowledged_spill
        } else {
            &acknowledged_stack[..stack_len]
        };
        for &packet_number in matched_pns {
            if let Some(info) = lost_packets.remove(&packet_number) {
                matched.retired_packets.push((
                    info.controller_epoch,
                    LostPacketTerminal {
                        space,
                        packet_number,
                        outcome: LostPacketOutcome::Acknowledged,
                    },
                ));
                if info.controller_epoch == current_controller_epoch {
                    matched.oldest_reordered_send = Some(
                        matched
                            .oldest_reordered_send
                            .map_or(info.time_sent(), |sent| sent.min(info.time_sent())),
                    );
                }
                if let Some(transaction) = info.recovery_transaction {
                    matched
                        .matched_transactions
                        .insert((info.controller_epoch, transaction));
                }
                if info.ecn_marked {
                    matched.ecn_marked_packets = matched.ecn_marked_packets.saturating_add(1);
                    if info.controller_epoch != current_controller_epoch {
                        matched.ecn_marked_noncurrent_epoch = true;
                    }
                }
            }
        }
    }

    matched
}

fn detect_spurious_loss_in_spaces(
    spaces: &mut [PacketSpace; 3],
    now: Instant,
    retention: Duration,
    ack: &frame::Ack,
    space: SpaceId,
    current_controller_epoch: u64,
) -> SpuriousLossDetection {
    // Expiry must precede matching in the same ACK transaction. Any expired member makes the
    // transaction unproven, while younger records remain available for transport ECN accounting.
    let mut expired = expire_retained_losses_in_spaces(spaces, now, retention);
    let acknowledged = acknowledge_retained_losses(
        &mut spaces[space].lost_packets,
        ack,
        space,
        current_controller_epoch,
    );

    expired.retired_packets.extend(acknowledged.retired_packets);

    let matched_transactions = if acknowledged.matched_transactions.is_empty() {
        Vec::new()
    } else {
        acknowledged.matched_transactions.into_iter().collect()
    };
    SpuriousLossDetection {
        retired_packets: expired.retired_packets,
        oldest_reordered_send: acknowledged.oldest_reordered_send,
        matched_transactions,
        abandoned_transactions: expired.abandoned_transactions,
        ecn_marked_packets: acknowledged.ecn_marked_packets,
        ecn_marked_noncurrent_epoch: acknowledged.ecn_marked_noncurrent_epoch,
    }
}

fn has_retained_loss_for_transaction(
    spaces: &[PacketSpace; 3],
    controller_epoch: u64,
    transaction: RecoveryTransactionId,
) -> bool {
    SpaceId::iter().any(|space| {
        spaces[space].lost_packets.values().any(|info| {
            info.controller_epoch == controller_epoch
                && info.recovery_transaction == Some(transaction)
        })
    })
}

fn abandon_retained_transactions_for_epoch(
    spaces: &mut [PacketSpace; 3],
    controller_epoch: u64,
) -> Vec<RetainedRecoveryTransaction> {
    let mut abandoned = BTreeSet::new();
    for space in SpaceId::iter() {
        spaces[space].lost_packets.clear_transactions(
            |epoch, _| epoch == controller_epoch,
            |epoch, transaction| {
                abandoned.insert((epoch, transaction));
            },
        );
    }
    abandoned.into_iter().collect()
}

fn expire_retained_losses_in_spaces(
    spaces: &mut [PacketSpace; 3],
    now: Instant,
    retention: Duration,
) -> RetainedLossExpiry {
    let mut abandoned = BTreeSet::new();
    let mut retired_packets = Vec::new();
    #[cfg(test)]
    let mut record_visits = 0;
    for space in SpaceId::iter() {
        let lost_packets = &mut spaces[space].lost_packets;
        if !lost_packets.expiry_may_be_due(now, retention) {
            continue;
        }
        let visits = lost_packets.expire(now, retention, |packet_number, info| {
            retired_packets.push((
                info.controller_epoch,
                LostPacketTerminal {
                    space,
                    packet_number,
                    outcome: LostPacketOutcome::Expired,
                },
            ));
            if let Some(transaction) = info.recovery_transaction {
                abandoned.insert((info.controller_epoch, transaction));
            }
        });
        #[cfg(test)]
        {
            record_visits += visits;
        }
        #[cfg(not(test))]
        let _ = visits;
    }

    let abandoned_transactions = if abandoned.is_empty() {
        Vec::new()
    } else {
        // Store the disqualification on the bounded retained records themselves, avoiding an
        // ever-growing transport-side transaction set.
        for space in SpaceId::iter() {
            spaces[space].lost_packets.clear_transactions(
                |epoch, transaction| abandoned.contains(&(epoch, transaction)),
                |_, _| {},
            );
        }
        abandoned.into_iter().collect()
    };

    RetainedLossExpiry {
        retired_packets,
        abandoned_transactions,
        #[cfg(test)]
        record_visits,
    }
}

#[cfg(test)]
fn has_retained_loss_for_epoch(lost_packets: &RetainedLosses, controller_epoch: u64) -> bool {
    lost_packets
        .values()
        .any(|info| info.controller_epoch == controller_epoch)
}

const MIN_PACKET_SPACE: usize = MAX_HANDSHAKE_OR_0RTT_HEADER_SIZE + 32;

/// Largest amount of space that could be occupied by a Handshake or 0-RTT packet's header
///
/// Excludes packet-type-specific fields such as packet number or Initial token
// https://www.rfc-editor.org/rfc/rfc9000.html#name-0-rtt: flags + version + dcid len + dcid +
// scid len + scid + length + pn
const MAX_HANDSHAKE_OR_0RTT_HEADER_SIZE: usize =
    1 + 4 + 1 + MAX_CID_SIZE + 1 + MAX_CID_SIZE + VarInt::from_u32(u16::MAX as u32).size() + 4;

/// Perform key updates this many packets before the AEAD confidentiality limit.
///
/// Chosen arbitrarily, intended to be large enough to prevent spurious connection loss.
const KEY_UPDATE_MARGIN: u64 = 10_000;

#[derive(Default)]
struct SentFrames {
    retransmits: ThinRetransmits,
    largest_acked: Option<u64>,
    stream_frames: StreamMetaVec,
    /// Whether the packet contains non-retransmittable frames (like datagrams)
    non_retransmits: bool,
    requires_padding: bool,
}

impl SentFrames {
    /// Returns whether the packet contains only ACKs
    fn is_ack_only(&self, streams: &StreamsState) -> bool {
        self.largest_acked.is_some()
            && !self.non_retransmits
            && self.stream_frames.is_empty()
            && self.retransmits.is_empty(streams)
    }
}

/// Compute the negotiated idle timeout based on local and remote max_idle_timeout transport parameters.
///
/// According to the definition of max_idle_timeout, a value of `0` means the timeout is disabled; see <https://www.rfc-editor.org/rfc/rfc9000#section-18.2-4.4.1.>
///
/// According to the negotiation procedure, either the minimum of the timeouts or one specified is used as the negotiated value; see <https://www.rfc-editor.org/rfc/rfc9000#section-10.1-2.>
///
/// Returns the negotiated idle timeout as a `Duration`, or `None` when both endpoints have opted out of idle timeout.
fn negotiate_max_idle_timeout(x: Option<VarInt>, y: Option<VarInt>) -> Option<Duration> {
    match (x, y) {
        (Some(VarInt(0)) | None, Some(VarInt(0)) | None) => None,
        (Some(VarInt(0)) | None, Some(y)) => Some(Duration::from_millis(y.0)),
        (Some(x), Some(VarInt(0)) | None) => Some(Duration::from_millis(x.0)),
        (Some(x), Some(y)) => Some(Duration::from_millis(cmp::min(x, y).0)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn retained_loss_floor_matches_full_scan_across_lifecycle_operations() {
        let base = Instant::now();
        let mut guarded = RetainedLosses::default();
        let mut reference = BTreeMap::new();
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_packet = 0u64;
        let retentions = [
            Duration::ZERO,
            Duration::from_millis(17),
            Duration::from_millis(80),
            Duration::from_secs(2),
        ];
        let mut full_scan_visits = 0usize;
        let mut guarded_visits = 0usize;

        for step in 0..8_000 {
            // Fixed LCG makes this a reproducible lifecycle differential without depending on
            // test RNG seeds or wall-clock scheduling.
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let key = (seed >> 19) % 193;
            match seed % 13 {
                0..=5 => {
                    let sent = base + Duration::from_millis((seed >> 31) % 400);
                    let transaction =
                        (seed & 4 != 0).then(|| RecoveryTransactionId::new((seed % 11) + 1));
                    let packet = LostPacket::new(sent, (seed % 5) + 1, transaction, seed & 8 != 0);
                    guarded.insert(key, packet.clone());
                    reference.insert(key, packet);
                    next_packet += 1;
                }
                6..=7 => {
                    let actual = guarded.remove(&key);
                    let expected = reference.remove(&key);
                    assert_eq!(
                        actual.map(|packet| (
                            packet.time_sent(),
                            packet.controller_epoch,
                            packet.recovery_transaction,
                            packet.ecn_marked,
                        )),
                        expected.map(|packet| (
                            packet.time_sent(),
                            packet.controller_epoch,
                            packet.recovery_transaction,
                            packet.ecn_marked,
                        )),
                    );
                }
                8 => {
                    let epoch = (seed % 5) + 1;
                    let transaction = RecoveryTransactionId::new((seed % 11) + 1);
                    let mut actual = Vec::new();
                    guarded.clear_transactions(
                        |candidate_epoch, candidate| {
                            candidate_epoch == epoch && candidate == transaction
                        },
                        |cleared_epoch, cleared_transaction| {
                            actual.push((cleared_epoch, cleared_transaction));
                        },
                    );
                    let mut expected = Vec::new();
                    for packet in reference.values_mut() {
                        if packet.controller_epoch == epoch
                            && packet.recovery_transaction == Some(transaction)
                        {
                            expected.push((epoch, transaction));
                            packet.recovery_transaction = None;
                        }
                    }
                    assert_eq!(actual, expected);
                }
                9..=11 => {
                    let now = base + Duration::from_millis((seed >> 37) % 500);
                    let retention = retentions[((seed >> 47) as usize) % retentions.len()];
                    let (actual, visits) = guarded_expire(&mut guarded, now, retention);
                    let (expected, old_visits) = full_scan_expire(&mut reference, now, retention);
                    guarded_visits += visits;
                    full_scan_visits += old_visits;
                    assert_eq!(actual, expected, "expiry operation at step {step}");
                }
                _ => {
                    guarded.clear();
                    reference.clear();
                }
            }

            assert_eq!(
                retained_loss_snapshot(&guarded),
                reference
                    .iter()
                    .map(|(&packet_number, info)| {
                        (
                            packet_number,
                            info.time_sent(),
                            info.controller_epoch,
                            info.recovery_transaction,
                            info.ecn_marked,
                        )
                    })
                    .collect::<Vec<_>>(),
                "retained record state at step {step}"
            );
            assert_floor_is_conservative(&guarded);

            if step % 251 == 0 {
                let copy = guarded.clone();
                assert_eq!(
                    retained_loss_snapshot(&copy),
                    retained_loss_snapshot(&guarded)
                );
                assert_floor_is_conservative(&copy);
                if let Some((&packet_number, _)) = reference.iter().next() {
                    let original = retained_loss_snapshot(&guarded);
                    let mut detached = copy;
                    detached.remove(&packet_number);
                    assert_eq!(retained_loss_snapshot(&guarded), original);
                }
            }
        }

        assert!(next_packet > 0);
        assert!(full_scan_visits > guarded_visits);
    }

    #[test]
    fn retained_loss_floor_uses_each_current_retention_and_strict_boundary() {
        let sent = Instant::now();
        let boundary = sent + Duration::from_millis(100);
        let mut guarded = RetainedLosses::default();
        let mut reference = BTreeMap::new();
        for (packet_number, time_sent) in [(1, sent), (2, sent + Duration::from_millis(50))] {
            let packet = LostPacket::new(time_sent, 4, None, true);
            guarded.insert(packet_number, packet.clone());
            reference.insert(packet_number, packet);
        }

        // At exactly 100 ms the oldest record remains eligible, so the floor guard may skip.
        let (actual, visits) = guarded_expire(&mut guarded, boundary, Duration::from_millis(100));
        let (expected, _) = full_scan_expire(&mut reference, boundary, Duration::from_millis(100));
        assert!(actual.is_empty());
        assert!(expected.is_empty());
        assert_eq!(visits, 0);

        // A shorter retention supplied by the next callback must be observed immediately. The
        // old floor expires, and the exact scan refreshes the floor to the remaining record.
        let (actual, visits) = guarded_expire(&mut guarded, boundary, Duration::from_millis(50));
        let (expected, _) = full_scan_expire(&mut reference, boundary, Duration::from_millis(50));
        assert_eq!(actual, expected);
        assert_eq!(
            actual.iter().map(|entry| entry.0).collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(visits, 2);
        assert_eq!(
            guarded.oldest_send_time_for_test(),
            Some(sent + Duration::from_millis(50))
        );
        assert_eq!(
            guarded.remove(&2).map(|packet| packet.time_sent()),
            reference.remove(&2).map(|packet| packet.time_sent())
        );
        assert_eq!(guarded.oldest_send_time_for_test(), None);
        assert!(guarded.is_empty());
    }

    #[test]
    fn ack_removal_leaves_only_a_safe_stale_floor_until_a_due_sweep() {
        let sent = Instant::now();
        let mut losses = RetainedLosses::default();
        losses.insert(1, LostPacket::new(sent, 1, None, false));
        losses.insert(
            2,
            LostPacket::new(sent + Duration::from_millis(80), 1, None, false),
        );
        assert_eq!(losses.remove(&1).unwrap().time_sent(), sent);

        let (expired, visits) = guarded_expire(
            &mut losses,
            sent + Duration::from_millis(90),
            Duration::from_millis(100),
        );
        assert!(expired.is_empty());
        assert_eq!(visits, 0);
        assert_eq!(
            losses.oldest_send_time_for_test(),
            Some(sent),
            "ACK removal may leave a conservative stale-low floor"
        );

        let (expired, visits) = guarded_expire(
            &mut losses,
            sent + Duration::from_millis(101),
            Duration::from_millis(50),
        );
        assert!(expired.is_empty(), "the remaining record is still fresh");
        assert_eq!(
            visits, 1,
            "a stale floor may trigger one harmless extra pass"
        );
        assert_eq!(
            losses.oldest_send_time_for_test(),
            Some(sent + Duration::from_millis(80)),
            "the due sweep refreshes the floor to the surviving record"
        );
    }

    #[test]
    fn expiry_invalidates_transactions_in_guard_skipped_packet_spaces() {
        let sent = Instant::now();
        let now = sent + Duration::from_millis(101);
        let retention = Duration::from_millis(100);
        let transaction = RecoveryTransactionId::new(77);
        let mut spaces = packet_spaces(sent);
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Initial].lost_packets,
            10,
            sent,
            3,
            Some(transaction),
        );
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Handshake].lost_packets,
            20,
            sent + Duration::from_millis(80),
            3,
            Some(transaction),
        );
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Data].lost_packets,
            30,
            sent + Duration::from_millis(80),
            3,
            Some(transaction),
        );

        let expired = expire_retained_losses_in_spaces(&mut spaces, now, retention);
        assert_eq!(
            expired.record_visits, 1,
            "only the old Initial record is scanned"
        );
        assert_eq!(expired.retired_packets.len(), 1);
        assert_eq!(expired.abandoned_transactions, vec![(3, transaction)]);
        assert_eq!(
            spaces[SpaceId::Handshake]
                .lost_packets
                .get(&20)
                .unwrap()
                .recovery_transaction,
            None,
            "the skipped Handshake store still loses undo eligibility"
        );
        assert_eq!(
            spaces[SpaceId::Data]
                .lost_packets
                .get(&30)
                .unwrap()
                .recovery_transaction,
            None,
            "the skipped Data store still loses undo eligibility"
        );

        let acked = acknowledge_retained_losses(
            &mut spaces[SpaceId::Data].lost_packets,
            &single_packet_ack(30),
            SpaceId::Data,
            3,
        );
        assert!(acked.matched_transactions.is_empty());
        assert_eq!(acked.ecn_marked_packets, 1);
        assert_eq!(
            acked.oldest_reordered_send,
            Some(sent + Duration::from_millis(80))
        );
    }

    #[test]
    #[ignore = "bounded retained-loss lifecycle timing; run explicitly with --ignored --nocapture"]
    fn retained_loss_lifecycle_benchmark() {
        const ROUNDS: usize = 3_000;
        println!(
            "layout BTreeMap={} RetainedLosses={} Option<Instant>={}",
            std::mem::size_of::<BTreeMap<u64, LostPacket>>(),
            std::mem::size_of::<RetainedLosses>(),
            std::mem::size_of::<Option<Instant>>(),
        );

        for size in [0, 16, 64, 4_096] {
            let base = Instant::now();
            let started = std::time::Instant::now();
            let guarded = run_guarded_lifecycle(size, ROUNDS, base);
            let guarded_elapsed = started.elapsed();

            let started = std::time::Instant::now();
            let legacy = run_full_scan_lifecycle(size, ROUNDS, base);
            let legacy_elapsed = started.elapsed();

            assert_eq!(guarded.0, legacy.0, "final store state for size {size}");
            assert_eq!(guarded.2, legacy.2, "lifecycle checksum for size {size}");
            println!(
                "size={size} rounds={ROUNDS} guarded_elapsed_ns={} legacy_elapsed_ns={} guarded_record_visits={} legacy_record_visits={} checksum={}",
                guarded_elapsed.as_nanos(),
                legacy_elapsed.as_nanos(),
                guarded.1,
                legacy.1,
                guarded.2,
            );
        }
    }

    #[test]
    fn migration_rollback_does_not_restore_settled_loss_transaction() {
        use crate::congestion::Bbr3Config;

        // Exercise the native PathData clone/replace operations, real BBR3
        // callbacks, and the retained-evidence expiry producer. This is a
        // component counterexample, not a packet-level migration benchmark.
        for same_ip in [true, false] {
            for (outcome, ecn_revocation) in [
                (RetainedLossTerminal::Abandoned, false),
                (RetainedLossTerminal::Spurious, false),
                (RetainedLossTerminal::Abandoned, true),
            ] {
                let sent = Instant::now();
                let lost_at = sent + Duration::from_millis(100);
                let mut bbr = Bbr3Config::default();
                bbr.loss_compensation_floor(0.10);
                let mut config = TransportConfig::default();
                config.congestion_controller_factory(Arc::new(bbr));
                let old_remote = "127.0.0.1:41000".parse().unwrap();
                let mut active = PathData::new(old_remote, false, None, 0, sent, &config);
                active
                    .congestion
                    .on_packet_sent(sent, 1200, 0, 1, SpaceId::Data, false);
                let transaction = active
                    .congestion
                    .on_packet_lost(1200, 1, SpaceId::Data, lost_at)
                    .expect("ordinary loss opens a real BBR3 transaction");
                active.congestion.on_congestion_event(
                    lost_at,
                    sent,
                    false,
                    false,
                    1200,
                    1,
                    SpaceId::Data,
                );
                assert!(
                    active
                        .congestion
                        .clone_box()
                        .on_spurious_congestion_event(transaction),
                    "the original controller owns recoverable undo before migration"
                );
                let mut spaces = packet_spaces(sent);
                retain_loss_with_transaction(
                    &mut spaces[SpaceId::Data].lost_packets,
                    1,
                    sent,
                    active.controller_epoch(),
                    Some(transaction),
                );

                let candidate = if same_ip {
                    PathData::from_previous("127.0.0.1:41001".parse().unwrap(), &active, 1, lost_at)
                } else {
                    PathData::for_new_network_path(
                        "127.0.0.2:41001".parse().unwrap(),
                        &active,
                        false,
                        None,
                        1,
                        lost_at,
                        &config,
                    )
                };
                let mut parked = active
                    .replace_with_activated(candidate)
                    .expect("install candidate");
                let retention = 2 * active.rtt.pto_base();
                let settled = if ecn_revocation {
                    abandon_retained_transactions_for_epoch(&mut spaces, parked.controller_epoch())
                } else {
                    match outcome {
                        RetainedLossTerminal::Abandoned => {
                            let expired = expire_retained_losses_in_spaces(
                                &mut spaces,
                                sent + retention + Duration::from_millis(1),
                                retention,
                            );
                            settle_lost_packet_owners(
                                &mut active,
                                Some(&mut parked),
                                &expired.retired_packets,
                            );
                            expired.abandoned_transactions
                        }
                        RetainedLossTerminal::Spurious => {
                            detect_spurious_loss_in_spaces(
                                &mut spaces,
                                lost_at,
                                retention,
                                &single_packet_ack(1),
                                SpaceId::Data,
                                active.controller_epoch(),
                            )
                            .matched_transactions
                        }
                    }
                };
                assert_eq!(settled, vec![(parked.controller_epoch(), transaction)]);
                let candidate_window = active.congestion.window();
                for terminal in settled {
                    assert!(!has_retained_loss_for_transaction(
                        &spaces, terminal.0, terminal.1
                    ));
                    let undone = settle_retained_loss_owners(
                        &mut active,
                        Some(&mut parked),
                        terminal,
                        outcome,
                    );
                    assert_eq!(undone, matches!(outcome, RetainedLossTerminal::Spurious));
                }
                if !same_ip {
                    assert_eq!(
                        active.congestion.window(),
                        candidate_window,
                        "old-epoch terminal evidence cannot modify the fresh controller"
                    );
                }
                assert!(!has_retained_loss_for_transaction(
                    &spaces,
                    parked.controller_epoch(),
                    transaction
                ));
                assert!(
                    !active
                        .congestion
                        .clone_box()
                        .on_spurious_congestion_event(transaction)
                );
                active
                    .replace_with_activated(parked)
                    .expect("restore parked controller");
                assert!(
                    !active
                        .congestion
                        .clone_box()
                        .on_spurious_congestion_event(transaction),
                    "rollback cannot resurrect terminal transaction authority; same_ip={same_ip}"
                );
            }
        }
    }

    fn single_packet_ack(packet_number: u64) -> frame::Ack {
        frame::Ack {
            largest: packet_number,
            delay: 0,
            // One QUIC ACK block with zero additional packet numbers.
            additional: bytes::Bytes::from_static(&[0]),
            ecn: None,
        }
    }

    fn contiguous_packet_ack(first: u64, last: u64) -> frame::Ack {
        assert!(first <= last);
        let block = u8::try_from(last - first).expect("test ACK range fits one-byte varint");
        assert!(block < 64, "test ACK range must use one-byte QUIC varint");
        frame::Ack {
            largest: last,
            delay: 0,
            additional: bytes::Bytes::from(vec![block]),
            ecn: None,
        }
    }

    fn retain_loss_with_transaction(
        losses: &mut RetainedLosses,
        packet_number: u64,
        time_sent: Instant,
        controller_epoch: u64,
        recovery_transaction: Option<RecoveryTransactionId>,
    ) {
        losses.insert(
            packet_number,
            LostPacket::new(time_sent, controller_epoch, recovery_transaction, true),
        );
    }

    fn retain_loss(
        losses: &mut RetainedLosses,
        packet_number: u64,
        time_sent: Instant,
        controller_epoch: u64,
    ) {
        retain_loss_with_transaction(
            losses,
            packet_number,
            time_sent,
            controller_epoch,
            Some(RecoveryTransactionId::new(1)),
        );
    }

    fn packet_spaces(now: Instant) -> [PacketSpace; 3] {
        std::array::from_fn(|_| PacketSpace::new(now))
    }

    fn retained_loss_snapshot(
        losses: &RetainedLosses,
    ) -> Vec<(u64, Instant, u64, Option<RecoveryTransactionId>, bool)> {
        losses
            .range(..)
            .map(|(&packet_number, info)| {
                (
                    packet_number,
                    info.time_sent(),
                    info.controller_epoch,
                    info.recovery_transaction,
                    info.ecn_marked,
                )
            })
            .collect()
    }

    fn full_scan_expire(
        losses: &mut BTreeMap<u64, LostPacket>,
        now: Instant,
        retention: Duration,
    ) -> (Vec<(u64, u64, Option<RecoveryTransactionId>)>, usize) {
        let visits = losses.len();
        let mut expired = Vec::new();
        losses.retain(|&packet_number, info| {
            let keep = now.saturating_duration_since(info.time_sent()) <= retention;
            if !keep {
                expired.push((
                    packet_number,
                    info.controller_epoch,
                    info.recovery_transaction,
                ));
            }
            keep
        });
        (expired, visits)
    }

    /// Baseline ACK removal loop from 187fdc95, kept over a raw BTreeMap so the lifecycle timing
    /// compares identical ACK lookup/accounting work in the old and guarded stores.
    fn legacy_acknowledge_retained_losses(
        lost_packets: &mut BTreeMap<u64, LostPacket>,
        ack: &frame::Ack,
        space: SpaceId,
        current_controller_epoch: u64,
    ) -> RetainedAckMatch {
        if lost_packets.is_empty() {
            return RetainedAckMatch::default();
        }

        let mut matched = RetainedAckMatch::default();
        for range in ack.iter() {
            let acknowledged: Vec<u64> = lost_packets
                .range(range.clone())
                .map(|(&packet_number, _)| packet_number)
                .collect();
            for packet_number in acknowledged {
                if let Some(info) = lost_packets.remove(&packet_number) {
                    matched.retired_packets.push((
                        info.controller_epoch,
                        LostPacketTerminal {
                            space,
                            packet_number,
                            outcome: LostPacketOutcome::Acknowledged,
                        },
                    ));
                    if info.controller_epoch == current_controller_epoch {
                        matched.oldest_reordered_send = Some(
                            matched
                                .oldest_reordered_send
                                .map_or(info.time_sent(), |sent| sent.min(info.time_sent())),
                        );
                    }
                    if let Some(transaction) = info.recovery_transaction {
                        matched
                            .matched_transactions
                            .insert((info.controller_epoch, transaction));
                    }
                    if info.ecn_marked {
                        matched.ecn_marked_packets = matched.ecn_marked_packets.saturating_add(1);
                        if info.controller_epoch != current_controller_epoch {
                            matched.ecn_marked_noncurrent_epoch = true;
                        }
                    }
                }
            }
        }

        matched
    }

    fn guarded_expire(
        losses: &mut RetainedLosses,
        now: Instant,
        retention: Duration,
    ) -> (Vec<(u64, u64, Option<RecoveryTransactionId>)>, usize) {
        if !losses.expiry_may_be_due(now, retention) {
            return (Vec::new(), 0);
        }
        let mut expired = Vec::new();
        let visits = losses.expire(now, retention, |packet_number, info| {
            expired.push((
                packet_number,
                info.controller_epoch,
                info.recovery_transaction,
            ));
        });
        (expired, visits)
    }

    fn assert_floor_is_conservative(losses: &RetainedLosses) {
        let minimum = losses.values().map(LostPacket::time_sent).min();
        assert!(match (losses.oldest_send_time_for_test(), minimum) {
            (None, None) => true,
            (Some(floor), Some(minimum)) => floor <= minimum,
            _ => false,
        });
    }

    fn full_scan_expire_spaces(
        spaces: &mut [BTreeMap<u64, LostPacket>; 3],
        now: Instant,
        retention: Duration,
    ) -> RetainedLossExpiry {
        let mut abandoned = BTreeSet::new();
        let mut retired_packets = Vec::new();
        let mut record_visits = 0;
        for (space, losses) in SpaceId::iter().zip(spaces.iter_mut()) {
            record_visits += losses.len();
            losses.retain(|&packet_number, info| {
                if now.saturating_duration_since(info.time_sent()) <= retention {
                    return true;
                }
                retired_packets.push((
                    info.controller_epoch,
                    LostPacketTerminal {
                        space,
                        packet_number,
                        outcome: LostPacketOutcome::Expired,
                    },
                ));
                if let Some(transaction) = info.recovery_transaction {
                    abandoned.insert((info.controller_epoch, transaction));
                }
                false
            });
        }
        if !abandoned.is_empty() {
            for losses in spaces.iter_mut() {
                for packet in losses.values_mut() {
                    if packet.recovery_transaction.is_some_and(|transaction| {
                        abandoned.contains(&(packet.controller_epoch, transaction))
                    }) {
                        packet.recovery_transaction = None;
                    }
                }
            }
        }

        RetainedLossExpiry {
            retired_packets,
            abandoned_transactions: abandoned.into_iter().collect(),
            record_visits,
        }
    }

    type LifecycleSnapshot = Vec<Vec<(u64, Instant, u64, Option<RecoveryTransactionId>, bool)>>;

    fn lifecycle_snapshot(spaces: &[PacketSpace; 3]) -> LifecycleSnapshot {
        SpaceId::iter()
            .map(|space| retained_loss_snapshot(&spaces[space].lost_packets))
            .collect()
    }

    fn legacy_lifecycle_snapshot(spaces: &[BTreeMap<u64, LostPacket>; 3]) -> LifecycleSnapshot {
        spaces
            .iter()
            .map(|losses| {
                losses
                    .iter()
                    .map(|(&packet_number, info)| {
                        (
                            packet_number,
                            info.time_sent(),
                            info.controller_epoch,
                            info.recovery_transaction,
                            info.ecn_marked,
                        )
                    })
                    .collect()
            })
            .collect()
    }

    fn lifecycle_fixture(
        size: usize,
        base: Instant,
    ) -> ([PacketSpace; 3], [BTreeMap<u64, LostPacket>; 3]) {
        let mut spaces = packet_spaces(base);
        let mut legacy = std::array::from_fn(|_| BTreeMap::new());
        for (space, legacy_space) in SpaceId::iter().zip(legacy.iter_mut()) {
            for index in 0..size {
                let packet_number = index as u64;
                let time_sent = base + Duration::from_millis((index % 1_000) as u64);
                let transaction = Some(RecoveryTransactionId::new((index / 8 + 1) as u64));
                let packet = LostPacket::new(time_sent, (index % 4) as u64, transaction, true);
                spaces[space]
                    .lost_packets
                    .insert(packet_number, packet.clone());
                legacy_space.insert(packet_number, packet);
            }
        }
        (spaces, legacy)
    }

    fn lifecycle_now_and_retention(
        base: Instant,
        round: usize,
        rounds: usize,
    ) -> (Instant, Duration) {
        let transition = rounds / 2;
        if round < transition {
            (
                base + Duration::from_millis((round % 9 * 10) as u64),
                Duration::from_secs(10),
            )
        } else {
            let elapsed = round - transition;
            let retention = match round % 3 {
                0 => Duration::from_millis(20),
                1 => Duration::from_millis(250),
                _ => Duration::from_secs(2),
            };
            (
                base + Duration::from_secs(2) + Duration::from_millis((elapsed * 5) as u64),
                retention,
            )
        }
    }

    fn mix_expiry_checksum(checksum: &mut u64, expiry: &RetainedLossExpiry) {
        for (epoch, terminal) in &expiry.retired_packets {
            *checksum =
                checksum.rotate_left(7) ^ *epoch ^ terminal.packet_number ^ 0x9e37_79b9_7f4a_7c15;
        }
        for (epoch, transaction) in &expiry.abandoned_transactions {
            *checksum = checksum.rotate_left(11) ^ *epoch ^ transaction.0;
        }
    }

    fn run_guarded_lifecycle(
        size: usize,
        rounds: usize,
        base: Instant,
    ) -> (LifecycleSnapshot, usize, u64) {
        let (mut spaces, _) = lifecycle_fixture(size, base);
        let mut visits = 0;
        let mut checksum = 0u64;
        for round in 0..rounds {
            let (now, retention) = lifecycle_now_and_retention(base, round, rounds);
            if size != 0 && round % 4 == 0 {
                let packet_number = (round % size) as u64;
                let ack = single_packet_ack(packet_number);
                let matched = acknowledge_retained_losses(
                    &mut spaces[SpaceId::Data].lost_packets,
                    &ack,
                    SpaceId::Data,
                    2,
                );
                for (epoch, terminal) in matched.retired_packets {
                    checksum = checksum.rotate_left(5) ^ epoch ^ terminal.packet_number;
                }
            }
            if size != 0 && round % 32 == 0 {
                let packet_number = size as u64 + round as u64;
                let packet = LostPacket::new(
                    now,
                    2,
                    Some(RecoveryTransactionId::new((round % 31 + 1) as u64)),
                    true,
                );
                spaces[SpaceId::Data]
                    .lost_packets
                    .insert(packet_number, packet);
            }
            let expiry = expire_retained_losses_in_spaces(&mut spaces, now, retention);
            visits += expiry.record_visits;
            mix_expiry_checksum(&mut checksum, &expiry);
        }
        (lifecycle_snapshot(&spaces), visits, checksum)
    }

    fn run_full_scan_lifecycle(
        size: usize,
        rounds: usize,
        base: Instant,
    ) -> (LifecycleSnapshot, usize, u64) {
        let (_, mut legacy) = lifecycle_fixture(size, base);
        let mut visits = 0;
        let mut checksum = 0u64;
        for round in 0..rounds {
            let (now, retention) = lifecycle_now_and_retention(base, round, rounds);
            if size != 0 && round % 4 == 0 {
                let packet_number = (round % size) as u64;
                let ack = single_packet_ack(packet_number);
                let matched = legacy_acknowledge_retained_losses(
                    &mut legacy[SpaceId::Data as usize],
                    &ack,
                    SpaceId::Data,
                    2,
                );
                for (epoch, terminal) in matched.retired_packets {
                    checksum = checksum.rotate_left(5) ^ epoch ^ terminal.packet_number;
                }
            }
            if size != 0 && round % 32 == 0 {
                let packet_number = size as u64 + round as u64;
                legacy[SpaceId::Data as usize].insert(
                    packet_number,
                    LostPacket::new(
                        now,
                        2,
                        Some(RecoveryTransactionId::new((round % 31 + 1) as u64)),
                        true,
                    ),
                );
            }
            let expiry = full_scan_expire_spaces(&mut legacy, now, retention);
            visits += expiry.record_visits;
            mix_expiry_checksum(&mut checksum, &expiry);
        }
        (legacy_lifecycle_snapshot(&legacy), visits, checksum)
    }

    fn completes_transaction(
        spaces: &[PacketSpace; 3],
        outcome: &SpuriousLossDetection,
        controller_epoch: u64,
    ) -> bool {
        outcome
            .matched_transactions
            .iter()
            .any(|&(epoch, transaction)| {
                epoch == controller_epoch
                    && !has_retained_loss_for_transaction(spaces, epoch, transaction)
            })
    }

    fn sent_packet(
        now: Instant,
        path_generation: u64,
        controller_epoch: u64,
        ack_eliciting: bool,
    ) -> SentPacket {
        let (delivery_state_payload, has_delivery_state) =
            SentPacket::store_delivery_state(now, None);
        SentPacket {
            path_generation,
            controller_epoch,
            ecn_marked: ack_eliciting,
            time_sent: now,
            delivery_state_payload,
            has_delivery_state,
            app_limited: false,
            size: ack_eliciting.then_some(1200).unwrap_or(0),
            ack_eliciting,
            largest_acked: None,
            retransmits: ThinRetransmits::default(),
            stream_frames: StreamMetaVec::default(),
        }
    }

    #[test]
    fn packet_metadata_discard_settles_clones_but_preserves_ack_and_other_epochs() {
        use crate::congestion::Bbr3Config;
        let now = Instant::now();
        let mut bbr = Bbr3Config::default();
        bbr.loss_compensation_floor(0.1);
        let mut config = TransportConfig::default();
        config.congestion_controller_factory(Arc::new(bbr));
        let old_remote = "127.0.0.1:41000".parse().unwrap();
        let new_remote = "127.0.0.1:41001".parse().unwrap();

        for same_lineage in [true, false] {
            let mut parked = PathData::new(old_remote, false, None, 0, now, &config);
            for space in [SpaceId::Initial, SpaceId::Data] {
                parked
                    .congestion
                    .on_packet_sent(now, 1200, 0, 7, space, false);
            }
            let mut active = if same_lineage {
                PathData::from_previous(new_remote, &parked, 1, now)
            } else {
                let mut path = PathData::new(new_remote, false, None, 1, now, &config);
                path.congestion
                    .on_packet_sent(now, 1200, 0, 7, SpaceId::Data, false);
                path
            };
            let packet = sent_packet(now, 0, 0, true);
            let tracks = |path: &PathData, space| {
                path.congestion
                    .clone_box()
                    .on_packet_lost(1200, 7, space, now + Duration::from_millis(100))
                    .is_some()
            };
            let before = active.congestion.window();

            // The active ACK recipient still needs its packet for same-ACK
            // ECN. Its parked copy must not retain that terminal packet.
            discard_packet_metadata_owners(None, Some(&mut parked), &packet, 7, SpaceId::Data);
            assert!(tracks(&active, SpaceId::Data));
            assert!(!tracks(&parked, SpaceId::Data));
            assert!(tracks(&parked, SpaceId::Initial));

            // Non-feedback terminals reach both extant owners, exactly by
            // controller epoch and packet-number space. Duplicate cleanup is
            // a no-op and cannot mutate congestion state or another lineage.
            for _ in 0..2 {
                discard_packet_metadata_owners(
                    Some(&mut active),
                    Some(&mut parked),
                    &packet,
                    7,
                    SpaceId::Data,
                );
            }
            assert_eq!(tracks(&active, SpaceId::Data), !same_lineage);
            assert!(tracks(&parked, SpaceId::Initial));
            assert_eq!(active.congestion.window(), before);
        }
    }

    #[test]
    fn callback_and_rtt_ownership_cover_rebind_reset_and_ack_only_packets() {
        let now = Instant::now();
        let old_path_same_controller = sent_packet(now, 4, 9, true);
        assert!(controller_owns_packet(&old_path_same_controller, 9));
        assert!(
            !path_owns_rtt_sample(&old_path_same_controller, 5, 9),
            "NAT-rebind ACKs may finish the cloned controller model but cannot sample the new path"
        );

        let old_controller_same_path = sent_packet(now, 5, 8, true);
        assert!(!controller_owns_packet(&old_controller_same_path, 9));
        assert!(!path_owns_rtt_sample(&old_controller_same_path, 5, 9));

        let current = sent_packet(now, 5, 9, true);
        assert!(controller_owns_packet(&current, 9));
        assert!(path_owns_rtt_sample(&current, 5, 9));

        let ack_only = sent_packet(now, 5, 9, false);
        assert!(
            !controller_owns_packet(&ack_only, 9),
            "ACK-only loss cannot enter a controller episode or its spurious-undo evidence"
        );
        assert!(!path_owns_rtt_sample(&ack_only, 5, 9));
    }

    #[test]
    fn packet_class_terminals_settle_matching_migration_copies_after_ecn() {
        use crate::congestion::{Bbr3, Bbr3Config};
        let now = Instant::now();
        let mut bbr = Bbr3Config::default();
        bbr.loss_compensation_floor(0.1);
        let mut config = TransportConfig::default();
        config.congestion_controller_factory(Arc::new(bbr));
        let old_remote = "127.0.0.1:41000".parse().unwrap();
        let new_remote = "127.0.0.1:41001".parse().unwrap();
        let classify = |path: &PathData, space| {
            path.congestion
                .clone_box()
                .into_any()
                .downcast::<Bbr3>()
                .unwrap()
                .loss_packet_classes_for_test()
                .into_iter()
                .find(|record| (record.0, record.1) == (space, 7))
                .unwrap()
                .3
        };
        for same_lineage in [true, false] {
            let mut parked = PathData::new(old_remote, false, None, 0, now, &config);
            for space in [SpaceId::Initial, SpaceId::Data] {
                parked
                    .congestion
                    .on_packet_sent(now, 1200, 0, 7, space, false);
                parked.congestion.on_packet_lost(1200, 7, space, now);
            }
            let mut active = if same_lineage {
                PathData::from_previous(new_remote, &parked, 1, now)
            } else {
                let mut path = PathData::new(new_remote, false, None, 1, now, &config);
                path.congestion
                    .on_packet_sent(now, 1200, 0, 7, SpaceId::Data, false);
                path.congestion.on_packet_lost(1200, 7, SpaceId::Data, now);
                path
            };
            // ECN revokes native undo, not independently retained packet truth.
            parked.congestion.on_validated_ecn_congestion_event();
            active.congestion.on_validated_ecn_congestion_event();
            let before = (parked.congestion.window(), active.congestion.window());
            let terminal = [(
                parked.controller_epoch(),
                LostPacketTerminal {
                    space: SpaceId::Data,
                    packet_number: 7,
                    outcome: LostPacketOutcome::Acknowledged,
                },
            )];
            for _ in 0..2 {
                settle_lost_packet_owners(&mut active, Some(&mut parked), &terminal);
            }
            assert!(classify(&parked, SpaceId::Data));
            assert_eq!(classify(&active, SpaceId::Data), same_lineage);
            assert!(!classify(&parked, SpaceId::Initial));
            assert_eq!(
                (parked.congestion.window(), active.congestion.window()),
                before
            );
        }
    }

    #[test]
    fn mixed_epoch_ecn_cohort_cannot_notify_fresh_controller() {
        let now = Instant::now();
        let current_ack = Some((41, now));

        assert_eq!(
            ecn_ack_accounting(0, false, 1, false, current_ack),
            (1, current_ack)
        );
        assert_eq!(
            ecn_ack_accounting(1, true, 1, false, current_ack),
            (2, None),
            "late old-epoch loss evidence is part of the same cumulative ECN cohort"
        );
        assert_eq!(
            ecn_ack_accounting(1, false, 0, false, None),
            (1, None),
            "retained-only ACKs have no live packet identity for BBR3"
        );
    }

    #[test]
    fn retained_only_ecn_advances_baseline_without_controller_callback() {
        let now = Instant::now();
        let mut packet_space = PacketSpace::new(now);
        let (accounted, controller_ack) = ecn_ack_accounting(1, false, 0, false, None);
        let ecn = frame::EcnCounts {
            ect0: 0,
            ect1: 0,
            ce: 1,
        };

        let validation = packet_space.detect_ecn(accounted, ecn).unwrap();
        assert!(validation.congestion_experienced);
        assert_eq!(validation.total_increase, 1);
        assert_eq!(packet_space.ecn_feedback, ecn);
        assert_eq!(
            ecn_congestion_controller_ack(validation, accounted, controller_ack),
            None
        );
    }

    #[test]
    fn cumulative_ecn_excess_suppresses_one_interval_then_exact_delta_recovers() {
        let now = Instant::now();
        let current_ack = Some((41, now));
        let mut packet_space = PacketSpace::new(now);

        // One ECT packet was removed by an earlier out-of-order ACK. The next in-order ACK
        // accounts for one current packet locally, but its cumulative counters advance by two.
        let ambiguous = packet_space
            .detect_ecn(
                1,
                frame::EcnCounts {
                    ect0: 1,
                    ect1: 0,
                    ce: 1,
                },
            )
            .unwrap();
        assert!(
            ambiguous.congestion_experienced,
            "ambiguous ownership must not erase valid transport CE telemetry"
        );
        assert_eq!(ambiguous.total_increase, 2);
        assert_eq!(
            ecn_congestion_controller_ack(ambiguous, 1, current_ack),
            None,
            "an excess cumulative delta cannot be attributed to the current controller"
        );

        // Advancing the baseline makes the following exact interval attributable again.
        let exact = packet_space
            .detect_ecn(
                1,
                frame::EcnCounts {
                    ect0: 1,
                    ect1: 0,
                    ce: 2,
                },
            )
            .unwrap();
        assert_eq!(exact.total_increase, 1);
        assert_eq!(
            ecn_congestion_controller_ack(exact, 1, current_ack),
            current_ack
        );
    }

    #[test]
    fn zero_current_ect_still_advances_cumulative_ecn_baseline() {
        let now = Instant::now();
        let mut packet_space = PacketSpace::new(now);
        let ecn = frame::EcnCounts {
            ect0: 1,
            ect1: 0,
            ce: 0,
        };

        let validation = packet_space.detect_ecn(0, ecn).unwrap();
        assert_eq!(validation.total_increase, 1);
        assert_eq!(packet_space.ecn_feedback, ecn);
        assert_eq!(ecn_congestion_controller_ack(validation, 0, None), None);
    }

    #[test]
    fn partial_late_ack_does_not_declare_spurious_episode() {
        let now = Instant::now();
        let mut spaces = packet_spaces(now);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 10, now, 3);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 12, now, 3);

        let outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(10),
            SpaceId::Data,
            3,
        );
        assert!(
            !completes_transaction(&spaces, &outcome, 3),
            "partial evidence cannot complete a controller-wide recovery episode"
        );
        assert_eq!(
            spaces[SpaceId::Data]
                .lost_packets
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![12]
        );
    }

    #[test]
    fn final_late_ack_declares_spurious_episode_exactly_once() {
        let now = Instant::now();
        let mut spaces = packet_spaces(now);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 10, now, 3);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 12, now, 3);

        let partial = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(10),
            SpaceId::Data,
            3,
        );
        assert!(!completes_transaction(&spaces, &partial, 3));
        let final_outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(12),
            SpaceId::Data,
            3,
        );
        assert!(completes_transaction(&spaces, &final_outcome, 3));
        let duplicate = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(12),
            SpaceId::Data,
            3,
        );
        assert!(!completes_transaction(&spaces, &duplicate, 3));
    }

    #[test]
    fn expired_loss_evidence_cannot_trigger_spurious_callback() {
        let sent = Instant::now();
        let retention = Duration::from_millis(100);
        let mut spaces = packet_spaces(sent);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 20, sent, 3);

        // Production ordering expires all spaces before matching the incoming ACK.
        let outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            sent + retention + Duration::from_nanos(1),
            retention,
            &single_packet_ack(20),
            SpaceId::Data,
            3,
        );
        assert!(!completes_transaction(&spaces, &outcome, 3));
        assert_eq!(outcome.oldest_reordered_send, None);
        assert_eq!(
            outcome.abandoned_transactions,
            vec![(3, RecoveryTransactionId(1))]
        );
        assert!(spaces[SpaceId::Data].lost_packets.is_empty());
    }

    #[test]
    fn late_ack_at_exact_retention_boundary_still_matches_before_expiry() {
        let sent = Instant::now();
        let retention = Duration::from_millis(100);
        let mut spaces = packet_spaces(sent);
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Data].lost_packets,
            20,
            sent,
            3,
            Some(RecoveryTransactionId::new(1)),
        );

        let outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            sent + retention,
            retention,
            &single_packet_ack(20),
            SpaceId::Data,
            3,
        );
        assert!(outcome.abandoned_transactions.is_empty());
        assert_eq!(
            outcome.matched_transactions,
            vec![(3, RecoveryTransactionId::new(1))]
        );
        assert_eq!(outcome.ecn_marked_packets, 1);
        assert_eq!(outcome.oldest_reordered_send, Some(sent));
        assert!(spaces[SpaceId::Data].lost_packets.is_empty());
    }

    #[test]
    fn one_expired_member_disqualifies_undo_but_preserves_younger_packet_truth() {
        let sent = Instant::now();
        let retention = Duration::from_millis(100);
        let transaction = RecoveryTransactionId::new(7);
        let mut spaces = packet_spaces(sent);
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Data].lost_packets,
            20,
            sent,
            3,
            Some(transaction),
        );
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Data].lost_packets,
            21,
            sent + Duration::from_millis(80),
            3,
            Some(transaction),
        );

        // Expiry runs before matching. The older missing member makes the transaction unproven,
        // so the younger late ACK still owns its packet class and ECN accounting, not undo.
        let outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            sent + retention + Duration::from_nanos(1),
            retention,
            &single_packet_ack(21),
            SpaceId::Data,
            3,
        );
        assert_eq!(outcome.abandoned_transactions, vec![(3, transaction)]);
        assert!(outcome.matched_transactions.is_empty());
        assert_eq!(
            outcome.retired_packets,
            vec![
                (
                    3,
                    LostPacketTerminal {
                        space: SpaceId::Data,
                        packet_number: 20,
                        outcome: LostPacketOutcome::Expired,
                    },
                ),
                (
                    3,
                    LostPacketTerminal {
                        space: SpaceId::Data,
                        packet_number: 21,
                        outcome: LostPacketOutcome::Acknowledged,
                    },
                ),
            ]
        );
        assert_eq!(
            outcome.oldest_reordered_send,
            Some(sent + Duration::from_millis(80))
        );
        assert!(!completes_transaction(&spaces, &outcome, 3));
        assert!(spaces[SpaceId::Data].lost_packets.is_empty());
    }

    #[test]
    fn reordering_cohort_uses_oldest_new_original_and_duplicate_ack_cannot_retrain() {
        let sent = Instant::now();
        let mut spaces = packet_spaces(sent);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 20, sent, 3);
        retain_loss(
            &mut spaces[SpaceId::Data].lost_packets,
            21,
            sent + Duration::from_millis(30),
            3,
        );
        let now = sent + Duration::from_millis(180);
        let ack = contiguous_packet_ack(20, 21);
        let matched = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &ack,
            SpaceId::Data,
            3,
        );
        assert_eq!(matched.oldest_reordered_send, Some(sent));
        let duplicate = detect_spurious_loss_in_spaces(
            &mut spaces,
            now + Duration::from_millis(10),
            Duration::from_secs(1),
            &ack,
            SpaceId::Data,
            3,
        );
        assert_eq!(duplicate.oldest_reordered_send, None);
    }

    #[test]
    fn same_ack_new_loss_defers_transaction_completion() {
        let now = Instant::now();
        let mut spaces = packet_spaces(now);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 10, now, 3);

        let outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(10),
            SpaceId::Data,
            3,
        );
        assert!(completes_transaction(&spaces, &outcome, 3));

        // Production performs live loss detection before invoking the deferred completion. A loss
        // introduced by that same ACK and belonging to the same recovery transaction keeps the
        // proof incomplete.
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 12, now, 3);
        assert!(!completes_transaction(&spaces, &outcome, 3));

        let final_outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(12),
            SpaceId::Data,
            3,
        );
        assert!(completes_transaction(&spaces, &final_outcome, 3));
    }

    #[test]
    fn one_ack_can_complete_multiple_recovery_transactions() {
        let now = Instant::now();
        let first = RecoveryTransactionId::new(1);
        let second = RecoveryTransactionId::new(2);
        let mut spaces = packet_spaces(now);
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Data].lost_packets,
            10,
            now,
            3,
            Some(first),
        );
        retain_loss_with_transaction(
            &mut spaces[SpaceId::Data].lost_packets,
            11,
            now,
            3,
            Some(second),
        );

        let outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &contiguous_packet_ack(10, 11),
            SpaceId::Data,
            3,
        );
        assert_eq!(outcome.matched_transactions, vec![(3, first), (3, second)]);
        assert!(completes_transaction(&spaces, &outcome, 3));
    }

    #[test]
    fn retained_loss_evidence_is_isolated_by_packet_space() {
        let now = Instant::now();
        let mut spaces = packet_spaces(now);
        retain_loss(&mut spaces[SpaceId::Initial].lost_packets, 7, now, 3);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 7, now, 3);

        let initial_outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(7),
            SpaceId::Initial,
            3,
        );
        assert!(
            !completes_transaction(&spaces, &initial_outcome, 3),
            "one packet space cannot complete a controller-wide recovery episode"
        );
        assert!(spaces[SpaceId::Initial].lost_packets.is_empty());
        assert_eq!(spaces[SpaceId::Data].lost_packets.len(), 1);

        let data_outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(7),
            SpaceId::Data,
            3,
        );
        assert!(completes_transaction(&spaces, &data_outcome, 3));
    }

    #[test]
    fn old_controller_evidence_retires_without_triggering_or_blocking_current_undo() {
        let now = Instant::now();
        let mut spaces = packet_spaces(now);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 30, now, 2);
        retain_loss(&mut spaces[SpaceId::Data].lost_packets, 31, now, 3);

        let old_outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(30),
            SpaceId::Data,
            3,
        );
        assert_eq!(old_outcome.oldest_reordered_send, None);
        assert!(
            !completes_transaction(&spaces, &old_outcome, 3),
            "an old controller epoch cannot trigger the fresh model's undo"
        );
        assert!(has_retained_loss_for_epoch(
            &spaces[SpaceId::Data].lost_packets,
            3
        ));

        let current_outcome = detect_spurious_loss_in_spaces(
            &mut spaces,
            now,
            Duration::from_secs(1),
            &single_packet_ack(31),
            SpaceId::Data,
            3,
        );
        assert!(completes_transaction(&spaces, &current_outcome, 3));
        assert_eq!(current_outcome.oldest_reordered_send, Some(now));
    }

    #[test]
    fn negotiate_max_idle_timeout_commutative() {
        let test_params = [
            (None, None, None),
            (None, Some(VarInt(0)), None),
            (None, Some(VarInt(2)), Some(Duration::from_millis(2))),
            (Some(VarInt(0)), Some(VarInt(0)), None),
            (
                Some(VarInt(2)),
                Some(VarInt(0)),
                Some(Duration::from_millis(2)),
            ),
            (
                Some(VarInt(1)),
                Some(VarInt(4)),
                Some(Duration::from_millis(1)),
            ),
        ];

        for (left, right, result) in test_params {
            assert_eq!(negotiate_max_idle_timeout(left, right), result);
            assert_eq!(negotiate_max_idle_timeout(right, left), result);
        }
    }
}
