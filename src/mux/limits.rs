use crate::performance::{
    DEFAULT_DATAGRAM_QUEUE_BYTES, DEFAULT_MAX_QUIC_CONCURRENT_BIDI_STREAMS,
    DEFAULT_MAX_QUIC_LOSS_JOURNAL_BYTES, DEFAULT_MAX_REINJECTION_CACHE_CHUNKS,
    DEFAULT_MAX_RELIABLE_RELAY_CHUNK_BYTES, DEFAULT_MAX_REORDER_BUFFER_CHUNKS,
    DEFAULT_MAX_RETAINED_RECEIVE_RANGES, DEFAULT_PATH_FLIGHT_BYTES, DEFAULT_QUIC_PATH_IDLE_TIMEOUT,
    DEFAULT_QUIC_PATH_KEEP_ALIVE_INTERVAL, DEFAULT_REORDER_BYTES, DEFAULT_REPAIR_BYTES,
    DEFAULT_STREAM_WINDOW_BYTES, DEFAULT_TCP_PATH_HEARTBEAT_INTERVAL,
    DEFAULT_TCP_PATH_HEARTBEAT_TIMEOUT, ResourceLimits,
};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MuxLimits {
    /// The encoded record envelope, independent of retained control state.
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_ack_ranges: usize,
    pub max_streams: usize,
    pub max_quic_concurrent_bidi_streams: usize,
    pub max_quic_loss_journal_bytes: usize,
    pub max_stream_window_bytes: u64,
    pub max_repair_bytes: usize,
    pub max_reorder_bytes: usize,
    pub max_reinjection_cache_chunks: usize,
    pub max_reorder_buffer_chunks: usize,
    pub max_retained_receive_ranges: usize,
    pub max_datagram_queue_bytes: usize,
    pub max_datagram_replay_entries: usize,
    pub max_datagram_response_cache_entries: usize,
    pub max_path_flight_bytes: usize,
    pub max_reliable_relay_chunk_bytes: usize,
    pub tcp_path_heartbeat_interval: Duration,
    pub tcp_path_heartbeat_timeout: Duration,
    pub quic_path_keep_alive_interval: Duration,
    pub quic_path_idle_timeout: Duration,
}

impl Default for MuxLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: ResourceLimits::default().max_frame_bytes,
            max_payload_bytes: 1_048_512,
            max_ack_ranges: 256,
            max_streams: 65_536,
            max_quic_concurrent_bidi_streams: DEFAULT_MAX_QUIC_CONCURRENT_BIDI_STREAMS,
            max_quic_loss_journal_bytes: DEFAULT_MAX_QUIC_LOSS_JOURNAL_BYTES,
            max_stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTES,
            max_repair_bytes: DEFAULT_REPAIR_BYTES,
            max_reorder_bytes: DEFAULT_REORDER_BYTES,
            max_reinjection_cache_chunks: DEFAULT_MAX_REINJECTION_CACHE_CHUNKS,
            max_reorder_buffer_chunks: DEFAULT_MAX_REORDER_BUFFER_CHUNKS,
            max_retained_receive_ranges: DEFAULT_MAX_RETAINED_RECEIVE_RANGES,
            max_datagram_queue_bytes: DEFAULT_DATAGRAM_QUEUE_BYTES,
            max_datagram_replay_entries: ResourceLimits::default().max_ack_ranges,
            max_datagram_response_cache_entries: ResourceLimits::default().max_ack_ranges,
            max_path_flight_bytes: DEFAULT_PATH_FLIGHT_BYTES,
            max_reliable_relay_chunk_bytes: DEFAULT_MAX_RELIABLE_RELAY_CHUNK_BYTES,
            tcp_path_heartbeat_interval: DEFAULT_TCP_PATH_HEARTBEAT_INTERVAL,
            tcp_path_heartbeat_timeout: DEFAULT_TCP_PATH_HEARTBEAT_TIMEOUT,
            quic_path_keep_alive_interval: DEFAULT_QUIC_PATH_KEEP_ALIVE_INTERVAL,
            quic_path_idle_timeout: DEFAULT_QUIC_PATH_IDLE_TIMEOUT,
        }
    }
}

impl MuxLimits {
    /// The sender must be able to encode even a scoped ACK. A u64
    /// base-128 scope takes up to ten bytes. The codec chooses packed
    /// ranges only if they cost less than two u64s per interval.
    pub(crate) fn stream_ack_range_limit(self) -> usize {
        let header =
            crate::protocol::codec::FRAME_HEADER_LEN + size_of::<u64>() + 1 + size_of::<u16>();
        let scope = u64::BITS.div_ceil(7) as usize;
        self.max_ack_ranges
            .min(u16::MAX as usize)
            .min(self.max_frame_bytes.saturating_sub(header + scope) / (2 * size_of::<u64>()))
    }

    /// Application UDP ingress and all supported UDP target sockets use a
    /// 16-bit packet envelope. The larger codec limit also serves streams/IP.
    pub(crate) fn udp_payload_limit(self) -> usize {
        self.max_payload_bytes.min(u16::MAX as usize)
    }

    /// Only queues that enforce the native UDP envelope may use this count.
    /// This covers both request ingress and TCP attachment response DATA.
    pub(crate) fn udp_payload_queue_slots(self) -> usize {
        (self.max_datagram_queue_bytes / self.udp_payload_limit().max(1)).max(1)
    }

    /// Retain the separate full-frame allowance for control and completions.
    /// The native UDP payload limit does not constrain those queues.
    pub(crate) fn datagram_frame_slots(self) -> usize {
        (self.max_datagram_queue_bytes / self.max_payload_bytes.max(1)).max(1)
    }
}

impl From<ResourceLimits> for MuxLimits {
    fn from(value: ResourceLimits) -> Self {
        Self {
            max_payload_bytes: value.max_payload_bytes,
            max_frame_bytes: value.max_frame_bytes,
            max_ack_ranges: value.max_ack_ranges,
            max_streams: value.max_streams,
            max_quic_concurrent_bidi_streams: value.max_quic_concurrent_bidi_streams,
            max_quic_loss_journal_bytes: value.max_quic_loss_journal_bytes,
            max_stream_window_bytes: value.max_stream_window_bytes,
            max_repair_bytes: value.max_repair_bytes,
            max_reorder_bytes: value.max_reorder_bytes,
            max_reinjection_cache_chunks: value.max_reinjection_cache_chunks,
            max_reorder_buffer_chunks: value.max_reorder_buffer_chunks,
            max_retained_receive_ranges: value.max_retained_receive_ranges,
            max_datagram_queue_bytes: value.max_datagram_queue_bytes,
            max_datagram_replay_entries: value
                .max_datagram_replay_entries
                .unwrap_or(value.max_ack_ranges),
            max_datagram_response_cache_entries: value
                .max_datagram_response_cache_entries
                .unwrap_or(value.max_ack_ranges),
            max_path_flight_bytes: value.max_path_flight_bytes,
            max_reliable_relay_chunk_bytes: value.max_reliable_relay_chunk_bytes,
            tcp_path_heartbeat_interval: value.tcp_path_heartbeat_interval,
            tcp_path_heartbeat_timeout: value.tcp_path_heartbeat_timeout,
            quic_path_keep_alive_interval: value.quic_path_keep_alive_interval,
            quic_path_idle_timeout: value.quic_path_idle_timeout,
        }
    }
}
