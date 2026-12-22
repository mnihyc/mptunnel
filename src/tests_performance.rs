use super::*;

#[test]
fn defaults_preserve_the_deployed_resource_envelope() {
    let limits = ResourceLimits::default();

    assert_eq!(limits.max_frame_bytes, 1_048_576);
    assert_eq!(limits.max_payload_bytes, 1_048_512);
    assert_eq!(limits.max_streams, 65_536);
    assert_eq!(limits.max_repair_bytes, 64 * 1024 * 1024);
    assert_eq!(limits.max_response_prefetch_bytes, None);
    assert_eq!(limits.max_reinjection_cache_chunks, 65_536);
    assert_eq!(limits.max_reorder_buffer_chunks, 65_536);
    assert_eq!(limits.max_retained_receive_ranges, 65_536);
    assert_eq!(limits.validate(), Ok(()));

    let codec_limits = CodecLimits::from(limits);
    assert_eq!(codec_limits.max_paths, limits.max_paths);
}

#[test]
fn performance_default_is_twenty_percent_accounting_target() {
    assert_eq!(
        MppPerformanceConfig::default().optional_reinjection_budget_percent,
        20
    );
}

#[test]
fn validation_is_owned_by_carrier_neutral_performance_policy() {
    let limits = ResourceLimits {
        quic_path_idle_timeout: DEFAULT_QUIC_PATH_KEEP_ALIVE_INTERVAL,
        ..ResourceLimits::default()
    };

    assert_eq!(
        limits.validate(),
        Err(ResourceLimitError::QuicPathIdleTimeoutTooSmall)
    );
}

#[test]
fn sparse_node_limits_must_be_nonzero() {
    for (limits, expected) in [
        (
            ResourceLimits {
                max_reinjection_cache_chunks: 0,
                ..ResourceLimits::default()
            },
            ResourceLimitError::ReinjectionCacheChunkLimitZero,
        ),
        (
            ResourceLimits {
                max_reorder_buffer_chunks: 0,
                ..ResourceLimits::default()
            },
            ResourceLimitError::ReorderBufferChunkLimitZero,
        ),
        (
            ResourceLimits {
                max_retained_receive_ranges: 0,
                ..ResourceLimits::default()
            },
            ResourceLimitError::RetainedReceiveRangeLimitZero,
        ),
    ] {
        assert_eq!(limits.validate(), Err(expected));
    }
}

#[test]
fn configured_response_prefetch_limit_must_be_positive() {
    let limits = ResourceLimits {
        max_response_prefetch_bytes: Some(0),
        ..ResourceLimits::default()
    };

    assert_eq!(
        limits.validate(),
        Err(ResourceLimitError::MaxResponsePrefetchBytesZero)
    );
}

#[test]
fn reliable_limits_bound_repeated_records_and_sparse_scoped_acknowledgments() {
    use crate::protocol::{Frame, OffsetRange, StreamId, codec::encode_frame};
    for frame in [64, 120, 126, 127, 128, 4096] {
        let payload = ResourceLimits::frame_payload_limit(frame);
        let mut limits = ResourceLimits {
            max_frame_bytes: frame,
            max_payload_bytes: payload,
            max_reliable_relay_chunk_bytes: payload,
            ..ResourceLimits::default()
        };
        limits.validate().unwrap();
        let data = Frame::StreamRequalifyData {
            stream_id: StreamId(0),
            probe_id: 1,
            offset: 0,
            payload: bytes::Bytes::from(vec![1; payload]),
        };
        let codec = limits.into();
        assert_eq!(encode_frame(&data, codec).unwrap().len(), frame);
        let mux: crate::mux::MuxLimits = limits.into();
        assert_eq!(mux.max_ack_ranges, limits.max_ack_ranges);
        assert!(mux.stream_ack_range_limit() > 0);
        let start = 1u64 << 63;
        let ranges = (0..mux.stream_ack_range_limit() as u64)
            .map(|k| OffsetRange {
                start: start + 2 * k,
                end: start + 2 * k + 1,
            })
            .collect();
        let ack = Frame::StreamAck {
            stream_id: StreamId(1),
            scope_start: Some(start),
            ranges,
        };
        assert!(encode_frame(&ack, codec).unwrap().len() <= frame);
        limits.max_payload_bytes += 1;
        assert_eq!(
            limits.validate(),
            Err(ResourceLimitError::PayloadLimitExceedsFrameLimit)
        );
    }
    let many = ResourceLimits {
        max_frame_bytes: usize::MAX,
        max_ack_ranges: usize::MAX,
        ..ResourceLimits::default()
    };
    assert_eq!(
        crate::mux::MuxLimits::from(many).stream_ack_range_limit(),
        u16::MAX as usize
    );
}
