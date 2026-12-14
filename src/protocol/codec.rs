use super::{
    AuthNonce, AuthTag, CloseReason, ConfiguredMemberSlot, DatagramFlowId, DatagramId, Frame,
    IpPacketId, IpTunnelId, NativeDeliverySnapshot, OffsetRange, PATH_METRIC_APPROXIMATE_MASK,
    PATH_METRICS_MAX_RATE_VALID_FOR_US, PathId, PathMetricDirection, PathMetrics, PathUsage,
    PeerPathState, PeerPathStatus, PeerStatusCode, ResetReason, SessionId, StreamAttachmentPhase,
    StreamDemandHint, StreamId, StreamReturnPlan, TargetAddr, UnderlayProtocol,
};
use bytes::Bytes;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

const MAGIC: &[u8; 4] = b"MPTF";
// Version 16 adds explicit diagnostic provenance to PATH_METRICS. Keeping the
// clean-break version visible prevents a v15 peer from silently decoding a
// packet whose fixed-width metric payload has a different shape.
const VERSION: u8 = 16;
const MAX_CREDENTIAL_ID_BYTES: usize = 64;
pub const FRAME_HEADER_LEN: usize = 10;
const STREAM_DATA_FIXED_PAYLOAD_LEN: usize = 8 + 8 + 4;
pub(crate) const STREAM_DATA_PREFIX_LEN: usize = FRAME_HEADER_LEN + STREAM_DATA_FIXED_PAYLOAD_LEN;
const PATH_METRICS_ENCODED_LEN: usize = 117;
const PEER_PATH_STATUS_ENCODED_LEN: usize = 2 + PATH_METRICS_ENCODED_LEN + 25;
const PEER_STATUS_RESPONSE_FIXED_PAYLOAD_LEN: usize = 11;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodecLimits {
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_ack_ranges: usize,
    pub max_host_bytes: usize,
    pub max_paths: usize,
}

impl Default for CodecLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 1_048_576,
            max_payload_bytes: 1_048_512,
            max_ack_ranges: 256,
            max_host_bytes: 255,
            max_paths: 64,
        }
    }
}

pub fn peer_status_response_path_limit(limits: CodecLimits) -> usize {
    let frame_limit = limits
        .max_frame_bytes
        .saturating_sub(FRAME_HEADER_LEN + PEER_STATUS_RESPONSE_FIXED_PAYLOAD_LEN)
        / PEER_PATH_STATUS_ENCODED_LEN;
    frame_limit.min(limits.max_paths).min(usize::from(u16::MAX))
}

pub fn encode_frame(frame: &Frame, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + encoded_payload_capacity_hint(frame));
    encode_frame_into(frame, limits, &mut out)?;
    Ok(out)
}

pub fn encode_frames(frames: &[Frame], limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
    let capacity_hint = frames.iter().fold(0usize, |total, frame| {
        total.saturating_add(FRAME_HEADER_LEN + encoded_payload_capacity_hint(frame))
    });
    let mut out = Vec::with_capacity(capacity_hint);
    encode_frames_into(frames, limits, &mut out)?;
    Ok(out)
}

pub fn encode_frames_into(
    frames: &[Frame],
    limits: CodecLimits,
    out: &mut Vec<u8>,
) -> Result<(), CodecError> {
    out.clear();
    let capacity_hint = frames.iter().fold(0usize, |total, frame| {
        total.saturating_add(encoded_frame_capacity_hint(frame))
    });
    out.reserve(capacity_hint);
    for frame in frames {
        encode_frame_into(frame, limits, out)?;
        if out.len() > limits.max_frame_bytes {
            return Err(CodecError::FrameTooLarge {
                actual: out.len(),
                limit: limits.max_frame_bytes,
            });
        }
    }
    Ok(())
}

pub fn encode_frame_into(
    frame: &Frame,
    limits: CodecLimits,
    out: &mut Vec<u8>,
) -> Result<(), CodecError> {
    out.reserve(encoded_frame_capacity_hint(frame));
    let frame_start = out.len();
    out.resize(frame_start + FRAME_HEADER_LEN, 0);
    let kind = encode_payload(frame, limits, &mut *out)?;
    let payload_len = out
        .len()
        .checked_sub(frame_start)
        .and_then(|len| len.checked_sub(FRAME_HEADER_LEN))
        .ok_or(CodecError::LengthOverflow)?;
    if payload_len > u32::MAX as usize {
        return Err(CodecError::LengthOverflow);
    }
    let frame_len = FRAME_HEADER_LEN
        .checked_add(payload_len)
        .ok_or(CodecError::LengthOverflow)?;
    if frame_len > limits.max_frame_bytes {
        return Err(CodecError::FrameTooLarge {
            actual: frame_len,
            limit: limits.max_frame_bytes,
        });
    }

    out[frame_start..frame_start + 4].copy_from_slice(MAGIC);
    out[frame_start + 4] = VERSION;
    out[frame_start + 5] = kind as u8;
    out[frame_start + 6..frame_start + 10].copy_from_slice(&(payload_len as u32).to_be_bytes());
    Ok(())
}

/// Encode the MPP header and fixed fields for one StreamData payload segment.
///
/// The returned prefix omits the payload bytes. The frame encoder uses it to
/// check the payload, offset extent, and wire size before writing StreamData.
pub(crate) fn encode_stream_data_prefix(
    stream_id: StreamId,
    offset: u64,
    payload_len: usize,
    limits: CodecLimits,
) -> Result<[u8; STREAM_DATA_PREFIX_LEN], CodecError> {
    encode_payload_bytes_len(payload_len, limits)?;
    validate_stream_data_extent(offset, payload_len)?;

    let wire_payload_len = u32::try_from(payload_len).map_err(|_| CodecError::LengthOverflow)?;
    let encoded_payload_len = STREAM_DATA_FIXED_PAYLOAD_LEN
        .checked_add(payload_len)
        .ok_or(CodecError::LengthOverflow)?;
    let encoded_payload_len =
        u32::try_from(encoded_payload_len).map_err(|_| CodecError::LengthOverflow)?;
    let encoded_frame_len = FRAME_HEADER_LEN
        .checked_add(encoded_payload_len as usize)
        .ok_or(CodecError::LengthOverflow)?;
    if encoded_frame_len > limits.max_frame_bytes {
        return Err(CodecError::FrameTooLarge {
            actual: encoded_frame_len,
            limit: limits.max_frame_bytes,
        });
    }

    let mut prefix = [0; STREAM_DATA_PREFIX_LEN];
    prefix[..4].copy_from_slice(MAGIC);
    prefix[4] = VERSION;
    prefix[5] = FrameKind::StreamData as u8;
    prefix[6..FRAME_HEADER_LEN].copy_from_slice(&encoded_payload_len.to_be_bytes());
    prefix[FRAME_HEADER_LEN..FRAME_HEADER_LEN + 8].copy_from_slice(&stream_id.0.to_be_bytes());
    prefix[FRAME_HEADER_LEN + 8..FRAME_HEADER_LEN + 16].copy_from_slice(&offset.to_be_bytes());
    prefix[FRAME_HEADER_LEN + 16..].copy_from_slice(&wire_payload_len.to_be_bytes());
    Ok(prefix)
}

pub fn encoded_frame_capacity_hint(frame: &Frame) -> usize {
    FRAME_HEADER_LEN.saturating_add(encoded_payload_capacity_hint(frame))
}

fn encoded_payload_capacity_hint(frame: &Frame) -> usize {
    match frame {
        Frame::StreamData { payload, .. }
        | Frame::StreamRequalifyData { payload, .. }
        | Frame::DatagramData { payload, .. }
        | Frame::IpPacket { payload, .. } => payload.len().saturating_add(32),
        Frame::PathProofData { payload, .. } | Frame::PathCapacityData { payload, .. } => {
            payload.len().saturating_add(16)
        }
        Frame::StreamAck { ranges, .. } => 21usize.saturating_add(ranges.len().saturating_mul(16)),
        Frame::StreamFeedbackProbe { .. } => 24,
        Frame::StreamFeedbackReceipt { .. } => 16,
        Frame::PeerStatusResponse { paths, .. } => PEER_STATUS_RESPONSE_FIXED_PAYLOAD_LEN
            .saturating_add(paths.len().saturating_mul(PEER_PATH_STATUS_ENCODED_LEN)),
        Frame::IpTunnelReady { addresses, .. } => {
            16usize.saturating_add(addresses.len().saturating_mul(17))
        }
        Frame::OpenStream { .. } => 128,
        Frame::StreamReturnPlanFinal {
            retained_ordinals, ..
        } => 9usize.saturating_add(retained_ordinals.len()),
        _ => 64,
    }
}

pub fn decode_frame_bytes(bytes: Bytes, limits: CodecLimits) -> Result<Frame, CodecError> {
    if bytes.len() < FRAME_HEADER_LEN {
        return Err(CodecError::UnexpectedEof);
    }
    if bytes.len() > limits.max_frame_bytes {
        return Err(CodecError::FrameTooLarge {
            actual: bytes.len(),
            limit: limits.max_frame_bytes,
        });
    }
    let payload_len = decode_payload_len_from_header(&bytes[..FRAME_HEADER_LEN], limits)?;
    let expected_len = FRAME_HEADER_LEN
        .checked_add(payload_len)
        .ok_or(CodecError::LengthOverflow)?;
    match bytes.len().cmp(&expected_len) {
        std::cmp::Ordering::Less => return Err(CodecError::UnexpectedEof),
        std::cmp::Ordering::Greater => return Err(CodecError::TrailingBytes),
        std::cmp::Ordering::Equal => {}
    }

    let kind = FrameKind::from_u8(bytes[5])?;
    let mut reader = Reader::with_source(&bytes, FRAME_HEADER_LEN, bytes.len());
    let frame = decode_payload(kind, limits, &mut reader)?;
    reader.finish()?;
    Ok(frame)
}

pub fn decode_frames_bytes(bytes: Bytes, limits: CodecLimits) -> Result<Vec<Frame>, CodecError> {
    if bytes.is_empty() {
        return Err(CodecError::UnexpectedEof);
    }
    let mut frames = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        let header_end = pos
            .checked_add(FRAME_HEADER_LEN)
            .ok_or(CodecError::LengthOverflow)?;
        if header_end > bytes.len() {
            return Err(CodecError::UnexpectedEof);
        }
        let payload_len = decode_payload_len_from_header(&bytes[pos..header_end], limits)?;
        let frame_end = header_end
            .checked_add(payload_len)
            .ok_or(CodecError::LengthOverflow)?;
        if frame_end > bytes.len() {
            return Err(CodecError::UnexpectedEof);
        }
        let kind = FrameKind::from_u8(bytes[pos + 5])?;
        let mut reader = Reader::with_source(&bytes, header_end, frame_end);
        let frame = decode_payload(kind, limits, &mut reader)?;
        reader.finish()?;
        frames.push(frame);
        pos = frame_end;
    }
    Ok(frames)
}

pub(crate) const MAX_DATA_PAYLOAD_PREFIX_LEN: usize = 8 + 8 + 8 + 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DecodedFrameHeader {
    kind: FrameKind,
    payload_len: usize,
}

impl DecodedFrameHeader {
    pub(crate) fn payload_len(self) -> usize {
        self.payload_len
    }

    pub(crate) fn frame_len(self) -> Result<usize, CodecError> {
        FRAME_HEADER_LEN
            .checked_add(self.payload_len)
            .ok_or(CodecError::LengthOverflow)
    }

    /// Fixed header-body prefix length preceding the trailing `Bytes` payload
    /// for data-carrying frame kinds. Control frames return `None`.
    pub(crate) fn data_payload_prefix_len(self) -> Option<usize> {
        match self.kind {
            FrameKind::StreamData => Some(STREAM_DATA_FIXED_PAYLOAD_LEN),
            FrameKind::StreamRequalifyData => Some(8 + 8 + 8 + 4),
            FrameKind::DatagramData => Some(8 + 8 + 4 + 4),
            FrameKind::IpPacket => Some(8 + 8 + 4),
            FrameKind::PathProofData | FrameKind::PathCapacityData => Some(2 + 8 + 4),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecodedPayloadPrefix {
    StreamData {
        stream_id: StreamId,
        offset: u64,
        data_len: usize,
    },
    StreamRequalifyData {
        stream_id: StreamId,
        probe_id: u64,
        offset: u64,
        data_len: usize,
    },
    DatagramData {
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        ttl_ms: u32,
        data_len: usize,
    },
    IpPacket {
        tunnel_id: IpTunnelId,
        packet_id: IpPacketId,
        data_len: usize,
    },
    PathProofData {
        path_id: PathId,
        proof_id: u64,
        data_len: usize,
    },
    PathCapacityData {
        path_id: PathId,
        measurement_id: u64,
        data_len: usize,
    },
}

impl DecodedPayloadPrefix {
    pub(crate) fn data_len(self) -> usize {
        match self {
            Self::StreamData { data_len, .. }
            | Self::StreamRequalifyData { data_len, .. }
            | Self::DatagramData { data_len, .. }
            | Self::IpPacket { data_len, .. }
            | Self::PathProofData { data_len, .. }
            | Self::PathCapacityData { data_len, .. } => data_len,
        }
    }

    pub(crate) fn frame_len(self) -> usize {
        let prefix_len = match self {
            Self::StreamData { .. } => STREAM_DATA_FIXED_PAYLOAD_LEN,
            Self::StreamRequalifyData { .. } => 8 + 8 + 8 + 4,
            Self::DatagramData { .. } => 8 + 8 + 4 + 4,
            Self::IpPacket { .. } => 8 + 8 + 4,
            Self::PathProofData { .. } | Self::PathCapacityData { .. } => 2 + 8 + 4,
        };
        FRAME_HEADER_LEN + prefix_len + self.data_len()
    }

    pub(crate) fn into_frame(self, payload: Bytes) -> Frame {
        debug_assert_eq!(payload.len(), self.data_len());
        match self {
            Self::StreamData {
                stream_id, offset, ..
            } => Frame::StreamData {
                stream_id,
                offset,
                payload,
            },
            Self::StreamRequalifyData {
                stream_id,
                probe_id,
                offset,
                ..
            } => Frame::StreamRequalifyData {
                stream_id,
                probe_id,
                offset,
                payload,
            },
            Self::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                ..
            } => Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            },
            Self::IpPacket {
                tunnel_id,
                packet_id,
                ..
            } => Frame::IpPacket {
                tunnel_id,
                packet_id,
                payload,
            },
            Self::PathProofData {
                path_id, proof_id, ..
            } => Frame::PathProofData {
                path_id,
                proof_id,
                payload,
            },
            Self::PathCapacityData {
                path_id,
                measurement_id,
                ..
            } => Frame::PathCapacityData {
                path_id,
                measurement_id,
                payload,
            },
        }
    }
}

pub(crate) fn decode_frame_header(
    header: &[u8],
    limits: CodecLimits,
) -> Result<DecodedFrameHeader, CodecError> {
    if header.len() != FRAME_HEADER_LEN {
        return Err(CodecError::UnexpectedEof);
    }
    if &header[0..4] != MAGIC {
        return Err(CodecError::InvalidMagic);
    }
    if header[4] != VERSION {
        return Err(CodecError::UnsupportedVersion(header[4]));
    }
    let kind = FrameKind::from_u8(header[5])?;
    let payload_len = u32::from_be_bytes(header[6..10].try_into().expect("slice length")) as usize;
    let frame_len = FRAME_HEADER_LEN
        .checked_add(payload_len)
        .ok_or(CodecError::LengthOverflow)?;
    if frame_len > limits.max_frame_bytes {
        return Err(CodecError::FrameTooLarge {
            actual: frame_len,
            limit: limits.max_frame_bytes,
        });
    }
    Ok(DecodedFrameHeader { kind, payload_len })
}

pub(crate) fn decode_frame_body_slice(
    header: DecodedFrameHeader,
    body: &[u8],
    limits: CodecLimits,
) -> Result<Frame, CodecError> {
    match body.len().cmp(&header.payload_len) {
        std::cmp::Ordering::Less => return Err(CodecError::UnexpectedEof),
        std::cmp::Ordering::Greater => return Err(CodecError::TrailingBytes),
        std::cmp::Ordering::Equal => {}
    }
    let mut reader = Reader::from_slice(body);
    let frame = decode_payload(header.kind, limits, &mut reader)?;
    reader.finish()?;
    Ok(frame)
}

pub(crate) fn decode_payload_frame_prefix(
    header: DecodedFrameHeader,
    prefix: &[u8],
    limits: CodecLimits,
) -> Result<DecodedPayloadPrefix, CodecError> {
    let Some(expected_prefix_len) = header.data_payload_prefix_len() else {
        return Err(CodecError::InvalidEnum);
    };
    if prefix.len() != expected_prefix_len || header.payload_len < expected_prefix_len {
        return Err(CodecError::UnexpectedEof);
    }
    let mut reader = Reader::from_slice(prefix);
    let validate_len = |data_len: usize| -> Result<std::cmp::Ordering, CodecError> {
        if data_len > limits.max_payload_bytes {
            return Err(CodecError::PayloadTooLarge {
                actual: data_len,
                limit: limits.max_payload_bytes,
            });
        }
        let body_len = expected_prefix_len
            .checked_add(data_len)
            .ok_or(CodecError::LengthOverflow)?;
        if body_len > header.payload_len {
            return Err(CodecError::UnexpectedEof);
        }
        Ok(body_len.cmp(&header.payload_len))
    };
    let (decoded, ordering) = match header.kind {
        FrameKind::StreamData => {
            let stream_id = StreamId(reader.get_u64()?);
            let offset = reader.get_u64()?;
            let data_len = reader.get_u32()? as usize;
            let ordering = validate_len(data_len)?;
            validate_stream_data_extent(offset, data_len)?;
            (
                DecodedPayloadPrefix::StreamData {
                    stream_id,
                    offset,
                    data_len,
                },
                ordering,
            )
        }
        FrameKind::StreamRequalifyData => {
            let stream_id = StreamId(reader.get_u64()?);
            let probe_id = reader.get_u64()?;
            let offset = reader.get_u64()?;
            let data_len = reader.get_u32()? as usize;
            let ordering = validate_len(data_len)?;
            if probe_id == 0 || data_len == 0 {
                return Err(CodecError::InvalidRange);
            }
            validate_stream_data_extent(offset, data_len)?;
            (
                DecodedPayloadPrefix::StreamRequalifyData {
                    stream_id,
                    probe_id,
                    offset,
                    data_len,
                },
                ordering,
            )
        }
        FrameKind::DatagramData => {
            let flow_id = DatagramFlowId(reader.get_u64()?);
            let datagram_id = DatagramId(reader.get_u64()?);
            let ttl_ms = reader.get_u32()?;
            let data_len = reader.get_u32()? as usize;
            let ordering = validate_len(data_len)?;
            (
                DecodedPayloadPrefix::DatagramData {
                    flow_id,
                    datagram_id,
                    ttl_ms,
                    data_len,
                },
                ordering,
            )
        }
        FrameKind::IpPacket => {
            let tunnel_id = IpTunnelId(reader.get_u64()?);
            let packet_id = IpPacketId(reader.get_u64()?);
            let data_len = reader.get_u32()? as usize;
            let ordering = validate_len(data_len)?;
            if data_len == 0 {
                return Err(CodecError::InvalidIpPacket);
            }
            (
                DecodedPayloadPrefix::IpPacket {
                    tunnel_id,
                    packet_id,
                    data_len,
                },
                ordering,
            )
        }
        FrameKind::PathProofData => {
            let path_id = PathId(reader.get_u16()?);
            let proof_id = reader.get_u64()?;
            let data_len = reader.get_u32()? as usize;
            let ordering = validate_len(data_len)?;
            (
                DecodedPayloadPrefix::PathProofData {
                    path_id,
                    proof_id,
                    data_len,
                },
                ordering,
            )
        }
        FrameKind::PathCapacityData => {
            let path_id = PathId(reader.get_u16()?);
            let measurement_id = reader.get_u64()?;
            let data_len = reader.get_u32()? as usize;
            let ordering = validate_len(data_len)?;
            (
                DecodedPayloadPrefix::PathCapacityData {
                    path_id,
                    measurement_id,
                    data_len,
                },
                ordering,
            )
        }
        _ => unreachable!("matched data payload frame kind"),
    };
    if ordering == std::cmp::Ordering::Less {
        return Err(CodecError::TrailingBytes);
    }
    Ok(decoded)
}

pub fn decode_payload_len_from_header(
    header: &[u8],
    limits: CodecLimits,
) -> Result<usize, CodecError> {
    decode_frame_header(header, limits).map(DecodedFrameHeader::payload_len)
}

fn encode_payload(
    frame: &Frame,
    limits: CodecLimits,
    out: &mut Vec<u8>,
) -> Result<FrameKind, CodecError> {
    match frame {
        Frame::SessionHello { session_id } => {
            put_u64(out, session_id.0);
            Ok(FrameKind::SessionHello)
        }
        Frame::SessionAuth {
            session_id,
            credential_id,
            nonce,
            issued_at_unix_secs,
            auth_tag,
        } => {
            put_u64(out, session_id.0);
            encode_credential_id(out, credential_id)?;
            encode_nonce(out, *nonce);
            put_u64(out, *issued_at_unix_secs);
            encode_auth_tag(out, *auth_tag);
            Ok(FrameKind::SessionAuth)
        }
        Frame::SessionReady => Ok(FrameKind::SessionReady),
        Frame::SessionClose { reason } => {
            put_u8(out, close_reason_to_u8(*reason));
            Ok(FrameKind::SessionClose)
        }
        Frame::PathJoin {
            session_id,
            credential_id,
            path_id,
            configured_slot,
            underlay,
            nonce,
            issued_at_unix_secs,
            auth_tag,
        } => {
            put_u64(out, session_id.0);
            encode_credential_id(out, credential_id)?;
            put_u16(out, path_id.0);
            put_u16(out, configured_slot.0);
            put_u8(out, underlay_to_u8(*underlay));
            encode_nonce(out, *nonce);
            put_u64(out, *issued_at_unix_secs);
            encode_auth_tag(out, *auth_tag);
            Ok(FrameKind::PathJoin)
        }
        Frame::PathStatus {
            path_id,
            sequence,
            usage,
        } => {
            put_u16(out, path_id.0);
            put_u64(out, *sequence);
            put_u8(out, path_usage_to_u8(*usage));
            Ok(FrameKind::PathStatus)
        }
        Frame::PathDrain { path_id } => {
            put_u16(out, path_id.0);
            Ok(FrameKind::PathDrain)
        }
        Frame::PathClose { path_id, reason } => {
            put_u16(out, path_id.0);
            put_u8(out, close_reason_to_u8(*reason));
            Ok(FrameKind::PathClose)
        }
        Frame::PathProofData {
            path_id,
            proof_id,
            payload,
        } => {
            encode_payload_bytes_len(payload.len(), limits)?;
            put_u16(out, path_id.0);
            put_u64(out, *proof_id);
            put_u32(out, payload.len() as u32);
            out.extend_from_slice(payload);
            Ok(FrameKind::PathProofData)
        }
        Frame::PathProofAck {
            path_id,
            proof_id,
            payload_bytes,
        } => {
            put_u16(out, path_id.0);
            put_u64(out, *proof_id);
            put_u32(out, *payload_bytes);
            Ok(FrameKind::PathProofAck)
        }
        Frame::PathCapacityData {
            path_id,
            measurement_id,
            payload,
        } => {
            encode_payload_bytes_len(payload.len(), limits)?;
            put_u16(out, path_id.0);
            put_u64(out, *measurement_id);
            put_u32(out, payload.len() as u32);
            out.extend_from_slice(payload);
            Ok(FrameKind::PathCapacityData)
        }
        Frame::PathCapacityFinish {
            path_id,
            measurement_id,
            payload_bytes,
        } => {
            put_u16(out, path_id.0);
            put_u64(out, *measurement_id);
            put_u64(out, *payload_bytes);
            Ok(FrameKind::PathCapacityFinish)
        }
        Frame::PathCapacityReceipt {
            path_id,
            measurement_id,
            received_payload_bytes,
        } => {
            put_u16(out, path_id.0);
            put_u64(out, *measurement_id);
            put_u64(out, *received_payload_bytes);
            Ok(FrameKind::PathCapacityReceipt)
        }
        Frame::OpenStream {
            stream_id,
            target,
            demand,
            return_plan,
        } => {
            put_u64(out, stream_id.0);
            encode_target(out, target, limits)?;
            encode_stream_demand_hint(out, *demand);
            put_u64(out, return_plan.trigger_bytes);
            put_u8(out, return_plan.candidate_total);
            put_u8(out, path_usage_to_u8(return_plan.candidate_tier));
            put_u8(out, stream_attachment_phase_to_u8(return_plan.phase));
            put_u8(out, return_plan.candidate_ordinal);
            Ok(FrameKind::OpenStream)
        }
        Frame::OpenStreamRepair {
            stream_id,
            parent_request_id,
        } => {
            put_u64(out, stream_id.0);
            put_u64(out, *parent_request_id);
            Ok(FrameKind::OpenStreamRepair)
        }
        Frame::StreamReturnPlanFinal {
            stream_id,
            retained_ordinals,
        } => {
            validate_path_count(retained_ordinals.len(), limits)?;
            let retained_count =
                u8::try_from(retained_ordinals.len()).map_err(|_| CodecError::LengthOverflow)?;
            put_u64(out, stream_id.0);
            put_u8(out, retained_count);
            out.extend_from_slice(retained_ordinals);
            Ok(FrameKind::StreamReturnPlanFinal)
        }
        Frame::StreamData {
            stream_id,
            offset,
            payload,
        } => {
            let prefix = encode_stream_data_prefix(*stream_id, *offset, payload.len(), limits)?;
            out.extend_from_slice(&prefix[FRAME_HEADER_LEN..]);
            out.extend_from_slice(payload);
            Ok(FrameKind::StreamData)
        }
        Frame::StreamAck {
            stream_id,
            scope_start,
            ranges,
        } => {
            if ranges.len() > limits.max_ack_ranges {
                return Err(CodecError::TooManyAckRanges {
                    actual: ranges.len(),
                    limit: limits.max_ack_ranges,
                });
            }
            if ranges.len() > u16::MAX as usize {
                return Err(CodecError::LengthOverflow);
            }
            validate_ack_scope(*scope_start, ranges)?;
            put_u64(out, stream_id.0);
            let packed = packed_ack_ranges_len(ranges).is_some_and(|len| len < ranges.len() * 16);
            put_u8(
                out,
                u8::from(scope_start.is_some()) | (u8::from(packed) << 1),
            );
            put_u16(out, ranges.len() as u16);
            if let Some(scope_start) = scope_start {
                put_ack_varint(out, *scope_start);
            }
            let mut previous_end = 0;
            for range in ranges {
                if range.is_empty() {
                    return Err(CodecError::InvalidRange);
                }
                if packed {
                    put_ack_varint(out, range.start - previous_end);
                    put_ack_varint(out, range.end - range.start);
                    previous_end = range.end;
                } else {
                    put_u64(out, range.start);
                    put_u64(out, range.end);
                }
            }
            Ok(FrameKind::StreamAck)
        }
        Frame::StreamRequalifyData {
            stream_id,
            probe_id,
            offset,
            payload,
        } => {
            encode_payload_bytes_len(payload.len(), limits)?;
            if *probe_id == 0 || payload.is_empty() {
                return Err(CodecError::InvalidRange);
            }
            validate_stream_data_extent(*offset, payload.len())?;
            put_u64(out, stream_id.0);
            put_u64(out, *probe_id);
            put_u64(out, *offset);
            put_u32(out, payload.len() as u32);
            out.extend_from_slice(payload);
            Ok(FrameKind::StreamRequalifyData)
        }
        Frame::StreamRequalifyAck {
            stream_id,
            probe_id,
            offset,
            payload_bytes,
        } => {
            if *probe_id == 0 || *payload_bytes == 0 {
                return Err(CodecError::InvalidRange);
            }
            validate_stream_data_extent(*offset, *payload_bytes as usize)?;
            put_u64(out, stream_id.0);
            put_u64(out, *probe_id);
            put_u64(out, *offset);
            put_u32(out, *payload_bytes);
            Ok(FrameKind::StreamRequalifyAck)
        }
        Frame::StreamMaxData {
            stream_id,
            max_offset,
        } => {
            put_u64(out, stream_id.0);
            put_u64(out, *max_offset);
            Ok(FrameKind::StreamMaxData)
        }
        Frame::StreamFeedbackProbe {
            stream_id,
            token,
            max_offset,
        } => {
            put_u64(out, stream_id.0);
            put_u64(out, *token);
            put_u64(out, *max_offset);
            Ok(FrameKind::StreamFeedbackProbe)
        }
        Frame::StreamFeedbackReceipt { stream_id, token } => {
            put_u64(out, stream_id.0);
            put_u64(out, *token);
            Ok(FrameKind::StreamFeedbackReceipt)
        }
        Frame::StreamFin {
            stream_id,
            final_offset,
        } => {
            put_u64(out, stream_id.0);
            put_u64(out, *final_offset);
            Ok(FrameKind::StreamFin)
        }
        Frame::StreamDetach { stream_id } => {
            put_u64(out, stream_id.0);
            Ok(FrameKind::StreamDetach)
        }
        Frame::StreamReset { stream_id, reason } => {
            put_u64(out, stream_id.0);
            put_u8(out, reset_reason_to_u8(*reason));
            Ok(FrameKind::StreamReset)
        }
        Frame::OpenDatagramFlow { flow_id, target } => {
            put_u64(out, flow_id.0);
            encode_target(out, target, limits)?;
            Ok(FrameKind::OpenDatagramFlow)
        }
        Frame::DatagramData {
            flow_id,
            datagram_id,
            ttl_ms,
            payload,
        } => {
            encode_payload_bytes_len(payload.len(), limits)?;
            put_u64(out, flow_id.0);
            put_u64(out, datagram_id.0);
            put_u32(out, *ttl_ms);
            put_u32(out, payload.len() as u32);
            out.extend_from_slice(payload);
            Ok(FrameKind::DatagramData)
        }
        Frame::DatagramClose { flow_id } => {
            put_u64(out, flow_id.0);
            Ok(FrameKind::DatagramClose)
        }
        Frame::DatagramFeedback { flow_id, received } => {
            put_u64(out, flow_id.0);
            encode_offset_ranges(out, received, limits)?;
            Ok(FrameKind::DatagramFeedback)
        }
        Frame::PathMetrics { metrics } => {
            encode_path_metrics(out, *metrics);
            Ok(FrameKind::PathMetrics)
        }
        Frame::PeerStatusRequest { request_id } => {
            put_u64(out, *request_id);
            Ok(FrameKind::PeerStatusRequest)
        }
        Frame::PeerStatusResponse {
            request_id,
            code,
            paths,
        } => {
            validate_path_count(paths.len(), limits)?;
            let path_count = u16::try_from(paths.len()).map_err(|_| CodecError::LengthOverflow)?;
            validate_peer_status_path_count(*code, usize::from(path_count))?;
            put_u64(out, *request_id);
            put_u8(out, peer_status_code_to_u8(*code));
            put_u16(out, path_count);
            for path in paths {
                put_u8(out, peer_path_state_to_u8(path.state));
                put_u8(out, path_usage_to_u8(path.usage));
                encode_path_metrics(out, path.metrics);
                encode_native_delivery(out, path.native_delivery);
            }
            Ok(FrameKind::PeerStatusResponse)
        }
        Frame::OpenIpTunnel { tunnel_id } => {
            put_u64(out, tunnel_id.0);
            Ok(FrameKind::OpenIpTunnel)
        }
        Frame::IpTunnelReady {
            tunnel_id,
            mtu,
            addresses,
        } => {
            if *mtu < 576 || addresses.is_empty() || addresses.len() > 2 {
                return Err(CodecError::InvalidIpTunnel);
            }
            put_u64(out, tunnel_id.0);
            put_u16(out, *mtu);
            put_u8(out, addresses.len() as u8);
            let mut seen_v4 = false;
            let mut seen_v6 = false;
            for address in addresses {
                match address {
                    IpAddr::V4(address) if !seen_v4 => {
                        seen_v4 = true;
                        put_u8(out, 4);
                        out.extend_from_slice(&address.octets());
                    }
                    IpAddr::V6(address) if !seen_v6 => {
                        seen_v6 = true;
                        put_u8(out, 6);
                        out.extend_from_slice(&address.octets());
                    }
                    _ => return Err(CodecError::InvalidIpTunnel),
                }
            }
            if seen_v6 && *mtu < 1280 {
                return Err(CodecError::InvalidIpTunnel);
            }
            Ok(FrameKind::IpTunnelReady)
        }
        Frame::IpPacket {
            tunnel_id,
            packet_id,
            payload,
        } => {
            encode_payload_bytes_len(payload.len(), limits)?;
            if payload.is_empty() {
                return Err(CodecError::InvalidIpPacket);
            }
            put_u64(out, tunnel_id.0);
            put_u64(out, packet_id.0);
            put_u32(out, payload.len() as u32);
            out.extend_from_slice(payload);
            Ok(FrameKind::IpPacket)
        }
        Frame::IpTunnelClose { tunnel_id, reason } => {
            put_u64(out, tunnel_id.0);
            put_u8(out, close_reason_to_u8(*reason));
            Ok(FrameKind::IpTunnelClose)
        }
        Frame::Ping { nonce } => {
            put_u64(out, *nonce);
            Ok(FrameKind::Ping)
        }
        Frame::Pong { nonce } => {
            put_u64(out, *nonce);
            Ok(FrameKind::Pong)
        }
    }
}

fn decode_payload(
    kind: FrameKind,
    limits: CodecLimits,
    reader: &mut Reader<'_>,
) -> Result<Frame, CodecError> {
    match kind {
        FrameKind::SessionHello => Ok(Frame::SessionHello {
            session_id: SessionId(reader.get_u64()?),
        }),
        FrameKind::SessionAuth => Ok(Frame::SessionAuth {
            session_id: SessionId(reader.get_u64()?),
            credential_id: decode_credential_id(reader)?,
            nonce: decode_nonce(reader)?,
            issued_at_unix_secs: reader.get_u64()?,
            auth_tag: decode_auth_tag(reader)?,
        }),
        FrameKind::SessionReady => Ok(Frame::SessionReady),
        FrameKind::SessionClose => Ok(Frame::SessionClose {
            reason: close_reason_from_u8(reader.get_u8()?)?,
        }),
        FrameKind::PathJoin => Ok(Frame::PathJoin {
            session_id: SessionId(reader.get_u64()?),
            credential_id: decode_credential_id(reader)?,
            path_id: PathId(reader.get_u16()?),
            configured_slot: ConfiguredMemberSlot(reader.get_u16()?),
            underlay: underlay_from_u8(reader.get_u8()?)?,
            nonce: decode_nonce(reader)?,
            issued_at_unix_secs: reader.get_u64()?,
            auth_tag: decode_auth_tag(reader)?,
        }),
        FrameKind::PathStatus => Ok(Frame::PathStatus {
            path_id: PathId(reader.get_u16()?),
            sequence: reader.get_u64()?,
            usage: path_usage_from_u8(reader.get_u8()?)?,
        }),
        FrameKind::PathDrain => Ok(Frame::PathDrain {
            path_id: PathId(reader.get_u16()?),
        }),
        FrameKind::PathClose => Ok(Frame::PathClose {
            path_id: PathId(reader.get_u16()?),
            reason: close_reason_from_u8(reader.get_u8()?)?,
        }),
        FrameKind::PathProofData => {
            let path_id = PathId(reader.get_u16()?);
            let proof_id = reader.get_u64()?;
            let payload = reader.get_bytes_u32(limits.max_payload_bytes)?;
            Ok(Frame::PathProofData {
                path_id,
                proof_id,
                payload,
            })
        }
        FrameKind::PathProofAck => Ok(Frame::PathProofAck {
            path_id: PathId(reader.get_u16()?),
            proof_id: reader.get_u64()?,
            payload_bytes: reader.get_u32()?,
        }),
        FrameKind::PathCapacityData => {
            let path_id = PathId(reader.get_u16()?);
            let measurement_id = reader.get_u64()?;
            let payload = reader.get_bytes_u32(limits.max_payload_bytes)?;
            Ok(Frame::PathCapacityData {
                path_id,
                measurement_id,
                payload,
            })
        }
        FrameKind::PathCapacityFinish => Ok(Frame::PathCapacityFinish {
            path_id: PathId(reader.get_u16()?),
            measurement_id: reader.get_u64()?,
            payload_bytes: reader.get_u64()?,
        }),
        FrameKind::PathCapacityReceipt => Ok(Frame::PathCapacityReceipt {
            path_id: PathId(reader.get_u16()?),
            measurement_id: reader.get_u64()?,
            received_payload_bytes: reader.get_u64()?,
        }),
        FrameKind::OpenStream => Ok(Frame::OpenStream {
            stream_id: StreamId(reader.get_u64()?),
            target: decode_target(reader, limits)?,
            demand: decode_stream_demand_hint(reader)?,
            return_plan: StreamReturnPlan {
                trigger_bytes: reader.get_u64()?,
                candidate_total: reader.get_u8()?,
                candidate_tier: path_usage_from_u8(reader.get_u8()?)?,
                phase: stream_attachment_phase_from_u8(reader.get_u8()?)?,
                candidate_ordinal: reader.get_u8()?,
            },
        }),
        FrameKind::OpenStreamRepair => Ok(Frame::OpenStreamRepair {
            stream_id: StreamId(reader.get_u64()?),
            parent_request_id: reader.get_u64()?,
        }),
        FrameKind::StreamReturnPlanFinal => {
            let stream_id = StreamId(reader.get_u64()?);
            let retained_count = usize::from(reader.get_u8()?);
            validate_path_count(retained_count, limits)?;
            let retained_ordinals = reader.get_exact(retained_count)?.to_vec();
            Ok(Frame::StreamReturnPlanFinal {
                stream_id,
                retained_ordinals,
            })
        }
        FrameKind::StreamData => {
            let stream_id = StreamId(reader.get_u64()?);
            let offset = reader.get_u64()?;
            let payload = reader.get_bytes_u32(limits.max_payload_bytes)?;
            validate_stream_data_extent(offset, payload.len())?;
            Ok(Frame::StreamData {
                stream_id,
                offset,
                payload,
            })
        }
        FrameKind::StreamAck => decode_ack_payload(reader, limits),
        FrameKind::StreamRequalifyData => {
            let stream_id = StreamId(reader.get_u64()?);
            let probe_id = reader.get_u64()?;
            let offset = reader.get_u64()?;
            let payload = reader.get_bytes_u32(limits.max_payload_bytes)?;
            if probe_id == 0 || payload.is_empty() {
                return Err(CodecError::InvalidRange);
            }
            validate_stream_data_extent(offset, payload.len())?;
            Ok(Frame::StreamRequalifyData {
                stream_id,
                probe_id,
                offset,
                payload,
            })
        }
        FrameKind::StreamRequalifyAck => {
            let stream_id = StreamId(reader.get_u64()?);
            let probe_id = reader.get_u64()?;
            let offset = reader.get_u64()?;
            let payload_bytes = reader.get_u32()?;
            if probe_id == 0 || payload_bytes == 0 {
                return Err(CodecError::InvalidRange);
            }
            validate_stream_data_extent(offset, payload_bytes as usize)?;
            Ok(Frame::StreamRequalifyAck {
                stream_id,
                probe_id,
                offset,
                payload_bytes,
            })
        }
        FrameKind::StreamMaxData => Ok(Frame::StreamMaxData {
            stream_id: StreamId(reader.get_u64()?),
            max_offset: reader.get_u64()?,
        }),
        FrameKind::StreamFeedbackProbe => Ok(Frame::StreamFeedbackProbe {
            stream_id: StreamId(reader.get_u64()?),
            token: reader.get_u64()?,
            max_offset: reader.get_u64()?,
        }),
        FrameKind::StreamFeedbackReceipt => Ok(Frame::StreamFeedbackReceipt {
            stream_id: StreamId(reader.get_u64()?),
            token: reader.get_u64()?,
        }),
        FrameKind::StreamFin => Ok(Frame::StreamFin {
            stream_id: StreamId(reader.get_u64()?),
            final_offset: reader.get_u64()?,
        }),
        FrameKind::StreamDetach => Ok(Frame::StreamDetach {
            stream_id: StreamId(reader.get_u64()?),
        }),
        FrameKind::StreamReset => Ok(Frame::StreamReset {
            stream_id: StreamId(reader.get_u64()?),
            reason: reset_reason_from_u8(reader.get_u8()?)?,
        }),
        FrameKind::OpenDatagramFlow => Ok(Frame::OpenDatagramFlow {
            flow_id: DatagramFlowId(reader.get_u64()?),
            target: decode_target(reader, limits)?,
        }),
        FrameKind::DatagramData => {
            let flow_id = DatagramFlowId(reader.get_u64()?);
            let datagram_id = DatagramId(reader.get_u64()?);
            let ttl_ms = reader.get_u32()?;
            let payload = reader.get_bytes_u32(limits.max_payload_bytes)?;
            Ok(Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            })
        }
        FrameKind::DatagramClose => Ok(Frame::DatagramClose {
            flow_id: DatagramFlowId(reader.get_u64()?),
        }),
        FrameKind::DatagramFeedback => Ok(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(reader.get_u64()?),
            received: decode_offset_ranges(reader, limits)?,
        }),
        FrameKind::PathMetrics => Ok(Frame::PathMetrics {
            metrics: decode_path_metrics(reader)?,
        }),
        FrameKind::PeerStatusRequest => Ok(Frame::PeerStatusRequest {
            request_id: reader.get_u64()?,
        }),
        FrameKind::PeerStatusResponse => {
            let request_id = reader.get_u64()?;
            let code = peer_status_code_from_u8(reader.get_u8()?)?;
            let path_count = reader.get_u16()? as usize;
            validate_path_count(path_count, limits)?;
            validate_peer_status_path_count(code, path_count)?;
            let required_path_bytes = path_count
                .checked_mul(PEER_PATH_STATUS_ENCODED_LEN)
                .ok_or(CodecError::LengthOverflow)?;
            if required_path_bytes > reader.remaining() {
                return Err(CodecError::UnexpectedEof);
            }
            let mut paths = Vec::with_capacity(path_count);
            for _ in 0..path_count {
                paths.push(PeerPathStatus {
                    state: peer_path_state_from_u8(reader.get_u8()?)?,
                    usage: path_usage_from_u8(reader.get_u8()?)?,
                    metrics: decode_path_metrics(reader)?,
                    native_delivery: decode_native_delivery(reader)?,
                });
            }
            Ok(Frame::PeerStatusResponse {
                request_id,
                code,
                paths,
            })
        }
        FrameKind::OpenIpTunnel => Ok(Frame::OpenIpTunnel {
            tunnel_id: IpTunnelId(reader.get_u64()?),
        }),
        FrameKind::IpTunnelReady => {
            let tunnel_id = IpTunnelId(reader.get_u64()?);
            let mtu = reader.get_u16()?;
            if mtu < 576 {
                return Err(CodecError::InvalidIpTunnel);
            }
            let address_count = reader.get_u8()? as usize;
            if address_count > 2 {
                return Err(CodecError::InvalidIpTunnel);
            }
            let mut addresses = Vec::with_capacity(address_count);
            let mut seen_v4 = false;
            let mut seen_v6 = false;
            for _ in 0..address_count {
                let address = match reader.get_u8()? {
                    4 if !seen_v4 => {
                        seen_v4 = true;
                        IpAddr::V4(Ipv4Addr::from(reader.get_array::<4>()?))
                    }
                    6 if !seen_v6 => {
                        seen_v6 = true;
                        IpAddr::V6(Ipv6Addr::from(reader.get_array::<16>()?))
                    }
                    _ => return Err(CodecError::InvalidIpTunnel),
                };
                addresses.push(address);
            }
            if addresses.is_empty() || (seen_v6 && mtu < 1280) {
                return Err(CodecError::InvalidIpTunnel);
            }
            Ok(Frame::IpTunnelReady {
                tunnel_id,
                mtu,
                addresses,
            })
        }
        FrameKind::IpPacket => {
            let tunnel_id = IpTunnelId(reader.get_u64()?);
            let packet_id = IpPacketId(reader.get_u64()?);
            let payload = reader.get_bytes_u32(limits.max_payload_bytes)?;
            if payload.is_empty() {
                return Err(CodecError::InvalidIpPacket);
            }
            Ok(Frame::IpPacket {
                tunnel_id,
                packet_id,
                payload,
            })
        }
        FrameKind::IpTunnelClose => Ok(Frame::IpTunnelClose {
            tunnel_id: IpTunnelId(reader.get_u64()?),
            reason: close_reason_from_u8(reader.get_u8()?)?,
        }),
        FrameKind::Ping => Ok(Frame::Ping {
            nonce: reader.get_u64()?,
        }),
        FrameKind::Pong => Ok(Frame::Pong {
            nonce: reader.get_u64()?,
        }),
    }
}

fn encode_target(
    out: &mut Vec<u8>,
    target: &TargetAddr,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    match target {
        TargetAddr::Domain { host, port } => {
            encode_host(out, 1, host, *port, limits)?;
        }
        TargetAddr::Ip(addr) => {
            encode_socket_addr(out, addr)?;
        }
    }
    Ok(())
}

fn decode_ack_payload(reader: &mut Reader<'_>, limits: CodecLimits) -> Result<Frame, CodecError> {
    let stream_id = StreamId(reader.get_u64()?);
    let flags = reader.get_u8()?;
    let scoped = flags & 1 != 0;
    if flags & !3 != 0 {
        return Err(CodecError::InvalidEnum);
    }
    let packed = flags & 2 != 0;
    let range_count = reader.get_u16()? as usize;
    if range_count > limits.max_ack_ranges {
        return Err(CodecError::TooManyAckRanges {
            actual: range_count,
            limit: limits.max_ack_ranges,
        });
    }
    let scope_start = if scoped {
        Some(reader.get_ack_varint()?)
    } else {
        None
    };
    let mut ranges = Vec::with_capacity(range_count);
    let mut previous_end: u64 = 0;
    for _ in 0..range_count {
        let (start, end) = if packed {
            let start = previous_end
                .checked_add(reader.get_ack_varint()?)
                .ok_or(CodecError::InvalidRange)?;
            let end = start
                .checked_add(reader.get_ack_varint()?)
                .ok_or(CodecError::InvalidRange)?;
            (start, end)
        } else {
            (reader.get_u64()?, reader.get_u64()?)
        };
        let Some(range) = OffsetRange::new(start, end) else {
            return Err(CodecError::InvalidRange);
        };
        ranges.push(range);
        previous_end = end;
    }
    validate_ack_scope(scope_start, &ranges)?;
    Ok(Frame::StreamAck {
        stream_id,
        scope_start,
        ranges,
    })
}

fn validate_ack_scope(scope_start: Option<u64>, ranges: &[OffsetRange]) -> Result<(), CodecError> {
    if let Some(start) = scope_start
        && !ranges.iter().any(|range| start < range.end)
    {
        return Err(CodecError::InvalidRange);
    }
    Ok(())
}

fn decode_target(reader: &mut Reader<'_>, limits: CodecLimits) -> Result<TargetAddr, CodecError> {
    match reader.get_u8()? {
        1 => {
            let host = reader.get_string_u16(limits.max_host_bytes)?;
            let port = reader.get_u16()?;
            if port == 0 {
                return Err(CodecError::InvalidPort);
            }
            Ok(TargetAddr::Domain { host, port })
        }
        2 => {
            let octets = reader.get_array::<4>()?;
            let port = reader.get_u16()?;
            if port == 0 {
                return Err(CodecError::InvalidPort);
            }
            Ok(TargetAddr::Ip(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::from(octets)),
                port,
            )))
        }
        3 => {
            let octets = reader.get_array::<16>()?;
            let port = reader.get_u16()?;
            if port == 0 {
                return Err(CodecError::InvalidPort);
            }
            Ok(TargetAddr::Ip(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::from(octets)),
                port,
            )))
        }
        _ => Err(CodecError::InvalidEnum),
    }
}

fn encode_socket_addr(out: &mut Vec<u8>, addr: &SocketAddr) -> Result<(), CodecError> {
    if addr.port() == 0 {
        return Err(CodecError::InvalidPort);
    }
    match addr {
        SocketAddr::V4(addr) => {
            put_u8(out, 2);
            out.extend_from_slice(&addr.ip().octets());
            put_u16(out, addr.port());
        }
        SocketAddr::V6(addr) => {
            put_u8(out, 3);
            out.extend_from_slice(&addr.ip().octets());
            put_u16(out, addr.port());
        }
    }
    Ok(())
}

fn encode_host(
    out: &mut Vec<u8>,
    kind: u8,
    host: &str,
    port: u16,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    if host.len() > limits.max_host_bytes {
        return Err(CodecError::HostTooLong {
            actual: host.len(),
            limit: limits.max_host_bytes,
        });
    }
    if host.len() > u16::MAX as usize {
        return Err(CodecError::LengthOverflow);
    }
    if port == 0 {
        return Err(CodecError::InvalidPort);
    }
    put_u8(out, kind);
    put_u16(out, host.len() as u16);
    out.extend_from_slice(host.as_bytes());
    put_u16(out, port);
    Ok(())
}

fn encode_credential_id(out: &mut Vec<u8>, credential_id: &str) -> Result<(), CodecError> {
    if !credential_id_is_canonical(credential_id) {
        return Err(CodecError::InvalidCredentialId);
    }
    put_u8(
        out,
        u8::try_from(credential_id.len()).map_err(|_| CodecError::LengthOverflow)?,
    );
    out.extend_from_slice(credential_id.as_bytes());
    Ok(())
}

fn decode_credential_id(reader: &mut Reader<'_>) -> Result<String, CodecError> {
    let length = reader.get_u8()? as usize;
    if length > MAX_CREDENTIAL_ID_BYTES {
        return Err(CodecError::InvalidCredentialId);
    }
    let value = std::str::from_utf8(reader.get_exact(length)?)
        .map_err(|_| CodecError::InvalidUtf8)?
        .to_owned();
    if !credential_id_is_canonical(&value) {
        return Err(CodecError::InvalidCredentialId);
    }
    Ok(value)
}

fn credential_id_is_canonical(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_CREDENTIAL_ID_BYTES {
        return false;
    }
    let mut bytes = value.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

fn encode_nonce(out: &mut Vec<u8>, nonce: AuthNonce) {
    out.extend_from_slice(&nonce.0);
}

fn decode_nonce(reader: &mut Reader<'_>) -> Result<AuthNonce, CodecError> {
    Ok(AuthNonce(reader.get_array::<16>()?))
}

fn encode_auth_tag(out: &mut Vec<u8>, tag: AuthTag) {
    out.extend_from_slice(&tag.0);
}

fn decode_auth_tag(reader: &mut Reader<'_>) -> Result<AuthTag, CodecError> {
    Ok(AuthTag(reader.get_array::<32>()?))
}

fn encode_path_metrics(out: &mut Vec<u8>, metrics: PathMetrics) {
    put_u16(out, metrics.path_id.0);
    put_u8(out, underlay_to_u8(metrics.underlay));
    put_u8(out, path_metric_direction_to_u8(metrics.direction));
    put_u64(out, metrics.metric_epoch);
    put_u32(out, metrics.metric_age_us);
    put_u64(
        out,
        metrics
            .rate_valid_for_us
            .min(PATH_METRICS_MAX_RATE_VALID_FOR_US),
    );
    put_u8(out, u8::from(metrics.rate_observed));
    put_u32(out, metrics.srtt_us);
    put_u32(out, metrics.rttvar_us);
    put_u32(out, metrics.jitter_us);
    put_u64(out, metrics.delivery_rate_bps);
    put_u64(out, metrics.pacing_rate_bps);
    put_u8(out, u8::from(metrics.pacing_rate_observed));
    put_u32(out, metrics.loss_ppm);
    put_u32(out, metrics.ecn_ppm);
    put_u8(out, u8::from(metrics.loss_observed));
    put_u8(out, u8::from(metrics.ecn_observed));
    put_u8(out, u8::from(metrics.bytes_in_flight_observed));
    put_u8(out, u8::from(metrics.queue_observed));
    put_u64(out, metrics.bytes_in_flight);
    put_u64(out, metrics.queue_bytes);
    put_u64(out, metrics.inflight_limit_bytes);
    put_u64(out, metrics.inflight_hi_bytes);
    put_u32(out, metrics.confidence_ppm);
    put_u8(out, u8::from(metrics.app_limited));
    put_u8(out, u8::from(metrics.has_ack_derived_data_sample));
    put_u32(out, metrics.data_sample_count);
    put_u64(out, metrics.data_sample_bytes);
    put_u8(out, metrics.approximate_metrics);
}

fn encode_native_delivery(out: &mut Vec<u8>, sample: Option<NativeDeliverySnapshot>) {
    // Zero direction is canonical absence; both real directions preserve a
    // measured zero byte count. Fixed width retains pre-allocation bounds.
    put_u8(
        out,
        sample.map_or(0, |sample| path_metric_direction_to_u8(sample.direction)),
    );
    put_u64(out, sample.map_or(0, |sample| sample.epoch));
    put_u64(out, sample.map_or(0, |sample| sample.sampled_at_us));
    put_u64(out, sample.map_or(0, |sample| sample.acked_bytes));
}

fn decode_native_delivery(
    reader: &mut Reader<'_>,
) -> Result<Option<NativeDeliverySnapshot>, CodecError> {
    let direction = reader.get_u8()?;
    let epoch = reader.get_u64()?;
    let sampled_at_us = reader.get_u64()?;
    let acked_bytes = reader.get_u64()?;
    if direction == 0 {
        return if epoch == 0 && sampled_at_us == 0 && acked_bytes == 0 {
            Ok(None)
        } else {
            Err(CodecError::InvalidPathMetrics)
        };
    }
    Ok(Some(NativeDeliverySnapshot {
        epoch,
        sampled_at_us,
        acked_bytes,
        direction: path_metric_direction_from_u8(direction)?,
    }))
}

fn decode_path_metrics(reader: &mut Reader<'_>) -> Result<PathMetrics, CodecError> {
    let metrics = PathMetrics {
        path_id: PathId(reader.get_u16()?),
        underlay: underlay_from_u8(reader.get_u8()?)?,
        direction: path_metric_direction_from_u8(reader.get_u8()?)?,
        metric_epoch: reader.get_u64()?,
        metric_age_us: reader.get_u32()?,
        rate_valid_for_us: reader.get_u64()?,
        rate_observed: decode_bool(reader.get_u8()?)?,
        srtt_us: reader.get_u32()?,
        rttvar_us: reader.get_u32()?,
        jitter_us: reader.get_u32()?,
        delivery_rate_bps: reader.get_u64()?,
        pacing_rate_bps: reader.get_u64()?,
        pacing_rate_observed: decode_bool(reader.get_u8()?)?,
        loss_ppm: reader.get_u32()?,
        ecn_ppm: reader.get_u32()?,
        loss_observed: decode_bool(reader.get_u8()?)?,
        ecn_observed: decode_bool(reader.get_u8()?)?,
        bytes_in_flight_observed: decode_bool(reader.get_u8()?)?,
        queue_observed: decode_bool(reader.get_u8()?)?,
        bytes_in_flight: reader.get_u64()?,
        queue_bytes: reader.get_u64()?,
        inflight_limit_bytes: reader.get_u64()?,
        inflight_hi_bytes: reader.get_u64()?,
        confidence_ppm: reader.get_u32()?,
        app_limited: decode_bool(reader.get_u8()?)?,
        has_ack_derived_data_sample: decode_bool(reader.get_u8()?)?,
        data_sample_count: reader.get_u32()?,
        data_sample_bytes: reader.get_u64()?,
        approximate_metrics: reader.get_u8()?,
    };
    if metrics.rate_valid_for_us > PATH_METRICS_MAX_RATE_VALID_FOR_US
        || (!metrics.rate_observed && metrics.rate_valid_for_us != 0)
        || (metrics.pacing_rate_observed && !metrics.rate_observed)
        || (metrics.approximate_metrics & !PATH_METRIC_APPROXIMATE_MASK) != 0
    {
        return Err(CodecError::InvalidPathMetrics);
    }
    Ok(metrics)
}

fn encode_offset_ranges(
    out: &mut Vec<u8>,
    ranges: &[OffsetRange],
    limits: CodecLimits,
) -> Result<(), CodecError> {
    if ranges.len() > limits.max_ack_ranges {
        return Err(CodecError::TooManyAckRanges {
            actual: ranges.len(),
            limit: limits.max_ack_ranges,
        });
    }
    if ranges.len() > u16::MAX as usize {
        return Err(CodecError::LengthOverflow);
    }
    put_u16(out, ranges.len() as u16);
    for range in ranges {
        if range.is_empty() {
            return Err(CodecError::InvalidRange);
        }
        put_u64(out, range.start);
        put_u64(out, range.end);
    }
    Ok(())
}

fn encode_stream_demand_hint(out: &mut Vec<u8>, demand: StreamDemandHint) {
    put_u8(
        out,
        match demand {
            StreamDemandHint::Latency => 1,
            StreamDemandHint::Throughput => 2,
            StreamDemandHint::Realtime => 3,
        },
    );
}

fn validate_stream_data_extent(offset: u64, payload_len: usize) -> Result<(), CodecError> {
    let payload_len = u64::try_from(payload_len).map_err(|_| CodecError::LengthOverflow)?;
    offset
        .checked_add(payload_len)
        .ok_or(CodecError::LengthOverflow)?;
    Ok(())
}

fn decode_stream_demand_hint(reader: &mut Reader<'_>) -> Result<StreamDemandHint, CodecError> {
    match reader.get_u8()? {
        1 => Ok(StreamDemandHint::Latency),
        2 => Ok(StreamDemandHint::Throughput),
        3 => Ok(StreamDemandHint::Realtime),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn decode_offset_ranges(
    reader: &mut Reader<'_>,
    limits: CodecLimits,
) -> Result<Vec<OffsetRange>, CodecError> {
    let range_count = reader.get_u16()? as usize;
    if range_count > limits.max_ack_ranges {
        return Err(CodecError::TooManyAckRanges {
            actual: range_count,
            limit: limits.max_ack_ranges,
        });
    }
    let mut ranges = Vec::with_capacity(range_count);
    for _ in 0..range_count {
        let start = reader.get_u64()?;
        let end = reader.get_u64()?;
        let Some(range) = OffsetRange::new(start, end) else {
            return Err(CodecError::InvalidRange);
        };
        ranges.push(range);
    }
    Ok(ranges)
}

fn validate_path_count(count: usize, limits: CodecLimits) -> Result<(), CodecError> {
    if count > limits.max_paths {
        return Err(CodecError::TooManyPaths {
            actual: count,
            limit: limits.max_paths,
        });
    }
    if count > u16::MAX as usize {
        return Err(CodecError::LengthOverflow);
    }
    Ok(())
}

fn encode_payload_bytes_len(len: usize, limits: CodecLimits) -> Result<(), CodecError> {
    if len > limits.max_payload_bytes {
        return Err(CodecError::PayloadTooLarge {
            actual: len,
            limit: limits.max_payload_bytes,
        });
    }
    if len > u32::MAX as usize {
        return Err(CodecError::LengthOverflow);
    }
    Ok(())
}

fn put_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}

fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

// Per-frame compression only: retain the exact range vector and optional scope,
// without attachment history or changing Product ACK/gap authority.
fn packed_ack_ranges_len(ranges: &[OffsetRange]) -> Option<usize> {
    let mut previous_end = 0;
    let mut len = 0;
    for range in ranges {
        if range.is_empty() {
            return None;
        }
        let gap = range.start.checked_sub(previous_end)?;
        len += ack_varint_len(gap) + ack_varint_len(range.end - range.start);
        previous_end = range.end;
    }
    Some(len)
}

fn ack_varint_len(value: u64) -> usize {
    ((64 - value.leading_zeros()).max(1).div_ceil(7)) as usize
}

fn put_ack_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
    source: Option<&'a Bytes>,
    absolute_start: usize,
}

impl<'a> Reader<'a> {
    fn with_source(source: &'a Bytes, start: usize, end: usize) -> Self {
        Self {
            bytes: &source[start..end],
            pos: 0,
            source: Some(source),
            absolute_start: start,
        }
    }

    fn from_slice(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            pos: 0,
            source: None,
            absolute_start: 0,
        }
    }

    fn finish(&self) -> Result<(), CodecError> {
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(CodecError::TrailingBytes)
        }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn get_u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.get_exact(1)?[0])
    }

    fn get_u16(&mut self) -> Result<u16, CodecError> {
        Ok(u16::from_be_bytes(
            self.get_exact(2)?.try_into().expect("slice length"),
        ))
    }

    fn get_u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_be_bytes(
            self.get_exact(4)?.try_into().expect("slice length"),
        ))
    }

    fn get_u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(
            self.get_exact(8)?.try_into().expect("slice length"),
        ))
    }

    fn get_ack_varint(&mut self) -> Result<u64, CodecError> {
        let mut value = 0;
        for shift in (0..=63).step_by(7) {
            let byte = self.get_u8()?;
            if shift == 63 && byte > 1 {
                return Err(CodecError::InvalidRange);
            }
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                if shift > 0 && byte == 0 {
                    return Err(CodecError::InvalidRange);
                }
                return Ok(value);
            }
        }
        Err(CodecError::InvalidRange)
    }

    fn get_array<const N: usize>(&mut self) -> Result<[u8; N], CodecError> {
        Ok(self.get_exact(N)?.try_into().expect("slice length"))
    }

    fn get_string_u16(&mut self, limit: usize) -> Result<String, CodecError> {
        let len = self.get_u16()? as usize;
        if len > limit {
            return Err(CodecError::HostTooLong { actual: len, limit });
        }
        let bytes = self.get_exact(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| CodecError::InvalidUtf8)
    }

    fn get_bytes_u32(&mut self, limit: usize) -> Result<Bytes, CodecError> {
        let len = self.get_u32()? as usize;
        if len > limit {
            return Err(CodecError::PayloadTooLarge { actual: len, limit });
        }
        let start = self.pos;
        let slice = self.get_exact(len)?;
        if let Some(source) = self.source {
            let absolute_start = self
                .absolute_start
                .checked_add(start)
                .ok_or(CodecError::LengthOverflow)?;
            let absolute_end = absolute_start
                .checked_add(len)
                .ok_or(CodecError::LengthOverflow)?;
            Ok(source.slice(absolute_start..absolute_end))
        } else {
            Ok(Bytes::copy_from_slice(slice))
        }
    }

    fn get_exact(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(CodecError::LengthOverflow)?;
        if end > self.bytes.len() {
            return Err(CodecError::UnexpectedEof);
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum FrameKind {
    SessionHello = 1,
    SessionReady = 2,
    SessionClose = 3,
    PathJoin = 4,
    // 5 and 6 are reserved.
    OpenStream = 7,
    StreamData = 8,
    StreamAck = 9,
    StreamMaxData = 10,
    StreamReset = 11,
    OpenDatagramFlow = 12,
    DatagramData = 13,
    DatagramClose = 14,
    // 15 is reserved; connection flow control is owned by the carrier.
    Ping = 16,
    Pong = 17,
    SessionAuth = 18,
    // 19 is reserved.
    PathStatus = 20,
    PathDrain = 21,
    PathClose = 22,
    DatagramFeedback = 23,
    PathMetrics = 24,
    // 25 and 26 are reserved.
    StreamFin = 27,
    // 28 and 29 are reserved.
    StreamDetach = 30,
    PathProofData = 31,
    PathProofAck = 32,
    PathCapacityData = 33,
    PathCapacityFinish = 34,
    PathCapacityReceipt = 35,
    PeerStatusRequest = 36,
    PeerStatusResponse = 37,
    OpenIpTunnel = 38,
    IpTunnelReady = 39,
    IpPacket = 40,
    IpTunnelClose = 41,
    StreamRequalifyData = 42,
    StreamRequalifyAck = 43,
    StreamReturnPlanFinal = 49,
    OpenStreamRepair = 50,
    StreamFeedbackProbe = 51,
    StreamFeedbackReceipt = 52,
}

impl FrameKind {
    fn from_u8(value: u8) -> Result<Self, CodecError> {
        match value {
            1 => Ok(Self::SessionHello),
            2 => Ok(Self::SessionReady),
            3 => Ok(Self::SessionClose),
            4 => Ok(Self::PathJoin),
            7 => Ok(Self::OpenStream),
            8 => Ok(Self::StreamData),
            9 => Ok(Self::StreamAck),
            10 => Ok(Self::StreamMaxData),
            11 => Ok(Self::StreamReset),
            12 => Ok(Self::OpenDatagramFlow),
            13 => Ok(Self::DatagramData),
            14 => Ok(Self::DatagramClose),
            16 => Ok(Self::Ping),
            17 => Ok(Self::Pong),
            18 => Ok(Self::SessionAuth),
            20 => Ok(Self::PathStatus),
            21 => Ok(Self::PathDrain),
            22 => Ok(Self::PathClose),
            23 => Ok(Self::DatagramFeedback),
            24 => Ok(Self::PathMetrics),
            27 => Ok(Self::StreamFin),
            30 => Ok(Self::StreamDetach),
            31 => Ok(Self::PathProofData),
            32 => Ok(Self::PathProofAck),
            33 => Ok(Self::PathCapacityData),
            34 => Ok(Self::PathCapacityFinish),
            35 => Ok(Self::PathCapacityReceipt),
            36 => Ok(Self::PeerStatusRequest),
            37 => Ok(Self::PeerStatusResponse),
            38 => Ok(Self::OpenIpTunnel),
            39 => Ok(Self::IpTunnelReady),
            40 => Ok(Self::IpPacket),
            41 => Ok(Self::IpTunnelClose),
            42 => Ok(Self::StreamRequalifyData),
            43 => Ok(Self::StreamRequalifyAck),
            49 => Ok(Self::StreamReturnPlanFinal),
            50 => Ok(Self::OpenStreamRepair),
            51 => Ok(Self::StreamFeedbackProbe),
            52 => Ok(Self::StreamFeedbackReceipt),
            _ => Err(CodecError::UnknownKind(value)),
        }
    }
}

fn underlay_to_u8(value: UnderlayProtocol) -> u8 {
    match value {
        UnderlayProtocol::Tcp => 1,
        UnderlayProtocol::Udp => 2,
    }
}

fn underlay_from_u8(value: u8) -> Result<UnderlayProtocol, CodecError> {
    match value {
        1 => Ok(UnderlayProtocol::Tcp),
        2 => Ok(UnderlayProtocol::Udp),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn path_metric_direction_to_u8(value: PathMetricDirection) -> u8 {
    match value {
        PathMetricDirection::ClientToServer => 1,
        PathMetricDirection::ServerToClient => 2,
    }
}

fn path_metric_direction_from_u8(value: u8) -> Result<PathMetricDirection, CodecError> {
    match value {
        1 => Ok(PathMetricDirection::ClientToServer),
        2 => Ok(PathMetricDirection::ServerToClient),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn decode_bool(value: u8) -> Result<bool, CodecError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn path_usage_to_u8(value: PathUsage) -> u8 {
    match value {
        PathUsage::Available => 0,
        PathUsage::Backup => 1,
    }
}

fn path_usage_from_u8(value: u8) -> Result<PathUsage, CodecError> {
    match value {
        0 => Ok(PathUsage::Available),
        1 => Ok(PathUsage::Backup),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn stream_attachment_phase_to_u8(value: StreamAttachmentPhase) -> u8 {
    match value {
        StreamAttachmentPhase::Startup => 0,
        StreamAttachmentPhase::Ordinary => 1,
        StreamAttachmentPhase::Create => 2,
    }
}

fn stream_attachment_phase_from_u8(value: u8) -> Result<StreamAttachmentPhase, CodecError> {
    match value {
        0 => Ok(StreamAttachmentPhase::Startup),
        1 => Ok(StreamAttachmentPhase::Ordinary),
        2 => Ok(StreamAttachmentPhase::Create),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn peer_status_code_to_u8(value: PeerStatusCode) -> u8 {
    match value {
        PeerStatusCode::Ok => 0,
        PeerStatusCode::Disabled => 1,
        PeerStatusCode::Unavailable => 2,
    }
}

fn peer_status_code_from_u8(value: u8) -> Result<PeerStatusCode, CodecError> {
    match value {
        0 => Ok(PeerStatusCode::Ok),
        1 => Ok(PeerStatusCode::Disabled),
        2 => Ok(PeerStatusCode::Unavailable),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn validate_peer_status_path_count(
    code: PeerStatusCode,
    path_count: usize,
) -> Result<(), CodecError> {
    if code != PeerStatusCode::Ok && path_count != 0 {
        return Err(CodecError::InvalidPeerStatus);
    }
    Ok(())
}

fn peer_path_state_to_u8(value: PeerPathState) -> u8 {
    match value {
        PeerPathState::Active => 0,
        PeerPathState::Suspect => 1,
        PeerPathState::Draining => 2,
        PeerPathState::Failed => 3,
    }
}

fn peer_path_state_from_u8(value: u8) -> Result<PeerPathState, CodecError> {
    match value {
        0 => Ok(PeerPathState::Active),
        1 => Ok(PeerPathState::Suspect),
        2 => Ok(PeerPathState::Draining),
        3 => Ok(PeerPathState::Failed),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn close_reason_to_u8(value: CloseReason) -> u8 {
    match value {
        CloseReason::Normal => 0,
        CloseReason::ProtocolError => 1,
        CloseReason::AuthenticationFailed => 2,
        CloseReason::PolicyRejected => 3,
    }
}

fn close_reason_from_u8(value: u8) -> Result<CloseReason, CodecError> {
    match value {
        0 => Ok(CloseReason::Normal),
        1 => Ok(CloseReason::ProtocolError),
        2 => Ok(CloseReason::AuthenticationFailed),
        3 => Ok(CloseReason::PolicyRejected),
        _ => Err(CodecError::InvalidEnum),
    }
}

fn reset_reason_to_u8(value: ResetReason) -> u8 {
    match value {
        ResetReason::Refused => 1,
        ResetReason::TimedOut => 2,
        ResetReason::RemoteClosed => 3,
        ResetReason::PolicyRejected => 4,
    }
}

fn reset_reason_from_u8(value: u8) -> Result<ResetReason, CodecError> {
    match value {
        1 => Ok(ResetReason::Refused),
        2 => Ok(ResetReason::TimedOut),
        3 => Ok(ResetReason::RemoteClosed),
        4 => Ok(ResetReason::PolicyRejected),
        _ => Err(CodecError::InvalidEnum),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    InvalidMagic,
    UnsupportedVersion(u8),
    UnknownKind(u8),
    UnexpectedEof,
    TrailingBytes,
    FrameTooLarge { actual: usize, limit: usize },
    PayloadTooLarge { actual: usize, limit: usize },
    HostTooLong { actual: usize, limit: usize },
    TooManyAckRanges { actual: usize, limit: usize },
    TooManyPaths { actual: usize, limit: usize },
    InvalidUtf8,
    InvalidCredentialId,
    InvalidPeerStatus,
    InvalidIpTunnel,
    InvalidIpPacket,
    InvalidPathMetrics,
    InvalidEnum,
    InvalidRange,
    InvalidPort,
    LengthOverflow,
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidMagic => write!(f, "invalid frame magic"),
            Self::UnsupportedVersion(version) => write!(f, "unsupported frame version {version}"),
            Self::UnknownKind(kind) => write!(f, "unknown frame kind {kind}"),
            Self::UnexpectedEof => write!(f, "unexpected end of frame"),
            Self::TrailingBytes => write!(f, "frame has trailing bytes"),
            Self::FrameTooLarge { actual, limit } => {
                write!(f, "frame is {actual} bytes, limit is {limit}")
            }
            Self::PayloadTooLarge { actual, limit } => {
                write!(f, "payload is {actual} bytes, limit is {limit}")
            }
            Self::HostTooLong { actual, limit } => {
                write!(f, "host is {actual} bytes, limit is {limit}")
            }
            Self::TooManyAckRanges { actual, limit } => {
                write!(f, "ACK has {actual} ranges, limit is {limit}")
            }
            Self::TooManyPaths { actual, limit } => {
                write!(f, "frame has {actual} paths, limit is {limit}")
            }
            Self::InvalidUtf8 => write!(f, "string field is not valid UTF-8"),
            Self::InvalidCredentialId => write!(f, "invalid credential ID"),
            Self::InvalidPeerStatus => write!(f, "non-OK peer status contains path entries"),
            Self::InvalidIpTunnel => write!(f, "invalid IP tunnel frame"),
            Self::InvalidIpPacket => write!(f, "invalid empty IP packet"),
            Self::InvalidPathMetrics => write!(f, "invalid path metrics"),
            Self::InvalidEnum => write!(f, "invalid enum value"),
            Self::InvalidRange => write!(f, "invalid offset range"),
            Self::InvalidPort => write!(f, "port must be in 1..=65535"),
            Self::LengthOverflow => write!(f, "frame length overflow"),
        }
    }
}

impl std::error::Error for CodecError {}

#[cfg(test)]
#[path = "tests_codec.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_ack_encoding.rs"]
mod tests_ack_encoding;
