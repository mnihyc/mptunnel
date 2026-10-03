//! Frozen pre-geometry adapter. Extracted by stage script; names/visibility only.
//! Source identity and exact-body verification are recorded in MANIFEST.json.
use super::*;

#[derive(Debug, Clone)]
pub struct ObservedNativeDatagramAdmission {
    pub admission: NativeDatagramAdmission,
    // Preserve the historical result layout and cursor-drop cost in the reference.
    #[allow(dead_code)]
    pub capacity: Option<quinn::DatagramCapacityCursor>,
}

impl ObservedNativeDatagramAdmission {
    pub(super) fn plain(admission: NativeDatagramAdmission) -> Self {
        Self {
            admission,
            capacity: None,
        }
    }
}

impl NativeDatagramSender {
    pub(super) fn cost_reference_try_send_frame_inner(
        &self,
        frame: &Frame,
        limits: CodecLimits,
        expires_at: tokio::time::Instant,
        observed: bool,
    ) -> Result<ObservedNativeDatagramAdmission, QuicCarrierError> {
        let Frame::DatagramData {
            flow_id,
            datagram_id,
            ttl_ms,
            ..
        } = frame
        else {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "only DATAGRAM_DATA may use an HTTP Datagram",
            ));
        };
        if *ttl_ms == 0 {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "expired datagram cannot be transmitted",
            ));
        }
        let Frame::DatagramData { payload, .. } = frame else {
            unreachable!("DATAGRAM_DATA checked above");
        };
        if payload.len() > limits.max_payload_bytes {
            return Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::TooLarge,
            ));
        }
        let quarter_stream_id = self.request_stream_id.checked_div(4).ok_or(
            QuicCarrierError::InvalidNativeDatagram("invalid HTTP/3 request stream ID"),
        )?;
        if !self.request_stream_id.is_multiple_of(4) {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "HTTP Datagram must reference a client request stream",
            ));
        }
        let mut quarter_stream_id_bytes = Vec::with_capacity(8);
        encode_varint(quarter_stream_id, &mut quarter_stream_id_bytes)?;
        // The observed response path derives sizing from the same captured
        // native capability. A refused pre-batch fragment geometry retains
        // this baseline rather than consuming a later MTU change.
        let sizing_capacity = observed.then(|| self.connection.datagram_capacity_cursor());
        let maximum = match sizing_capacity.as_ref() {
            Some(cursor) => cursor.max_datagram_size(),
            None => self.connection.max_datagram_size(),
        }
        .ok_or(QuicCarrierError::NativeDatagramUnavailable)?;
        let Some(fragment_payload_bytes) = maximum
            .checked_sub(quarter_stream_id_bytes.len() + NATIVE_FRAGMENT_HEADER_BYTES)
            .filter(|value| *value > 0)
        else {
            return Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::TooLarge,
                capacity: sizing_capacity,
            });
        };
        let fragment_count = payload.len().max(1).div_ceil(fragment_payload_bytes);
        if fragment_count > MAX_NATIVE_FRAGMENTS {
            return Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::TooLarge,
                capacity: sizing_capacity,
            });
        }
        let fragment_count_u16 =
            u16::try_from(fragment_count).map_err(|_| QuicCarrierError::NativeDatagramTooLarge)?;
        let total_len =
            u32::try_from(payload.len()).map_err(|_| QuicCarrierError::NativeDatagramTooLarge)?;

        let mut packets = Vec::with_capacity(fragment_count);
        for index in 0..fragment_count {
            let start = index.saturating_mul(fragment_payload_bytes);
            let end = start
                .saturating_add(fragment_payload_bytes)
                .min(payload.len());
            let mut packet = Vec::with_capacity(
                quarter_stream_id_bytes.len() + NATIVE_FRAGMENT_HEADER_BYTES + end - start,
            );
            packet.extend_from_slice(&quarter_stream_id_bytes);
            packet.push(NATIVE_DATAGRAM_VERSION);
            packet.extend_from_slice(&flow_id.0.to_be_bytes());
            packet.extend_from_slice(&datagram_id.0.to_be_bytes());
            packet.extend_from_slice(&ttl_ms.to_be_bytes());
            packet.extend_from_slice(&(index as u16).to_be_bytes());
            packet.extend_from_slice(&fragment_count_u16.to_be_bytes());
            packet.extend_from_slice(&total_len.to_be_bytes());
            packet.extend_from_slice(&payload[start..end]);
            packets.push(Bytes::from(packet));
        }
        if expires_at <= tokio::time::Instant::now() {
            return Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::Expired,
            ));
        }
        use quinn::SendDatagramBatchError as BatchError;
        let result = if observed {
            self.connection
                .try_send_datagram_batch_until_observed(packets, expires_at.into_std())
                .map_err(|error| (error.error, Some(error.capacity)))
        } else {
            self.connection
                .try_send_datagram_batch_until(packets, expires_at.into_std())
                .map_err(|error| (error, None))
        };
        match result {
            Ok(()) => Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::Admitted,
            )),
            Err((BatchError::Expired, _)) => Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::Expired,
            )),
            Err((BatchError::Blocked, capacity)) => Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::Blocked,
                capacity,
            }),
            Err((BatchError::BufferTooSmall, capacity)) => Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::QueueTooSmall,
                capacity,
            }),
            Err((BatchError::TooLarge, capacity)) => Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::TooLarge,
                capacity,
            }),
            Err((BatchError::Disabled, _)) => Err(quinn::SendDatagramError::Disabled.into()),
            Err((BatchError::UnsupportedByPeer, _)) => {
                Err(quinn::SendDatagramError::UnsupportedByPeer.into())
            }
            Err((BatchError::ConnectionLost(error), _)) => {
                Err(quinn::SendDatagramError::ConnectionLost(error).into())
            }
        }
    }
}

fn encode_varint(value: u64, output: &mut Vec<u8>) -> Result<(), QuicCarrierError> {
    let (len, marker) = match value {
        0..=63 => (1, 0b00),
        64..=16_383 => (2, 0b01),
        16_384..=1_073_741_823 => (4, 0b10),
        1_073_741_824..=4_611_686_018_427_387_903 => (8, 0b11),
        _ => return Err(QuicCarrierError::NativeDatagramTooLarge),
    };
    let encoded = value | ((marker as u64) << ((len * 8) - 2));
    output.extend_from_slice(&encoded.to_be_bytes()[8 - len..]);
    Ok(())
}
