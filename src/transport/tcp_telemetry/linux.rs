//! Linux UAPI implementation shared by Linux and Android kernels.

use super::{
    TcpNativeFlight, TcpNativeLossCounters, TcpNativeRtt, TcpNativeSnapshot, TcpSocketOrigin,
};
use std::io;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use tokio::net::TcpStream;

pub(super) const TCP_INFO_V4_9_PREFIX_BYTES: usize = 168;
pub(super) const TCP_INFO_V4_19_PREFIX_BYTES: usize = 216;
const TCP_INFINITE_SSTHRESH: u32 = 0x7fff_ffff;

#[derive(Debug)]
pub(super) struct PlatformTcpTelemetrySocket {
    fd: OwnedFd,
    handshake_acked_bytes: u64,
}

/// Sequence bytes `tcpi_bytes_acked` holds that are not payload.
///
/// `tcpi_bytes_acked` advances with the send-unacknowledged pointer. A
/// connecting socket starts that pointer at its initial sequence number, so
/// the peer's SYN-ACK moves it by the SYN's one sequence byte. An accepted
/// socket is created with the pointer already past its SYN-ACK, so it holds
/// none. `tests_linux.rs` checks both baselines against the running kernel.
pub(super) const fn handshake_acked_bytes(origin: TcpSocketOrigin) -> u64 {
    match origin {
        TcpSocketOrigin::Connected => 1,
        TcpSocketOrigin::Accepted => 0,
    }
}

impl PlatformTcpTelemetrySocket {
    /// Duplicates the exact carrier fd before higher-level framing hides it.
    pub(super) fn capture(socket: &TcpStream, origin: TcpSocketOrigin) -> io::Result<Self> {
        Ok(Self {
            fd: socket.as_fd().try_clone_to_owned()?,
            handshake_acked_bytes: handshake_acked_bytes(origin),
        })
    }

    /// Missing or truncated kernel telemetry is not a carrier failure.
    pub(super) fn snapshot(&self) -> io::Result<Option<TcpNativeSnapshot>> {
        let mut bytes = [0u8; TCP_INFO_V4_19_PREFIX_BYTES];
        let mut returned = libc::socklen_t::try_from(bytes.len()).unwrap_or(libc::socklen_t::MAX);
        // SAFETY: `bytes` is writable for `returned` bytes and `returned` points
        // to initialized storage. The duplicated fd remains owned by `self`.
        let result = unsafe {
            libc::getsockopt(
                self.fd.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                bytes.as_mut_ptr().cast(),
                &mut returned,
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(parse_tcp_info_prefix(
            &bytes,
            usize::try_from(returned).unwrap_or(usize::MAX),
            self.handshake_acked_bytes,
        ))
    }
}

pub(super) fn parse_tcp_info_prefix(
    bytes: &[u8],
    returned: usize,
    handshake_acked_bytes: u64,
) -> Option<TcpNativeSnapshot> {
    let available = returned.min(bytes.len());
    let u32_at = |offset| {
        u32::from_ne_bytes(
            bytes[offset..offset + 4]
                .try_into()
                .expect("validated TCP_INFO u32 field"),
        )
    };
    let u64_at = |offset| {
        u64::from_ne_bytes(
            bytes[offset..offset + 8]
                .try_into()
                .expect("validated TCP_INFO u64 field"),
        )
    };

    let rtt = (available >= 76).then(|| TcpNativeRtt {
        srtt_us: u32_at(68),
        rttvar_us: Some(u32_at(72)),
    });
    let flight = (available >= 84).then(|| {
        let mss = u64::from(u32_at(16).max(1));
        let unacked = u32_at(24);
        let mss_flight = u64::from(unacked).saturating_mul(mss);
        let bytes_in_flight = if unacked == 0 {
            0
        } else if available >= TCP_INFO_V4_19_PREFIX_BYTES {
            // Linux 4.19+ exposes cumulative tcpi_bytes_sent (offset 200) and
            // tcpi_bytes_retrans (offset 208) alongside tcpi_bytes_acked (120).
            // Subtracting retransmits and ACKed bytes avoids inflating a single
            // small segment (e.g., 200 B datagram or DNS query) to a full MSS
            // (1,448 B on Ethernet or 65,483 B on loopback). tcpi_bytes_sent
            // counts payload only; tcpi_bytes_acked also holds this side's
            // handshake sequence byte when it sent the SYN, so that byte is
            // removed per socket origin rather than assumed for both sides.
            // The clamp keeps the estimate inside what the unacknowledged
            // segments can hold: at least one byte (a bare FIN carries no
            // payload) and at most `unacked * mss`.
            let bytes_sent = u64_at(200);
            let bytes_retrans = u64_at(208);
            let payload_acked = u64_at(120).saturating_sub(handshake_acked_bytes);
            if bytes_sent > 0 {
                bytes_sent
                    .saturating_sub(bytes_retrans)
                    .saturating_sub(payload_acked)
                    .clamp(1, mss_flight)
            } else {
                mss_flight
            }
        } else {
            mss_flight
        };
        let ssthresh_packets = u32_at(76);
        let inflight_limit_bytes = u64::from(u32_at(80)).saturating_mul(mss);
        TcpNativeFlight {
            bytes_in_flight: Some(bytes_in_flight),
            inflight_limit_bytes,
            inflight_hi_bytes: Some(if ssthresh_packets >= TCP_INFINITE_SSTHRESH {
                inflight_limit_bytes
            } else {
                u64::from(ssthresh_packets).saturating_mul(mss)
            }),
        }
    });
    let loss = (available >= 160).then(|| TcpNativeLossCounters {
        retransmits: u32_at(100),
        data_segments_out: u32_at(156),
    });
    // Linux 4.9 added both tcpi_delivery_rate and the app-limited bit. Older
    // kernels used byte 7 as padding, so a shorter reply cannot prove either.
    let has_delivery_fields = available >= TCP_INFO_V4_9_PREFIX_BYTES;
    let snapshot = TcpNativeSnapshot {
        rtt,
        flight,
        pacing_rate_bytes_per_second: (available >= 112).then(|| u64_at(104)),
        bytes_acked: (available >= 128).then(|| u64_at(120)),
        bytes_transmitted: None,
        notsent_bytes: (available >= 148).then(|| u32_at(144)),
        // `tcpi_total_retrans` is a segment counter. Keep it independent from
        // the later data-segments-out field needed to calculate a loss ratio.
        retransmission_counter: (available >= 104).then(|| u64::from(u32_at(100))),
        loss,
        delivery_rate_bytes_per_second: has_delivery_fields.then(|| u64_at(160)),
        app_limited: has_delivery_fields.then(|| bytes[7] & 1 != 0),
    };
    snapshot.has_evidence().then_some(snapshot)
}
