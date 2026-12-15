use super::linux::{
    TCP_INFO_V4_9_PREFIX_BYTES, TCP_INFO_V4_19_PREFIX_BYTES, handshake_acked_bytes,
    parse_tcp_info_prefix,
};
use super::{TcpSocketOrigin, TcpTelemetrySocket};
use std::mem::{offset_of, size_of};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const CONNECTED: u64 = handshake_acked_bytes(TcpSocketOrigin::Connected);
const ACCEPTED: u64 = handshake_acked_bytes(TcpSocketOrigin::Accepted);

#[repr(C)]
struct TcpInfoV49Prefix {
    flags: [u8; 8],
    rto_through_total_retrans: [u32; 24],
    pacing_rate: u64,
    max_pacing_rate: u64,
    bytes_acked: u64,
    bytes_received: u64,
    segments_out: u32,
    segments_in: u32,
    notsent_bytes: u32,
    min_rtt: u32,
    data_segments_in: u32,
    data_segments_out: u32,
    delivery_rate: u64,
}

#[test]
fn tcp_info_v49_layout_matches_stable_uapi_prefix() {
    assert_eq!(size_of::<TcpInfoV49Prefix>(), TCP_INFO_V4_9_PREFIX_BYTES);
    assert_eq!(offset_of!(TcpInfoV49Prefix, pacing_rate), 104);
    assert_eq!(offset_of!(TcpInfoV49Prefix, bytes_acked), 120);
    assert_eq!(offset_of!(TcpInfoV49Prefix, notsent_bytes), 144);
    assert_eq!(offset_of!(TcpInfoV49Prefix, min_rtt), 148);
    assert_eq!(offset_of!(TcpInfoV49Prefix, data_segments_out), 156);
    assert_eq!(offset_of!(TcpInfoV49Prefix, delivery_rate), 160);
}

#[test]
fn parser_exposes_only_counter_groups_present_in_the_returned_prefix() {
    let mut bytes = [0u8; TCP_INFO_V4_9_PREFIX_BYTES];
    bytes[7] = 1;
    bytes[16..20].copy_from_slice(&1460u32.to_ne_bytes());
    bytes[24..28].copy_from_slice(&3u32.to_ne_bytes());
    bytes[68..72].copy_from_slice(&20_000u32.to_ne_bytes());
    bytes[72..76].copy_from_slice(&2_000u32.to_ne_bytes());
    bytes[80..84].copy_from_slice(&10u32.to_ne_bytes());
    bytes[100..104].copy_from_slice(&7u32.to_ne_bytes());
    bytes[104..112].copy_from_slice(&10_000_000u64.to_ne_bytes());
    bytes[120..128].copy_from_slice(&123_456u64.to_ne_bytes());
    bytes[144..148].copy_from_slice(&99u32.to_ne_bytes());
    bytes[156..160].copy_from_slice(&42u32.to_ne_bytes());
    bytes[160..168].copy_from_slice(&8_000_000u64.to_ne_bytes());

    for returned in [7, 8, 75] {
        assert_eq!(parse_tcp_info_prefix(&bytes, returned, CONNECTED), None);
    }
    let rtt_only = parse_tcp_info_prefix(&bytes, 76, CONNECTED).expect("RTT prefix");
    assert_eq!(rtt_only.rtt.expect("RTT group").srtt_us, 20_000);
    assert_eq!(rtt_only.flight, None);

    let flight = parse_tcp_info_prefix(&bytes, 84, CONNECTED).expect("flight prefix");
    assert_eq!(
        flight.flight.expect("flight group").inflight_limit_bytes,
        10 * 1_460
    );
    assert_eq!(flight.pacing_rate_bytes_per_second, None);

    let pacing = parse_tcp_info_prefix(&bytes, 112, CONNECTED).expect("pacing prefix");
    assert_eq!(pacing.pacing_rate_bytes_per_second, Some(10_000_000));
    assert_eq!(pacing.retransmission_counter, Some(7));
    assert_eq!(pacing.bytes_acked, None);

    let acked = parse_tcp_info_prefix(&bytes, 128, CONNECTED).expect("ACK prefix");
    assert_eq!(acked.bytes_acked, Some(123_456));
    assert_eq!(acked.notsent_bytes, None);

    let queue = parse_tcp_info_prefix(&bytes, 148, CONNECTED).expect("queue prefix");
    assert_eq!(queue.notsent_bytes, Some(99));

    let loss = parse_tcp_info_prefix(&bytes, 160, CONNECTED).expect("loss prefix");
    assert_eq!(loss.loss.expect("loss counters").retransmits, 7);
    assert_eq!(loss.delivery_rate_bytes_per_second, None);
    assert_eq!(loss.app_limited, None);
    let pre_delivery = parse_tcp_info_prefix(&bytes, 167, CONNECTED).expect("pre-delivery prefix");
    assert_eq!(pre_delivery.delivery_rate_bytes_per_second, None);
    assert_eq!(pre_delivery.app_limited, None);

    let parsed = parse_tcp_info_prefix(&bytes, 168, CONNECTED).expect("complete v4.9 prefix");
    assert_eq!(parsed.app_limited, Some(true));
    assert_eq!(
        parsed.flight.expect("flight group").bytes_in_flight,
        Some(3 * 1_460)
    );
    assert_eq!(parsed.rtt.expect("RTT group").srtt_us, 20_000);
    assert_eq!(parsed.pacing_rate_bytes_per_second, Some(10_000_000));
    assert_eq!(parsed.bytes_acked, Some(123_456));
    assert_eq!(parsed.retransmission_counter, Some(7));
    assert_eq!(parsed.delivery_rate_bytes_per_second, Some(8_000_000));
}

#[test]
fn parser_normalizes_unbounded_ssthresh_to_current_cwnd() {
    let mut bytes = [0u8; TCP_INFO_V4_9_PREFIX_BYTES];
    bytes[16..20].copy_from_slice(&1_460u32.to_ne_bytes());
    bytes[76..80].copy_from_slice(&0x7fff_ffffu32.to_ne_bytes());
    bytes[80..84].copy_from_slice(&10u32.to_ne_bytes());

    let flight = parse_tcp_info_prefix(&bytes, 84, CONNECTED)
        .expect("flight prefix")
        .flight
        .expect("flight group");
    assert_eq!(flight.inflight_limit_bytes, 10 * 1_460);
    assert_eq!(flight.inflight_hi_bytes, Some(10 * 1_460));
}

#[test]
fn parser_uses_exact_v419_bytes_in_flight_for_small_segments_on_large_mss() {
    let mut bytes = [0u8; TCP_INFO_V4_19_PREFIX_BYTES];
    bytes[16..20].copy_from_slice(&65_483u32.to_ne_bytes()); // loopback MSS
    bytes[24..28].copy_from_slice(&1u32.to_ne_bytes()); // 1 unacked segment
    bytes[80..84].copy_from_slice(&10u32.to_ne_bytes()); // cwnd
    bytes[120..128].copy_from_slice(&1_001u64.to_ne_bytes()); // SYN(1) + 1000 acked
    bytes[200..208].copy_from_slice(&1_240u64.to_ne_bytes()); // 1240 sent (240 in flight)
    bytes[208..216].copy_from_slice(&0u64.to_ne_bytes()); // 0 retrans

    let parsed = parse_tcp_info_prefix(&bytes, TCP_INFO_V4_19_PREFIX_BYTES, CONNECTED)
        .expect("complete v4.19 prefix");
    assert_eq!(
        parsed.flight.expect("flight group").bytes_in_flight,
        Some(240),
        "small unacked segment must report exact wire bytes instead of full loopback MSS"
    );

    // Retransmitted bytes are excluded from current unacked flight.
    bytes[200..208].copy_from_slice(&1_480u64.to_ne_bytes());
    bytes[208..216].copy_from_slice(&240u64.to_ne_bytes());
    let retrans = parse_tcp_info_prefix(&bytes, TCP_INFO_V4_19_PREFIX_BYTES, CONNECTED)
        .expect("retrans v4.19 prefix");
    assert_eq!(
        retrans.flight.expect("flight group").bytes_in_flight,
        Some(240)
    );

    // When unacked == 0, bytes_in_flight is always exact 0.
    bytes[24..28].copy_from_slice(&0u32.to_ne_bytes());
    let idle = parse_tcp_info_prefix(&bytes, TCP_INFO_V4_19_PREFIX_BYTES, CONNECTED)
        .expect("idle v4.19 prefix");
    assert_eq!(idle.flight.expect("flight group").bytes_in_flight, Some(0));

    // Pre-4.19 168-byte prefix falls back to unacked * mss.
    bytes[24..28].copy_from_slice(&1u32.to_ne_bytes());
    let legacy = parse_tcp_info_prefix(&bytes, TCP_INFO_V4_9_PREFIX_BYTES, CONNECTED)
        .expect("v4.9 fallback prefix");
    assert_eq!(
        legacy.flight.expect("flight group").bytes_in_flight,
        Some(65_483)
    );
}

/// The same 240 unacknowledged payload bytes behind 1,000 acknowledged ones,
/// as each side of one connection reports them. Subtracting the SYN byte on
/// both sides, as the parser once did, reads 241 on the accepted side.
#[test]
fn parser_removes_the_handshake_byte_only_from_the_side_that_sent_it() {
    let mut bytes = [0u8; TCP_INFO_V4_19_PREFIX_BYTES];
    bytes[16..20].copy_from_slice(&1_448u32.to_ne_bytes()); // Ethernet MSS
    bytes[24..28].copy_from_slice(&1u32.to_ne_bytes()); // 1 unacked segment
    bytes[80..84].copy_from_slice(&10u32.to_ne_bytes()); // cwnd
    bytes[200..208].copy_from_slice(&1_240u64.to_ne_bytes()); // payload sent
    let flight = |bytes: &[u8], handshake_acked_bytes| {
        parse_tcp_info_prefix(bytes, TCP_INFO_V4_19_PREFIX_BYTES, handshake_acked_bytes)
            .expect("complete v4.19 prefix")
            .flight
            .expect("flight group")
            .bytes_in_flight
    };

    bytes[120..128].copy_from_slice(&1_001u64.to_ne_bytes()); // SYN + payload
    assert_eq!(flight(&bytes, CONNECTED), Some(240));
    bytes[120..128].copy_from_slice(&1_000u64.to_ne_bytes()); // payload only
    assert_eq!(flight(&bytes, ACCEPTED), Some(240));

    // One acknowledged payload byte on the accepted side is one byte less in
    // flight; it is not mistaken for a handshake byte.
    bytes[120..128].copy_from_slice(&1u64.to_ne_bytes());
    bytes[200..208].copy_from_slice(&201u64.to_ne_bytes());
    assert_eq!(flight(&bytes, ACCEPTED), Some(200));
    // Before any acknowledgement both sides report everything they sent.
    bytes[120..128].copy_from_slice(&CONNECTED.to_ne_bytes());
    assert_eq!(flight(&bytes, CONNECTED), Some(201));
    bytes[120..128].copy_from_slice(&ACCEPTED.to_ne_bytes());
    assert_eq!(flight(&bytes, ACCEPTED), Some(201));
}

/// The per-origin baseline is a property of the kernel, not of this parser:
/// read it from both ends of one real connection, before and after payload.
#[tokio::test]
async fn kernel_counts_the_handshake_byte_only_on_the_connecting_side() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let mut connected = TcpStream::connect(listener.local_addr().expect("listener address"))
            .await
            .expect("connect loopback client");
        let (mut accepted, _) = listener.accept().await.expect("accept loopback client");
        let connected_telemetry =
            TcpTelemetrySocket::capture(&connected, TcpSocketOrigin::Connected)
                .expect("duplicate connected socket")
                .expect("Linux native TCP telemetry capability");
        let accepted_telemetry = TcpTelemetrySocket::capture(&accepted, TcpSocketOrigin::Accepted)
            .expect("duplicate accepted socket")
            .expect("Linux native TCP telemetry capability");
        let acked = |telemetry: &TcpTelemetrySocket| {
            telemetry
                .snapshot()
                .expect("read TCP_INFO")
                .expect("Linux TCP_INFO v4.9 prefix")
                .bytes_acked
                .expect("tcpi_bytes_acked")
        };
        assert_eq!(acked(&connected_telemetry), CONNECTED);
        assert_eq!(acked(&accepted_telemetry), ACCEPTED);

        const PAYLOAD_BYTES: usize = 1_000;
        let payload = [0x5a; PAYLOAD_BYTES];
        let mut received = [0u8; PAYLOAD_BYTES];
        connected.write_all(&payload).await.expect("write request");
        accepted
            .read_exact(&mut received)
            .await
            .expect("read request");
        accepted.write_all(&payload).await.expect("write reply");
        connected
            .read_exact(&mut received)
            .await
            .expect("read reply");
        // The reader has the bytes before the writer's ACK is processed.
        while acked(&connected_telemetry) == CONNECTED || acked(&accepted_telemetry) == ACCEPTED {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            acked(&connected_telemetry),
            CONNECTED + PAYLOAD_BYTES as u64
        );
        assert_eq!(acked(&accepted_telemetry), ACCEPTED + PAYLOAD_BYTES as u64);
        for telemetry in [&connected_telemetry, &accepted_telemetry] {
            let flight = telemetry
                .snapshot()
                .expect("read TCP_INFO")
                .expect("Linux TCP_INFO v4.9 prefix")
                .flight
                .expect("flight group");
            assert_eq!(flight.bytes_in_flight, Some(0));
        }
    })
    .await
    .expect("loopback TCP_INFO baseline proof exceeded three seconds");
}

#[tokio::test]
async fn duplicated_socket_survives_stream_split_and_observes_ack_progress() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback listener");
        let client = TcpStream::connect(listener.local_addr().expect("listener address"))
            .await
            .expect("connect loopback client");
        let (mut server, _) = listener.accept().await.expect("accept loopback client");

        let telemetry = TcpTelemetrySocket::capture(&client, TcpSocketOrigin::Connected)
            .expect("duplicate client socket")
            .expect("Linux native TCP telemetry capability");
        let baseline = telemetry
            .snapshot()
            .expect("read initial TCP_INFO")
            .expect("Linux TCP_INFO v4.9 prefix");
        let (client_reader, mut client_writer) = client.into_split();

        let payload = vec![0xa5; 64 * 1024];
        let mut received = vec![0; payload.len()];
        let (write_result, read_result) = tokio::join!(
            client_writer.write_all(&payload),
            server.read_exact(&mut received)
        );
        write_result.expect("write loopback payload");
        read_result.expect("read loopback payload");
        assert_eq!(received, payload);

        let advanced = loop {
            let snapshot = telemetry
                .snapshot()
                .expect("read TCP_INFO after transfer")
                .expect("Linux TCP_INFO v4.9 prefix");
            if snapshot
                .bytes_acked
                .zip(baseline.bytes_acked)
                .is_some_and(|(snapshot_bytes, baseline_bytes)| snapshot_bytes > baseline_bytes)
            {
                break snapshot;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };

        drop(client_reader);
        drop(client_writer);
        let after_original_drop = telemetry
            .snapshot()
            .expect("duplicated socket remains queryable")
            .expect("Linux TCP_INFO v4.9 prefix");
        assert!(
            after_original_drop
                .bytes_acked
                .zip(advanced.bytes_acked)
                .is_some_and(|(after_bytes, advanced_bytes)| after_bytes >= advanced_bytes)
        );
    })
    .await
    .expect("loopback TCP_INFO proof exceeded three seconds");
}
