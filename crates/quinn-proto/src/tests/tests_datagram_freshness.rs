//! Exact-clock native custody control, using the existing real QUIC Pair.
//! Opaque MPP-shaped bytes here complement the actual adapter/socket fixture.

use super::*;

const TTL_MS: u32 = 5000; // Existing MPP fragmented-native fixture lifetime.
const PART_BYTES: usize = 1024; // Two parts reconstruct the existing 2048-byte fixture.

fn envelope(id: u64, index: u16, count: u16) -> Bytes {
    let mut bytes = vec![0, 1]; // Quarter Stream ID 0, MPP UDP envelope version 1.
    bytes.extend_from_slice(&42u64.to_be_bytes());
    bytes.extend_from_slice(&id.to_be_bytes());
    bytes.extend_from_slice(&TTL_MS.to_be_bytes());
    bytes.extend_from_slice(&index.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    bytes.extend_from_slice(&(u32::from(count) * PART_BYTES as u32).to_be_bytes());
    bytes.extend((0..PART_BYTES).map(|offset| ((usize::from(index) + offset) % 251) as u8));
    Bytes::from(bytes)
}

#[test]
fn native_freshness_partial_packetization_keeps_remaining_fragment_after_deadline() {
    let _guard = subscribe();
    let old = [envelope(1, 0, 2), envelope(1, 1, 2)];
    let queue_bytes = old
        .iter()
        .map(|packet| packet.len() + Connection::test_outgoing_datagram_overhead(false))
        .sum::<usize>();
    let mut pair = Pair::default();
    let mut config = client_config();
    let mut transport = TransportConfig::default();
    transport
        .datagram_send_buffer_size(queue_bytes)
        .mtu_discovery_config(None);
    config.transport_config(Arc::new(transport));
    let (client, server) = pair.connect_with(config);
    assert!(!pair.drive_bounded(), "finite warmup");
    let start = pair.time;
    let deadline = start + Duration::from_millis(u64::from(TTL_MS));
    let tx_before = pair.client_conn_mut(client).stats().frame_tx.datagram;
    pair.client_datagrams(client)
        .try_send_batch(old.to_vec())
        .expect("two-fragment admission");
    pair.time = start + Duration::from_millis(u64::from(TTL_MS)) / 2;
    let first_at = pair.time;
    let mut wire = Vec::new();
    let transmit = pair
        .client_conn_mut(client)
        .poll_transmit(first_at, 1, &mut wire)
        .expect("one real QUIC transmission");
    assert!(transmit.segment_size.is_none());
    assert_eq!(transmit.destination, pair.server.addr);
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram - tx_before,
        1,
        "the fixture must actually stop after exactly one native fragment"
    );
    let partially_queued_space = pair.client_datagrams(client).send_buffer_space();
    assert!(
        partially_queued_space > 0
            && partially_queued_space
                < queue_bytes - Connection::test_outgoing_datagram_overhead(false)
    );
    pair.server.inbound.push_back((
        first_at,
        transmit.ecn,
        BytesMut::from(&wire[..transmit.size]),
    ));
    pair.drive_server();
    assert_eq!(pair.server_datagrams(server).recv(), Some(old[0].clone()));
    assert_eq!(
        pair.server_datagrams(server).recv(),
        None,
        "a fragment is not a complete message"
    );
    pair.time = deadline + Duration::from_nanos(1);
    assert_eq!(
        pair.client_datagrams(client).send_buffer_space(),
        partially_queued_space
    );
    pair.drive_client();
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram - tx_before,
        2
    );
    pair.drive_server();
    assert_eq!(pair.server_datagrams(server).recv(), Some(old[1].clone()));
    assert_eq!(pair.server_datagrams(server).recv(), None);
    eprintln!(
        "{{\"fixture\":\"native_freshness_proto\",\"case\":\"partial-before-and-after\",\"first_packetization_age_ns\":{},\"last_packetization_age_ns\":{},\"wire_ttl_ms\":{TTL_MS},\"queue_bytes\":{queue_bytes}}}",
        first_at.duration_since(start).as_nanos(),
        pair.time.duration_since(start).as_nanos()
    );
}

#[test]
fn native_freshness_exact_clock_distinguishes_queue_residence_and_network_hold() {
    let _guard = subscribe();
    let ttl = Duration::from_millis(u64::from(TTL_MS));
    let tick = Duration::from_nanos(1);
    for count in [1u16, 2] {
        for (label, packetize_age, receive_age) in [
            ("queue-before", ttl - tick, ttl - tick),
            ("queue-at", ttl, ttl),
            ("queue-after", ttl + tick, ttl + tick),
            ("network-after", ttl - tick, ttl + tick),
        ] {
            let old = (0..count)
                .map(|index| envelope(1, index, count))
                .collect::<Vec<_>>();
            let fresh = envelope(2, 0, 1);
            let queue_bytes = old
                .iter()
                .map(|packet| packet.len() + Connection::test_outgoing_datagram_overhead(false))
                .sum::<usize>();
            let mut pair = Pair::default();
            let mut config = client_config();
            let mut transport = TransportConfig::default();
            transport
                .datagram_send_buffer_size(queue_bytes)
                .mtu_discovery_config(None);
            config.transport_config(Arc::new(transport));
            let (client, server) = pair.connect_with(config);
            assert!(!pair.drive_bounded(), "finite warmup");
            let start = pair.time;
            let empty_space = pair.client_datagrams(client).send_buffer_space();
            let tx_before = pair.client_conn_mut(client).stats().frame_tx.datagram;
            let mut impossible_batch = old.clone();
            impossible_batch.push(fresh.clone());
            assert_eq!(
                pair.client_datagrams(client)
                    .try_send_batch(impossible_batch),
                Err(SendDatagramBatchError::BufferTooSmall)
            );
            assert_eq!(
                pair.client_datagrams(client).send_buffer_space(),
                empty_space
            );
            pair.client_datagrams(client)
                .try_send_batch(old.clone())
                .expect("exact-fit whole batch");
            assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
            assert_eq!(
                pair.client_datagrams(client)
                    .try_send_batch(vec![fresh.clone()]),
                Err(SendDatagramBatchError::Blocked)
            );
            // No poll_transmit or I/O occurs while the fixture's native clock advances.
            pair.time = start + packetize_age;
            assert_eq!(
                pair.client_conn_mut(client).stats().frame_tx.datagram,
                tx_before
            );
            assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
            pair.drive_client();
            assert_eq!(
                pair.client_conn_mut(client).stats().frame_tx.datagram - tx_before,
                u64::from(count),
                "all old bytes actually packetize at the controlled time"
            );
            assert_eq!(
                pair.client_datagrams(client).send_buffer_space(),
                empty_space
            );
            assert!(
                !pair.server.inbound.is_empty(),
                "real QUIC packets reached the network boundary"
            );
            // Do not drive either side between these instants. In network-after,
            // already packetized datagrams wait in the actual Pair link queue.
            pair.time = start + receive_age;
            pair.drive_server();
            for (index, expected) in old.iter().enumerate() {
                let received = pair
                    .server_datagrams(server)
                    .recv()
                    .expect("native peer receives old fragment");
                assert_eq!(&received, expected);
                let wire_ttl = u32::from_be_bytes(received[18..22].try_into().unwrap());
                assert_eq!(
                    wire_ttl, TTL_MS,
                    "native transport does not rewrite opaque TTL"
                );
                eprintln!(
                    "{{\"fixture\":\"native_freshness_proto\",\"case\":\"{label}\",\"fragment\":{index},\"fragments\":{count},\"packetization_age_ns\":{},\"receipt_age_ns\":{},\"wire_ttl_ms\":{wire_ttl},\"queue_bytes\":{queue_bytes}}}",
                    packetize_age.as_nanos(),
                    receive_age.as_nanos()
                );
            }
            assert_eq!(pair.server_datagrams(server).recv(), None);
            pair.client_datagrams(client)
                .try_send_batch(vec![fresh.clone()])
                .expect("new work after queue drains");
            assert!(!pair.drive_bounded(), "finite fresh native work");
            assert_eq!(pair.server_datagrams(server).recv(), Some(fresh));
            assert_eq!(pair.server_datagrams(server).recv(), None);
        }
    }
}
