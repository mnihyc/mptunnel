use super::*;

fn budgeted(bytes: Bytes) -> BudgetedPacket {
    let buffered_bytes = Arc::new(AtomicUsize::new(bytes.len()));
    BudgetedPacket {
        bytes,
        buffered_bytes,
        received_at: Instant::now(),
        ip_deadline: None,
    }
}

#[test]
fn rfc9297_quarter_stream_id_round_trips_at_every_varint_width() {
    for request_stream_id in [
        0,
        4 * 63,
        4 * 64,
        4 * 16_383,
        4 * 16_384,
        4 * 1_073_741_823,
        4 * 1_073_741_824,
    ] {
        let mut encoded = Vec::new();
        encode_varint(request_stream_id / 4, &mut encoded).expect("encode Quarter Stream ID");
        encoded.extend_from_slice(b"payload");
        let packet = Bytes::from(encoded);
        let (decoded, consumed) =
            decode_quarter_stream_id(&packet).expect("decode Quarter Stream ID");
        assert_eq!(decoded, request_stream_id);
        assert_eq!(&packet[consumed..], b"payload");
    }
}

#[test]
fn rfc9297_quarter_stream_id_enforces_legal_range_and_complete_encoding() {
    let mut maximum = Vec::new();
    encode_varint(MAX_QUARTER_STREAM_ID, &mut maximum).expect("encode maximum legal QSID");
    assert_eq!(
        decode_quarter_stream_id(&Bytes::from(maximum)),
        Ok((MAX_QUARTER_STREAM_ID << 2, 8))
    );

    assert_eq!(
        decode_quarter_stream_id(&Bytes::from_static(&[0x40])),
        Err(QuarterStreamIdError::Truncated)
    );
    let oversized = ((0b11_u64 << 62) | (1_u64 << 60)).to_be_bytes();
    assert_eq!(
        decode_quarter_stream_id(&Bytes::copy_from_slice(&oversized)),
        Err(QuarterStreamIdError::OutOfRange)
    );
}

#[test]
fn native_fragment_contract_is_compact_and_rejects_unbounded_metadata() {
    assert_eq!(NATIVE_FRAGMENT_HEADER_BYTES, 29);

    let mut zero = Vec::new();
    zero.push(NATIVE_DATAGRAM_VERSION);
    zero.extend_from_slice(&7_u64.to_be_bytes());
    zero.extend_from_slice(&11_u64.to_be_bytes());
    zero.extend_from_slice(&1_000_u32.to_be_bytes());
    zero.extend_from_slice(&0_u16.to_be_bytes());
    zero.extend_from_slice(&1_u16.to_be_bytes());
    zero.extend_from_slice(&0_u32.to_be_bytes());
    let fragment =
        decode_fragment(budgeted(Bytes::from(zero)), CodecLimits::default()).expect("zero UDP");
    assert_eq!(fragment.flow_id, DatagramFlowId(7));
    assert_eq!(fragment.datagram_id, DatagramId(11));
    assert_eq!(fragment.count, 1);
    assert_eq!(fragment.total_len, 0);

    let mut excessive = Vec::new();
    excessive.push(NATIVE_DATAGRAM_VERSION);
    excessive.extend_from_slice(&7_u64.to_be_bytes());
    excessive.extend_from_slice(&11_u64.to_be_bytes());
    excessive.extend_from_slice(&1_000_u32.to_be_bytes());
    excessive.extend_from_slice(&0_u16.to_be_bytes());
    excessive.extend_from_slice(&((MAX_NATIVE_FRAGMENTS + 1) as u16).to_be_bytes());
    excessive.extend_from_slice(&65_u32.to_be_bytes());
    excessive.push(1);
    assert!(decode_fragment(budgeted(Bytes::from(excessive)), CodecLimits::default()).is_err());
}

#[test]
fn native_ip_fragment_version_is_distinct_and_receiver_bounded() {
    assert_eq!(NATIVE_IP_FRAGMENT_HEADER_BYTES, 25);
    let received_at = Instant::now();
    let deadline = received_at + Duration::from_millis(50);
    let mut encoded = Vec::new();
    encoded.push(NATIVE_IP_PACKET_VERSION);
    encoded.extend_from_slice(&7_u64.to_be_bytes());
    encoded.extend_from_slice(&11_u64.to_be_bytes());
    encoded.extend_from_slice(&0_u16.to_be_bytes());
    encoded.extend_from_slice(&1_u16.to_be_bytes());
    encoded.extend_from_slice(&1_u32.to_be_bytes());
    encoded.push(0x45);
    let bytes = Bytes::from(encoded);
    let buffered_bytes = Arc::new(AtomicUsize::new(bytes.len()));
    let fragment = decode_ip_fragment(
        BudgetedPacket {
            bytes,
            buffered_bytes,
            received_at,
            ip_deadline: Some(deadline),
        },
        CodecLimits::default(),
    )
    .expect("decode native IP fragment");
    assert_eq!(fragment.tunnel_id, IpTunnelId(7));
    assert_eq!(fragment.packet_id, IpPacketId(11));
    assert_eq!(fragment.deadline, deadline);
    assert_eq!(fragment.total_len, 1);
}

#[test]
fn pending_route_deadline_preserves_v1_ttl_and_uses_local_bound_for_v2() {
    let now = Instant::now();
    let route_wait = Duration::from_millis(100);
    let mut v1 = Vec::new();
    v1.push(NATIVE_DATAGRAM_VERSION);
    v1.extend_from_slice(&7_u64.to_be_bytes());
    v1.extend_from_slice(&11_u64.to_be_bytes());
    v1.extend_from_slice(&7_u32.to_be_bytes());
    assert_eq!(
        pending_packet_deadline(&Bytes::from(v1), now, route_wait),
        now + Duration::from_millis(7)
    );

    assert_eq!(
        pending_packet_deadline(
            &Bytes::from_static(&[NATIVE_IP_PACKET_VERSION]),
            now,
            route_wait,
        ),
        now + route_wait
    );
}

#[tokio::test]
async fn incomplete_native_reassembly_releases_budget_without_a_later_packet() {
    let buffered_bytes = Arc::new(AtomicUsize::new(0));
    let state = Arc::new(HubState {
        ip_observation: Arc::new(std::sync::OnceLock::new()),
        routing: Mutex::new(RoutingTable::default()),
        next_generation: AtomicU64::new(1),
        buffered_bytes: buffered_bytes.clone(),
        max_buffered_bytes: 1_024,
        max_routes: 1,
        max_pending_packets_per_route: 1,
        reassemblies: Mutex::new(ReassemblyPool::default()),
        active_partials: AtomicUsize::new(0),
        max_payload_bytes: CodecLimits::default().max_payload_bytes,
        max_active_reassemblies: 1,
        dropped_packets: AtomicU64::new(0),
    });
    let (tx, rx) = mpsc::channel(1);
    let mut receiver = NativeDatagramReceiver {
        request_stream_id: 0,
        generation: 1,
        retired: Arc::new(AtomicBool::new(false)),
        state: state.clone(),
        rx,
        ip_rx: None,
    };

    let mut first_fragment = Vec::new();
    first_fragment.push(NATIVE_DATAGRAM_VERSION);
    first_fragment.extend_from_slice(&7_u64.to_be_bytes());
    first_fragment.extend_from_slice(&11_u64.to_be_bytes());
    first_fragment.extend_from_slice(&20_u32.to_be_bytes());
    first_fragment.extend_from_slice(&0_u16.to_be_bytes());
    first_fragment.extend_from_slice(&2_u16.to_be_bytes());
    first_fragment.extend_from_slice(&2_u32.to_be_bytes());
    first_fragment.push(1);
    let first_fragment = Bytes::from(first_fragment);
    buffered_bytes.store(first_fragment.len(), Ordering::Release);
    tx.send(BudgetedPacket {
        bytes: first_fragment,
        buffered_bytes: buffered_bytes.clone(),
        received_at: Instant::now(),
        ip_deadline: None,
    })
    .await
    .expect("queue incomplete fragment");

    // Keep the channel open: expiry itself, rather than closure or another
    // packet, must wake the receiver and release both byte and assembly caps.
    assert!(
        tokio::time::timeout(
            Duration::from_millis(60),
            receiver.recv_frame(CodecLimits::default())
        )
        .await
        .is_err()
    );
    assert!(state.reassemblies.lock().unwrap().udp.is_empty());
    assert_eq!(state.reassemblies.lock().unwrap().age.len(), 0);
    assert_eq!(buffered_bytes.load(Ordering::Acquire), 0);
    drop(tx);
}

#[tokio::test]
async fn unregistered_route_packet_expires_under_global_bounds_without_traffic() {
    let packet_bytes = Bytes::from(vec![0_u8; NATIVE_FRAGMENT_HEADER_BYTES]);
    let buffered_bytes = Arc::new(AtomicUsize::new(packet_bytes.len()));
    let state = HubState {
        ip_observation: Arc::new(std::sync::OnceLock::new()),
        routing: Mutex::new(RoutingTable::default()),
        next_generation: AtomicU64::new(1),
        buffered_bytes: buffered_bytes.clone(),
        max_buffered_bytes: 1_024,
        max_routes: 1,
        max_pending_packets_per_route: 1,
        reassemblies: Mutex::new(ReassemblyPool::default()),
        active_partials: AtomicUsize::new(0),
        max_payload_bytes: CodecLimits::default().max_payload_bytes,
        max_active_reassemblies: 1,
        dropped_packets: AtomicU64::new(0),
    };
    let deadline = Instant::now() + Duration::from_millis(10);
    state.routing.lock().expect("routing table").pending.insert(
        4,
        VecDeque::from([PendingPacket {
            deadline,
            packet: BudgetedPacket {
                bytes: packet_bytes,
                buffered_bytes: buffered_bytes.clone(),
                received_at: Instant::now(),
                ip_deadline: None,
            },
        }]),
    );

    assert_eq!(next_pending_route_expiry(&state), Some(deadline));
    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
    expire_pending_routes(&state, Instant::now());
    assert!(
        state
            .routing
            .lock()
            .expect("routing table")
            .pending
            .is_empty()
    );
    assert_eq!(buffered_bytes.load(Ordering::Acquire), 0);
    assert_eq!(state.dropped_packets.load(Ordering::Acquire), 1);
}

#[test]
fn resolved_request_evicts_pending_route_without_exceeding_global_route_cap() {
    let packet_len = NATIVE_FRAGMENT_HEADER_BYTES;
    let buffered_bytes = Arc::new(AtomicUsize::new(packet_len * 2));
    let state = HubState {
        ip_observation: Arc::new(std::sync::OnceLock::new()),
        routing: Mutex::new(RoutingTable::default()),
        next_generation: AtomicU64::new(1),
        buffered_bytes: buffered_bytes.clone(),
        max_buffered_bytes: packet_len * 2,
        max_routes: 2,
        max_pending_packets_per_route: 1,
        reassemblies: Mutex::new(ReassemblyPool::default()),
        active_partials: AtomicUsize::new(0),
        max_payload_bytes: CodecLimits::default().max_payload_bytes,
        max_active_reassemblies: 1,
        dropped_packets: AtomicU64::new(0),
    };
    let now = Instant::now();
    let mut routing = state.routing.lock().expect("routing table");
    for (request_stream_id, wait) in [(4_u64, 10_u64), (8, 20)] {
        routing.pending.insert(
            request_stream_id,
            VecDeque::from([PendingPacket {
                deadline: now + Duration::from_millis(wait),
                packet: BudgetedPacket {
                    bytes: Bytes::from(vec![0_u8; packet_len]),
                    buffered_bytes: buffered_bytes.clone(),
                    received_at: now,
                    ip_deadline: None,
                },
            }]),
        );
    }

    assert!(make_room_for_active_route(&state, &mut routing));
    assert_eq!(routing.active.len() + routing.pending.len(), 1);
    assert!(!routing.pending.contains_key(&4));
    assert!(routing.pending.contains_key(&8));
    assert_eq!(state.dropped_packets.load(Ordering::Acquire), 1);
    assert_eq!(buffered_bytes.load(Ordering::Acquire), packet_len);

    let (tx, _rx) = mpsc::channel(1);
    routing.active.insert(
        12,
        Route {
            generation: 1,
            retired: Arc::new(AtomicBool::new(false)),
            tx,
            ip_tx: None,
        },
    );
    assert_eq!(
        routing.active.len() + routing.pending.len(),
        state.max_routes
    );
    routing.pending.clear();
    drop(routing);
    assert_eq!(buffered_bytes.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn completed_native_datagram_retains_first_fragment_absolute_deadline() {
    let buffered_bytes = Arc::new(AtomicUsize::new(0));
    let state = Arc::new(HubState {
        ip_observation: Arc::new(std::sync::OnceLock::new()),
        routing: Mutex::new(RoutingTable::default()),
        next_generation: AtomicU64::new(1),
        buffered_bytes: buffered_bytes.clone(),
        max_buffered_bytes: 1_024,
        max_routes: 1,
        max_pending_packets_per_route: 2,
        reassemblies: Mutex::new(ReassemblyPool::default()),
        active_partials: AtomicUsize::new(0),
        max_payload_bytes: CodecLimits::default().max_payload_bytes,
        max_active_reassemblies: 1,
        dropped_packets: AtomicU64::new(0),
    });
    let (tx, rx) = mpsc::channel(2);
    let mut receiver = NativeDatagramReceiver {
        request_stream_id: 0,
        generation: 1,
        retired: Arc::new(AtomicBool::new(false)),
        state: state.clone(),
        rx,
        ip_rx: None,
    };
    let first_received_at = Instant::now() - Duration::from_secs(1);
    for index in 0_u16..2 {
        let mut fragment = Vec::new();
        fragment.push(NATIVE_DATAGRAM_VERSION);
        fragment.extend_from_slice(&7_u64.to_be_bytes());
        fragment.extend_from_slice(&11_u64.to_be_bytes());
        fragment.extend_from_slice(&5_000_u32.to_be_bytes());
        fragment.extend_from_slice(&index.to_be_bytes());
        fragment.extend_from_slice(&2_u16.to_be_bytes());
        fragment.extend_from_slice(&2_u32.to_be_bytes());
        fragment.push(index as u8 + 1);
        let bytes = Bytes::from(fragment);
        buffered_bytes.fetch_add(bytes.len(), Ordering::Release);
        tx.send(BudgetedPacket {
            bytes,
            buffered_bytes: buffered_bytes.clone(),
            received_at: if index == 0 {
                first_received_at
            } else {
                Instant::now()
            },
            ip_deadline: None,
        })
        .await
        .expect("queue actual encoded native fragment");
    }
    let received = tokio::time::timeout(
        Duration::from_secs(5),
        receiver.recv_frame(CodecLimits::default()),
    )
    .await
    .expect("finite reassembly guard")
    .expect("reassembled data");
    assert_eq!(
        received.association_deadline,
        Some(first_received_at + Duration::from_secs(5))
    );
    assert!(
        matches!(received.frame, Frame::DatagramData { payload, .. } if payload.as_ref() == [1, 2])
    );
    assert_eq!(state.reassemblies.lock().unwrap().age.len(), 0);
    assert_eq!(buffered_bytes.load(Ordering::Acquire), 0);
}

#[test]
fn native_encoding_plan_is_consumed_by_wire_encoder_at_qsid_and_fragment_boundaries() {
    // Native-size test geometry, not a new runtime threshold.
    let maximum = 1200;
    for (quarter_stream_id, qsid_len) in [
        (0, 1),
        (63, 1),
        (64, 2),
        (16_383, 2),
        (16_384, 4),
        (1_073_741_823, 4),
        (1_073_741_824, 8),
        (MAX_QUARTER_STREAM_ID, 8),
    ] {
        let fragment_payload = maximum - qsid_len - NATIVE_FRAGMENT_HEADER_BYTES;
        let limit = fragment_payload * MAX_NATIVE_FRAGMENTS;
        let limits = CodecLimits {
            max_payload_bytes: limit + 1,
            ..CodecLimits::default()
        };
        for payload_len in [0, 1, fragment_payload, fragment_payload + 1, limit] {
            let payload = Bytes::from(
                (0..payload_len)
                    .map(|index| (index % 251) as u8)
                    .collect::<Vec<_>>(),
            );
            let plan = NativeDatagramEncodingPlan::new(
                quarter_stream_id,
                limits.max_payload_bytes,
                payload_len,
                maximum,
            )
            .unwrap();
            let packets = plan.encode(DatagramFlowId(7), DatagramId(11), 1234, &payload);
            let actual_bytes = packets.iter().map(|packet| packet.len()).sum::<usize>();
            assert_eq!(plan.encoded_bytes(), actual_bytes);
            assert_eq!(plan.fragment_count(), packets.len());
            assert_eq!(
                plan.timed_charge(),
                quinn::timed_datagram_batch_charge(actual_bytes, packets.len())
            );
            let mut recovered = Vec::new();
            for (index, packet) in packets.into_iter().enumerate() {
                assert!(packet.len() <= maximum);
                let (request_id, consumed) = decode_quarter_stream_id(&packet).unwrap();
                assert_eq!(request_id, quarter_stream_id * 4);
                assert_eq!(consumed, qsid_len);
                let fragment = decode_fragment(budgeted(packet.slice(consumed..)), limits).unwrap();
                assert_eq!(
                    (fragment.flow_id, fragment.datagram_id, fragment.ttl_ms),
                    (DatagramFlowId(7), DatagramId(11), 1234)
                );
                assert_eq!(
                    (fragment.index, fragment.count, fragment.total_len),
                    (index, plan.fragment_count(), payload_len)
                );
                recovered.extend_from_slice(&fragment.packet.bytes[fragment.payload_offset..]);
            }
            assert_eq!(recovered.as_slice(), payload.as_ref());
        }
        assert_eq!(
            NativeDatagramEncodingPlan::new(quarter_stream_id, limit + 1, limit + 1, maximum)
                .unwrap_err(),
            NativeDatagramPlanRefusal::FragmentCount
        );
        assert_eq!(
            NativeDatagramEncodingPlan::new(quarter_stream_id, 0, 1, maximum).unwrap_err(),
            NativeDatagramPlanRefusal::PayloadLimit
        );
        assert_eq!(
            NativeDatagramEncodingPlan::new(
                quarter_stream_id,
                1,
                0,
                qsid_len + NATIVE_FRAGMENT_HEADER_BYTES
            )
            .unwrap_err(),
            NativeDatagramPlanRefusal::FragmentPayload
        );
    }
}

#[test]
fn native_encoding_plan_new_geometry_can_fit_when_old_packet_exceeds_new_maximum() {
    let payload = Bytes::from(vec![0x51; 1500]);
    let old = NativeDatagramEncodingPlan::new(0, 2000, payload.len(), 1200).unwrap();
    let new = NativeDatagramEncodingPlan::new(0, 2000, payload.len(), 1000).unwrap();
    let old_packets = old.encode(DatagramFlowId(1), DatagramId(2), 1, &payload);
    assert!(old_packets.iter().any(|packet| packet.len() > 1000));
    let new_packets = new.encode(DatagramFlowId(1), DatagramId(2), 1, &payload);
    assert!(new_packets.iter().all(|packet| packet.len() <= 1000));
    assert_eq!(new_packets.len(), 2);
    // This is an encoding predicate witness. It does not claim that the current
    // domain-fenced MPP writer and native driver can interleave these two plans.
}
