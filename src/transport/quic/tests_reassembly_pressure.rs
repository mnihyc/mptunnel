//! Real envelope/receiver/router custody regressions. No network or scheduler
//! timing oracle: receipt ages and fragment shapes are explicit inputs.
use super::*;

fn state(partials: usize, bytes: usize) -> Arc<HubState> {
    Arc::new(HubState {
        ip_observation: Arc::new(std::sync::OnceLock::new()),
        routing: Mutex::new(RoutingTable::default()),
        next_generation: AtomicU64::new(1),
        buffered_bytes: Arc::new(AtomicUsize::new(0)),
        max_buffered_bytes: bytes,
        max_routes: 4,
        max_pending_packets_per_route: 2,
        reassemblies: Mutex::new(ReassemblyPool::default()),
        active_partials: AtomicUsize::new(0),
        max_payload_bytes: 1024,
        max_active_reassemblies: partials,
        dropped_packets: AtomicU64::new(0),
    })
}

fn receiver(state: &Arc<HubState>, stream: u64, generation: u64) -> NativeDatagramReceiver {
    let (tx, rx) = mpsc::channel(2);
    let retired = Arc::new(AtomicBool::new(false));
    replace_active_route(
        state,
        &mut state.routing.lock().unwrap(),
        stream,
        Route {
            generation,
            retired: retired.clone(),
            tx,
            ip_tx: None,
        },
    );
    NativeDatagramReceiver {
        request_stream_id: stream,
        generation,
        retired,
        state: state.clone(),
        rx,
        ip_rx: None,
    }
}

fn wire(kind: u8, id: u64, index: u16, count: u16, total: u32, data: &[u8]) -> Bytes {
    let mut bytes = vec![kind];
    bytes.extend_from_slice(&7_u64.to_be_bytes());
    bytes.extend_from_slice(&id.to_be_bytes());
    if kind == NATIVE_DATAGRAM_VERSION {
        bytes.extend_from_slice(&60_000_u32.to_be_bytes());
    }
    bytes.extend_from_slice(&index.to_be_bytes());
    bytes.extend_from_slice(&count.to_be_bytes());
    bytes.extend_from_slice(&total.to_be_bytes());
    bytes.extend_from_slice(data);
    Bytes::from(bytes)
}

fn insert_at(
    receiver: &mut NativeDatagramReceiver,
    bytes: Bytes,
    at: Instant,
) -> Option<(Frame, Instant)> {
    assert!(reserve_buffered_bytes(&receiver.state, bytes.len()));
    let packet = BudgetedPacket {
        ip_deadline: (bytes[0] == NATIVE_IP_PACKET_VERSION).then_some(at + Duration::from_secs(60)),
        bytes,
        buffered_bytes: receiver.state.buffered_bytes.clone(),
        received_at: at,
    };
    insert_packet(receiver, packet)
}

fn insert_packet(
    receiver: &mut NativeDatagramReceiver,
    packet: BudgetedPacket,
) -> Option<(Frame, Instant)> {
    if packet.bytes[0] == NATIVE_DATAGRAM_VERSION {
        receiver.insert_fragment(decode_fragment(packet, CodecLimits::default()).unwrap())
    } else {
        receiver.insert_ip_fragment(decode_ip_fragment(packet, CodecLimits::default()).unwrap())
    }
}

fn charges(state: &HubState, partials: usize, bytes: usize) {
    let pool = state.reassemblies.lock().unwrap();
    let mut expected_age = BTreeSet::new();
    let mut expected_deadlines: HashMap<AssemblyOwner, BTreeSet<(Instant, AssemblyKey)>> =
        HashMap::new();
    for (key, entry) in &pool.udp {
        let key = AssemblyKey::Udp(*key);
        expected_age.insert((entry.admitted_at, key));
        expected_deadlines
            .entry(key.owner())
            .or_default()
            .insert((entry.deadline, key));
        assert!(entry.parts.len() > 1);
    }
    for (key, entry) in &pool.ip {
        let key = AssemblyKey::Ip(*key);
        expected_age.insert((entry.admitted_at, key));
        expected_deadlines
            .entry(key.owner())
            .or_default()
            .insert((entry.deadline, key));
        assert!(entry.parts.len() > 1);
    }
    assert_eq!(
        pool.age, expected_age,
        "age index equals actual payload custody"
    );
    assert_eq!(
        pool.deadlines, expected_deadlines,
        "deadline indexes equal actual payload custody; no empty buckets"
    );
    assert_eq!(pool.age.len(), partials);
    assert_eq!(pool.udp.len() + pool.ip.len(), partials);
    assert!(partials <= state.max_active_reassemblies);
    assert_eq!(state.buffered_bytes.load(Ordering::Acquire), bytes);
}

#[test]
fn full_other_receiver_partial_pool_allows_small_and_fresh_multipart() {
    let state = state(1, 4096);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    charges(&state, 1, 30);
    let (small, _) = insert_at(&mut b, wire(1, 12, 0, 1, 1, b"s"), now).unwrap();
    assert!(
        matches!(small, Frame::DatagramData { datagram_id: DatagramId(12), payload, .. } if payload == b"s"[..])
    );
    charges(&state, 1, 30); // Small complete work did not evict A.
    assert!(state.reassemblies.lock().unwrap().udp.contains_key(&(
        0,
        1,
        DatagramFlowId(7),
        DatagramId(11)
    )));
    assert!(insert_at(&mut b, wire(1, 13, 0, 2, 2, b"b"), now).is_none());
    charges(&state, 1, 30); // A's actual packet was released without polling A.
    assert!(!state.reassemblies.lock().unwrap().udp.contains_key(&(
        0,
        1,
        DatagramFlowId(7),
        DatagramId(11)
    )));
    let (fresh, _) = insert_at(&mut b, wire(1, 13, 1, 2, 2, b"c"), now).unwrap();
    assert!(matches!(fresh, Frame::DatagramData { payload, .. } if payload == b"bc"[..]));
    charges(&state, 0, 0);
}

#[test]
fn udp_and_ip_share_pressure_but_never_identity() {
    for (first, second) in [(1, 2), (2, 1)] {
        let state = state(1, 4096);
        let mut a = receiver(&state, 0, 1);
        let mut b = receiver(&state, 4, 2);
        let now = Instant::now();
        assert!(insert_at(&mut a, wire(first, 11, 0, 2, 2, b"a"), now).is_none());
        assert!(insert_at(&mut b, wire(second, 11, 0, 2, 2, b"b"), now).is_none());
        charges(&state, 1, if second == 1 { 30 } else { 26 });
        let (frame, _) = insert_at(&mut b, wire(second, 11, 1, 2, 2, b"c"), now).unwrap();
        match frame {
            Frame::DatagramData { payload, .. } | Frame::IpPacket { payload, .. } => {
                assert_eq!(payload, b"bc"[..])
            }
            _ => panic!("native DATA"),
        }
        charges(&state, 0, 0);
    }
    let state = state(2, 4096);
    let mut a = receiver(&state, 0, 1);
    let now = Instant::now();
    for kind in [1, 2] {
        assert!(insert_at(&mut a, wire(kind, 11, 0, 2, 2, b"a"), now).is_none());
    }
    charges(&state, 2, 56);
    assert!(insert_at(&mut a, wire(1, 11, 1, 2, 2, b"b"), now).is_some());
    charges(&state, 1, 26);
    assert!(insert_at(&mut a, wire(2, 11, 1, 2, 2, b"b"), now).is_some());
    charges(&state, 0, 0);
}

#[test]
fn router_byte_pressure_reclaims_actual_oldest_partial_before_reservation() {
    let state = state(2, 60);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    // Consume in reverse receipt order; age must use preserved receipt, not ID
    // or insert order. Both logical messages individually fit the whole cap.
    assert!(
        insert_at(
            &mut a,
            wire(1, 1, 0, 2, 2, b"a"),
            now - Duration::from_millis(500)
        )
        .is_none()
    );
    assert!(
        insert_at(
            &mut a,
            wire(1, u64::MAX, 0, 2, 2, b"b"),
            now - Duration::from_secs(1)
        )
        .is_none()
    );
    charges(&state, 2, 60);
    route_native_payload(&state, 4, wire(1, 13, 0, 2, 2, b"c"), now, || {
        Duration::from_millis(25)
    });
    let packet =
        b.rx.try_recv()
            .expect("valid packet routed despite other receiver byte monopoly");
    assert!(insert_packet(&mut b, packet).is_none());
    charges(&state, 2, 60);
    assert!(!state.reassemblies.lock().unwrap().udp.contains_key(&(
        0,
        1,
        DatagramFlowId(7),
        DatagramId(u64::MAX)
    )));
    route_native_payload(&state, 4, wire(1, 13, 1, 2, 2, b"d"), now, || {
        Duration::from_millis(25)
    });
    let packet = b.rx.try_recv().unwrap();
    assert!(insert_packet(&mut b, packet).is_some());
    charges(&state, 0, 0);
}

#[test]
fn malformed_or_impossible_router_input_cannot_evict_valid_partial() {
    let state = state(1, 60);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    let mut zero_ttl = wire(1, 12, 0, 1, 1, b"b").to_vec();
    zero_ttl[17..21].fill(0);
    for bad in [
        Bytes::from_static(&[1]),
        Bytes::from_static(&[3]),
        Bytes::from(zero_ttl),
        wire(1, 12, 2, 2, 2, b"b"),
        wire(1, 12, 0, 0, 2, b"b"),
        wire(1, 12, 0, 65, 65, b"b"),
        wire(1, 12, 0, 1, 2, b"b"),
        wire(1, 12, 0, 2, 1025, b"b"),
        wire(1, 12, 0, 2, 3, b"b"),
        wire(2, 12, 0, 1, 0, b""),
        wire(1, 12, 0, 1, 32, &[0; 32]),
    ] {
        route_native_payload(&state, 4, bad, now, || Duration::from_millis(25));
        assert!(b.rx.try_recv().is_err());
        charges(&state, 1, 30);
    }
}

#[test]
fn retired_unknown_full_or_closed_destination_cannot_reclaim_partials() {
    let state = state(1, 90);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    // Fill B's actual bounded channel and the shared byte cap with valid
    // complete frames. Complete/queued work is never a partial-pool victim.
    let tx = state
        .routing
        .lock()
        .unwrap()
        .active
        .get(&4)
        .unwrap()
        .tx
        .clone();
    for id in 20..22 {
        let bytes = wire(1, id, 0, 1, 1, b"q");
        assert!(reserve_buffered_bytes(&state, bytes.len()));
        tx.try_send(BudgetedPacket {
            bytes,
            buffered_bytes: state.buffered_bytes.clone(),
            received_at: now,
            ip_deadline: None,
        })
        .unwrap();
    }
    route_native_payload(&state, 4, wire(1, 12, 0, 1, 1, b"b"), now, || {
        Duration::ZERO
    });
    charges(&state, 1, 90);
    b.rx.close();
    route_native_payload(&state, 4, wire(1, 12, 0, 1, 1, b"b"), now, || {
        Duration::ZERO
    });
    b.retire_route();
    route_native_payload(&state, 4, wire(1, 12, 0, 1, 1, b"b"), now, || {
        Duration::ZERO
    });
    {
        let mut routing = state.routing.lock().unwrap();
        routing.pending.insert(8, VecDeque::new());
        routing.pending.insert(12, VecDeque::new());
        routing.pending.insert(16, VecDeque::new());
    }
    route_native_payload(&state, 20, wire(1, 12, 0, 1, 1, b"b"), now, || {
        Duration::ZERO
    });
    charges(&state, 1, 90);
}

#[test]
fn duplicate_shape_and_zero_udp_keep_original_contract() {
    let state = state(1, 4096);
    let mut a = receiver(&state, 0, 1);
    let old = Instant::now() - Duration::from_secs(1);
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), old).is_none());
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"x"), Instant::now()).is_none());
    charges(&state, 1, 30);
    let (frame, deadline) = insert_at(&mut a, wire(1, 11, 1, 2, 2, b"b"), Instant::now()).unwrap();
    assert_eq!(deadline, old + Duration::from_secs(60));
    assert!(matches!(frame, Frame::DatagramData { payload, .. } if payload == b"ab"[..]));
    assert!(insert_at(&mut a, wire(1, 12, 0, 2, 2, b"a"), old).is_none());
    assert!(insert_at(&mut a, wire(1, 12, 0, 1, 1, b"b"), old).is_none());
    charges(&state, 0, 0); // Shape conflict cannot bypass the retained key.
    let (empty, _) = insert_at(&mut a, wire(1, 13, 0, 1, 0, b""), old).unwrap();
    assert!(matches!(empty, Frame::DatagramData { payload, .. } if payload.is_empty()));
    charges(&state, 0, 0);
}

#[test]
fn byte_pressure_shape_conflict_does_not_emit_single_frame() {
    let state = state(1, 60);
    let mut a = receiver(&state, 0, 1);
    let now = Instant::now();
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    // 31-byte single frame needs reclaim but conflicts with the retained key.
    route_native_payload(&state, 0, wire(1, 11, 0, 1, 2, b"bc"), now, || {
        Duration::ZERO
    });
    assert!(a.rx.try_recv().is_err());
    charges(&state, 0, 0);
}

#[test]
fn retired_or_replaced_receiver_cannot_reinsert_or_remove_new_generation() {
    let state = state(2, 4096);
    let weak = Arc::downgrade(&state);
    let mut old = receiver(&state, 0, 1);
    let now = Instant::now();
    assert!(insert_at(&mut old, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    let mut new = receiver(&state, 0, 2); // Actual production replacement helper.
    charges(&state, 0, 0);
    assert!(old.retired.load(Ordering::Acquire));
    assert!(insert_at(&mut old, wire(1, 12, 0, 2, 2, b"x"), now).is_none());
    assert!(insert_at(&mut new, wire(1, 11, 0, 2, 2, b"b"), now).is_none());
    drop(old);
    charges(&state, 1, 30);
    assert!(insert_at(&mut new, wire(1, 11, 1, 2, 2, b"c"), now).is_some());
    assert!(insert_at(&mut new, wire(2, 12, 0, 2, 2, b"i"), now).is_none());
    new.retire_route();
    charges(&state, 0, 0);
    assert!(insert_at(&mut new, wire(2, 12, 1, 2, 2, b"j"), now).is_none());
    drop(new);
    drop(state);
    assert!(
        weak.upgrade().is_none(),
        "pool must not strongly own its enclosing hub"
    );
}

#[test]
fn eviction_discards_custody_not_an_infinite_identity_history() {
    let state = state(1, 4096);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    let stale_expiry = a.next_reassembly_expiry().unwrap();
    assert!(insert_at(&mut b, wire(1, 12, 0, 2, 2, b"b"), now).is_none());
    assert_eq!(a.next_reassembly_expiry(), None);
    assert!(stale_expiry > now); // An already-armed earlier wake is harmless.
    assert!(insert_at(&mut a, wire(1, 11, 1, 2, 2, b"c"), now).is_none());
    charges(&state, 1, 30); // Remaining original fragment alone cannot complete.
    // Just as after existing expiry/mismatch, a duplicated/replayed missing
    // fragment can start/finish a new retained cycle; no new anti-replay claim.
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_some());
    charges(&state, 0, 0);
}

#[test]
fn exact_partial_bound_uses_pool_custody_and_complete_singles_cost_no_slot() {
    for bound in [1, 16, 256] {
        let state = state(bound, 65_536);
        let mut a = receiver(&state, 0, 1);
        let now = Instant::now();
        for id in 0..bound as u64 {
            assert!(insert_at(&mut a, wire(1, id, 0, 2, 2, b"a"), now).is_none());
            charges(&state, id as usize + 1, (id as usize + 1) * 30);
        }
        assert!(insert_at(&mut a, wire(1, 1000, 0, 1, 1, b"s"), now).is_some());
        assert!(insert_at(&mut a, wire(1, 1002, 0, 1, 0, b""), now).is_some());
        charges(&state, bound, bound * 30);
        assert!(insert_at(&mut a, wire(1, 1001, 0, 2, 2, b"b"), now).is_none());
        charges(&state, bound, bound * 30);
        a.retire_route();
        charges(&state, 0, 0);
    }
}

#[test]
fn byte_pressure_never_revokes_queued_complete_payload() {
    let state = state(1, 30);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    route_native_payload(&state, 0, wire(1, 11, 0, 1, 1, b"a"), now, || {
        Duration::ZERO
    });
    charges(&state, 0, 30);
    route_native_payload(&state, 4, wire(1, 12, 0, 1, 1, b"b"), now, || {
        Duration::ZERO
    });
    assert!(b.rx.try_recv().is_err());
    charges(&state, 0, 30);
    let packet = a.rx.try_recv().unwrap();
    assert!(insert_packet(&mut a, packet).is_some());
    charges(&state, 0, 0);
}

#[test]
fn exact_indexes_track_earlier_duplicate_deadline_and_owner_local_expiry() {
    let state = state(3, 4096);
    let mut a = receiver(&state, 0, 1);
    let mut b = receiver(&state, 4, 2);
    let now = Instant::now();
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"a"), now).is_none());
    assert!(insert_at(&mut a, wire(1, 12, 0, 2, 2, b"b"), now).is_none());
    assert!(insert_at(&mut b, wire(2, 13, 0, 2, 2, b"i"), now).is_none());
    charges(&state, 3, 86);
    let earlier = now - Duration::from_secs(1);
    assert!(insert_at(&mut a, wire(1, 11, 0, 2, 2, b"x"), earlier).is_none());
    charges(&state, 3, 86);
    let key = AssemblyKey::Udp((0, 1, DatagramFlowId(7), DatagramId(11)));
    {
        let pool = state.reassemblies.lock().unwrap();
        assert!(
            pool.age.contains(&(now, key)),
            "a duplicate never refreshes admission age"
        );
        assert!(!pool.age.contains(&(earlier, key)));
        let deadlines = pool.deadlines.get(&(0, 1)).unwrap();
        assert!(
            !deadlines.contains(&(now + Duration::from_secs(60), key)),
            "no stale deadline record"
        );
        assert!(deadlines.contains(&(earlier + Duration::from_secs(60), key)));
    }
    assert_eq!(
        a.next_reassembly_expiry(),
        Some(earlier + Duration::from_secs(60))
    );
    {
        let mut pool = state.reassemblies.lock().unwrap();
        pool.shorten_deadline(key, now - Duration::from_secs(1));
        pool.shorten_deadline(
            AssemblyKey::Ip((4, 2, IpTunnelId(7), IpPacketId(13))),
            now - Duration::from_secs(1),
        );
    }
    assert_eq!(a.expire_reassemblies(), Some(now + Duration::from_secs(60)));
    charges(&state, 2, 56); // Only A's expired prefix is visited/released.
    assert_eq!(
        a.next_reassembly_expiry(),
        Some(now + Duration::from_secs(60))
    );
    assert!(b.next_reassembly_expiry().unwrap() < now);
    assert_eq!(b.expire_reassemblies(), None);
    charges(&state, 1, 30);
    assert_eq!(b.next_reassembly_expiry(), None);
    assert!(insert_at(&mut a, wire(1, 12, 1, 2, 2, b"c"), now).is_some());
    charges(&state, 0, 0);
}
