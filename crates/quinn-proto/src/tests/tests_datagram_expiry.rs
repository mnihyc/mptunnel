//! Task-local correctness draft, 2026-10-03; NOT built or executed.
//!
//! Intended integration: copy beside `crates/quinn-proto/src/tests/mod.rs`, then
//! declare `mod tests_datagram_expiry;` there. Uses the existing real QUIC Pair.
//! No wall-clock sleeps, Rust layout assumptions, or benchmarks. The helper
//! rejects SSLKEYLOGFILE before constructing Pair (which otherwise opens sockets).
//!
//! Candidate API assumptions:
//! - Datagrams::try_send_batch_until(Vec<Bytes>, expires_at: Instant, now: Instant)
//!   returns SendDatagramBatchError, including Expired for expires_at <= now.
//! - Connection::handle_timeout_with_datagram_budget(now, &mut usize) decrements
//!   the supplied budget once per removed due outgoing entry. Zero removes none.
//! - Connection::handle_timeout(now) supplies exactly one removal unit.
//! - Every ordinary send/batch has no expiry; timed and ordinary entries may have
//!   different charges. Charges below are observed through send_buffer_space.
//!
//! The candidate provides these two cfg(test), pub(crate) hooks:
//!   Connection::test_datagram_expiry_timer(&self) -> Option<Instant>
//!     Read the actual expiry TimerTable entry, not the outgoing index minimum.
//!     Tests call poll_timeout before this read, allowing lazy timer refresh.
//!   Connection::test_drop_oversized_datagrams(&mut self, max_payload: usize)
//!     Exercise the real MTU-pruning operation and its production timer refresh.
//!     Do not duplicate pruning logic or set a synthetic timer in this hook.
//! All queue accounting and FIFO observations use existing public APIs.
//!
//! The 1 ms lifetime only separates artificial clock instants. It is not a
//! proposed production TTL, budget, throughput target, or scheduling tolerance.
//! A single wire transmission uses the existing poll_transmit(max_datagrams=1)
//! primitive; maximum-sized payloads force different native packets.

use super::*;

const LIFETIME: Duration = Duration::from_millis(1);
const TICK: Duration = Duration::from_nanos(1);

fn connected(queue_budget: Option<usize>) -> (Pair, ConnectionHandle, ConnectionHandle) {
    assert!(
        std::env::var_os("SSLKEYLOGFILE").is_none(),
        "Pair must remain an in-memory fixture"
    );
    let mut server = server_config();
    let mut server_transport = TransportConfig::default();
    server_transport.mtu_discovery_config(None);
    server.transport = Arc::new(server_transport);
    let mut pair = Pair::new(Default::default(), server);
    let mut config = client_config();
    let mut transport = TransportConfig::default();
    transport.mtu_discovery_config(None);
    if let Some(bytes) = queue_budget {
        transport.datagram_send_buffer_size(bytes);
    }
    config.transport_config(Arc::new(transport));
    let (client, server) = pair.connect_with(config);
    assert!(!pair.drive_bounded(), "finite handshake warmup");
    assert_eq!(take_unblocked(&mut pair, client), 0);
    (pair, client, server)
}

fn take_unblocked(pair: &mut Pair, client: ConnectionHandle) -> usize {
    let mut count = 0;
    while let Some(event) = pair.client_conn_mut(client).poll() {
        match event {
            Event::DatagramsUnblocked => count += 1,
            Event::ConnectionLost { reason } => panic!("unexpected connection loss: {reason:?}"),
            _ => {}
        }
    }
    count
}

fn assert_expiry(pair: &mut Pair, client: ConnectionHandle, expected: Option<Instant>) {
    let next = pair.client_conn_mut(client).poll_timeout();
    assert_eq!(
        pair.client_conn_mut(client).test_datagram_expiry_timer(),
        expected,
        "the actual protocol expiry timer follows the indexed minimum"
    );
    if let Some(deadline) = expected {
        assert!(next.is_some_and(|next| next <= deadline));
    }
}

#[derive(Clone, Copy)]
struct Charges {
    plain: usize,
    timed: usize,
}

fn observed_charges() -> Charges {
    let (mut pair, client, _) = connected(None);
    let now = pair.time;
    let before = pair.client_datagrams(client).send_buffer_space();
    pair.client_datagrams(client)
        .send(Bytes::new(), false)
        .unwrap();
    let after_plain = pair.client_datagrams(client).send_buffer_space();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![Bytes::new()], now + LIFETIME, now)
        .unwrap();
    let after_timed = pair.client_datagrams(client).send_buffer_space();
    assert!(
        after_timed > 0,
        "measurement must not saturate advertised capacity"
    );
    let charges = Charges {
        plain: before - after_plain,
        timed: after_plain - after_timed,
    };
    assert!(
        charges.plain > 0 && charges.timed > 0,
        "empty entries consume metadata"
    );
    charges
}

fn timeout(pair: &mut Pair, client: ConnectionHandle, at: Instant, units: usize) -> usize {
    pair.time = at;
    let mut budget = units;
    pair.client_conn_mut(client)
        .handle_timeout_with_datagram_budget(at, &mut budget);
    budget
}

fn transmit_one(pair: &mut Pair, client: ConnectionHandle, at: Instant) {
    pair.time = at;
    let mut wire = Vec::new();
    let transmit = pair
        .client_conn_mut(client)
        .poll_transmit(at, 1, &mut wire)
        .expect("fixture requires one real QUIC transmission");
    assert!(transmit.segment_size.is_none());
    assert_eq!(transmit.destination, pair.server.addr);
    pair.server
        .inbound
        .push_back((at, transmit.ecn, BytesMut::from(&wire[..transmit.size])));
}

#[test]
fn datagram_expiry_admission_before_at_after_is_atomic() {
    let _guard = subscribe();
    for age in [LIFETIME - TICK, LIFETIME, LIFETIME + TICK] {
        let (mut pair, client, server) = connected(None);
        let start = pair.time;
        let deadline = start + LIFETIME;
        let now = start + age;
        let old = Bytes::from_static(b"ordinary-old");
        pair.client_datagrams(client)
            .try_send_batch(vec![old.clone()])
            .unwrap();
        let before = pair.client_datagrams(client).send_buffer_space();
        let result = pair.client_datagrams(client).try_send_batch_until(
            vec![Bytes::from_static(b"first"), Bytes::from_static(b"last")],
            deadline,
            now,
        );
        if now < deadline {
            result.unwrap();
            assert!(pair.client_datagrams(client).send_buffer_space() < before);
            assert_expiry(&mut pair, client, Some(deadline));
            assert_eq!(timeout(&mut pair, client, deadline, 2), 0);
        } else {
            assert_eq!(result, Err(SendDatagramBatchError::Expired));
            assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
            assert_expiry(&mut pair, client, None);
            pair.time = now;
        }
        assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
        assert_expiry(&mut pair, client, None);
        assert!(!pair.drive_bounded());
        assert_eq!(pair.server_datagrams(server).recv(), Some(old));
        assert_eq!(pair.server_datagrams(server).recv(), None);
    }
}

#[test]
fn datagram_expiry_timer_exact_before_at_after_releases_without_packetization() {
    let _guard = subscribe();
    for age in [LIFETIME - TICK, LIFETIME, LIFETIME + TICK] {
        let (mut pair, client, server) = connected(None);
        let start = pair.time;
        let deadline = start + LIFETIME;
        let empty = pair.client_datagrams(client).send_buffer_space();
        let sent = pair.client_conn_mut(client).stats().frame_tx.datagram;
        pair.client_datagrams(client)
            .try_send_batch_until(vec![Bytes::from_static(b"expire")], deadline, start)
            .unwrap();
        let occupied = pair.client_datagrams(client).send_buffer_space();
        assert!(occupied < empty);
        assert_expiry(&mut pair, client, Some(deadline));
        let remaining = timeout(&mut pair, client, start + age, 1);
        if age < LIFETIME {
            assert_eq!(remaining, 1);
            assert_eq!(pair.client_datagrams(client).send_buffer_space(), occupied);
            assert_expiry(&mut pair, client, Some(deadline));
            assert_eq!(timeout(&mut pair, client, deadline, 1), 0);
        } else {
            assert_eq!(remaining, 0);
        }
        assert_eq!(pair.client_datagrams(client).send_buffer_space(), empty);
        assert_expiry(&mut pair, client, None);
        assert_eq!(pair.client_conn_mut(client).stats().frame_tx.datagram, sent);
        assert_eq!(pair.server_datagrams(server).recv(), None);
        assert_eq!(
            take_unblocked(&mut pair, client),
            0,
            "batch admission registered no waiter"
        );
        assert_eq!(timeout(&mut pair, client, deadline + TICK, 1), 1);
        assert_eq!(pair.client_datagrams(client).send_buffer_space(), empty);
    }
}

#[test]
fn datagram_expiry_encode_guard_covers_transmit_before_timer_dispatch() {
    let _guard = subscribe();
    for age in [LIFETIME - TICK, LIFETIME, LIFETIME + TICK] {
        let (mut pair, client, server) = connected(None);
        let start = pair.time;
        let deadline = start + LIFETIME;
        let payload = Bytes::from_static(b"guarded");
        let sent = pair.client_conn_mut(client).stats().frame_tx.datagram;
        pair.client_datagrams(client)
            .try_send_batch_until(vec![payload.clone()], deadline, start)
            .unwrap();
        // Deliberately bypass Pair::drive_client: it may dispatch its cached timer first.
        // The runtime driver currently attempts transmission before timer dispatch.
        pair.time = start + age;
        let at = pair.time;
        let mut wire = Vec::new();
        let transmitted_packet = pair.client_conn_mut(client).poll_transmit(at, 1, &mut wire);
        if age >= LIFETIME {
            assert!(
                transmitted_packet.is_none(),
                "expired queue readiness must not generate an empty packet"
            );
        }
        if let Some(transmit) = transmitted_packet {
            assert!(transmit.segment_size.is_none());
            pair.server.inbound.push_back((
                at,
                transmit.ecn,
                BytesMut::from(&wire[..transmit.size]),
            ));
        }
        pair.drive_server();
        let transmitted = pair.client_conn_mut(client).stats().frame_tx.datagram - sent;
        if age < LIFETIME {
            assert_eq!(transmitted, 1);
            assert_eq!(pair.server_datagrams(server).recv(), Some(payload));
        } else {
            assert_eq!(
                transmitted, 0,
                "expired payload must not reach packet encoding"
            );
        }
        assert_eq!(pair.server_datagrams(server).recv(), None);
        // Cleanup may occur in poll_transmit or in the separately budgeted timer.
        timeout(&mut pair, client, deadline.max(at), 1);
        assert_expiry(&mut pair, client, None);
    }
}

#[test]
fn datagram_expiry_tail_and_equal_deadlines_obey_shared_removal_budget() {
    let _guard = subscribe();
    let charges = observed_charges();
    let (mut pair, client, server) = connected(None);
    let start = pair.time;
    let early = start + LIFETIME;
    let late = early + LIFETIME;
    let head = Bytes::from_static(b"ordinary-head");
    let late_payload = Bytes::from_static(b"later");
    let equal_payload = Bytes::from_static(b"equal");
    pair.client_datagrams(client)
        .send(head.clone(), false)
        .unwrap();
    let head_space = pair.client_datagrams(client).send_buffer_space();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![late_payload.clone()], late, start)
        .unwrap();
    pair.client_datagrams(client)
        .try_send_batch_until(
            vec![equal_payload.clone(), equal_payload.clone()],
            early,
            start,
        )
        .unwrap();
    let filled = pair.client_datagrams(client).send_buffer_space();
    assert_eq!(
        head_space - filled,
        charges.timed * 3 + late_payload.len() + equal_payload.len() * 2
    );
    assert_expiry(&mut pair, client, Some(early));
    assert_eq!(timeout(&mut pair, client, early, 0), 0);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), filled);
    assert_expiry(&mut pair, client, Some(early));
    let mut shared_budget = 1;
    pair.client_conn_mut(client)
        .handle_timeout_with_datagram_budget(early, &mut shared_budget);
    assert_eq!(shared_budget, 0);
    let after_one = filled + charges.timed + equal_payload.len();
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), after_one);
    assert_expiry(&mut pair, client, Some(early));
    pair.client_conn_mut(client)
        .handle_timeout_with_datagram_budget(early, &mut shared_budget);
    assert_eq!(
        pair.client_datagrams(client).send_buffer_space(),
        after_one,
        "same exhausted budget is not replenished"
    );
    assert_eq!(timeout(&mut pair, client, early, 1), 0);
    assert_expiry(&mut pair, client, Some(late));
    assert_eq!(timeout(&mut pair, client, late, 1), 0);
    assert_eq!(
        pair.client_datagrams(client).send_buffer_space(),
        head_space
    );
    assert_expiry(&mut pair, client, None);
    assert!(!pair.drive_bounded());
    assert_eq!(pair.server_datagrams(server).recv(), Some(head));
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_legacy_timeout_removes_one_entry_per_call() {
    let _guard = subscribe();
    let charges = observed_charges();
    let (mut pair, client, _) = connected(None);
    let start = pair.time;
    let deadline = start + LIFETIME;
    let empty = pair.client_datagrams(client).send_buffer_space();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![Bytes::new(), Bytes::new()], deadline, start)
        .unwrap();
    pair.time = deadline;
    pair.client_conn_mut(client).handle_timeout(deadline);
    assert_eq!(
        pair.client_datagrams(client).send_buffer_space(),
        empty - charges.timed
    );
    assert_expiry(&mut pair, client, Some(deadline));
    pair.client_conn_mut(client).handle_timeout(deadline);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), empty);
    assert_expiry(&mut pair, client, None);
}

#[test]
fn datagram_expiry_timer_only_wakes_blocked_legacy_sender_once() {
    let _guard = subscribe();
    let charges = observed_charges();
    let expired = Bytes::from_static(b"expired-custody");
    let budget = charges.timed + expired.len();
    assert!(
        charges.plain <= budget,
        "one empty legacy retry fits the empty queue"
    );
    let (mut pair, client, server) = connected(Some(budget));
    let start = pair.time;
    let deadline = start + LIFETIME;
    let empty = pair.client_datagrams(client).send_buffer_space();
    let sent = pair.client_conn_mut(client).stats().frame_tx.datagram;
    pair.client_datagrams(client)
        .try_send_batch_until(vec![expired], deadline, start)
        .unwrap();
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
    assert_matches!(
        pair.client_datagrams(client).send(Bytes::new(), false),
        Err(SendDatagramError::Blocked(_))
    );
    assert_eq!(take_unblocked(&mut pair, client), 0);
    assert_expiry(&mut pair, client, Some(deadline));
    // No poll_transmit, new application send, or inbound event occurs here.
    assert_eq!(timeout(&mut pair, client, deadline, 1), 0);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), empty);
    assert_eq!(pair.client_conn_mut(client).stats().frame_tx.datagram, sent);
    assert_eq!(take_unblocked(&mut pair, client), 1);
    assert_eq!(timeout(&mut pair, client, deadline + TICK, 1), 1);
    assert_eq!(take_unblocked(&mut pair, client), 0);
    assert_expiry(&mut pair, client, None);
    pair.client_datagrams(client)
        .send(Bytes::new(), false)
        .unwrap();
    assert!(!pair.drive_bounded());
    assert_eq!(pair.server_datagrams(server).recv(), Some(Bytes::new()));
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_packetization_rearms_then_cancels_earliest_timer() {
    let _guard = subscribe();
    let (mut pair, client, server) = connected(None);
    let start = pair.time;
    let first_deadline = start + LIFETIME;
    let second_deadline = first_deadline + LIFETIME;
    let size = pair.client_datagrams(client).max_size().unwrap();
    let first = Bytes::from(vec![1; size]);
    let second = Bytes::from(vec![2; size]);
    let sent = pair.client_conn_mut(client).stats().frame_tx.datagram;
    pair.client_datagrams(client)
        .try_send_batch_until(vec![first.clone()], first_deadline, start)
        .unwrap();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![second.clone()], second_deadline, start)
        .unwrap();
    assert_expiry(&mut pair, client, Some(first_deadline));
    transmit_one(&mut pair, client, first_deadline - TICK);
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram - sent,
        1
    );
    assert_expiry(&mut pair, client, Some(second_deadline));
    pair.drive_server();
    assert_eq!(pair.server_datagrams(server).recv(), Some(first));
    assert_eq!(pair.server_datagrams(server).recv(), None);
    // Explicitly dispatch the removed entry's old deadline: the surviving entry is live.
    let before = pair.client_datagrams(client).send_buffer_space();
    assert_eq!(timeout(&mut pair, client, first_deadline, 1), 1);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
    assert_expiry(&mut pair, client, Some(second_deadline));
    transmit_one(&mut pair, client, second_deadline - TICK);
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram - sent,
        2
    );
    assert_expiry(&mut pair, client, None);
    pair.drive_server();
    assert_eq!(pair.server_datagrams(server).recv(), Some(second));
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_partial_batch_expires_only_unpacketized_remainder() {
    let _guard = subscribe();
    let (mut pair, client, server) = connected(None);
    let start = pair.time;
    let deadline = start + LIFETIME;
    let size = pair.client_datagrams(client).max_size().unwrap();
    let first = Bytes::from(vec![1; size]);
    let second = Bytes::from(vec![2; size]);
    let empty = pair.client_datagrams(client).send_buffer_space();
    let sent = pair.client_conn_mut(client).stats().frame_tx.datagram;
    pair.client_datagrams(client)
        .try_send_batch_until(vec![first.clone(), second], deadline, start)
        .unwrap();
    transmit_one(&mut pair, client, deadline - TICK);
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram - sent,
        1
    );
    assert!(pair.client_datagrams(client).send_buffer_space() < empty);
    assert_expiry(&mut pair, client, Some(deadline));
    // Leave the first real encrypted packet in the Pair link queue until after expiry.
    assert_eq!(timeout(&mut pair, client, deadline, 1), 0);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), empty);
    assert_expiry(&mut pair, client, None);
    pair.time = deadline + TICK;
    pair.drive_server();
    assert_eq!(
        pair.server_datagrams(server).recv(),
        Some(first),
        "encoded packets are outside queue expiry custody"
    );
    assert_eq!(pair.server_datagrams(server).recv(), None);
    assert!(!pair.drive_bounded());
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram - sent,
        1
    );
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_legacy_eviction_removes_index_and_preserves_fifo() {
    let _guard = subscribe();
    let charges = observed_charges();
    assert!(
        charges.plain <= charges.timed,
        "ordinary entries need no larger charge than timed entries"
    );
    let size = 16;
    let (mut pair, client, server) = connected(Some(2 * (charges.timed + size)));
    let start = pair.time;
    let early = start + LIFETIME;
    let late = early + LIFETIME;
    let evicted = Bytes::from(vec![1; size]);
    let retained = Bytes::from(vec![2; size]);
    let replacement = Bytes::from(vec![3; size]);
    pair.client_datagrams(client)
        .try_send_batch_until(vec![evicted], early, start)
        .unwrap();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![retained.clone()], late, start)
        .unwrap();
    assert_expiry(&mut pair, client, Some(early));
    pair.client_datagrams(client)
        .send(replacement.clone(), true)
        .unwrap();
    assert_expiry(&mut pair, client, Some(late));
    let before = pair.client_datagrams(client).send_buffer_space();
    assert_eq!(timeout(&mut pair, client, early, 1), 1);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
    // Both survivors fit in one packet and remain live at the removed entry's deadline.
    pair.drive_client();
    assert_expiry(&mut pair, client, None);
    pair.drive_server();
    assert_eq!(pair.server_datagrams(server).recv(), Some(retained));
    assert_eq!(pair.server_datagrams(server).recv(), Some(replacement));
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_reused_slot_has_only_the_new_deadline() {
    let _guard = subscribe();
    let charges = observed_charges();
    let (mut pair, client, server) = connected(Some(charges.timed + 1));
    let start = pair.time;
    let early = start + LIFETIME;
    let late = early + LIFETIME;
    pair.client_datagrams(client)
        .try_send_batch_until(vec![Bytes::from_static(b"a")], early, start)
        .unwrap();
    assert_eq!(timeout(&mut pair, client, early, 1), 0);
    pair.client_datagrams(client)
        .try_send_batch_until(vec![Bytes::from_static(b"b")], late, early)
        .unwrap();
    assert_expiry(&mut pair, client, Some(late));
    assert_eq!(timeout(&mut pair, client, early + TICK, 1), 1);
    assert_expiry(&mut pair, client, Some(late));
    pair.drive_client();
    pair.drive_server();
    assert_eq!(
        pair.server_datagrams(server).recv(),
        Some(Bytes::from_static(b"b"))
    );
    assert_eq!(pair.server_datagrams(server).recv(), None);
    assert_expiry(&mut pair, client, None);
}

#[test]
fn datagram_expiry_mtu_pruning_rearms_and_cancels_timer() {
    let _guard = subscribe();
    let charges = observed_charges();
    let (mut pair, client, server) = connected(None);
    let start = pair.time;
    let early = start + LIFETIME;
    let late = early + LIFETIME;
    let empty = pair.client_datagrams(client).send_buffer_space();
    let head = Bytes::from_static(b"hh");
    let small = Bytes::from_static(b"ok!");
    pair.client_datagrams(client)
        .send(head.clone(), false)
        .unwrap();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![Bytes::from(vec![1; 64])], early, start)
        .unwrap();
    pair.client_datagrams(client)
        .try_send_batch_until(vec![small.clone()], late, start)
        .unwrap();
    assert_expiry(&mut pair, client, Some(early));
    // Strictly separated sizes avoid changing the pre-existing equality convention.
    pair.client_conn_mut(client)
        .test_drop_oversized_datagrams(32);
    assert_eq!(
        pair.client_datagrams(client).send_buffer_space(),
        empty - charges.plain - head.len() - charges.timed - small.len()
    );
    assert_expiry(&mut pair, client, Some(late));
    assert_eq!(timeout(&mut pair, client, early, 1), 1);
    pair.client_conn_mut(client)
        .test_drop_oversized_datagrams(1);
    // Both remaining sizes are strictly greater than 1; equality is not tested.
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), empty);
    assert_expiry(&mut pair, client, None);
    assert!(!pair.drive_bounded());
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_batch_exact_fit_or_one_byte_short_never_partially_appends() {
    let _guard = subscribe();
    let charges = observed_charges();
    let old = Bytes::from_static(b"old");
    let first = Bytes::from_static(b"first");
    let second = Bytes::from_static(b"second");
    let exact = charges.plain + old.len() + charges.timed * 2 + first.len() + second.len();
    for short in [0, 1] {
        let (mut pair, client, server) = connected(Some(exact - short));
        let start = pair.time;
        let deadline = start + LIFETIME;
        pair.client_datagrams(client)
            .try_send_batch(vec![old.clone()])
            .unwrap();
        let before = pair.client_datagrams(client).send_buffer_space();
        let result = pair.client_datagrams(client).try_send_batch_until(
            vec![first.clone(), second.clone()],
            deadline,
            start,
        );
        if short == 0 {
            result.unwrap();
            assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
            assert_expiry(&mut pair, client, Some(deadline));
        } else {
            assert_eq!(result, Err(SendDatagramBatchError::Blocked));
            assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
            assert_expiry(&mut pair, client, None);
        }
        pair.drive_client();
        pair.drive_server();
        assert_eq!(pair.server_datagrams(server).recv(), Some(old.clone()));
        if short == 0 {
            assert_eq!(pair.server_datagrams(server).recv(), Some(first.clone()));
            assert_eq!(pair.server_datagrams(server).recv(), Some(second.clone()));
        }
        assert_eq!(pair.server_datagrams(server).recv(), None);
        assert_expiry(&mut pair, client, None);
        assert_eq!(
            take_unblocked(&mut pair, client),
            0,
            "batch refusal does not register a legacy waiter"
        );
    }
}

#[test]
fn datagram_expiry_invalid_last_or_oversized_batch_leaves_no_index_entries() {
    let _guard = subscribe();
    let charges = observed_charges();
    let budget = charges.plain + 1 + charges.timed * 2;
    let (mut pair, client, server) = connected(Some(budget));
    let start = pair.time;
    let deadline = start + LIFETIME;
    pair.client_datagrams(client)
        .send(Bytes::from_static(b"a"), false)
        .unwrap();
    let before = pair.client_datagrams(client).send_buffer_space();
    let max = pair.client_datagrams(client).max_size().unwrap();
    assert_eq!(
        pair.client_datagrams(client).try_send_batch_until(
            vec![Bytes::new(), Bytes::from(vec![0; max + 1])],
            deadline,
            start,
        ),
        Err(SendDatagramBatchError::TooLarge)
    );
    let too_many = budget / charges.timed + 1;
    assert_eq!(
        pair.client_datagrams(client).try_send_batch_until(
            vec![Bytes::new(); too_many],
            deadline,
            start,
        ),
        Err(SendDatagramBatchError::BufferTooSmall)
    );
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
    assert_expiry(&mut pair, client, None);
    assert_eq!(timeout(&mut pair, client, deadline, too_many), too_many);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
    assert!(!pair.drive_bounded());
    assert_eq!(
        pair.server_datagrams(server).recv(),
        Some(Bytes::from_static(b"a"))
    );
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_expiry_none_entries_keep_fifo_and_empty_entry_accounting() {
    let _guard = subscribe();
    let charges = observed_charges();
    let expected = vec![
        Bytes::from_static(b"old"),
        Bytes::new(),
        Bytes::from_static(b"new"),
    ];
    let budget = expected.iter().map(|x| x.len() + charges.plain).sum();
    let (mut pair, client, server) = connected(Some(budget));
    let start = pair.time;
    pair.client_datagrams(client)
        .send(expected[0].clone(), false)
        .unwrap();
    pair.client_datagrams(client)
        .try_send_batch(expected[1..].to_vec())
        .unwrap();
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
    assert_expiry(&mut pair, client, None);
    assert_eq!(timeout(&mut pair, client, start + LIFETIME * 3, 3), 3);
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
    assert_eq!(
        pair.client_datagrams(client)
            .try_send_batch(vec![Bytes::new()]),
        Err(SendDatagramBatchError::Blocked)
    );
    assert!(!pair.drive_bounded());
    for payload in expected {
        assert_eq!(pair.server_datagrams(server).recv(), Some(payload));
    }
    assert_eq!(pair.server_datagrams(server).recv(), None);
    assert_eq!(
        pair.client_datagrams(client).send_buffer_space(),
        budget - charges.plain
    );
    assert_expiry(&mut pair, client, None);
}

#[test]
fn datagram_expiry_close_does_not_rearm_discarded_timer() {
    let _guard = subscribe();
    let (mut pair, client, _) = connected(None);
    let start = pair.time;
    let deadline = start + LIFETIME;
    pair.client_datagrams(client)
        .try_send_batch_until(vec![Bytes::new()], deadline, start)
        .unwrap();
    assert_expiry(&mut pair, client, Some(deadline));
    pair.client_conn_mut(client)
        .close(start, VarInt::from_u32(0), Bytes::new());
    assert_expiry(&mut pair, client, None);
    assert_expiry(&mut pair, client, None); // Repeated poll_timeout must not resurrect the index.
    assert_eq!(timeout(&mut pair, client, deadline, 1), 1);
    assert_expiry(&mut pair, client, None);
}

#[test]
fn datagram_expiry_finite_expired_prefix_does_not_prevent_reliable_stream_packet() {
    let _guard = subscribe();
    let (mut pair, client, server) = connected(None);
    let start = pair.time;
    let deadline = start + LIFETIME;
    pair.client_datagrams(client)
        .try_send_batch_until(
            vec![Bytes::new(), Bytes::new(), Bytes::new()],
            deadline,
            start,
        )
        .unwrap();
    let stream = pair.client_streams(client).open(Dir::Uni).unwrap();
    let message = b"finite reliable control";
    assert_eq!(
        pair.client_send(client, stream).write(message).unwrap(),
        message.len()
    );
    pair.client_send(client, stream).finish().unwrap();
    let sent = pair.client_conn_mut(client).stats().frame_tx.datagram;
    // No full Pair driving loop can hide a starved stream behind repeated cleanup.
    // This checks finite coexistence, not fairness under infinite datagram refill.
    transmit_one(&mut pair, client, deadline);
    assert_eq!(pair.client_conn_mut(client).stats().frame_tx.datagram, sent);
    pair.drive_server();
    assert_eq!(pair.server_datagrams(server).recv(), None);
    assert_eq!(pair.server_streams(server).accept(Dir::Uni), Some(stream));
    let mut recv = pair.server_recv(server, stream);
    let mut chunks = recv.read(false).unwrap();
    let chunk = chunks
        .next(usize::MAX)
        .unwrap()
        .expect("reliable bytes survive expiry cleanup");
    assert_eq!(chunk.offset, 0);
    assert_eq!(chunk.bytes.as_ref(), &message[..]);
    assert_matches!(chunks.next(usize::MAX), Ok(None));
    let _ = chunks.finalize();
}
