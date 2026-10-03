//! Queue-charge projection versus actual atomic preflight and custody accounting.
//! Draft staged without compilation or execution. No synthetic native refusal.
use super::*;

fn connected(queue_budget: Option<usize>) -> (Pair, ConnectionHandle, ConnectionHandle) {
    assert!(std::env::var_os("SSLKEYLOGFILE").is_none());
    let mut pair = Pair::default();
    let mut config = client_config();
    let mut transport = TransportConfig::default();
    transport.mtu_discovery_config(None);
    if let Some(bytes) = queue_budget {
        transport.datagram_send_buffer_size(bytes);
    }
    config.transport_config(Arc::new(transport));
    let (client, server) = pair.connect_with(config);
    (pair, client, server)
}

fn observed_charge(data: Vec<Bytes>) -> usize {
    let (mut pair, client, _) = connected(None);
    let now = pair.time;
    let before = pair.client_datagrams(client).send_buffer_space();
    pair.client_datagrams(client)
        .try_send_batch_until(data, now + Duration::from_secs(60), now)
        .unwrap();
    let after = pair.client_datagrams(client).send_buffer_space();
    assert!(after > 0, "capacity observation must not saturate");
    before - after
}

#[test]
fn datagram_batch_charge_projection_matches_actual_native_custody() {
    let _guard = subscribe();
    for data in [
        vec![],
        vec![Bytes::new()],
        vec![Bytes::new(), Bytes::new(), Bytes::new()],
        vec![Bytes::from_static(b"encoded-one")],
        vec![
            Bytes::new(),
            Bytes::from_static(b"first"),
            Bytes::from_static(b"last"),
        ],
    ] {
        let projection = timed_datagram_batch_charge(
            data.iter().map(|fragment| fragment.len()).sum(),
            data.len(),
        );
        assert_eq!(projection.bytes(), Some(observed_charge(data)));
        assert!(!projection.is_overflow());
    }
}

#[test]
fn datagram_batch_charge_refusals_preserve_old_entries_and_legacy_errors() {
    let _guard = subscribe();
    let old = Bytes::from_static(b"older");
    let data = vec![
        Bytes::new(),
        Bytes::from_static(b"encoded-first"),
        Bytes::from_static(b"encoded-last"),
    ];
    let required = observed_charge(data.clone());
    let projection =
        timed_datagram_batch_charge(data.iter().map(|fragment| fragment.len()).sum(), data.len());
    assert_eq!(projection.bytes(), Some(required));
    let old_charge = old.len() + Connection::test_outgoing_datagram_overhead(false);
    for (budget, expected) in [
        (required - 1, SendDatagramBatchError::BufferTooSmall),
        (required + old_charge - 1, SendDatagramBatchError::Blocked),
    ] {
        let (mut pair, client, server) = connected(Some(budget));
        pair.client_datagrams(client)
            .send(old.clone(), false)
            .unwrap();
        let before = pair.client_datagrams(client).send_buffer_space();
        let now = pair.time;
        let deadline = now + Duration::from_secs(60);
        let (error, charge) = pair
            .client_datagrams(client)
            .try_send_batch_until_with_charge(data.clone(), deadline, now)
            .unwrap_err();
        assert_eq!(error, expected);
        assert_eq!(charge, Some(projection));
        assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
        assert_eq!(
            pair.client_datagrams(client)
                .try_send_batch_until(data.clone(), deadline, now),
            Err(expected)
        );
        assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
        assert!(!pair.drive_bounded());
        assert_eq!(pair.server_datagrams(server).recv(), Some(old.clone()));
        assert_eq!(pair.server_datagrams(server).recv(), None);
    }
    // Exact fit still commits the whole original FIFO batch, including an empty entry.
    let (mut pair, client, server) = connected(Some(required + old_charge));
    pair.client_datagrams(client)
        .send(old.clone(), false)
        .unwrap();
    let now = pair.time;
    pair.client_datagrams(client)
        .try_send_batch_until_with_charge(data.clone(), now + Duration::from_secs(60), now)
        .unwrap();
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
    assert!(!pair.drive_bounded());
    for expected in std::iter::once(old).chain(data) {
        assert_eq!(pair.server_datagrams(server).recv(), Some(expected));
    }
    assert_eq!(pair.server_datagrams(server).recv(), None);
}

#[test]
fn datagram_batch_charge_validation_failures_have_no_charge() {
    let _guard = subscribe();
    let (mut pair, client, _) = connected(Some(1));
    let maximum = pair.client_datagrams(client).max_size().unwrap();
    let now = pair.time;
    let data = vec![Bytes::new(), Bytes::from(vec![0; maximum + 1])];
    // The valid prefix already exceeds this queue budget. TooLarge still wins:
    // total-budget rejection follows all representable per-fragment validation.
    assert_eq!(
        pair.client_datagrams(client)
            .try_send_batch_until_with_charge(data.clone(), now + Duration::from_secs(60), now),
        Err((SendDatagramBatchError::TooLarge, None))
    );
    assert_eq!(
        pair.client_datagrams(client).try_send_batch_until(
            data.clone(),
            now + Duration::from_secs(60),
            now
        ),
        Err(SendDatagramBatchError::TooLarge)
    );
    assert_eq!(
        pair.client_datagrams(client)
            .try_send_batch_until_with_charge(data.clone(), now, now),
        Err((SendDatagramBatchError::Expired, None))
    );
    assert_eq!(
        pair.client_datagrams(client)
            .try_send_batch_until(data, now, now),
        Err(SendDatagramBatchError::Expired)
    );
    assert_eq!(pair.client_datagrams(client).send_buffer_space(), 0);
    assert_eq!(
        pair.client_conn_mut(client).test_datagram_expiry_timer(),
        None
    );
}

#[test]
fn datagram_batch_charge_disabled_and_unsupported_have_no_charge() {
    let _guard = subscribe();
    assert!(std::env::var_os("SSLKEYLOGFILE").is_none());
    let server_config = ServerConfig {
        transport: Arc::new(TransportConfig {
            datagram_receive_buffer_size: None,
            ..TransportConfig::default()
        }),
        ..server_config()
    };
    let mut pair = Pair::new(Default::default(), server_config);
    let (client, server) = pair.connect();
    let now = pair.time;
    let deadline = now + Duration::from_secs(60);
    assert_eq!(
        pair.client_datagrams(client)
            .try_send_batch_until_with_charge(vec![Bytes::new()], deadline, now),
        Err((SendDatagramBatchError::UnsupportedByPeer, None))
    );
    assert_eq!(
        pair.server_datagrams(server)
            .try_send_batch_until_with_charge(vec![Bytes::new()], deadline, now),
        Err((SendDatagramBatchError::Disabled, None))
    );
    assert_eq!(
        pair.server_datagrams(server)
            .try_send_batch_until_with_charge(vec![Bytes::new()], now, now),
        Err((SendDatagramBatchError::Expired, None)),
        "existing expiry-before-disabled precedence"
    );
}

#[test]
fn datagram_batch_charge_projection_overflow_is_explicit() {
    let metadata = Connection::test_outgoing_datagram_overhead(true);
    assert!(metadata > 1);
    let zero = timed_datagram_batch_charge(0, 0);
    assert_eq!(zero.bytes(), Some(0));
    assert!(!zero.is_overflow());
    let exact = timed_datagram_batch_charge(usize::MAX - metadata, 1);
    assert_eq!(exact.bytes(), Some(usize::MAX));
    assert!(!exact.is_overflow());
    let addition_overflow = timed_datagram_batch_charge(usize::MAX - metadata + 1, 1);
    assert_eq!(addition_overflow.bytes(), None);
    assert!(addition_overflow.is_overflow());
    let count = usize::MAX / metadata;
    assert_eq!(
        timed_datagram_batch_charge(0, count).bytes(),
        Some(count * metadata)
    );
    let multiplication_overflow = timed_datagram_batch_charge(0, count + 1);
    assert_eq!(multiplication_overflow.bytes(), None);
    assert!(multiplication_overflow.is_overflow());
    // These arithmetic boundaries allocate no impossible near-usize::MAX batch.
    // Actual refusal propagation is covered with real representable batches above.
}
