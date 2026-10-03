//! Actual native API tests. Current-thread synchronous sections prevent the
//! driver from packetizing between a refusal and its asserted observation.
use super::*;
use crate::Connection;
use std::future::poll_fn;

struct ForwardingWake {
    count: AtomicUsize,
    task: Waker,
}

impl std::task::Wake for ForwardingWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.task.wake_by_ref();
    }
}

const CAPACITY_TEST_QUEUE: usize = 4096;
const CAPACITY_TEST_GUARD: Duration = Duration::from_secs(5);

async fn pair() -> (Endpoint, Connection, Connection) {
    let mut transport = TransportConfig::default();
    transport
        .datagram_send_buffer_size(CAPACITY_TEST_QUEUE)
        .mtu_discovery_config(None);
    let endpoint = endpoint_with_config(transport);
    let (client, server) = tokio::time::timeout(CAPACITY_TEST_GUARD, async {
        tokio::join!(
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost")
                .unwrap(),
            async { endpoint.accept().await.unwrap().await },
        )
    })
    .await
    .unwrap();
    (endpoint, client.unwrap(), server.unwrap())
}

fn fill_and_refuse(client: &Connection) -> (Bytes, Instant, crate::DatagramCapacityCursor) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let maximum = client.max_datagram_size().unwrap();
    let payload = Bytes::from(vec![b'Q'; maximum]);
    loop {
        match client.try_send_datagram_batch_until_observed(vec![payload.clone()], deadline) {
            Ok(()) => {}
            Err(error) => {
                assert_eq!(error.error, crate::SendDatagramBatchError::Blocked);
                return (payload, deadline, error.capacity);
            }
        }
    }
}

fn close(endpoint: Endpoint, client: Connection, server: Connection) {
    client.close(0u32.into(), b"capacity fixture complete");
    server.close(0u32.into(), b"capacity fixture complete");
    endpoint.close(0u32.into(), b"capacity fixture complete");
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_failed_attempt_and_admission_do_not_advance() {
    let (endpoint, client, server) = pair().await;
    let initial = client.datagram_capacity_cursor();
    assert_eq!(initial.max_datagram_size(), client.max_datagram_size());
    client.try_send_datagram_batch(vec![Bytes::new()]).unwrap();
    assert_eq!(initial, initial.current().unwrap(), "push is not release");
    let (payload, deadline, blocked) = fill_and_refuse(&client);
    assert_eq!(initial, blocked, "all successful pushes retain the cursor");
    for _ in 0..3 {
        let error = client
            .try_send_datagram_batch_until_observed(vec![payload.clone()], deadline)
            .unwrap_err();
        assert_eq!(error.error, crate::SendDatagramBatchError::Blocked);
        assert_eq!(blocked, error.capacity, "failed retry cannot self-rearm");
    }
    let mut wait = Box::pin(blocked.changed());
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(wait); // Cancellation changes neither custody nor other subscriptions.
    assert_eq!(blocked, blocked.current().unwrap());
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_release_before_first_poll_and_after_arm_are_not_lost() {
    let (endpoint, client, server) = pair().await;
    let (payload, deadline, blocked) = fill_and_refuse(&client);
    // Eviction is real custody release followed by refill under the same mutex.
    client.send_datagram(payload.clone()).unwrap();
    let newer = tokio::time::timeout(CAPACITY_TEST_GUARD, blocked.changed())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(blocked, newer);
    assert!(blocked.same_connection(&newer));
    let mut identities = std::collections::HashSet::new();
    assert!(identities.insert(blocked.identity()));
    assert!(
        !identities.insert(newer.identity()),
        "release revisions share one exact native identity"
    );
    assert!(
        identities.insert(server.datagram_capacity_cursor().identity()),
        "opposite native owner is distinct"
    );
    assert!(blocked.same_capability(&newer));
    let loser = client
        .try_send_datagram_batch_until_observed(vec![payload.clone()], deadline)
        .unwrap_err();
    assert_eq!(loser.error, crate::SendDatagramBatchError::Blocked);
    assert_eq!(
        loser.capacity, newer,
        "another contender sees current release, not a new one"
    );
    let mut a = Box::pin(newer.changed());
    let mut b = Box::pin(newer.changed());
    let mut capability = Box::pin(newer.capability_changed());
    let wake = poll_fn(|cx| {
        let record = Arc::new(ForwardingWake {
            count: AtomicUsize::new(0),
            task: cx.waker().clone(),
        });
        let waker = Waker::from(record.clone());
        let mut measured = Context::from_waker(&waker);
        assert!(a.as_mut().poll(&mut measured).is_pending());
        assert!(b.as_mut().poll(&mut measured).is_pending());
        assert!(capability.as_mut().poll(&mut measured).is_pending());
        Poll::Ready(record)
    })
    .await;
    drop(a); // One cancellation cannot remove the other native waiter.
    let wakes_before = wake.count.load(Ordering::SeqCst);
    client.send_datagram(payload.clone()).unwrap();
    assert!(
        wake.count.load(Ordering::SeqCst) > wakes_before,
        "synchronous eviction must notify registered native waiters before any driver turn"
    );
    let latest = poll_fn(|cx| match b.as_mut().poll(cx) {
        Poll::Ready(result) => Poll::Ready(result.unwrap()),
        Poll::Pending => panic!("armed release was lost"),
    })
    .await;
    assert_ne!(latest, newer);
    poll_fn(|cx| {
        assert!(capability.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(capability);
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_actual_driver_packetization_wakes_atomic_refusal() {
    let (endpoint, client, server) = pair().await;
    let (_payload, _deadline, blocked) = fill_and_refuse(&client);
    let before_tx = client.stats().frame_tx.datagram;
    let changed = tokio::time::timeout(CAPACITY_TEST_GUARD, blocked.changed())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(changed, blocked);
    assert!(
        client.stats().frame_tx.datagram > before_tx,
        "actual packetization released custody"
    );
    let received = tokio::time::timeout(CAPACITY_TEST_GUARD, server.read_datagram())
        .await
        .unwrap()
        .unwrap();
    assert!(!received.is_empty());
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_exact_connection_close_and_old_handle_do_not_alias() {
    let (endpoint, client, server) = pair().await;
    let client_cursor = client.datagram_capacity_cursor();
    let server_cursor = server.datagram_capacity_cursor();
    assert!(!client_cursor.same_connection(&server_cursor));
    assert!(!client_cursor.same_capability(&server_cursor));
    assert_ne!(client_cursor, server_cursor);
    let mut wait = Box::pin(client_cursor.changed());
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    client.close(0u32.into(), b"capacity fixture terminal");
    assert!(matches!(
        client_cursor.current(),
        Err(crate::DatagramCapacityChangeError::ConnectionLost(_))
    ));
    assert!(matches!(
        wait.await,
        Err(crate::DatagramCapacityChangeError::ConnectionLost(_))
    ));
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_wait_does_not_hold_last_application_connection_open() {
    let (endpoint, client, server) = pair().await;
    let cursor = client.datagram_capacity_cursor();
    let identity = cursor.identity();
    let mut identities = std::collections::HashSet::new();
    identities.insert(identity.clone());
    let mut wait = Box::pin(cursor.changed());
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(client);
    let result = tokio::time::timeout(CAPACITY_TEST_GUARD, wait)
        .await
        .unwrap();
    assert!(matches!(
        result,
        Err(crate::DatagramCapacityChangeError::ConnectionLost(_))
    ));
    assert!(
        identities.contains(&identity),
        "stable weak identity does not keep application ownership open"
    );
    server.close(0u32.into(), b"capacity fixture complete");
    endpoint.close(0u32.into(), b"capacity fixture complete");
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_size_refusal_is_atomic_and_release_is_not_capability() {
    let (endpoint, client, server) = pair().await;
    let cursor = client.datagram_capacity_cursor();
    let maximum = cursor.max_datagram_size().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let error = client
        .try_send_datagram_batch_until_observed(vec![Bytes::from(vec![0; maximum + 1])], deadline)
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::TooLarge);
    assert_eq!(error.capacity, cursor);
    let error = client
        .try_send_datagram_batch_until_observed(
            vec![Bytes::new(); CAPACITY_TEST_QUEUE + 1],
            deadline,
        )
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::BufferTooSmall);
    assert_eq!(error.capacity, cursor);
    assert_eq!(client.stats().frame_tx.datagram, 0);
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_batch_observed_charge_matches_queue_and_refusal_producer() {
    let (endpoint, client, server) = pair().await;
    let data = vec![
        Bytes::new(),
        Bytes::from_static(b"native-encoded-one"),
        Bytes::from_static(b"native-encoded-two"),
    ];
    let projection = crate::timed_datagram_batch_charge(
        data.iter().map(|fragment| fragment.len()).sum(),
        data.len(),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let before = client.datagram_send_buffer_space();
    client
        .try_send_datagram_batch_until(data, deadline)
        .unwrap();
    let after = client.datagram_send_buffer_space();
    assert!(after > 0, "measurement must remain above saturated zero");
    assert_eq!(projection.bytes(), Some(before - after));
    let (payload, deadline, cursor) = fill_and_refuse(&client);
    let before = client.datagram_send_buffer_space();
    let error = client
        .try_send_datagram_batch_until_observed(vec![payload.clone()], deadline)
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::Blocked);
    assert_eq!(
        error.charge,
        Some(crate::timed_datagram_batch_charge(payload.len(), 1))
    );
    assert_eq!(error.capacity, cursor);
    assert_eq!(client.datagram_send_buffer_space(), before);
    assert_eq!(
        client.try_send_datagram_batch_until(vec![payload], deadline),
        Err(crate::SendDatagramBatchError::Blocked)
    );
    assert_eq!(client.datagram_send_buffer_space(), before);
    // All checks are synchronous on this current-thread runtime: no driver turn
    // can packetize between the accounting observation and atomic refusal.
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_batch_observed_charge_absent_for_other_failures() {
    let (endpoint, client, server) = pair().await;
    let deadline = Instant::now() + Duration::from_secs(60);
    let maximum = client.max_datagram_size().unwrap();
    let before = client.datagram_send_buffer_space();
    let cursor = client.datagram_capacity_cursor();
    let error = client
        .try_send_datagram_batch_until_observed(
            vec![Bytes::new(), Bytes::from(vec![0; maximum + 1])],
            deadline,
        )
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::TooLarge);
    assert_eq!(error.charge, None);
    assert_eq!(error.capacity, cursor);
    let count = CAPACITY_TEST_QUEUE + 1;
    let error = client
        .try_send_datagram_batch_until_observed(vec![Bytes::new(); count], deadline)
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::BufferTooSmall);
    assert_eq!(
        error.charge,
        Some(crate::timed_datagram_batch_charge(0, count))
    );
    assert_eq!(error.capacity, cursor);
    assert_eq!(client.datagram_send_buffer_space(), before);
    let error = client
        .try_send_datagram_batch_until_observed(
            vec![Bytes::from(vec![0; maximum + 1])],
            Instant::now(),
        )
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::Expired);
    assert_eq!(error.charge, None);
    assert_eq!(error.capacity, cursor);
    assert_eq!(client.datagram_send_buffer_space(), before);
    client.close(0u32.into(), b"charge fixture terminal");
    let error = client
        .try_send_datagram_batch_until_observed(vec![Bytes::new()], deadline)
        .unwrap_err();
    assert!(matches!(
        error.error,
        crate::SendDatagramBatchError::ConnectionLost(_)
    ));
    assert_eq!(error.charge, None);
    close(endpoint, client, server);
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_batch_observed_charge_disabled_and_unsupported() {
    let factory = EndpointFactory::new();
    let client_endpoint = factory.endpoint();
    let mut transport = TransportConfig::default();
    transport.datagram_receive_buffer_size(None);
    let server_endpoint = factory.endpoint_with_config(transport);
    let (client, server) = tokio::time::timeout(CAPACITY_TEST_GUARD, async {
        tokio::join!(
            client_endpoint
                .connect(server_endpoint.local_addr().unwrap(), "localhost")
                .unwrap(),
            async { server_endpoint.accept().await.unwrap().await },
        )
    })
    .await
    .unwrap();
    let client = client.unwrap();
    let server = server.unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let error = client
        .try_send_datagram_batch_until_observed(vec![Bytes::new()], deadline)
        .unwrap_err();
    assert_eq!(
        error.error,
        crate::SendDatagramBatchError::UnsupportedByPeer
    );
    assert_eq!(error.charge, None);
    let error = server
        .try_send_datagram_batch_until_observed(vec![Bytes::new()], deadline)
        .unwrap_err();
    assert_eq!(error.error, crate::SendDatagramBatchError::Disabled);
    assert_eq!(error.charge, None);
    close(client_endpoint, client, server);
    server_endpoint.close(0u32.into(), b"charge fixture complete");
}
