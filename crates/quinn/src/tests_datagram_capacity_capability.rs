//! Real driver/wrapper capability publication. The reset is an explicit test
//! trigger of proto path_changed, not a claimed real network migration. The
//! subsequent increase requires actual socket emission and PLPMTUD ACK input.
use super::*;
use crate::{
    Connection, DatagramCapacityChangeError, DatagramCapacityCursor, SendDatagramBatchError,
};
use std::future::poll_fn;

const QUEUE: usize = 4096; // Several native frames, enough to force atomic refusal.
const TEST_MTU: u16 = 1280; // Finite two-state witness above native initial1200.
const GUARD: Duration = Duration::from_secs(10); // Fixture failure guard, never policy.

type CapacityResult = Result<DatagramCapacityCursor, DatagramCapacityChangeError>;

fn watch_capability(
    cursor: DatagramCapacityCursor,
) -> (
    tokio::task::JoinHandle<CapacityResult>,
    tokio::sync::watch::Receiver<usize>,
) {
    let (polled, receiver) = tokio::sync::watch::channel(0);
    let task = tokio::spawn(async move {
        let mut wait = Box::pin(cursor.capability_changed());
        let mut count = 0usize;
        poll_fn(|cx| {
            let result = wait.as_mut().poll(cx);
            count = count.checked_add(1).expect("finite fixture polls");
            polled.send_replace(count);
            result
        })
        .await
    });
    (task, receiver)
}

async fn polled_at_least(receiver: &mut tokio::sync::watch::Receiver<usize>, target: usize) {
    loop {
        if *receiver.borrow_and_update() >= target {
            return;
        }
        receiver
            .changed()
            .await
            .expect("waiter remains alive until observation");
    }
}

fn size_refusals(client: &Connection) -> (DatagramCapacityCursor, DatagramCapacityCursor) {
    let maximum = client
        .datagram_capacity_cursor()
        .max_datagram_size()
        .unwrap();
    let deadline = Instant::now() + GUARD;
    let too_large = client
        .try_send_datagram_batch_until_observed(vec![Bytes::from(vec![0; maximum + 1])], deadline)
        .unwrap_err();
    assert_eq!(too_large.error, SendDatagramBatchError::TooLarge);
    // More zero-payload entries than total bytes cannot fit with positive metadata.
    let too_many = client
        .try_send_datagram_batch_until_observed(vec![Bytes::new(); QUEUE + 1], deadline)
        .unwrap_err();
    assert_eq!(too_many.error, SendDatagramBatchError::BufferTooSmall);
    (too_large.capacity, too_many.capacity)
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_live_wrapper_distinguishes_release_reset_and_probe_ack() {
    timeout(GUARD, async {
        let mut mtu = crate::MtuDiscoveryConfig::default();
        mtu.upper_bound(TEST_MTU);
        let mut config = TransportConfig::default();
        config
            .datagram_send_buffer_size(QUEUE)
            .enable_segmentation_offload(false)
            .mtu_discovery_config(Some(mtu));
        let endpoint = endpoint_with_config(config);
        let (client, server) = join!(
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost")
                .unwrap(),
            async { endpoint.accept().await.unwrap().await },
        );
        let client = client.unwrap();
        let server = server.unwrap();
        // Use the actual cursor to wait for the real probe ACK; no periodic
        // getter loop, forged maximum, or manually invoked native timeout.
        let mut current = client.datagram_capacity_cursor();
        while client.stats().path.current_mtu < TEST_MTU {
            current = current.capability_changed().await.unwrap();
        }
        assert_eq!(client.stats().path.current_mtu, TEST_MTU);
        let empty_space = client.datagram_send_buffer_space();
        let (large, many) = size_refusals(&client);
        let (large_wait, mut large_polls) = watch_capability(large.clone());
        let (many_wait, mut many_polls) = watch_capability(many.clone());
        polled_at_least(&mut large_polls, 1).await;
        polled_at_least(&mut many_polls, 1).await;
        assert!(!large_wait.is_finished() && !many_wait.is_finished());

        let data = Bytes::from(vec![b'R'; large.max_datagram_size().unwrap()]);
        let deadline = Instant::now() + GUARD;
        let mut accepted = 0usize;
        let blocked = loop {
            match client.try_send_datagram_batch_until_observed(vec![data.clone()], deadline) {
                Ok(()) => accepted += 1,
                Err(error) => {
                    assert_eq!(error.error, SendDatagramBatchError::Blocked);
                    break error.capacity;
                }
            }
        };
        assert!(accepted > 0);
        let before_data = client.stats().frame_tx.datagram;
        blocked.changed().await.unwrap();
        assert!(client.stats().frame_tx.datagram > before_data);
        polled_at_least(&mut large_polls, 2).await;
        polled_at_least(&mut many_polls, 2).await;
        assert!(
            !large_wait.is_finished(),
            "release alone must not clear TooLarge"
        );
        assert!(
            !many_wait.is_finished(),
            "release alone must not clear BufferTooSmall"
        );
        for _ in 0..accepted {
            assert_eq!(server.read_datagram().await.unwrap(), data);
        }
        assert_eq!(client.datagram_send_buffer_space(), empty_space);
        large_wait.abort();
        many_wait.abort();
        assert!(large_wait.await.unwrap_err().is_cancelled());
        assert!(many_wait.await.unwrap_err().is_cancelled());

        // Keep the native queue empty and block actual outgoing readiness, so
        // reset cannot be masked by a successful rediscovery before observation.
        let mut gate = client.test_expiry_socket_gate();
        let (large, many) = size_refusals(&client);
        let (large_wait, mut large_polls) = watch_capability(large.clone());
        let (many_wait, mut many_polls) = watch_capability(many.clone());
        polled_at_least(&mut large_polls, 1).await;
        polled_at_least(&mut many_polls, 1).await;
        let before = client.stats();
        client.test_reset_path_for_capacity_witness();
        // No manual waiter repoll or snapshot read after the trigger: the
        // actual wrapper must notify the parked tasks via the native driver.
        let reduced = large_wait.await.unwrap().unwrap();
        let reduced_many = many_wait.await.unwrap().unwrap();
        assert_eq!(client.stats().path.current_mtu, 1200);
        assert!(reduced.max_datagram_size().unwrap() < large.max_datagram_size().unwrap());
        assert!(!reduced.same_capability(&large));
        assert!(reduced.same_connection(&large));
        assert!(reduced.same_capability(&reduced_many));
        assert_eq!(client.stats().frame_tx.datagram, before.frame_tx.datagram);
        assert_eq!(client.datagram_send_buffer_space(), empty_space);

        let formerly_large = Bytes::from(vec![b'C'; reduced.max_datagram_size().unwrap() + 1]);
        let refused = client
            .try_send_datagram_batch_until_observed(vec![formerly_large.clone()], deadline)
            .unwrap_err();
        assert_eq!(refused.error, SendDatagramBatchError::TooLarge);
        let (grown_wait, mut grown_polls) = watch_capability(refused.capacity);
        polled_at_least(&mut grown_polls, 1).await;
        gate.release();
        let grown = grown_wait.await.unwrap().unwrap();
        assert!(grown.max_datagram_size().unwrap() >= formerly_large.len());
        assert!(
            client.stats().path.current_mtu > 1200,
            "actual probe ACK must raise native path MTU after the reset"
        );
        assert!(client.stats().path.sent_plpmtud_probes > before.path.sent_plpmtud_probes);
        assert_eq!(
            client.stats().frame_tx.datagram,
            before.frame_tx.datagram,
            "capability growth requires probe ACK, not DATAGRAM queue release"
        );
        client
            .try_send_datagram_batch_until_observed(vec![formerly_large.clone()], deadline)
            .unwrap();
        assert_eq!(server.read_datagram().await.unwrap(), formerly_large);
        client.close(0u32.into(), b"capacity capability witness complete");
        server.close(0u32.into(), b"capacity capability witness complete");
        endpoint.close(0u32.into(), b"capacity capability witness complete");
    })
    .await
    .expect("finite real-driver capability witness");
}
