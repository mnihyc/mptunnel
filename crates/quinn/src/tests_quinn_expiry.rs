//! Task-local live-driver draft, 2026-10-03. NOT built or executed.
//! Intended as a child of quinn/src/tests.rs; uses its real loopback endpoint.
//! Requires Tokio test-util (pause/advance/resume) and the separate cfg(test) hooks.

use super::*;
use std::future::poll_fn;
use std::sync::mpsc as std_mpsc;

// A finite test queue, not a production policy. The number of frames is derived
// from observed entry accounting and the negotiated path's max datagram size.
const QUEUE_BYTES: usize = 16 * 1024;
// Only advances virtual time after the real handshake. No claim about ideal TTL.
const CUSTODY_LIFETIME: Duration = Duration::from_secs(1);
// Failure guard for the whole loopback fixture; independent of Tokio's paused clock.
const WALL_GUARD: Duration = Duration::from_secs(20);

struct WallWatchdog {
    cancel: Option<std_mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for WallWatchdog {
    fn drop(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            let _ = cancel.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn wall_bounded<T>(future: impl Future<Output = T>) -> T {
    let (cancel_tx, cancel_rx) = std_mpsc::channel();
    let (elapsed_tx, elapsed_rx) = tokio::sync::oneshot::channel();
    let thread = std::thread::spawn(move || {
        if matches!(
            cancel_rx.recv_timeout(WALL_GUARD),
            Err(std_mpsc::RecvTimeoutError::Timeout)
        ) {
            let _ = elapsed_tx.send(());
        }
    });
    let _watchdog = WallWatchdog {
        cancel: Some(cancel_tx),
        thread: Some(thread),
    };
    tokio::select! {
        result = future => result,
        result = elapsed_rx => {
            result.expect("watchdog stayed alive");
            panic!("live-driver expiry fixture exceeded its real-time guard");
        }
    }
}

struct PausedClock(bool);

impl PausedClock {
    fn begin() -> Self {
        tokio::time::pause();
        Self(true)
    }
    fn resume(&mut self) {
        if self.0 {
            tokio::time::resume();
            self.0 = false;
        }
    }
}

impl Drop for PausedClock {
    fn drop(&mut self) {
        self.resume();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn datagram_expiry_live_timer_releases_capacity_while_socket_stays_blocked() {
    run_datagram_expiry_capacity_fixture(false).await;
}

async fn run_datagram_expiry_capacity_fixture(observed_batch: bool) {
    let _guard = subscribe();
    wall_bounded(async {
        let mut transport = TransportConfig::default();
        transport
            .datagram_send_buffer_size(QUEUE_BYTES)
            .enable_segmentation_offload(false)
            .mtu_discovery_config(None);
        let endpoint = endpoint_with_config(transport);
        let (client, server) = tokio::join!(
            endpoint
                .connect(endpoint.local_addr().unwrap(), "localhost")
                .unwrap(),
            async { endpoint.accept().await.unwrap().await },
        );
        let client = client.unwrap();
        let server = server.unwrap();

        // Real loopback handshake and acknowledged reliable warmup, before pause.
        // Pending ACK-only work is allowed and handled by the socket gate below.
        tokio::join!(
            async {
                let (mut send, mut recv) = client.open_bi().await.unwrap();
                send.write_all(b"warmup").await.unwrap();
                send.finish().unwrap();
                assert_eq!(recv.read_to_end(16).await.unwrap(), b"ready");
                assert_eq!(send.stopped().await.unwrap(), None);
            },
            async {
                let (mut send, mut recv) = server.accept_bi().await.unwrap();
                assert_eq!(recv.read_to_end(16).await.unwrap(), b"warmup");
                send.write_all(b"ready").await.unwrap();
                send.finish().unwrap();
                assert_eq!(send.stopped().await.unwrap(), None);
            },
        );

        let mut clock = PausedClock::begin();
        let mut gate = client.test_expiry_socket_gate();
        let base = gate.snapshot();
        let received_before = server.stats().frame_rx.datagram;
        assert!(!base.connection_failed);
        let empty_space = base.queue_space;
        let plain_charge = QUEUE_BYTES - empty_space;
        assert!(plain_charge > 0);
        let maximum = client.max_datagram_size().unwrap();
        let first = Bytes::from(vec![b'A'; maximum]);
        let tail = Bytes::from(vec![b'E'; maximum]);
        let fresh = Bytes::from(vec![b'F'; maximum]);
        let start = tokio::time::Instant::now();
        let deadline = start + CUSTODY_LIFETIME;
        let native_deadline = deadline.into_std();
        assert_eq!(base.now, start.into_std(), "same paused runtime clock");

        // No await: the current-thread driver cannot run between these admissions.
        client
            .try_send_datagram_batch_until(vec![first.clone()], native_deadline)
            .unwrap();
        let after_first = client.datagram_send_buffer_space();
        assert!(
            after_first > 0,
            "entry-charge measurement must not saturate"
        );
        let timed_full_charge = empty_space - after_first;
        let timed_metadata = timed_full_charge - maximum;
        assert!(timed_metadata > 0);
        let full_frames = QUEUE_BYTES / timed_full_charge;
        assert!(
            full_frames >= 3,
            "fixture needs a full-frame tail behind the first frame"
        );
        let mut remaining = vec![tail.clone(); full_frames - 1];
        let residue = QUEUE_BYTES % timed_full_charge;
        if residue >= timed_metadata {
            remaining.push(Bytes::from(vec![b'e'; residue - timed_metadata]));
        }
        client
            .try_send_datagram_batch_until(remaining, native_deadline)
            .unwrap();
        assert!(client.datagram_send_buffer_space() < maximum);

        let mut blocked_count = 0;
        let held = loop {
            blocked_count = gate.blocked_after(blocked_count).await;
            let snapshot = gate.snapshot();
            assert!(!snapshot.connection_failed);
            assert!(
                snapshot.now < native_deadline,
                "gate must be installed before expiry"
            );
            assert!(snapshot.buffered_wire.is_some());
            assert_eq!(snapshot.buffered_segments, 1, "GSO is disabled");
            match snapshot.datagrams_encoded - base.datagrams_encoded {
                0 => gate.permit_one_buffered_control(),
                1 => break snapshot,
                other => panic!("fixture encoded {other} DATAGRAM frames before socket blocking"),
            }
        };
        assert_eq!(server.stats().frame_rx.datagram, received_before);
        assert_eq!(held.datagrams_encoded - base.datagrams_encoded, 1);
        assert!(
            held.buffered_wire.is_some(),
            "the first encrypted transmit is retained"
        );
        assert!(
            held.queue_space >= maximum,
            "first packetization really freed a full entry"
        );

        // Refill exactly the entry freed by real first packetization. Without this
        // refill a legacy max-sized waiter could succeed before the expiry timer.
        client
            .try_send_datagram_batch_until(vec![Bytes::from(vec![b'R'; maximum])], native_deadline)
            .unwrap();
        assert!(client.datagram_send_buffer_space() < maximum);
        let (armed_tx, armed_rx) = tokio::sync::oneshot::channel();
        let waiting_client = client.clone();
        let fresh_for_waiter = fresh.clone();
        let waiter = tokio::spawn(async move {
            let mut armed_tx = Some(armed_tx);
            // The fresh response's fixed deadline is distinct from old entries'
            // expiry; neither branch renews it while waiting for native capacity.
            let fresh_deadline = native_deadline + CUSTODY_LIFETIME;
            let result: Result<(), String> = if observed_batch {
                let refusal = waiting_client.try_send_datagram_batch_until_observed(
                    vec![fresh_for_waiter.clone()], fresh_deadline,
                ).unwrap_err();
                assert_eq!(refusal.error, crate::SendDatagramBatchError::Blocked);
                let mut wait = Box::pin(refusal.capacity.changed());
                poll_fn(|cx| {
                    let result = wait.as_mut().poll(cx);
                    if let Some(armed) = armed_tx.take() {
                        assert!(result.is_pending(), "atomic cursor must actually park");
                        let _ = armed.send(());
                    }
                    result
                }).await.expect("independent native expiry published capacity");
                waiting_client.try_send_datagram_batch_until_observed(
                    vec![fresh_for_waiter], fresh_deadline,
                ).map_err(|error| format!("{error:?}"))
            } else {
                let mut wait = Box::pin(waiting_client.send_datagram_wait(fresh_for_waiter));
                poll_fn(|cx| {
                    let result = wait.as_mut().poll(cx);
                    if let Some(armed) = armed_tx.take() {
                        assert!(result.is_pending(), "legacy sender must actually wait for capacity");
                        let _ = armed.send(());
                    }
                    result
                }).await.map_err(|error| format!("{error:?}"))
            };
            (tokio::time::Instant::now(), result)
        });
        armed_rx
            .await
            .expect("sender reached its first Pending poll");
        assert!(!waiter.is_finished());
        let armed = gate.snapshot();
        assert!(armed.now < native_deadline);
        assert_eq!(armed.datagrams_encoded - base.datagrams_encoded, 1);
        assert_eq!(armed.datagrams_encoded, held.datagrams_encoded);
        assert!(armed.buffered_wire.is_some());
        assert_eq!(armed.buffered_segments, 1);
        assert_eq!(armed.buffered_wire, held.buffered_wire);
        assert_eq!(server.stats().frame_rx.datagram, received_before);

        // This is the proof boundary: no newly initiated application send, queue inspection,
        // connection wake hook, fake protocol timeout, or packetization call occurs
        // until the real blocked sender reports completion. Its own actual Tokio
        // waker must be notified by the live driver's expiry/capacity event.
        let until = deadline.duration_since(tokio::time::Instant::now());
        tokio::time::advance(until).await;
        let (admitted_at, result) = waiter.await.expect("waiter task completed without panic");
        result.expect("capacity became available while the socket remained gated");
        assert!(admitted_at >= deadline);
        let expired = gate.snapshot();
        assert!(!expired.connection_failed);
        assert_eq!(
            expired.datagrams_encoded - base.datagrams_encoded,
            1,
            "no additional DATAGRAM encoding occurred while expiry released capacity"
        );
        assert_eq!(expired.datagrams_encoded, held.datagrams_encoded);
        assert!(
            expired.buffered_wire.is_some(),
            "encoded first packet remains outside queue expiry"
        );
        assert_eq!(
            expired.buffered_wire, held.buffered_wire,
            "the same encoded packet stays buffered"
        );
        assert_eq!(expired.buffered_segments, 1);
        assert_eq!(
            expired.queue_space,
            empty_space - if observed_batch { timed_metadata } else { plain_charge } - maximum,
            "all timed entries expired; only the ordinary newly admitted frame remains"
        );
        assert_eq!(server.stats().frame_rx.datagram, received_before);

        clock.resume();
        // Add finite reliable control only after autonomous capacity release was proven.
        let mut control = client.open_uni().await.unwrap();
        control.write_all(b"control-after-expiry").await.unwrap();
        control.finish().unwrap();
        gate.release();
        let (datagrams, ()) = tokio::join!(
            async {
                let a = server.read_datagram().await.unwrap();
                let b = server.read_datagram().await.unwrap();
                [a, b]
            },
            async {
                let mut recv = server.accept_uni().await.unwrap();
                assert_eq!(recv.read_to_end(64).await.unwrap(), b"control-after-expiry");
                assert_eq!(control.stopped().await.unwrap(), None);
            },
        );
        assert!(
            (datagrams[0] == first && datagrams[1] == fresh)
                || (datagrams[1] == first && datagrams[0] == fresh)
        );
        assert_eq!(client.stats().frame_tx.datagram - base.datagrams_encoded, 2);
        assert_eq!(server.stats().frame_rx.datagram - received_before, 2);
        assert_eq!(client.datagram_send_buffer_space(), empty_space);
        let mut no_more = Box::pin(server.read_datagram());
        poll_fn(|cx| {
            assert!(
                no_more.as_mut().poll(cx).is_pending(),
                "no expired tail was received"
            );
            Poll::Ready(())
        })
        .await;
        drop(no_more);
        client.close(0u32.into(), b"expiry fixture complete");
        server.close(0u32.into(), b"expiry fixture complete");
        endpoint.close(0u32.into(), b"expiry fixture complete");
    })
    .await;
}

// The observed-batch branch of the existing gated-socket fixture below uses
// no legacy sender arm. It must therefore receive the new native publisher's
// expiry wake while frame_tx and the retained encrypted transmit stay fixed.
#[tokio::test(flavor = "current_thread")]
async fn datagram_capacity_live_expiry_wakes_atomic_refusal_without_legacy_waiter() {
    run_datagram_expiry_capacity_fixture(true).await;
}
