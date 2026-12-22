use super::*;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use tokio::sync::Notify;

/// Controls only the component's input/wait adapter. Actual native packet
/// construction and H3 framing have their separate producer integration tests.
#[derive(Debug)]
pub(in crate::runtime) struct ControlledObserver {
    state: Mutex<Result<SendStreamProgress, SendStreamObservationError>>,
    custody: Mutex<quinn::SendStreamCustody>,
    custody_revision: Arc<std::sync::atomic::AtomicU64>,
    snapshots: AtomicUsize,
    changed: Notify,
    paused_snapshot: Mutex<Option<SnapshotPause>>,
}

#[derive(Debug)]
struct SnapshotPause {
    entered: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

impl ControlledObserver {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Ok(progress(0, 0))),
            custody: Mutex::new(quinn::SendStreamCustody {
                delivery: quinn::SendStreamDelivery::default(),
                min_rtt: std::time::Duration::ZERO,
            }),
            custody_revision: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            snapshots: AtomicUsize::new(0),
            changed: Notify::new(),
            paused_snapshot: Mutex::new(None),
        })
    }

    pub(super) fn snapshot(&self) -> Result<SendStreamProgress, SendStreamObservationError> {
        self.snapshots.fetch_add(1, Ordering::Relaxed);
        let snapshot = self.state.lock().unwrap().clone();
        // Pause this one already-captured observation without holding Native
        // or Product, so another real writer can observe and publish meanwhile.
        let pause = self.paused_snapshot.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause
                .resume
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("test must release paused Native observation");
        }
        snapshot
    }

    pub(in crate::runtime) fn publish(
        &self,
        value: Result<SendStreamProgress, SendStreamObservationError>,
    ) {
        let is_err = value.is_err();
        *self.state.lock().unwrap() = value;
        if is_err {
            self.custody_revision.fetch_add(1, Ordering::Release);
        }
        self.changed.notify_waiters();
    }

    /// Native acknowledgement facts; the stream's lifetime follows `state`.
    pub(super) fn custody(&self) -> Result<quinn::SendStreamCustody, SendStreamObservationError> {
        self.state.lock().unwrap().clone()?;
        Ok(*self.custody.lock().unwrap())
    }

    pub(super) fn custody_revision_handle(&self) -> Arc<std::sync::atomic::AtomicU64> {
        Arc::clone(&self.custody_revision)
    }

    pub(in crate::runtime) fn publish_custody(&self, custody: quinn::SendStreamCustody) {
        let mut current = self.custody.lock().unwrap();
        let new_loss = custody.delivery.lost_at.is_some()
            && custody.delivery.lost_at != current.delivery.lost_at;
        *current = custody;
        // Match the native stream. ACK-only progress changes the observed
        // prefix without invalidating the cached loss generation.
        if new_loss {
            self.custody_revision.fetch_add(1, Ordering::Release);
        }
    }

    pub(in crate::runtime) fn snapshot_count(&self) -> usize {
        self.snapshots.load(Ordering::Relaxed)
    }

    pub(in crate::runtime) fn pause_next_snapshot(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, observed) = std::sync::mpsc::channel();
        let (resume, resumed) = std::sync::mpsc::channel();
        assert!(
            self.paused_snapshot
                .lock()
                .unwrap()
                .replace(SnapshotPause {
                    entered,
                    resume: resumed
                })
                .is_none()
        );
        (observed, resume)
    }

    pub(super) async fn wait_until_packetized(
        &self,
        end: u64,
    ) -> Result<SendStreamProgress, SendStreamObservationError> {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            let snapshot = self.snapshot()?;
            if end > snapshot.accepted_end {
                return Err(SendStreamObservationError::UnacceptedEnd {
                    accepted_end: snapshot.accepted_end,
                });
            }
            if snapshot.first_unpacketized >= end {
                return Ok(snapshot);
            }
            changed.await;
        }
    }

    pub(super) async fn wait_until_terminated(&self) -> SendStreamObservationError {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            if let Err(error) = self.snapshot() {
                return error;
            }
            changed.await;
        }
    }
}

fn progress(accepted_end: u64, first_unpacketized: u64) -> SendStreamProgress {
    SendStreamProgress {
        accepted_end,
        first_unpacketized,
    }
}

pub(in crate::runtime) fn fixture() -> (NativeOperationCommitment, Arc<ControlledObserver>) {
    let native = ControlledObserver::new();
    let owner =
        NativeOperationCommitment::from_observer(NativeObserver::Controlled(native.clone()))
            .unwrap();
    (owner, native)
}

fn barrier(owner: &NativeOperationCommitment) -> Option<NativeCommitmentBarrier> {
    owner.capture().unwrap().barrier()
}

#[test]
fn actual_native_acceptance_blocks_without_product_settlement_or_write_metadata() {
    let (owner, native) = fixture();
    assert!(barrier(&owner).is_none());
    // A partial native write is already outstanding. No completed-operation
    // registration or Product ACK is needed to observe its accepted prefix.
    native.publish(Ok(progress(73, 0)));
    assert_eq!(barrier(&owner).unwrap().native_end(), 73);
    native.publish(Ok(progress(300, 72)));
    assert_eq!(barrier(&owner).unwrap().native_end(), 300);
    native.publish(Ok(progress(300, 299)));
    assert_eq!(barrier(&owner).unwrap().native_end(), 300);
    native.publish(Ok(progress(300, 300)));
    assert!(barrier(&owner).is_none());
}

#[tokio::test]
async fn captured_busy_view_is_conservative_and_does_not_read_native_under_product() {
    let (owner, native) = fixture();
    native.publish(Ok(progress(100, 0)));
    let captured = owner.capture().unwrap();
    native.publish(Ok(progress(100, 100)));
    assert!(barrier(&owner).is_none());
    let snapshots = native.snapshots.load(Ordering::Relaxed);
    let target = captured.barrier().unwrap();
    assert_eq!(target.native_end(), 100);
    let wait = target.wait_until_packetized();
    assert_eq!(native.snapshots.load(Ordering::Relaxed), snapshots);
    // Its earlier busy snapshot does not need a new packet event to wake.
    assert_eq!(wait.await.unwrap(), progress(100, 100));
}

#[tokio::test]
async fn exact_target_crossing_does_not_wait_for_newer_native_work_or_ack() {
    let (owner, native) = fixture();
    native.publish(Ok(progress(100, 0)));
    let mut wait = pin!(barrier(&owner).unwrap().wait_until_packetized());
    assert!(
        poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    // Existing control/repair can append native work while a new Original is
    // refused. The old target must finish, then a new capture sees that work.
    native.publish(Ok(progress(200, 100)));
    assert_eq!(wait.await.unwrap(), progress(200, 100));
    assert_eq!(barrier(&owner).unwrap().native_end(), 200);
}

#[tokio::test]
async fn independent_fifos_do_not_share_packetization_or_wait_completion() {
    let (first, first_native) = fixture();
    let (second, second_native) = fixture();
    first_native.publish(Ok(progress(100, 0)));
    second_native.publish(Ok(progress(200, 0)));
    let mut first_wait = pin!(barrier(&first).unwrap().wait_until_packetized());
    let mut second_wait = pin!(barrier(&second).unwrap().wait_until_packetized());
    assert!(
        poll_fn(|cx| Poll::Ready(first_wait.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(
        poll_fn(|cx| Poll::Ready(second_wait.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    first_native.publish(Ok(progress(100, 100)));
    assert_eq!(first_wait.await.unwrap(), progress(100, 100));
    assert!(barrier(&first).is_none());
    assert!(
        poll_fn(|cx| Poll::Ready(second_wait.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    second_native.publish(Ok(progress(200, 200)));
    assert_eq!(second_wait.await.unwrap(), progress(200, 200));
}

#[tokio::test]
async fn cancelling_one_wait_preserves_another_and_native_inventory() {
    let (owner, native) = fixture();
    native.publish(Ok(progress(100, 0)));
    let target = barrier(&owner).unwrap();
    let mut retained = pin!(target.clone().wait_until_packetized());
    assert!(
        poll_fn(|cx| Poll::Ready(retained.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    {
        let mut cancelled = pin!(target.wait_until_packetized());
        assert!(
            poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx)))
                .await
                .is_pending()
        );
    }
    assert_eq!(barrier(&owner).unwrap().native_end(), 100);
    native.publish(Ok(progress(100, 99)));
    assert!(
        poll_fn(|cx| Poll::Ready(retained.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    native.publish(Ok(progress(100, 100)));
    assert_eq!(retained.await.unwrap(), progress(100, 100));
    assert!(barrier(&owner).is_none());
}

#[tokio::test]
async fn native_terminals_fail_pending_packetization_and_future_captures() {
    for error in [
        SendStreamObservationError::ClosedStream,
        SendStreamObservationError::Stopped(quinn::VarInt::from_u32(7)),
        SendStreamObservationError::ConnectionLost(quinn::ConnectionError::LocallyClosed),
    ] {
        let (owner, native) = fixture();
        native.publish(Ok(progress(100, 0)));
        let mut wait = pin!(barrier(&owner).unwrap().wait_until_packetized());
        assert!(
            poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        native.publish(Err(error.clone()));
        assert_eq!(
            wait.await,
            Err(NativeCommitmentError::Native(error.clone()))
        );
        assert!(
            matches!(owner.capture(), Err(NativeCommitmentError::Native(actual)) if actual == error)
        );
    }
}

#[test]
fn unavailable_or_incoherent_native_input_never_becomes_empty_permission() {
    let native = ControlledObserver::new();
    native.publish(Err(SendStreamObservationError::NotEstablished));
    assert!(matches!(
        NativeOperationCommitment::from_observer(NativeObserver::Controlled(native)),
        Err(NativeCommitmentError::Native(
            SendStreamObservationError::NotEstablished
        ))
    ));
    let (owner, native) = fixture();
    native.publish(Ok(progress(100, 101)));
    assert!(matches!(
        owner.capture(),
        Err(NativeCommitmentError::InvalidNativeProgress)
    ));
    assert!(matches!(
        NativeOperationCommitment::from_observer(NativeObserver::Controlled(native.clone())),
        Err(NativeCommitmentError::InvalidNativeProgress)
    ));
    native.publish(Err(SendStreamObservationError::NotEstablished));
    assert!(matches!(
        owner.capture(),
        Err(NativeCommitmentError::Native(
            SendStreamObservationError::NotEstablished
        ))
    ));
}

#[tokio::test]
async fn idle_terminal_wait_owns_its_lifetime_and_survives_other_wait_cancellation() {
    let (owner, native) = fixture();
    let view = owner.capture().unwrap();
    assert!(view.barrier().is_none());
    let snapshots = native.snapshots.load(Ordering::Relaxed);
    let wait = view.wait_until_terminated();
    assert_eq!(native.snapshots.load(Ordering::Relaxed), snapshots);
    let mut wait = pin!(wait);
    {
        let mut cancelled = pin!(view.wait_until_terminated());
        assert!(
            poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx)))
                .await
                .is_pending()
        );
    }
    assert!(
        poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    drop(owner);
    drop(view);
    let error = SendStreamObservationError::Stopped(quinn::VarInt::from_u32(9));
    native.publish(Err(error.clone()));
    assert_eq!(wait.await, NativeCommitmentError::Native(error));
}

#[tokio::test]
async fn terminal_between_capture_and_first_poll_is_not_a_lost_wake() {
    let (owner, native) = fixture();
    native.publish(Ok(progress(100, 0)));
    let view = owner.capture().unwrap();
    let packetized = view.barrier().unwrap().wait_until_packetized();
    let terminal = view.wait_until_terminated();
    native.publish(Err(SendStreamObservationError::ClosedStream));
    assert_eq!(
        packetized.await,
        Err(NativeCommitmentError::Native(
            SendStreamObservationError::ClosedStream
        ))
    );
    assert_eq!(
        terminal.await,
        NativeCommitmentError::Native(SendStreamObservationError::ClosedStream)
    );
}

#[test]
fn terminal_observer_error_clears_cached_carrier_custody() {
    use quinn::{SendStreamCustody, SendStreamDelivery};
    use std::time::{Duration, Instant};

    let (owner, native) = fixture();
    let now = Instant::now();
    native.publish(Ok(progress(200, 200)));
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: 200,
            acked_end: 100,
            acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(20),
    });
    assert!(
        owner.capture().is_ok(),
        "live observer capture refreshes cached custody"
    );
    assert!(
        owner.cached_carrier_custody().is_some(),
        "live stream must expose cached custody before termination"
    );

    native.publish(Err(SendStreamObservationError::ClosedStream));
    assert!(
        owner.capture().is_err(),
        "closed observer capture must surface terminal error"
    );
    assert!(
        owner.cached_carrier_custody().is_none(),
        "terminal observer error on capture must invalidate stale cached custody"
    );

    // Also verify carrier_custody() clears cached state on terminal error.
    let (owner2, native2) = fixture();
    native2.publish(Ok(progress(200, 200)));
    native2.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: 200,
            acked_end: 100,
            acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(20),
    });
    assert!(owner2.carrier_custody().is_some());
    assert!(owner2.cached_carrier_custody().is_some());
    native2.publish(Err(SendStreamObservationError::Stopped(
        quinn::VarInt::from_u32(1),
    )));
    assert!(owner2.carrier_custody().is_none());
    assert!(
        owner2.cached_carrier_custody().is_none(),
        "terminal observer error on carrier_custody must invalidate stale cached custody"
    );

    // Also verify stage() clears cached state on terminal error.
    let sample_frame = crate::protocol::Frame::StreamData {
        stream_id: crate::protocol::StreamId(1),
        offset: 0,
        payload: bytes::Bytes::from_static(b"hello"),
    };
    let (owner3, native3) = fixture();
    native3.publish(Ok(progress(200, 200)));
    native3.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: 200,
            acked_end: 100,
            acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(20),
    });
    assert!(owner3.capture().is_ok());
    assert!(owner3.cached_carrier_custody().is_some());
    native3.publish(Err(SendStreamObservationError::ClosedStream));
    owner3.stage(&sample_frame);
    assert!(
        owner3.cached_carrier_custody().is_none(),
        "terminal observer error on stage must invalidate stale cached custody"
    );

    // Also verify record_written() clears cached state on terminal error.
    let (owner4, native4) = fixture();
    native4.publish(Ok(progress(200, 200)));
    native4.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: 200,
            acked_end: 100,
            acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(20),
    });
    assert!(owner4.capture().is_ok());
    assert!(owner4.cached_carrier_custody().is_some());
    native4.publish(Err(SendStreamObservationError::ClosedStream));
    owner4.record_written(std::slice::from_ref(&sample_frame));
    assert!(
        owner4.cached_carrier_custody().is_none(),
        "terminal observer error on record_written must invalidate stale cached custody"
    );
}
