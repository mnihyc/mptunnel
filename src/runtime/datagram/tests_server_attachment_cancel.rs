//! Actual OPEN cancellation after worker retention, with a test-only scheduling hold.
use super::*;
use std::task::Poll;

// Self-waking Pending keeps the actual worker/socket runnable and prevents
// paused Tokio time from auto-advancing. The real five-second watchdog is a
// fixture failure bound, never a Product deadline or owner work quantum.
async fn bounded<F: Future>(work: F) -> F::Output {
    let started = std::time::Instant::now();
    tokio::pin!(work);
    std::future::poll_fn(|cx| {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "held Attach fixture stalled"
        );
        match work.as_mut().poll(cx) {
            Poll::Ready(value) => Poll::Ready(value),
            Poll::Pending => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    })
    .await
}

async fn observed(
    probe: &ServerHeldAttachTestProbe,
    condition: impl Fn(HeldAttachTestSnapshot) -> bool,
) -> HeldAttachTestSnapshot {
    bounded(async {
        loop {
            let changed = probe.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let snapshot = probe.snapshot();
            if condition(snapshot) {
                return snapshot;
            }
            changed.await;
        }
    })
    .await
}

async fn until(condition: impl Fn() -> bool) {
    bounded(std::future::poll_fn(|_| {
        if condition() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }))
    .await
}

struct Paused;
impl Paused {
    fn new() -> Self {
        tokio::time::pause();
        Self
    }
}
impl Drop for Paused {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}

fn install_hold(slot: &ServerDatagramFlowSlot) -> Arc<ServerHeldAttachTestProbe> {
    let probe = Arc::new(ServerHeldAttachTestProbe::default());
    assert!(
        slot.held_attach_probe
            .lock()
            .unwrap()
            .replace(probe.clone())
            .is_none()
    );
    probe
}

fn opening_request(
    session_id: SessionId,
    flow_id: DatagramFlowId,
    target: std::net::SocketAddr,
    commands: ReliablePathCommandSender,
) -> TestServerDatagramOpenRequest {
    TestServerDatagramOpenRequest {
        session_id,
        flow_id,
        target: TargetAddr::Ip(target),
        commands,
        principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
    }
}

async fn warm_target(
    flow: &AcceptedServerDatagramFlow,
    target: &UdpSocket,
    id: u64,
) -> std::net::SocketAddr {
    assert_eq!(
        bounded(flow.send(ServerDatagramRequest {
            datagram_id: DatagramId(id),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"warm target"),
        }))
        .await
        .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let mut packet = [0; 64];
    let (len, peer) = bounded(target.recv_from(&mut packet)).await.unwrap();
    assert_eq!(&packet[..len], b"warm target");
    peer
}

async fn take_actual_response(
    receiver: &mut crate::runtime::path::commands::ReliablePathCommandReceivers,
    flow_id: DatagramFlowId,
    expected_id: u64,
    expected_payload: &'static [u8],
) -> Instant {
    let command = bounded(recv_reliable_path_command(receiver)).await.unwrap();
    let bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        mut settlement,
    } = command
    else {
        panic!("actual worker response custody");
    };
    assert!(
        matches!(frame, Frame::DatagramData { flow_id: actual, datagram_id, payload, .. }
        if actual == flow_id && datagram_id == DatagramId(expected_id) && payload.as_ref() == expected_payload)
    );
    // Explicit writer stand-in on actual Product command custody. This is not
    // a native-wire delivery claim. No response ACK removes the cached row.
    assert!(settlement.try_start(expires_at));
    settlement.admitted();
    receiver.release_pending_command_bytes(bytes);
    expires_at
}

#[tokio::test]
async fn cancelled_worker_held_attach_preserves_response_service_and_expiry() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = target.local_addr().unwrap();
    let retention = crate::config::SessionConfig::default().retention_timeout;
    // Existing helper disables independent Product idle to isolate response
    // expiry. Session retention uses the actual default; not all lifetimes do.
    let datagrams = test_server_datagram_port_with_retention(RuntimeTelemetry::new(8), retention);
    let session = SessionId(981);
    let flow_id = DatagramFlowId(982);
    let (commands_a, mut receiver_a) = reliable_path_command_channels(1);
    let anchor = bounded(datagrams.open(opening_request(session, flow_id, address, commands_a)))
        .await
        .unwrap();
    let peer = warm_target(&anchor, &target, 0).await;
    let slot = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
    let baseline_counts = *slot.response_inventory_at_ack.lock().unwrap();
    assert_eq!(baseline_counts, Some([1, 1, 1, 0]));
    let probe = install_hold(&slot);
    let (commands_b, mut receiver_b) = reliable_path_command_channels(1);
    let mut opening =
        Box::pin(datagrams.open(opening_request(session, flow_id, address, commands_b)));
    let held = bounded(async {
        tokio::select! {
            result = &mut opening => panic!("held OPEN acknowledged unexpectedly: {result:?}"),
            snapshot = observed(&probe, |s| s.stage == HeldAttachTestStage::Held && s.fence_reached) => snapshot,
        }
    }).await;
    assert_eq!(held.inventory, [1, 1, 1, 0]);
    assert_eq!(slot.attachments.load(Ordering::Acquire), 2);
    assert_eq!(slot.open_waiters.load(Ordering::Acquire), 1);
    assert_eq!(
        *slot.response_inventory_at_ack.lock().unwrap(),
        baseline_counts
    );

    let _clock = Paused::new();
    let created = Instant::now();
    bounded(target.send_to(b"independent while held", peer))
        .await
        .unwrap();
    let deadline =
        take_actual_response(&mut receiver_a, flow_id, 0, b"independent while held").await;
    assert_eq!(Instant::now(), created);
    assert_eq!(deadline, created + retention);
    let cached = observed(&probe, |s| {
        s.stage == HeldAttachTestStage::Held && s.retained_responses == 1
    })
    .await;
    assert_eq!(cached.response_bytes, b"independent while held".len());

    tokio::time::advance(deadline - Instant::now()).await;
    let expired = observed(&probe, |s| {
        s.stage == HeldAttachTestStage::Held && s.retained_responses == 0
    })
    .await;
    assert_eq!(Instant::now(), deadline);
    assert_eq!(
        expired.response_bytes, 0,
        "actual worker cache retirement, not guard self-expiry"
    );
    assert_eq!(expired.inventory, [1, 1, 1, 0]);
    assert!(expired.fence_reached);
    bounded(target.send_to(b"after expiry while held", peer))
        .await
        .unwrap();
    assert_eq!(
        take_actual_response(&mut receiver_a, flow_id, 1, b"after expiry while held").await,
        deadline + retention
    );

    drop(opening); // Actual OPEN receiver, typed lifetime and demand owners Drop.
    let cancelled = observed(&probe, |s| s.stage == HeldAttachTestStage::Cancelled).await;
    assert!(
        !cancelled.fence_reached,
        "the retained finite sentinel was cancelled"
    );
    assert_eq!(cancelled.inventory, [1, 1, 1, 0]);
    until(|| {
        slot.attachments.load(Ordering::Acquire) == 1
            && slot.open_waiters.load(Ordering::Acquire) == 0
    })
    .await;
    assert_eq!(
        *slot.response_inventory_at_ack.lock().unwrap(),
        baseline_counts
    );
    assert!(
        try_recv_reliable_path_command(&mut receiver_b).is_none(),
        "never-admitted attachment received no command"
    );
    assert!(!slot.retired.load(Ordering::Acquire));

    let (commands_c, _receiver_c) = reliable_path_command_channels(1);
    let successor = bounded(datagrams.open(opening_request(session, flow_id, address, commands_c)))
        .await
        .unwrap();
    assert_eq!(
        *slot.response_inventory_at_ack.lock().unwrap(),
        Some([2, 2, 1, 0])
    );
    assert!(Arc::ptr_eq(
        &slot,
        &datagrams.service.flows.lock().unwrap()[&(session, flow_id)]
    ));
    assert_eq!(
        warm_target(&successor, &target, 1).await,
        peer,
        "same retained target socket"
    );
    datagrams.inner.retire_session(session);
    until(|| {
        !datagrams
            .service
            .flows
            .lock()
            .unwrap()
            .contains_key(&(session, flow_id))
    })
    .await;
    drop(successor);
    drop(anchor);
}

#[tokio::test]
async fn session_retirement_cleans_actual_worker_held_attach() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = target.local_addr().unwrap();
    let datagrams = test_server_datagram_port(RuntimeTelemetry::new(8));
    let session = SessionId(983);
    let flow_id = DatagramFlowId(984);
    let (commands_a, _receiver_a) = reliable_path_command_channels(1);
    let anchor = bounded(datagrams.open(opening_request(session, flow_id, address, commands_a)))
        .await
        .unwrap();
    let slot = datagrams.service.flows.lock().unwrap()[&(session, flow_id)].clone();
    let baseline_counts = *slot.response_inventory_at_ack.lock().unwrap();
    let available_before_send = slot.request_slots.available_permits();
    assert!(available_before_send > 0);
    let gate = Arc::new(ServerTargetSendGate::default());
    *slot.target_send_gate.lock().unwrap() = Some(gate.clone());
    let ttl_ms = u32::try_from(
        crate::config::SessionConfig::default()
            .retention_timeout
            .as_millis(),
    )
    .expect("default retention fits the request wire TTL");
    let pending_send = anchor
        .begin_send(ServerDatagramRequest {
            datagram_id: DatagramId(0),
            ttl_ms,
            payload: Bytes::from_static(b"held before native target send"),
        })
        .unwrap();
    bounded(gate.entered.notified()).await;
    assert_eq!(
        slot.request_slots.available_permits(),
        available_before_send - 1
    );
    // The actual worker owns PendingServerTargetSend and its request lease.
    // This existing test gate holds immediately before native send; it is a
    // scheduling fault, not evidence that an OS UDP socket was backpressured.
    // Never release the gate: session retirement must cancel this operation.
    let probe = install_hold(&slot);
    let (commands_b, mut receiver_b) = reliable_path_command_channels(1);
    let mut opening =
        Box::pin(datagrams.open(opening_request(session, flow_id, address, commands_b)));
    bounded(async {
        tokio::select! {
            result = &mut opening => panic!("held OPEN acknowledged unexpectedly: {result:?}"),
            _ = observed(&probe, |s| s.stage == HeldAttachTestStage::Held && s.fence_reached) => {}
        }
    })
    .await;
    // Actual registry/session producer; do not fabricate a worker error, close
    // the held acknowledgement manually, or bypass the outer session observer.
    datagrams
        .reliable_streams
        .retire_session(session, crate::protocol::CloseReason::Normal);
    let result = bounded(&mut opening).await;
    assert!(
        result.is_err(),
        "session reason must terminate the waiting OPEN"
    );
    observed(&probe, |s| s.stage == HeldAttachTestStage::Terminated).await;
    until(|| {
        !datagrams
            .service
            .flows
            .lock()
            .unwrap()
            .contains_key(&(session, flow_id))
    })
    .await;
    assert!(slot.retired.load(Ordering::Acquire));
    assert_eq!(
        slot.request_slots.available_permits(),
        available_before_send - 1,
        "completed-but-unconsumed caller still owns its half of the shared lease"
    );
    assert_eq!(
        bounded(pending_send).await.unwrap(),
        ServerDatagramSendOutcome::Closed,
        "owner cleanup drops the actual pending target-send admission"
    );
    assert_eq!(
        slot.request_slots.available_permits(),
        available_before_send,
        "owner and consumed caller both released the exact request lease"
    );
    let mut packet = [0; 128];
    assert!(
        matches!(target.try_recv_from(&mut packet),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "pre-native held request must not reach the target"
    );
    assert_eq!(
        *slot.response_inventory_at_ack.lock().unwrap(),
        baseline_counts
    );
    assert!(matches!(
        anchor.begin_send(ServerDatagramRequest {
            datagram_id: DatagramId(0),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"closed"),
        }),
        Err(ServerDatagramSendOutcome::Closed)
    ));
    // Flow retirement can legitimately enqueue its existing close control;
    // only a DATA publication on the unadmitted attachment would be wrong.
    while let Some(command) = try_recv_reliable_path_command(&mut receiver_b) {
        let bytes = reliable_path_command_pending_bytes(&command);
        assert!(!matches!(
            command,
            ReliablePathCommand::SendServerDatagram { .. }
        ));
        receiver_b.release_pending_command_bytes(bytes);
    }
    drop(opening);
    drop(anchor);
    until(|| {
        slot.attachments.load(Ordering::Acquire) == 0
            && slot.open_waiters.load(Ordering::Acquire) == 0
    })
    .await;
}
