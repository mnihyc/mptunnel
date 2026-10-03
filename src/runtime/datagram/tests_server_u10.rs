use super::*;
use crate::runtime::path::commands::{ReliablePathCommandReceivers, ServerDatagramWriteGuard};
use std::net::SocketAddr;
use std::task::Poll;

// Keep the real worker and native UDP socket runnable at an exact Tokio time.
// The five-second unpaused watchdog bounds fixture failure, not Product policy.
// Self-waking Pending prevents Tokio's idle clock from skipping to a deadline.
async fn at_frozen_time<F: std::future::Future>(at: Instant, work: F) -> F::Output {
    let watchdog = std::time::Instant::now();
    tokio::pin!(work);
    std::future::poll_fn(|cx| {
        assert_eq!(Instant::now(), at, "fixture time must not auto-advance");
        assert!(
            watchdog.elapsed() < Duration::from_secs(5),
            "frozen worker/UDP operation stalled"
        );
        match std::future::Future::poll(work.as_mut(), cx) {
            Poll::Ready(value) => Poll::Ready(value),
            Poll::Pending => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    })
    .await
}

async fn wait_at(at: Instant, condition: impl Fn() -> bool) {
    at_frozen_time(
        at,
        std::future::poll_fn(|_| {
            if condition() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await;
}

struct PausedClock;

impl PausedClock {
    fn new() -> Self {
        tokio::time::pause();
        Self
    }
}

impl Drop for PausedClock {
    fn drop(&mut self) {
        tokio::time::resume();
    }
}

async fn request_to_target(
    at: Instant,
    flow: &AcceptedServerDatagramFlow,
    target: &UdpSocket,
    id: u64,
    ttl_ms: u32,
    payload: &'static [u8],
) -> SocketAddr {
    assert_eq!(
        at_frozen_time(
            at,
            flow.send(ServerDatagramRequest {
                datagram_id: DatagramId(id),
                ttl_ms,
                payload: Bytes::from_static(payload),
            })
        )
        .await
        .unwrap(),
        ServerDatagramSendOutcome::Accepted
    );
    let mut buffer = [0; 64];
    let (len, peer) = at_frozen_time(at, target.recv_from(&mut buffer))
        .await
        .unwrap();
    assert_eq!(&buffer[..len], payload);
    peer
}

async fn independent_target_datagram(
    at: Instant,
    target: &UdpSocket,
    peer: SocketAddr,
    telemetry: &RuntimeTelemetry,
    payload: &'static [u8],
) {
    let before = telemetry.snapshot().datagram.io.to_peer_packets;
    assert_eq!(
        at_frozen_time(at, target.send_to(payload, peer))
            .await
            .unwrap(),
        payload.len()
    );
    wait_at(at, || {
        telemetry.snapshot().datagram.io.to_peer_packets == before + 1
    })
    .await;
    // This counter is recorded only after the worker inserted this actual
    // target receive with its creation-time deadline, not native emission.
    assert_eq!(telemetry.snapshot().datagram.flows.active, 1);
}

struct QueuedResponse {
    id: DatagramId,
    payload: Bytes,
    ttl_ms: u32,
    expires_at: Instant,
    pending_bytes: usize,
    settlement: ServerDatagramWriteGuard,
}

async fn queued_response(
    at: Instant,
    flow_id: DatagramFlowId,
    receiver: &mut ReliablePathCommandReceivers,
) -> QueuedResponse {
    let command = at_frozen_time(at, recv_reliable_path_command(receiver))
        .await
        .unwrap();
    let pending_bytes = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendServerDatagram {
        frame,
        expires_at,
        settlement,
    } = command
    else {
        panic!("actual worker must publish typed response custody");
    };
    let Frame::DatagramData {
        flow_id: actual_flow,
        datagram_id: id,
        ttl_ms,
        payload,
    } = frame
    else {
        panic!("response command must contain DATAGRAM_DATA");
    };
    assert_eq!(actual_flow, flow_id);
    QueuedResponse {
        id,
        payload,
        ttl_ms,
        expires_at,
        pending_bytes,
        settlement,
    }
}

#[tokio::test]
async fn independent_target_responses_keep_creation_deadlines_across_live_and_late_attachments() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_addr = target.local_addr().unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    // Use the existing policy, currently 300s; do not introduce response TTL
    // configuration or infer a response lifetime from either request below.
    let retention = crate::config::SessionConfig::default().retention_timeout;
    let datagrams = test_server_datagram_port_with_retention(telemetry.clone(), retention);
    assert_eq!(datagrams.service.session_retention_timeout, retention);
    let session_id = SessionId(976);
    let flow_id = DatagramFlowId(977);
    let (commands_a, mut receiver_a) = reliable_path_command_channels(1);
    commands_a
        .try_enqueue_admitted_frame(
            Frame::DatagramData {
                flow_id: DatagramFlowId(978),
                datagram_id: DatagramId(0),
                ttl_ms: 1,
                payload: Bytes::from_static(b"physical-queue-filler"),
            },
            TrafficClass::RealtimeDatagram,
        )
        .unwrap();
    // Leave this real Product slot occupied: no response writer receipt is
    // fabricated, and no already-attempted member is expected to replay.
    let _clock = PausedClock::new();
    let base = Instant::now();
    let flow_a = at_frozen_time(
        base,
        datagrams.open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands_a,
        }),
    )
    .await
    .unwrap();
    let peer = request_to_target(base, &flow_a, &target, 40, 1_000, b"short-request").await;
    assert_eq!(
        request_to_target(base, &flow_a, &target, 41, 4_000, b"long-request").await,
        peer
    );

    let mut deadlines = Vec::new();
    for (offset, payload) in [
        (2, &b"independent-response-0"[..]),
        (5, &b"independent-response-1"[..]),
        (7, &b"independent-response-2"[..]),
    ] {
        let at = base + Duration::from_secs(offset);
        tokio::time::advance(at - Instant::now()).await;
        independent_target_datagram(at, &target, peer, &telemetry, payload).await;
        deadlines.push(at + retention);
    }
    // Three independent receives follow two requests; one falls between their
    // original TTL endpoints and two after both. There is no pairing oracle.
    assert_eq!(telemetry.snapshot().datagram.io.from_peer_packets, 2);
    assert_eq!(telemetry.snapshot().datagram.io.to_peer_packets, 3);
    assert!(retention > Duration::from_secs(7));

    // A live attachment does not stop individual cached-response expiry.
    // Visit the first exact creation deadline while A's actual queue is full.
    let late = deadlines[0];
    tokio::time::advance(late - Instant::now()).await;
    let (commands_b, mut receiver_b) = reliable_path_command_channels(1);
    let flow_b = at_frozen_time(
        late,
        datagrams.open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands_b,
        }),
    )
    .await
    .unwrap();
    let mut first = queued_response(late, flow_id, &mut receiver_b).await;
    let mut second = queued_response(late, flow_id, &mut receiver_b).await;
    if first.id.0 > second.id.0 {
        std::mem::swap(&mut first, &mut second);
    }
    assert_eq!(
        (first.id, second.id),
        (DatagramId(1), DatagramId(2)),
        "expired ID0 must not consume a command slot on the late attachment"
    );
    assert_eq!(first.payload, Bytes::from_static(b"independent-response-1"));
    assert_eq!(
        second.payload,
        Bytes::from_static(b"independent-response-2")
    );
    assert_eq!(
        (first.expires_at, second.expires_at),
        (deadlines[1], deadlines[2])
    );
    assert_eq!(
        (first.ttl_ms, second.ttl_ms),
        (3_000, 5_000),
        "late attachment reduces remaining TTL; it does not start a fresh lifetime"
    );
    assert!(try_recv_reliable_path_command(&mut receiver_b).is_none());
    assert_eq!(telemetry.snapshot().datagram.flows.active, 1);

    // These are actual queued command guards. Holding them models a delayed
    // writer, not native admission; exact expiry must reject starting each.
    tokio::time::advance(first.expires_at - Instant::now()).await;
    assert!(!first.settlement.try_start(first.expires_at));
    receiver_b.release_pending_command_bytes(first.pending_bytes);
    tokio::time::advance(second.expires_at - Instant::now()).await;
    assert!(!second.settlement.try_start(second.expires_at));
    receiver_b.release_pending_command_bytes(second.pending_bytes);
    drop(first);
    drop(second);
    drop(flow_b);
    drop(receiver_b);

    // After every old response expired, another attachment can still use the
    // same live target flow. A new target receive is a positive progress fence:
    // an old ID queued ahead of it fails the exact identity assertion below.
    let after_old = Instant::now();
    let (commands_c, mut receiver_c) = reliable_path_command_channels(1);
    let _flow_c = at_frozen_time(
        after_old,
        datagrams.open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target_addr),
            commands: commands_c,
        }),
    )
    .await
    .unwrap();
    independent_target_datagram(
        after_old,
        &target,
        peer,
        &telemetry,
        b"new-response-after-expiry",
    )
    .await;
    let mut fresh = queued_response(after_old, flow_id, &mut receiver_c).await;
    assert_eq!(fresh.id, DatagramId(3));
    assert_eq!(
        fresh.payload,
        Bytes::from_static(b"new-response-after-expiry")
    );
    assert_eq!(fresh.expires_at, after_old + retention);
    // Explicit writer stand-in only; the test makes no native send claim.
    assert!(fresh.settlement.try_start(fresh.expires_at));
    fresh.settlement.admitted();
    receiver_c.release_pending_command_bytes(fresh.pending_bytes);
    assert!(try_recv_reliable_path_command(&mut receiver_c).is_none());
    assert_eq!(telemetry.snapshot().datagram.flows.opened, 1);
    assert_eq!(telemetry.snapshot().datagram.io.from_peer_packets, 2);
    assert_eq!(telemetry.snapshot().datagram.io.to_peer_packets, 4);
    let filler = try_recv_reliable_path_command(&mut receiver_a).unwrap();
    let bytes = reliable_path_command_pending_bytes(&filler);
    assert!(matches!(
        filler,
        ReliablePathCommand::SendFrame(Frame::DatagramData {
            flow_id: DatagramFlowId(978),
            ..
        })
    ));
    receiver_a.release_pending_command_bytes(bytes);
    drop(flow_a);
}

#[tokio::test]
async fn detached_worker_epoch_is_not_renewed_by_late_independent_target_receives() {
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let telemetry = RuntimeTelemetry::new(8);
    let retention = crate::config::SessionConfig::default().retention_timeout;
    let datagrams = test_server_datagram_port_with_retention(telemetry.clone(), retention);
    let (commands, _receiver) = reliable_path_command_channels(1);
    let session_id = SessionId(979);
    let flow_id = DatagramFlowId(980);
    let _clock = PausedClock::new();
    let base = Instant::now();
    let flow = at_frozen_time(
        base,
        datagrams.open(TestServerDatagramOpenRequest {
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            session_id,
            flow_id,
            target: TargetAddr::Ip(target.local_addr().unwrap()),
            commands,
        }),
    )
    .await
    .unwrap();
    let peer = request_to_target(base, &flow, &target, 10, 1_000, b"locate-worker-peer").await;
    let slot = datagrams.service.flows.lock().unwrap()[&(session_id, flow_id)].clone();
    // Outlive the initial retention clock while attached. The detached epoch
    // must start from observed last-attachment loss, not worker construction.
    tokio::time::advance(retention + Duration::from_secs(1)).await;
    let dropped_at = Instant::now();
    drop(flow);
    assert_eq!(slot.attachments.load(Ordering::Acquire), 0);
    independent_target_datagram(dropped_at, &target, peer, &telemetry, b"after-drop-0").await;
    independent_target_datagram(dropped_at, &target, peer, &telemetry, b"after-drop-1").await;
    // Two separately observed receives force an intervening actual worker loop
    // at dropped_at, establishing the detached epoch without a synthetic hook.
    let deadline = dropped_at + retention;
    let before = deadline - Duration::from_nanos(1);
    tokio::time::advance(before - Instant::now()).await;
    independent_target_datagram(before, &target, peer, &telemetry, b"before-expiry-0").await;
    independent_target_datagram(before, &target, peer, &telemetry, b"before-expiry-1").await;
    assert!(!slot.retired.load(Ordering::Acquire));
    assert_eq!(telemetry.snapshot().datagram.io.to_peer_packets, 4);
    tokio::time::advance(Duration::from_nanos(1)).await;
    // Native readiness at the exact instant avoids assuming that Tokio's timer
    // wheel wakes on a nanosecond boundary. This is ordinary target traffic;
    // it must not renew the already-established detached deadline.
    at_frozen_time(deadline, target.send_to(b"at-detached-expiry", peer))
        .await
        .unwrap();
    wait_at(deadline, || telemetry.snapshot().datagram.flows.active == 0).await;
    assert!(slot.retired.load(Ordering::Acquire));
    assert_eq!(telemetry.snapshot().datagram.flows.opened, 1);
    assert_eq!(telemetry.snapshot().datagram.flows.completed, 1);
}
