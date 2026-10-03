//! Real protected H3 output pressure with the actor's original decoded-input
//! boundary. Native OPEN/Close transitions are actually decoded; only DATA
//! timestamp/custody injection is explicit, as in the retained OPEN fixture.
use super::*;
use crate::protocol::{DatagramFlowId, DatagramId};
use crate::runtime::path::quic::datagram::{
    ServerUdpDatagramStreamContext, run_server_udp_datagram_actor,
};
use crate::runtime::path::received::{InputInbox, PathFrameReceiver, ReceivedPathFrame};
use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};

const WRITER_TEST_WINDOW: usize = 4 * 1024;
struct DatagramActorGuard(Option<tokio::task::JoinHandle<Result<(), RuntimeError>>>);
impl Drop for DatagramActorGuard {
    fn drop(&mut self) {
        if let Some(actor) = &self.0 {
            actor.abort();
        }
    }
}
struct BlockedDatagramFixture {
    fixture: ServerUdpTerminalWriterFixture,
    actor: DatagramActorGuard,
    source: mpsc::Sender<Result<ReceivedPathFrame, RuntimeError>>,
    inbox: InputInbox,
    opening: mpsc::Receiver<GatedQuicOpen>,
    worker: mpsc::Receiver<ServerDatagramWorkerMessage>,
    commands: ReliablePathCommandSender,
    client_send: UdpPathSendStream,
    client_recv: UdpPathRecvStream,
    server_recv: UdpPathRecvStream,
    observer: quinn::SendStreamObserver,
    native_view: crate::transport::quic::DatagramFlowView,
    flow_id: DatagramFlowId,
    pressure: Frame,
    before: u64,
    decoded_before_close: Option<Frame>,
    owned_receipt: Option<crate::runtime::path::commands::ServerDatagramWriteReceipt>,
}
impl BlockedDatagramFixture {
    async fn new(id: u64) -> Self {
        Self::new_with_close(id, false).await
    }
    async fn new_with_close(id: u64, close_in_batch: bool) -> Self {
        Self::new_with_tail(id, close_in_batch, false).await
    }
    async fn new_with_tail(id: u64, close_in_batch: bool, owned_response: bool) -> Self {
        assert!(!(close_in_batch && owned_response));
        // Fixture-only native credit geometry. Eight windows of one control
        // payload cannot be accepted with one receive + one send window while
        // the peer withholds reads. Connection credit still admits siblings.
        let mux = MuxLimits {
            max_stream_window_bytes: WRITER_TEST_WINDOW as u64,
            max_path_flight_bytes: WRITER_TEST_WINDOW,
            max_reliable_relay_chunk_bytes: WRITER_TEST_WINDOW,
            ..MuxLimits::default()
        };
        let (mut fixture, _) = ServerUdpTerminalWriterFixture::open_with_transport_limits(
            StreamId(id),
            Some(3),
            false,
            Some(mux),
        )
        .await;
        let (opens, mut opening) = mpsc::channel(3);
        fixture.context.datagrams = Some(ServerDatagramPort::new(Arc::new(GatedQuicOpenBackend(
            opens,
        ))));
        let limits = fixture.context.codec_limits;
        let flow_id = DatagramFlowId(id);
        let target = TargetAddr::Ip("127.0.0.1:90".parse().unwrap());
        let (mut client_send, mut client_recv) =
            fixture._client_connection.open_bi().await.unwrap();
        udp_path_write_frame(
            &mut client_send,
            &Frame::OpenDatagramFlow {
                flow_id,
                target: target.clone(),
            },
            limits,
        )
        .await
        .unwrap();
        let (server_send, mut server_recv) = fixture._server_connection.accept_bi().await.unwrap();
        assert!(matches!(
            udp_path_read_frame(&mut server_recv, limits).await.unwrap(),
            Frame::OpenDatagramFlow { .. }
        ));
        let native_view = server_send.datagram_flow_view();
        let observer = server_send.native_progress_observer_for_test().unwrap();
        let stream_context = ServerUdpDatagramStreamContext {
            session_id: fixture.session_id,
            carrier_authority: fixture
                .context
                .reliable_streams
                .datagram_carrier_authority(&fixture._path_registration)
                .unwrap(),
            flow_id,
            target,
        };
        let domain = fixture
            .context
            .reliable_streams
            .session_execution_domain(fixture.session_id)
            .unwrap();
        let (source, frames) = mpsc::channel(1);
        let inbox = InputInbox::new(2, limits.max_payload_bytes);
        let context = fixture.context.clone();
        let actor = DatagramActorGuard(Some(tokio::spawn(domain.wrap(
            run_server_udp_datagram_actor(
                server_send,
                PathFrameReceiver::new(frames),
                context,
                stream_context,
            ),
        ))));
        let mut worker = accept_gated_quic_open(opening.recv().await.unwrap());
        let warm = inbox
            .admit(ReceivedPathFrame::decoded_at(
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(0),
                    ttl_ms: 30_000,
                    payload: Bytes::from_static(b"warm target admission"),
                },
                Some(tokio::time::Instant::now()),
            ))
            .unwrap();
        source.send(Ok(warm)).await.unwrap();
        let ServerDatagramWorkerMessage::Request {
            commands,
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("warm target request");
        };
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        assert_eq!(
            udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::DatagramFeedback {
                flow_id,
                received: vec![OffsetRange { start: 0, end: 1 }],
            }
        );
        let decoded_before_close = if close_in_batch {
            let duplicate = Frame::OpenDatagramFlow {
                flow_id,
                target: TargetAddr::Ip("127.0.0.1:90".parse().unwrap()),
            };
            udp_path_write_frame(&mut client_send, &duplicate, limits)
                .await
                .unwrap();
            Some(udp_path_read_frame(&mut server_recv, limits).await.unwrap())
        } else {
            None
        };
        let before = observer.snapshot().unwrap().accepted_end;
        // A legitimate protected frame shape exercises exactly the existing
        // control batch writer. This pressure fixture is not response ACK proof.
        let pressure = Frame::PathProofData {
            path_id: fixture.path_id,
            proof_id: id,
            payload: Bytes::from(vec![0xa7; 8 * WRITER_TEST_WINDOW]),
        };
        commands
            .try_enqueue_admitted_frame(pressure.clone(), TrafficClass::Control)
            .unwrap();
        if close_in_batch {
            // Same original lane and no intervening await: both are in this
            // finite batch before native flush becomes blocked by peer credit.
            commands
                .try_enqueue_admitted_frame(Frame::DatagramClose { flow_id }, TrafficClass::Control)
                .unwrap();
        }
        let owned_receipt = if owned_response {
            // This next command is already owned when its preceding protected
            // batch flush blocks. It must remain distinct from commands queued
            // after EOF; that distinction falsifies an overbroad stop policy.
            let (guard, receipt) = crate::runtime::path::commands::ServerDatagramWriteGuard::new(
                Arc::new(tokio::sync::Notify::new()),
            );
            commands
                .try_reserve_admitted_frame(
                    Frame::DatagramData {
                        flow_id,
                        datagram_id: DatagramId(98),
                        ttl_ms: 30_000,
                        payload: Bytes::from_static(b"response owned before request FIN"),
                    },
                    TrafficClass::RealtimeDatagram,
                )
                .unwrap()
                .commit_server_datagram(
                    tokio::time::Instant::now() + Duration::from_secs(30),
                    guard,
                );
            Some(receipt)
        } else {
            None
        };
        loop {
            let accepted = observer.snapshot().unwrap().accepted_end;
            if accepted > before {
                assert!(
                    accepted - before < (8 * WRITER_TEST_WINDOW) as u64,
                    "native prefix, not a wholly buffered or completed write"
                );
                break;
            }
            tokio::task::yield_now().await;
        }
        Self {
            fixture,
            actor,
            source,
            inbox,
            opening,
            worker,
            commands,
            client_send,
            client_recv,
            server_recv,
            observer,
            native_view,
            flow_id,
            pressure,
            before,
            decoded_before_close,
            owned_receipt,
        }
    }
    fn assert_pending_native_prefix(&self) {
        let accepted = self.observer.snapshot().unwrap().accepted_end;
        assert!(accepted > self.before && accepted - self.before < (8 * WRITER_TEST_WINDOW) as u64);
        assert!(!self.actor.0.as_ref().unwrap().is_finished());
    }
    fn data(
        &self,
        flow_id: DatagramFlowId,
        id: u64,
        ttl_ms: u32,
        payload: &'static [u8],
    ) -> ReceivedPathFrame {
        self.inbox
            .admit(ReceivedPathFrame::decoded_at(
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(id),
                    ttl_ms,
                    payload: Bytes::from_static(payload),
                },
                Some(tokio::time::Instant::now()),
            ))
            .expect("existing source custody")
    }
    async fn decode_reliable(&mut self, frame: Frame) -> Frame {
        let limits = self.fixture.context.codec_limits;
        udp_path_write_frame(&mut self.client_send, &frame, limits)
            .await
            .unwrap();
        let decoded = udp_path_read_frame(&mut self.server_recv, limits)
            .await
            .unwrap();
        assert_eq!(decoded, frame);
        decoded
    }
    async fn input_reliable(&mut self, frame: Frame) {
        let frame = self.decode_reliable(frame).await;
        self.source
            .send(Ok(ReceivedPathFrame::Frame(frame)))
            .await
            .unwrap();
    }
    async fn abort_actor(&mut self) {
        let actor = self.actor.0.take().unwrap();
        actor.abort();
        assert!(actor.await.unwrap_err().is_cancelled());
    }
    async fn sibling_ping(&self, nonce: u64) {
        let limits = self.fixture.context.codec_limits;
        let (mut send, mut recv) = self.fixture._client_connection.open_bi().await.unwrap();
        udp_path_write_frame(&mut send, &Frame::Ping { nonce }, limits)
            .await
            .unwrap();
        let (server_send, server_recv) = self.fixture._server_connection.accept_bi().await.unwrap();
        handle_server_udp_bidi_stream(
            server_send,
            server_recv,
            self.fixture.context.clone(),
            self.fixture.session_id,
            self.fixture.path_id,
            self.fixture._path_registration.clone(),
        )
        .await
        .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut recv, limits).await.unwrap(),
            Frame::Pong { nonce }
        );
        assert!(!self.fixture._client_connection.is_closed());
    }
}

#[tokio::test]
async fn server_quic_blocked_protected_writer_preserves_input_expiry_and_one_control_bound() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut f = BlockedDatagramFixture::new(1100).await;
        let held_id = DatagramFlowId(1101);
        f.input_reliable(Frame::OpenDatagramFlow { flow_id: held_id,
            target: TargetAddr::Ip("127.0.0.1:91".parse().unwrap()) }).await;
        let mut held = f.opening.recv().await.unwrap();
        let old = f.data(held_id, 1, 1000, b"expiry remains original while native output is blocked");
        let ReceivedPathFrame::Datagram(ref data) = old else { unreachable!() };
        let deadline = data.expires_at;
        f.source.send(Ok(old)).await.unwrap();
        f.source.send(Ok(f.data(f.flow_id, 2, 30_000, b"healthy complete request behind blocked native write"))).await.unwrap();
        let ServerDatagramWorkerMessage::Request { request, admission, request_lease, .. } = f.worker.recv().await.unwrap() else { panic!("healthy input passes blocked output"); };
        assert_eq!(request.datagram_id, DatagramId(2));
        assert_eq!(request.payload, Bytes::from_static(b"healthy complete request behind blocked native write"));
        admission.send(Ok(ServerDatagramSendOutcome::Accepted)).unwrap();
        drop(request_lease);
        f.input_reliable(Frame::DatagramFeedback { flow_id: f.flow_id,
            received: vec![OffsetRange { start: 77, end: 78 }] }).await;
        assert!(matches!(f.worker.recv().await.unwrap(), ServerDatagramWorkerMessage::ResponseFeedback { received, .. }
            if received == vec![OffsetRange { start: 77, end: 78 }]));
        f.assert_pending_native_prefix();

        // One selected Pong may be retained; the next remains in the original
        // one-slot inbox. A third cannot be dequeued into another reply queue.
        f.input_reliable(Frame::Ping { nonce: 1100 }).await;
        f.input_reliable(Frame::Ping { nonce: 1101 }).await;
        assert!(matches!(f.source.try_send(Ok(ReceivedPathFrame::Frame(Frame::Ping { nonce: 9999 }))),
            Err(mpsc::error::TrySendError::Full(_))));
        tokio::time::sleep_until(deadline).await;
        loop {
            let probe = f.inbox.admit(ReceivedPathFrame::decoded_at(Frame::DatagramData {
                flow_id: f.flow_id, datagram_id: DatagramId(3), ttl_ms: 30_000,
                payload: Bytes::from_static(b"expiry credit probe"),
            }, Some(tokio::time::Instant::now())));
            // One original held DATA used one of two source credits. The
            // other is available; reserve it to prove the expired one returned.
            let other = f.inbox.admit(ReceivedPathFrame::decoded_at(Frame::DatagramData {
                flow_id: f.flow_id, datagram_id: DatagramId(4), ttl_ms: 30_000,
                payload: Bytes::from_static(b"second source credit probe"),
            }, Some(tokio::time::Instant::now())));
            if probe.is_some() && other.is_some() { break; }
            drop((probe, other));
            tokio::task::yield_now().await;
        }
        assert!(!held.result.is_closed(), "DATA expiry does not cancel live target setup");
        f.assert_pending_native_prefix();
        // Actually decoded Close publishes native terminal state even though
        // the actor cannot dequeue another reliable input behind its Pong.
        let _ = f.decode_reliable(Frame::DatagramClose { flow_id: held_id }).await;
        held.result.closed().await;
        assert!(f.native_view.is_terminal(held_id));
        f.assert_pending_native_prefix();

        let limits = f.fixture.context.codec_limits;
        assert_eq!(udp_path_read_frame(&mut f.client_recv, limits).await.unwrap(), f.pressure);
        let mut pong_a = false;
        let mut pong_b = false;
        let mut receipt = false;
        for _ in 0..3 {
            match udp_path_read_frame(&mut f.client_recv, limits).await.unwrap() {
                Frame::Pong { nonce: 1100 } => { assert!(!pong_a); pong_a = true; }
                Frame::Pong { nonce: 1101 } => { assert!(!pong_b); pong_b = true; }
                Frame::DatagramFeedback { flow_id, received } if flow_id == f.flow_id => {
                    assert!(!receipt); receipt = true;
                    assert_eq!(received, vec![OffsetRange { start: 2, end: 3 }]);
                }
                frame => panic!("unexpected output or fabricated expiry ACK: {frame:?}"),
            }
        }
        assert!(pong_a && pong_b && receipt);
        f.input_reliable(Frame::Ping { nonce: 1102 }).await;
        assert_eq!(udp_path_read_frame(&mut f.client_recv, limits).await.unwrap(), Frame::Pong { nonce: 1102 });
        assert!(f.worker.try_recv().is_err());
        f.abort_actor().await;
        f.sibling_ping(1103).await;
    }).await.expect("real protected writer duplex/expiry/control bound watchdog");
}

#[tokio::test]
async fn server_quic_partial_protected_writer_cancel_keeps_native_sibling_alive() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut f = BlockedDatagramFixture::new(1110).await;
        f.assert_pending_native_prefix();
        f.abort_actor().await;
        let result = udp_path_read_frame(&mut f.client_recv, f.fixture.context.codec_limits).await;
        assert!(matches!(&result, Err(RuntimeError::QuicCarrier(crate::transport::quic::QuicCarrierError::H3Stream(
            h3::error::StreamError::RemoteTerminate { code }))) if *code == h3::error::Code::H3_REQUEST_CANCELLED),
            "partial framing cancellation must not return a truncated success: {result:?}");
        assert_eq!(f.commands.pending_bytes(), 0);
        assert_eq!(f.commands.writer_pending_bytes(), 0);
        assert!(f.worker.recv().await.is_none(), "accepted target attachment and sender released");
        f.sibling_ping(1111).await;
    }).await.expect("blocked writer exact cancellation watchdog");
}

#[tokio::test]
async fn server_quic_local_close_intent_precedes_blocked_bytes_and_predecoded_open() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut f = BlockedDatagramFixture::new_with_close(1120, true).await;
        f.assert_pending_native_prefix();
        assert!(
            f.native_view.is_terminal(f.flow_id),
            "Close intent precedes the still-unwritten batch suffix"
        );
        assert!(
            f.worker.recv().await.is_none(),
            "original accepted membership released"
        );
        let stale = f.decoded_before_close.take().unwrap();
        assert!(matches!(stale, Frame::OpenDatagramFlow { flow_id, .. } if flow_id == f.flow_id));
        f.source
            .send(Ok(ReceivedPathFrame::Frame(stale)))
            .await
            .unwrap();
        let sibling = DatagramFlowId(1121);
        f.input_reliable(Frame::OpenDatagramFlow {
            flow_id: sibling,
            target: TargetAddr::Ip("127.0.0.1:92".parse().unwrap()),
        })
        .await;
        let opening = f.opening.recv().await.unwrap();
        assert_eq!(
            opening.request.flow_id, sibling,
            "stale same-ID OPEN must never redial"
        );
        let mut worker = accept_gated_quic_open(opening);
        f.source
            .send(Ok(f.data(
                sibling,
                7,
                30_000,
                b"healthy sibling under blocked permanent Close",
            )))
            .await
            .unwrap();
        let ServerDatagramWorkerMessage::Request {
            request,
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("healthy sibling while Close bytes pending");
        };
        assert_eq!(
            request.payload,
            Bytes::from_static(b"healthy sibling under blocked permanent Close")
        );
        assert_eq!(request.datagram_id, DatagramId(7));
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        assert!(f.opening.try_recv().is_err());
        f.assert_pending_native_prefix();
        f.abort_actor().await;
        f.sibling_ping(1122).await;
    })
    .await
    .expect("native permanent Close publication before blocked protected bytes watchdog");
}

#[tokio::test]
async fn server_quic_fin_preserves_owned_write_but_cancels_open_and_stops_new_commands() {
    use crate::runtime::path::commands::{ServerDatagramWriteGuard, ServerDatagramWriteOutcome};
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut f = BlockedDatagramFixture::new_with_tail(1130, false, true).await;
        let held_id = DatagramFlowId(1131);
        f.input_reliable(Frame::OpenDatagramFlow { flow_id: held_id,
            target: TargetAddr::Ip("127.0.0.1:93".parse().unwrap()) }).await;
        let mut held = f.opening.recv().await.unwrap();
        udp_path_finish_stream(&mut f.client_send).await.unwrap();
        let eof = udp_path_read_frame(&mut f.server_recv, f.fixture.context.codec_limits).await.unwrap_err();
        assert!(crate::runtime::path::quic::io::udp_path_input_finished(&eof));
        f.source.send(Err(eof)).await.unwrap();
        held.result.closed().await;
        f.assert_pending_native_prefix();
        // The EOF has been observed (held setup is cancelled). A later command
        // can occupy the original queue but cannot become new native output,
        // including through the current drain's metadata coalescing wait.
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        f.commands.try_reserve_admitted_frame(Frame::DatagramData {
            flow_id: f.flow_id, datagram_id: DatagramId(99), ttl_ms: 30_000,
            payload: Bytes::from_static(b"must remain unstarted after input FIN"),
        }, TrafficClass::RealtimeDatagram).unwrap().commit_server_datagram(
            tokio::time::Instant::now() + Duration::from_secs(30), guard);
        assert!(receipt.outcome().is_none());
        loop {
            let frame = udp_path_read_frame(&mut f.client_recv, f.fixture.context.codec_limits).await.unwrap();
            if frame == f.pressure { break; }
            assert!(matches!(frame, Frame::DatagramData { flow_id, datagram_id: DatagramId(98), payload, .. }
                if flow_id == f.flow_id && payload == Bytes::from_static(b"response owned before request FIN")));
        }
        f.actor.0.take().unwrap().await.unwrap().unwrap();
        // Native UDP admission is not guaranteed peer delivery, especially at
        // stream finish; assert the exact local ownership outcome instead.
        assert_eq!(f.owned_receipt.as_ref().unwrap().outcome(), Some(ServerDatagramWriteOutcome::Admitted));
        assert_eq!(receipt.outcome(), Some(ServerDatagramWriteOutcome::NotAdmitted));
        assert!(f.worker.recv().await.is_none());
        assert_eq!(f.commands.pending_bytes(), 0);
        assert_eq!(f.commands.writer_pending_bytes(), 0);
        f.sibling_ping(1132).await;
    }).await.expect("half-close retains only prior write ownership watchdog");
}
