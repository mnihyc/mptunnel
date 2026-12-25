use super::super::datagram::ServerTcpDatagramState;
use super::super::evidence::ServerTcpEvidenceState;
use super::super::observe_authenticated_server_tcp_frame;
use super::super::writer::ServerTcpWriter;
use super::{
    ServerTcpPathAdmission, ServerTcpPathEvent, ServerTcpPathSession, ServerTcpSessionDisposition,
    recv_server_tcp_path_event,
};
use crate::config::{
    DEFAULT_OUTBOUND_CONNECT_TIMEOUT, MppPerformanceConfig, ResourceLimits, ServerSecurityConfig,
    SharedSecret,
};
use crate::outbound::OutboundConfig;
use crate::protocol::{
    CloseReason, Frame, PathId, PathUsage, PeerPathState, ResetReason, SessionId,
    StreamAttachmentPhase, StreamDemandHint, StreamId, StreamReturnPlan, TargetAddr,
    UnderlayProtocol,
};
use crate::runtime::error::RuntimeError;
use crate::runtime::node::server::{ServerIdentityRuntime, new_identity_runtime};
use crate::runtime::path::commands::{
    ClientTcpOpenAttemptId, ReliablePathCarrierTerminalCause, ReliablePathCommand,
    recv_reliable_path_command, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_command,
};
use crate::runtime::path::received::{InputInbox, PathFrameReceiver, ReceivedPathFrame};
use crate::runtime::path::tcp::heartbeat::TcpCarrierHeartbeat;
#[cfg(any(target_os = "linux", target_os = "android"))]
use crate::runtime::path::tcp::heartbeat::TcpCarrierHeartbeatFailure;
use crate::runtime::path::{
    AcceptedServerDatagramFlow, PathProofObservation, ServerDatagramOpenError,
    ServerDatagramOpenRequest, ServerDatagramPort, ServerDatagramPortBackend,
    ServerLocalPathProperties, ServerTargetAdmission,
};
use crate::runtime::peer_status::PeerStatusBroker;
use crate::scheduler::TrafficClass;
use crate::transport::encrypted::{EncryptedFramedStream, EncryptedFramedTransportError};
use bytes::Bytes;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

#[path = "tests_prepared_response.rs"]
mod prepared_response;

// Tests inject at the authenticated decode boundary with the SAME shared
// custody contract as the real reader; DATA send completion does not free it.
#[derive(Clone)]
struct TestPathFrameSender {
    frames: mpsc::Sender<Result<ReceivedPathFrame, EncryptedFramedTransportError>>,
    inbox: InputInbox,
}
impl TestPathFrameSender {
    fn prepare(
        &self,
        frame: Result<Frame, EncryptedFramedTransportError>,
    ) -> Option<Result<ReceivedPathFrame, EncryptedFramedTransportError>> {
        match frame {
            Ok(frame) => self
                .inbox
                .admit(ReceivedPathFrame::decoded_at(
                    frame,
                    Some(tokio::time::Instant::now()),
                ))
                .map(Ok),
            Err(error) => Some(Err(error)),
        }
    }
    async fn send(&self, frame: Result<Frame, EncryptedFramedTransportError>) -> Result<(), ()> {
        let Some(frame) = self.prepare(frame) else {
            return Ok(());
        };
        self.frames.send(frame).await.map_err(|_| ())
    }
    fn try_send(
        &self,
        frame: Result<Frame, EncryptedFramedTransportError>,
    ) -> Result<(), mpsc::error::TrySendError<()>> {
        let Some(frame) = self.prepare(frame) else {
            return Ok(());
        };
        self.frames.try_send(frame).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => mpsc::error::TrySendError::Full(()),
            mpsc::error::TrySendError::Closed(_) => mpsc::error::TrySendError::Closed(()),
        })
    }
}
fn test_path_frame_channel(
    capacity: usize,
) -> (
    TestPathFrameSender,
    PathFrameReceiver<EncryptedFramedTransportError>,
) {
    let (frames, receiver) = mpsc::channel(capacity);
    (
        TestPathFrameSender {
            frames,
            inbox: InputInbox::new(
                capacity,
                crate::protocol::codec::CodecLimits::default().max_payload_bytes,
            ),
        },
        PathFrameReceiver::new(receiver),
    )
}

struct PolicyDenyDatagramBackend;

impl ServerDatagramPortBackend for PolicyDenyDatagramBackend {
    fn open<'a>(
        &'a self,
        request: ServerDatagramOpenRequest,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let error = match request.target.port() {
                81 => return Err(ServerDatagramOpenError::new(RuntimeError::RouteRejected)),
                82 => return Err(ServerDatagramOpenError::new(RuntimeError::RouteDropped)),
                83 => return Err(ServerDatagramOpenError::capacity()),
                _ => RuntimeError::Protocol("unexpected test datagram target"),
            };
            Err(ServerDatagramOpenError::new(error))
        })
    }
}

#[derive(Default)]
struct ScriptedDatagramBackend {
    opens: Mutex<HashMap<u16, usize>>,
    feedback: Arc<std::sync::atomic::AtomicUsize>,
    received: Arc<
        Mutex<
            Vec<(
                crate::protocol::DatagramFlowId,
                crate::protocol::DatagramId,
                Bytes,
            )>,
        >,
    >,
}

impl ScriptedDatagramBackend {
    fn opens_for(&self, port: u16) -> usize {
        self.opens
            .lock()
            .expect("scripted datagram opens")
            .get(&port)
            .copied()
            .unwrap_or(0)
    }
}

impl ServerDatagramPortBackend for ScriptedDatagramBackend {
    fn open<'a>(
        &'a self,
        request: ServerDatagramOpenRequest,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>,
                > + Send
                + 'a,
        >,
    > {
        *self
            .opens
            .lock()
            .expect("scripted datagram opens")
            .entry(request.target.port())
            .or_default() += 1;
        let feedback = self.feedback.clone();
        let received = self.received.clone();
        Box::pin(async move {
            match request.target.port() {
                81 => Err(ServerDatagramOpenError::new(RuntimeError::RouteRejected)),
                82 => Err(ServerDatagramOpenError::new(RuntimeError::RouteDropped)),
                84 => Err(ServerDatagramOpenError::attachment_unavailable()),
                85 => Err(ServerDatagramOpenError::target_unavailable(Arc::new(
                    RuntimeError::OutboundConnect(
                        crate::outbound::OutboundConnectError::ProxyRejected(5),
                    ),
                ))),
                86 => Err(ServerDatagramOpenError::new(RuntimeError::Protocol(
                    "fixture wrong-flow authority",
                ))),
                _ => {
                    let flow_id = request.flow_id;
                    let (requests, mut receiver) = mpsc::channel(8);
                    tokio::spawn(async move {
                        while let Some(message) = receiver.recv().await {
                            match message {
                                crate::runtime::path::ServerDatagramWorkerMessage::Request {
                                    admission,
                                    request: datagram,
                                    ..
                                } => {
                                    received.lock().unwrap().push((flow_id, datagram.datagram_id, datagram.payload));
                                    let _ = admission.send(Ok(
                                        crate::runtime::path::ServerDatagramSendOutcome::Accepted,
                                    ));
                                }
                                crate::runtime::path::ServerDatagramWorkerMessage::ResponseFeedback { .. } => {
                                    feedback.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                }
                                crate::runtime::path::ServerDatagramWorkerMessage::Attach {
                                    attached,
                                    ..
                                } => {
                                    let _ = attached.send(());
                                }
                            }
                        }
                    });
                    Ok(request.carrier.accept_for_test(
                        request.flow_id,
                        requests,
                        Arc::new(tokio::sync::Semaphore::new(8 + 1)),
                    ))
                }
            }
        })
    }
}

#[tokio::test]
async fn server_tcp_path_input_frame_bypasses_queued_bulk_output() {
    let (tx, mut commands_rx) = reliable_path_command_channels(1);
    tx.try_enqueue_admitted_frame(
        Frame::StreamData {
            stream_id: StreamId(10),
            offset: 0,
            payload: Bytes::from_static(b"bulk"),
        },
        TrafficClass::Throughput,
    )
    .expect("fill bulk output command queue");
    let (frame_tx, mut path_frames) = test_path_frame_channel(1);
    let broker = PeerStatusBroker::new(false);
    let mut peer_status = broker.register(SessionId(1));
    frame_tx
        .send(Ok(Frame::Ping { nonce: 7 }))
        .await
        .expect("queue inbound ping");

    match recv_server_tcp_path_event(
        &mut path_frames,
        &mut commands_rx,
        &mut peer_status,
        Some(std::time::Instant::now()),
    )
    .await
    .expect("server path event")
    .expect("event")
    {
        ServerTcpPathEvent::Frame(ReceivedPathFrame::Frame(Frame::Ping { nonce })) => {
            assert_eq!(nonce, 7)
        }
        _ => panic!("expected inbound frame before queued bulk output"),
    }
}

#[tokio::test]
async fn server_tcp_peer_eof_terminates_carrier_cleanly() {
    let (_commands_tx, mut commands_rx) = reliable_path_command_channels(1);
    let (frame_tx, mut path_frames) = test_path_frame_channel(1);
    let broker = PeerStatusBroker::new(false);
    let mut peer_status = broker.register(SessionId(1));
    frame_tx
        .send(Err(EncryptedFramedTransportError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "peer closed",
        ))))
        .await
        .expect("queue peer close");

    assert!(
        recv_server_tcp_path_event(&mut path_frames, &mut commands_rx, &mut peer_status, None,)
            .await
            .expect("normal peer close")
            .is_none()
    );
}

#[tokio::test]
async fn server_tcp_native_sender_deadline_wakes_an_idle_actor() {
    let (_commands_tx, mut commands_rx) = reliable_path_command_channels(1);
    let (_frame_tx, mut path_frames) = test_path_frame_channel(1);
    let broker = PeerStatusBroker::new(false);
    let mut peer_status = broker.register(SessionId(1));
    let deadline = std::time::Instant::now();

    let event = tokio::time::timeout(
        Duration::from_secs(1),
        recv_server_tcp_path_event(
            &mut path_frames,
            &mut commands_rx,
            &mut peer_status,
            Some(deadline),
        ),
    )
    .await
    .expect("native sender observation deadline")
    .expect("server path event")
    .expect("open carrier");

    assert!(matches!(event, ServerTcpPathEvent::SenderObservationDue));
}

#[tokio::test]
async fn server_tcp_observed_ingress_captures_the_real_carrier_socket_peer() {
    let security = ServerSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
            .expect("test shared secret"),
    );
    let context = new_identity_runtime(
        Vec::new(),
        OutboundConfig::Direct,
        DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
        security,
        MppPerformanceConfig::default(),
        ResourceLimits::default(),
    )
    .paths;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind real TCP carrier");
    let client = TcpStream::connect(listener.local_addr().expect("TCP carrier address"))
        .await
        .expect("connect real TCP carrier");
    let expected_peer = client.local_addr().expect("client carrier endpoint");
    let (server, _) = listener.accept().await.expect("accept real TCP carrier");
    let observed_peer = super::super::tcp_carrier_peer(&server).expect("observe TCP carrier peer");
    let registration = context
        .reliable_streams
        .register_carrier_path_with_observed_peer(
            SessionId(206),
            UnderlayProtocol::Tcp,
            PathId(3),
            ServerLocalPathProperties::default(),
            crate::product::PrincipalPermit::for_test("test-peer"),
            observed_peer,
            Some(Arc::from("tcp-test")),
        )
        .expect("register observed TCP carrier");

    let ingress = registration.mpp_ingress().expect("TCP observed ingress");
    assert_eq!(ingress.peer(), expected_peer);
    assert_eq!(ingress.session_id(), SessionId(206));
    assert_eq!(ingress.underlay(), UnderlayProtocol::Tcp);
    assert_eq!(ingress.configured_path(), Some("tcp-test"));
    assert_eq!(ingress.path_id(), PathId(3));
    assert_eq!(ingress.path_instance_id(), registration.path_instance_id());
}

#[tokio::test]
async fn only_an_unloaded_server_prefix_updates_the_issuing_physical_clock() {
    let path = PathId(4);
    let (mut owner, _reader, _commands, _frames, _relay) =
        server_tcp_test_session(SessionId(734), path).await;
    let clock = owner.peer_timing.clone();
    owner.path_registration.bind_peer_timing(clock.clone());
    owner.commands_tx = owner.commands_tx.clone().with_peer_timing(clock.reader());
    let initial = clock.last();
    let mut write = |offset| {
        let now = std::time::Instant::now();
        let service = &mut owner.evidence.peer_service;
        service.record_written(
            &Frame::StreamData {
                stream_id: crate::protocol::StreamId(0),
                offset,
                payload: bytes::Bytes::from_static(b"single"),
            },
            now,
        );
        let Frame::PathProofData {
            proof_id, payload, ..
        } = service.marker_for_write(path, now).unwrap().unwrap()
        else {
            panic!("marker")
        };
        let ack = Frame::PathProofAck {
            path_id: path,
            proof_id,
            payload_bytes: payload.len() as u32,
        };
        (ack, now)
    };
    let (first, start) = write(0);
    let (busy, _) = write(6);
    let mut wrong = first.clone();
    if let Frame::PathProofAck { payload_bytes, .. } = &mut wrong {
        *payload_bytes += 1;
    }
    owner.handle_frame(wrong).await.unwrap();
    assert_eq!(
        clock.last(),
        initial,
        "wrong payload cannot authorize timing"
    );
    owner.handle_frame(first.clone()).await.unwrap();
    let paid = clock.last().unwrap();
    assert_ne!(
        Some(paid),
        initial,
        "valid unloaded reply must reach the server peer clock"
    );
    assert_eq!(paid.observed_at.duration_since(start), paid.elapsed);
    assert_eq!(owner.evidence.peer_service.custody().delivered_bytes, 6);
    owner.handle_frame(busy).await.unwrap();
    owner.handle_frame(first).await.unwrap();
    assert_eq!(owner.evidence.peer_service.custody().delivered_bytes, 12);
    assert_eq!(
        clock.last(),
        Some(paid),
        "queued or duplicate receipts cannot sample"
    );
}

async fn server_tcp_test_session(
    session_id: SessionId,
    path_id: PathId,
) -> (
    ServerTcpPathSession,
    EncryptedFramedStream<TcpStream>,
    crate::runtime::path::commands::ReliablePathCommandSender,
    TestPathFrameSender,
    crate::runtime::relay::ServerReliableRelayService,
) {
    server_tcp_test_session_with_mode(session_id, path_id, crate::config::ForwardingMode::L4, None)
        .await
}

async fn server_tcp_test_session_with_mode(
    session_id: SessionId,
    path_id: PathId,
    forwarding_mode: crate::config::ForwardingMode,
    command_capacity: Option<usize>,
) -> (
    ServerTcpPathSession,
    EncryptedFramedStream<TcpStream>,
    crate::runtime::path::commands::ReliablePathCommandSender,
    TestPathFrameSender,
    crate::runtime::relay::ServerReliableRelayService,
) {
    let (session, client, commands, frames, relay, _reader) =
        server_tcp_test_session_with_reader(session_id, path_id, forwarding_mode, command_capacity)
            .await;
    (session, client, commands, frames, relay)
}

async fn server_tcp_test_session_with_reader(
    session_id: SessionId,
    path_id: PathId,
    forwarding_mode: crate::config::ForwardingMode,
    command_capacity: Option<usize>,
) -> (
    ServerTcpPathSession,
    EncryptedFramedStream<TcpStream>,
    crate::runtime::path::commands::ReliablePathCommandSender,
    TestPathFrameSender,
    crate::runtime::relay::ServerReliableRelayService,
    crate::runtime::path::tcp::io::EncryptedTcpReader,
) {
    server_tcp_test_session_with_socket_setup(
        session_id,
        path_id,
        forwarding_mode,
        command_capacity,
        |_, _| None,
    )
    .await
}

async fn server_tcp_test_session_with_socket_setup(
    session_id: SessionId,
    path_id: PathId,
    forwarding_mode: crate::config::ForwardingMode,
    command_capacity: Option<usize>,
    setup: impl FnOnce(
        &TcpStream,
        &TcpStream,
    ) -> Option<crate::transport::tcp_write_admission::TcpWriteAdmission>,
) -> (
    ServerTcpPathSession,
    EncryptedFramedStream<TcpStream>,
    crate::runtime::path::commands::ReliablePathCommandSender,
    TestPathFrameSender,
    crate::runtime::relay::ServerReliableRelayService,
    crate::runtime::path::tcp::io::EncryptedTcpReader,
) {
    let security = ServerSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
            .expect("test shared secret"),
    );
    let ServerIdentityRuntime {
        paths: mut context,
        reliable_relay,
    } = new_identity_runtime(
        Vec::new(),
        OutboundConfig::Direct,
        DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
        security,
        MppPerformanceConfig::default(),
        ResourceLimits::default(),
    );
    let reliable_relay = reliable_relay.expect("L4 test server has a reliable relay");
    context.forwarding_mode = forwarding_mode;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test TCP carrier");
    let client_socket = TcpStream::connect(listener.local_addr().expect("test carrier address"))
        .await
        .expect("connect test TCP carrier");
    let (server_socket, _) = listener.accept().await.expect("accept test TCP carrier");
    let write_admission = setup(&server_socket, &client_socket);
    let client_tls = crate::transport::encrypted::test_client_tls_config();
    let server_tls = &context.tls;
    let (client_framed, server_framed) = tokio::join!(
        EncryptedFramedStream::connect(client_socket, &client_tls, context.codec_limits),
        EncryptedFramedStream::accept(server_socket, server_tls, context.codec_limits),
    );
    let mut client_framed = client_framed.expect("client protected carrier");
    let mut server_framed = server_framed.expect("server protected carrier");
    client_framed
        .write_frame(&Frame::Ping { nonce: 1 })
        .await
        .expect("initialize encrypted carrier");
    client_framed.flush().await.expect("flush carrier opener");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), server_framed.read_frame())
            .await
            .expect("carrier opener timeout")
            .expect("read carrier opener"),
        Frame::Ping { nonce: 1 }
    );
    server_framed
        .write_frame(&Frame::Pong { nonce: 1 })
        .await
        .expect("confirm encrypted carrier");
    server_framed
        .flush()
        .await
        .expect("flush carrier confirmation");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client_framed.read_frame())
            .await
            .expect("carrier confirmation timeout")
            .expect("read carrier confirmation"),
        Frame::Pong { nonce: 1 }
    );
    let (server_reader, server_writer) = server_framed.split().expect("split server carrier");

    let path_registration = context.reliable_streams.register_test_carrier_path(
        session_id,
        UnderlayProtocol::Tcp,
        path_id,
        ServerLocalPathProperties::default(),
    );
    let (commands_tx, commands_rx) = reliable_path_command_channels(command_capacity.unwrap_or(8));
    let commands = commands_tx.clone();
    let (path_frames_tx, path_frames) = test_path_frame_channel(1);
    let evidence = ServerTcpEvidenceState::new(None, None, context.mux_limits);
    let peer_status = context.peer_status.register(session_id);
    let heartbeat = Arc::new(TcpCarrierHeartbeat::new(
        context.mux_limits.tcp_path_heartbeat_interval,
        context.mux_limits.tcp_path_heartbeat_timeout,
        tokio::time::Instant::now(),
        0,
    ));
    let mut writer = ServerTcpWriter::new(server_writer);
    writer.set_write_admission(write_admission);
    (
        ServerTcpPathSession::new(ServerTcpPathAdmission {
            context,
            session_id,
            path_id,
            path_registration,
            writer,
            path_frames,
            native_terminal: None,
            heartbeat,
            peer_timing: crate::runtime::path::peer_round_trip::PeerRoundTrip::for_test(40.0, 5.0),
            commands_tx,
            commands_rx,
            evidence,
            peer_status,
        }),
        client_framed,
        commands,
        path_frames_tx,
        reliable_relay,
        server_reader,
    )
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn fill_server_tcp_send_queue_until_would_block(socket: &std::os::fd::OwnedFd) -> usize {
    use std::os::fd::AsRawFd;

    let payload = [0x5a_u8; 64 * 1024];
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let byte_limit = 1024 * 1024;
    let mut accepted = 0usize;
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "unread test peer did not reach native send WouldBlock before deadline"
        );
        let wanted = payload.len().min(byte_limit - accepted);
        assert!(
            wanted > 0,
            "bounded fixture bytes exhausted before WouldBlock"
        );
        // SAFETY: this test owns a duplicate descriptor for the exact connected
        // server socket. MSG_DONTWAIT bounds each syscall, and the initialized
        // payload remains alive for the duration of this synchronous send.
        let sent = unsafe {
            libc::send(
                socket.as_raw_fd(),
                payload.as_ptr().cast::<libc::c_void>(),
                wanted,
                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
            )
        };
        if sent > 0 {
            accepted += sent as usize;
            continue;
        }
        let error = std::io::Error::last_os_error();
        if sent < 0 && error.kind() == std::io::ErrorKind::WouldBlock {
            assert!(
                accepted > 0,
                "fixture reached WouldBlock after native writes"
            );
            return accepted;
        }
        if sent < 0 && error.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        panic!("native socket saturation failed: result={sent}, error={error}");
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn server_tcp_send_one_would_block(socket: &std::os::fd::OwnedFd) -> bool {
    use std::os::fd::AsRawFd;

    let byte = [0x5a_u8; 1];
    // SAFETY: the fixture owns this duplicate descriptor and the one-byte
    // payload remains valid for the nonblocking syscall.
    let sent = unsafe {
        libc::send(
            socket.as_raw_fd(),
            byte.as_ptr().cast::<libc::c_void>(),
            byte.len(),
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    if sent == -1 {
        let error = std::io::Error::last_os_error();
        assert_eq!(
            error.kind(),
            std::io::ErrorKind::WouldBlock,
            "bounded socket saturation check: {error}"
        );
        true
    } else {
        assert_eq!(sent, 1, "one-byte saturation probe is complete");
        false
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
async fn fill_server_tcp_send_queue_until_stably_blocked(socket: &std::os::fd::OwnedFd) -> usize {
    let mut accepted = fill_server_tcp_send_queue_until_would_block(socket);
    let mut consecutive_blocked_checks = 0;
    for _ in 0..8 {
        // Let the loopback peer kernel acknowledge bytes already in flight.
        // If that reopens local send capacity, refill it before starting the
        // server actor; the peer application deliberately does not read.
        tokio::time::sleep(Duration::from_millis(20)).await;
        if server_tcp_send_one_would_block(socket) {
            consecutive_blocked_checks += 1;
            if consecutive_blocked_checks == 3 {
                return accepted;
            }
            continue;
        }
        consecutive_blocked_checks = 0;
        accepted += 1;
        accepted += fill_server_tcp_send_queue_until_would_block(socket);
        assert!(accepted <= 8 * 1024 * 1024, "fixture refill stays bounded");
    }
    panic!("fixture did not reach stable native backpressure after {accepted} bytes");
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn set_test_tcp_socket_buffer(socket: &TcpStream, option: libc::c_int, bytes: libc::c_int) {
    use std::os::fd::AsRawFd;

    // SAFETY: setsockopt reads this initialized integer synchronously and
    // changes only the test-owned connected socket before its actor starts.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            option,
            (&bytes as *const libc::c_int).cast(),
            std::mem::size_of_val(&bytes) as libc::socklen_t,
        )
    };
    assert_eq!(
        result,
        0,
        "set bounded test socket buffer: {}",
        std::io::Error::last_os_error()
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
async fn assert_heartbeat_deadline_cancels_blocked_server_writer(
    session_id: SessionId,
    ordinary_frame_first: bool,
) {
    use std::os::fd::AsFd;

    let mut writer_socket = None;
    let (mut session, _client, commands, _frames, _relay, _reader) =
        server_tcp_test_session_with_socket_setup(
            session_id,
            PathId(0),
            crate::config::ForwardingMode::L4,
            None,
            |socket, client_socket| {
                set_test_tcp_socket_buffer(client_socket, libc::SO_RCVBUF, 1024);
                set_test_tcp_socket_buffer(socket, libc::SO_SNDBUF, 4096);
                writer_socket = Some(
                    socket
                        .as_fd()
                        .try_clone_to_owned()
                        .expect("duplicate exact server socket for bounded saturation"),
                );
                None
            },
        )
        .await;
    let context = session.context.clone();
    let writer_socket = writer_socket.expect("captured exact server socket");
    let accepted = fill_server_tcp_send_queue_until_stably_blocked(&writer_socket).await;
    assert!(
        accepted > 0,
        "stable saturation used actual native send bytes"
    );
    let heartbeat = Arc::new(TcpCarrierHeartbeat::new(
        Duration::from_millis(100),
        Duration::from_millis(300),
        tokio::time::Instant::now(),
        0,
    ));
    session.heartbeat = heartbeat.clone();

    if ordinary_frame_first {
        commands
            .try_enqueue_admitted_frame(
                Frame::StreamData {
                    stream_id: StreamId(730),
                    offset: 0,
                    payload: Bytes::from(vec![0x31; 16 * 1024]),
                },
                TrafficClass::Throughput,
            )
            .expect("queue ordinary protected writer frame");
    }

    let mut actor = tokio::spawn(session.run());
    if ordinary_frame_first {
        tokio::time::timeout(Duration::from_millis(100), async {
            while commands.writer_pending_bytes() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ordinary frame enters the still-uncommitted writer transaction");
        assert!(commands.writer_pending_bytes() > 0);
        assert!(heartbeat.next_due_at().is_some());
    } else {
        tokio::time::timeout(Duration::from_secs(1), async {
            while heartbeat.next_due_at().is_some() {
                assert!(heartbeat.current_failure().is_none());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("heartbeat PING is claimed before its immutable deadline");
        assert!(heartbeat.current_failure().is_none());
    }
    let completed = tokio::time::timeout(Duration::from_secs(2), &mut actor).await;
    if completed.is_err() {
        actor.abort();
    }
    completed
        .expect("outer heartbeat deadline cancels the blocked writer")
        .expect("server TCP session task joins")
        .expect("heartbeat send-progress expiry retires the exact carrier cleanly");
    assert_eq!(
        heartbeat.current_failure(),
        Some(TcpCarrierHeartbeatFailure::SendProgressTimeout)
    );
    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "blocked writer expiry removes only its exact test carrier"
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn server_tcp_heartbeat_outer_deadline_cancels_real_blocked_writes() {
    assert_heartbeat_deadline_cancels_blocked_server_writer(SessionId(730), true).await;
    assert_heartbeat_deadline_cancels_blocked_server_writer(SessionId(731), false).await;
}

#[tokio::test]
async fn server_tcp_due_heartbeat_preempts_ready_ordinary_command() {
    let (mut session, mut client, commands, _frames, _relay, _reader) =
        server_tcp_test_session_with_reader(
            SessionId(734),
            PathId(0),
            crate::config::ForwardingMode::L4,
            Some(8),
        )
        .await;
    let heartbeat = Arc::new(TcpCarrierHeartbeat::new(
        Duration::from_millis(200),
        Duration::from_millis(600),
        tokio::time::Instant::now(),
        0,
    ));
    let due_at = heartbeat.next_due_at().expect("initial idle schedule");
    session.heartbeat = heartbeat.clone();
    commands
        .try_enqueue_admitted_frame(
            Frame::StreamAck {
                stream_id: StreamId(734),
                scope_start: None,
                ranges: Vec::new(),
            },
            TrafficClass::Control,
        )
        .expect("ordinary outbound command is ready before the heartbeat");
    assert!(commands.pending_bytes() > 0);
    tokio::time::sleep_until(due_at).await;

    let actor = tokio::spawn(session.run());
    let first = tokio::time::timeout(Duration::from_secs(1), client.read_frame())
        .await
        .expect("due heartbeat is not starved by a ready command")
        .expect("read first server frame");
    assert!(
        matches!(first, Frame::Ping { .. }),
        "the ready ordinary command must remain ordered after the due PING; first frame was {first:?}"
    );
    let second = tokio::time::timeout(Duration::from_secs(1), client.read_frame())
        .await
        .expect("ordinary command remains serviceable after PING")
        .expect("read queued ordinary frame");
    assert!(matches!(
        second,
        Frame::StreamAck {
            stream_id: StreamId(734),
            ..
        }
    ));
    assert!(heartbeat.current_failure().is_none());

    actor.abort();
    let _ = actor.await;
}

#[tokio::test]
async fn server_tcp_heartbeat_repeats_and_overlaps_peer_ping() {
    use crate::runtime::path::commands::reliable_path_writer_frame_queue;
    use crate::runtime::path::tcp::io::spawn_encrypted_tcp_reader_with_received_terminal_result;

    let session_id = SessionId(732);
    let path_id = PathId(0);
    let (mut session, mut client, commands, _path_frames, _relay, server_reader) =
        server_tcp_test_session_with_reader(
            session_id,
            path_id,
            crate::config::ForwardingMode::L4,
            None,
        )
        .await;
    drop(_path_frames);
    let heartbeat = Arc::new(TcpCarrierHeartbeat::new(
        Duration::from_millis(100),
        Duration::from_millis(500),
        tokio::time::Instant::now(),
        0,
    ));
    session.heartbeat = heartbeat.clone();
    let observed_commands = commands.clone();
    let observed_path_state = session.path_registration.state_handle();
    let observed_context = session.context.clone();
    let observed_heartbeat = heartbeat.clone();
    let terminal_commands = commands.clone();
    let (path_frames, native_terminal) = spawn_encrypted_tcp_reader_with_received_terminal_result(
        server_reader,
        reliable_path_writer_frame_queue(session.context.mux_limits),
        session.context.codec_limits.max_payload_bytes,
        move |frame| {
            observe_authenticated_server_tcp_frame(
                frame,
                session_id,
                path_id,
                &observed_commands,
                &observed_path_state,
                &observed_context,
                &observed_heartbeat,
            )
        },
        move || terminal_commands.terminate_failed_path(),
    );
    session.path_frames = path_frames;
    session.native_terminal = Some(native_terminal);
    let actor = tokio::spawn(session.run());

    for challenge in 0..2 {
        let ping = tokio::time::timeout(Duration::from_secs(2), client.read_frame())
            .await
            .expect("server heartbeat PING arrives")
            .expect("read server heartbeat PING");
        let Frame::Ping { nonce } = ping else {
            panic!("expected heartbeat PING, received {ping:?}");
        };
        if challenge == 1 {
            client
                .write_frame(&Frame::Ping { nonce: 733 })
                .await
                .expect("send peer PING during server heartbeat");
        }
        client
            .write_frame(&Frame::Pong { nonce })
            .await
            .expect("answer server PING on the same carrier");
        client.flush().await.expect("flush heartbeat response");
        if challenge == 1 {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), client.read_frame())
                    .await
                    .expect("server responds to simultaneous peer PING")
                    .expect("read response to peer PING"),
                Frame::Pong { nonce: 733 }
            );
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while heartbeat.next_due_at().is_none() {
                assert!(heartbeat.current_failure().is_none());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("same-carrier PONG resets the next idle deadline");
    }

    assert!(heartbeat.current_failure().is_none());
    actor.abort();
    let _ = actor.await;
}

#[tokio::test]
async fn restart_missing_stream_resets_without_retiring_tcp_carrier() {
    // Reconnecting authenticates the retained client SessionId into the new
    // server's empty registry. Its old logical stream no longer exists there.
    let (session, mut client, _commands, path_frames, _relay) =
        server_tcp_test_session(SessionId(611), PathId(0)).await;
    let context = session.context.clone();
    assert_eq!(
        context.reliable_streams.management_snapshot().paths.len(),
        1
    );
    assert_eq!(
        context
            .reliable_streams
            .management_snapshot()
            .active_streams,
        0
    );
    let actor = tokio::spawn(session.run());
    for phase in [
        StreamAttachmentPhase::Ordinary,
        StreamAttachmentPhase::Startup,
    ] {
        path_frames
            .send(Ok(Frame::OpenStream {
                stream_id: StreamId(17),
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
                demand: StreamDemandHint::Latency,
                return_plan: StreamReturnPlan {
                    phase,
                    ..Default::default()
                },
            }))
            .await
            .expect("deliver retained stream recovery after server restart");

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), client.read_frame())
                .await
                .expect("terminal reply is prompt")
                .expect("stream reset"),
            Frame::StreamReset {
                stream_id: StreamId(17),
                reason: ResetReason::RemoteClosed
            }
        );
    }
    let snapshot = context.reliable_streams.management_snapshot();
    assert_eq!(
        snapshot.paths.len(),
        1,
        "missing stream does not retire carrier"
    );
    assert_eq!(snapshot.active_streams, 0, "no target owner was created");
    path_frames
        .send(Ok(Frame::Ping { nonce: 19 }))
        .await
        .expect("carrier remains usable");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), client.read_frame())
            .await
            .expect("pong prompt")
            .expect("pong"),
        Frame::Pong { nonce: 19 }
    );
    actor.abort();
    let _ = actor.await;
}

#[tokio::test]
async fn restart_stale_ordinary_open_preserves_new_startup_sibling() {
    let (mut session, mut client, _commands, _path_frames, _relay) =
        server_tcp_test_session(SessionId(612), PathId(0)).await;
    let context = session.context.clone();
    let fresh_id = StreamId(18);
    session
        .handle_frame(Frame::OpenStream {
            stream_id: fresh_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        })
        .await
        .expect("fresh STARTUP is accepted by the restarted server");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), client.read_frame())
            .await
            .expect("read admission promptly")
            .expect("admission frame"),
        Frame::StreamMaxData {
            stream_id: fresh_id,
            max_offset: 0
        }
    );
    assert!(matches!(
        client.read_frame().await.unwrap(),
        Frame::PathProofData {
            path_id: PathId(0),
            ..
        }
    ));
    assert_eq!(
        context
            .reliable_streams
            .management_snapshot()
            .active_streams,
        1
    );

    session
        .handle_frame(Frame::OpenStream {
            stream_id: StreamId(17),
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
            demand: StreamDemandHint::Latency,
            return_plan: StreamReturnPlan {
                phase: StreamAttachmentPhase::Ordinary,
                ..Default::default()
            },
        })
        .await
        .expect("old browser stream retries beside new stream");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), client.read_frame())
            .await
            .expect("prompt reset")
            .expect("reset frame"),
        Frame::StreamReset {
            stream_id: StreamId(17),
            reason: ResetReason::RemoteClosed
        }
    );
    let snapshot = context.reliable_streams.management_snapshot();
    assert_eq!(snapshot.paths.len(), 1);
    assert_eq!(
        snapshot.active_streams, 1,
        "fresh sibling owner remains intact"
    );
}

#[tokio::test]
async fn restart_retained_stream_accepts_ordinary_on_a_new_carrier() {
    let (mut session, _client, _commands, _path_frames, _relay) =
        server_tcp_test_session(SessionId(613), PathId(0)).await;
    let stream_id = StreamId(17);
    let target = TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80)));
    session
        .handle_frame(Frame::OpenStream {
            stream_id,
            target: target.clone(),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        })
        .await
        .expect("initial stream exists while server state is retained");
    let registration = session.context.reliable_streams.register_test_carrier_path(
        session.session_id,
        UnderlayProtocol::Tcp,
        PathId(1),
        ServerLocalPathProperties::default(),
    );
    let (commands, _receivers) = reliable_path_command_channels(8);
    let result = session
        .context
        .reliable_streams
        .open_or_attach(crate::runtime::path::ServerStreamOpenRequest {
            session_id: session.session_id,
            stream_id,
            target,
            initial_demand: StreamDemandHint::Latency,
            return_plan: StreamReturnPlan {
                phase: StreamAttachmentPhase::Ordinary,
                ..Default::default()
            },
            attachment: crate::runtime::path::ServerStreamPathAttachment {
                path_registration: registration,
                commands,
                max_frame_payload_bytes: session.context.mux_limits.max_payload_bytes,
            },
            mux_limits: session.context.mux_limits,
        })
        .await
        .expect("same recovery is legal while its target state survives");
    assert!(matches!(
        result,
        crate::runtime::path::ServerStreamOpenOutcome::Existing(_, _)
    ));
    assert_eq!(
        session
            .context
            .reliable_streams
            .management_snapshot()
            .active_streams,
        1
    );
}

#[tokio::test]
async fn late_startup_after_final_refuses_only_the_tcp_attachment() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, commands, path_frames, _relay) =
            server_tcp_test_session(SessionId(614), PathId(1)).await;
        let context = session.context.clone();
        let session_id = session.session_id;
        let stream_id = StreamId(51);
        let sibling_id = StreamId(52);
        let target = TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80)));
        let opening = context.reliable_streams.register_test_carrier_path(
            session_id,
            UnderlayProtocol::Tcp,
            PathId(0),
            ServerLocalPathProperties::default(),
        );
        let (opening_commands, _opening_receiver) = reliable_path_command_channels(8);
        let plan = StreamReturnPlan {
            trigger_bytes: 58_400,
            candidate_total: 2,
            candidate_tier: PathUsage::Available,
            phase: StreamAttachmentPhase::Create,
            candidate_ordinal: 0,
        };
        let opened = context
            .reliable_streams
            .open_or_attach(crate::runtime::path::ServerStreamOpenRequest {
                session_id,
                stream_id,
                target: target.clone(),
                initial_demand: StreamDemandHint::Latency,
                return_plan: plan,
                attachment: crate::runtime::path::ServerStreamPathAttachment {
                    path_registration: opening.clone(),
                    commands: opening_commands,
                    max_frame_payload_bytes: context.mux_limits.max_payload_bytes,
                },
                mux_limits: context.mux_limits,
            })
            .await
            .expect("CREATE accepted on carrier A");
        assert!(matches!(
            opened,
            crate::runtime::path::ServerStreamOpenOutcome::New(..)
        ));
        session
            .handle_frame(Frame::OpenStream {
                stream_id: sibling_id,
                target: target.clone(),
                demand: StreamDemandHint::Latency,
                return_plan: Default::default(),
            })
            .await
            .expect("unrelated logical stream already owns carrier B");
        assert_eq!(
            client.read_frame().await.expect("sibling accepted"),
            Frame::StreamMaxData {
                stream_id: sibling_id,
                max_offset: 0,
            }
        );

        assert!(matches!(
            client.read_frame().await.unwrap(),
            Frame::PathProofData {
                path_id: PathId(1),
                ..
            }
        ));

        // B's STARTUP was written before the local attempt timed out. Keep its
        // delivery pending while the accepted-or-failed requester publishes
        // FINAL on A. These independent carriers have no cross-carrier fence.
        let delayed_open = Frame::OpenStream {
            stream_id,
            target: target.clone(),
            demand: StreamDemandHint::Latency,
            return_plan: StreamReturnPlan {
                phase: StreamAttachmentPhase::Startup,
                candidate_ordinal: 1,
                ..plan
            },
        };
        context
            .reliable_streams
            .route_frame(
                &opening,
                stream_id,
                Frame::StreamReturnPlanFinal {
                    stream_id,
                    retained_ordinals: vec![0],
                },
            )
            .await
            .expect("FINAL omits the locally failed B attempt");
        let actor = tokio::spawn(session.run());
        path_frames
            .send(Ok(delayed_open))
            .await
            .expect("deliver already-published late STARTUP");
        assert_eq!(
            client
                .read_frame()
                .await
                .expect("late enrollment has an attachment-scoped reply"),
            Frame::StreamDetach { stream_id }
        );
        // Cancellation is ordered after OPEN on B; no Product data is allowed
        // before acceptance. Its trailing zero grant and DETACH are harmless.
        path_frames
            .send(Ok(Frame::StreamMaxData {
                stream_id,
                max_offset: 0,
            }))
            .await
            .expect("trailing opener credit");
        path_frames
            .send(Ok(Frame::StreamDetach { stream_id }))
            .await
            .expect("ordered canceled-attempt detach");
        commands
            .send_stream_ordered_frame(
                Frame::StreamData {
                    stream_id: sibling_id,
                    offset: 0,
                    payload: Bytes::from_static(b"sibling"),
                },
                TrafficClass::Latency,
            )
            .await
            .expect("sibling still sends on the same carrier");
        assert_eq!(
            client
                .read_frame()
                .await
                .expect("sibling payload after obsolete enrollment"),
            Frame::StreamData {
                stream_id: sibling_id,
                offset: 0,
                payload: Bytes::from_static(b"sibling"),
            }
        );
        let Frame::PathProofData {
            path_id,
            proof_id,
            payload,
        } = client.read_frame().await.unwrap()
        else {
            panic!("sibling transaction includes an ordered-prefix marker");
        };
        path_frames
            .send(Ok(crate::runtime::path::proof::path_proof_ack_frame(
                path_id,
                proof_id,
                payload.len(),
            )))
            .await
            .unwrap();
        path_frames
            .send(Ok(Frame::OpenStream {
                stream_id,
                target,
                demand: StreamDemandHint::Latency,
                return_plan: StreamReturnPlan {
                    phase: StreamAttachmentPhase::Ordinary,
                    ..plan
                },
            }))
            .await
            .expect("later Ordinary attachment uses retained logical state");
        assert_eq!(
            client
                .read_frame()
                .await
                .expect("ordinary attachment accepted"),
            Frame::StreamMaxData {
                stream_id,
                max_offset: 0,
            }
        );
        let snapshot = context.reliable_streams.management_snapshot();
        assert_eq!(
            snapshot.paths.len(),
            2,
            "neither physical carrier was retired"
        );
        assert_eq!(
            snapshot.active_streams, 2,
            "no Product reset or replacement target"
        );
        actor.abort();
        let _ = actor.await;
    })
    .await
    .expect("late STARTUP scope test completes without a carrier stall");
}

#[tokio::test]
async fn server_tcp_l3_mode_rejects_l4_forwarding_opens() {
    let (mut session, mut client, _commands, _path_frames, _relay) =
        server_tcp_test_session_with_mode(
            SessionId(207),
            PathId(0),
            crate::config::ForwardingMode::L3,
            None,
        )
        .await;
    let stream_id = StreamId(1);
    session
        .handle_frame(Frame::OpenStream {
            stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        })
        .await
        .expect("reject L4 stream open in L3 mode");
    assert_eq!(
        client.read_frame().await.expect("stream rejection"),
        Frame::StreamDetach { stream_id }
    );

    let flow_id = crate::protocol::DatagramFlowId(2);
    session
        .handle_frame(Frame::OpenDatagramFlow {
            flow_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 53))),
        })
        .await
        .expect("reject L4 datagram open in L3 mode");
    assert_eq!(
        client.read_frame().await.expect("datagram rejection"),
        Frame::DatagramClose { flow_id }
    );
}

#[tokio::test]
async fn server_tcp_route_denials_are_flow_local_and_drop_is_silent() {
    let session_id = SessionId(208);
    let path_id = PathId(0);
    let (mut session, mut client, commands, _path_frames, _relay) =
        server_tcp_test_session(session_id, path_id).await;
    session.context.reliable_streams = session
        .context
        .reliable_streams
        .clone()
        .with_target_admission(Arc::new(|_, _, target| {
            Ok(match target.port() {
                81 => ServerTargetAdmission::Reject,
                82 => ServerTargetAdmission::Drop,
                _ => ServerTargetAdmission::Allow,
            })
        }));

    let sibling_stream_id = StreamId(80);
    session
        .handle_frame(Frame::OpenStream {
            stream_id: sibling_stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        })
        .await
        .expect("open allowed sibling stream");
    assert_eq!(
        client.read_frame().await.expect("sibling zero admission"),
        Frame::StreamMaxData {
            stream_id: sibling_stream_id,
            max_offset: 0,
        }
    );
    assert!(matches!(
        client.read_frame().await.unwrap(),
        Frame::PathProofData {
            path_id: PathId(0),
            ..
        }
    ));
    let rejected_stream_id = StreamId(81);
    session
        .handle_frame(Frame::OpenStream {
            stream_id: rejected_stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        })
        .await
        .expect("reject one logical stream");
    assert_eq!(
        client.read_frame().await.expect("stream refusal"),
        Frame::StreamDetach {
            stream_id: rejected_stream_id,
        }
    );

    let dropped_stream_id = StreamId(82);
    session
        .handle_frame(Frame::OpenStream {
            stream_id: dropped_stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        })
        .await
        .expect("silently drop one logical stream");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), client.read_frame())
            .await
            .is_err(),
        "route drop must not emit an MPP response",
    );
    assert_eq!(
        session
            .context
            .reliable_streams
            .management_snapshot()
            .active_streams,
        1,
        "denied opens must preserve the allowed sibling logical stream",
    );

    let sibling_frame = Frame::StreamMaxData {
        stream_id: sibling_stream_id,
        max_offset: 4096,
    };
    commands
        .send_stream_ordered_frame(sibling_frame.clone(), TrafficClass::Latency)
        .await
        .expect("queue sibling output after route denials");
    let command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue sibling output");
    assert!(matches!(
        session
            .drain_commands(command)
            .await
            .expect("write sibling output after route denials"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        client.read_frame().await.expect("sibling output"),
        sibling_frame,
        "the shared TCP carrier must remain usable after both denial kinds",
    );
}

#[tokio::test]
async fn server_tcp_datagram_route_denials_are_flow_local_and_drop_is_silent() {
    let session_id = SessionId(209);
    let path_id = PathId(0);
    let (mut session, mut client, _commands, _path_frames, _relay) =
        server_tcp_test_session(session_id, path_id).await;
    session.context.datagrams = Some(ServerDatagramPort::new(Arc::new(PolicyDenyDatagramBackend)));

    let rejected_flow_id = crate::protocol::DatagramFlowId(81);
    session
        .handle_frame(Frame::OpenDatagramFlow {
            flow_id: rejected_flow_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
        })
        .await
        .expect("reject one TCP-carried datagram flow");
    assert_eq!(
        client.read_frame().await.expect("datagram refusal"),
        Frame::DatagramClose {
            flow_id: rejected_flow_id,
        }
    );

    let dropped_flow_id = crate::protocol::DatagramFlowId(82);
    session
        .handle_frame(Frame::OpenDatagramFlow {
            flow_id: dropped_flow_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
        })
        .await
        .expect("silently drop one TCP-carried datagram flow");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), client.read_frame())
            .await
            .is_err(),
        "datagram drop must not emit an MPP response",
    );

    let saturated_flow_id = crate::protocol::DatagramFlowId(83);
    for _ in 0..2 {
        session
            .handle_frame(Frame::OpenDatagramFlow {
                flow_id: saturated_flow_id,
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 83))),
            })
            .await
            .expect("map shared registry saturation to a flow-local close");
        assert_eq!(
            client.read_frame().await.expect("registry capacity close"),
            Frame::DatagramClose {
                flow_id: saturated_flow_id,
            },
        );
    }

    session
        .handle_frame(Frame::Ping { nonce: 209 })
        .await
        .expect("use shared TCP carrier after datagram denials");
    assert_eq!(
        client.read_frame().await.expect("carrier pong"),
        Frame::Pong { nonce: 209 },
        "a denied datagram flow must not tear down its shared TCP carrier",
    );
}

#[tokio::test]
async fn server_tcp_datagram_tombstones_are_deterministic_bounded_and_flow_local() {
    let session_id = SessionId(210);
    let path_id = PathId(0);
    let (mut session, mut client, _commands, _path_frames, _relay) =
        server_tcp_test_session(session_id, path_id).await;
    session.context.max_udp_flows_per_session = 2;
    session.datagrams = ServerTcpDatagramState::new(2);
    let backend = Arc::new(ScriptedDatagramBackend::default());
    session.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));

    let reject_id = crate::protocol::DatagramFlowId(81);
    let reject_open = Frame::OpenDatagramFlow {
        flow_id: reject_id,
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
    };
    session
        .handle_frame(reject_open.clone())
        .await
        .expect("reject datagram open");
    assert_eq!(
        client.read_frame().await.expect("initial rejection"),
        Frame::DatagramClose { flow_id: reject_id },
    );
    session
        .handle_frame(Frame::DatagramData {
            flow_id: reject_id,
            datagram_id: crate::protocol::DatagramId(1),
            ttl_ms: 0,
            payload: Bytes::from_static(b"late-rejected"),
        })
        .await
        .expect("ignore in-flight rejected data");
    session
        .handle_frame(Frame::DatagramFeedback {
            flow_id: reject_id,
            received: vec![crate::protocol::OffsetRange::new(0, 1).expect("feedback range")],
        })
        .await
        .expect("ignore in-flight rejected feedback");
    session
        .handle_frame(reject_open.clone())
        .await
        .expect("repeat rejected open from tombstone");
    assert_eq!(
        client.read_frame().await.expect("repeated rejection"),
        Frame::DatagramClose { flow_id: reject_id },
    );
    assert_eq!(
        backend.opens_for(81),
        1,
        "reject tombstone must bypass policy"
    );

    let drop_id = crate::protocol::DatagramFlowId(82);
    let drop_open = Frame::OpenDatagramFlow {
        flow_id: drop_id,
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
    };
    session
        .handle_frame(drop_open.clone())
        .await
        .expect("drop datagram open");
    session
        .handle_frame(Frame::DatagramData {
            flow_id: drop_id,
            datagram_id: crate::protocol::DatagramId(2),
            ttl_ms: 0,
            payload: Bytes::from_static(b"late-dropped"),
        })
        .await
        .expect("ignore in-flight dropped data");
    session
        .handle_frame(Frame::DatagramFeedback {
            flow_id: drop_id,
            received: Vec::new(),
        })
        .await
        .expect("ignore in-flight dropped feedback");
    session
        .handle_frame(drop_open)
        .await
        .expect("repeat silent drop from tombstone");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), client.read_frame())
            .await
            .is_err(),
        "initial and repeated drop must stay silent",
    );
    assert_eq!(
        backend.opens_for(82),
        1,
        "drop tombstone must bypass policy"
    );
    assert_eq!(session.datagrams.tombstone_count(), 2);

    for (flow, port) in [(1, 90), (2, 91)] {
        session
            .handle_frame(Frame::OpenDatagramFlow {
                flow_id: crate::protocol::DatagramFlowId(flow),
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], port))),
            })
            .await
            .expect("open accepted sibling flow");
    }
    let accepted_id = crate::protocol::DatagramFlowId(1);
    session
        .handle_frame(Frame::DatagramData {
            flow_id: accepted_id,
            datagram_id: crate::protocol::DatagramId(3),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"accepted"),
        })
        .await
        .expect("send accepted sibling data");
    let completion = session.datagrams.next_admission().await.unwrap();
    let effect = session.datagrams.finish_admission(completion).unwrap();
    session.apply_datagram_effect(effect).await.unwrap();
    assert!(matches!(
        client.read_frame().await.expect("accepted feedback"),
        Frame::DatagramFeedback { flow_id, .. } if flow_id == accepted_id
    ));
    session
        .handle_frame(Frame::DatagramFeedback {
            flow_id: accepted_id,
            received: Vec::new(),
        })
        .await
        .expect("route accepted sibling feedback");
    tokio::time::timeout(Duration::from_secs(1), async {
        while backend.feedback.load(std::sync::atomic::Ordering::Relaxed) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("accepted sibling feedback routing timeout");

    let capacity_id = crate::protocol::DatagramFlowId(3);
    let capacity_open = Frame::OpenDatagramFlow {
        flow_id: capacity_id,
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 92))),
    };
    session
        .handle_frame(capacity_open.clone())
        .await
        .expect("reject at accepted-flow capacity");
    assert_eq!(
        client.read_frame().await.expect("capacity rejection"),
        Frame::DatagramClose {
            flow_id: capacity_id,
        },
    );
    assert_eq!(backend.opens_for(92), 0);
    assert_eq!(
        session.datagrams.tombstone_count(),
        2,
        "tombstones have an independent bound and do not consume accepted slots",
    );

    session
        .handle_frame(Frame::DatagramClose {
            flow_id: accepted_id,
        })
        .await
        .expect("close one accepted flow");
    session
        .handle_frame(capacity_open)
        .await
        .expect("repeat capacity tombstone after capacity becomes available");
    assert_eq!(
        client
            .read_frame()
            .await
            .expect("repeated capacity rejection"),
        Frame::DatagramClose {
            flow_id: capacity_id,
        },
    );
    assert_eq!(backend.opens_for(92), 0);

    session
        .handle_frame(reject_open)
        .await
        .expect("re-evaluate LRU-evicted rejection");
    assert_eq!(
        client.read_frame().await.expect("re-evaluated rejection"),
        Frame::DatagramClose { flow_id: reject_id },
    );
    assert_eq!(backend.opens_for(81), 2, "oldest tombstone must be evicted");
    assert_eq!(session.datagrams.tombstone_count(), 2);

    let unknown_id = crate::protocol::DatagramFlowId(999);
    session
        .handle_frame(Frame::DatagramData {
            flow_id: unknown_id,
            datagram_id: crate::protocol::DatagramId(4),
            ttl_ms: 0,
            payload: Bytes::from_static(b"unknown"),
        })
        .await
        .expect("ignore unknown data");
    session
        .handle_frame(Frame::DatagramFeedback {
            flow_id: unknown_id,
            received: Vec::new(),
        })
        .await
        .expect("ignore unknown feedback");
    session
        .handle_frame(Frame::DatagramClose {
            flow_id: capacity_id,
        })
        .await
        .expect("close capacity tombstone");
    assert_eq!(session.datagrams.tombstone_count(), 1);

    session
        .handle_frame(Frame::Ping { nonce: 210 })
        .await
        .expect("use carrier after stale datagram frames");
    assert_eq!(
        client.read_frame().await.expect("carrier pong"),
        Frame::Pong { nonce: 210 },
    );
}

#[tokio::test]
async fn server_tcp_terminal_reset_precedes_detach_and_preserves_shared_session() {
    let session_id = SessionId(202);
    let path_id = PathId(0);
    let (mut session, mut client_framed, commands_for_streams, _path_frames_tx, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let proof_elapsed = Duration::from_millis(1);
    session.context.reliable_streams.record_path_proof_success(
        &session.path_registration,
        PathProofObservation {
            proof_id: 1,
            elapsed: proof_elapsed,
            sent_at: Instant::now()
                .checked_sub(proof_elapsed)
                .expect("test validation instant"),
        },
    );
    session
        .handle_frame(Frame::PathStatus {
            path_id,
            sequence: 1,
            usage: PathUsage::Backup,
        })
        .await
        .expect("record exact TCP path usage advertisement");
    assert!(matches!(
        session
            .handle_frame(Frame::PathStatus {
                path_id: PathId(path_id.0 + 1),
                sequence: 2,
                usage: PathUsage::Available,
            })
            .await,
        Err(RuntimeError::Protocol(
            "TCP path usage advertisement path mismatch"
        ))
    ));
    let terminal_stream_id = StreamId(301);
    let sibling_stream_id = StreamId(302);
    let target = TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80)));
    for stream_id in [terminal_stream_id, sibling_stream_id] {
        let reply = session
            .handle_frame(Frame::OpenStream {
                stream_id,
                target: target.clone(),
                demand: StreamDemandHint::throughput(),
                return_plan: Default::default(),
            })
            .await
            .unwrap();
        assert!(matches!(reply, super::ServerTcpFrameDisposition::Continue));
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), client_framed.read_frame())
                .await
                .expect("zero-credit TCP carrier admission timeout")
                .expect("read zero-credit TCP carrier admission"),
            Frame::StreamMaxData {
                stream_id,
                max_offset: 0
            }
        );
        assert!(try_recv_reliable_path_command(&mut session.commands_rx).is_none());
    }

    commands_for_streams
        .send_stream_ordered_reset_and_close(
            terminal_stream_id,
            ResetReason::Refused,
            TrafficClass::Throughput,
        )
        .await
        .expect("queue terminal TCP command");
    let terminal = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue terminal TCP command");
    session.deferred_input = Some(ReceivedPathFrame::Frame(Frame::StreamRequalifyData {
        stream_id: terminal_stream_id,
        probe_id: 301,
        offset: 0,
        payload: Bytes::from_static(b"deferred-terminal-probe"),
    }));
    assert!(matches!(
        session
            .drain_commands(terminal)
            .await
            .expect("write terminal TCP command"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client_framed.read_frame())
            .await
            .expect("terminal TCP reset timeout")
            .expect("read terminal TCP reset"),
        Frame::StreamReset {
            stream_id: terminal_stream_id,
            reason: ResetReason::Refused,
        }
    );
    assert!(
        !session.streams.is_empty(),
        "terminal detach must preserve the sibling stream on the shared TCP session"
    );
    assert_eq!(commands_for_streams.pending_bytes(), 0);
    assert_eq!(commands_for_streams.writer_pending_bytes(), 0);
    assert!(matches!(
        session.deferred_input,
        Some(ReceivedPathFrame::Frame(Frame::StreamRequalifyData {
            probe_id: 301,
            ..
        }))
    ));

    let sibling_frame = Frame::StreamMaxData {
        stream_id: sibling_stream_id,
        max_offset: 4096,
    };
    commands_for_streams
        .send_stream_ordered_frame(sibling_frame.clone(), TrafficClass::Throughput)
        .await
        .expect("queue sibling TCP output");
    let sibling_command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue sibling TCP output");
    assert!(matches!(
        session
            .drain_commands(sibling_command)
            .await
            .expect("write sibling TCP output"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client_framed.read_frame())
            .await
            .expect("sibling TCP output timeout")
            .expect("read sibling TCP output"),
        sibling_frame
    );
    assert_eq!(commands_for_streams.writer_pending_bytes(), 0);

    commands_for_streams
        .send_stream_ordered_close(sibling_stream_id, TrafficClass::Throughput)
        .await
        .expect("queue close while exact probe input remains deferred");
    let close = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue close while exact probe input remains deferred");
    assert!(matches!(
        session
            .drain_commands(close)
            .await
            .expect("close without consuming deferred input"),
        ServerTcpSessionDisposition::Continue
    ));
    assert!(
        session.streams.is_empty(),
        "the terminal command must have removed only its own TCP attachment"
    );
    assert!(matches!(
        session.deferred_input,
        Some(ReceivedPathFrame::Frame(Frame::StreamRequalifyData {
            probe_id: 301,
            ..
        }))
    ));
}

#[tokio::test]
async fn server_tcp_deferred_probe_drain_releases_dequeued_command_accounting() {
    let stream_id = StreamId(304);
    let (mut session, mut client, commands, _path_frames, _relay) =
        server_tcp_test_session(SessionId(304), PathId(0)).await;
    // PING has zero queue-debt bytes but still occupies the writer batch. The
    // deferred-input path must flush actual frames rather than using debt as
    // a proxy for batch emptiness.
    let filler = Frame::Ping { nonce: 304 };
    commands
        .try_enqueue_admitted_frame(filler.clone(), TrafficClass::Control)
        .expect("queue exact ACK-lane filler");
    let command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue exact ACK-lane filler");
    session.deferred_input = Some(ReceivedPathFrame::Frame(Frame::StreamRequalifyData {
        stream_id,
        probe_id: 1,
        offset: 0,
        payload: Bytes::from_static(b"deferred"),
    }));

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), session.drain_commands(command))
            .await
            .expect("deferred-input writer timeout")
            .expect("flush one command without consuming deferred input"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client.read_frame())
            .await
            .expect("flushed filler timeout")
            .expect("read flushed filler"),
        filler
    );
    assert!(session.deferred_input.is_some());
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);

    let invalid = ReliablePathCommand::CancelTcpOpen {
        stream_id,
        attempt_id: ClientTcpOpenAttemptId(1),
    };
    let invalid_result =
        tokio::time::timeout(Duration::from_secs(5), session.drain_commands(invalid))
            .await
            .expect("invalid-command drain timeout");
    match invalid_result {
        Err(RuntimeError::Protocol(message)) => {
            assert_eq!(message, "server TCP path received client open cancellation")
        }
        Err(error) => panic!("unexpected invalid-command error: {error}"),
        Ok(ServerTcpSessionDisposition::Continue) => {
            panic!("invalid command unexpectedly continued")
        }
        Ok(ServerTcpSessionDisposition::Stop) => panic!("invalid command stopped the carrier"),
    }
    assert!(session.deferred_input.is_some());
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn server_tcp_one_head_transaction_returns_to_priority_arbitration() {
    let (mut session, mut client, commands, _path_frames, _relay) =
        server_tcp_test_session(SessionId(306), PathId(0)).await;
    let bulk = Frame::StreamData {
        stream_id: StreamId(306),
        offset: 0,
        payload: Bytes::from_static(b"ordinary protected head"),
    };
    let control = Frame::Ping { nonce: 306 };
    let later_bulk = Frame::StreamData {
        stream_id: StreamId(307),
        offset: 0,
        payload: Bytes::from_static(b"later bulk frame"),
    };
    commands
        .try_enqueue_admitted_frame(bulk.clone(), TrafficClass::Throughput)
        .expect("queue bulk frame");
    let bulk_command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue bulk head");
    commands
        .try_enqueue_admitted_frame(control.clone(), TrafficClass::Control)
        .expect("publish control after bulk dequeue");
    commands
        .try_enqueue_admitted_frame(later_bulk.clone(), TrafficClass::Throughput)
        .expect("queue later bulk frame");

    assert!(matches!(
        session
            .drain_commands(bulk_command)
            .await
            .expect("commit first writer transaction"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(client.read_frame().await.expect("read bulk head"), bulk);
    let Frame::PathProofData {
        path_id,
        proof_id,
        payload,
    } = client.read_frame().await.unwrap()
    else {
        panic!("bulk transaction includes an ordered-prefix marker");
    };
    session
        .handle_frame(crate::runtime::path::proof::path_proof_ack_frame(
            path_id,
            proof_id,
            payload.len(),
        ))
        .await
        .unwrap();

    let control_command = try_recv_reliable_path_command(&mut session.commands_rx)
        .expect("control remains queued after the first transaction");
    assert!(matches!(
        &control_command,
        ReliablePathCommand::SendFrame(frame) if frame == &control
    ));
    assert!(matches!(
        session
            .drain_commands(control_command)
            .await
            .expect("commit control transaction"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        client.read_frame().await.expect("read control transaction"),
        control
    );

    let later_bulk_command = try_recv_reliable_path_command(&mut session.commands_rx)
        .expect("later bulk remains queued after the control transaction");
    assert!(matches!(
        &later_bulk_command,
        ReliablePathCommand::SendFrame(frame) if frame == &later_bulk
    ));
    assert!(matches!(
        session
            .drain_commands(later_bulk_command)
            .await
            .expect("commit later bulk transaction"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        client
            .read_frame()
            .await
            .expect("read later bulk transaction"),
        later_bulk
    );
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
    assert!(
        try_recv_reliable_path_command(&mut session.commands_rx).is_none(),
        "each ordinary frame must require its own actor transaction"
    );
}

#[tokio::test]
async fn server_tcp_zero_debt_batch_wakes_retained_control_publication() {
    let stream_id = StreamId(305);
    let (mut session, mut client, _commands, _path_frames, _relay) =
        server_tcp_test_session(SessionId(305), PathId(0)).await;
    let (commands, receivers) = reliable_path_command_channels(1);
    session.commands_tx = commands.clone();
    session.commands_rx = receivers;

    let proof = Frame::PathProofData {
        path_id: PathId(0),
        proof_id: 1,
        payload: Bytes::from_static(b"proof"),
    };
    commands
        .try_enqueue_admitted_frame(proof.clone(), TrafficClass::Control)
        .expect("fill the capacity-one control queue with opening proof");

    let established = Frame::StreamMaxData {
        stream_id,
        max_offset: 4096,
    };
    let mut publication =
        Box::pin(commands.enqueue_admitted_frame(established.clone(), TrafficClass::Control));
    assert!(matches!(
        futures::poll!(publication.as_mut()),
        std::task::Poll::Pending
    ));

    let proof_command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue opening proof");
    assert_eq!(
        reliable_path_command_pending_bytes(&proof_command),
        0,
        "opening proof deliberately carries no pacing debt"
    );
    assert!(matches!(
        futures::poll!(publication.as_mut()),
        std::task::Poll::Pending
    ));

    assert!(matches!(
        session
            .drain_commands(proof_command)
            .await
            .expect("write zero-debt opening proof"),
        ServerTcpSessionDisposition::Continue
    ));
    tokio::time::timeout(Duration::from_secs(1), publication)
        .await
        .expect("zero-debt write must wake retained control publication")
        .expect("publish retained nonzero credit");
    assert_eq!(
        client.read_frame().await.expect("read opening proof"),
        proof
    );

    let established_command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .expect("dequeue retained nonzero credit");
    assert!(matches!(
        session
            .drain_commands(established_command)
            .await
            .expect("write retained nonzero credit"),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        client
            .read_frame()
            .await
            .expect("read retained nonzero credit"),
        established
    );
}

#[tokio::test]
async fn server_tcp_attachment_refusal_is_stream_local_during_ordered_detach() {
    let session_id = SessionId(205);
    let path_id = PathId(0);
    let (mut session, _client_framed, _commands, _path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let proof_elapsed = Duration::from_millis(1);
    session.context.reliable_streams.record_path_proof_success(
        &session.path_registration,
        PathProofObservation {
            proof_id: 1,
            elapsed: proof_elapsed,
            sent_at: Instant::now()
                .checked_sub(proof_elapsed)
                .expect("test validation instant"),
        },
    );
    let stream_id = StreamId(303);
    let target = TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80)));
    let context = session.context.clone();
    let registration = session.path_registration.clone();
    let commands = session.commands_tx.clone();
    let first = session
        .streams
        .open(
            &context,
            &registration,
            &commands,
            session_id,
            stream_id,
            target.clone(),
            StreamDemandHint::throughput(),
            Default::default(),
        )
        .await
        .expect("open TCP response stream");
    assert!(
        matches!(first,Some((Frame::StreamMaxData{stream_id:id,max_offset:0},_)) if id==stream_id)
    );

    session
        .streams
        .detach(&context, &registration, stream_id)
        .expect("begin ordered TCP attachment detach");
    assert_eq!(
        session
            .streams
            .open(
                &context,
                &registration,
                &commands,
                session_id,
                stream_id,
                target,
                StreamDemandHint::throughput(),
                Default::default(),
            )
            .await
            .expect("retry TCP attachment while detach is pending"),
        Some((Frame::StreamDetach { stream_id }, None)),
        "an attachment-local refusal must not reset the logical stream",
    );
    assert_eq!(
        context
            .reliable_streams
            .management_snapshot()
            .active_streams,
        1,
        "the existing logical stream must survive attachment refusal",
    );
}

#[tokio::test]
async fn server_tcp_native_terminal_signal_cancels_and_retires_the_exact_registry_instance() {
    let session_id = SessionId(401);
    let path_id = PathId(0);
    let (session, mut client_framed, commands, _path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let context = session.context.clone();
    let retained_registration = session.path_registration.clone();

    let actor = tokio::spawn(session.run());
    tokio::task::yield_now().await;
    commands.terminate_failed_path();
    assert!(matches!(
        actor.await.expect("server TCP actor join"),
        Err(RuntimeError::ReliablePathSessionClosed)
    ));

    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "actor exit must explicitly retire the exact registry entry even while another registration clone remains"
    );
    let terminal = tokio::time::timeout(Duration::from_secs(1), client_framed.read_frame())
        .await
        .expect("server TCP writer should close after actor retirement");
    assert!(
        !matches!(terminal, Ok(Frame::PathClose { .. })),
        "native terminal retirement must not synthesize an ordered PATH_CLOSE"
    );
    drop(retained_registration);
}

#[tokio::test]
async fn server_tcp_real_reader_close_preserves_result_when_actor_polls_at_terminal_fence() {
    type Actor = Pin<Box<dyn std::future::Future<Output = Result<(), RuntimeError>> + Send>>;

    let (mut session, client, commands, _old_frames, _relay, reader) =
        server_tcp_test_session_with_reader(
            SessionId(406),
            PathId(0),
            crate::config::ForwardingMode::L4,
            None,
        )
        .await;
    let context = session.context.clone();
    let actor_slot: Arc<Mutex<Option<Actor>>> = Arc::new(Mutex::new(None));
    let callback_actor = actor_slot.clone();
    let terminal_commands = commands.clone();
    let (polled_tx, polled_rx) = oneshot::channel();
    let mut polled_tx = Some(polled_tx);
    let (frames, native_terminal) =
        crate::runtime::path::tcp::io::spawn_encrypted_tcp_reader_with_received_terminal_result(
            reader,
            1,
            session.context.codec_limits.max_payload_bytes,
            |_| crate::runtime::path::tcp::io::AuthenticatedFrameDisposition::Forward,
            move || {
                terminal_commands.terminate_failed_path();
                // Force a consumer poll at the real producer's terminal fence.
                // No task scheduling, sleep, or blocking barrier may defer this
                // poll until after the reader returns from the callback.
                let mut actor = callback_actor
                    .lock()
                    .expect("native close actor slot")
                    .take()
                    .expect("primed native close actor");
                let result = actor
                    .as_mut()
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
                polled_tx
                    .take()
                    .expect("one native terminal callback")
                    .send(result)
                    .expect("publish actor result at native terminal fence");
            },
        );
    session.path_frames = frames;
    session.native_terminal = Some(native_terminal);
    let mut actor: Actor = Box::pin(session.run());
    assert!(
        actor
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending(),
        "the live protected carrier must await input before native close"
    );
    *actor_slot.lock().expect("native close actor slot") = Some(actor);
    drop(client);

    let result = tokio::time::timeout(Duration::from_secs(5), polled_rx)
        .await
        .expect("real protected reader did not observe peer close")
        .expect("native terminal callback did not publish its consumer poll");
    assert!(
        matches!(result, std::task::Poll::Ready(Ok(()))),
        "the owned peer-close result must be visible when its failure fence wakes the actor: {result:?}"
    );
    assert_eq!(
        commands.terminal_signal().cause(),
        Some(ReliablePathCarrierTerminalCause::Failed),
        "a clean handler result must still fence the failed native carrier"
    );
    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "native close must retire the exact carrier registration"
    );
}

#[tokio::test]
async fn server_tcp_external_failure_does_not_wait_for_an_unobserved_native_result() {
    let (mut session, _client, commands, _frames, _relay) =
        server_tcp_test_session(SessionId(407), PathId(0)).await;
    let (_native_terminal_tx, native_terminal_rx) = oneshot::channel();
    session.native_terminal = Some(native_terminal_rx);
    commands.terminate_failed_path();

    let result = tokio::time::timeout(Duration::from_secs(1), session.run())
        .await
        .expect("external carrier failure cannot wait for a still-live native reader");
    assert!(matches!(
        result,
        Err(RuntimeError::ReliablePathSessionClosed)
    ));
}

#[tokio::test]
#[cfg(any(target_os = "linux", target_os = "android"))]
async fn server_tcp_native_write_admission_hangup_retires_without_a_reader_result() {
    use std::os::fd::{AsFd, AsRawFd};

    fn assert_socket_terminal(error: &RuntimeError) {
        let kind = match error {
            RuntimeError::Io(error)
            | RuntimeError::Encrypted(EncryptedFramedTransportError::Io(error)) => error.kind(),
            other => panic!("expected an observed native socket terminal: {other:?}"),
        };
        assert_eq!(kind, std::io::ErrorKind::ConnectionAborted);
    }

    let mut terminal_socket = None;
    let (mut session, _client, commands, _frames, _relay, _reader) =
        server_tcp_test_session_with_socket_setup(
            SessionId(409),
            PathId(0),
            crate::config::ForwardingMode::L4,
            None,
            |socket, _client_socket| {
                terminal_socket = Some(
                    socket
                        .as_fd()
                        .try_clone_to_owned()
                        .expect("retain exact socket for a test-owned terminal event"),
                );
                Some(
                    crate::transport::tcp_write_admission::TcpWriteAdmission::capture(
                        socket,
                        crate::model::capacity::MAX_RELIABLE_SERVICE_QUANTUM_BYTES,
                    )
                    .expect("capture real native writer admission")
                    .expect("Linux/Android native writer admission is available"),
                )
            },
        )
        .await;
    assert!(
        session
            .writer
            .allows_original_handoff()
            .expect("the authenticated live socket is writable")
    );
    let terminal_socket = terminal_socket.expect("captured exact carrier socket");
    // SAFETY: this test owns the descriptor for the fixture's exact connected
    // socket. Full local shutdown creates a real kernel terminal condition;
    // it does not invent a peer action or consume SO_ERROR.
    let shutdown = unsafe { libc::shutdown(terminal_socket.as_raw_fd(), libc::SHUT_RDWR) };
    assert_eq!(
        shutdown,
        0,
        "native shutdown: {}",
        std::io::Error::last_os_error()
    );
    assert_socket_terminal(
        &session
            .writer
            .allows_original_handoff()
            .expect_err("a terminal socket cannot authorize a new Original claim"),
    );
    assert_socket_terminal(
        &tokio::time::timeout(Duration::from_secs(5), session.writer.native_writable())
            .await
            .expect("native hangup must wake the writer")
            .expect_err("native hangup is not writable admission"),
    );

    // Keep the ordered-frame sender live and the native result pending. The
    // readiness adapter alone must settle this exact carrier; no EOF queue or
    // reader-result shortcut can make the test pass.
    let (_native_tx, native_rx) = oneshot::channel();
    session.native_terminal = Some(native_rx);
    let context = session.context.clone();
    let _retained_registration = session.path_registration.clone();
    tokio::time::timeout(Duration::from_secs(5), session.run())
        .await
        .expect("native write-admission terminal must settle the carrier")
        .expect("native carrier termination keeps the established clean handler result");
    assert_eq!(
        commands.terminal_signal().cause(),
        Some(ReliablePathCarrierTerminalCause::Failed)
    );
    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "native write-admission terminal must explicitly retire the exact registry row"
    );
}

#[tokio::test]
async fn server_tcp_native_result_published_during_active_poll_reconciles_only_untyped_results() {
    type Publish = Box<
        dyn FnOnce(&crate::runtime::path::commands::ReliablePathCommandSender) -> RuntimeError
            + Send,
    >;
    struct PublishDuringOpen {
        publish: Mutex<Option<Publish>>,
        exhaust_budget: bool,
    }

    impl ServerDatagramPortBackend for PublishDuringOpen {
        fn open<'a>(
            &'a self,
            request: ServerDatagramOpenRequest,
        ) -> Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>,
                    > + Send
                    + 'a,
            >,
        > {
            let publish = self
                .publish
                .lock()
                .expect("native result publication transaction")
                .take()
                .expect("one native result publication");
            let result = publish(&request.commands);
            let exhaust_budget = self.exhaust_budget;
            Box::pin(async move {
                if exhaust_budget {
                    // Enter the real actor and its active branch before
                    // exhausting the executor's actual remaining budget. The
                    // already-published native result must survive this branch
                    // completing in the same poll; actor entry may still yield.
                    while tokio::task::coop::has_budget_remaining() {
                        tokio::task::coop::consume_budget().await;
                    }
                }
                Err(ServerDatagramOpenError::new(result))
            })
        }
    }

    for (case, active_error, exhaust_budget) in [
        (
            "generic failure",
            RuntimeError::ReliablePathSessionClosed,
            false,
        ),
        ("reader queue exhausted", RuntimeError::RouteDropped, false),
        (
            "concrete protocol failure",
            RuntimeError::Protocol("independent active-frame violation"),
            false,
        ),
        (
            "unrelated application I/O failure",
            RuntimeError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "independent application I/O failure",
            )),
            false,
        ),
        (
            "typed carrier readiness close",
            RuntimeError::Encrypted(EncryptedFramedTransportError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "carrier readiness terminal",
            ))),
            false,
        ),
        (
            "executor budget exhausted inside active poll",
            RuntimeError::ReliablePathSessionClosed,
            true,
        ),
    ] {
        let (mut session, _client, _commands, frames, _relay) =
            server_tcp_test_session(SessionId(408), PathId(0)).await;
        let (native_tx, native_rx) = oneshot::channel();
        session.native_terminal = Some(native_rx);
        frames
            .try_send(Ok(Frame::OpenDatagramFlow {
                flow_id: crate::protocol::DatagramFlowId(1),
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
            }))
            .expect("queue the active frame before the actor poll");
        session.context.datagrams = Some(ServerDatagramPort::new(Arc::new(PublishDuringOpen {
            publish: Mutex::new(Some(Box::new(move |commands| {
                // The outer select has already polled its still-empty native
                // receiver. Publish during the active branch's same poll, in
                // the real reader's result-before-fence order.
                native_tx
                    .send(EncryptedFramedTransportError::InvalidNoiseRecordLength(7))
                    .expect("publish native protocol error during active poll");
                commands.terminate_failed_path();
                // A real terminal reader also releases its ordered-frame
                // sender. A silent flow-local refusal then lets run_active
                // encounter queue exhaustion and return its ordinary Ok(()).
                drop(frames);
                active_error
            }))),
            exhaust_budget,
        })));
        let mut actor = Box::pin(session.run());
        let result = actor
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));

        if case == "concrete protocol failure" {
            assert!(
                matches!(
                    result,
                    std::task::Poll::Ready(Err(RuntimeError::Protocol(
                        "independent active-frame violation"
                    )))
                ),
                "an exact active-frame error must keep its own authority: {result:?}"
            );
        } else if case == "unrelated application I/O failure" {
            assert!(
                matches!(
                    result,
                    std::task::Poll::Ready(Err(RuntimeError::Io(ref error)))
                        if error.kind() == std::io::ErrorKind::ConnectionAborted
                ),
                "an unrelated application I/O error must keep its own authority: {result:?}"
            );
        } else {
            assert!(
                matches!(
                    result,
                    std::task::Poll::Ready(Err(RuntimeError::Encrypted(
                        EncryptedFramedTransportError::InvalidNoiseRecordLength(7)
                    )))
                ),
                "{case} must not hide the native result published in the same actor poll: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn server_tcp_native_peer_close_keeps_clean_result_and_retires_exact_registry_instance() {
    let session_id = SessionId(403);
    let path_id = PathId(0);
    let (mut session, _client_framed, commands, _path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let context = session.context.clone();
    let (native_terminal_tx, native_terminal_rx) = oneshot::channel();
    session.native_terminal = Some(native_terminal_rx);

    let actor = tokio::spawn(session.run());
    commands.terminate_failed_path();
    native_terminal_tx
        .send(EncryptedFramedTransportError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "peer closed",
        )))
        .expect("publish exact native close");

    actor
        .await
        .expect("server TCP actor join")
        .expect("ordinary authenticated peer close remains a clean handler result");
    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "native peer close must still retire the exact carrier row"
    );
}

#[tokio::test]
async fn server_tcp_native_protocol_error_keeps_exact_encrypted_result() {
    let session_id = SessionId(404);
    let path_id = PathId(0);
    let (mut session, _client_framed, commands, _path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let context = session.context.clone();
    let (native_terminal_tx, native_terminal_rx) = oneshot::channel();
    session.native_terminal = Some(native_terminal_rx);

    let actor = tokio::spawn(session.run());
    commands.terminate_failed_path();
    native_terminal_tx
        .send(EncryptedFramedTransportError::InvalidNoiseRecordLength(7))
        .expect("publish exact native error");

    assert!(matches!(
        actor.await.expect("server TCP actor join"),
        Err(RuntimeError::Encrypted(
            EncryptedFramedTransportError::InvalidNoiseRecordLength(7)
        ))
    ));
    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "native protocol failure must retire the exact carrier row"
    );
}

#[tokio::test]
async fn authenticated_session_close_precedes_following_native_eof() {
    let session_id = SessionId(405);
    let path_id = PathId(0);
    let (mut session, _client_framed, commands, _path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let context = session.context.clone();
    let path_state = session.path_registration.state_handle();
    let heartbeat = session.heartbeat.clone();
    let (native_terminal_tx, native_terminal_rx) = oneshot::channel();
    session.native_terminal = Some(native_terminal_rx);

    observe_authenticated_server_tcp_frame(
        &Frame::SessionClose {
            reason: CloseReason::Normal,
        },
        session_id,
        path_id,
        &commands,
        &path_state,
        &context,
        &heartbeat,
    );
    commands.terminate_failed_path();
    native_terminal_tx
        .send(EncryptedFramedTransportError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "peer closed after SESSION_CLOSE",
        )))
        .expect("publish following native close");

    assert!(matches!(
        session.run().await,
        Err(RuntimeError::RemoteClosed(CloseReason::Normal))
    ));
}

#[tokio::test(start_paused = true)]
async fn authenticated_path_drain_deadline_is_not_deferred_by_actor_delivery() {
    let session_id = SessionId(402);
    let path_id = PathId(0);
    let (mut session, mut client_framed, commands, _path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let retention = Duration::from_secs(10);
    session.context.session_retention_timeout = retention;
    let context = session.context.clone();
    let retained_registration = session.path_registration.clone();
    let path_state = session.path_registration.state_handle();
    let drain = commands.path_drain_signal();
    let heartbeat = session.heartbeat.clone();

    let _ = observe_authenticated_server_tcp_frame(
        &Frame::PathDrain {
            path_id: PathId(path_id.0 + 1),
        },
        session_id,
        path_id,
        &commands,
        &path_state,
        &context,
        &heartbeat,
    );
    assert_eq!(drain.drain_started_at(), None);
    assert!(heartbeat.next_due_at().is_some());
    assert_eq!(
        context.reliable_streams.management_snapshot().paths[0].state,
        PeerPathState::Active,
        "a PATH_DRAIN for another path must not mutate this carrier"
    );

    let requested_at = tokio::time::Instant::now();
    let _ = observe_authenticated_server_tcp_frame(
        &Frame::PathDrain { path_id },
        session_id,
        path_id,
        &commands,
        &path_state,
        &context,
        &heartbeat,
    );
    assert_eq!(drain.drain_started_at(), Some(requested_at));
    assert!(heartbeat.next_due_at().is_none());
    assert_eq!(
        context.reliable_streams.management_snapshot().paths[0].state,
        PeerPathState::Draining,
        "authenticated decode must publish exact-path drain before bounded actor delivery"
    );

    let actor = tokio::spawn(session.run());
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(5)).await;
    let _ = observe_authenticated_server_tcp_frame(
        &Frame::PathDrain { path_id },
        session_id,
        path_id,
        &commands,
        &path_state,
        &context,
        &heartbeat,
    );
    assert_eq!(
        drain.drain_started_at(),
        Some(requested_at),
        "duplicate authenticated PATH_DRAIN must not restart retention"
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    assert!(matches!(
        actor.await.expect("server TCP actor join"),
        Err(RuntimeError::ReliablePathSessionClosed)
    ));
    assert!(
        context
            .reliable_streams
            .management_snapshot()
            .paths
            .is_empty(),
        "whole-actor expiry must explicitly retire the exact registry entry"
    );
    let terminal = tokio::time::timeout(Duration::from_secs(1), client_framed.read_frame())
        .await
        .expect("server TCP writer should close after drain expiry");
    assert!(
        !matches!(terminal, Ok(Frame::PathClose { .. })),
        "drain expiry must not synthesize a successful ordered PATH_CLOSE"
    );
    drop(retained_registration);
}

#[tokio::test]
async fn server_tcp_path_close_is_the_aggregate_responder_suffix() {
    let session_id = SessionId(203);
    let path_id = PathId(0);
    let (session, mut client_framed, commands, path_frames, _reliable_relay) =
        server_tcp_test_session(session_id, path_id).await;
    let terminal = commands.terminal_signal();
    commands
        .try_enqueue_admitted_frame(
            Frame::PathProofData {
                path_id,
                proof_id: 1,
                payload: Bytes::from_static(b"proof"),
            },
            TrafficClass::Control,
        )
        .expect("queue proof before path drain");
    let final_control = Frame::Pong { nonce: 99 };
    commands
        .try_enqueue_admitted_frame(final_control.clone(), TrafficClass::Control)
        .expect("queue product control before path drain");
    path_frames
        .send(Ok(Frame::PathDrain { path_id }))
        .await
        .expect("deliver ordered PATH_DRAIN");

    tokio::time::timeout(Duration::from_secs(5), session.run())
        .await
        .expect("aggregate TCP path drain timeout")
        .expect("complete aggregate TCP path drain");
    assert_eq!(
        terminal.cause(),
        Some(ReliablePathCarrierTerminalCause::Retired),
        "a successfully flushed responder PATH_CLOSE is planned carrier retirement"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client_framed.read_frame())
            .await
            .expect("final TCP control timeout")
            .expect("read final TCP control"),
        final_control,
        "ordinary accepted responder work must survive the drain fence"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), client_framed.read_frame())
            .await
            .expect("TCP PATH_CLOSE timeout")
            .expect("read TCP PATH_CLOSE"),
        Frame::PathClose {
            path_id,
            reason: crate::protocol::CloseReason::Normal,
        },
        "measurement work is canceled and PATH_CLOSE is serialized last"
    );
}

#[tokio::test]
async fn server_tcp_ready_feedback_preserves_original_frames_and_open_boundary() {
    use crate::protocol::OffsetRange;
    use crate::runtime::path::{ServerStreamOpenRequest, ServerStreamPathAttachment};
    use crate::runtime::stream::{ServerReliableStreamOpen, ServerReliableStreamRegistry};

    let session_id = SessionId(410);
    let path_id = PathId(0);
    let stream_id = StreamId(1);
    let (mut session, _client, commands, _frames, _relay) =
        server_tcp_test_session(session_id, path_id).await;
    let registry = Arc::new(ServerReliableStreamRegistry::new(4));
    let port = registry.path_port();
    let registration = port.register_test_carrier_path(
        session_id,
        UnderlayProtocol::Tcp,
        path_id,
        ServerLocalPathProperties::default(),
    );
    let mut accepted = match registry
        .open_or_attach(ServerStreamOpenRequest {
            session_id,
            stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
            initial_demand: StreamDemandHint::Throughput,
            return_plan: Default::default(),
            attachment: ServerStreamPathAttachment {
                path_registration: registration.clone(),
                commands,
                max_frame_payload_bytes: session.context.mux_limits.max_payload_bytes,
            },
            mux_limits: session.context.mux_limits,
        })
        .unwrap()
    {
        ServerReliableStreamOpen::New(accepted, _) => accepted,
        _ => panic!("new Product stream"),
    };
    let mut product_input = accepted.take_stream();
    session.context.reliable_streams = port;
    session.path_registration = registration;
    let (frames, receiver) = test_path_frame_channel(4);
    session.path_frames = receiver;

    let first = Frame::StreamAck {
        stream_id,
        scope_start: None,
        ranges: vec![OffsetRange { start: 0, end: 8 }],
    };
    let credit = Frame::StreamMaxData {
        stream_id,
        max_offset: 64,
    };
    let malformed = Frame::StreamAck {
        stream_id,
        scope_start: Some(4),
        ranges: vec![OffsetRange { start: 8, end: 7 }],
    };
    let open = Frame::OpenStream {
        stream_id: StreamId(2),
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
        demand: StreamDemandHint::Latency,
        return_plan: Default::default(),
    };
    for frame in [&credit, &malformed, &open, &first] {
        frames.try_send(Ok(frame.clone())).unwrap();
    }
    assert!(matches!(
        session
            .handle_ready_input(ReceivedPathFrame::Frame(first.clone()))
            .await
            .unwrap(),
        super::ServerTcpFrameDisposition::Continue,
    ));
    for expected in [&first, &credit, &malformed] {
        assert_eq!(product_input.try_recv_frame().unwrap().unwrap(), *expected);
    }
    assert!(product_input.try_recv_frame().is_none());
    assert!(
        matches!(session.deferred_input.as_ref(), Some(ReceivedPathFrame::Frame(frame)) if *frame == open)
    );
    assert_eq!(
        session
            .path_frames
            .try_recv_received()
            .unwrap()
            .unwrap()
            .into_current_frame()
            .unwrap(),
        first
    );

    // Start a turn with its exact Product recipient full. A new frame added
    // while that first transfer waits must not extend the captured prefix.
    let capacity = crate::runtime::path::commands::reliable_stream_frame_queue_for_payload(
        session.context.mux_limits,
        session.context.mux_limits.max_payload_bytes,
    );
    for _ in 0..capacity {
        session
            .context
            .reliable_streams
            .route_frame(&session.path_registration, stream_id, credit.clone())
            .await
            .unwrap();
    }
    session.deferred_input = None;
    frames.try_send(Ok(credit.clone())).unwrap();
    tokio::task::yield_now().await;
    let mut service = Box::pin(session.handle_ready_input(ReceivedPathFrame::Frame(first.clone())));
    assert!(matches!(
        futures::poll!(&mut service),
        std::task::Poll::Pending
    ));
    frames.try_send(Ok(first.clone())).unwrap();
    for _ in 0..capacity {
        assert_eq!(product_input.try_recv_frame().unwrap().unwrap(), credit);
    }
    assert!(matches!(
        service.await.unwrap(),
        super::ServerTcpFrameDisposition::Continue
    ));
    assert_eq!(product_input.try_recv_frame().unwrap().unwrap(), first);
    assert_eq!(product_input.try_recv_frame().unwrap().unwrap(), credit);
    assert!(product_input.try_recv_frame().is_none());
    assert_eq!(
        session
            .path_frames
            .try_recv_received()
            .unwrap()
            .unwrap()
            .into_current_frame()
            .unwrap(),
        first
    );
}

#[tokio::test]
async fn server_tcp_deferred_input_cooperates_before_priority_dequeue() {
    use std::future::Future;
    use std::task::Poll;

    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, commands, path_frames, _relay) =
            server_tcp_test_session(SessionId(812), PathId(0)).await;
        // An unknown stream routes synchronously. The actual deferred-input
        // branch must not reach its synchronous command drain at zero budget.
        session.deferred_input = Some(ReceivedPathFrame::Frame(Frame::StreamMaxData {
            stream_id: StreamId(812),
            max_offset: 0,
        }));
        let priority = Frame::Ping { nonce: 812 };
        commands
            .send_control(ReliablePathCommand::SendFrame(priority.clone()))
            .await
            .unwrap();
        let observed_commands = commands.clone();
        let actor = tokio::spawn(async move {
            let mut active = std::pin::pin!(session.run_active());
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::coop::consume_budget().await;
            }
            std::future::poll_fn(|cx| {
                assert!(active.as_mut().poll(cx).is_pending());
                assert_eq!(
                    observed_commands.control_queue_len_for_test(),
                    1,
                    "deferred input must not bypass the actor checkpoint",
                );
                assert_eq!(observed_commands.writer_pending_bytes(), 0);
                Poll::Ready(())
            })
            .await;
            active.await
        });
        assert_eq!(client.read_frame().await.unwrap(), priority);
        // End the fixture's exact input owner and join the actor; do not leave
        // a detached supervisor running after successful wire verification.
        drop(path_frames);
        actor.await.unwrap().unwrap();
        assert_eq!(commands.pending_bytes(), 0);
        assert_eq!(commands.writer_pending_bytes(), 0);
    })
    .await
    .expect("TCP deferred-input checkpoint and continuation watchdog");
}

#[tokio::test]
async fn server_tcp_response_settlement_skips_cancelled_and_expired_then_admits_live() {
    use crate::runtime::path::commands::{ServerDatagramWriteGuard, ServerDatagramWriteOutcome};
    let (mut session, mut client, commands, _frames, _relay) =
        server_tcp_test_session(SessionId(910), PathId(0)).await;
    let frame = Frame::DatagramData {
        flow_id: crate::protocol::DatagramFlowId(910),
        datagram_id: crate::protocol::DatagramId(0),
        ttl_ms: 30_000,
        payload: Bytes::from_static(b"response"),
    };
    for expired in [false, true] {
        let deadline = if expired {
            tokio::time::Instant::now()
        } else {
            tokio::time::Instant::now() + Duration::from_secs(30)
        };
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        commands
            .try_reserve_admitted_frame(frame.clone(), TrafficClass::RealtimeDatagram)
            .unwrap()
            .commit_server_datagram(deadline, guard);
        let receipt = if expired {
            Some(receipt)
        } else {
            drop(receipt);
            None
        };
        let command = recv_reliable_path_command(&mut session.commands_rx)
            .await
            .unwrap();
        assert!(matches!(
            session.drain_commands(command).await.unwrap(),
            ServerTcpSessionDisposition::Continue
        ));
        if let Some(receipt) = receipt {
            assert_eq!(
                receipt.outcome(),
                Some(ServerDatagramWriteOutcome::NotAdmitted)
            );
        }
        assert_eq!(commands.pending_bytes(), 0);
        assert_eq!(commands.writer_pending_bytes(), 0);
    }
    let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
    commands
        .try_reserve_admitted_frame(frame, TrafficClass::RealtimeDatagram)
        .unwrap()
        .commit_server_datagram(tokio::time::Instant::now() + Duration::from_secs(30), guard);
    let command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .unwrap();
    assert!(matches!(
        session.drain_commands(command).await.unwrap(),
        ServerTcpSessionDisposition::Continue
    ));
    assert_eq!(
        receipt.outcome(),
        Some(ServerDatagramWriteOutcome::Admitted)
    );
    assert!(
        matches!(client.read_frame().await.unwrap(), Frame::DatagramData {
        datagram_id: crate::protocol::DatagramId(0), payload, ttl_ms, ..
    } if payload == Bytes::from_static(b"response") && ttl_ms > 0)
    );
    commands
        .try_enqueue_admitted_frame(Frame::Ping { nonce: 910 }, TrafficClass::Control)
        .unwrap();
    let command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .unwrap();
    session.drain_commands(command).await.unwrap();
    assert_eq!(
        client.read_frame().await.unwrap(),
        Frame::Ping { nonce: 910 },
        "cancelled/expired payloads never entered the protected stream"
    );
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
    assert!(commands.terminal_signal().cause().is_none());
}

#[tokio::test]
#[cfg(any(target_os = "linux", target_os = "android"))]
async fn server_tcp_started_response_cancelled_during_native_block_is_uncertain() {
    use crate::runtime::path::commands::{ServerDatagramWriteGuard, ServerDatagramWriteOutcome};
    use std::os::fd::AsFd;
    let mut writer_socket = None;
    let (mut session, _client, commands, _frames, _relay, _reader) =
        server_tcp_test_session_with_socket_setup(
            SessionId(911),
            PathId(0),
            crate::config::ForwardingMode::L4,
            None,
            |socket, client_socket| {
                set_test_tcp_socket_buffer(client_socket, libc::SO_RCVBUF, 1024);
                set_test_tcp_socket_buffer(socket, libc::SO_SNDBUF, 4096);
                writer_socket = Some(socket.as_fd().try_clone_to_owned().unwrap());
                None
            },
        )
        .await;
    let writer_socket = writer_socket.unwrap();
    assert!(fill_server_tcp_send_queue_until_stably_blocked(&writer_socket).await > 0);
    let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
    commands
        .try_reserve_admitted_frame(
            Frame::DatagramData {
                flow_id: crate::protocol::DatagramFlowId(911),
                datagram_id: crate::protocol::DatagramId(0),
                ttl_ms: 30_000,
                payload: Bytes::from(vec![0x31; 16 * 1024]),
            },
            TrafficClass::RealtimeDatagram,
        )
        .unwrap()
        .commit_server_datagram(tokio::time::Instant::now() + Duration::from_secs(30), guard);
    let command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .unwrap();
    let accounted_bytes = reliable_path_command_pending_bytes(&command);
    let mut write = Box::pin(session.drain_commands(command));
    assert!(
        futures::poll!(&mut write).is_pending(),
        "actual saturated socket stalls transaction"
    );
    assert_eq!(receipt.outcome(), None);
    // Datagram payload has no reliable-carrier pacing charge. The typed
    // cancellation outcome below proves Started custody while native I/O
    // is pending; this counter only checks its existing accounting contract.
    assert_eq!(commands.writer_pending_bytes(), accounted_bytes as u64);
    drop(write);
    assert_eq!(
        receipt.outcome(),
        Some(ServerDatagramWriteOutcome::EmissionUncertain)
    );
    // A cancelled partial protected transaction is terminal; never reuse it.
    drop(session);
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn server_tcp_pending_target_admissions_allow_control_and_fence_reopened_flow() {
    use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange};
    use crate::runtime::path::datagram_admission::tests::HeldDatagramBackend;
    use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, _commands, frames, _relay) =
            server_tcp_test_session(SessionId(920), PathId(0)).await;
        let (backend, mut worker) = HeldDatagramBackend::new();
        session.context.datagrams = Some(ServerDatagramPort::new(backend));
        let flow_id = DatagramFlowId(920);
        let open = Frame::OpenDatagramFlow {
            flow_id, target: TargetAddr::Ip("127.0.0.1:9200".parse().unwrap()),
        };
        session.handle_frame(open.clone()).await.unwrap();
        let actor = tokio::spawn(async move { session.run_active().await });
        let request = |id| Frame::DatagramData {
            flow_id, datagram_id: DatagramId(id), ttl_ms: 30_000,
            payload: Bytes::from_static(b"held admission"),
        };
        frames.send(Ok(request(0))).await.unwrap();
        let ServerDatagramWorkerMessage::Request { admission: first, request_lease: first_work, .. } = worker.recv().await.unwrap() else { panic!("first admission"); };
        frames.send(Ok(request(1))).await.unwrap();
        let ServerDatagramWorkerMessage::Request { admission: second, request_lease: second_work, .. } = worker.recv().await.unwrap() else { panic!("second admission must not wait for first"); };
        frames.send(Ok(Frame::DatagramFeedback { flow_id, received: vec![OffsetRange { start: 40, end: 41 }] })).await.unwrap();
        frames.send(Ok(Frame::Ping { nonce: 920 })).await.unwrap();
        assert!(matches!(worker.recv().await.unwrap(), ServerDatagramWorkerMessage::ResponseFeedback { received, .. } if received == vec![OffsetRange { start: 40, end: 41 }]));
        assert_eq!(client.read_frame().await.unwrap(), Frame::Pong { nonce: 920 });
        first.send(Ok(ServerDatagramSendOutcome::Accepted)).unwrap();
        drop(first_work);
        assert_eq!(client.read_frame().await.unwrap(), Frame::DatagramFeedback {
            flow_id, received: vec![OffsetRange { start: 0, end: 1 }],
        }, "idle carrier wakes from exact target completion without another input frame");
        frames.send(Ok(Frame::DatagramClose { flow_id })).await.unwrap();
        frames.send(Ok(open)).await.unwrap();
        frames.send(Ok(request(9))).await.unwrap();
        frames.send(Ok(Frame::Ping { nonce: 921 })).await.unwrap();
        let ServerDatagramWorkerMessage::Request { admission: replacement, request_lease: replacement_work, .. } = worker.recv().await.unwrap() else { panic!("replacement admission"); };
        assert_eq!(client.read_frame().await.unwrap(), Frame::Pong { nonce: 921 });
        assert!(second.is_closed(), "membership removal eagerly drops old receipt");
        assert!(second.send(Ok(ServerDatagramSendOutcome::Accepted)).is_err());
        drop(second_work);
        replacement.send(Ok(ServerDatagramSendOutcome::Accepted)).unwrap();
        drop(replacement_work);
        assert_eq!(client.read_frame().await.unwrap(), Frame::DatagramFeedback {
            flow_id, received: vec![OffsetRange { start: 9, end: 10 }],
        }, "late old acceptance cannot acknowledge the same-ID replacement");
        drop(frames);
        actor.await.unwrap().unwrap();
    }).await.expect("TCP pending target admission duplex watchdog");
}

#[tokio::test]
#[cfg(any(target_os = "linux", target_os = "android"))]
async fn server_tcp_blocked_writer_releases_completed_shared_request_leases() {
    use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange};
    use crate::runtime::path::commands::{ServerDatagramWriteGuard, ServerDatagramWriteOutcome};
    use crate::runtime::path::datagram_admission::tests::HeldDatagramBackend;
    use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};
    use std::os::fd::AsFd;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut writer_socket = None;
        let (mut blocked, _blocked_client, commands, _frames, _relay, _reader) =
            server_tcp_test_session_with_socket_setup(
                SessionId(923),
                PathId(0),
                crate::config::ForwardingMode::L4,
                None,
                |socket, client_socket| {
                    set_test_tcp_socket_buffer(client_socket, libc::SO_RCVBUF, 1024);
                    set_test_tcp_socket_buffer(socket, libc::SO_SNDBUF, 4096);
                    writer_socket = Some(socket.as_fd().try_clone_to_owned().unwrap());
                    None
                },
            )
            .await;
        let (mut healthy, mut healthy_client, _healthy_commands, _healthy_frames, _healthy_relay) =
            server_tcp_test_session(SessionId(923), PathId(1)).await;
        let (backend, mut worker) = HeldDatagramBackend::new();
        blocked.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));
        healthy.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));
        let target = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        // A controlled target adapter holds actual request receipts; every
        // Accepted below follows an actual UDP send/receive on this ONE socket.
        // Production target-worker cancellation is covered by its own tests.
        let sender = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sender_addr = sender.local_addr().unwrap();
        let target_addr = target.local_addr().unwrap();
        let flow_id = DatagramFlowId(923);
        let open = Frame::OpenDatagramFlow {
            flow_id,
            target: TargetAddr::Ip(target_addr),
        };
        blocked.handle_frame(open.clone()).await.unwrap();
        healthy.handle_frame(open).await.unwrap();
        let request = |id| Frame::DatagramData {
            flow_id,
            datagram_id: DatagramId(id),
            ttl_ms: 30_000,
            payload: Bytes::from_static(b"target accepted"),
        };
        let mut held = Vec::new();
        for id in 0..3 {
            blocked.handle_frame(request(id)).await.unwrap();
            held.push(worker.recv().await.unwrap());
        }
        assert_eq!(
            backend.available_request_slots(),
            0,
            "existing N=2 plus one active lease"
        );
        assert!(fill_server_tcp_send_queue_until_stably_blocked(&writer_socket.unwrap()).await > 0);
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        commands
            .try_reserve_admitted_frame(
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(700),
                    ttl_ms: 30_000,
                    payload: Bytes::from(vec![0x31; 16 * 1024]),
                },
                TrafficClass::RealtimeDatagram,
            )
            .unwrap()
            .commit_server_datagram(tokio::time::Instant::now() + Duration::from_secs(30), guard);
        let command = recv_reliable_path_command(&mut blocked.commands_rx)
            .await
            .unwrap();
        let domain = blocked
            .context
            .reliable_streams
            .session_execution_domain(SessionId(923))
            .unwrap();
        let mut write = Box::pin(domain.wrap(blocked.drain_commands(command)));
        assert!(
            futures::poll!(&mut write).is_pending(),
            "actual native writer blocked"
        );
        assert_eq!(receipt.outcome(), None);
        let mut buffer = [0_u8; 64];
        for work in held {
            let ServerDatagramWorkerMessage::Request {
                request,
                admission,
                request_lease,
                ..
            } = work
            else {
                panic!("request");
            };
            sender.send_to(&request.payload, target_addr).await.unwrap();
            let (length, peer) = target.recv_from(&mut buffer).await.unwrap();
            assert_eq!(&buffer[..length], request.payload.as_ref());
            assert_eq!(peer, sender_addr);
            admission
                .send(Ok(ServerDatagramSendOutcome::Accepted))
                .unwrap();
            drop(request_lease);
        }
        // This wait never polls the blocked carrier or its facade. Its fixed
        // completion child must free all N+1 leases, under the same domain.
        while backend.available_request_slots() != 3 {
            tokio::task::yield_now().await;
        }
        healthy.handle_frame(request(9)).await.unwrap();
        let ServerDatagramWorkerMessage::Request {
            request,
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("healthy attachment admission");
        };
        sender.send_to(&request.payload, target_addr).await.unwrap();
        let (length, peer) = target.recv_from(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..length], request.payload.as_ref());
        assert_eq!(
            peer, sender_addr,
            "healthy attachment uses the same target-side socket"
        );
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        let completion = healthy.datagrams.next_admission().await.unwrap();
        let effect = healthy.datagrams.finish_admission(completion).unwrap();
        healthy.apply_datagram_effect(effect).await.unwrap();
        assert_eq!(
            healthy_client.read_frame().await.unwrap(),
            Frame::DatagramFeedback {
                flow_id,
                received: vec![OffsetRange { start: 9, end: 10 }],
            }
        );
        assert!(
            futures::poll!(&mut write).is_pending(),
            "A stays blocked after B actual target delivery and ACK"
        );
        assert_eq!(receipt.outcome(), None);
        drop(write);
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::EmissionUncertain)
        );
        // A cancelled protected partial write is terminal; never reuse it.
        drop(blocked);
        drop(healthy);
        assert_eq!(backend.available_request_slots(), 3);
        assert_eq!(commands.pending_bytes(), 0);
        assert_eq!(commands.writer_pending_bytes(), 0);
    })
    .await
    .expect("blocked native writer/shared request lease progress watchdog");
}

#[tokio::test]
async fn repeated_datagram_refusals_return_a_command_opportunity() {
    use crate::protocol::DatagramFlowId;
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, commands, _frames, _relay) =
            server_tcp_test_session(SessionId(966), PathId(0)).await;
        let (frames, receiver) = test_path_frame_channel(2);
        session.path_frames = receiver;
        session.context.max_udp_flows_per_session = 1;
        session.datagrams = ServerTcpDatagramState::new(1);
        session.context.datagrams = Some(ServerDatagramPort::new(Arc::new(
            ScriptedDatagramBackend::default(),
        )));
        let open = |n| Frame::OpenDatagramFlow {
            flow_id: DatagramFlowId(n),
            target: TargetAddr::Ip("127.0.0.1:90".parse().unwrap()),
        };
        session.handle_frame(open(1)).await.unwrap();
        for n in [2, 3] {
            frames.try_send(Ok(open(n))).unwrap();
        }
        let supplied = Frame::StreamMaxData {
            stream_id: StreamId(4),
            max_offset: 37,
        };
        commands
            .try_enqueue_admitted_frame(supplied.clone(), TrafficClass::Control)
            .unwrap();
        let actor = tokio::spawn(async move { session.run_active().await });
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramClose {
                flow_id: DatagramFlowId(2)
            }
        );
        assert_eq!(client.read_frame().await.unwrap(), supplied);
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramClose {
                flow_id: DatagramFlowId(3)
            }
        );
        drop(frames);
        actor.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn server_tcp_unavailable_datagram_opens_preserve_sibling_and_bounded_refusals() {
    use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange};
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, _commands, _frames, _relay) =
            server_tcp_test_session(SessionId(965), PathId(0)).await;
        session.context.max_udp_flows_per_session = 2;
        session.datagrams = ServerTcpDatagramState::new(2);
        let backend = Arc::new(ScriptedDatagramBackend::default());
        session.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));
        let sibling = DatagramFlowId(1);
        session
            .handle_frame(Frame::OpenDatagramFlow {
                flow_id: sibling,
                target: TargetAddr::Ip("127.0.0.1:90".parse().unwrap()),
            })
            .await
            .unwrap();

        // Three operational refusals exceed the existing independent LRU of
        // two while the original accepted sibling remains attached.
        for (ordinal, port) in [84_u16, 85, 84].into_iter().enumerate() {
            let flow_id = DatagramFlowId(100 + ordinal as u64);
            let open = Frame::OpenDatagramFlow {
                flow_id,
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], port))),
            };
            session.handle_frame(open.clone()).await.unwrap();
            assert_eq!(
                client.read_frame().await.unwrap(),
                Frame::DatagramClose { flow_id }
            );
            for frame in [
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(1000),
                    ttl_ms: 0,
                    payload: Bytes::from_static(
                        b"late unavailable payload must never reach a target",
                    ),
                },
                Frame::DatagramFeedback {
                    flow_id,
                    received: vec![OffsetRange { start: 0, end: 1 }],
                },
                open,
            ] {
                session.handle_frame(frame).await.unwrap();
            }
            assert_eq!(
                client.read_frame().await.unwrap(),
                Frame::DatagramClose { flow_id }
            );
            assert_eq!(session.datagrams.tombstone_count(), (ordinal + 1).min(2));

            let id = DatagramId(ordinal as u64);
            let payload = Bytes::from(format!("whole healthy sibling payload {ordinal}"));
            session
                .handle_frame(Frame::DatagramData {
                    flow_id: sibling,
                    datagram_id: id,
                    ttl_ms: 30_000,
                    payload: payload.clone(),
                })
                .await
                .unwrap();
            let completion = session.datagrams.next_admission().await.unwrap();
            let effect = session.datagrams.finish_admission(completion).unwrap();
            session.apply_datagram_effect(effect).await.unwrap();
            assert_eq!(
                client.read_frame().await.unwrap(),
                Frame::DatagramFeedback {
                    flow_id: sibling,
                    received: vec![OffsetRange {
                        start: id.0,
                        end: id.0 + 1
                    }],
                }
            );
            assert_eq!(
                backend.received.lock().unwrap().last(),
                Some(&(sibling, id, payload))
            );
            session
                .handle_frame(Frame::Ping { nonce: id.0 })
                .await
                .unwrap();
            assert_eq!(
                client.read_frame().await.unwrap(),
                Frame::Pong { nonce: id.0 }
            );
        }
        assert_eq!(backend.opens_for(84), 2);
        assert_eq!(backend.opens_for(85), 1);
        assert_eq!(backend.opens_for(90), 1);
        assert_eq!(
            backend.received.lock().unwrap().len(),
            3,
            "no refused DATA was admitted"
        );
        assert_eq!(
            backend.feedback.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "refused response feedback never reaches the sibling worker"
        );

        // Preserve TCP's existing eviction semantics: after LRU removal a
        // duplicate OPEN may be evaluated again, without another lifetime map.
        session
            .handle_frame(Frame::OpenDatagramFlow {
                flow_id: DatagramFlowId(100),
                target: TargetAddr::Ip("127.0.0.1:84".parse().unwrap()),
            })
            .await
            .unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramClose {
                flow_id: DatagramFlowId(100)
            }
        );
        assert_eq!(backend.opens_for(84), 3);
        assert_eq!(session.datagrams.tombstone_count(), 2);
        // An internal/authentication invariant is not covered by the local
        // availability variants. A blanket RuntimeError-to-close fails here.
        assert!(matches!(
            session
                .handle_frame(Frame::OpenDatagramFlow {
                    flow_id: DatagramFlowId(200),
                    target: TargetAddr::Ip("127.0.0.1:86".parse().unwrap()),
                })
                .await,
            Err(RuntimeError::Protocol("fixture wrong-flow authority"))
        ));
    })
    .await
    .expect("flow-local TCP refusal and sibling watchdog");
}

#[tokio::test]
async fn server_tcp_real_target_proxy_rejection_preserves_existing_udp_flow() {
    server_tcp_target_proxy_failure_preserves_existing_udp_flow(None).await;
}

#[tokio::test]
async fn server_tcp_malformed_target_proxy_reply_preserves_existing_udp_flow() {
    server_tcp_target_proxy_failure_preserves_existing_udp_flow(Some(&[5, 0, 0, 3, 0, 0, 53]))
        .await;
}

#[tokio::test]
async fn server_tcp_zero_port_target_proxy_reply_preserves_existing_udp_flow() {
    server_tcp_target_proxy_failure_preserves_existing_udp_flow(Some(&[
        5, 0, 0, 1, 127, 0, 0, 1, 0, 0,
    ]))
    .await;
}

#[tokio::test]
async fn server_tcp_invalid_dns_target_proxy_reply_preserves_existing_udp_flow() {
    server_tcp_target_proxy_failure_preserves_existing_udp_flow(Some(&[
        5, 0, 0, 3, 4, b'a', b'.', b'.', b'b', 0, 53,
    ]))
    .await;
}

async fn server_tcp_target_proxy_failure_preserves_existing_udp_flow(
    malformed_reply: Option<&'static [u8]>,
) {
    use crate::product::{
        EgressAction, InboundId, InitialDemand, RouteAction, RouteMatchSpec, RouteRuleSpec, RuleId,
    };
    use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange};
    use crate::runtime::datagram::{ServerDatagramService, ServerDatagramServiceConfig};
    use crate::runtime::outbound_registry::{RuntimeOutboundLeaf, RuntimeOutboundRegistry};
    use crate::runtime::product_policy::ClientIngressRouter;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            let (mut healthy_control, _) = listener.accept().await.unwrap();
            let mut greeting = [0; 3];
            healthy_control.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, crate::outbound::socks5::no_auth_greeting());
            healthy_control.write_all(&[5, 0]).await.unwrap();
            let mut associate = [0; 10];
            healthy_control.read_exact(&mut associate).await.unwrap();
            assert_eq!(
                associate.as_slice(),
                crate::outbound::socks5::udp_associate_request("0.0.0.0:0".parse().unwrap())
                    .unwrap()
            );
            let relay = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            healthy_control
                .write_all(&crate::ingress::socks5::connect_reply(
                    crate::ingress::socks5::Socks5Reply::Succeeded,
                    relay.local_addr().unwrap(),
                ))
                .await
                .unwrap();
            let (mut failed_control, _) = listener.accept().await.unwrap();
            failed_control.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, crate::outbound::socks5::no_auth_greeting());
            if let Some(reply) = malformed_reply {
                failed_control.write_all(&[5, 0]).await.unwrap();
                failed_control.read_exact(&mut associate).await.unwrap();
                // Errors from proxy reply parsing, endpoint construction and
                // relay DNS normalization all belong to this target setup.
                failed_control.write_all(reply).await.unwrap();
            } else {
                failed_control.write_all(&[5, 0xff]).await.unwrap();
            }
            // This is an actual upstream proxy refusal, not an injected
            // RuntimeError and not an MPP authentication failure.
            (healthy_control, relay)
        });
        let (mut session, mut client, _commands, _frames, _relay) =
            server_tcp_test_session(SessionId(966), PathId(0)).await;
        session.context.reliable_streams.record_peer_path_usage(
            &session.path_registration,
            0,
            PathUsage::Available,
        );
        let id = crate::product::OutboundId::parse("test-proxy").unwrap();
        let registry = RuntimeOutboundRegistry::compile(
            [RuntimeOutboundLeaf::Local {
                id: id.clone(),
                config: OutboundConfig::Socks5(crate::outbound::ProxyConfig::new(
                    proxy_address.to_string().parse().unwrap(),
                    None,
                )),
                connect_timeout: Duration::from_secs(2),
                native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
            }],
            &[],
            crate::runtime::outbound_registry::test_dns_generation(),
        )
        .unwrap();
        let router = ClientIngressRouter::new(
            &crate::config::ProductPolicyConfig {
                generation: 1,
                routes: vec![RouteRuleSpec::new(
                    RuleId::parse("default").unwrap(),
                    RouteMatchSpec::default(),
                    RouteAction::allow_restricted(
                        EgressAction::Outbound(id),
                        None,
                        InitialDemand::Automatic,
                    ),
                )],
            },
            registry,
        )
        .unwrap();
        session.context.datagrams = Some(ServerDatagramService::path_port(
            ServerDatagramServiceConfig {
                router,
                inbound: InboundId::parse("test-proxy-inbound").unwrap(),
                session_retention_timeout: Duration::from_secs(60),
                flow_idle_timeout: None,
                mux_limits: session.context.mux_limits,
                reliable_streams: session.context.reliable_streams.clone(),
                telemetry: session.context.telemetry.clone(),
            },
        ));
        let healthy = DatagramFlowId(1);
        let failed = DatagramFlowId(2);
        let target: TargetAddr = TargetAddr::Ip("127.0.0.1:5300".parse().unwrap());
        session
            .handle_frame(Frame::OpenDatagramFlow {
                flow_id: healthy,
                target: target.clone(),
            })
            .await
            .unwrap();
        settle_direct_test_datagram_opens(&mut session).await;
        let failed_open = Frame::OpenDatagramFlow {
            flow_id: failed,
            target: target.clone(),
        };
        session.handle_frame(failed_open.clone()).await.unwrap();
        settle_direct_test_datagram_opens(&mut session).await;
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramClose { flow_id: failed }
        );
        let (healthy_control, relay) = proxy.await.unwrap();
        session
            .handle_frame(Frame::DatagramData {
                flow_id: failed,
                datagram_id: DatagramId(0),
                ttl_ms: 30_000,
                payload: Bytes::from_static(b"must never be forwarded"),
            })
            .await
            .unwrap();
        session.handle_frame(failed_open).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramClose { flow_id: failed }
        );
        let request = Bytes::from_static(b"healthy request after real sibling proxy failure");
        session
            .handle_frame(Frame::DatagramData {
                flow_id: healthy,
                datagram_id: DatagramId(7),
                ttl_ms: 30_000,
                payload: request.clone(),
            })
            .await
            .unwrap();
        let completion = session.datagrams.next_admission().await.unwrap();
        let effect = session.datagrams.finish_admission(completion).unwrap();
        session.apply_datagram_effect(effect).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramFeedback {
                flow_id: healthy,
                received: vec![OffsetRange { start: 7, end: 8 }],
            }
        );
        let mut packet = [0; 256];
        let (length, peer) = relay.recv_from(&mut packet).await.unwrap();
        let (received, _) = crate::ingress::socks5::parse_udp_datagram(&packet[..length]).unwrap();
        assert_eq!(received.target, target);
        assert_eq!(received.payload, request);
        let response = Bytes::from_static(b"healthy response on same proxy and MPP carrier");
        relay
            .send_to(
                &crate::ingress::socks5::udp_datagram(&target, &response).unwrap(),
                peer,
            )
            .await
            .unwrap();
        let command = recv_reliable_path_command(&mut session.commands_rx)
            .await
            .unwrap();
        assert!(matches!(
            session.drain_commands(command).await.unwrap(),
            ServerTcpSessionDisposition::Continue
        ));
        let Frame::DatagramData {
            flow_id,
            datagram_id,
            payload,
            ..
        } = client.read_frame().await.unwrap()
        else {
            panic!("healthy response survives isolated native target refusal");
        };
        assert_eq!(flow_id, healthy);
        assert_eq!(payload, response);
        session
            .handle_frame(Frame::DatagramFeedback {
                flow_id,
                received: vec![OffsetRange {
                    start: datagram_id.0,
                    end: datagram_id.0 + 1,
                }],
            })
            .await
            .unwrap();
        session
            .handle_frame(Frame::Ping { nonce: 967 })
            .await
            .unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::Pong { nonce: 967 }
        );
        assert_eq!(
            relay.try_recv_from(&mut packet).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        session
            .context
            .datagrams
            .as_ref()
            .unwrap()
            .retire_session(session.session_id);
        drop(healthy_control);
    })
    .await
    .expect("actual target proxy failure remains isolated to its UDP flow");
}

async fn settle_direct_test_datagram_opens(session: &mut ServerTcpPathSession) {
    while session.datagrams.pending_open_count() != 0 {
        let work = session.datagrams.next_work().await.unwrap();
        let effect = session
            .datagrams
            .finish_work(&session.context, work)
            .await
            .unwrap();
        session.apply_datagram_effect(effect).await.unwrap();
    }
}

struct GatedOpen {
    request: ServerDatagramOpenRequest,
    result: oneshot::Sender<Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>>,
}
struct GatedOpenBackend(mpsc::Sender<GatedOpen>);
impl ServerDatagramPortBackend for GatedOpenBackend {
    fn open<'a>(
        &'a self,
        request: ServerDatagramOpenRequest,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let (result, receiver) = oneshot::channel();
            self.0
                .send(GatedOpen { request, result })
                .await
                .map_err(|_| ServerDatagramOpenError::attachment_unavailable())?;
            receiver
                .await
                .map_err(|_| ServerDatagramOpenError::attachment_unavailable())?
        })
    }
}
fn accept_gated_open(
    open: GatedOpen,
) -> mpsc::Receiver<crate::runtime::path::ServerDatagramWorkerMessage> {
    let (requests, receiver) = mpsc::channel(8);
    let flow = open.request.carrier.accept_for_test(
        open.request.flow_id,
        requests,
        Arc::new(tokio::sync::Semaphore::new(9)),
    );
    assert!(
        open.result.send(Ok(flow)).is_ok(),
        "current opening waiter must still own acceptance"
    );
    receiver
}
fn test_udp_open(id: u64, port: u16) -> Frame {
    Frame::OpenDatagramFlow {
        flow_id: crate::protocol::DatagramFlowId(id),
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], port))),
    }
}
async fn send_test_data_at_decode(
    frames: &TestPathFrameSender,
    flow: u64,
    id: u64,
    ttl_ms: u32,
    payload: &'static [u8],
) -> tokio::time::Instant {
    let decoded_at = tokio::time::Instant::now();
    let envelope = frames
        .inbox
        .admit(ReceivedPathFrame::decoded_at(
            Frame::DatagramData {
                flow_id: crate::protocol::DatagramFlowId(flow),
                datagram_id: crate::protocol::DatagramId(id),
                ttl_ms,
                payload: Bytes::from_static(payload),
            },
            Some(decoded_at),
        ))
        .expect("fixture expects available original inbox custody");
    frames.frames.send(Ok(envelope)).await.unwrap();
    decoded_at + Duration::from_millis(u64::from(ttl_ms))
}

#[tokio::test]
async fn server_tcp_stalled_open_keeps_control_sibling_and_original_data_deadlines() {
    use crate::protocol::{DatagramFlowId, DatagramId};
    use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, _commands, _old_frames, _relay) =
            server_tcp_test_session(SessionId(980), PathId(0)).await;
        session.context.max_udp_flows_per_session = 2;
        let (frames, receiver) = test_path_frame_channel(2);
        session.path_frames = receiver;
        let (opens, mut opening) = mpsc::channel(2);
        session.context.datagrams =
            Some(ServerDatagramPort::new(Arc::new(GatedOpenBackend(opens))));
        let actor = tokio::spawn(session.run());
        frames.send(Ok(test_udp_open(1, 5300))).await.unwrap();
        let mut healthy = accept_gated_open(opening.recv().await.unwrap());
        frames.send(Ok(test_udp_open(2, 5301))).await.unwrap();
        let blocked = opening.recv().await.unwrap();
        assert_eq!(blocked.request.flow_id, DatagramFlowId(2));
        send_test_data_at_decode(
            &frames,
            1,
            7,
            30_000,
            b"healthy sibling while target setup waits",
        )
        .await;
        let ServerDatagramWorkerMessage::Request {
            request,
            admission,
            request_lease,
            ..
        } = healthy.recv().await.unwrap()
        else {
            panic!("healthy request");
        };
        assert_eq!(
            request.payload,
            Bytes::from_static(b"healthy sibling while target setup waits")
        );
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        assert!(matches!(
            client.read_frame().await.unwrap(),
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(1),
                ..
            }
        ));

        let first_deadline =
            send_test_data_at_decode(&frames, 2, 10, 1_000, b"expired during OPEN").await;
        let second_deadline =
            send_test_data_at_decode(&frames, 2, 11, 1_000, b"also expired during OPEN").await;
        // Both retained DATA frames still own the shared two-slot inbox. Extra
        // DATA is dropped, yet subsequent control must reach the live actor.
        frames
            .send(Ok(Frame::DatagramData {
                flow_id: DatagramFlowId(1),
                datagram_id: DatagramId(999),
                ttl_ms: 30_000,
                payload: Bytes::from_static(b"drop-new at original input bound"),
            }))
            .await
            .unwrap();
        frames.send(Ok(Frame::Ping { nonce: 980 })).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::Pong { nonce: 980 }
        );
        assert!(healthy.try_recv().is_err());
        // Accepted+opening shares the existing cap; no third target is started.
        frames.send(Ok(test_udp_open(3, 5302))).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::DatagramClose {
                flow_id: DatagramFlowId(3)
            }
        );
        assert!(opening.try_recv().is_err());
        tokio::time::sleep_until(first_deadline.max(second_deadline)).await;
        // Observe actual credit reclamation while the target remains gated;
        // timer/test scheduling order cannot manufacture this assertion.
        loop {
            if frames
                .inbox
                .admit(ReceivedPathFrame::decoded_at(
                    Frame::DatagramData {
                        flow_id: DatagramFlowId(1),
                        datagram_id: DatagramId(1000),
                        ttl_ms: 30_000,
                        payload: Bytes::from_static(b"credit probe discarded locally"),
                    },
                    Some(tokio::time::Instant::now()),
                ))
                .is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!blocked.result.is_closed());
        let first =
            send_test_data_at_decode(&frames, 2, 12, 30_000, b"fresh first original payload").await;
        let second =
            send_test_data_at_decode(&frames, 2, 13, 30_000, b"fresh second original payload")
                .await;
        frames.send(Ok(Frame::Ping { nonce: 981 })).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::Pong { nonce: 981 }
        );
        let mut worker = accept_gated_open(blocked);
        for (id, payload, deadline) in [
            (12, &b"fresh first original payload"[..], first),
            (13, &b"fresh second original payload"[..], second),
        ] {
            let ServerDatagramWorkerMessage::Request {
                request,
                expires_at,
                admission,
                request_lease,
                ..
            } = worker.recv().await.unwrap()
            else {
                panic!("fresh queued setup request");
            };
            assert_eq!(request.datagram_id, DatagramId(id));
            assert_eq!(request.payload.as_ref(), payload);
            assert_eq!(
                expires_at, deadline,
                "OPEN/actor queue residence cannot renew lifetime"
            );
            admission
                .send(Ok(ServerDatagramSendOutcome::Accepted))
                .unwrap();
            drop(request_lease);
        }
        assert!(
            worker.try_recv().is_err(),
            "expired requests never reach target admission"
        );
        drop(frames);
        actor.await.unwrap().unwrap();
    })
    .await
    .expect("retained OPEN duplex/expiry watchdog");
}

#[tokio::test]
async fn server_tcp_pending_open_duplicates_keep_first_result_and_refusal_local() {
    use crate::protocol::DatagramFlowId;
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, _commands, frames, _relay) =
            server_tcp_test_session(SessionId(982), PathId(0)).await;
        let (opens, mut opening) = mpsc::channel(2);
        session.context.datagrams =
            Some(ServerDatagramPort::new(Arc::new(GatedOpenBackend(opens))));
        let actor = tokio::spawn(session.run());
        for (flow, denied) in [(1, true), (2, false)] {
            frames.send(Ok(test_udp_open(flow, 81))).await.unwrap();
            let original = opening.recv().await.unwrap();
            frames.send(Ok(test_udp_open(flow, 81))).await.unwrap();
            frames.send(Ok(test_udp_open(flow, 82))).await.unwrap();
            frames.send(Ok(Frame::Ping { nonce: flow })).await.unwrap();
            assert_eq!(
                client.read_frame().await.unwrap(),
                Frame::Pong { nonce: flow }
            );
            assert_eq!(
                original.request.target.port(),
                81,
                "conflicting repeat cannot retarget first owner"
            );
            assert!(opening.try_recv().is_err());
            let error = if denied {
                RuntimeError::RouteRejected
            } else {
                RuntimeError::RouteDropped
            };
            assert!(
                original
                    .result
                    .send(Err(ServerDatagramOpenError::new(error)))
                    .is_ok()
            );
            // Drive one control round trip after the result, accepting either
            // service ordering but exactly one close for the overlapping group.
            frames
                .send(Ok(Frame::Ping { nonce: flow + 10 }))
                .await
                .unwrap();
            let mut closes = 0;
            let mut pong = false;
            while !pong || (denied && closes == 0) {
                match client.read_frame().await.unwrap() {
                    Frame::DatagramClose { flow_id } => {
                        assert_eq!(flow_id, DatagramFlowId(flow));
                        closes += 1;
                    }
                    Frame::Pong { nonce } => {
                        assert_eq!(nonce, flow + 10);
                        pong = true;
                    }
                    other => panic!("unexpected pending refusal output: {other:?}"),
                }
            }
            assert_eq!(closes, usize::from(denied));
            frames.send(Ok(test_udp_open(flow, 99))).await.unwrap();
            frames
                .send(Ok(Frame::Ping { nonce: flow + 20 }))
                .await
                .unwrap();
            if denied {
                assert_eq!(
                    client.read_frame().await.unwrap(),
                    Frame::DatagramClose {
                        flow_id: DatagramFlowId(flow)
                    }
                );
            }
            assert_eq!(
                client.read_frame().await.unwrap(),
                Frame::Pong { nonce: flow + 20 }
            );
            assert!(
                opening.try_recv().is_err(),
                "resolved repeat stays in existing tombstone"
            );
        }
        frames.send(Ok(test_udp_open(3, 90))).await.unwrap();
        let accepted = opening.recv().await.unwrap();
        frames.send(Ok(test_udp_open(3, 91))).await.unwrap();
        frames.send(Ok(Frame::Ping { nonce: 99 })).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::Pong { nonce: 99 }
        );
        let mut worker = accept_gated_open(accepted);
        assert!(matches!(
            actor.await.unwrap(),
            Err(RuntimeError::Protocol("duplicate TCP datagram flow"))
        ));
        assert!(
            worker.recv().await.is_none(),
            "successful duplicate does not leak accepted attachment"
        );
    })
    .await
    .expect("pending duplicate semantics watchdog");
}

#[tokio::test]
async fn server_tcp_close_reopen_and_carrier_retirement_cancel_exact_pending_owner() {
    use crate::protocol::{DatagramFlowId, DatagramId};
    use crate::runtime::path::ServerDatagramWorkerMessage;
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut session, mut client, commands, frames, _relay) =
            server_tcp_test_session(SessionId(983), PathId(0)).await;
        let (opens, mut opening) = mpsc::channel(2);
        session.context.datagrams =
            Some(ServerDatagramPort::new(Arc::new(GatedOpenBackend(opens))));
        let actor = tokio::spawn(session.run());
        frames.send(Ok(test_udp_open(1, 90))).await.unwrap();
        let old = opening.recv().await.unwrap();
        send_test_data_at_decode(&frames, 1, 0, 30_000, b"old incarnation payload").await;
        frames
            .send(Ok(Frame::DatagramClose {
                flow_id: DatagramFlowId(1),
            }))
            .await
            .unwrap();
        frames.send(Ok(test_udp_open(1, 91))).await.unwrap();
        let replacement = opening.recv().await.unwrap();
        assert!(
            old.result.is_closed(),
            "Close destroys exact target waiter without deferred cancelled task"
        );
        assert_eq!(replacement.request.target.port(), 91);
        send_test_data_at_decode(&frames, 1, 1, 30_000, b"replacement payload").await;
        let mut worker = accept_gated_open(replacement);
        let ServerDatagramWorkerMessage::Request {
            request,
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("replacement request");
        };
        assert_eq!(request.datagram_id, DatagramId(1));
        assert_eq!(request.payload, Bytes::from_static(b"replacement payload"));
        admission
            .send(Ok(
                crate::runtime::path::ServerDatagramSendOutcome::Accepted,
            ))
            .unwrap();
        drop(request_lease);
        assert!(matches!(
            client.read_frame().await.unwrap(),
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(1),
                ..
            }
        ));
        assert!(worker.try_recv().is_err());
        frames.send(Ok(test_udp_open(2, 92))).await.unwrap();
        let pending = opening.recv().await.unwrap();
        frames.send(Ok(Frame::Ping { nonce: 983 })).await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::Pong { nonce: 983 }
        );
        commands.terminate_failed_path();
        let _ = actor.await.unwrap();
        assert!(
            pending.result.is_closed(),
            "carrier retirement drops target acquisition owner"
        );
        assert!(
            worker.recv().await.is_none(),
            "accepted attachment also releases on carrier retirement"
        );
    })
    .await
    .expect("exact retained OPEN cancellation watchdog");
}

#[tokio::test]
async fn server_tcp_real_reader_stalled_open_and_full_data_custody_keep_ping_and_sibling() {
    use crate::protocol::{DatagramFlowId, DatagramId};
    use crate::runtime::path::tcp::io::spawn_encrypted_tcp_reader_with_received_terminal_result;
    use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};
    tokio::time::timeout(Duration::from_secs(5), async {
        let session_id = SessionId(984);
        let path_id = PathId(0);
        let (mut session, mut client, commands, old_frames, _relay, reader) =
            server_tcp_test_session_with_reader(
                session_id,
                path_id,
                crate::config::ForwardingMode::L4,
                None,
            )
            .await;
        drop(old_frames);
        let observed_commands = commands.clone();
        let state = session.path_registration.state_handle();
        let context = session.context.clone();
        let heartbeat = session.heartbeat.clone();
        let terminal_commands = commands.clone();
        let (frames, native_terminal) = spawn_encrypted_tcp_reader_with_received_terminal_result(
            reader,
            1,
            session.context.codec_limits.max_payload_bytes,
            move |frame| {
                observe_authenticated_server_tcp_frame(
                    frame,
                    session_id,
                    path_id,
                    &observed_commands,
                    &state,
                    &context,
                    &heartbeat,
                )
            },
            move || terminal_commands.terminate_failed_path(),
        );
        session.path_frames = frames;
        session.native_terminal = Some(native_terminal);
        let (opens, mut opening) = mpsc::channel(2);
        session.context.datagrams =
            Some(ServerDatagramPort::new(Arc::new(GatedOpenBackend(opens))));
        let actor = tokio::spawn(session.run());
        client.write_frame(&test_udp_open(1, 90)).await.unwrap();
        client.flush().await.unwrap();
        let mut healthy = accept_gated_open(opening.recv().await.unwrap());
        client.write_frame(&test_udp_open(2, 91)).await.unwrap();
        client.flush().await.unwrap();
        let blocked = opening.recv().await.unwrap();
        client
            .write_frame(&Frame::DatagramData {
                flow_id: DatagramFlowId(1),
                datagram_id: DatagramId(20),
                ttl_ms: 30_000,
                payload: Bytes::from_static(b"authenticated healthy sibling while OPEN blocked"),
            })
            .await
            .unwrap();
        client.flush().await.unwrap();
        let ServerDatagramWorkerMessage::Request {
            request,
            admission,
            request_lease,
            ..
        } = healthy.recv().await.unwrap()
        else {
            panic!("real reader sibling request");
        };
        assert_eq!(
            request.payload,
            Bytes::from_static(b"authenticated healthy sibling while OPEN blocked")
        );
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        assert!(matches!(
            client.read_frame().await.unwrap(),
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(1),
                ..
            }
        ));
        for id in [30, 31] {
            client
                .write_frame(&Frame::DatagramData {
                    flow_id: DatagramFlowId(2),
                    datagram_id: DatagramId(id),
                    ttl_ms: 30_000,
                    payload: Bytes::from_static(b"one original inbox slot while OPEN blocked"),
                })
                .await
                .unwrap();
        }
        client
            .write_frame(&Frame::Ping { nonce: 984 })
            .await
            .unwrap();
        client.flush().await.unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::Pong { nonce: 984 }
        );
        assert!(
            !blocked.result.is_closed(),
            "input/control did not cancel unrelated target setup"
        );
        let mut newly_accepted = accept_gated_open(blocked);
        let ServerDatagramWorkerMessage::Request {
            request,
            admission,
            request_lease,
            ..
        } = newly_accepted.recv().await.unwrap()
        else {
            panic!("retained native decoded DATA");
        };
        assert_eq!(request.datagram_id, DatagramId(30));
        assert_eq!(
            request.payload,
            Bytes::from_static(b"one original inbox slot while OPEN blocked")
        );
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        assert!(matches!(
            client.read_frame().await.unwrap(),
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(2),
                ..
            }
        ));
        assert!(
            newly_accepted.try_recv().is_err(),
            "second DATA was dropped at shared native inbox bound, without false ACK"
        );
        drop(client);
        actor.await.unwrap().unwrap();
    })
    .await
    .expect("real protected TCP retained OPEN watchdog");
}

#[tokio::test]
async fn server_tcp_deferred_input_observes_last_committed_payload_position() {
    let (mut session, mut client, commands, _frames, _relay) =
        server_tcp_test_session(SessionId(817), PathId(0)).await;
    let instance = session.path_registration.path_instance_id();
    // Model an ACK run that stopped at a non-feedback boundary. There
    // will be no intervening ordinary event receive or peer receipt.
    session.deferred_input = Some(ReceivedPathFrame::Frame(Frame::SessionClose {
        reason: CloseReason::Normal,
    }));
    let head = Frame::StreamData {
        stream_id: StreamId(15),
        offset: 0,
        payload: Bytes::from_static(b"first"),
    };
    commands
        .try_enqueue_admitted_frame(head.clone(), TrafficClass::Throughput)
        .unwrap();
    let command = recv_reliable_path_command(&mut session.commands_rx)
        .await
        .unwrap();
    session.drain_commands(command).await.unwrap();
    assert_eq!(client.read_frame().await.unwrap(), head);
    session.run_active().await.unwrap();
    assert_eq!(commands.carrier_fifo_position(instance), Some(5));
}

#[tokio::test]
async fn busy_server_actor_commits_the_open_reply_without_a_free_feedback_slot() {
    let (mut session, mut client, _initial, _frames, _relay) =
        server_tcp_test_session(SessionId(966), PathId(0)).await;
    let (commands, receivers) = reliable_path_command_channels(1);
    session.commands_tx = commands.clone();
    session.commands_rx = receivers;
    let sibling = Frame::StreamMaxData {
        stream_id: StreamId(1),
        max_offset: 4096,
    };
    commands
        .try_enqueue_admitted_frame(sibling.clone(), TrafficClass::Control)
        .unwrap();
    let before = commands.pending_bytes();
    let stream_id = StreamId(2);
    tokio::time::timeout(Duration::from_secs(5), async {
        session
            .handle_frame(Frame::OpenStream {
                stream_id,
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
                demand: StreamDemandHint::Latency,
                return_plan: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(
            client.read_frame().await.unwrap(),
            Frame::StreamMaxData {
                stream_id,
                max_offset: 0
            }
        );
        assert!(matches!(
            client.read_frame().await.unwrap(),
            Frame::PathProofData {
                path_id: PathId(0),
                ..
            }
        ));
        assert_eq!(commands.pending_bytes(), before);
        // The regular post-input turn must still serve the sibling.
        let next = try_recv_reliable_path_command(&mut session.commands_rx).unwrap();
        session.drain_commands(next).await.unwrap();
        assert_eq!(client.read_frame().await.unwrap(), sibling);
        assert!(try_recv_reliable_path_command(&mut session.commands_rx).is_none());
    })
    .await
    .expect("the actor must never wait for itself");
}
