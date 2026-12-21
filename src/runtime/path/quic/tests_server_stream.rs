use super::{
    ServerUdpReliableOutputDetachGuard, ServerUdpReliableStreamContext,
    ServerUdpReliableStreamLoop, handle_server_udp_reliable_stream,
    run_server_udp_reliable_stream_loop,
};
use crate::config::{
    ClientSecurityConfig, DEFAULT_OUTBOUND_CONNECT_TIMEOUT, MppPerformanceConfig, ResourceLimits,
    ServerSecurityConfig, SharedSecret,
};
use crate::model::capacity::MAX_RELIABLE_SERVICE_QUANTUM_BYTES;
use crate::model::path::next_carrier_path_instance_id;
use crate::mux::MuxLimits;
use crate::outbound::OutboundConfig;
use crate::protocol::codec::CodecLimits;
use crate::protocol::{
    Frame, OffsetRange, PathId, PathUsage, ResetReason, SessionId, StreamAttachmentPhase,
    StreamDemandHint, StreamId, StreamReturnPlan, TargetAddr, UnderlayProtocol,
};
use crate::runtime::ReliableSendStream;
use crate::runtime::error::RuntimeError;
use crate::runtime::node::server::{ServerIdentityRuntime, new_identity_runtime};
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, ReliablePathCommandSender,
    recv_reliable_path_command, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_priority_command,
};
use crate::runtime::path::proof::PathProofTracker;
use crate::runtime::path::quic::client::ClientUdpCarrierReconciliation;
use crate::runtime::path::quic::client::ClientUdpPathSessionRuntime;
use crate::runtime::path::quic::client_stream::run_client_udp_stream;
use crate::runtime::path::quic::io::{
    UdpPathConnection, UdpPathEndpoint, UdpPathRecvStream, UdpPathSendStream,
    udp_path_finish_stream, udp_path_max_stream_payload_bytes, udp_path_read_frame,
    udp_path_write_frame,
};
use crate::runtime::path::quic::server::handle_server_udp_bidi_stream;
use crate::runtime::path::quic::server_output_retirement::ServerUdpOutputRetirement;
use crate::runtime::path::quic::server_writer::{
    drain_one_server_udp_command_while_input_deferred, drain_server_udp_reliable_commands,
};
use crate::runtime::path::server_context::ServerPathContext;
use crate::runtime::path::{
    AcceptedServerDatagramFlow, ClientPathHealth, ClientPathHealthRecord, ClientPathState,
    PathProofObservation, ServerCarrierPathRegistration, ServerDatagramOpenError,
    ServerDatagramOpenRequest, ServerDatagramPort, ServerDatagramPortBackend,
    ServerDatagramTombstone, ServerDatagramTombstoneCache, ServerLocalPathProperties,
    ServerStreamOpenOutcome, ServerStreamOpenRequest, ServerStreamPathAttachment,
    ServerTargetAdmission,
};
use crate::runtime::peer_status::{PeerStatusBroker, PeerStatusSnapshotSource};
use crate::runtime::sender::{
    PreparedResponseSource, ResponseProductState, ServerReinjectionOutputIdentity,
    ServerResponseSenderService, SharedResponseProduct, publish_prepared_response_work,
};
use crate::runtime::stream::{
    AcceptedServerReliableStream, ReliablePathStream, ReliablePathStreamOutput,
    ServerReliableStreamRegistry,
};
use crate::scheduler::TrafficClass;
use crate::transport::{
    CarrierEndpoint as PathEndpoint, CarrierPathIdentity, CarrierSocket, CarrierSocketRequest,
    PathBinding, PathMetadata, PathSpec, SystemCarrierNetworkProvider,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

#[path = "tests_server_native_commitment.rs"]
mod native_commitment_prepared_tests;

struct PolicyDenyQuicDatagramBackend;

impl ServerDatagramPortBackend for PolicyDenyQuicDatagramBackend {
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
struct ScriptedQuicDatagramBackend {
    opens: Mutex<HashMap<u16, usize>>,
    feedback: Arc<std::sync::atomic::AtomicUsize>,
    block_first_reject: std::sync::atomic::AtomicBool,
    first_reject_entered: tokio::sync::Notify,
    release_first_reject: tokio::sync::Notify,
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

#[tokio::test]
async fn server_quic_pending_target_admissions_allow_control_and_fence_closed_flow() {
    use crate::protocol::{DatagramFlowId, DatagramId};
    use crate::runtime::path::datagram_admission::tests::HeldDatagramBackend;
    use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = ServerUdpTerminalWriterFixture::open_with_max_streams(StreamId(920), Some(2)).await;
        let (backend, mut worker) = HeldDatagramBackend::new();
        fixture.context.datagrams = Some(ServerDatagramPort::new(backend));
        let (mut client_send, mut client_recv) = fixture._client_connection.open_bi().await.unwrap();
        let flow_id = DatagramFlowId(920);
        let open = Frame::OpenDatagramFlow {
            flow_id, target: TargetAddr::Ip("127.0.0.1:9200".parse().unwrap()),
        };
        let limits = fixture.context.codec_limits;
        udp_path_write_frame(&mut client_send, &open, limits).await.unwrap();
        let (server_send, server_recv) = fixture._server_connection.accept_bi().await.unwrap();
        let actor = tokio::spawn(handle_server_udp_bidi_stream(
            server_send, server_recv, fixture.context.clone(), fixture.session_id,
            fixture.path_id, fixture._path_registration.clone(),
        ));
        // Keep a sibling attached so closing one flow does not finish the whole
        // QUIC request stream before its fresh successor is opened.
        udp_path_write_frame(&mut client_send, &Frame::OpenDatagramFlow {
            flow_id: DatagramFlowId(921), target: TargetAddr::Ip("127.0.0.1:9201".parse().unwrap()),
        }, limits).await.unwrap();
        let request = |id| Frame::DatagramData {
            flow_id, datagram_id: DatagramId(id), ttl_ms: 30_000,
            payload: Bytes::from_static(b"held admission"),
        };
        udp_path_write_frame(&mut client_send, &request(0), limits).await.unwrap();
        let ServerDatagramWorkerMessage::Request { admission: first, request_lease: first_work, .. } = worker.recv().await.unwrap() else { panic!("first admission"); };
        udp_path_write_frame(&mut client_send, &request(1), limits).await.unwrap();
        let ServerDatagramWorkerMessage::Request { admission: second, request_lease: second_work, .. } = worker.recv().await.unwrap() else { panic!("second admission must not wait for first"); };
        udp_path_write_frame(&mut client_send, &Frame::DatagramFeedback {
            flow_id, received: vec![OffsetRange { start: 40, end: 41 }],
        }, limits).await.unwrap();
        udp_path_write_frame(&mut client_send, &Frame::Ping { nonce: 920 }, limits).await.unwrap();
        assert!(matches!(worker.recv().await.unwrap(), ServerDatagramWorkerMessage::ResponseFeedback { received, .. } if received == vec![OffsetRange { start: 40, end: 41 }]));
        assert_eq!(udp_path_read_frame(&mut client_recv, limits).await.unwrap(), Frame::Pong { nonce: 920 });
        first.send(Ok(ServerDatagramSendOutcome::Accepted)).unwrap();
        drop(first_work);
        assert_eq!(udp_path_read_frame(&mut client_recv, limits).await.unwrap(), Frame::DatagramFeedback {
            flow_id, received: vec![OffsetRange { start: 0, end: 1 }],
        }, "idle QUIC owner wakes on target completion alone");
        for frame in [Frame::DatagramClose { flow_id }, open] {
            udp_path_write_frame(&mut client_send, &frame, limits).await.unwrap();
        }
        // HTTP Datagram flow IDs remain terminal after close on this stream.
        // An OPEN repeat cannot authorize DATA or resurrect the old receipt.
        assert!(matches!(udp_path_write_frame(&mut client_send, &request(9), limits).await,
            Err(RuntimeError::QuicCarrier(crate::transport::quic::QuicCarrierError::InvalidNativeDatagram(_)))));
        let replacement_flow_id = DatagramFlowId(922);
        for frame in [Frame::OpenDatagramFlow {
            flow_id: replacement_flow_id, target: TargetAddr::Ip("127.0.0.1:9202".parse().unwrap()),
        }, Frame::DatagramData {
            flow_id: replacement_flow_id, datagram_id: DatagramId(9), ttl_ms: 30_000,
            payload: Bytes::from_static(b"fresh admission"),
        }, Frame::Ping { nonce: 921 }] {
            udp_path_write_frame(&mut client_send, &frame, limits).await.unwrap();
        }
        let ServerDatagramWorkerMessage::Request { admission: replacement, request_lease: replacement_work, .. } = worker.recv().await.unwrap() else { panic!("replacement admission"); };
        assert_eq!(udp_path_read_frame(&mut client_recv, limits).await.unwrap(), Frame::Pong { nonce: 921 });
        assert!(second.is_closed());
        assert!(second.send(Ok(ServerDatagramSendOutcome::Accepted)).is_err());
        drop(second_work);
        replacement.send(Ok(ServerDatagramSendOutcome::Accepted)).unwrap();
        drop(replacement_work);
        assert_eq!(udp_path_read_frame(&mut client_recv, limits).await.unwrap(), Frame::DatagramFeedback {
            flow_id: replacement_flow_id, received: vec![OffsetRange { start: 9, end: 10 }],
        });
        for flow_id in [DatagramFlowId(921), replacement_flow_id] {
            udp_path_write_frame(&mut client_send, &Frame::DatagramClose { flow_id }, limits).await.unwrap();
        }
        actor.await.unwrap().unwrap();
    }).await.expect("QUIC pending target admission duplex watchdog");
}

impl ScriptedQuicDatagramBackend {
    fn opens_for(&self, port: u16) -> usize {
        self.opens
            .lock()
            .expect("scripted QUIC datagram opens")
            .get(&port)
            .copied()
            .unwrap_or(0)
    }
}

impl ServerDatagramPortBackend for ScriptedQuicDatagramBackend {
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
            .expect("scripted QUIC datagram opens")
            .entry(request.target.port())
            .or_default() += 1;
        let port = request.target.port();
        let block_first_reject = port == 81
            && self
                .block_first_reject
                .load(std::sync::atomic::Ordering::Relaxed);
        let feedback = self.feedback.clone();
        let received = self.received.clone();
        Box::pin(async move {
            if block_first_reject {
                self.first_reject_entered.notify_one();
                self.release_first_reject.notified().await;
            }
            match port {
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

struct ServerUdpTerminalWriterFixture {
    context: ServerPathContext,
    session_id: SessionId,
    path_id: PathId,
    stream_id: StreamId,
    target: TargetAddr,
    _path_registration: ServerCarrierPathRegistration,
    retirement: Arc<ServerUdpOutputRetirement>,
    commands_tx: ReliablePathCommandSender,
    commands_rx: Option<ReliablePathCommandReceivers>,
    accepted: AcceptedServerReliableStream,
    server_send: Option<UdpPathSendStream>,
    client_recv: Option<UdpPathRecvStream>,
    client_send: Option<UdpPathSendStream>,
    server_recv: Option<UdpPathRecvStream>,
    _server_endpoint: UdpPathEndpoint,
    _client_endpoint: UdpPathEndpoint,
    _server_connection: UdpPathConnection,
    _client_connection: UdpPathConnection,
}

impl ServerUdpTerminalWriterFixture {
    async fn open(stream_id: StreamId) -> Self {
        Self::open_with_max_streams(stream_id, None).await
    }

    async fn open_with_max_streams(stream_id: StreamId, max_streams: Option<usize>) -> Self {
        Self::open_with_accept_receiver(stream_id, max_streams)
            .await
            .0
    }

    async fn open_with_accept_receiver(
        stream_id: StreamId,
        max_streams: Option<usize>,
    ) -> (Self, mpsc::UnboundedReceiver<AcceptedServerReliableStream>) {
        Self::open_with_native_authority(stream_id, max_streams, false).await
    }

    async fn open_with_native_authority(
        stream_id: StreamId,
        max_streams: Option<usize>,
        bind_native_authority: bool,
    ) -> (Self, mpsc::UnboundedReceiver<AcceptedServerReliableStream>) {
        Self::open_with_transport_limits(stream_id, max_streams, bind_native_authority, None).await
    }

    async fn open_with_transport_limits(
        stream_id: StreamId,
        max_streams: Option<usize>,
        bind_native_authority: bool,
        mux: Option<MuxLimits>,
    ) -> (Self, mpsc::UnboundedReceiver<AcceptedServerReliableStream>) {
        let shared_secret = SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
            .expect("test shared secret");
        let security = ServerSecurityConfig::for_test(shared_secret.clone());
        let client_security = ClientSecurityConfig::for_test(shared_secret);
        let ServerIdentityRuntime {
            paths: mut context,
            reliable_relay: _,
        } = new_identity_runtime(
            Vec::new(),
            OutboundConfig::Direct,
            DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
            security,
            MppPerformanceConfig::default(),
            ResourceLimits::default(),
        );
        if let Some(mux) = mux {
            context.mux_limits = mux;
        }
        if let Some(max_streams) = max_streams {
            context.mux_limits.max_streams = max_streams;
            context.max_udp_flows_per_session = max_streams;
        }
        let mut client_mux_limits = context.mux_limits;
        if max_streams.is_some() {
            client_mux_limits.max_streams = MuxLimits::default().max_streams;
        }
        let (registry, mut accepted_rx) =
            ServerReliableStreamRegistry::new_accepting(context.mux_limits.max_streams);
        context.reliable_streams = registry.path_port();
        let session_id = SessionId(401);
        let path_id = PathId(0);
        let path_registration = context.reliable_streams.register_test_carrier_path(
            session_id,
            UnderlayProtocol::Udp,
            path_id,
            ServerLocalPathProperties::default(),
        );
        let proof_elapsed = Duration::from_millis(1);
        context.reliable_streams.record_path_proof_success(
            &path_registration,
            PathProofObservation {
                proof_id: 1,
                elapsed: proof_elapsed,
                sent_at: Instant::now()
                    .checked_sub(proof_elapsed)
                    .expect("test validation instant"),
            },
        );
        let target = TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80)));

        let reserved =
            std::net::UdpSocket::bind("127.0.0.1:0").expect("reserve server QUIC address");
        let reserved_addr = reserved.local_addr().expect("reserved QUIC address");
        drop(reserved);
        let bind_path = PathSpec {
            underlay: UnderlayProtocol::Udp,
            endpoint: PathEndpoint::single("127.0.0.1", reserved_addr.port())
                .expect("server carrier endpoint"),
            binding: PathBinding::default(),
            metadata: PathMetadata::default(),
        };
        let server_endpoint = UdpPathEndpoint::bind_server(&bind_path, &context)
            .await
            .expect("bind server QUIC endpoint");
        let server_addr = server_endpoint.local_addr().expect("server QUIC address");
        let client_path = PathSpec {
            underlay: UnderlayProtocol::Udp,
            endpoint: PathEndpoint::single(server_addr.ip().to_string(), server_addr.port())
                .expect("client carrier endpoint"),
            binding: PathBinding::default(),
            metadata: PathMetadata::default(),
        };
        let client_runtime = ClientUdpPathSessionRuntime {
            paths: Arc::new(vec![client_path.clone()]),
            config_index: 0,
            path_index: 0,
            carrier_identity: CarrierPathIdentity {
                group_ordinal: 0,
                path_ordinal: 0,
            },
            session_id,
            candidate_selector: crate::transport::quic::QuicCandidateSelector::derive(
                client_security.credential.id().as_str(),
                client_security.credential.secret().as_bytes(),
            ),
            security: Arc::new(vec![client_security]),
            tls: Arc::new(vec![crate::transport::encrypted::test_client_tls_config()]),
            codec_limits: context.codec_limits,
            mux_limits: client_mux_limits,
            stream_frame_queue: 8,
            state: ClientPathState::new(ClientPathHealth::new(Vec::new(), Vec::new())),
            carrier_network: Arc::new(SystemCarrierNetworkProvider),
            peer_status: PeerStatusBroker::new(false),
            peer_status_snapshot: PeerStatusSnapshotSource::new(|| Some(Vec::new())),
            authenticated_carriers: crate::runtime::path::AuthenticatedCarrierInventory::default(),
            ip_tunnels: crate::runtime::tun_l3::ClientIpTunnelHub::default(),
            reconciliation: ClientUdpCarrierReconciliation::new(),
        };
        let client_carrier = CarrierSocket::system(CarrierSocketRequest {
            path: &client_path,
            identity: CarrierPathIdentity {
                group_ordinal: 0,
                path_ordinal: 0,
            },
            remote_addr: server_addr,
        })
        .expect("create client QUIC carrier");
        let client_endpoint = UdpPathEndpoint::bind_client(client_carrier, &client_runtime)
            .await
            .expect("bind client QUIC endpoint");
        let (client_connection, server_connection) =
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(
                    client_endpoint.connect(server_addr),
                    server_endpoint.accept(),
                )
            })
            .await
            .expect("QUIC connection timeout");
        let client_connection = client_connection.expect("connect QUIC carrier");
        let server_connection = server_connection.expect("accept QUIC carrier");
        let (mut client_send, client_recv) = client_connection
            .open_bi()
            .await
            .expect("open client QUIC stream");
        udp_path_write_frame(
            &mut client_send,
            &Frame::Ping { nonce: 1 },
            context.codec_limits,
        )
        .await
        .expect("publish client QUIC stream");
        let (server_send, server_recv) =
            tokio::time::timeout(Duration::from_secs(5), server_connection.accept_bi())
                .await
                .expect("server QUIC stream timeout")
                .expect("accept server QUIC stream");

        let (commands_tx, commands_rx) = reliable_path_command_channels(8);
        let commands_tx = if bind_native_authority {
            let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
                path_registration.path_instance_id(),
                crate::protocol::PathMetricDirection::ServerToClient,
            );
            let authority = server_connection
                .bind_native_rate_authority(
                    scope,
                    ServerLocalPathProperties::default().startup_rate_prior,
                )
                .await
                .expect("bind the actual protected QUIC writer authority");
            let shape = authority
                .refresh_scheduling_shape(scope)
                .expect("read actual QUIC scheduling shape");
            assert!(
                authority
                    .commit_if_current(shape.stamp(), || {
                        context
                            .reliable_streams
                            .stage_native_scheduling_shape(&path_registration, shape)
                    })
                    .expect("stage exact current QUIC scheduling shape")
            );
            commands_tx.with_native_rate_authority(authority)
        } else {
            commands_tx
        };
        let outcome = context
            .reliable_streams
            .open_or_attach(ServerStreamOpenRequest {
                session_id,
                stream_id,
                target: target.clone(),
                initial_demand: StreamDemandHint::Throughput,
                return_plan: Default::default(),
                attachment: ServerStreamPathAttachment {
                    path_registration: path_registration.clone(),
                    commands: commands_tx.clone(),
                    max_frame_payload_bytes: udp_path_max_stream_payload_bytes(
                        context.codec_limits,
                        context.mux_limits,
                    ),
                },
                mux_limits: context.mux_limits,
            })
            .await
            .expect("open server QUIC response stream");
        assert_eq!(
            outcome,
            ServerStreamOpenOutcome::New(TrafficClass::Throughput)
        );
        let accepted = accepted_rx
            .recv()
            .await
            .expect("receive accepted server QUIC response stream");

        let retirement = ServerUdpOutputRetirement::new(
            context.reliable_streams.clone(),
            path_registration.clone(),
            stream_id,
        );
        (
            Self {
                context,
                session_id,
                path_id,
                stream_id,
                target,
                _path_registration: path_registration,
                retirement,
                commands_tx,
                commands_rx: Some(commands_rx),
                accepted,
                server_send: Some(server_send),
                client_recv: Some(client_recv),
                client_send: Some(client_send),
                server_recv: Some(server_recv),
                _server_endpoint: server_endpoint,
                _client_endpoint: client_endpoint,
                _server_connection: server_connection,
                _client_connection: client_connection,
            },
            accepted_rx,
        )
    }

    fn attached_output_count(&self) -> usize {
        let ReliablePathStreamOutput::Switchable(binding) = &self.accepted.stream().output else {
            panic!("expected switchable server response output");
        };
        binding
            .sender_path_targets(TrafficClass::Throughput, MAX_RELIABLE_SERVICE_QUANTUM_BYTES)
            .len()
    }

    async fn drain_zero_credit_admission(&mut self) {
        let admission = recv_reliable_path_command(
            self.commands_rx
                .as_mut()
                .expect("server QUIC command receivers"),
        )
        .await
        .expect("dequeue zero-credit QUIC carrier admission");
        assert!(matches!(
            &admission,
            ReliablePathCommand::SendFrame(Frame::StreamMaxData {
                stream_id,
                max_offset: 0,
            }) if *stream_id == self.stream_id
        ));
        let mut path_proofs = PathProofTracker::default();
        assert!(
            !drain_one_server_udp_command_while_input_deferred(
                admission,
                self.commands_rx
                    .as_mut()
                    .expect("server QUIC command receivers"),
                self.server_send.as_mut().expect("server QUIC sender"),
                &self.context,
                self.stream_id,
                &self._path_registration,
                &self.retirement,
                &mut path_proofs,
            )
            .await
            .expect("write zero-credit QUIC carrier admission")
        );
        assert_eq!(
            udp_path_read_frame(
                self.client_recv.as_mut().expect("client QUIC receiver"),
                self.context.codec_limits,
            )
            .await
            .expect("read zero-credit QUIC carrier admission"),
            Frame::StreamMaxData {
                stream_id: self.stream_id,
                max_offset: 0,
            }
        );
    }

    async fn stop_response_with_unread_request(&mut self, request: Option<Frame>) {
        let limits = self.context.codec_limits;
        assert_eq!(
            udp_path_read_frame(self.server_recv.as_mut().unwrap(), limits)
                .await
                .unwrap(),
            Frame::Ping { nonce: 1 },
        );
        let observer = self
            .server_send
            .as_ref()
            .unwrap()
            .native_progress_observer_for_test()
            .unwrap();
        if let Some(frame) = request {
            udp_path_write_frame(self.client_send.as_mut().unwrap(), &frame, limits)
                .await
                .unwrap();
        }
        drop(self.client_recv.take());
        assert_eq!(
            observer.wait_until_terminated().await,
            quinn::SendStreamObservationError::Stopped(quinn::VarInt::from_u32(0)),
        );
        // Keep the request send half open. Response STOP has arrived, but no
        // request frame following the fixture Ping has been decoded or routed.
    }

    fn spawn_native_stream_loop(&mut self) -> tokio::task::JoinHandle<Result<(), RuntimeError>> {
        let domain = self
            .context
            .reliable_streams
            .session_execution_domain(self.session_id)
            .unwrap();
        self._server_connection
            .bind_execution_domain(domain.clone())
            .unwrap();
        let send = self.server_send.take().unwrap();
        let recv = self.server_recv.take().unwrap();
        let registration = send.native_source_registration();
        let retirement = self.retirement.clone();
        let stream_context = ServerUdpReliableStreamLoop {
            accept_existing: false,
            send_stopped: None,
            context: self.context.clone(),
            session_id: self.session_id,
            path_id: self.path_id,
            path_registration: self._path_registration.clone(),
            stream_id: self.stream_id,
            target: self.target.clone(),
            retirement: retirement.clone(),
            commands_tx: self.commands_tx.clone(),
            commands_rx: self.commands_rx.take().unwrap(),
            path_proofs: PathProofTracker::default(),
        };
        tokio::spawn(domain.wrap(async move {
            let _guard = ServerUdpReliableOutputDetachGuard { retirement };
            registration
                .register(run_server_udp_reliable_stream_loop(
                    send,
                    recv,
                    stream_context,
                ))
                .expect("register the real stopped server actor with Native")
                .await
                .expect("Native must keep polling the independent receive tail")
        }))
    }

    async fn publish_source(
        &mut self,
        lane: TrafficClass,
        payload: Bytes,
    ) -> (SharedResponseProduct, ReliablePathStream) {
        let mut stream = self.accepted.take_stream();
        let ReliablePathStreamOutput::Switchable(binding) = &stream.output else {
            panic!("shared response binding");
        };
        let binding = binding.clone();
        let limits = self.context.mux_limits;
        let quantum = crate::model::capacity::adaptive_reliable_relay_chunk_bytes_with_frame_limit(
            None,
            lane,
            limits,
            udp_path_max_stream_payload_bytes(self.context.codec_limits, limits),
        );
        assert!(!payload.is_empty() && payload.len() <= quantum);
        let mut send_stream =
            ReliableSendStream::new_with_initial_max_offset(self.stream_id, limits, 0);
        self.context
            .reliable_streams
            .route_frame(
                &self._path_registration,
                self.stream_id,
                Frame::StreamMaxData {
                    stream_id: self.stream_id,
                    max_offset: limits.max_stream_window_bytes,
                },
            )
            .await
            .expect("route actual response receive credit");
        let Frame::StreamMaxData { max_offset, .. } =
            stream.recv_frame().await.expect("receive routed credit")
        else {
            panic!("expected response receive credit");
        };
        send_stream.update_max_offset(max_offset);
        assert!(send_stream.send_credit_bytes() >= payload.len());
        let owner = SharedResponseProduct::new(
            ResponseProductState {
                sender: ServerResponseSenderService::new(self.session_id, self.stream_id),
                send_stream,
                last_send_ack: Default::default(),
                prepared: PreparedResponseSource::new(lane, quantum),
            },
            binding,
        );
        {
            let mut state = owner.lock();
            state.sender.enqueue_data_for_lane(payload, lane);
            publish_prepared_response_work(&mut state, &owner, lane, quantum, true);
        }
        (owner, stream)
    }

    async fn drain_normal_command(
        &mut self,
        command: ReliablePathCommand,
    ) -> Result<bool, RuntimeError> {
        let mut pending = Vec::new();
        let mut proofs = PathProofTracker::default();
        let (_input_tx, mut input_rx) = mpsc::channel(1);
        let mut deferred = None;
        drain_server_udp_reliable_commands(
            command,
            self.commands_rx.as_mut().unwrap(),
            self.server_send.as_mut().unwrap(),
            &self.context,
            self.stream_id,
            self.path_id,
            &self._path_registration,
            &self.retirement,
            &mut pending,
            &mut proofs,
            &mut input_rx,
            &mut deferred,
        )
        .await
    }

    async fn finish_prepared_write(&mut self, owner: &SharedResponseProduct, payload: &Bytes) {
        // Run the same connection-owned cadence service as the real server,
        // scoped to this completion. It owns retryable Native refresh/stage/
        // fanout, including central stamp changes caused by actual control I/O.
        // Dropping these futures releases the service; no spawned task leaks.
        let metrics = crate::runtime::path::quic::metrics::run_server_quic_path_metrics(
            self.context.clone(),
            self._path_registration.clone(),
            self._server_connection.clone(),
        );
        let service = async {
            loop {
                let claimed = {
                    let state = owner.lock();
                    assert!(state.prepared.pending_error.is_none());
                    if state.send_stream.next_offset() == 0 {
                        assert_eq!(state.sender.data_bytes(), payload.len());
                        assert_eq!(state.send_stream.reinjection_bytes(), 0);
                    }
                    state.send_stream.next_offset()
                };
                if claimed != 0 {
                    assert_eq!(claimed, payload.len() as u64);
                    break;
                }
                let targets = owner
                    .binding()
                    .sender_path_targets(TrafficClass::Latency, payload.len());
                assert_eq!(targets.len(), 1);
                assert_eq!(targets[0].observation.original_data_in_flight_bytes, 0);
                assert_eq!(self.commands_tx.pending_bytes(), 0);
                assert_eq!(self.commands_tx.writer_pending_bytes(), 0);
                let notice = recv_reliable_path_command(self.commands_rx.as_mut().unwrap())
                    .await
                    .expect("actual Native cadence wakes the existing parked notice");
                assert!(matches!(&notice, ReliablePathCommand::PreparedOriginal(_)));
                assert!(!self.drain_normal_command(notice).await.unwrap());
            }
            assert_eq!(
                udp_path_read_frame(
                    self.client_recv.as_mut().unwrap(),
                    self.context.codec_limits
                )
                .await
                .unwrap(),
                Frame::StreamData {
                    stream_id: self.stream_id,
                    offset: 0,
                    payload: payload.clone(),
                }
            );
        };
        tokio::pin!(metrics, service);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = &mut service => {}
                () = &mut metrics => panic!("Native metrics service ended before response completion"),
            }
        })
        .await
        .expect("unchanged response completion guard includes Native retries and peer read");
    }
}

#[tokio::test]
async fn server_quic_original_uses_the_claimed_class_after_open() {
    for (open, actual, priority) in [
        (TrafficClass::Latency, TrafficClass::Throughput, 0),
        (TrafficClass::Throughput, TrafficClass::Latency, 1),
    ] {
        let (mut fixture, _accepted) =
            ServerUdpTerminalWriterFixture::open_with_native_authority(StreamId(417), None, true)
                .await;
        fixture.drain_zero_credit_admission().await;
        let send = fixture.server_send.as_mut().unwrap();
        send.set_traffic_class(open).unwrap();
        assert_ne!(send.native_priority(), priority);
        let payload = Bytes::from_static(b"same connection, new work");
        let (owner, _stream) = fixture.publish_source(actual, payload.clone()).await;
        // Publication alone has not given any writer an original.
        assert_ne!(
            fixture.server_send.as_ref().unwrap().native_priority(),
            priority
        );
        fixture
            .commands_rx
            .as_mut()
            .unwrap()
            .writer_ready_boundary(fixture._path_registration.path_instance_id())
            .expect("live writer can offer a turn");
        fixture.finish_prepared_write(&owner, &payload).await;
        assert_eq!(
            fixture.server_send.as_ref().unwrap().native_priority(),
            priority
        );
        assert_eq!(owner.lock().send_stream.reinjection_bytes(), payload.len());
    }
}

#[tokio::test]
async fn client_quic_class_tracks_data_without_relabeling_feedback_or_its_peer() {
    let mut fixture = ServerUdpTerminalWriterFixture::open(StreamId(418)).await;
    let send = fixture.client_send.as_mut().unwrap();
    let peer = fixture.server_send.as_mut().unwrap();
    peer.set_traffic_class(TrafficClass::Latency).unwrap();
    send.set_traffic_class(TrafficClass::Latency).unwrap();
    let frame = Frame::StreamData {
        stream_id: fixture.stream_id,
        offset: 0,
        payload: Bytes::from_static(b"data"),
    };
    send.stage_original(&frame, TrafficClass::Throughput)
        .unwrap();
    assert_eq!(send.native_priority(), 0);
    send.stage_custody(&Frame::StreamMaxData {
        stream_id: fixture.stream_id,
        max_offset: 32,
    });
    assert_eq!(send.native_priority(), 0);
    assert_eq!(peer.native_priority(), 1);
    send.stage_original(&frame, TrafficClass::Latency).unwrap();
    assert_eq!(send.native_priority(), 1);
}

#[tokio::test]
async fn server_quic_prepared_latency_waits_for_deferred_probe_then_writes_prefix() {
    let stream_id = StreamId(406);
    let (mut fixture, _accepted_rx) =
        ServerUdpTerminalWriterFixture::open_with_native_authority(stream_id, None, true).await;
    fixture.drain_zero_credit_admission().await;
    let payload = Bytes::from_static(b"unclaimed latency response");
    let (owner, _stream) = fixture
        .publish_source(TrafficClass::Latency, payload.clone())
        .await;
    let instance = fixture._path_registration.path_instance_id();
    let ready = fixture
        .commands_rx
        .as_mut()
        .unwrap()
        .writer_ready_boundary(instance)
        .unwrap()
        .receipt();
    let notice = try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap())
        .expect("actual latency publisher uses the priority lane");
    assert!(matches!(&notice, ReliablePathCommand::PreparedOriginal(_)));
    assert_eq!(reliable_path_command_pending_bytes(&notice), 0);
    let probe = Frame::StreamRequalifyData {
        stream_id,
        probe_id: 24,
        offset: 8192,
        payload: Bytes::from(vec![0x5c; 256]),
    };
    let mut deferred: Option<Result<Frame, RuntimeError>> = Some(Ok(probe.clone()));
    let mut proofs = PathProofTracker::default();
    let continued = drain_one_server_udp_command_while_input_deferred(
        notice,
        fixture.commands_rx.as_mut().unwrap(),
        fixture.server_send.as_mut().unwrap(),
        &fixture.context,
        stream_id,
        &fixture._path_registration,
        &fixture.retirement,
        &mut proofs,
    )
    .await;
    {
        let state = owner.lock();
        assert_eq!(state.sender.data_bytes(), payload.len());
        assert_eq!(state.send_stream.next_offset(), 0);
        assert_eq!(state.send_stream.reinjection_bytes(), 0);
    }
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
    assert!(
        !ready.is_current(),
        "retained input occupies the actual writer"
    );
    assert!(matches!(&deferred, Some(Ok(frame)) if frame == &probe));
    assert!(
        matches!(continued, Ok(false)),
        "legal priority source must park, not terminate QUIC: {continued:?}"
    );
    assert!(
        try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap()).is_none(),
        "unchanged occupied boundary must not requeue the notice"
    );

    // Preserve the existing exact-ACK escape while this same input slot is full.
    let ack = Frame::StreamRequalifyAck {
        stream_id,
        probe_id: 23,
        offset: 4096,
        payload_bytes: 256,
    };
    fixture
        .commands_tx
        .try_enqueue_admitted_frame(ack.clone(), TrafficClass::Control)
        .unwrap();
    let command =
        try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap()).unwrap();
    assert!(
        !drain_one_server_udp_command_while_input_deferred(
            command,
            fixture.commands_rx.as_mut().unwrap(),
            fixture.server_send.as_mut().unwrap(),
            &fixture.context,
            stream_id,
            &fixture._path_registration,
            &fixture.retirement,
            &mut proofs,
        )
        .await
        .unwrap()
    );
    assert_eq!(
        udp_path_read_frame(
            fixture.client_recv.as_mut().unwrap(),
            fixture.context.codec_limits
        )
        .await
        .unwrap(),
        ack
    );
    assert!(matches!(deferred.take(), Some(Ok(frame)) if frame == probe));
    fixture
        .commands_rx
        .as_mut()
        .unwrap()
        .writer_ready_boundary(instance)
        .unwrap();
    let notice = try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap())
        .expect("actual Ready publication wakes the parked source");
    assert!(matches!(&notice, ReliablePathCommand::PreparedOriginal(_)));
    assert!(!fixture.drain_normal_command(notice).await.unwrap());
    fixture.finish_prepared_write(&owner, &payload).await;
    let state = owner.lock();
    assert_eq!(state.sender.data_bytes(), 0);
    assert_eq!(state.send_stream.next_offset(), payload.len() as u64);
    assert_eq!(state.send_stream.reinjection_bytes(), payload.len());
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn server_quic_prepared_latency_busy_preserves_idle_writer_epoch() {
    use futures::FutureExt;

    let stream_id = StreamId(407);
    let (mut fixture, _accepted_rx) =
        ServerUdpTerminalWriterFixture::open_with_native_authority(stream_id, None, true).await;
    fixture.drain_zero_credit_admission().await;
    let payload = Bytes::from_static(b"response after Product unlock");
    let (owner, _stream) = fixture
        .publish_source(TrafficClass::Latency, payload.clone())
        .await;
    let instance = fixture._path_registration.path_instance_id();
    let ready = fixture
        .commands_rx
        .as_mut()
        .unwrap()
        .writer_ready_boundary(instance)
        .unwrap()
        .receipt();
    let command =
        try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap()).unwrap();
    assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
    let state = owner.lock();
    // Poll only the real metadata drain. Busy must return without an await or
    // I/O while Product is owned; this is not a wall-clock scheduling assertion.
    assert!(matches!(
        fixture.drain_normal_command(command).now_or_never(),
        Some(Ok(false))
    ));
    assert!(
        ready.is_current(),
        "metadata refusal is not writer occupancy"
    );
    assert_eq!(state.sender.data_bytes(), payload.len());
    assert_eq!(state.send_stream.next_offset(), 0);
    assert_eq!(state.send_stream.reinjection_bytes(), 0);
    assert!(
        try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap()).is_none()
    );
    drop(state);
    let notice = try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap())
        .expect("Product unlock wakes the parked wait and requeues the same weak notice");
    assert!(ready.is_current());
    assert!(!fixture.drain_normal_command(notice).await.unwrap());
    fixture.finish_prepared_write(&owner, &payload).await;
    assert!(
        !ready.is_current(),
        "actual claim/write consumes the idle epoch"
    );
    let state = owner.lock();
    assert_eq!(state.sender.data_bytes(), 0);
    assert_eq!(state.send_stream.next_offset(), payload.len() as u64);
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn server_quic_drains_exact_ack_without_consuming_deferred_probe_slot() {
    let stream_id = StreamId(405);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    let ack = Frame::StreamRequalifyAck {
        stream_id,
        probe_id: 23,
        offset: 4096,
        payload_bytes: 256,
    };
    fixture
        .commands_tx
        .try_enqueue_admitted_frame(ack.clone(), TrafficClass::Control)
        .expect("queue exact requalification ACK");
    let initial_grant = recv_reliable_path_command(
        fixture
            .commands_rx
            .as_mut()
            .expect("server QUIC command receivers"),
    )
    .await
    .expect("dequeue pre-admission receive grant");
    let deferred_input: Option<Result<Frame, RuntimeError>> =
        Some(Ok(Frame::StreamRequalifyData {
            stream_id,
            probe_id: 24,
            offset: 8192,
            payload: Bytes::from(vec![0x5c; 256]),
        }));
    let mut path_proofs = PathProofTracker::default();

    assert!(
        !drain_one_server_udp_command_while_input_deferred(
            initial_grant,
            fixture
                .commands_rx
                .as_mut()
                .expect("server QUIC command receivers"),
            fixture.server_send.as_mut().expect("server QUIC sender"),
            &fixture.context,
            stream_id,
            &fixture._path_registration,
            &fixture.retirement,
            &mut path_proofs,
        )
        .await
        .expect("drain receive grant while probe is retained")
    );
    assert_eq!(
        udp_path_read_frame(
            fixture.client_recv.as_mut().expect("client QUIC receiver"),
            fixture.context.codec_limits,
        )
        .await
        .expect("read pre-admission receive grant"),
        Frame::StreamMaxData {
            stream_id,
            max_offset: 0,
        }
    );
    let ack_command = recv_reliable_path_command(
        fixture
            .commands_rx
            .as_mut()
            .expect("server QUIC command receivers"),
    )
    .await
    .expect("dequeue exact ACK command");
    assert!(
        !drain_one_server_udp_command_while_input_deferred(
            ack_command,
            fixture
                .commands_rx
                .as_mut()
                .expect("server QUIC command receivers"),
            fixture.server_send.as_mut().expect("server QUIC sender"),
            &fixture.context,
            stream_id,
            &fixture._path_registration,
            &fixture.retirement,
            &mut path_proofs,
        )
        .await
        .expect("drain exact ACK while probe is retained")
    );
    assert!(matches!(
        deferred_input,
        Some(Ok(Frame::StreamRequalifyData { probe_id: 24, .. }))
    ));
    assert_eq!(
        udp_path_read_frame(
            fixture.client_recv.as_mut().expect("client QUIC receiver"),
            fixture.context.codec_limits,
        )
        .await
        .expect("read exact requalification ACK"),
        ack
    );
}

#[tokio::test]
async fn server_quic_live_attachment_requalifies_without_replacement() {
    let mut awaiting_stage = "opening local QUIC fixture";
    let mut actor_tasks = tokio::task::JoinSet::new();
    let completion = tokio::time::timeout(Duration::from_secs(1), async {
        let stream_id = StreamId(415);
        let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
        awaiting_stage = "draining initial zero-credit admission";
        fixture.drain_zero_credit_admission().await;
        let binding = match &fixture.accepted.stream().output {
            ReliablePathStreamOutput::Switchable(binding) => binding.clone(),
            _ => panic!("expected switchable server response output"),
        };
        let initial = binding
            .sender_path_targets(TrafficClass::Throughput, 64)
            .into_iter()
            .find(|target| target.observation.key.underlay == UnderlayProtocol::Udp)
            .expect("live QUIC response attachment")
            .observation;
        let identity = ServerReinjectionOutputIdentity {
            key: initial.key,
            incarnation: initial.incarnation,
        };
        assert_eq!(
            initial.path_instance_id,
            fixture._path_registration.path_instance_id()
        );
        assert!(!binding.output_is_stale(identity), "starts Qualified");
        let connection_owner = fixture._server_connection.write_activity_notify();

        let (alternate, alternate_rx) = reliable_path_command_channels(8);
        let _ = binding.attach(
            UnderlayProtocol::Tcp,
            PathId(1),
            alternate,
            TrafficClass::Throughput,
        );
        let mut send_stream = ReliableSendStream::new(stream_id, fixture.context.mux_limits);
        let old = send_stream
            .send_data(Bytes::from_static(b"qualified-before-stale"))
            .expect("prepare old original data");
        binding.record_original_flight(initial.key, &old);
        assert!(binding.mark_output_stale(identity, TrafficClass::Throughput));
        assert!(binding.output_is_stale(identity), "becomes Stale");
        drop(alternate_rx);
        assert_eq!(
            binding
                .try_enqueue_response_requalification_probe(
                    &send_stream,
                    TrafficClass::Throughput,
                    64,
                )
                .expect("queue response probe")
                .published_payload_bytes(),
            Some(22),
        );
        assert!(
            binding.response_requalification_deadline().is_some(),
            "becomes Requalifying"
        );

        let mut product_stream = fixture.accepted.take_stream();
        actor_tasks.spawn(run_server_udp_reliable_stream_loop(
            fixture.server_send.take().expect("server QUIC sender"),
            fixture.server_recv.take().expect("server QUIC receiver"),
            ServerUdpReliableStreamLoop {
                accept_existing: false,
                send_stopped: None,
                context: fixture.context.clone(),
                session_id: fixture.session_id,
                path_id: fixture.path_id,
                path_registration: fixture._path_registration.clone(),
                retirement: fixture.retirement.clone(),
                stream_id,
                target: fixture.target.clone(),
                commands_tx: fixture.commands_tx.clone(),
                commands_rx: fixture.commands_rx.take().expect("server QUIC commands"),
                path_proofs: PathProofTracker::default(),
            },
        ));
        let client_recv = fixture.client_recv.as_mut().expect("client QUIC receiver");
        awaiting_stage = "reading the queued response requalification probe";
        let (probe_id, offset, payload_bytes) = loop {
            let frame = udp_path_read_frame(client_recv, fixture.context.codec_limits)
                .await
                .expect("read response probe");
            if let Frame::StreamRequalifyData {
                probe_id,
                offset,
                payload,
                ..
            } = frame
            {
                assert_eq!(payload, Bytes::from_static(b"qualified-before-stale"));
                break (probe_id, offset, payload.len() as u32);
            }
        };
        let client_send = fixture.client_send.as_mut().expect("client QUIC sender");
        awaiting_stage = "writing the exact response-probe ACK";
        udp_path_write_frame(
            client_send,
            &Frame::StreamRequalifyAck {
                stream_id,
                probe_id,
                offset,
                payload_bytes,
            },
            fixture.context.codec_limits,
        )
        .await
        .expect("return exact response probe ACK");
        awaiting_stage = "waiting for the probe ACK to advance the attachment";
        while binding.response_requalification_deadline().is_some() {
            tokio::task::yield_now().await;
        }
        assert!(
            !binding.output_is_stale(identity),
            "Acquiring admits fresh original data"
        );
        let old_range = OffsetRange::new(0, payload_bytes as u64).expect("old range");
        assert!(
            binding
                .release_normalized_acked_ranges(&[old_range])
                .path_progress_outputs
                .is_empty()
        );

        let fresh = send_stream
            .send_data(Bytes::from_static(b"fresh-after-probe"))
            .expect("prepare fresh original data");
        let Frame::StreamData {
            offset,
            ref payload,
            ..
        } = fresh
        else {
            panic!("expected STREAM_DATA");
        };
        let fresh_range =
            OffsetRange::new(offset, offset + payload.len() as u64).expect("fresh range");
        binding.record_original_flight(initial.key, &fresh);
        awaiting_stage = "queueing fresh OriginalData on the same attachment";
        fixture
            .commands_tx
            .send_stream_ordered_frame(fresh.clone(), TrafficClass::Throughput)
            .await
            .expect("send fresh data on same attachment");
        awaiting_stage = "reading fresh OriginalData from the same QUIC attachment";
        while udp_path_read_frame(client_recv, fixture.context.codec_limits)
            .await
            .expect("read fresh data")
            != fresh
        {}
        awaiting_stage = "writing the fresh OriginalData ACK";
        udp_path_write_frame(
            client_send,
            &Frame::StreamAck {
                stream_id,
                scope_start: None,
                ranges: vec![fresh_range],
            },
            fixture.context.codec_limits,
        )
        .await
        .expect("return fresh ACK");
        awaiting_stage = "routing the fresh ACK into Product state";
        let Frame::StreamAck { ranges, .. } =
            product_stream.recv_frame().await.expect("route fresh ACK")
        else {
            panic!("expected routed fresh STREAM_ACK");
        };
        assert_eq!(
            binding
                .release_normalized_acked_ranges(&ranges)
                .path_progress_outputs
                .as_slice(),
            &[identity]
        );
        awaiting_stage = "verifying the original carrier and connection identity";
        assert!(!binding.output_is_stale(identity), "restores Qualified");
        let final_state = binding
            .sender_path_targets(TrafficClass::Throughput, 64)
            .into_iter()
            .find(|target| target.observation.key == identity.key)
            .expect("same live QUIC attachment")
            .observation;
        assert_eq!(final_state.path_instance_id, initial.path_instance_id);
        assert_eq!(final_state.incarnation, initial.incarnation);
        assert!(Arc::ptr_eq(
            &connection_owner,
            &fixture._server_connection.write_activity_notify()
        ));
        assert!(!fixture._server_connection.is_closed());
        awaiting_stage = "stopping the server QUIC writer actor";
        actor_tasks.abort_all();
        while actor_tasks.join_next().await.is_some() {}
    })
    .await;

    if completion.is_err() {
        actor_tasks.abort_all();
        while actor_tasks.join_next().await.is_some() {}
    }
    completion.unwrap_or_else(|_| {
        panic!("live same-carrier test exceeded one second while awaiting {awaiting_stage}");
    });
}

#[tokio::test]
async fn reliable_output_guard_detaches_on_abnormal_stream_exit() {
    let (registry, mut accepted_rx) =
        ServerReliableStreamRegistry::new_accepting(ResourceLimits::default().max_streams);
    let streams = registry.path_port();
    let session_id = SessionId(201);
    let stream_id = StreamId(301);
    let path_id = PathId(0);
    let path_registration = streams.register_test_carrier_path(
        session_id,
        UnderlayProtocol::Udp,
        path_id,
        ServerLocalPathProperties::default(),
    );
    let target = TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80)));
    let (commands, _receivers) = reliable_path_command_channels(8);
    let outcome = streams
        .open_or_attach(ServerStreamOpenRequest {
            session_id,
            stream_id,
            target,
            initial_demand: StreamDemandHint::Throughput,
            return_plan: Default::default(),
            attachment: ServerStreamPathAttachment {
                path_registration: path_registration.clone(),
                commands,
                max_frame_payload_bytes: udp_path_max_stream_payload_bytes(
                    CodecLimits::default(),
                    MuxLimits::default(),
                ),
            },
            mux_limits: MuxLimits::default(),
        })
        .await
        .expect("open UDP response stream");
    assert_eq!(
        outcome,
        ServerStreamOpenOutcome::New(TrafficClass::Throughput)
    );
    let mut accepted = accepted_rx
        .recv()
        .await
        .expect("receive accepted UDP response stream");
    let ReliablePathStreamOutput::Switchable(binding) = &accepted.stream().output else {
        panic!("expected switchable response output");
    };
    let binding = binding.clone();
    assert_eq!(
        binding
            .sender_path_targets(TrafficClass::Throughput, MAX_RELIABLE_SERVICE_QUANTUM_BYTES)
            .len(),
        1
    );

    drop(ServerUdpReliableOutputDetachGuard {
        retirement: ServerUdpOutputRetirement::new(streams, path_registration, stream_id),
    });

    let mut stream = accepted.take_stream();
    assert!(
        tokio::time::timeout(Duration::from_millis(25), stream.recv_frame())
            .await
            .is_err(),
        "detach lifecycle should apply before waiting for the next product frame"
    );

    assert!(
        binding
            .sender_path_targets(TrafficClass::Throughput, MAX_RELIABLE_SERVICE_QUANTUM_BYTES)
            .is_empty(),
        "every server QUIC stream exit must detach its response output"
    );
}

#[tokio::test]
async fn server_quic_terminal_writer_flushes_reset_then_detaches_and_finishes_stream() {
    let stream_id = StreamId(402);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.drain_zero_credit_admission().await;
    assert_eq!(fixture.attached_output_count(), 1);
    fixture
        .commands_tx
        .send_stream_ordered_reset_and_close(
            stream_id,
            ResetReason::Refused,
            TrafficClass::Throughput,
        )
        .await
        .expect("queue server QUIC terminal command");
    let command = recv_reliable_path_command(
        fixture
            .commands_rx
            .as_mut()
            .expect("server QUIC command receivers"),
    )
    .await
    .expect("dequeue server QUIC terminal command");
    let mut pending_frames = Vec::new();
    let mut path_proofs = PathProofTracker::default();
    let (_carrier_frames_tx, mut carrier_frames) = mpsc::channel(1);
    let mut deferred_input = None;

    let should_close = drain_server_udp_reliable_commands(
        command,
        fixture
            .commands_rx
            .as_mut()
            .expect("server QUIC command receivers"),
        fixture.server_send.as_mut().expect("server QUIC sender"),
        &fixture.context,
        fixture.stream_id,
        fixture.path_id,
        &fixture._path_registration,
        &fixture.retirement,
        &mut pending_frames,
        &mut path_proofs,
        &mut carrier_frames,
        &mut deferred_input,
    )
    .await
    .expect("write server QUIC terminal command");

    assert!(
        should_close,
        "a matching terminal command finishes its stream"
    );
    assert!(pending_frames.is_empty());
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(5),
            udp_path_read_frame(
                fixture.client_recv.as_mut().expect("client QUIC receiver"),
                fixture.context.codec_limits,
            ),
        )
        .await
        .expect("server QUIC reset timeout")
        .expect("read server QUIC terminal reset"),
        Frame::StreamReset {
            stream_id,
            reason: ResetReason::Refused,
        }
    );
    let ReliablePathStreamOutput::Switchable(binding) = &fixture.accepted.stream().output else {
        panic!("expected switchable server response output");
    };
    let binding = binding.clone();
    let mut product_stream = fixture.accepted.take_stream();
    assert!(
        tokio::time::timeout(Duration::from_millis(25), product_stream.recv_frame())
            .await
            .is_err(),
        "terminal detach should apply before waiting for another product frame"
    );
    assert_eq!(
        binding
            .sender_path_targets(TrafficClass::Throughput, MAX_RELIABLE_SERVICE_QUANTUM_BYTES)
            .len(),
        0,
        "the matching terminal writer detaches its exact response output"
    );
    assert!(
        tokio::time::timeout(
            Duration::from_secs(5),
            udp_path_read_frame(
                fixture.client_recv.as_mut().expect("client QUIC receiver"),
                fixture.context.codec_limits,
            ),
        )
        .await
        .expect("server QUIC finish timeout")
        .is_err(),
        "the matching terminal writer finishes the QUIC stream after its reset"
    );
}

#[tokio::test]
async fn server_quic_mismatched_terminal_releases_debt_and_guard_fails_closed() {
    let stream_id = StreamId(403);
    let mismatched_stream_id = StreamId(404);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.drain_zero_credit_admission().await;
    fixture
        .commands_tx
        .send_stream_ordered_reset_and_close(
            mismatched_stream_id,
            ResetReason::Refused,
            TrafficClass::Throughput,
        )
        .await
        .expect("queue mismatched server QUIC terminal command");
    let command = recv_reliable_path_command(
        fixture
            .commands_rx
            .as_mut()
            .expect("server QUIC command receivers"),
    )
    .await
    .expect("dequeue mismatched server QUIC terminal command");
    let command_debt = reliable_path_command_pending_bytes(&command) as u64;
    assert_eq!(fixture.commands_tx.pending_bytes(), command_debt);
    let output_guard = ServerUdpReliableOutputDetachGuard {
        retirement: fixture.retirement.clone(),
    };
    let mut server_send = fixture.server_send.take().expect("server QUIC sender");
    let mut pending_frames = Vec::new();
    let mut path_proofs = PathProofTracker::default();
    let (_carrier_frames_tx, mut carrier_frames) = mpsc::channel(1);
    let mut deferred_input = None;

    let error = drain_server_udp_reliable_commands(
        command,
        fixture
            .commands_rx
            .as_mut()
            .expect("server QUIC command receivers"),
        &mut server_send,
        &fixture.context,
        fixture.stream_id,
        fixture.path_id,
        &fixture._path_registration,
        &fixture.retirement,
        &mut pending_frames,
        &mut path_proofs,
        &mut carrier_frames,
        &mut deferred_input,
    )
    .await
    .expect_err("a stream-local QUIC writer must reject another stream's terminal command");

    assert!(matches!(
        error,
        RuntimeError::Protocol("server QUIC terminal command stream does not match writer")
    ));
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert!(pending_frames.is_empty());
    let ReliablePathStreamOutput::Switchable(binding) = &fixture.accepted.stream().output else {
        panic!("expected switchable server response output");
    };
    let binding = binding.clone();
    drop(output_guard);
    drop(server_send);
    let mut product_stream = fixture.accepted.take_stream();
    assert!(
        tokio::time::timeout(Duration::from_millis(25), product_stream.recv_frame())
            .await
            .is_err(),
        "guard detach should apply before waiting for another product frame"
    );
    assert_eq!(
        binding
            .sender_path_targets(TrafficClass::Throughput, MAX_RELIABLE_SERVICE_QUANTUM_BYTES)
            .len(),
        0,
        "the enclosing stream guard detaches the actual attachment on writer failure"
    );
    assert!(
        tokio::time::timeout(
            Duration::from_secs(5),
            udp_path_read_frame(
                fixture.client_recv.as_mut().expect("client QUIC receiver"),
                fixture.context.codec_limits,
            ),
        )
        .await
        .expect("failed server QUIC stream close timeout")
        .is_err(),
        "dropping the failed stream-local writer must fail the QUIC stream closed"
    );
}

/// Establishes the exact direction ordering with Native's termination wake,
/// rather than a sleep or a fabricated writer error. The caller deliberately
/// leaves server request decoding unpolled until response STOP is observed.
async fn stopped_response_with_decoded_request_reset(
    stream_id: StreamId,
) -> (ServerUdpTerminalWriterFixture, Frame) {
    use crate::runtime::path::native_commitment::NativeCommitmentError;

    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.drain_zero_credit_admission().await;
    let limits = fixture.context.codec_limits;
    assert_eq!(
        udp_path_read_frame(fixture.server_recv.as_mut().unwrap(), limits)
            .await
            .unwrap(),
        Frame::Ping { nonce: 1 },
    );
    let commitment = fixture
        .server_send
        .as_mut()
        .unwrap()
        .bind_native_commitment()
        .unwrap();
    let view = commitment.capture().unwrap();
    let stopped = view.wait_until_terminated();
    let reset = Frame::StreamReset {
        stream_id,
        reason: ResetReason::RemoteClosed,
    };
    udp_path_write_frame(fixture.client_send.as_mut().unwrap(), &reset, limits)
        .await
        .unwrap();
    udp_path_finish_stream(fixture.client_send.as_mut().unwrap())
        .await
        .unwrap();
    drop(fixture.client_recv.take());

    assert_eq!(
        stopped.await,
        NativeCommitmentError::Native(quinn::SendStreamObservationError::Stopped(
            quinn::VarInt::from_u32(0),
        )),
    );
    // STOP is a fact about the opposite native direction. Decode the real H3
    // record only after that fact, while preserving the client send half.
    let decoded = udp_path_read_frame(fixture.server_recv.as_mut().unwrap(), limits)
        .await
        .expect("response STOP must not invalidate the request receive direction");
    assert_eq!(decoded, reset);
    (fixture, decoded)
}

#[tokio::test]
async fn server_quic_response_stop_preserves_unread_request_reset() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut fixture, decoded) =
            stopped_response_with_decoded_request_reset(StreamId(419)).await;
        fixture
            .context
            .reliable_streams
            .route_frame(
                &fixture._path_registration,
                fixture.stream_id,
                decoded.clone(),
            )
            .await
            .unwrap();
        let mut product = fixture.accepted.take_stream();
        assert_eq!(product.recv_frame().await.unwrap(), decoded);
    })
    .await
    .expect("existing QUIC fixture lifetime bound");
}

fn assert_stopped_before_commitment(error: RuntimeError) {
    assert!(
        matches!(
            &error,
            RuntimeError::QuicCarrier(crate::transport::quic::QuicCarrierError::Write(
                quinn::WriteError::Stopped(code)
            )) if code.into_inner() == 0
        ),
        "preserve the actual pre-bind Native STOP error: {error:?}",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_quic_stopped_native_actor_routes_unread_reset_before_returning() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let stream_id = StreamId(423);
        let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
        fixture.drain_zero_credit_admission().await;
        let reset = Frame::StreamReset {
            stream_id,
            reason: ResetReason::RemoteClosed,
        };
        fixture
            .stop_response_with_unread_request(Some(reset.clone()))
            .await;
        let mut product = fixture.accepted.take_stream();
        let ReliablePathStreamOutput::Switchable(binding) = &product.output else {
            panic!("server Product output");
        };
        let binding = binding.clone();
        let actor = fixture.spawn_native_stream_loop();
        assert_eq!(
            product.recv_frame().await.unwrap(),
            reset,
            "the whole Native actor must route the already sent request Reset",
        );
        assert_stopped_before_commitment(actor.await.unwrap().unwrap_err());
        assert!(
            binding
                .sender_path_targets(TrafficClass::Throughput, 1)
                .is_empty(),
        );
        assert!(fixture.commands_tx.is_closed());
        assert_eq!(fixture.commands_tx.pending_bytes(), 0);
        assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
        assert!(!fixture._server_connection.is_closed());
        assert!(!fixture._client_connection.is_closed());
    })
    .await
    .expect("existing QUIC fixture lifetime bound");
}

#[tokio::test]
async fn server_quic_stopped_native_actor_releases_output_before_product_input_closes() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let stream_id = StreamId(424);
        let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
        fixture.drain_zero_credit_admission().await;
        fixture.stop_response_with_unread_request(None).await;
        fixture
            .commands_tx
            .send_stream_ordered_frame(
                Frame::StreamData {
                    stream_id,
                    offset: 0,
                    payload: Bytes::from_static(b"queued response must not outlive failed output"),
                },
                TrafficClass::Throughput,
            )
            .await
            .unwrap();
        assert!(fixture.commands_tx.pending_bytes() > 0);
        let mut product = fixture.accepted.take_stream();
        let ReliablePathStreamOutput::Switchable(binding) = &product.output else {
            panic!("server Product output");
        };
        let binding = binding.clone();
        let terminal = fixture.commands_tx.terminal_signal();
        let actor = fixture.spawn_native_stream_loop();
        terminal.wait().await;
        assert!(fixture.commands_tx.is_closed());
        assert_eq!(fixture.commands_tx.pending_bytes(), 0);
        assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
        assert!(
            binding
                .sender_path_targets(TrafficClass::Throughput, 1)
                .is_empty(),
            "failed response placement must be withdrawn while request input stays open",
        );
        let ack = Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: Vec::new(),
        };
        udp_path_write_frame(
            fixture.client_send.as_mut().unwrap(),
            &ack,
            fixture.context.codec_limits,
        )
        .await
        .unwrap();
        assert_eq!(product.recv_frame().await.unwrap(), ack);
        assert!(
            !actor.is_finished(),
            "a real request ACK reaches Product after failed output withdrawal",
        );
        // No request Reset, FIN, detach, or connection close releases this
        // actor. The captured Product receiver lifetime is the terminating event.
        drop(product);
        assert_stopped_before_commitment(actor.await.unwrap().unwrap_err());
        assert!(!fixture._server_connection.is_closed());
        assert!(!fixture._client_connection.is_closed());
    })
    .await
    .expect("existing QUIC fixture lifetime bound");
}

#[tokio::test]
async fn server_quic_stopped_receive_tail_preserves_same_carrier_replacement() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let stream_id = StreamId(425);
        let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
        fixture.drain_zero_credit_admission().await;
        let mut product = fixture.accepted.take_stream();
        let ReliablePathStreamOutput::Switchable(binding) = &product.output else {
            panic!("server Product output");
        };
        let binding = binding.clone();
        let old_output = binding.sender_path_targets(TrafficClass::Throughput, 1)[0].observation;
        fixture.stop_response_with_unread_request(None).await;
        let terminal = fixture.commands_tx.terminal_signal();
        let old_actor = fixture.spawn_native_stream_loop();
        terminal.wait().await;
        // The ordinary Product receive path applies lifecycle boundaries;
        // try_recv_frame intentionally leaves PathDetached pending. A real
        // request ACK routed after writer retirement proves that recv_frame
        // consumed the old detach before a same-carrier successor is admitted.
        let ack = Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: Vec::new(),
        };
        udp_path_write_frame(
            fixture.client_send.as_mut().unwrap(),
            &ack,
            fixture.context.codec_limits,
        )
        .await
        .unwrap();
        assert_eq!(product.recv_frame().await.unwrap(), ack);
        assert!(
            binding
                .sender_path_targets(TrafficClass::Throughput, 1)
                .is_empty()
        );
        let (mut replacement_send, mut replacement_recv) =
            fixture._client_connection.open_bi().await.unwrap();
        udp_path_write_frame(
            &mut replacement_send,
            &Frame::OpenStream {
                stream_id,
                target: fixture.target.clone(),
                demand: StreamDemandHint::Throughput,
                return_plan: StreamReturnPlan {
                    phase: StreamAttachmentPhase::Ordinary,
                    ..Default::default()
                },
            },
            fixture.context.codec_limits,
        )
        .await
        .unwrap();
        let (send, recv) = fixture._server_connection.accept_bi().await.unwrap();
        let domain = fixture
            .context
            .reliable_streams
            .session_execution_domain(fixture.session_id)
            .unwrap();
        let replacement_actor = tokio::spawn(domain.wrap(handle_server_udp_bidi_stream(
            send,
            recv,
            fixture.context.clone(),
            fixture.session_id,
            fixture.path_id,
            fixture._path_registration.clone(),
        )));
        assert_eq!(
            udp_path_read_frame(&mut replacement_recv, fixture.context.codec_limits)
                .await
                .unwrap(),
            Frame::StreamMaxData {
                stream_id,
                max_offset: 0
            },
        );
        let replacement = binding.sender_path_targets(TrafficClass::Throughput, 1)[0].observation;
        assert_eq!(replacement.path_instance_id, old_output.path_instance_id);
        assert_ne!(replacement.incarnation, old_output.incarnation);
        assert!(!old_actor.is_finished());
        udp_path_write_frame(
            fixture.client_send.as_mut().unwrap(),
            &Frame::StreamDetach { stream_id },
            fixture.context.codec_limits,
        )
        .await
        .unwrap();
        assert_stopped_before_commitment(old_actor.await.unwrap().unwrap_err());
        let remaining = binding.sender_path_targets(TrafficClass::Throughput, 1);
        assert_eq!(
            remaining.len(),
            1,
            "old tail guard cannot retire the replacement"
        );
        assert_eq!(
            remaining[0].observation.incarnation,
            replacement.incarnation
        );
        udp_path_write_frame(
            &mut replacement_send,
            &Frame::Ping { nonce: 425 },
            fixture.context.codec_limits,
        )
        .await
        .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut replacement_recv, fixture.context.codec_limits)
                .await
                .unwrap(),
            Frame::Pong { nonce: 425 },
            "the actual replacement writer still responds after old-tail destruction",
        );
        assert!(!fixture._server_connection.is_closed());
        assert!(!fixture._client_connection.is_closed());
        replacement_actor.abort();
        assert!(replacement_actor.await.unwrap_err().is_cancelled());
    })
    .await
    .expect("existing QUIC fixture lifetime bound");
}

#[tokio::test]
async fn client_quic_closed_product_recipient_preserves_ordered_terminal_writer() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let stream_id = StreamId(406);
        let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
        let mut server_send = fixture.server_send.take().expect("server sender");
        let mut server_recv = fixture.server_recv.take().expect("server receiver");
        let (commands_tx, commands_rx) = reliable_path_command_channels(8);
        let (frames_tx, frames_rx) = mpsc::channel(1);
        let state = ClientPathState::new(ClientPathHealth::new(
            Vec::new(),
            vec![ClientPathHealthRecord::default()],
        ));
        let limits = fixture.context.codec_limits;
        drop(frames_rx);
        let actor = tokio::spawn(run_client_udp_stream(
            fixture.client_send.take().expect("client sender"),
            fixture.client_recv.take().expect("client receiver"),
            stream_id,
            0,
            PathId(0),
            next_carrier_path_instance_id(),
            limits,
            fixture.context.mux_limits,
            8,
            state,
            commands_rx,
            frames_tx,
            None,
        ));
        assert_eq!(
            udp_path_read_frame(&mut server_recv, limits).await.unwrap(),
            Frame::Ping { nonce: 1 }
        );
        udp_path_write_frame(
            &mut server_send,
            &Frame::StreamAck {
                stream_id,
                scope_start: None,
                ranges: Vec::new(),
            },
            limits,
        )
        .await
        .unwrap();
        // Same-native-stream ordering makes Pong proof that the late ACK was
        // processed after Product retirement without cancelling the writer.
        udp_path_write_frame(&mut server_send, &Frame::Ping { nonce: 406 }, limits)
            .await
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut server_recv, limits)
                .await
                .expect("retired Product input must preserve the independent writer"),
            Frame::Pong { nonce: 406 }
        );
        let terminal = [
            Frame::StreamFin {
                stream_id,
                final_offset: 0,
            },
            Frame::StreamDetach { stream_id },
        ];
        for frame in &terminal {
            commands_tx
                .send_stream_ordered_frame(frame.clone(), TrafficClass::Throughput)
                .await
                .unwrap();
        }
        commands_tx
            .send_stream_ordered_close(stream_id, TrafficClass::Throughput)
            .await
            .unwrap();
        for frame in terminal {
            assert_eq!(
                udp_path_read_frame(&mut server_recv, limits).await.unwrap(),
                frame
            );
        }
        actor.await.unwrap();
        assert!(!fixture._client_connection.is_closed());
    })
    .await
    .expect("retired input and ordered terminal writer must complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_quic_native_writer_delivers_reset_after_product_output_drop() {
    use std::sync::atomic::{AtomicBool, Ordering};

    // This is a lifecycle failure guard, shared with neighboring H3 tests,
    // rather than a new timeout in Product or transport behavior.
    tokio::time::timeout(Duration::from_secs(5), async {
        let stream_id = StreamId(440);
        let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
        let mut server_recv = fixture.server_recv.take().expect("server receiver");
        let client_send = fixture.client_send.take().expect("client sender");
        let client_recv = fixture.client_recv.take().expect("client receiver");
        let limits = fixture.context.codec_limits;
        let mux_limits = fixture.context.mux_limits;
        assert_eq!(
            udp_path_read_frame(&mut server_recv, limits)
                .await
                .expect("read fixture's native opening frame"),
            Frame::Ping { nonce: 1 }
        );

        let state = ClientPathState::new(ClientPathHealth::new(
            Vec::new(),
            vec![ClientPathHealthRecord::default()],
        ));
        let domain = state.execution_domain();
        fixture
            ._client_connection
            .bind_execution_domain(domain.clone())
            .expect("bind actual Native driver before publishing its source");
        let (commands, receivers) = reliable_path_command_channels(8);
        let (frames_tx, frames_rx) = mpsc::channel(1);
        let output =
            ReliablePathStreamOutput::fixed(UnderlayProtocol::Udp, PathId(0), commands, mux_limits);
        let started = Arc::new(AtomicBool::new(false));
        let observed_started = started.clone();
        let registration = client_send.native_source_registration();

        // Registering the actual actor, accepting the terminal command, and
        // releasing Product input/output handles share one domain-owned poll.
        // Native therefore cannot turn mere queue acceptance into an earlier
        // transmission before this cancellation boundary has been exercised.
        #[allow(
            clippy::async_yields_async,
            reason = "transfer the owning Native handle out of the cancellation-boundary poll before awaiting it"
        )]
        let driven = domain
            .wrap(async move {
                let driven = registration
                    .register(async move {
                        observed_started.store(true, Ordering::SeqCst);
                        run_client_udp_stream(
                            client_send,
                            client_recv,
                            stream_id,
                            0,
                            PathId(0),
                            next_carrier_path_instance_id(),
                            limits,
                            mux_limits,
                            8,
                            state,
                            receivers,
                            frames_tx,
                            None,
                        )
                        .await;
                    })
                    .expect("register the real client writer with Native");
                // reset_all uses this same fixed-output API. It returns on
                // queue acceptance; the writer owns subsequent native I/O.
                output
                    .reset_and_close_stream(stream_id, ResetReason::RemoteClosed)
                    .await;
                drop(output);
                drop(frames_rx);
                assert!(
                    !started.load(Ordering::SeqCst),
                    "the test must release Product before the writer first polls"
                );
                driven
            })
            .await;
        let actor = tokio::spawn(domain.wrap(async move {
            driven
                .await
                .expect("native writer remains owned until reset completion");
        }));

        assert_eq!(
            udp_path_read_frame(&mut server_recv, limits)
                .await
                .expect("peer must decode the reset after Product/output drop"),
            Frame::StreamReset {
                stream_id,
                reason: ResetReason::RemoteClosed,
            }
        );
        let terminal = udp_path_read_frame(&mut server_recv, limits)
            .await
            .expect_err("the request direction must finish after its logical reset");
        assert!(
            super::super::io::udp_path_input_finished(&terminal),
            "reset must precede clean native EOF, got {terminal:?}"
        );
        actor.await.expect("client writer supervisor must finish");
        assert!(!fixture._client_connection.is_closed());
        assert!(!fixture._server_connection.is_closed());
    })
    .await
    .expect("queued reset must reach the native peer without retaining Product");
}

#[tokio::test]
async fn client_quic_terminal_input_keeps_feedback_writer_until_owner_close() {
    let stream_id = StreamId(405);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    let client_send = fixture.client_send.take().expect("client QUIC sender");
    let client_recv = fixture.client_recv.take().expect("client QUIC receiver");
    let mut server_send = fixture.server_send.take().expect("server QUIC sender");
    let mut server_recv = fixture.server_recv.take().expect("server QUIC receiver");
    let (commands_tx, commands_rx) = reliable_path_command_channels(8);
    let (frames_tx, mut frames_rx) = mpsc::channel(8);
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let codec_limits = fixture.context.codec_limits;
    let mux_limits = fixture.context.mux_limits;
    let actor = tokio::spawn(run_client_udp_stream(
        client_send,
        client_recv,
        stream_id,
        0,
        PathId(0),
        next_carrier_path_instance_id(),
        codec_limits,
        mux_limits,
        8,
        state,
        commands_rx,
        frames_tx,
        None,
    ));

    assert_eq!(
        udp_path_read_frame(&mut server_recv, codec_limits)
            .await
            .expect("read client opener"),
        Frame::Ping { nonce: 1 },
    );
    udp_path_write_frame(
        &mut server_send,
        &Frame::StreamFin {
            stream_id,
            final_offset: 0,
        },
        codec_limits,
    )
    .await
    .expect("write terminal product FIN");
    udp_path_finish_stream(&mut server_send)
        .await
        .expect("finish server send half");
    assert!(matches!(
        frames_rx.recv().await,
        Some(Ok(Frame::StreamFin {
            stream_id: received_stream_id,
            final_offset: 0,
        })) if received_stream_id == stream_id
    ));

    tokio::time::sleep(Duration::from_millis(50)).await;
    commands_tx
        .send_control(ReliablePathCommand::SendFrame(Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: Vec::new(),
        }))
        .await
        .expect("client writer remains after peer send-half finish");
    assert!(matches!(
        udp_path_read_frame(&mut server_recv, codec_limits).await,
        Ok(Frame::StreamAck {
            stream_id: ack_stream_id,
            scope_start: None,
            ..
        }) if ack_stream_id == stream_id
    ));
    commands_tx
        .send_stream_ordered_close(stream_id, TrafficClass::Throughput)
        .await
        .expect("close retained client writer");
    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("client actor close timeout")
        .expect("client actor join");
    assert!(!fixture._client_connection.is_closed());
}

#[tokio::test]
async fn client_quic_idle_writer_routes_both_requalification_frames() {
    let stream_id = StreamId(410);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    let client_send = fixture.client_send.take().expect("client QUIC sender");
    let client_recv = fixture.client_recv.take().expect("client QUIC receiver");
    let mut server_send = fixture.server_send.take().expect("server QUIC sender");
    let mut server_recv = fixture.server_recv.take().expect("server QUIC receiver");
    let (commands_tx, commands_rx) = reliable_path_command_channels(8);
    let (frames_tx, mut frames_rx) = mpsc::channel(8);
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let codec_limits = fixture.context.codec_limits;
    let actor = tokio::spawn(run_client_udp_stream(
        client_send,
        client_recv,
        stream_id,
        0,
        PathId(0),
        next_carrier_path_instance_id(),
        codec_limits,
        fixture.context.mux_limits,
        8,
        state,
        commands_rx,
        frames_tx,
        None,
    ));

    assert_eq!(
        udp_path_read_frame(&mut server_recv, codec_limits)
            .await
            .expect("read client opener"),
        Frame::Ping { nonce: 1 },
    );
    let probe = Frame::StreamRequalifyData {
        stream_id,
        probe_id: 41,
        offset: 1024,
        payload: Bytes::from_static(b"idle-probe"),
    };
    let ack = Frame::StreamRequalifyAck {
        stream_id,
        probe_id: 42,
        offset: 2048,
        payload_bytes: 512,
    };
    for frame in [&probe, &ack] {
        udp_path_write_frame(&mut server_send, frame, codec_limits)
            .await
            .expect("write requalification frame while client writer is idle");
    }
    assert_eq!(
        frames_rx
            .recv()
            .await
            .expect("probe route")
            .expect("probe frame"),
        probe,
    );
    assert_eq!(
        frames_rx
            .recv()
            .await
            .expect("ACK route")
            .expect("ACK frame"),
        ack,
    );

    commands_tx
        .send_stream_ordered_close(stream_id, TrafficClass::Throughput)
        .await
        .expect("close retained client writer");
    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("client actor close timeout")
        .expect("client actor join");
    assert!(!fixture._client_connection.is_closed());
}

/// Rule S2 of the sole notice at a real request-direction writer. The
/// producer still owns the Product, so the real client QUIC writer's claim
/// can only wait for it and the notice keeps answering alone. Unrelated
/// control work then takes that writer's turn: serving it is itself the wake
/// for the sibling registration, with no Product lock and no later event.
#[tokio::test]
async fn client_quic_sole_notice_of_a_preempted_writer_reaches_its_sibling() {
    use crate::model::path::{RelayPathInstance, RelayPathKey};
    use crate::runtime::path::commands::try_recv_reliable_path_command;
    use crate::runtime::path::prepared::{PreparedOriginalPeers, PreparedOriginalRegistration};
    use crate::runtime::sender::SharedRequestProduct;

    let stream_id = StreamId(411);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    let client_send = fixture.client_send.take().expect("client QUIC sender");
    let client_recv = fixture.client_recv.take().expect("client QUIC receiver");
    let _server_send = fixture.server_send.take().expect("server QUIC sender");
    let mut server_recv = fixture.server_recv.take().expect("server QUIC receiver");
    let (commands_tx, commands_rx) = reliable_path_command_channels(8);
    let (frames_tx, _frames_rx) = mpsc::channel(8);
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let codec_limits = fixture.context.codec_limits;
    let path_instance_id = next_carrier_path_instance_id();
    let actor = tokio::spawn(run_client_udp_stream(
        client_send,
        client_recv,
        stream_id,
        0,
        PathId(0),
        path_instance_id,
        codec_limits,
        fixture.context.mux_limits,
        8,
        state,
        commands_rx,
        frames_tx,
        None,
    ));
    assert_eq!(
        udp_path_read_frame(&mut server_recv, codec_limits)
            .await
            .expect("read client opener"),
        Frame::Ping { nonce: 1 },
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !commands_tx.writer_is_ready_for(path_instance_id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the real writer publishes its idle epoch");

    // Two registrations of one request source: the real writer's, and a
    // sibling's on its own command queue.
    let (product, context, _attached) = SharedRequestProduct::idle_for_test(stream_id);
    let peers = Arc::<PreparedOriginalPeers>::default();
    let instance = |index, path_instance_id| RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index,
        },
        path_instance_id,
        attachment_id: 1,
    };
    let nominee = PreparedOriginalRegistration::new(
        product.downgrade(),
        context.clone(),
        stream_id,
        instance(0, path_instance_id),
        commands_tx.clone(),
        TrafficClass::Throughput,
        &peers,
    );
    let (sibling_tx, mut sibling_rx) = reliable_path_command_channels(8);
    let _sibling = PreparedOriginalRegistration::new(
        product.downgrade(),
        context,
        stream_id,
        instance(1, next_carrier_path_instance_id()),
        sibling_tx,
        TrafficClass::Throughput,
        &peers,
    );

    // The producer owns the Product from its publication on. The real writer
    // runs the notice: its claim waits for the Product, the turn is not
    // spent, and the notice still answers alone.
    let producer = product.lock();
    nominee.notify_sole();
    assert!(
        nominee.sole_notice_pending(),
        "the idle writer is told alone"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !nominee.is_deferred_waiting() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the real writer runs the notice against the busy Product");
    assert!(nominee.sole_notice_pending());
    assert_eq!(nominee.reoffers_for_test(), 0);
    assert!(try_recv_reliable_path_command(&mut sibling_rx).is_none());

    // Unrelated control work takes the real writer's turn.
    let ack = Frame::StreamAck {
        stream_id,
        scope_start: None,
        ranges: Vec::new(),
    };
    commands_tx
        .try_enqueue_admitted_frame(ack.clone(), TrafficClass::Control)
        .expect("queue control work on the real writer");
    assert_eq!(
        udp_path_read_frame(&mut server_recv, codec_limits)
            .await
            .expect("the real writer serves the control frame"),
        ack,
    );
    assert!(!nominee.sole_notice_pending());
    assert_eq!(nominee.reoffers_for_test(), 1);
    assert!(matches!(
        try_recv_reliable_path_command(&mut sibling_rx),
        Some(ReliablePathCommand::PreparedOriginal(_))
    ));
    assert!(
        try_recv_reliable_path_command(&mut sibling_rx).is_none(),
        "exactly one notice for the sibling"
    );
    drop(producer);

    commands_tx
        .send_stream_ordered_close(stream_id, TrafficClass::Throughput)
        .await
        .expect("close retained client writer");
    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("client actor close timeout")
        .expect("client actor join");
    assert_eq!(
        nominee.reoffers_for_test(),
        1,
        "a release is never repeated"
    );
    assert!(try_recv_reliable_path_command(&mut sibling_rx).is_none());
}

#[tokio::test]
async fn client_quic_clean_eof_reports_attachment_failure_then_allows_detach() {
    let stream_id = StreamId(407);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    let client_send = fixture.client_send.take().expect("client QUIC sender");
    let client_recv = fixture.client_recv.take().expect("client QUIC receiver");
    let mut server_send = fixture.server_send.take().expect("server QUIC sender");
    let mut server_recv = fixture.server_recv.take().expect("server QUIC receiver");
    let (commands_tx, commands_rx) = reliable_path_command_channels(8);
    let (frames_tx, mut frames_rx) = mpsc::channel(8);
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let codec_limits = fixture.context.codec_limits;
    let actor = tokio::spawn(run_client_udp_stream(
        client_send,
        client_recv,
        stream_id,
        0,
        PathId(0),
        next_carrier_path_instance_id(),
        codec_limits,
        fixture.context.mux_limits,
        8,
        state,
        commands_rx,
        frames_tx,
        None,
    ));

    assert_eq!(
        udp_path_read_frame(&mut server_recv, codec_limits)
            .await
            .expect("read client opener"),
        Frame::Ping { nonce: 1 },
    );
    udp_path_finish_stream(&mut server_send)
        .await
        .expect("finish server send half");
    assert!(matches!(
        frames_rx.recv().await,
        Some(Err(RuntimeError::ReliablePathSessionClosed))
    ));

    commands_tx
        .send_stream_ordered_frame(Frame::StreamDetach { stream_id }, TrafficClass::Throughput)
        .await
        .expect("queue detach after peer clean EOF");
    commands_tx
        .send_stream_ordered_close(stream_id, TrafficClass::Throughput)
        .await
        .expect("close retained client writer");
    assert_eq!(
        udp_path_read_frame(&mut server_recv, codec_limits)
            .await
            .expect("read client detach"),
        Frame::StreamDetach { stream_id },
    );
    assert!(matches!(
        udp_path_read_frame(&mut server_recv, codec_limits).await,
        Err(RuntimeError::QuicCarrier(
            crate::transport::quic::QuicCarrierError::StreamFinished
        ))
    ));
    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("client actor close timeout")
        .expect("client actor join");
    assert!(!fixture._client_connection.is_closed());
}

#[tokio::test]
async fn server_quic_duplicate_refusal_preserves_live_attachment() {
    let stream_id = StreamId(409);
    let fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    assert_eq!(fixture.attached_output_count(), 1);

    let (mut client_send, mut client_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open duplicate client QUIC stream");
    udp_path_write_frame(
        &mut client_send,
        &Frame::OpenStream {
            stream_id,
            target: fixture.target.clone(),
            demand: crate::protocol::StreamDemandHint::throughput(),
            return_plan: Default::default(),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish duplicate QUIC attachment");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("duplicate QUIC stream timeout")
    .expect("accept duplicate QUIC stream");

    handle_server_udp_reliable_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        ServerUdpReliableStreamContext {
            session_id: fixture.session_id,
            path_id: fixture.path_id,
            path_registration: fixture._path_registration.clone(),
            stream_id,
            target: fixture.target.clone(),
            initial_demand: StreamDemandHint::Throughput,
            return_plan: Default::default(),
            native_rate_authority: None,
            repair_bindings: Default::default(),
        },
    )
    .await
    .expect("refuse duplicate QUIC attachment");
    assert_eq!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
            .await
            .expect("read duplicate QUIC attachment refusal"),
        Frame::StreamDetach { stream_id },
    );
    assert_eq!(
        fixture.attached_output_count(),
        1,
        "refusing a duplicate must preserve the existing live attachment",
    );
}

#[tokio::test]
async fn late_startup_after_final_refuses_only_the_quic_attachment() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let sibling_id = StreamId(1490);
        let stream_id = StreamId(1491);
        let (mut fixture, mut accepted_rx) =
            ServerUdpTerminalWriterFixture::open_with_accept_receiver(sibling_id, None).await;
        fixture.drain_zero_credit_admission().await;
        let opening = fixture.context.reliable_streams.register_test_carrier_path(
            fixture.session_id,
            UnderlayProtocol::Tcp,
            PathId(1),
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
        fixture
            .context
            .reliable_streams
            .open_or_attach(ServerStreamOpenRequest {
                session_id: fixture.session_id,
                stream_id,
                target: fixture.target.clone(),
                initial_demand: StreamDemandHint::Throughput,
                return_plan: plan,
                attachment: ServerStreamPathAttachment {
                    path_registration: opening.clone(),
                    commands: opening_commands,
                    max_frame_payload_bytes: fixture.context.mux_limits.max_payload_bytes,
                },
                mux_limits: fixture.context.mux_limits,
            })
            .await
            .expect("CREATE accepted on carrier A");
        let _opening_owner = accepted_rx.recv().await.expect("one new logical owner");
        let sibling_actor = tokio::spawn(run_server_udp_reliable_stream_loop(
            fixture.server_send.take().expect("sibling sender"),
            fixture.server_recv.take().expect("sibling receiver"),
            ServerUdpReliableStreamLoop {
                accept_existing: false,
                send_stopped: None,
                context: fixture.context.clone(),
                session_id: fixture.session_id,
                path_id: fixture.path_id,
                path_registration: fixture._path_registration.clone(),
                retirement: fixture.retirement.clone(),
                stream_id: sibling_id,
                target: fixture.target.clone(),
                commands_tx: fixture.commands_tx.clone(),
                commands_rx: fixture.commands_rx.take().expect("sibling commands"),
                path_proofs: PathProofTracker::default(),
            },
        ));
        let (mut delayed_send, mut delayed_recv) = fixture
            ._client_connection
            .open_bi()
            .await
            .expect("open candidate B");
        udp_path_write_frame(
            &mut delayed_send,
            &Frame::OpenStream {
                stream_id,
                target: fixture.target.clone(),
                demand: StreamDemandHint::Throughput,
                return_plan: StreamReturnPlan {
                    phase: StreamAttachmentPhase::Startup,
                    candidate_ordinal: 1,
                    ..plan
                },
            },
            fixture.context.codec_limits,
        )
        .await
        .expect("STARTUP enters B before local timeout");
        // Delay B's native request consumption, not its phase construction.
        // The locally failed ordinal is omitted by FINAL arriving through A.
        fixture
            .context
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
            .expect("FINAL arrives on surviving carrier A");
        let (send, recv) = fixture
            ._server_connection
            .accept_bi()
            .await
            .expect("consume delayed B request");
        handle_server_udp_bidi_stream(
            send,
            recv,
            fixture.context.clone(),
            fixture.session_id,
            fixture.path_id,
            fixture._path_registration.clone(),
        )
        .await
        .expect("obsolete enrollment is attachment-local");
        assert_eq!(
            udp_path_read_frame(&mut delayed_recv, fixture.context.codec_limits)
                .await
                .expect("refusal"),
            Frame::StreamDetach { stream_id }
        );
        assert!(matches!(
            udp_path_read_frame(&mut delayed_recv, fixture.context.codec_limits).await,
            Err(RuntimeError::QuicCarrier(
                crate::transport::quic::QuicCarrierError::StreamFinished
            ))
        ));
        assert_eq!(
            fixture.attached_output_count(),
            1,
            "sibling output remains enrolled"
        );
        let data = Frame::StreamData {
            stream_id: sibling_id,
            offset: 0,
            payload: Bytes::from_static(b"sibling"),
        };
        fixture
            .commands_tx
            .send_stream_ordered_frame(data.clone(), TrafficClass::Throughput)
            .await
            .expect("sibling still sends");
        while udp_path_read_frame(
            fixture.client_recv.as_mut().expect("sibling receiver"),
            fixture.context.codec_limits,
        )
        .await
        .expect("sibling payload survives obsolete enrollment")
            != data
        {}

        let (mut ordinary_send, mut ordinary_recv) = fixture
            ._client_connection
            .open_bi()
            .await
            .expect("new Ordinary request");
        udp_path_write_frame(
            &mut ordinary_send,
            &Frame::OpenStream {
                stream_id,
                target: fixture.target.clone(),
                demand: StreamDemandHint::Throughput,
                return_plan: StreamReturnPlan {
                    phase: StreamAttachmentPhase::Ordinary,
                    ..plan
                },
            },
            fixture.context.codec_limits,
        )
        .await
        .expect("Ordinary is explicit, not promoted late STARTUP");
        let (send, recv) = fixture
            ._server_connection
            .accept_bi()
            .await
            .expect("accept Ordinary request");
        let ordinary_actor = tokio::spawn(handle_server_udp_bidi_stream(
            send,
            recv,
            fixture.context.clone(),
            fixture.session_id,
            fixture.path_id,
            fixture._path_registration.clone(),
        ));
        assert_eq!(
            udp_path_read_frame(&mut ordinary_recv, fixture.context.codec_limits)
                .await
                .expect("Ordinary admission"),
            Frame::StreamMaxData {
                stream_id,
                max_offset: 0
            }
        );
        let snapshot = fixture.context.reliable_streams.management_snapshot();
        assert_eq!(
            snapshot.active_streams, 2,
            "no Product reset or replacement target"
        );
        assert_eq!(
            snapshot.paths.len(),
            2,
            "physical carriers remain registered"
        );
        assert!(!fixture._client_connection.is_closed());
        ordinary_actor.abort();
        let _ = ordinary_actor.await;
        sibling_actor.abort();
        let _ = sibling_actor.await;
    })
    .await
    .expect("late STARTUP scope test completes without a carrier stall");
}

#[tokio::test]
async fn server_quic_restart_reset_preserves_fresh_sibling_on_same_carrier() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let fresh_id = StreamId(489);
        let lost_id = StreamId(488);
        // This new registry has admitted a fresh STARTUP stream, but has no
        // retained state for the client's pre-restart logical stream.
        let mut fixture = ServerUdpTerminalWriterFixture::open(fresh_id).await;
        fixture.drain_zero_credit_admission().await;
        let mut product_stream = fixture.accepted.take_stream();
        let actor = tokio::spawn(run_server_udp_reliable_stream_loop(
            fixture.server_send.take().expect("fresh sibling sender"),
            fixture.server_recv.take().expect("fresh sibling receiver"),
            ServerUdpReliableStreamLoop {
                accept_existing: false,
                send_stopped: None,
                context: fixture.context.clone(),
                session_id: fixture.session_id,
                path_id: fixture.path_id,
                path_registration: fixture._path_registration.clone(),
                retirement: fixture.retirement.clone(),
                stream_id: fresh_id,
                target: fixture.target.clone(),
                commands_tx: fixture.commands_tx.clone(),
                commands_rx: fixture.commands_rx.take().expect("fresh sibling commands"),
                path_proofs: PathProofTracker::default(),
            },
        ));
        for phase in [
            StreamAttachmentPhase::Ordinary,
            StreamAttachmentPhase::Startup,
        ] {
            let (mut send, mut recv) = fixture
                ._client_connection
                .open_bi()
                .await
                .expect("open lost stream recovery request");
            udp_path_write_frame(
                &mut send,
                &Frame::OpenStream {
                    stream_id: lost_id,
                    target: fixture.target.clone(),
                    demand: StreamDemandHint::Throughput,
                    return_plan: StreamReturnPlan {
                        phase,
                        ..Default::default()
                    },
                },
                fixture.context.codec_limits,
            )
            .await
            .expect("publish recovery or delayed startup");
            let (server_send, server_recv) = fixture
                ._server_connection
                .accept_bi()
                .await
                .expect("accept lost stream request");
            handle_server_udp_bidi_stream(
                server_send,
                server_recv,
                fixture.context.clone(),
                fixture.session_id,
                fixture.path_id,
                fixture._path_registration.clone(),
            )
            .await
            .expect("lost logical stream is terminal without failing its carrier");
            assert_eq!(
                udp_path_read_frame(&mut recv, fixture.context.codec_limits)
                    .await
                    .expect("read lost stream terminal response"),
                Frame::StreamReset {
                    stream_id: lost_id,
                    reason: ResetReason::RemoteClosed,
                }
            );
            assert!(matches!(
                udp_path_read_frame(&mut recv, fixture.context.codec_limits).await,
                Err(RuntimeError::QuicCarrier(
                    crate::transport::quic::QuicCarrierError::StreamFinished
                ))
            ));
            let snapshot = fixture.context.reliable_streams.management_snapshot();
            assert_eq!(snapshot.active_streams, 1, "no replacement target owner");
            assert_eq!(snapshot.paths.len(), 1, "same carrier remains registered");
            assert!(!fixture._client_connection.is_closed());
        }

        let payload = Bytes::from_static(b"fresh-sibling-after-restart");
        let data = Frame::StreamData {
            stream_id: fresh_id,
            offset: 0,
            payload: payload.clone(),
        };
        fixture
            .commands_tx
            .send_stream_ordered_frame(data.clone(), TrafficClass::Throughput)
            .await
            .expect("send fresh sibling payload after stale recovery");
        let client_recv = fixture
            .client_recv
            .as_mut()
            .expect("fresh sibling receiver");
        while udp_path_read_frame(client_recv, fixture.context.codec_limits)
            .await
            .expect("fresh sibling continues receiving")
            != data
        {}
        let ack = Frame::StreamAck {
            stream_id: fresh_id,
            scope_start: None,
            ranges: vec![
                OffsetRange::new(0, payload.len() as u64).expect("fresh sibling payload range"),
            ],
        };
        udp_path_write_frame(
            fixture.client_send.as_mut().expect("fresh sibling sender"),
            &ack,
            fixture.context.codec_limits,
        )
        .await
        .expect("acknowledge fresh sibling on same carrier");
        assert_eq!(
            product_stream
                .recv_frame()
                .await
                .expect("fresh sibling ACK"),
            ack
        );
        assert!(!fixture._server_connection.is_closed());
        actor.abort();
        let _ = actor.await;
    })
    .await
    .expect("lost QUIC stream and healthy sibling settle promptly");
}

#[tokio::test]
async fn server_quic_route_denials_are_stream_local_and_drop_has_no_response() {
    let stream_id = StreamId(413);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.context.reliable_streams = fixture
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

    let rejected_stream_id = StreamId(481);
    let (mut reject_send, mut reject_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open rejected QUIC Product stream");
    udp_path_write_frame(
        &mut reject_send,
        &Frame::OpenStream {
            stream_id: rejected_stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish rejected QUIC Product open");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("rejected QUIC Product stream timeout")
    .expect("accept rejected QUIC Product stream");
    handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    )
    .await
    .expect("reject QUIC Product stream locally");
    assert_eq!(
        udp_path_read_frame(&mut reject_recv, fixture.context.codec_limits)
            .await
            .expect("read QUIC Product refusal"),
        Frame::StreamDetach {
            stream_id: rejected_stream_id,
        },
    );

    let dropped_stream_id = StreamId(482);
    let (mut drop_send, mut drop_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open dropped QUIC Product stream");
    udp_path_write_frame(
        &mut drop_send,
        &Frame::OpenStream {
            stream_id: dropped_stream_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
            demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish dropped QUIC Product open");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("dropped QUIC Product stream timeout")
    .expect("accept dropped QUIC Product stream");
    handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    )
    .await
    .expect("silently drop QUIC Product stream");
    let dropped_response = udp_path_read_frame(&mut drop_recv, fixture.context.codec_limits).await;
    assert!(
        matches!(
            &dropped_response,
            Err(RuntimeError::QuicCarrier(
                crate::transport::quic::QuicCarrierError::H3Stream(
                    h3::error::StreamError::RemoteTerminate { code }
                )
            )) if *code == h3::error::Code::H3_REQUEST_CANCELLED
        ),
        "route drop must cancel the request without an HTTP/MPP response: {dropped_response:?}",
    );
    assert_eq!(
        fixture.attached_output_count(),
        1,
        "both denial kinds must preserve the existing logical sibling",
    );
    assert!(!fixture._client_connection.is_closed());
}

#[tokio::test]
async fn server_quic_datagram_route_denials_are_flow_local_and_drop_has_no_frame() {
    let stream_id = StreamId(412);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.context.datagrams = Some(ServerDatagramPort::new(Arc::new(
        PolicyDenyQuicDatagramBackend,
    )));

    let rejected_flow_id = crate::protocol::DatagramFlowId(81);
    let (mut reject_send, mut reject_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open rejected QUIC datagram stream");
    udp_path_write_frame(
        &mut reject_send,
        &Frame::OpenDatagramFlow {
            flow_id: rejected_flow_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish rejected QUIC datagram open");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("rejected QUIC datagram stream timeout")
    .expect("accept rejected QUIC datagram stream");
    let reject_actor = tokio::spawn(handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    ));
    assert_eq!(
        udp_path_read_frame(&mut reject_recv, fixture.context.codec_limits)
            .await
            .expect("read QUIC datagram refusal"),
        Frame::DatagramClose {
            flow_id: rejected_flow_id,
        },
    );
    udp_path_write_frame(
        &mut reject_send,
        &Frame::DatagramClose {
            flow_id: rejected_flow_id,
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("close rejected QUIC datagram stream");
    udp_path_finish_stream(&mut reject_send)
        .await
        .expect("finish rejected QUIC datagram sender");
    tokio::time::timeout(Duration::from_secs(5), reject_actor)
        .await
        .expect("rejected QUIC datagram actor timeout")
        .expect("rejected QUIC datagram actor join")
        .expect("rejected QUIC datagram actor result");

    let saturated_flow_id = crate::protocol::DatagramFlowId(83);
    let (mut saturated_send, mut saturated_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open registry-saturated QUIC datagram stream");
    udp_path_write_frame(
        &mut saturated_send,
        &Frame::OpenDatagramFlow {
            flow_id: saturated_flow_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 83))),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish registry-saturated QUIC datagram open");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("registry-saturated QUIC datagram stream timeout")
    .expect("accept registry-saturated QUIC datagram stream");
    let saturated_actor = tokio::spawn(handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    ));
    for attempt in 0..2 {
        if attempt == 1 {
            // This repeat follows actual refusal, so it exercises the resolved
            // tombstone rather than coalesced pending-OPEN semantics.
            udp_path_write_frame(
                &mut saturated_send,
                &Frame::OpenDatagramFlow {
                    flow_id: saturated_flow_id,
                    target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 83))),
                },
                fixture.context.codec_limits,
            )
            .await
            .unwrap();
        }
        assert_eq!(
            udp_path_read_frame(&mut saturated_recv, fixture.context.codec_limits)
                .await
                .expect("registry capacity close"),
            Frame::DatagramClose {
                flow_id: saturated_flow_id,
            },
        );
    }
    udp_path_write_frame(
        &mut saturated_send,
        &Frame::DatagramClose {
            flow_id: saturated_flow_id,
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("close registry-saturated QUIC datagram flow");
    udp_path_finish_stream(&mut saturated_send)
        .await
        .expect("finish registry-saturated QUIC datagram sender");
    tokio::time::timeout(Duration::from_secs(5), saturated_actor)
        .await
        .expect("registry-saturated QUIC datagram actor timeout")
        .expect("registry-saturated QUIC datagram actor join")
        .expect("registry-saturated QUIC datagram actor result");

    let dropped_flow_id = crate::protocol::DatagramFlowId(82);
    let (mut drop_send, mut drop_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open dropped QUIC datagram stream");
    udp_path_write_frame(
        &mut drop_send,
        &Frame::OpenDatagramFlow {
            flow_id: dropped_flow_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish dropped QUIC datagram open");
    udp_path_finish_stream(&mut drop_send)
        .await
        .expect("finish dropped QUIC datagram sender");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("dropped QUIC datagram stream timeout")
    .expect("accept dropped QUIC datagram stream");
    handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    )
    .await
    .expect("silently drop QUIC datagram flow");
    let dropped_response = udp_path_read_frame(&mut drop_recv, fixture.context.codec_limits).await;
    assert!(
        matches!(
            &dropped_response,
            Err(RuntimeError::QuicCarrier(
                crate::transport::quic::QuicCarrierError::H3Stream(
                    h3::error::StreamError::RemoteTerminate { code }
                )
            )) if *code == h3::error::Code::H3_REQUEST_CANCELLED
        ),
        "route drop must finish without an MPP response frame: {dropped_response:?}"
    );

    let (mut ping_send, mut ping_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open sibling QUIC stream after datagram denials");
    udp_path_write_frame(
        &mut ping_send,
        &Frame::Ping { nonce: 412 },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish sibling QUIC ping");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("sibling QUIC stream timeout")
    .expect("accept sibling QUIC stream");
    handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    )
    .await
    .expect("serve sibling QUIC ping after datagram denials");
    assert_eq!(
        udp_path_read_frame(&mut ping_recv, fixture.context.codec_limits)
            .await
            .expect("read sibling QUIC pong"),
        Frame::Pong { nonce: 412 },
    );
    assert_eq!(
        fixture.attached_output_count(),
        1,
        "denied datagram flows must preserve the existing reliable sibling",
    );
    assert!(!fixture._client_connection.is_closed());
}

#[test]
fn server_quic_datagram_tombstones_are_bounded_lru_state() {
    let mut tombstones = ServerDatagramTombstoneCache::new(2);
    let reject = crate::protocol::DatagramFlowId(81);
    let drop = crate::protocol::DatagramFlowId(82);
    let capacity = crate::protocol::DatagramFlowId(83);
    assert_eq!(
        tombstones.insert_with_eviction(reject, ServerDatagramTombstone::Reject),
        None,
    );
    assert_eq!(
        tombstones.insert_with_eviction(drop, ServerDatagramTombstone::Drop),
        None,
    );
    assert_eq!(tombstones.len(), 2);
    assert_eq!(
        tombstones.get(reject),
        Some(ServerDatagramTombstone::Reject),
        "repeated opens refresh the retained decision",
    );
    assert_eq!(
        tombstones.insert_with_eviction(capacity, ServerDatagramTombstone::CapacityReject),
        Some(drop),
    );
    assert_eq!(tombstones.len(), 2);
    assert_eq!(tombstones.get(drop), None, "the LRU decision is evicted");
    assert_eq!(
        tombstones.get(reject),
        Some(ServerDatagramTombstone::Reject),
    );
    assert_eq!(
        tombstones.get(capacity),
        Some(ServerDatagramTombstone::CapacityReject),
    );
}

#[tokio::test]
async fn server_quic_datagram_tombstones_ignore_in_flight_frames_and_preserve_carrier() {
    let stream_id = StreamId(413);
    let mut fixture =
        ServerUdpTerminalWriterFixture::open_with_max_streams(stream_id, Some(2)).await;
    let backend = Arc::new(ScriptedQuicDatagramBackend::default());
    fixture.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));

    let (mut client_send, mut client_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open QUIC datagram stream");
    let reject_id = crate::protocol::DatagramFlowId(81);
    let reject_open = Frame::OpenDatagramFlow {
        flow_id: reject_id,
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
    };
    for frame in [
        reject_open.clone(),
        Frame::DatagramData {
            flow_id: reject_id,
            datagram_id: crate::protocol::DatagramId(1),
            ttl_ms: 1,
            payload: Bytes::from_static(b"late-rejected"),
        },
        Frame::DatagramFeedback {
            flow_id: reject_id,
            received: vec![crate::protocol::OffsetRange::new(0, 1).expect("feedback range")],
        },
    ] {
        udp_path_write_frame(&mut client_send, &frame, fixture.context.codec_limits)
            .await
            .expect("queue rejected flow traffic");
    }
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("QUIC datagram stream timeout")
    .expect("accept QUIC datagram stream");
    let actor = tokio::spawn(handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    ));
    for attempt in 0..2 {
        if attempt == 1 {
            udp_path_write_frame(&mut client_send, &reject_open, fixture.context.codec_limits)
                .await
                .unwrap();
        }
        assert_eq!(
            udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
                .await
                .expect("read repeated rejection"),
            Frame::DatagramClose { flow_id: reject_id },
        );
    }
    assert_eq!(backend.opens_for(81), 1);

    let drop_id = crate::protocol::DatagramFlowId(82);
    let drop_open = Frame::OpenDatagramFlow {
        flow_id: drop_id,
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
    };
    for frame in [
        drop_open.clone(),
        Frame::DatagramData {
            flow_id: drop_id,
            datagram_id: crate::protocol::DatagramId(2),
            ttl_ms: 1,
            payload: Bytes::from_static(b"late-dropped"),
        },
        Frame::DatagramFeedback {
            flow_id: drop_id,
            received: Vec::new(),
        },
        drop_open,
    ] {
        udp_path_write_frame(&mut client_send, &frame, fixture.context.codec_limits)
            .await
            .expect("queue silently dropped flow traffic");
    }
    for (flow, port) in [(1_u64, 90_u16), (2, 91)] {
        udp_path_write_frame(
            &mut client_send,
            &Frame::OpenDatagramFlow {
                flow_id: crate::protocol::DatagramFlowId(flow),
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], port))),
            },
            fixture.context.codec_limits,
        )
        .await
        .expect("open accepted QUIC datagram sibling");
    }

    let capacity_id = crate::protocol::DatagramFlowId(3);
    let capacity_open = Frame::OpenDatagramFlow {
        flow_id: capacity_id,
        target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 92))),
    };
    for frame in [
        capacity_open.clone(),
        Frame::DatagramData {
            flow_id: capacity_id,
            datagram_id: crate::protocol::DatagramId(3),
            ttl_ms: 1,
            payload: Bytes::from_static(b"late-capacity"),
        },
        Frame::DatagramFeedback {
            flow_id: capacity_id,
            received: Vec::new(),
        },
        capacity_open,
    ] {
        udp_path_write_frame(&mut client_send, &frame, fixture.context.codec_limits)
            .await
            .expect("queue capacity-rejected flow traffic");
    }
    // These same-stream responses follow the DROP controls. Reading them next
    // proves those controls were processed without emitting a DROP response.
    for _ in 0..2 {
        assert_eq!(
            udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
                .await
                .expect("read repeated capacity rejection"),
            Frame::DatagramClose {
                flow_id: capacity_id,
            },
        );
    }
    assert_eq!(
        backend.opens_for(82),
        1,
        "initial and repeated DROP controls must call the backend only once",
    );
    assert_eq!(
        backend.opens_for(92),
        0,
        "accepted-flow capacity is checked before target admission",
    );

    let next_capacity_id = crate::protocol::DatagramFlowId(4);
    udp_path_write_frame(
        &mut client_send,
        &Frame::OpenDatagramFlow {
            flow_id: next_capacity_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 93))),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("advance the bounded denial cache");
    assert_eq!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
            .await
            .expect("read next capacity rejection"),
        Frame::DatagramClose {
            flow_id: next_capacity_id,
        },
    );
    assert_eq!(backend.opens_for(93), 0);

    // DROP was the runtime LRU victim. Its transport association must become
    // terminal too: a duplicate OPEN plus late native/reliable traffic stays
    // silent and can never fall through to target admission.
    for frame in [
        Frame::OpenDatagramFlow {
            flow_id: drop_id,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
        },
        Frame::DatagramData {
            flow_id: drop_id,
            datagram_id: crate::protocol::DatagramId(5),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"late-evicted-drop"),
        },
        Frame::DatagramFeedback {
            flow_id: drop_id,
            received: Vec::new(),
        },
    ] {
        udp_path_write_frame(&mut client_send, &frame, fixture.context.codec_limits)
            .await
            .expect("send traffic for an evicted denial");
    }
    // Native sibling data can overtake reliable controls, so use a reliable
    // same-stream barrier before checking the evicted denial's silence.
    udp_path_write_frame(
        &mut client_send,
        &Frame::Ping { nonce: drop_id.0 },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish evicted denial barrier");
    assert_eq!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
            .await
            .expect("read evicted denial barrier"),
        Frame::Pong { nonce: drop_id.0 },
        "an evicted denial must stay terminal and silent",
    );
    assert_eq!(
        backend.opens_for(82),
        1,
        "an evicted denial must not be admitted again",
    );

    let accepted_id = crate::protocol::DatagramFlowId(1);
    udp_path_write_frame(
        &mut client_send,
        &Frame::DatagramData {
            flow_id: accepted_id,
            datagram_id: crate::protocol::DatagramId(4),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"accepted"),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("send accepted sibling datagram");
    assert!(matches!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
            .await
            .expect("accepted sibling feedback"),
        Frame::DatagramFeedback { flow_id, .. } if flow_id == accepted_id
    ));
    udp_path_write_frame(
        &mut client_send,
        &Frame::DatagramFeedback {
            flow_id: accepted_id,
            received: Vec::new(),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("send accepted sibling response feedback");
    tokio::time::timeout(Duration::from_secs(1), async {
        while backend.feedback.load(std::sync::atomic::Ordering::Relaxed) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("accepted sibling feedback routing timeout");

    for flow_id in [
        capacity_id,
        next_capacity_id,
        drop_id,
        accepted_id,
        crate::protocol::DatagramFlowId(2),
    ] {
        udp_path_write_frame(
            &mut client_send,
            &Frame::DatagramClose { flow_id },
            fixture.context.codec_limits,
        )
        .await
        .expect("close accepted flow or tombstone");
    }
    udp_path_finish_stream(&mut client_send)
        .await
        .expect("finish QUIC datagram sender");
    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("QUIC datagram actor timeout")
        .expect("QUIC datagram actor join")
        .expect("QUIC datagram actor result");

    let (mut ping_send, mut ping_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open sibling QUIC stream after tombstone traffic");
    udp_path_write_frame(
        &mut ping_send,
        &Frame::Ping { nonce: 413 },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish sibling QUIC ping");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("sibling QUIC stream timeout")
    .expect("accept sibling QUIC stream");
    handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    )
    .await
    .expect("serve sibling QUIC ping");
    assert_eq!(
        udp_path_read_frame(&mut ping_recv, fixture.context.codec_limits)
            .await
            .expect("read sibling QUIC pong"),
        Frame::Pong { nonce: 413 },
    );
    assert!(!fixture._client_connection.is_closed());
}

#[tokio::test]
async fn server_quic_burst_denials_free_provisional_capacity_for_later_allowed_flow() {
    let stream_id = StreamId(414);
    let mut fixture =
        ServerUdpTerminalWriterFixture::open_with_max_streams(stream_id, Some(2)).await;
    let backend = Arc::new(ScriptedQuicDatagramBackend::default());
    backend
        .block_first_reject
        .store(true, std::sync::atomic::Ordering::Relaxed);
    fixture.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));

    let (mut client_send, mut client_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open burst QUIC datagram stream");
    let rejected = crate::protocol::DatagramFlowId(81);
    let dropped = crate::protocol::DatagramFlowId(82);
    let allowed = crate::protocol::DatagramFlowId(90);
    for frame in [
        Frame::OpenDatagramFlow {
            flow_id: rejected,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 81))),
        },
        Frame::OpenDatagramFlow {
            flow_id: dropped,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 82))),
        },
        Frame::OpenDatagramFlow {
            flow_id: allowed,
            target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 90))),
        },
        Frame::DatagramData {
            flow_id: allowed,
            datagram_id: crate::protocol::DatagramId(1),
            ttl_ms: 1_000,
            payload: Bytes::from_static(b"later-allowed"),
        },
        Frame::DatagramFeedback {
            flow_id: allowed,
            received: vec![OffsetRange { start: 40, end: 41 }],
        },
    ] {
        udp_path_write_frame(&mut client_send, &frame, fixture.context.codec_limits)
            .await
            .expect("queue burst datagram frame");
    }
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("burst QUIC datagram stream timeout")
    .expect("accept burst QUIC datagram stream");
    let actor = tokio::spawn(handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    ));
    tokio::time::timeout(
        Duration::from_secs(1),
        backend.first_reject_entered.notified(),
    )
    .await
    .expect("first denial did not block");
    // The first OPEN is deliberately still pending. Immediate DROP releases
    // its opening slot and the later healthy flow must deliver before that
    // unrelated gate is released; no wall-clock sleep or output-order guess.
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)).await.unwrap().unwrap(),
        Frame::DatagramFeedback { flow_id, .. } if flow_id == allowed
    ));
    assert_eq!(
        &*backend.received.lock().unwrap(),
        &[(
            allowed,
            crate::protocol::DatagramId(1),
            Bytes::from_static(b"later-allowed")
        )]
    );
    backend.release_first_reject.notify_one();
    assert_eq!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
            .await
            .unwrap(),
        Frame::DatagramClose { flow_id: rejected },
    );
    assert_eq!(backend.opens_for(81), 1);
    assert_eq!(backend.opens_for(82), 1);
    assert_eq!(backend.opens_for(90), 1);
    tokio::time::timeout(Duration::from_secs(1), async {
        while backend.feedback.load(std::sync::atomic::Ordering::Relaxed) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("later allowed feedback routing timeout");

    for flow_id in [rejected, dropped, allowed] {
        udp_path_write_frame(
            &mut client_send,
            &Frame::DatagramClose { flow_id },
            fixture.context.codec_limits,
        )
        .await
        .expect("close burst flow");
    }
    udp_path_finish_stream(&mut client_send)
        .await
        .expect("finish burst datagram sender");
    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("burst datagram actor timeout")
        .expect("burst datagram actor join")
        .expect("burst datagram actor result");

    let (mut ping_send, mut ping_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open sibling after burst denials");
    udp_path_write_frame(
        &mut ping_send,
        &Frame::Ping { nonce: 414 },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish sibling ping after burst denials");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("sibling stream timeout")
    .expect("accept sibling stream");
    handle_server_udp_bidi_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        fixture.session_id,
        fixture.path_id,
        fixture._path_registration.clone(),
    )
    .await
    .expect("serve sibling ping after burst denials");
    assert_eq!(
        udp_path_read_frame(&mut ping_recv, fixture.context.codec_limits)
            .await
            .expect("read sibling pong"),
        Frame::Pong { nonce: 414 },
    );
    assert!(!fixture._client_connection.is_closed());
}

#[tokio::test]
async fn server_quic_attachment_refusal_is_stream_local_during_ordered_detach() {
    let stream_id = StreamId(408);
    let fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture
        .context
        .reliable_streams
        .detach_path(&fixture._path_registration, stream_id)
        .expect("begin ordered QUIC attachment detach");

    let (mut client_send, mut client_recv) = fixture
        ._client_connection
        .open_bi()
        .await
        .expect("open retried client QUIC stream");
    udp_path_write_frame(
        &mut client_send,
        &Frame::OpenStream {
            stream_id,
            target: fixture.target.clone(),
            demand: crate::protocol::StreamDemandHint::throughput(),
            return_plan: Default::default(),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("publish retried QUIC attachment");
    let (server_send, server_recv) = tokio::time::timeout(
        Duration::from_secs(5),
        fixture._server_connection.accept_bi(),
    )
    .await
    .expect("retried QUIC stream timeout")
    .expect("accept retried QUIC stream");

    handle_server_udp_reliable_stream(
        server_send,
        server_recv,
        fixture.context.clone(),
        ServerUdpReliableStreamContext {
            session_id: fixture.session_id,
            path_id: fixture.path_id,
            path_registration: fixture._path_registration.clone(),
            stream_id,
            target: fixture.target.clone(),
            initial_demand: StreamDemandHint::Throughput,
            return_plan: Default::default(),
            native_rate_authority: None,
            repair_bindings: Default::default(),
        },
    )
    .await
    .expect("refuse retried QUIC attachment");
    assert_eq!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits)
            .await
            .expect("read QUIC attachment refusal"),
        Frame::StreamDetach { stream_id },
        "an attachment-local refusal must not reset the logical stream",
    );
    assert!(matches!(
        udp_path_read_frame(&mut client_recv, fixture.context.codec_limits).await,
        Err(RuntimeError::QuicCarrier(
            crate::transport::quic::QuicCarrierError::StreamFinished
        ))
    ));
    assert_eq!(
        fixture
            .context
            .reliable_streams
            .management_snapshot()
            .active_streams,
        1,
        "the existing logical stream must survive attachment refusal",
    );
}

#[tokio::test]
async fn server_quic_ordered_close_drains_peer_until_stream_detach() {
    let stream_id = StreamId(406);
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.drain_zero_credit_admission().await;
    let mut product_stream = fixture.accepted.take_stream();
    let server_send = fixture.server_send.take().expect("server QUIC sender");
    let server_recv = fixture.server_recv.take().expect("server QUIC receiver");
    let commands_rx = fixture
        .commands_rx
        .take()
        .expect("server QUIC command receivers");
    let context = fixture.context.clone();
    let path_registration = fixture._path_registration.clone();
    let commands_tx = fixture.commands_tx.clone();
    let target = fixture.target.clone();
    fixture
        .commands_tx
        .send_stream_ordered_frame(
            Frame::StreamFin {
                stream_id,
                final_offset: 0,
            },
            TrafficClass::Throughput,
        )
        .await
        .expect("queue server product FIN");
    fixture
        .commands_tx
        .send_stream_ordered_close(stream_id, TrafficClass::Throughput)
        .await
        .expect("queue server ordered close");
    let actor = tokio::spawn(run_server_udp_reliable_stream_loop(
        server_send,
        server_recv,
        ServerUdpReliableStreamLoop {
            accept_existing: false,
            send_stopped: None,
            context,
            session_id: fixture.session_id,
            path_id: fixture.path_id,
            path_registration,
            retirement: fixture.retirement.clone(),
            stream_id,
            target,
            commands_tx,
            commands_rx,
            path_proofs: PathProofTracker::default(),
        },
    ));

    let client_recv = fixture.client_recv.as_mut().expect("client QUIC receiver");
    let first = udp_path_read_frame(client_recv, fixture.context.codec_limits)
        .await
        .expect("read server terminal response");
    let terminal = if first == (Frame::Pong { nonce: 1 }) {
        udp_path_read_frame(client_recv, fixture.context.codec_limits)
            .await
            .expect("read server product FIN")
    } else {
        first
    };
    assert!(matches!(
        terminal,
        Frame::StreamFin {
            stream_id: received_stream_id,
            final_offset: 0,
        } if received_stream_id == stream_id
    ));
    assert!(matches!(
        udp_path_read_frame(client_recv, fixture.context.codec_limits).await,
        Err(RuntimeError::QuicCarrier(
            crate::transport::quic::QuicCarrierError::StreamFinished
        ))
    ));

    let client_send = fixture.client_send.as_mut().expect("client QUIC sender");
    udp_path_write_frame(
        client_send,
        &Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: Vec::new(),
        },
        fixture.context.codec_limits,
    )
    .await
    .expect("write final feedback after server send-half finish");
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), product_stream.recv_frame()).await,
        Ok(Ok(Frame::StreamAck {
            stream_id: ack_stream_id,
            scope_start: None,
            ..
        })) if ack_stream_id == stream_id
    ));
    for frame in [
        Frame::StreamRequalifyData {
            stream_id,
            probe_id: 71,
            offset: 0,
            payload: Bytes::from_static(b"late-probe"),
        },
        Frame::StreamRequalifyAck {
            stream_id,
            probe_id: 72,
            offset: 0,
            payload_bytes: 10,
        },
    ] {
        udp_path_write_frame(client_send, &frame, fixture.context.codec_limits)
            .await
            .expect("terminal drain tolerates delayed requalification frame");
    }
    udp_path_write_frame(
        client_send,
        &Frame::StreamDetach { stream_id },
        fixture.context.codec_limits,
    )
    .await
    .expect("detach server terminal drain");
    udp_path_finish_stream(client_send)
        .await
        .expect("finish client send half");

    tokio::time::timeout(Duration::from_secs(5), actor)
        .await
        .expect("server terminal drain timeout")
        .expect("server actor join")
        .expect("server actor result");
    let ReliablePathStreamOutput::Switchable(binding) = &product_stream.output else {
        panic!("expected switchable server response output");
    };
    assert!(
        binding
            .sender_path_targets(TrafficClass::Throughput, MAX_RELIABLE_SERVICE_QUANTUM_BYTES)
            .is_empty()
    );
    assert!(!fixture._server_connection.is_closed());
}

// Use the real protected-stream fixture and the actor's queue, not a simulated
// receive loop. Exhaustion must prevent even dequeue: Native readiness may
// differ across backends, so observing only Pending would miss the bypass.
async fn quic_priority_actor_yields_before_dequeue(server: bool) {
    use std::future::Future;
    use std::task::Poll;

    let stream_id = StreamId(if server { 812 } else { 813 });
    let mut fixture = ServerUdpTerminalWriterFixture::open(stream_id).await;
    fixture.drain_zero_credit_admission().await;
    let limits = fixture.context.codec_limits;
    assert_eq!(
        udp_path_read_frame(fixture.server_recv.as_mut().unwrap(), limits)
            .await
            .unwrap(),
        Frame::Ping { nonce: 1 },
    );
    let (commands, receivers) = if server {
        (
            fixture.commands_tx.clone(),
            fixture.commands_rx.take().unwrap(),
        )
    } else {
        reliable_path_command_channels(8)
    };
    let priority = Frame::StreamAck {
        stream_id,
        scope_start: None,
        ranges: Vec::new(),
    };
    let data = Frame::StreamData {
        stream_id,
        offset: 0,
        payload: Bytes::from_static(b"queued-data"),
    };
    // Data arrives first. Existing control precedence must survive the yield.
    commands
        .try_enqueue_admitted_frame(data.clone(), TrafficClass::Throughput)
        .unwrap();
    commands
        .send_control(ReliablePathCommand::SendFrame(priority.clone()))
        .await
        .unwrap();
    let debt = commands.pending_bytes();
    assert!(debt > 0);
    assert_eq!(commands.control_queue_len_for_test(), 1);
    let (frames, _frames_rx) = mpsc::channel(8);
    type StreamLoop = Pin<Box<dyn Future<Output = Result<(), RuntimeError>> + Send>>;
    let (mut peer_send, mut peer_recv, stream_loop): (
        UdpPathSendStream,
        UdpPathRecvStream,
        StreamLoop,
    ) = if server {
        let stream_context = ServerUdpReliableStreamLoop {
            context: fixture.context.clone(),
            session_id: fixture.session_id,
            path_id: fixture.path_id,
            path_registration: fixture._path_registration.clone(),
            stream_id,
            target: fixture.target.clone(),
            retirement: fixture.retirement.clone(),
            accept_existing: false,
            send_stopped: None,
            commands_tx: commands.clone(),
            commands_rx: receivers,
            path_proofs: PathProofTracker::default(),
        };
        (
            fixture.client_send.take().unwrap(),
            fixture.client_recv.take().unwrap(),
            Box::pin(run_server_udp_reliable_stream_loop(
                fixture.server_send.take().unwrap(),
                fixture.server_recv.take().unwrap(),
                stream_context,
            )),
        )
    } else {
        let send = fixture.client_send.take().unwrap();
        let recv = fixture.client_recv.take().unwrap();
        let state = ClientPathState::new(ClientPathHealth::new(
            Vec::new(),
            vec![ClientPathHealthRecord::default()],
        ));
        let mux_limits = fixture.context.mux_limits;
        (
            fixture.server_send.take().unwrap(),
            fixture.server_recv.take().unwrap(),
            Box::pin(async move {
                run_client_udp_stream(
                    send,
                    recv,
                    stream_id,
                    0,
                    PathId(0),
                    next_carrier_path_instance_id(),
                    limits,
                    mux_limits,
                    8,
                    state,
                    receivers,
                    frames,
                    None,
                )
                .await;
                Ok(())
            }),
        )
    };
    let observed_commands = commands.clone();
    let actor = tokio::spawn(async move {
        let mut stream_loop = stream_loop;
        // The test root future need not be constrained; a spawned task is.
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        std::future::poll_fn(|cx| {
            assert!(stream_loop.as_mut().poll(cx).is_pending());
            assert_eq!(
                observed_commands.control_queue_len_for_test(),
                1,
                "exhausted actor must yield before taking queued control",
            );
            assert_eq!(observed_commands.pending_bytes(), debt);
            assert_eq!(observed_commands.writer_pending_bytes(), 0);
            Poll::Ready(())
        })
        .await;
        // Keep the same future and real task waker. No new queue publication
        // is needed to resume the already queued work after the checkpoint.
        let result = stream_loop.await;
        assert_eq!(observed_commands.pending_bytes(), 0);
        assert_eq!(observed_commands.writer_pending_bytes(), 0);
        result
    });
    assert_eq!(
        udp_path_read_frame(&mut peer_recv, limits).await.unwrap(),
        priority,
    );
    assert_eq!(
        udp_path_read_frame(&mut peer_recv, limits).await.unwrap(),
        data,
    );
    if server {
        udp_path_write_frame(&mut peer_send, &Frame::StreamDetach { stream_id }, limits)
            .await
            .unwrap();
    } else {
        commands
            .send_control(ReliablePathCommand::CloseStream(stream_id))
            .await
            .unwrap();
    }
    actor.await.unwrap().unwrap();
    assert!(!fixture._client_connection.is_closed());
    assert!(!fixture._server_connection.is_closed());
}

#[tokio::test]
async fn client_quic_priority_shortcut_cooperates_before_dequeue() {
    tokio::time::timeout(
        Duration::from_secs(5),
        quic_priority_actor_yields_before_dequeue(false),
    )
    .await
    .expect("client priority checkpoint and continuation watchdog");
}

#[tokio::test]
async fn server_quic_priority_shortcut_cooperates_before_dequeue() {
    tokio::time::timeout(
        Duration::from_secs(5),
        quic_priority_actor_yields_before_dequeue(true),
    )
    .await
    .expect("server priority checkpoint and continuation watchdog");
}

#[tokio::test]
async fn server_quic_unavailable_datagram_opens_preserve_native_sibling_and_refusal_history() {
    use crate::protocol::{DatagramFlowId, DatagramId};
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture =
            ServerUdpTerminalWriterFixture::open_with_max_streams(StreamId(965), Some(2)).await;
        let backend = Arc::new(ScriptedQuicDatagramBackend::default());
        fixture.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));
        let limits = fixture.context.codec_limits;
        let sibling = DatagramFlowId(1);
        let (mut client_send, mut client_recv) =
            fixture._client_connection.open_bi().await.unwrap();
        udp_path_write_frame(
            &mut client_send,
            &Frame::OpenDatagramFlow {
                flow_id: sibling,
                target: TargetAddr::Ip("127.0.0.1:90".parse().unwrap()),
            },
            limits,
        )
        .await
        .unwrap();
        let (server_send, server_recv) = fixture._server_connection.accept_bi().await.unwrap();
        let actor = tokio::spawn(handle_server_udp_bidi_stream(
            server_send,
            server_recv,
            fixture.context.clone(),
            fixture.session_id,
            fixture.path_id,
            fixture._path_registration.clone(),
        ));

        // Native DATA is submitted before reading its CLOSE, because receipt
        // of the refusal correctly forbids future native DATA on that ID.
        // Resolve each first OPEN before issuing its tombstone repeat; pending
        // duplicate groups are separately tested with an explicitly held target.
        for (ordinal, port) in [84_u16, 85, 84].into_iter().enumerate() {
            let flow_id = DatagramFlowId(100 + ordinal as u64);
            let open = Frame::OpenDatagramFlow {
                flow_id,
                target: TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], port))),
            };
            for frame in [
                open.clone(),
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(1000),
                    ttl_ms: 30_000,
                    payload: Bytes::from_static(b"in-flight refused native payload"),
                },
                Frame::DatagramFeedback {
                    flow_id,
                    received: vec![OffsetRange { start: 0, end: 1 }],
                },
            ] {
                udp_path_write_frame(&mut client_send, &frame, limits)
                    .await
                    .unwrap();
            }
            assert_eq!(
                udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
                Frame::DatagramClose { flow_id }
            );
            udp_path_write_frame(&mut client_send, &open, limits)
                .await
                .unwrap();
            assert_eq!(
                udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
                Frame::DatagramClose { flow_id }
            );
        }
        // Three settled refusals evict 100 from the exact two-entry LRU. Its
        // subsequent OPEN must be silent and must not redial. The separate
        // already_decoded_datagram_open_observes_later_refusal_eviction_as_terminal
        // native fixture retains the predecoded-frame/eviction race proof.
        for frame in [
            Frame::OpenDatagramFlow {
                flow_id: DatagramFlowId(100),
                target: TargetAddr::Ip("127.0.0.1:84".parse().unwrap()),
            },
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(100),
                received: vec![OffsetRange { start: 0, end: 1 }],
            },
            Frame::Ping { nonce: 965 },
        ] {
            udp_path_write_frame(&mut client_send, &frame, limits)
                .await
                .unwrap();
        }
        assert_eq!(
            udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::Pong { nonce: 965 }
        );
        assert_eq!(
            backend.opens_for(84),
            2,
            "evicted native refusal never reopens"
        );
        assert_eq!(backend.opens_for(85), 1);

        let payload = Bytes::from_static(
            b"complete native sibling payload after target and attachment refusals",
        );
        udp_path_write_frame(
            &mut client_send,
            &Frame::DatagramData {
                flow_id: sibling,
                datagram_id: DatagramId(7),
                ttl_ms: 30_000,
                payload: payload.clone(),
            },
            limits,
        )
        .await
        .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::DatagramFeedback {
                flow_id: sibling,
                received: vec![OffsetRange { start: 7, end: 8 }],
            }
        );
        assert_eq!(
            &*backend.received.lock().unwrap(),
            &[(sibling, DatagramId(7), payload)]
        );
        assert_eq!(backend.opens_for(90), 1);
        assert_eq!(
            backend.feedback.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert!(!fixture._client_connection.is_closed());

        for flow_id in [
            DatagramFlowId(100),
            DatagramFlowId(101),
            DatagramFlowId(102),
            sibling,
        ] {
            udp_path_write_frame(&mut client_send, &Frame::DatagramClose { flow_id }, limits)
                .await
                .unwrap();
        }
        udp_path_finish_stream(&mut client_send).await.unwrap();
        actor.await.unwrap().unwrap();
        // A fresh stream on the same connection still works after teardown.
        let (mut ping_send, mut ping_recv) = fixture._client_connection.open_bi().await.unwrap();
        udp_path_write_frame(&mut ping_send, &Frame::Ping { nonce: 966 }, limits)
            .await
            .unwrap();
        let (send, recv) = fixture._server_connection.accept_bi().await.unwrap();
        handle_server_udp_bidi_stream(
            send,
            recv,
            fixture.context.clone(),
            fixture.session_id,
            fixture.path_id,
            fixture._path_registration.clone(),
        )
        .await
        .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut ping_recv, limits).await.unwrap(),
            Frame::Pong { nonce: 966 }
        );
        assert!(!fixture._client_connection.is_closed());
    })
    .await
    .expect("flow-local QUIC refusal, native sibling and bounded-history watchdog");
}

struct GatedQuicOpen {
    request: ServerDatagramOpenRequest,
    result:
        tokio::sync::oneshot::Sender<Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>>,
}
struct GatedQuicOpenBackend(mpsc::Sender<GatedQuicOpen>);
impl ServerDatagramPortBackend for GatedQuicOpenBackend {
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
            let (result, receiver) = tokio::sync::oneshot::channel();
            self.0
                .send(GatedQuicOpen { request, result })
                .await
                .map_err(|_| ServerDatagramOpenError::attachment_unavailable())?;
            receiver
                .await
                .map_err(|_| ServerDatagramOpenError::attachment_unavailable())?
        })
    }
}
fn accept_gated_quic_open(
    open: GatedQuicOpen,
) -> mpsc::Receiver<crate::runtime::path::ServerDatagramWorkerMessage> {
    let (requests, receiver) = mpsc::channel(8);
    let flow = open.request.carrier.accept_for_test(
        open.request.flow_id,
        requests,
        Arc::new(tokio::sync::Semaphore::new(9)),
    );
    assert!(open.result.send(Ok(flow)).is_ok());
    receiver
}

#[tokio::test]
async fn server_quic_pending_duplicate_group_preserves_first_target_and_control() {
    use crate::protocol::DatagramFlowId;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = ServerUdpTerminalWriterFixture::open(StreamId(985)).await;
        let backend = Arc::new(ScriptedQuicDatagramBackend::default());
        backend
            .block_first_reject
            .store(true, std::sync::atomic::Ordering::Relaxed);
        fixture.context.datagrams = Some(ServerDatagramPort::new(backend.clone()));
        let limits = fixture.context.codec_limits;
        let flow_id = DatagramFlowId(81);
        let (mut send, mut recv) = fixture._client_connection.open_bi().await.unwrap();
        let first = Frame::OpenDatagramFlow {
            flow_id,
            target: TargetAddr::Ip("127.0.0.1:81".parse().unwrap()),
        };
        udp_path_write_frame(&mut send, &first, limits)
            .await
            .unwrap();
        let (server_send, server_recv) = fixture._server_connection.accept_bi().await.unwrap();
        let actor = tokio::spawn(handle_server_udp_bidi_stream(
            server_send,
            server_recv,
            fixture.context.clone(),
            fixture.session_id,
            fixture.path_id,
            fixture._path_registration.clone(),
        ));
        backend.first_reject_entered.notified().await;
        for frame in [
            first.clone(),
            Frame::OpenDatagramFlow {
                flow_id,
                target: TargetAddr::Ip("127.0.0.1:99".parse().unwrap()),
            },
            Frame::Ping { nonce: 985 },
        ] {
            udp_path_write_frame(&mut send, &frame, limits)
                .await
                .unwrap();
        }
        assert_eq!(
            udp_path_read_frame(&mut recv, limits).await.unwrap(),
            Frame::Pong { nonce: 985 },
            "control passes pending target and overlapping OPENs"
        );
        assert_eq!(backend.opens_for(81), 1);
        assert_eq!(backend.opens_for(99), 0);
        backend.release_first_reject.notify_one();
        assert_eq!(
            udp_path_read_frame(&mut recv, limits).await.unwrap(),
            Frame::DatagramClose { flow_id }
        );
        // A resolved repeat has its own response; an extra close from the
        // pending group would be caught before the following reliable Pong.
        udp_path_write_frame(&mut send, &first, limits)
            .await
            .unwrap();
        udp_path_write_frame(&mut send, &Frame::Ping { nonce: 986 }, limits)
            .await
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut recv, limits).await.unwrap(),
            Frame::DatagramClose { flow_id }
        );
        assert_eq!(
            udp_path_read_frame(&mut recv, limits).await.unwrap(),
            Frame::Pong { nonce: 986 }
        );
        assert_eq!(backend.opens_for(81), 1);
        udp_path_write_frame(&mut send, &Frame::DatagramClose { flow_id }, limits)
            .await
            .unwrap();
        udp_path_finish_stream(&mut send).await.unwrap();
        actor.await.unwrap().unwrap();
        assert!(!fixture._client_connection.is_closed());
    })
    .await
    .expect("QUIC pending OPEN coalescing/control watchdog");
}

#[tokio::test]
async fn server_quic_fin_or_close_cancels_unanswered_pending_open_without_public_response() {
    use crate::protocol::DatagramFlowId;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = ServerUdpTerminalWriterFixture::open(StreamId(987)).await;
        let (opens, mut opening) = mpsc::channel(1);
        fixture.context.datagrams = Some(ServerDatagramPort::new(Arc::new(GatedQuicOpenBackend(opens))));
        let limits = fixture.context.codec_limits;
        for close_frame in [false, true] {
        let flow_id = DatagramFlowId(if close_frame { 989 } else { 987 });
        let (mut send, mut recv) = fixture._client_connection.open_bi().await.unwrap();
        udp_path_write_frame(&mut send, &Frame::OpenDatagramFlow { flow_id, target: TargetAddr::Ip("127.0.0.1:90".parse().unwrap()) }, limits).await.unwrap();
        let (server_send, server_recv) = fixture._server_connection.accept_bi().await.unwrap();
        let actor = tokio::spawn(handle_server_udp_bidi_stream(server_send, server_recv, fixture.context.clone(), fixture.session_id, fixture.path_id, fixture._path_registration.clone()));
        let pending = opening.recv().await.unwrap();
        if close_frame {
            udp_path_write_frame(&mut send, &Frame::DatagramClose { flow_id }, limits).await.unwrap();
        }
        udp_path_finish_stream(&mut send).await.unwrap();
        actor.await.unwrap().unwrap();
        assert!(pending.result.is_closed(), "EOF drops exact retained setup instead of awaiting its result");
        let result = udp_path_read_frame(&mut recv, limits).await;
        assert!(matches!(&result, Err(RuntimeError::QuicCarrier(crate::transport::quic::QuicCarrierError::H3Stream(h3::error::StreamError::RemoteTerminate { code }))) if *code == h3::error::Code::H3_REQUEST_CANCELLED), "unanswered abandoned OPEN must not trigger default404: {result:?}");
        assert!(opening.try_recv().is_err());
        assert!(!fixture._client_connection.is_closed());
        assert_eq!(fixture.attached_output_count(), 1);
        }
    }).await.expect("QUIC OPEN plus actual native FIN watchdog");
}

#[tokio::test]
async fn server_quic_original_decoder_custody_expires_while_target_open_stays_pending() {
    use crate::protocol::{DatagramFlowId, DatagramId};
    use crate::runtime::path::quic::datagram::{
        ServerUdpDatagramStreamContext, run_server_udp_datagram_actor,
    };
    use crate::runtime::path::received::{InputInbox, PathFrameReceiver, ReceivedPathFrame};
    use crate::runtime::path::{ServerDatagramSendOutcome, ServerDatagramWorkerMessage};
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = ServerUdpTerminalWriterFixture::open(StreamId(988)).await;
        let (opens, mut opening) = mpsc::channel(1);
        fixture.context.datagrams = Some(ServerDatagramPort::new(Arc::new(GatedQuicOpenBackend(
            opens,
        ))));
        let limits = fixture.context.codec_limits;
        let flow_id = DatagramFlowId(988);
        let target: TargetAddr = TargetAddr::Ip("127.0.0.1:90".parse().unwrap());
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
        let domain = fixture
            .context
            .reliable_streams
            .session_execution_domain(fixture.session_id)
            .unwrap();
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
        let (source, frames) = mpsc::channel(1);
        let inbox = InputInbox::new(1, limits.max_payload_bytes);
        let context = fixture.context.clone();
        let actor = tokio::spawn(async move {
            domain
                .wrap(run_server_udp_datagram_actor(
                    server_send,
                    PathFrameReceiver::new(frames),
                    context,
                    stream_context,
                ))
                .await
        });
        let blocked = opening.recv().await.unwrap();
        let data = |id, ttl_ms, payload| {
            ReceivedPathFrame::decoded_at(
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(id),
                    ttl_ms,
                    payload: Bytes::from_static(payload),
                },
                Some(tokio::time::Instant::now()),
            )
        };
        let original = inbox
            .admit(data(0, 1_000, b"expire in original decoder custody"))
            .unwrap();
        let ReceivedPathFrame::Datagram(original_data) = &original else {
            unreachable!()
        };
        let deadline = original_data.expires_at;
        source.send(Ok(original)).await.unwrap();
        source
            .send(Ok(ReceivedPathFrame::Frame(Frame::Ping { nonce: 988 })))
            .await
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::Pong { nonce: 988 }
        );
        assert!(
            inbox
                .admit(data(1, 30_000, b"cannot exceed original inbox bound"))
                .is_none()
        );
        tokio::time::sleep_until(deadline).await;
        loop {
            if inbox
                .admit(data(1, 30_000, b"credit probe dropped locally"))
                .is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            !blocked.result.is_closed(),
            "DATA expiry cannot cancel healthy setup"
        );
        let fresh = inbox
            .admit(data(2, 30_000, b"fresh full payload after queued expiry"))
            .unwrap();
        let ReceivedPathFrame::Datagram(fresh_data) = &fresh else {
            unreachable!()
        };
        let original_deadline = fresh_data.expires_at;
        source.send(Ok(fresh)).await.unwrap();
        source
            .send(Ok(ReceivedPathFrame::Frame(Frame::Ping { nonce: 989 })))
            .await
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::Pong { nonce: 989 }
        );
        let mut worker = accept_gated_quic_open(blocked);
        let ServerDatagramWorkerMessage::Request {
            request,
            expires_at,
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("fresh retained request");
        };
        assert_eq!(request.datagram_id, DatagramId(2));
        assert_eq!(
            request.payload,
            Bytes::from_static(b"fresh full payload after queued expiry")
        );
        assert_eq!(
            expires_at, original_deadline,
            "setup and actor handoff preserve one deadline"
        );
        assert!(worker.try_recv().is_err(), "expired DATA never submitted");
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        assert_eq!(
            udp_path_read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::DatagramFeedback {
                flow_id,
                received: vec![OffsetRange { start: 2, end: 3 }]
            }
        );
        source
            .send(Ok(ReceivedPathFrame::Frame(Frame::DatagramClose {
                flow_id,
            })))
            .await
            .unwrap();
        actor.await.unwrap().unwrap();
    })
    .await
    .expect("QUIC retained decoder deadline and original shared custody watchdog");
}

#[tokio::test]
async fn server_quic_predecoded_open_after_refusal_eviction_never_redials_or_publishes_http_success()
 {
    use crate::protocol::DatagramFlowId;
    use crate::runtime::path::quic::datagram::{
        ServerUdpDatagramStreamContext, run_server_udp_datagram_actor,
    };
    use crate::runtime::path::received::PathFrameReceiver;
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut fixture = ServerUdpTerminalWriterFixture::open_with_max_streams(StreamId(990), Some(1)).await;
        let (opens, mut opening) = mpsc::channel(1);
        fixture.context.datagrams = Some(ServerDatagramPort::new(Arc::new(GatedQuicOpenBackend(opens))));
        let limits = fixture.context.codec_limits;
        let flow_id = DatagramFlowId(990);
        let target: TargetAddr = TargetAddr::Ip("127.0.0.1:90".parse().unwrap());
        let (mut client_send, mut client_recv) = fixture._client_connection.open_bi().await.unwrap();
        let successor = DatagramFlowId(991);
        for frame in [Frame::OpenDatagramFlow { flow_id, target: target.clone() }, Frame::OpenDatagramFlow { flow_id: successor, target: TargetAddr::Ip("127.0.0.1:91".parse().unwrap()) }] {
            udp_path_write_frame(&mut client_send, &frame, limits).await.unwrap();
        }
        udp_path_finish_stream(&mut client_send).await.unwrap();
        let (mut server_send, mut server_recv) = fixture._server_connection.accept_bi().await.unwrap();
        let decoded_open = udp_path_read_frame(&mut server_recv, limits).await.unwrap();
        assert!(matches!(decoded_open, Frame::OpenDatagramFlow { .. }));
        assert!(matches!(udp_path_read_frame(&mut server_recv, limits).await.unwrap(), Frame::OpenDatagramFlow { flow_id: id, .. } if id == successor));
        let bound = fixture.context.max_udp_flows_per_session;
        crate::runtime::path::quic::io::udp_path_retain_datagram_denial(&mut server_send, flow_id, None, bound).unwrap();
        crate::runtime::path::quic::io::udp_path_retain_datagram_denial(&mut server_send, successor, Some(flow_id), bound).unwrap();
        assert!(server_send.datagram_flow_is_terminal(flow_id));
        assert!(!server_send.datagram_flow_is_terminal(successor));
        // The Rust OPEN value survived exact native refusal eviction. Pass it
        // to the real actor with the receiver at EOF: numeric runtime cache
        // absence must never revive that already-decoded target operation.
        let (source, frames) = mpsc::channel(1);
        drop(source);
        let domain = fixture.context.reliable_streams.session_execution_domain(fixture.session_id).unwrap();
        let stream_context = ServerUdpDatagramStreamContext {
            session_id: fixture.session_id,
            carrier_authority: fixture.context.reliable_streams.datagram_carrier_authority(&fixture._path_registration).unwrap(),
            flow_id, target,
        };
        domain.wrap(run_server_udp_datagram_actor(server_send, PathFrameReceiver::new(frames), fixture.context.clone(), stream_context)).await.unwrap();
        assert!(opening.try_recv().is_err(), "terminal OPEN cannot start target acquisition");
        let result = udp_path_read_frame(&mut client_recv, limits).await;
        assert!(matches!(&result, Err(RuntimeError::QuicCarrier(crate::transport::quic::QuicCarrierError::H3Stream(h3::error::StreamError::RemoteTerminate { code }))) if *code == h3::error::Code::H3_REQUEST_CANCELLED), "retired unanswered setup must cancel: {result:?}");
        assert!(!fixture._client_connection.is_closed());
    }).await.expect("already-decoded terminal initial OPEN watchdog");
}

#[path = "tests_server_datagram_duplex.rs"]
mod datagram_duplex_tests;
