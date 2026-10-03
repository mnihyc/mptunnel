use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Clone, Debug, PartialEq, Eq)]
struct StandbyDecodedOpen {
    session: SessionId,
    flow: DatagramFlowId,
    target: TargetAddr,
    ingress: crate::runtime::path::ServerMppIngress,
}

// One fixed observation per actual listener, plus counters. The wrapper only
// observes authenticated decoded OPEN and delegates to the same real service;
// native TCP pool establishment alone cannot increment either counter.
#[derive(Default)]
struct StandbyOpens {
    first: std::sync::Mutex<Option<StandbyDecodedOpen>>,
    decoded: AtomicUsize,
    accepted: AtomicUsize,
    changed: tokio::sync::Notify,
}

impl StandbyOpens {
    fn identity(&self) -> StandbyDecodedOpen {
        self.first
            .lock()
            .unwrap()
            .clone()
            .expect("actual decoded OPEN")
    }
    fn assert_absent(&self) {
        assert_eq!(self.decoded.load(Ordering::Acquire), 0, "no B decoded OPEN");
        assert_eq!(
            self.accepted.load(Ordering::Acquire),
            0,
            "no B accepted attachment"
        );
        assert!(self.first.lock().unwrap().is_none());
    }
    async fn wait_accepted(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.accepted.load(Ordering::Acquire) != 0 {
                return;
            }
            changed.await;
        }
    }
}

struct StandbyObservedPort {
    inner: crate::runtime::path::ServerDatagramPort,
    observed: Arc<StandbyOpens>,
}

impl crate::runtime::path::ServerDatagramPortBackend for StandbyObservedPort {
    fn open<'a>(
        &'a self,
        request: crate::runtime::path::ServerDatagramOpenRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        crate::runtime::path::AcceptedServerDatagramFlow,
                        crate::runtime::path::ServerDatagramOpenError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let identity = StandbyDecodedOpen {
                session: request.session_id,
                flow: request.flow_id,
                target: request.target.clone(),
                ingress: request.ingress.clone(),
            };
            assert_eq!(identity.session, identity.ingress.session_id());
            {
                let mut first = self.observed.first.lock().unwrap();
                if let Some(first) = first.as_ref() {
                    assert_eq!(first, &identity, "repeated OPEN retains exact source/flow");
                } else {
                    *first = Some(identity.clone());
                }
            }
            self.observed.decoded.fetch_add(1, Ordering::AcqRel);
            self.observed.changed.notify_one();
            let result = self.inner.open(request).await;
            if let Ok(accepted) = &result {
                assert_eq!(accepted.flow_id(), identity.flow);
                self.observed.accepted.fetch_add(1, Ordering::AcqRel);
                self.observed.changed.notify_one();
            }
            result
        })
    }

    fn retire_session(&self, session: SessionId) {
        self.inner.retire_session(session);
    }
}

#[derive(Default)]
struct StandbyTargetSockets(AtomicUsize);
impl crate::transport::NativeSocketConfigurator for StandbyTargetSockets {
    fn configure_tcp(
        &self,
        socket: &tokio::net::TcpSocket,
        request: crate::transport::NativeSocketRequest,
    ) -> std::io::Result<()> {
        crate::transport::SystemNativeSocketConfigurator.configure_tcp(socket, request)
    }
    fn configure_udp(
        &self,
        socket: &std::net::UdpSocket,
        request: crate::transport::NativeSocketRequest,
    ) -> std::io::Result<()> {
        crate::transport::SystemNativeSocketConfigurator.configure_udp(socket, request)?;
        if request.purpose == crate::transport::NativeEgressPurpose::Target {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }
}

// Aborting a test or its deadline must not detach fixture tasks. Normal cleanup
// also awaits each handle; runtime teardown owns cancellation after a panic.
struct StandbyTask<T>(tokio::task::JoinHandle<T>);
impl<T> Drop for StandbyTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
impl<T> StandbyTask<T> {
    async fn stop(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

// One fixed copy chunk in each direction, plus the two sockets' native buffers.
// A paused reverse leg retains this chunk and stops reading, propagating TCP
// backpressure. This is fixture custody, not a Product queue/policy parameter.
const STANDBY_COPY_BYTES: usize = 8192;

enum StandbyReturnControl {
    DropDatagrams(Arc<AtomicBool>),
    PauseStream(mpsc::Sender<(bool, oneshot::Sender<()>)>),
}

struct StandbyReturnGate {
    control: StandbyReturnControl,
    affected_bytes: Arc<AtomicUsize>,
    notice: Arc<tokio::sync::Notify>,
}

impl StandbyReturnGate {
    async fn set_blocked(&self, blocked: bool) {
        match &self.control {
            StandbyReturnControl::DropDatagrams(flag) => flag.store(blocked, Ordering::Release),
            StandbyReturnControl::PauseStream(commands) => {
                let (accepted, applied) = oneshot::channel();
                commands
                    .send((blocked, accepted))
                    .await
                    .expect("live reverse controller");
                applied
                    .await
                    .expect("reverse controller applied pause before target reply");
            }
        }
    }

    async fn wait_effect(&self) {
        while self.affected_bytes.load(Ordering::Acquire) == 0 {
            self.notice.notified().await;
        }
    }
}

async fn standby_copy_forward<W: tokio::io::AsyncWrite + Unpin>(
    mut reader: tokio::net::tcp::OwnedReadHalf,
    mut writer: W,
) -> std::io::Result<()> {
    let mut buffer = [0u8; STANDBY_COPY_BYTES];
    loop {
        let bytes = reader.read(&mut buffer).await?;
        if bytes == 0 {
            return writer.shutdown().await;
        }
        writer.write_all(&buffer[..bytes]).await?;
    }
}

async fn standby_copy_reverse<W: tokio::io::AsyncWrite + Unpin>(
    mut reader: tokio::net::tcp::OwnedReadHalf,
    mut writer: W,
    mut commands: mpsc::Receiver<(bool, oneshot::Sender<()>)>,
    held_bytes: Arc<AtomicUsize>,
    notice: Arc<tokio::sync::Notify>,
) -> std::io::Result<()> {
    let mut buffer = [0u8; STANDBY_COPY_BYTES];
    let (mut start, mut end, mut paused) = (0, 0, false);
    loop {
        // A pause acknowledgement fences all later writes. If a write was
        // partially accepted earlier, its exact remaining suffix stays here.
        // No write_all future is cancelled and no ordered byte is discarded.
        if paused && start < end {
            held_bytes.store(end - start, Ordering::Release);
            notice.notify_one();
            let Some((next, accepted)) = commands.recv().await else {
                return Ok(());
            };
            paused = next;
            let _ = accepted.send(());
            continue;
        }
        if start == end {
            tokio::select! {
                biased;
                command = commands.recv() => {
                    let Some((next, accepted)) = command else { return Ok(()); };
                    paused = next;
                    let _ = accepted.send(());
                }
                bytes = reader.read(&mut buffer) => {
                    end = bytes?;
                    start = 0;
                    if end == 0 { return writer.shutdown().await; }
                }
            }
        } else {
            tokio::select! {
                biased;
                command = commands.recv() => {
                    let Some((next, accepted)) = command else { return Ok(()); };
                    paused = next;
                    let _ = accepted.send(());
                }
                bytes = writer.write(&buffer[start..end]) => {
                    let bytes = bytes?;
                    if bytes == 0 { return Err(std::io::ErrorKind::WriteZero.into()); }
                    start += bytes;
                }
            }
        }
    }
}

async fn standby_primary_proxy(
    underlay: UnderlayProtocol,
    upstream: SocketAddr,
) -> (PathSpec, StandbyReturnGate, StandbyTask<()>) {
    let affected_bytes = Arc::new(AtomicUsize::new(0));
    let notice = Arc::new(tokio::sync::Notify::new());
    match underlay {
        UnderlayProtocol::Tcp => {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (commands, received) = mpsc::channel(1);
            let held = affected_bytes.clone();
            let notify = notice.clone();
            let task = tokio::spawn(async move {
                // The configured primary has exactly one native TCP member.
                let (client, _) = listener.accept().await.unwrap();
                let server = TcpStream::connect(upstream).await.unwrap();
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::try_join!(
                    standby_copy_forward(client_read, server_write),
                    standby_copy_reverse(server_read, client_write, received, held, notify),
                )
                .expect("ordered TCP proxy transfer");
            });
            let path = format!(
                "tcp://{address}?max-tcp-carriers=1&initial-srtt-s=0.01&initial-rate-mbps=100"
            )
            .parse()
            .unwrap();
            (
                path,
                StandbyReturnGate {
                    control: StandbyReturnControl::PauseStream(commands),
                    affected_bytes,
                    notice,
                },
                StandbyTask(task),
            )
        }
        UnderlayProtocol::Udp => {
            let front = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let address = front.local_addr().unwrap();
            let back = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let drop_return = Arc::new(AtomicBool::new(false));
            let gate = drop_return.clone();
            let affected = affected_bytes.clone();
            let notify = notice.clone();
            let task = tokio::spawn(async move {
                let mut client = None;
                let mut request = [0u8; 65_536];
                let mut response = [0u8; 65_536];
                loop {
                    tokio::select! {
                        packet = front.recv_from(&mut request) => {
                            let (len, source) = packet.unwrap();
                            client = Some(source);
                            back.send_to(&request[..len], upstream).await.unwrap();
                        }
                        packet = back.recv_from(&mut response) => {
                            let (len, _) = packet.unwrap();
                            if gate.load(Ordering::Acquire) {
                                affected.fetch_add(len, Ordering::AcqRel);
                                notify.notify_one();
                            } else if let Some(client) = client {
                                front.send_to(&response[..len], client).await.unwrap();
                            }
                        }
                    }
                }
            });
            let path = format!("quic://{address}?initial-srtt-s=0.01&initial-rate-mbps=100")
                .parse()
                .unwrap();
            (
                path,
                StandbyReturnGate {
                    control: StandbyReturnControl::DropDatagrams(drop_return),
                    affected_bytes,
                    notice,
                },
                StandbyTask(task),
            )
        }
    }
}

async fn standby_path(underlay: UnderlayProtocol) -> PathSpec {
    match underlay {
        UnderlayProtocol::Tcp => reserve_tcp_path().await,
        UnderlayProtocol::Udp => reserve_udp_path().await,
    }
}

async fn standby_server(
    path: PathSpec,
    ordinal: usize,
    mut paths: crate::runtime::path::ServerPathContext,
    observed: Arc<StandbyOpens>,
) -> tokio::task::JoinHandle<Result<(), RuntimeError>> {
    paths.datagrams = Some(crate::runtime::path::ServerDatagramPort::new(Arc::new(
        StandbyObservedPort {
            inner: paths.datagrams.take().expect("real datagram service"),
            observed,
        },
    )));
    let local = ServerLocalPath::new(ordinal, path.clone());
    match path.underlay {
        UnderlayProtocol::Tcp => {
            let listener = bind_listener(&path).await.unwrap();
            tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                handle_server_path(stream, local, paths).await
            })
        }
        UnderlayProtocol::Udp => {
            let endpoint = bind_server_udp_endpoint(&path, &paths).await.unwrap();
            tokio::spawn(run_server_udp_listener(endpoint, local, paths))
        }
    }
}

fn standby_configured_key(
    context: &ClientPathContext,
    underlay: UnderlayProtocol,
    ordinal: usize,
) -> RelayPathKey {
    let ordinals = match underlay {
        UnderlayProtocol::Tcp => &context.tcp_path_ordinals,
        UnderlayProtocol::Udp => &context.udp_path_ordinals,
    };
    assert_eq!(
        ordinals.iter().filter(|value| **value == ordinal).count(),
        1,
        "one configured member for this endpoint"
    );
    let key = RelayPathKey {
        underlay,
        index: ordinals.iter().position(|value| *value == ordinal).unwrap(),
    };
    assert_eq!(context.relay_path_config_ordinal(key), ordinal);
    assert_eq!(context.relay_path_member_ordinal(key), 0);
    key
}

fn standby_native_instance(
    context: &ClientPathContext,
    key: RelayPathKey,
) -> Option<crate::model::path::CarrierPathInstanceId> {
    let instance = {
        let health = context.health().lock().unwrap();
        match key.underlay {
            UnderlayProtocol::Tcp => health.tcp[key.index].path_instance_id(),
            UnderlayProtocol::Udp => health.udp[key.index].path_instance_id(),
        }
    };
    if key.underlay == UnderlayProtocol::Tcp {
        assert_eq!(
            instance,
            context.tcp_sessions[key.index].connection_instance_id(),
            "TCP health and real published native member agree"
        );
    }
    if let Some(instance) = instance {
        assert!(
            context.path_snapshot_for_carrier(key, instance).is_some(),
            "captured native incarnation belongs to this exact configured member"
        );
    }
    instance
}

// Two authenticated listener paths share the real server identity/flow owner.
// After ACK, QUIC drops whole encrypted return datagrams; TCP holds ordered
// encrypted bytes under backpressure. B stays cold behind its resolver gate.
async fn assert_flow_owned_standby_with_real_peer_and_target(
    drop_a_return: bool,
    asymmetric: bool,
    primary: UnderlayProtocol,
    alternate: UnderlayProtocol,
) {
    assert_flow_owned_standby_mode(drop_a_return, asymmetric, primary, alternate, true).await;
}

async fn assert_flow_owned_standby_mode(
    drop_a_return: bool,
    asymmetric: bool,
    primary: UnderlayProtocol,
    alternate: UnderlayProtocol,
    preparation_enabled: bool,
) {
    assert!(preparation_enabled || (drop_a_return && !asymmetric));
    tokio::time::timeout(FULL_STACK_RESPONSE_TIMEOUT,async {
        let target=UdpSocket::bind("127.0.0.1:0").await.unwrap();let target_addr=target.local_addr().unwrap();
        assert!(!asymmetric || (primary==UnderlayProtocol::Udp && alternate==UnderlayProtocol::Udp));
        let a=standby_path(primary).await;let b=standby_path(alternate).await;
        let sockets=Arc::new(StandbyTargetSockets::default());
        let ServerIdentityRuntime {paths,reliable_relay}=crate::runtime::node::server::new_identity_runtime_with_native_sockets(
            Vec::new(),OutboundConfig::Direct,DEFAULT_OUTBOUND_CONNECT_TIMEOUT,server_security(),MppPerformanceConfig::default(),ResourceLimits::default(),sockets.clone());
        let a_opens=Arc::new(StandbyOpens::default());let b_opens=Arc::new(StandbyOpens::default());
        let a_server=StandbyTask(standby_server(a.clone(),0,paths.clone(),a_opens.clone()).await);
        let b_server=StandbyTask(standby_server(b.clone(),1,paths,b_opens.clone()).await);
        let relay=StandbyTask(tokio::spawn(reliable_relay.unwrap().run()));
        let upstream:SocketAddr=format!("127.0.0.1:{}",a.endpoint.ports().first()).parse().unwrap();
        let (a_proxy,return_gate,proxy)=standby_primary_proxy(primary,upstream).await;
        let b=if asymmetric {format!("quic://127.0.0.1:{}?max-datagram-payload-bytes=512",b.endpoint.ports().first()).parse::<PathSpec>().unwrap()}else{b};
        let request=if asymmetric {Bytes::from(vec![0x51;1500])}else{Bytes::from_static(b"only-request")};
        let response_payload=if asymmetric {Bytes::from(vec![0x52;64])}else{Bytes::from_static(b"one-response")};
        let gated=Arc::new(GatedCarrierResolver::new(1));
        let context=ClientPathContext::new_with_carrier_network(vec![
            ClientPathConfig {name:"original".to_owned(),tls:crate::transport::encrypted::test_client_tls_config(),spec:a_proxy,security:security()},
            ClientPathConfig {name:"standby".to_owned(),tls:crate::transport::encrypted::test_client_tls_config(),spec:b,security:security()},
        ],ResourceLimits::default(),None,0,gated.clone()).unwrap();
        let primary_key=standby_configured_key(&context,primary,0);
        let alternate_key=standby_configured_key(&context,alternate,1);
        // TCP attachment opens consume members published by the application's
        // existing pool owner. Run it concurrently, without prewarming or
        // changing the held alternate resolver or request deadline.
        let tcp_pool=(!context.tcp_sessions.is_empty())
            .then(||StandbyTask(spawn_tcp_pool_reconciliation(&context)));
        let mut owner=OwnedDatagramAssociation::new(DatagramClientAssociation::new(context.clone()).await.unwrap(),TargetAddr::Ip(target_addr));
        if !preparation_enabled {owner.disable_standby_for_test();}
        assert!(matches!(owner.start(request.clone(),tokio::time::Instant::now()+FULL_STACK_RESPONSE_TIMEOUT,TrafficClass::RealtimeDatagram),Ok(None)));
        // Pin only the first ordinary payload route in this witness. Standby
        // still uses the complete production ranking/eligibility inventory.
        owner.initial_candidates_for_test(vec![primary_key]);
        let (acked,acknowledged)=oneshot::channel();let (delivery,mut delivered)=mpsc::channel(1);
        let actor=StandbyTask(tokio::spawn(async move {
            let mut acked=Some(acked);let mut submitted=false;
            loop {
                match owner.next_event().await {
                    OwnerEvent::RequestFinished(Ok(OwnedDatagramSendOutcome::Submitted))=>submitted=true,
                    OwnerEvent::RequestFinished(Err(error))|OwnerEvent::Terminal(error)=>panic!("fixture owner failed: {error}"),
                    _=>{},
                }
                if submitted&&owner.pending_requests_for_test()==0&&let Some(acked)=acked.take(){let _=acked.send(());}
                if owner.has_delivery(){
                    let identity=owner.selected_response_identity_for_test().unwrap();
                    let permit=delivery.reserve().await.unwrap();
                    owner.publish_delivery(permit,|payload|(identity,payload));
                }
            }
        }));
        let mut packet=[0u8;2048];let (len,peer)=target.recv_from(&mut packet).await.unwrap();assert_eq!(&packet[..len],request.as_ref());
        acknowledged.await.unwrap();
        // QUIC B has no reason to start when preparation is disabled. TCP B
        // may start independently through the still-running native pool owner.
        // Only positive cases require preparation/native work to hit this gate.
        if preparation_enabled {gated.wait_started().await;}
        a_opens.wait_accepted().await;
        assert_eq!(a_opens.decoded.load(Ordering::Acquire),1);
        assert_eq!(a_opens.accepted.load(Ordering::Acquire),1);
        let a_open=a_opens.identity();
        assert_eq!(a_open.session,context.session_id);
        assert_eq!(a_open.target,TargetAddr::Ip(target_addr));
        assert_eq!(a_open.ingress.underlay(),primary);
        b_opens.assert_absent();
        let original_instance=standby_native_instance(&context,primary_key).expect("request ACK crossed authenticated primary instance");
        assert!(standby_native_instance(&context,alternate_key).is_none(),"alternate native establishment is still held at configured ordinal1");
        assert_eq!(sockets.0.load(Ordering::Relaxed),1,"one target socket for retained logical flow");
        assert_eq!(context.telemetry_snapshot().datagram.io.to_peer_packets,1);
        // For TCP this awaits controller acknowledgement before generating the
        // target response, so no response byte can have crossed the pause fence.
        if drop_a_return {return_gate.set_blocked(true).await;}
        target.send_to(&response_payload,peer).await.unwrap();
        if drop_a_return {
            return_gate.wait_effect().await;
            assert!(matches!(delivered.try_recv(),Err(mpsc::error::TryRecvError::Empty)));
            gated.release();
        }
        if !preparation_enabled {
            // This is a finite absence observation, not permanent-loss proof.
            // Reuse the existing 2 s acquisition ceiling as the fixture window;
            // no new Product deadline, loss allowance, or retry budget is set.
            let until=tokio::time::Instant::now()+crate::runtime::datagram::UDP_PATH_HANDSHAKE_TIMEOUT;
            if alternate==UnderlayProtocol::Tcp {
                let mut changes=context.tcp_carrier_groups.subscribe();
                tokio::time::timeout_at(until,async {
                    loop {
                        let native=context.tcp_sessions[alternate_key.index].connection_instance_id();
                        let health=context.health().lock().unwrap().tcp[alternate_key.index].path_instance_id();
                        if native.is_some()&&native==health {break;}
                        changes.changed().await.expect("live pool publication channel");
                    }
                }).await.expect("independent healthy B TCP native establishment");
                let alternate_instance=standby_native_instance(&context,alternate_key).unwrap();
                assert_ne!(alternate_instance,original_instance);
            }
            assert!(tokio::time::timeout_at(until,delivered.recv()).await.is_err(),
                "disabled preparation must not recover the response through B during observation");
            b_opens.assert_absent();
            assert_eq!(sockets.0.load(Ordering::Relaxed),1);
            assert_eq!(context.telemetry_snapshot().datagram.io.to_peer_packets,1);
            return_gate.set_blocked(false).await;
            if primary==UnderlayProtocol::Tcp {
                // Every held encrypted byte remains ordered: the original must
                // reach the client before a later target response is generated.
                assert_eq!(delivered.recv().await.unwrap(),
                    ((a_open.flow,DatagramId(0),primary_key),response_payload.clone()));
            }
            let restored=Bytes::from_static(b"distinct-response-after-primary-restoration");
            target.send_to(&restored,peer).await.unwrap();
            if primary==UnderlayProtocol::Tcp {
                assert_eq!(delivered.recv().await.unwrap(),
                    ((a_open.flow,DatagramId(1),primary_key),restored.clone()));
            } else {
                // DATAGRAM is unreliable: unblocking A does not replay the
                // dropped original. A late original still in native custody
                // may arrive, but at most these two distinct target IDs exist.
                let first=delivered.recv().await.unwrap();
                if first.0.1==DatagramId(0) {
                    assert_eq!(first,((a_open.flow,DatagramId(0),primary_key),response_payload.clone()));
                    assert_eq!(delivered.recv().await.unwrap(),
                        ((a_open.flow,DatagramId(1),primary_key),restored.clone()));
                } else {
                    assert_eq!(first,((a_open.flow,DatagramId(1),primary_key),restored.clone()));
                }
            }
            assert_eq!(standby_native_instance(&context,primary_key),Some(original_instance),
                "restoration uses the original authenticated A incarnation");
            if alternate==UnderlayProtocol::Udp {
                assert!(standby_native_instance(&context,alternate_key).is_none());
            }
            b_opens.assert_absent();
        } else {
            let response=delivered.recv().await.unwrap();
            let expected_source=if drop_a_return {alternate_key}else{primary_key};
            assert_eq!(response,((a_open.flow,DatagramId(0),expected_source),response_payload));
        }
        if drop_a_return && preparation_enabled {
            b_opens.wait_accepted().await;
            assert_eq!(b_opens.decoded.load(Ordering::Acquire),1);
            assert_eq!(b_opens.accepted.load(Ordering::Acquire),1);
            let b_open=b_opens.identity();
            assert_eq!(b_open.session,a_open.session);
            assert_eq!(b_open.flow,a_open.flow);
            assert_eq!(b_open.target,a_open.target);
            assert_eq!(b_open.ingress.underlay(),alternate);
            assert_ne!(b_open.ingress.path_instance_id(),a_open.ingress.path_instance_id(),
                "server observes distinct actual authenticated native incarnations");
            let alternate_instance=standby_native_instance(&context,alternate_key).expect("return reached real independently authenticated alternate");
            assert_ne!(alternate_instance,original_instance,"process-unique native lifetimes are distinct");
            assert!(return_gate.affected_bytes.load(Ordering::Acquire)>0);
            if primary==UnderlayProtocol::Tcp {
                assert!(return_gate.affected_bytes.load(Ordering::Acquire)<=STANDBY_COPY_BYTES,"paused reverse custody is at most one fixed chunk");
            }
        } else if preparation_enabled {
            assert!(standby_native_instance(&context,alternate_key).is_none(),"primary responds while alternate acquisition is still deliberately held");
            b_opens.assert_absent();
        }
        if drop_a_return {
            assert!(return_gate.affected_bytes.load(Ordering::Acquire)>0);
            if primary==UnderlayProtocol::Tcp {
                assert!(return_gate.affected_bytes.load(Ordering::Acquire)<=STANDBY_COPY_BYTES);
            }
        }
        assert_eq!(a_opens.decoded.load(Ordering::Acquire),1);
        assert_eq!(a_opens.accepted.load(Ordering::Acquire),1);
        assert_eq!(context.telemetry_snapshot().datagram.io.to_peer_packets,1,"standby sends OPEN, never the ACKed request");
        assert_eq!(sockets.0.load(Ordering::Relaxed),1,"standby must reuse original target socket");
        assert!(matches!(target.try_recv_from(&mut packet),Err(error) if error.kind()==std::io::ErrorKind::WouldBlock));
        // Restoration preserves every held TCP suffix. Only explicit test
        // teardown below closes the sockets; no arbitrary TCP bytes were lost.
        if drop_a_return {return_gate.set_blocked(false).await;}
        actor.stop().await;
        assert_eq!(context.telemetry_snapshot().datagram.flows.active,0,
            "awaiting actor cancellation releases its Product lifetime");
        if let Some(tcp_pool)=tcp_pool {tcp_pool.stop().await;}
        a_server.stop().await;b_server.stop().await;relay.stop().await;proxy.stop().await;
    }).await.expect("bounded real standby fixture");
}

#[tokio::test]
async fn standby_stalled_b_does_not_delay_real_a_response() {
    assert_flow_owned_standby_with_real_peer_and_target(
        false,
        false,
        UnderlayProtocol::Udp,
        UnderlayProtocol::Udp,
    )
    .await;
}
#[tokio::test]
async fn standby_recovers_real_return_only_loss_after_one_acked_request_without_later_payload() {
    assert_flow_owned_standby_with_real_peer_and_target(
        true,
        false,
        UnderlayProtocol::Udp,
        UnderlayProtocol::Udp,
    )
    .await;
}

#[tokio::test]
async fn standby_large_original_request_can_bind_small_payload_alternative_for_small_response() {
    assert_flow_owned_standby_with_real_peer_and_target(
        true,
        true,
        UnderlayProtocol::Udp,
        UnderlayProtocol::Udp,
    )
    .await;
}

#[tokio::test]
async fn standby_tcp_to_tcp_recovers_held_return_after_one_acked_request_without_later_payload() {
    assert_flow_owned_standby_with_real_peer_and_target(
        true,
        false,
        UnderlayProtocol::Tcp,
        UnderlayProtocol::Tcp,
    )
    .await;
}

#[tokio::test]
async fn standby_tcp_to_quic_recovers_held_return_after_one_acked_request_without_later_payload() {
    assert_flow_owned_standby_with_real_peer_and_target(
        true,
        false,
        UnderlayProtocol::Tcp,
        UnderlayProtocol::Udp,
    )
    .await;
}

#[tokio::test]
async fn standby_quic_to_tcp_recovers_dropped_return_after_one_acked_request_without_later_payload()
{
    assert_flow_owned_standby_with_real_peer_and_target(
        true,
        false,
        UnderlayProtocol::Udp,
        UnderlayProtocol::Tcp,
    )
    .await;
}

// Same real peers, target, pool owner and fault gate as the positive cases.
// Only this specific owner's OPEN-only preparation arming is disabled.
#[tokio::test]
async fn standby_disabled_quic_to_quic_observes_absence_then_real_a_restoration() {
    assert_flow_owned_standby_mode(
        true,
        false,
        UnderlayProtocol::Udp,
        UnderlayProtocol::Udp,
        false,
    )
    .await;
}
#[tokio::test]
async fn standby_disabled_tcp_to_tcp_keeps_native_b_but_no_logical_open() {
    assert_flow_owned_standby_mode(
        true,
        false,
        UnderlayProtocol::Tcp,
        UnderlayProtocol::Tcp,
        false,
    )
    .await;
}
#[tokio::test]
async fn standby_disabled_tcp_to_quic_observes_absence_then_ordered_a_restoration() {
    assert_flow_owned_standby_mode(
        true,
        false,
        UnderlayProtocol::Tcp,
        UnderlayProtocol::Udp,
        false,
    )
    .await;
}
#[tokio::test]
async fn standby_disabled_quic_to_tcp_keeps_native_b_but_no_logical_open() {
    assert_flow_owned_standby_mode(
        true,
        false,
        UnderlayProtocol::Udp,
        UnderlayProtocol::Tcp,
        false,
    )
    .await;
}

#[cfg(target_os = "linux")]
#[path = "tests_standby_cost.rs"]
mod ordinary_cost;
