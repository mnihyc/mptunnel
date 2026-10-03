//! Coordinator-selected one-cell pilot. All peers/proxies share this process;
//! process cost is fixture-inclusive, never endpoint-only attribution.
use super::*;
use serde_json::{Value, json};
use std::pin::Pin;
use std::sync::atomic::AtomicU64;
use std::task::{Context, Poll};
use std::time::Instant as Clock;

#[derive(Default)]
struct PilotPath {
    opens: Arc<StandbyOpens>,
    connections: AtomicUsize,
    client_to_server: Arc<AtomicU64>,
    server_to_client: Arc<AtomicU64>,
    first_open_ns: AtomicU64,
    first_accepted_ns: AtomicU64,
}

// Count actual successful native write acceptance, including a partial write
// before error/cancellation. These are encrypted TCP stream bytes, not packet
// bytes: TCP/IP headers and kernel retransmissions are explicitly excluded.
struct CountedWriter<W> {
    inner: W,
    bytes: Arc<AtomicU64>,
}
impl<W: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for CountedWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, bytes);
        if let Poll::Ready(Ok(count)) = result {
            self.bytes.fetch_add(count as u64, Ordering::Relaxed);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn elapsed(origin: Clock) -> u64 {
    u64::try_from(origin.elapsed().as_nanos()).expect("bounded pilot nanoseconds")
}

struct TimedPort {
    inner: StandbyObservedPort,
    path: Arc<PilotPath>,
    origin: Clock,
}
impl crate::runtime::path::ServerDatagramPortBackend for TimedPort {
    fn open<'a>(
        &'a self,
        request: crate::runtime::path::ServerDatagramOpenRequest,
    ) -> Pin<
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
            let _ = self.path.first_open_ns.compare_exchange(
                0,
                elapsed(self.origin),
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            let result =
                crate::runtime::path::ServerDatagramPortBackend::open(&self.inner, request).await;
            if result.is_ok() {
                let _ = self.path.first_accepted_ns.compare_exchange(
                    0,
                    elapsed(self.origin),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            }
            result
        })
    }
    fn retire_session(&self, session: SessionId) {
        crate::runtime::path::ServerDatagramPortBackend::retire_session(&self.inner, session);
    }
}

async fn pilot_server(
    path: PathSpec,
    ordinal: usize,
    mut paths: crate::runtime::path::ServerPathContext,
    counters: Arc<PilotPath>,
    origin: Clock,
) -> StandbyTask<Result<(), RuntimeError>> {
    let inner = StandbyObservedPort {
        inner: paths
            .datagrams
            .take()
            .expect("real shared datagram service"),
        observed: counters.opens.clone(),
    };
    paths.datagrams = Some(crate::runtime::path::ServerDatagramPort::new(Arc::new(
        TimedPort {
            inner,
            path: counters,
            origin,
        },
    )));
    let local = ServerLocalPath::new(ordinal, path.clone());
    let listener = bind_listener(&path).await.unwrap();
    StandbyTask(tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        handle_server_path(socket, local, paths).await
    }))
}

async fn pilot_proxy(
    upstream: SocketAddr,
    counters: Arc<PilotPath>,
) -> (
    PathSpec,
    StandbyReturnGate,
    StandbyTask<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (commands, received) = mpsc::channel(1);
    let affected_bytes = Arc::new(AtomicUsize::new(0));
    let notice = Arc::new(tokio::sync::Notify::new());
    let (held, notice_inner) = (affected_bytes.clone(), notice.clone());
    let task = tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        counters.connections.fetch_add(1, Ordering::Relaxed);
        let server = TcpStream::connect(upstream).await.unwrap();
        let (client_read, client_write) = client.into_split();
        let (server_read, server_write) = server.into_split();
        // Existing loops retain exactly one fixed 8 KiB chunk per direction.
        // The counting adapter adds no queue or task and no framing transform.
        tokio::try_join!(
            standby_copy_forward(
                client_read,
                CountedWriter {
                    inner: server_write,
                    bytes: counters.client_to_server.clone()
                }
            ),
            standby_copy_reverse(
                server_read,
                CountedWriter {
                    inner: client_write,
                    bytes: counters.server_to_client.clone()
                },
                received,
                held,
                notice_inner
            ),
        )
        .map(|_| ())
    });
    let path =
        format!("tcp://{address}?max-tcp-carriers=1&initial-srtt-s=0.01&initial-rate-mbps=100")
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

// This Linux-only fixture already reads /proc. Measure CPU for the complete
// process (all peers/proxies/runtime threads), never just the Product owner.
// The elapsed brackets expose the cost of each capture, including its validation.
fn process_cpu_sample(origin: Clock) -> Value {
    let before = elapsed(origin);
    let mut at = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `at` is a writable, correctly sized libc::timespec; no cast or
    // uninitialized read. A successful call initializes the native ABI fields.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut at) };
    assert_eq!(
        result,
        0,
        "process CPU clock: {}",
        std::io::Error::last_os_error()
    );
    let seconds = u64::try_from(at.tv_sec).expect("nonnegative process CPU seconds");
    let nanos = u64::try_from(at.tv_nsec).expect("nonnegative process CPU nanoseconds");
    assert!(nanos < 1_000_000_000, "normalized process CPU timespec");
    let cpu_ns = seconds
        .checked_mul(1_000_000_000)
        .and_then(|value| value.checked_add(nanos))
        .expect("bounded process CPU nanoseconds");
    let after = elapsed(origin);
    json!({"cpu_ns":cpu_ns,"before_ns":before,"after_ns":after,
        "capture_ns":after-before})
}

fn process_sample(origin: Clock) -> Value {
    let before = elapsed(origin);
    let cpu_start = process_cpu_sample(origin);
    let stat = std::fs::read_to_string("/proc/self/stat").expect("Linux process stat");
    let fields: Vec<_> = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    let user_ticks: u64 = fields[11].parse().unwrap();
    let system_ticks: u64 = fields[12].parse().unwrap();
    let status = std::fs::read_to_string("/proc/self/status").expect("Linux process status");
    let field = |key: &str| -> u64 {
        status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    let mut sample = json!({"at_ns":before,"process_user_ticks":user_ticks,"process_system_ticks":system_ticks,
        "rss_kib":field("VmRSS:"),"peak_rss_kib":field("VmHWM:"),
        "main_thread_voluntary_switches":field("voluntary_ctxt_switches:"),
        "main_thread_involuntary_switches":field("nonvoluntary_ctxt_switches:")});
    let cpu_end = process_cpu_sample(origin);
    assert!(cpu_end["cpu_ns"].as_u64().unwrap() >= cpu_start["cpu_ns"].as_u64().unwrap());
    sample["process_cpu"] = json!({"clock":"CLOCK_PROCESS_CPUTIME_ID",
        "timespec_bytes":std::mem::size_of::<libc::timespec>(),
        "start":cpu_start,"end":cpu_end});
    // Includes both captures and their JSON construction. This final timestamp
    // precedes insertion of sampling_ns and return; it is not a zero-cost probe.
    sample["sampling_ns"] = json!(elapsed(origin) - before);
    sample
}

fn path_sample(counters: &PilotPath, codec: crate::protocol::codec::CodecLimits) -> Value {
    let decoded = counters.opens.decoded.load(Ordering::Acquire);
    let identity = counters.opens.first.lock().unwrap().clone();
    let canonical_open_bytes = identity.as_ref().map_or(0, |identity| {
        crate::protocol::codec::encode_frame(
            &Frame::OpenDatagramFlow {
                flow_id: identity.flow,
                target: identity.target.clone(),
            },
            codec,
        )
        .unwrap()
        .len()
            * decoded
    });
    json!({"native_proxy_accepts":counters.connections.load(Ordering::Acquire),
        "encrypted_stream_bytes_client_to_server":counters.client_to_server.load(Ordering::Acquire),
        "encrypted_stream_bytes_server_to_client":counters.server_to_client.load(Ordering::Acquire),
        "decoded_open_calls":decoded,"accepted_open_results":counters.opens.accepted.load(Ordering::Acquire),
        "canonical_open_bytes_only":canonical_open_bytes,
        "first_open_ns":counters.first_open_ns.load(Ordering::Acquire),
        "first_accepted_ns":counters.first_accepted_ns.load(Ordering::Acquire),
        "first_identity":identity.map(|i|json!({"session":format!("{:?}",i.session),"flow":i.flow.0,"target":format!("{:?}",i.target),"server_instance":format!("{:?}",i.ingress.path_instance_id())}))})
}

fn sample(
    name: &str,
    origin: Clock,
    context: &ClientPathContext,
    paths: &[Arc<PilotPath>],
    codec: crate::protocol::codec::CodecLimits,
    sockets: &StandbyTargetSockets,
    server: &crate::runtime::path::ServerPathContext,
) -> Value {
    let observation_started = elapsed(origin);
    let client = context.telemetry_snapshot();
    let remote = server.telemetry.snapshot();
    let mut result = json!({"phase":name,"process":process_sample(origin),
        "paths":paths.iter().map(|p|path_sample(p,codec)).collect::<Vec<_>>(),
        "client_native_instances":context.tcp_sessions.iter().map(|p|p.connection_instance_id().map(|i|i.as_u64())).collect::<Vec<_>>(),
        "client_product_active":client.datagram.flows.active,"server_product_active":remote.datagram.flows.active,
        "client_reliable_active":client.reliable.flows.active,"server_reliable_active":remote.reliable.flows.active,
        "client_reliable_to_peer_bytes":client.reliable.io.to_peer_bytes,"client_reliable_from_peer_bytes":client.reliable.io.from_peer_bytes,
        "client_datagram_to_peer_packets":client.datagram.io.to_peer_packets,"client_datagram_from_peer_packets":client.datagram.io.from_peer_packets,
        "server_datagram_from_peer_packets":remote.datagram.io.from_peer_packets,"server_datagram_to_peer_packets":remote.datagram.io.to_peer_packets,
        "udp_target_sockets":sockets.0.load(Ordering::Acquire)});
    result["observation_ns"] = json!(elapsed(origin) - observation_started);
    result
}

async fn wait_native(context: &ClientPathContext, index: usize) {
    let mut changes = context.tcp_carrier_groups.subscribe();
    while !context.tcp_sessions[index].is_connection_ready() {
        changes.changed().await.expect("native pool publication");
    }
}

async fn finish_task<T>(mut task: StandbyTask<T>) -> T {
    (&mut task.0).await.expect("owned pilot task result")
}

async fn stop_task_report<T: std::fmt::Debug>(name: String, mut task: StandbyTask<T>) -> Value {
    let finished_before_abort = task.0.is_finished();
    task.0.abort();
    let outcome = match (&mut task.0).await {
        Ok(value) => format!("completed: {value:?}"),
        Err(error) if error.is_cancelled() => "cancelled exact fixture task".to_owned(),
        Err(error) => panic!("pilot fixture task {name} panicked: {error}"),
    };
    json!({"task":name,"finished_before_abort":finished_before_abort,"outcome":outcome})
}

#[tokio::test]
#[ignore = "coordinator-only one-cell U12 setup/service pilot"]
async fn standby_ordinary_pilot_cell() {
    let shape = std::env::var("MPTUNNEL_STANDBY_PILOT_SHAPE").expect("explicit pilot shape");
    let enabled = match std::env::var("MPTUNNEL_STANDBY_PILOT_MODE").as_deref() {
        Ok("enabled") => true,
        Ok("disabled") => false,
        _ => panic!("explicit enabled/disabled mode required"),
    };
    assert!(["idle", "one", "short", "mixed", "return"].contains(&shape.as_str()));
    let origin = Clock::now();
    let entry = process_sample(origin);
    let report = tokio::time::timeout(FULL_STACK_RESPONSE_TIMEOUT,async {
        let count = if shape=="one" {1}else{2};
        let sockets = Arc::new(StandbyTargetSockets::default());
        let ServerIdentityRuntime {paths:server,reliable_relay} = crate::runtime::node::server::new_identity_runtime_with_native_sockets(
            Vec::new(),OutboundConfig::Direct,DEFAULT_OUTBOUND_CONNECT_TIMEOUT,server_security(),MppPerformanceConfig::default(),ResourceLimits::default(),sockets.clone());
        let codec = server.codec_limits;
        let relay = StandbyTask(tokio::spawn(reliable_relay.unwrap().run()));
        let mut path_counts = Vec::with_capacity(count);
        let mut servers = Vec::with_capacity(count);
        let mut proxies = Vec::with_capacity(count);
        let mut gates = Vec::with_capacity(count);
        let mut configured = Vec::with_capacity(count);
        for ordinal in 0..count {
            let upstream = reserve_tcp_path().await;
            let counters = Arc::new(PilotPath::default());
            servers.push(pilot_server(upstream.clone(),ordinal,server.clone(),counters.clone(),origin).await);
            let address = format!("127.0.0.1:{}",upstream.endpoint.ports().first()).parse().unwrap();
            let (spec,gate,proxy) = pilot_proxy(address,counters.clone()).await;
            configured.push(ClientPathConfig {name:format!("pilot-{ordinal}"),tls:crate::transport::encrypted::test_client_tls_config(),spec,security:security()});
            path_counts.push(counters);gates.push(gate);proxies.push(proxy);
        }
        let gated = (shape=="return").then(||Arc::new(GatedCarrierResolver::new(1)));
        let network:Arc<dyn crate::transport::CarrierNetworkProvider> = match &gated {
            Some(gated)=>gated.clone(),None=>Arc::new(crate::transport::SystemCarrierNetworkProvider),
        };
        let context = ClientPathContext::new_with_carrier_network(configured,ResourceLimits::default(),None,0,network).unwrap();
        let keys:Vec<_> = (0..count).map(|ordinal|standby_configured_key(&context,UnderlayProtocol::Tcp,ordinal)).collect();
        let pool = StandbyTask(spawn_tcp_pool_reconciliation(&context));
        let mut phases = Vec::with_capacity(5);
        phases.push(sample("constructed_pool_running",origin,&context,&path_counts,codec,&sockets,&server));
        let mut udp_timing = Value::Null;
        let mut tcp_timing = Value::Null;
        let mut target_requests = 0usize;
        let mut target_responses = 0usize;
        let mut native_fault_bytes = 0usize;
        if shape=="idle" {
            for index in 0..count {wait_native(&context,index).await;}
            phases.push(sample("native_ready_idle_begin",origin,&context,&path_counts,codec,&sockets,&server));
            tokio::time::sleep(crate::runtime::datagram::UDP_PATH_HANDSHAKE_TIMEOUT).await;
            assert_eq!(sockets.0.load(Ordering::Acquire),0);
            for path in &path_counts {path.opens.assert_absent();}
        } else {
            let mixed = if shape=="mixed" {
                let (target,target_task) = spawn_echo_target().await;
                let target_task = StandbyTask(target_task);
                let (mut client,front) = duplex(4096);
                let handler = StandbyTask(tokio::spawn(handle_socks5_client_stream(front,context.clone())));
                Some(StandbyTask(tokio::spawn(async move {
                    let begin=elapsed(origin);
                    drive_socks5_echo_client(&mut client,target).await;
                    let response=elapsed(origin);
                    finish_task(handler).await.expect("mixed reliable handler");
                    finish_task(target_task).await;
                    json!({"start_ns":begin,"response_ns":response,"completed_ns":elapsed(origin),"request_bytes":4,"response_bytes":4,"target_connections":1})
                })))
            } else {None};
            let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let target_addr = target.local_addr().unwrap();
            let request = Bytes::from_static(b"only-request");
            let response = Bytes::from_static(b"one-response");
            let mut owner = OwnedDatagramAssociation::new(DatagramClientAssociation::new(context.clone()).await.unwrap(),TargetAddr::Ip(target_addr));
            if !enabled {owner.disable_standby_for_test();}
            let start = elapsed(origin);
            assert!(matches!(owner.start(request.clone(),tokio::time::Instant::now()+FULL_STACK_RESPONSE_TIMEOUT,TrafficClass::RealtimeDatagram),Ok(None)));
            owner.initial_candidates_for_test(vec![keys[0]]);
            let (acked,acknowledged) = oneshot::channel();
            let (delivery,mut delivered) = mpsc::channel(1);
            let terminal_response = if shape=="return"&&!enabled {DatagramId(1)}else{DatagramId(0)};
            let actor = StandbyTask(tokio::spawn(async move {
                let mut acked=Some(acked);let mut submitted=None;
                loop {
                    match owner.next_event().await {
                        OwnerEvent::RequestFinished(Ok(OwnedDatagramSendOutcome::Submitted))=>submitted=Some(elapsed(origin)),
                        OwnerEvent::RequestFinished(Err(error))|OwnerEvent::Terminal(error)=>panic!("pilot owner: {error}"),
                        _=>{},
                    }
                    if submitted.is_some()&&owner.pending_requests_for_test()==0&&let Some(acked)=acked.take(){let _=acked.send(elapsed(origin));}
                    if owner.has_delivery() {
                        let identity=owner.selected_response_identity_for_test().unwrap();
                        let permit=delivery.reserve().await.unwrap();
                        let at=elapsed(origin);
                        if owner.publish_delivery(permit,|payload|(identity,payload,at))&&identity.1==terminal_response {
                            // This is ordinary immediate completion, not a wait
                            // for speculative B to become useful or quiescent.
                            owner.retire();
                            return json!({"submitted_ns":submitted,"delivered_ns":at,"owner_retired_ns":elapsed(origin)});
                        }
                    }
                }
            }));
            let mut packet = [0u8;2048];
            let (len,peer) = target.recv_from(&mut packet).await.unwrap();
            assert_eq!(&packet[..len],request.as_ref());target_requests+=1;
            let at_target = elapsed(origin);
            let ack_at = if shape=="return" {Some(acknowledged.await.unwrap())}else{None};
            if shape=="return" {gates[0].set_blocked(true).await;}
            let target_reply_at = elapsed(origin);
            target.send_to(&response,peer).await.unwrap();target_responses+=1;
            let flow = path_counts[0].opens.identity().flow;
            if shape=="return" {
                gates[0].wait_effect().await;
                native_fault_bytes=gates[0].affected_bytes.load(Ordering::Acquire);
                assert!(native_fault_bytes>0&&native_fault_bytes<=STANDBY_COPY_BYTES);
                assert!(matches!(delivered.try_recv(),Err(mpsc::error::TryRecvError::Empty)));
                gated.as_ref().unwrap().release();
                if !enabled {
                    let until=tokio::time::Instant::now()+crate::runtime::datagram::UDP_PATH_HANDSHAKE_TIMEOUT;
                    tokio::time::timeout_at(until,wait_native(&context,1)).await.expect("independent B native ready");
                    assert!(standby_native_instance(&context,keys[1]).is_some());
                    assert!(tokio::time::timeout_at(until,delivered.recv()).await.is_err());
                    path_counts[1].opens.assert_absent();
                    phases.push(sample("disabled_fault_observed",origin,&context,&path_counts,codec,&sockets,&server));
                    gates[0].set_blocked(false).await;
                    let original=delivered.recv().await.unwrap();
                    assert_eq!(original.0,(flow,DatagramId(0),keys[0]));assert_eq!(original.1,response);
                    target.send_to(b"distinct-response-after-primary-restoration",peer).await.unwrap();target_responses+=1;
                }
            }
            let received = delivered.recv().await.unwrap();
            let chosen_source = received.0.2;
            if enabled && matches!(shape.as_str(),"short"|"mixed") {
                // Both real paths are healthy and B is deliberately ungated.
                // The server may select newly attached B before this reply.
                assert!(chosen_source==keys[0]||chosen_source==keys[1]);
            } else {
                let required_source = if shape=="return"&&enabled {keys[1]}else{keys[0]};
                assert_eq!(chosen_source,required_source);
            }
            assert_eq!((received.0.0,received.0.1),(flow,terminal_response));
            let chosen_ordinal=keys.iter().position(|key|*key==chosen_source).unwrap();
            let chosen_path=&path_counts[chosen_ordinal];
            assert_eq!(chosen_path.connections.load(Ordering::Acquire),1);
            assert_eq!(chosen_path.opens.decoded.load(Ordering::Acquire),1);
            let chosen_open=chosen_path.opens.identity();
            let primary_open=path_counts[0].opens.identity();
            assert_eq!((&chosen_open.session,&chosen_open.flow,&chosen_open.target),
                (&primary_open.session,&primary_open.flow,&primary_open.target));
            assert_eq!(chosen_open.session,context.session_id);
            assert_eq!(chosen_open.flow,flow);
            assert_eq!(chosen_open.target,TargetAddr::Ip(target_addr));
            assert_eq!(chosen_open.ingress.underlay(),UnderlayProtocol::Tcp);
            let chosen_native=standby_native_instance(&context,chosen_source)
                .expect("actual response source retains its authenticated native publication");
            if chosen_ordinal==1 {
                assert_ne!(chosen_open.ingress.path_instance_id(),primary_open.ingress.path_instance_id());
                let primary_native=standby_native_instance(&context,keys[0])
                    .expect("original pooled A native instance is still retained");
                assert_ne!(chosen_native,primary_native);
            }
            if shape=="return"&&!enabled {assert_eq!(&received.1[..],b"distinct-response-after-primary-restoration");}
            else {assert_eq!(received.1,response);}
            let owner_result = finish_task(actor).await;
            assert_eq!(context.telemetry_snapshot().datagram.flows.active,0);
            udp_timing=json!({"start_ns":start,"target_request_ns":at_target,"acked_ns":ack_at,"target_first_response_ns":target_reply_at,
                "last_response_observed_ns":received.2,"owner":owner_result,"request_bytes":request.len(),"first_response_bytes":response.len(),
                "response_flow_id":flow.0,"response_id":terminal_response.0,"response_configured_ordinal":chosen_ordinal,
                "response_client_native_instance":chosen_native.as_u64(),
                "response_server_native_instance":format!("{:?}",chosen_open.ingress.path_instance_id())});
            phases.push(sample("udp_owner_retired",origin,&context,&path_counts,codec,&sockets,&server));
            if let Some(mixed)=mixed {tcp_timing=finish_task(mixed).await;}
            assert_eq!(context.telemetry_snapshot().datagram.io.to_peer_packets,1);
            assert_eq!(sockets.0.load(Ordering::Acquire),1);
            assert!(matches!(target.try_recv_from(&mut packet),Err(error) if error.kind()==std::io::ErrorKind::WouldBlock));
            assert_eq!(path_counts[0].opens.decoded.load(Ordering::Acquire),1);
            if !enabled {for path in path_counts.iter().skip(1){path.opens.assert_absent();}}
            if shape=="return"&&enabled {
                assert_eq!(path_counts[1].opens.decoded.load(Ordering::Acquire),1);
                // An authenticated B response can precede the initiating
                // port future's returned Accepted result. Immediate owner
                // retirement deliberately does not wait for that result.
                // Its actual 0/1 count is recorded and bounded below.
                let first=path_counts[0].opens.identity();let second=path_counts[1].opens.identity();
                assert_eq!((first.session,first.flow,first.target),(second.session,second.flow,second.target));
                assert_ne!(first.ingress.path_instance_id(),second.ingress.path_instance_id());
            }
            // Ordinary short flows never wait for an unused B proxy to accept
            // merely to send it a redundant unpause command.
            if shape=="return" {gates[0].set_blocked(false).await;}
        }
        phases.push(sample("service_complete_native_may_be_retained",origin,&context,&path_counts,codec,&sockets,&server));
        let session_retire = elapsed(origin);
        context.retire_session(CloseReason::Normal);
        server.retire_session(context.session_id,CloseReason::Normal);
        let mut cleanup = vec![stop_task_report("pool".to_owned(),pool).await];
        // A configured listener might never have accepted a native B before
        // immediate short-flow completion. Cancel exact fixture handles; do
        // not wait for a speculative accept as a made-up service requirement.
        for (index,task) in servers.into_iter().enumerate() {cleanup.push(stop_task_report(format!("server-{index}"),task).await);}
        for (index,task) in proxies.into_iter().enumerate() {cleanup.push(stop_task_report(format!("proxy-{index}"),task).await);}
        cleanup.push(stop_task_report("relay".to_owned(),relay).await);
        phases.push(sample("session_retired_fixture_guards_stopped",origin,&context,&path_counts,codec,&sockets,&server));
        for path in &path_counts {
            assert!(path.opens.decoded.load(Ordering::Acquire)<=1);
            assert!(path.opens.accepted.load(Ordering::Acquire)<=1);
        }
        if !enabled {for path in path_counts.iter().skip(1){path.opens.assert_absent();}}
        json!({"schema":1,"shape":shape,"mode":if enabled {"enabled"}else{"disabled"},"underlay":"tcp",
            "configured_members":count,"scope":"same-process real peers/proxies; complete child cost includes runtime shutdown",
            "entry":entry,"phases":phases,"udp_timing":udp_timing,"tcp_timing":tcp_timing,
            "target_requests":target_requests,"target_responses":target_responses,"fault_held_bytes":native_fault_bytes,
            "session_retire_ns":session_retire,"fixture_complete_ns":elapsed(origin),"cleanup":cleanup,
            "runtime_shutdown_after_record":true,"live_logical_attachment_count":"not exposed; decoded/accepted are cumulative",
            "wire_scope":"actual encrypted TCP stream bytes accepted at relay writes; excludes TCP/IP headers and retransmissions",
            "canonical_control_scope":"decoded OPEN only; other MPP control frames not classified"})
    }).await.expect("bounded 15 s ordinary pilot cell");
    eprintln!("standby_pilot {}", serde_json::to_string(&report).unwrap());
}
