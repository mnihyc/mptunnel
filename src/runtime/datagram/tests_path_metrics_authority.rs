use super::*;
use crate::config::{
    ClientSecurityConfig, DEFAULT_OUTBOUND_CONNECT_TIMEOUT, MppPerformanceConfig, ResourceLimits,
    ServerSecurityConfig, SharedSecret,
};
use crate::model::path::{CarrierPathInstanceId, next_carrier_path_instance_id};
use crate::outbound::OutboundConfig;
use crate::protocol::{PathId, PathMetricDirection, PathMetrics, PathUsage};
use crate::runtime::datagram::DatagramSessionEvent;
use crate::runtime::datagram::quic::UdpDatagramClientAssociation;
use crate::runtime::node::server::{ServerIdentityRuntime, new_identity_runtime};
use crate::runtime::path::commands::ReliablePathCommandSender;
use crate::runtime::path::quic::server::{bind_server_udp_endpoint, run_server_udp_listener};
use crate::runtime::path::{
    AcceptedServerDatagramFlow, ServerDatagramOpenError, ServerDatagramOpenRequest,
    ServerDatagramPort, ServerDatagramPortBackend, ServerLocalPath,
};
use std::future::Future;
use std::pin::Pin;
use tokio::net::UdpSocket;

// Capture one authenticated flow's actual server command queue. All target
// setup, native writing, encryption, decoding and receive custody stay real.
struct ObservedPort {
    inner: ServerDatagramPort,
    commands: mpsc::Sender<ReliablePathCommandSender>,
}
impl ServerDatagramPortBackend for ObservedPort {
    fn open<'a>(
        &'a self,
        request: ServerDatagramOpenRequest,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>>
                + Send
                + 'a,
        >,
    > {
        let commands = request.commands.clone();
        Box::pin(async move {
            let accepted = self.inner.open(request).await?;
            assert!(self.commands.try_send(commands).is_ok(), "one fixture OPEN");
            Ok(accepted)
        })
    }
    fn retire_session(&self, session: crate::protocol::SessionId) {
        self.inner.retire_session(session);
    }
}
struct ServerTask(tokio::task::JoinHandle<Result<(), RuntimeError>>);
impl Drop for ServerTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "test adapter retains the actual compared owners without changing their allocation shape"
)]
enum Client {
    Legacy(UdpDatagramClientAssociation),
    Owned(Box<OwnedDatagramAssociation>),
}
#[allow(
    clippy::large_enum_variant,
    reason = "test adapter retains the actual compared owners without changing their allocation shape"
)]
enum Input {
    Legacy(usize, Frame),
    Owned(OwnedRouteEvent),
}
impl Input {
    fn frame(&self) -> &Frame {
        match self {
            Self::Legacy(_, frame) => frame,
            Self::Owned(OwnedRouteEvent::Frame {
                frame: Ok(ReceivedPathFrame::Frame(frame)),
                ..
            }) => frame,
            _ => panic!("fixture expects a decoded control frame"),
        }
    }
}
impl Client {
    fn context(&self) -> &ClientPathContext {
        match self {
            Self::Legacy(client) => &client.context,
            Self::Owned(client) => &client.core.context,
        }
    }
    async fn receive(&mut self) -> Input {
        match self {
            Self::Legacy(client) => {
                let (index, frame) = client.next_frame().await.unwrap();
                Input::Legacy(index, frame.unwrap())
            }
            Self::Owned(client) => loop {
                let event = client.routes.as_mut().unwrap().next_event().await;
                if matches!(&event, OwnedRouteEvent::Frame { .. }) {
                    break Input::Owned(event);
                }
                assert!(matches!(client.route_event(event), OwnerEvent::Progress));
            },
        }
    }
    async fn apply(&mut self, input: Input) {
        match (self, input) {
            (Self::Legacy(client), Input::Legacy(index, frame)) => {
                assert!(matches!(
                    client.handle_frame(index, frame).await.unwrap(),
                    DatagramSessionEvent::Control | DatagramSessionEvent::Feedback { .. }
                ));
            }
            (Self::Owned(client), Input::Owned(event)) => {
                assert!(matches!(client.route_event(event), OwnerEvent::Progress));
            }
            _ => panic!("exact reader/owner pair"),
        }
    }
    async fn close(&mut self) {
        match self {
            Self::Legacy(client) => client.close().await.unwrap(),
            Self::Owned(client) => client.close().await.unwrap(),
        }
    }
}

// Select the fields changed by Product feedback, including liveness and
// retained sample lifetime. Snapshot immediately around a synchronous handler;
// independent native telemetry cannot interleave on this current-thread test.
#[derive(Debug, PartialEq)]
struct ReceiptHealth {
    failures: u32,
    failed_until: Option<std::time::Instant>,
    srtt: Option<f64>,
    jitter: Option<f64>,
    loss: Option<f64>,
    rate: Option<f64>,
    samples: u32,
    bytes: u64,
    datagram_samples: u32,
    delivered: Option<std::time::Instant>,
    rate_expires: Option<std::time::Instant>,
}
fn snapshot(client: &Client, arm_failure: bool) -> ReceiptHealth {
    let mut health = client.context().health().lock().unwrap();
    let row = &mut health.udp[0];
    if arm_failure {
        // A diagnostic must not clear existing failure metadata. This does not
        // retire native transport or fabricate a receipt/timing observation.
        row.consecutive_failures = 3;
        row.failed_until = Some(std::time::Instant::now() + Duration::from_secs(60));
    }
    ReceiptHealth {
        failures: row.consecutive_failures,
        failed_until: row.failed_until,
        srtt: row.measured_srtt_ms,
        jitter: row.measured_jitter_ms,
        loss: row.measured_loss_rate,
        rate: row.measured_rate_bps,
        samples: row.delivery_samples,
        bytes: row.delivery_sample_bytes,
        datagram_samples: row.datagram_feedback_samples,
        delivered: row.last_delivery_at,
        rate_expires: row.delivery_rate_expires_at,
    }
}
fn install_instance(client: &Client, instance: CarrierPathInstanceId) {
    client.context().health().lock().unwrap().udp[0].install_peer_usage(
        instance,
        0,
        PathUsage::Available,
    );
}
fn metrics() -> PathMetrics {
    PathMetrics {
        path_id: PathId(0),
        underlay: UnderlayProtocol::Udp,
        direction: PathMetricDirection::ClientToServer,
        metric_epoch: 2,
        metric_age_us: 0,
        rate_valid_for_us: 1_000_000,
        rate_observed: true,
        srtt_us: 9_000_000,
        rttvar_us: 2_000,
        jitter_us: 500_000,
        delivery_rate_bps: 80_000_000,
        pacing_rate_bps: 100_000_000,
        pacing_rate_observed: true,
        loss_ppm: 500_000,
        ecn_ppm: 0,
        loss_observed: true,
        ecn_observed: false,
        bytes_in_flight_observed: true,
        queue_observed: true,
        bytes_in_flight: 0,
        queue_bytes: 0,
        inflight_limit_bytes: 512 * 1024,
        inflight_hi_bytes: 512 * 1024,
        confidence_ppm: 1_000_000,
        app_limited: false,
        has_ack_derived_data_sample: true,
        data_sample_count: 8,
        data_sample_bytes: 512 * 1024,
        approximate_metrics: 0,
    }
}

async fn exercise(owned: bool) {
    let resources = ResourceLimits::default();
    let secret = || SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap();
    let ServerIdentityRuntime {
        mut paths,
        reliable_relay,
    } = new_identity_runtime(
        Vec::new(),
        OutboundConfig::Direct,
        DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
        ServerSecurityConfig::for_test(secret()),
        MppPerformanceConfig::default(),
        resources,
    );
    let (commands_tx, mut commands_rx) = mpsc::channel(1);
    paths.datagrams = Some(ServerDatagramPort::new(Arc::new(ObservedPort {
        inner: paths.datagrams.take().unwrap(),
        commands: commands_tx,
    })));
    let reservation = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let bind = format!("quic://{}", reservation.local_addr().unwrap())
        .parse()
        .unwrap();
    drop(reservation);
    let endpoint = bind_server_udp_endpoint(&bind, &paths).await.unwrap();
    let path: crate::transport::PathSpec = format!("quic://{}", endpoint.local_addr().unwrap())
        .parse()
        .unwrap();
    let local = ServerLocalPath::new(0, path.clone());
    let mut server = ServerTask(tokio::spawn(async move {
        tokio::select! {
            result = run_server_udp_listener(endpoint, local, paths) => result,
            result = reliable_relay.unwrap().run() => result,
        }
    }));
    let context = ClientPathContext::new(
        vec![path],
        ClientSecurityConfig::for_test(secret()),
        resources,
    )
    .unwrap();
    let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let target_addr = TargetAddr::Ip(target.local_addr().unwrap());
    let payload = Bytes::from_static(b"actual request for advisory authority");
    let mut held_feedback = None;
    let mut client = if owned {
        let mut owner = OwnedDatagramAssociation::new(
            DatagramClientAssociation::new(context).await.unwrap(),
            target_addr,
        );
        assert!(matches!(
            owner.start(
                payload.clone(),
                Instant::now() + Duration::from_secs(30),
                TrafficClass::RealtimeDatagram
            ),
            Ok(None)
        ));
        // Drive the actual native job to settlement but retain its one real ACK
        // before Product processing. No retry/pacing or fabricated send record.
        loop {
            if let Some(event) = owner.advance() {
                assert!(matches!(event, OwnerEvent::Progress));
                continue;
            }
            let event = owner.routes.as_mut().unwrap().next_event().await;
            if matches!(
                &event,
                OwnedRouteEvent::Frame {
                    frame: Ok(ReceivedPathFrame::Frame(Frame::DatagramFeedback { .. })),
                    ..
                }
            ) {
                assert!(held_feedback.replace(Input::Owned(event)).is_none());
                continue;
            }
            match owner.route_event(event) {
                OwnerEvent::Progress => {}
                OwnerEvent::RequestFinished(Ok(DatagramClientSendOutcome::Submitted)) => break,
                _ => panic!("actual native request must be submitted"),
            }
        }
        Client::Owned(Box::new(owner))
    } else {
        let mut legacy = UdpDatagramClientAssociation::new(context);
        let deadline = Instant::now() + Duration::from_secs(30);
        legacy
            .send_to_path_index(
                0,
                DatagramPathSend {
                    target: target_addr,
                    flow_id: DatagramFlowId(42),
                    datagram_id: DatagramId(1),
                    payload: payload.clone(),
                    setup_deadline: deadline,
                    product_deadline: deadline,
                    has_unattempted_alternative: false,
                    allow_rtt_sample: true,
                },
            )
            .await
            .unwrap_or_else(|_| panic!("actual native request must be submitted"));
        Client::Legacy(legacy)
    };
    let mut received = [0u8; 128];
    let size = target.recv(&mut received).await.unwrap();
    assert_eq!(&received[..size], payload.as_ref());
    let commands = commands_rx.recv().await.unwrap();
    while held_feedback.is_none() {
        let input = client.receive().await;
        if matches!(input.frame(), Frame::DatagramFeedback { .. }) {
            held_feedback = Some(input);
        } else {
            client.apply(input).await;
        }
    }
    let current = client.context().health().lock().unwrap().udp[0]
        .path_instance_id()
        .unwrap();
    // Explicit counterexamples, not a combinatorial parameter sweep. Every
    // record is codec-valid; none identifies a locally admitted datagram.
    let cases = [
        ("matching direction, current epoch", metrics()),
        (
            "older metric epoch",
            PathMetrics {
                metric_epoch: 1,
                ..metrics()
            },
        ),
        (
            "newer metric epoch",
            PathMetrics {
                metric_epoch: 3,
                ..metrics()
            },
        ),
        (
            "wrong underlay",
            PathMetrics {
                underlay: UnderlayProtocol::Tcp,
                ..metrics()
            },
        ),
        (
            "opposite direction",
            PathMetrics {
                direction: PathMetricDirection::ServerToClient,
                ..metrics()
            },
        ),
        (
            "application limited",
            PathMetrics {
                app_limited: true,
                ..metrics()
            },
        ),
        (
            "approximate provenance",
            PathMetrics {
                approximate_metrics: crate::protocol::PATH_METRIC_APPROXIMATE_RATE,
                ..metrics()
            },
        ),
        (
            "expired advisory",
            PathMetrics {
                metric_age_us: u32::MAX,
                rate_valid_for_us: 0,
                ..metrics()
            },
        ),
    ];
    for (name, metric) in cases {
        commands
            .enqueue_admitted_frame(
                Frame::PathMetrics { metrics: metric },
                TrafficClass::Control,
            )
            .await
            .unwrap();
        let input = loop {
            let input = client.receive().await;
            if matches!(input.frame(), Frame::PathMetrics { .. }) {
                break input;
            }
            client.apply(input).await;
        };
        assert!(
            matches!(input.frame(), Frame::PathMetrics { metrics: actual } if *actual == metric)
        );
        let before = snapshot(&client, true);
        client.apply(input).await;
        assert_eq!(snapshot(&client, false), before, "{name}");
    }
    // The held frame is the target worker's actual positive receipt. Remote
    // reports must neither consume its identity nor replace its local elapsed
    // sample. A duplicate receipt must not create a second sample/liveness hit.
    let feedback = held_feedback.take().unwrap();
    let duplicate = feedback.frame().clone();
    if let Client::Owned(owner) = &client {
        assert_eq!(owner.core.pending.len(), 1);
    }
    let before = snapshot(&client, true);
    client.apply(feedback).await;
    let after = snapshot(&client, false);
    assert_eq!(after.failures, 0);
    assert_eq!(after.failed_until, None);
    assert!(after.srtt.is_some() && after.jitter.is_some());
    assert_eq!(
        (
            after.rate,
            after.loss,
            after.samples,
            after.bytes,
            after.datagram_samples
        ),
        (
            before.rate,
            before.loss,
            before.samples,
            before.bytes,
            before.datagram_samples
        )
    );
    if let Client::Owned(owner) = &client {
        assert!(owner.core.pending.is_empty());
    }
    commands
        .enqueue_admitted_frame(duplicate, TrafficClass::Control)
        .await
        .unwrap();
    let duplicate = loop {
        let input = client.receive().await;
        if matches!(input.frame(), Frame::DatagramFeedback { .. }) {
            break input;
        }
        client.apply(input).await;
    };
    let before = snapshot(&client, true);
    client.apply(duplicate).await;
    assert_eq!(
        snapshot(&client, false),
        before,
        "duplicate is no new receipt"
    );
    // Receive the stale-source advisory from the actual original carrier, then
    // replace its health registration exactly once. Replacement retires the
    // predecessor's recorded load; restoring its numeric identity afterward
    // would fabricate a current owner without restoring its live lease count.
    // Keep this terminal case after the genuine receipt and duplicate checks.
    let metric = metrics();
    commands
        .enqueue_admitted_frame(
            Frame::PathMetrics { metrics: metric },
            TrafficClass::Control,
        )
        .await
        .unwrap();
    let stale = loop {
        let input = client.receive().await;
        if matches!(input.frame(), Frame::PathMetrics { .. }) {
            break input;
        }
        client.apply(input).await;
    };
    assert!(matches!(stale.frame(), Frame::PathMetrics { metrics: actual } if *actual == metric));
    assert_eq!(
        client.context().health().lock().unwrap().udp[0].path_instance_id(),
        Some(current)
    );
    let replacement = next_carrier_path_instance_id();
    assert_ne!(replacement, current);
    install_instance(&client, replacement);
    let before = snapshot(&client, true);
    {
        let apply = client.apply(stale);
        tokio::pin!(apply);
        assert!(
            futures::poll!(apply.as_mut()).is_ready(),
            "advisory application must not yield during the health comparison"
        );
    }
    assert_eq!(snapshot(&client, false), before, "stale physical source");
    // Leave the successor current: teardown of an old exact-instance lease is
    // ignored, as in a real irreversible physical-carrier replacement.
    drop(commands);
    client.close().await;
    server.0.abort();
    let _ = (&mut server.0).await;
}

#[tokio::test]
async fn owned_received_path_metrics_cannot_become_local_datagram_receipts() {
    tokio::time::timeout(Duration::from_secs(10), exercise(true))
        .await
        .expect("fixture deadline");
}

#[tokio::test]
async fn legacy_received_path_metrics_cannot_become_local_datagram_receipts() {
    tokio::time::timeout(Duration::from_secs(10), exercise(false))
        .await
        .expect("fixture deadline");
}
