use super::*;
use crate::config::{
    ClientSecurityConfig, DEFAULT_OUTBOUND_CONNECT_TIMEOUT, MppPerformanceConfig, ResourceLimits,
    ServerSecurityConfig, SharedSecret,
};
use crate::outbound::OutboundConfig;
use crate::protocol::TargetAddr;
use crate::runtime::node::server::{ServerIdentityRuntime, new_identity_runtime};
use crate::runtime::path::ServerLocalPath;
use crate::runtime::path::quic::server::{bind_server_udp_endpoint, run_server_udp_listener};
use bytes::Bytes;
use tokio::net::UdpSocket;

struct AbortServer(tokio::task::JoinHandle<Result<(), RuntimeError>>);

impl Drop for AbortServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct NativeAdmissionFixture {
    association: UdpDatagramClientAssociation,
    target: UdpSocket,
    server: AbortServer,
}

impl NativeAdmissionFixture {
    async fn new() -> Self {
        let resources = ResourceLimits {
            max_payload_bytes: 2048,
            max_datagram_queue_bytes: 4096,
            max_reliable_relay_chunk_bytes: 2048,
            ..ResourceLimits::default()
        };
        let secret = || SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap();
        let ServerIdentityRuntime {
            paths,
            reliable_relay,
        } = new_identity_runtime(
            Vec::new(),
            OutboundConfig::Direct,
            DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
            ServerSecurityConfig::for_test(secret()),
            MppPerformanceConfig::default(),
            resources,
        );
        // PathSpec excludes port zero; use the runtime fixtures' ephemeral
        // reservation pattern before constructing the concrete bind path.
        let reservation = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let bind_path = format!("quic://{}", reservation.local_addr().unwrap())
            .parse()
            .unwrap();
        drop(reservation);
        let endpoint = bind_server_udp_endpoint(&bind_path, &paths).await.unwrap();
        let path: crate::transport::PathSpec = format!("quic://{}", endpoint.local_addr().unwrap())
            .parse()
            .unwrap();
        let local_path = ServerLocalPath::new(0, path.clone());
        let server = AbortServer(tokio::spawn(async move {
            tokio::select! {
                result = run_server_udp_listener(endpoint, local_path, paths) => result,
                result = reliable_relay.expect("L4 test relay").run() => result,
            }
        }));
        let context = ClientPathContext::new(
            vec![path],
            ClientSecurityConfig::for_test(secret()),
            resources,
        )
        .unwrap();
        let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut fixture = Self {
            association: UdpDatagramClientAssociation::new(context),
            target,
            server,
        };
        // Complete authentication, flow opening and HTTP Datagram negotiation
        // before the synchronous progress observation. The target receives the
        // complete warmup payload, so this is an actual working native route.
        let send = fixture.request(1, Bytes::from_static(b"warm native admission"));
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.association.send_to_path_index(0, send),
        )
        .await
        .expect("fixture warmup timeout")
        .unwrap_or_else(|_| panic!("fixture warmup send refused"));
        fixture.receive(b"warm native admission").await;
        fixture
    }

    fn request(&self, id: u64, payload: Bytes) -> DatagramPathSend {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        DatagramPathSend {
            target: TargetAddr::Ip(self.target.local_addr().unwrap()),
            flow_id: DatagramFlowId(42),
            datagram_id: DatagramId(id),
            payload,
            setup_deadline: deadline,
            product_deadline: deadline,
            has_unattempted_alternative: false,
            allow_rtt_sample: true,
        }
    }

    async fn receive(&self, expected: &[u8]) {
        let mut buffer = [0u8; 2048];
        let length = tokio::time::timeout(Duration::from_secs(5), self.target.recv(&mut buffer))
            .await
            .expect("target receive timeout")
            .unwrap();
        assert_eq!(&buffer[..length], expected);
    }

    async fn finish(mut self) {
        tokio::time::timeout(Duration::from_secs(5), self.association.close())
            .await
            .expect("association close timeout")
            .unwrap();
        self.server.0.abort();
        let _ = (&mut self.server.0).await;
    }
}

#[tokio::test]
async fn native_ready_datagram_and_control_do_not_wait_for_product_pacing() {
    let mut fixture = NativeAdmissionFixture::new().await;
    let request = fixture.request(2, Bytes::from_static(b"fresh native admitted payload"));
    // Freeze only after real I/O setup. Native admission completes without a
    // time advance or driver turn. This is a readiness assertion, not a wall-
    // clock latency threshold. The 4 KiB queue reuses the resource-valid native
    // refusal fixture geometry; no unlimited admission path is substituted.
    tokio::time::pause();
    let frozen_at = tokio::time::Instant::now();
    let mut admission = Box::pin(fixture.association.send_to_path_index(0, request));
    assert!(matches!(
        futures::poll!(tokio::task::unconstrained(admission.as_mut())),
        std::task::Poll::Ready(Ok(()))
    ));
    drop(admission);

    assert_eq!(tokio::time::Instant::now(), frozen_at);
    tokio::time::resume();
    // This is an actual client-initiated Ping/Pong exchange after admission.
    // Local write readiness under native pressure has its own fixture.
    fixture.association.paths[0]
        .session
        .ping_until(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .expect("same-carrier control round trip");
    fixture.receive(b"fresh native admitted payload").await;
    fixture.finish().await;
}
