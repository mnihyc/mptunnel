use super::*;
use crate::config::{ClientPathConfig, ClientSecurityConfig, ResourceLimits, SharedSecret};
use crate::protocol::PathId;
use crate::runtime::path::ClientPathContext;
use crate::transport::tcp::TcpTransportError;
use crate::transport::{
    CarrierNetworkProvider, CarrierResolutionFuture, CarrierResolutionRequest, CarrierSocket,
    CarrierSocketRequest,
};
use std::io;
use tokio::sync::{mpsc, oneshot};

struct ResolutionDrop(Arc<AtomicBool>);

impl Drop for ResolutionDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct DatagramResolutionProvider {
    native_error: Option<io::ErrorKind>,
    entered: AtomicBool,
    dropped: Arc<AtomicBool>,
    socket_calls: AtomicU64,
}

impl DatagramResolutionProvider {
    fn new(native_error: Option<io::ErrorKind>) -> Arc<Self> {
        Arc::new(Self {
            native_error,
            entered: AtomicBool::new(false),
            dropped: Arc::new(AtomicBool::new(false)),
            socket_calls: AtomicU64::new(0),
        })
    }
}

impl CarrierNetworkProvider for DatagramResolutionProvider {
    fn resolve<'a>(&'a self, request: CarrierResolutionRequest<'a>) -> CarrierResolutionFuture<'a> {
        Box::pin(async move {
            request.validate()?;
            self.entered.store(true, Ordering::Release);
            let _resolution = ResolutionDrop(self.dropped.clone());
            if let Some(kind) = self.native_error {
                return Err(io::Error::new(kind, "native provider failure"));
            }
            std::future::pending().await
        })
    }

    fn create_socket(&self, _request: CarrierSocketRequest<'_>) -> io::Result<CarrierSocket> {
        self.socket_calls.fetch_add(1, Ordering::AcqRel);
        Err(io::Error::other(
            "resolution must not reach socket creation",
        ))
    }
}

fn context_with_provider(provider: Arc<DatagramResolutionProvider>) -> ClientPathContext {
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    ClientPathContext::new_with_carrier_network(
        vec![ClientPathConfig {
            name: "datagram-authority".into(),
            spec: "tcp://127.0.0.1:16241?max-tcp-carriers=1".parse().unwrap(),
            security,
            tls: crate::transport::encrypted::test_client_tls_config(),
        }],
        ResourceLimits::default(),
        None,
        0,
        provider,
    )
    .unwrap()
}

fn disconnected_state(runtime: &ClientTcpPathSessionRuntime) -> ClientTcpPathSessionState {
    let (heartbeat_publication, published) = watch::channel(None);
    ClientTcpPathSessionState {
        connection: None,
        heartbeat_publication,
        heartbeat_drain_observer: Arc::new(ClientTcpHeartbeatDrainObserver {
            published,
            draining: AtomicBool::new(false),
        }),
        streams: ClientTcpPathStreams::new(),
        closed_streams: RecentIdCache::new(runtime.closed_stream_cache_capacity),
        datagrams: ClientTcpDatagramState::new(
            runtime.mux_limits.max_streams,
            runtime.closed_stream_cache_capacity,
        ),
    }
}

#[tokio::test(start_paused = true)]
async fn tcp_datagram_actor_acquisition_expiry_has_no_endpoint_failure_authority() {
    let provider = DatagramResolutionProvider::new(None);
    let context = context_with_provider(provider.clone());
    let runtime = context.tcp_sessions[0]
        .runtime
        .for_carrier(PathId(17), None);
    let mut state = disconnected_state(&runtime);
    let published = Arc::new(AtomicU64::new(0));
    let mut readiness = ClientTcpCarrierReadiness::new(
        published.clone(),
        Arc::new(AtomicU32::new(0)),
        runtime.carrier_groups.clone(),
    );
    let before = {
        let health = context.health().lock().unwrap();
        (
            health.tcp[0].eligibility_fingerprint(),
            health.tcp[0].consecutive_failures,
        )
    };
    let (frames, _received) = mpsc::channel(1);
    let (failure, _failed) = oneshot::channel();
    let (response, received_response) = oneshot::channel();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
    // This is the real disconnected actor branch: a command admitted while a slot
    // was ready can meet carrier loss before execution. Keep its receipt alive so
    // response.closed cannot hide the native acquisition timer's settlement.
    let mut command = Box::pin(handle_disconnected_client_tcp_command(
        ReliablePathCommand::OpenDatagramAttachment {
            attachment_id: 91,
            data_slots: 1,
            frames,
            failure,
            open_deadline: deadline,
            response,
        },
        &runtime,
        &mut state,
        &mut readiness,
    ));
    assert!(futures::poll!(&mut command).is_pending());
    assert!(provider.entered.load(Ordering::Acquire));
    assert!(!provider.dropped.load(Ordering::Acquire));
    tokio::time::advance(Duration::from_millis(1)).await;
    command.await;
    assert!(matches!(
        received_response.await.unwrap(),
        Err(RuntimeError::PathOpenTimedOut)
            | Err(RuntimeError::Tcp(TcpTransportError::ResolutionTimedOut(_)))
    ));
    assert!(provider.dropped.load(Ordering::Acquire));
    assert_eq!(provider.socket_calls.load(Ordering::Acquire), 0);
    assert!(state.connection.is_none());
    assert!(state.datagrams.is_empty());
    assert_eq!(published.load(Ordering::Acquire), 0);
    assert_eq!(context.authenticated_carriers.snapshot().live_count, 0);
    let health = context.health().lock().unwrap();
    assert_eq!(health.tcp[0].consecutive_failures, before.1);
    assert_eq!(health.tcp[0].eligibility_fingerprint(), before.0);
}

#[tokio::test]
async fn tcp_datagram_actor_preserves_native_io_timeout_and_socket_error_authority() {
    for kind in [io::ErrorKind::TimedOut, io::ErrorKind::PermissionDenied] {
        let provider = DatagramResolutionProvider::new(Some(kind));
        let context = context_with_provider(provider.clone());
        let runtime = context.tcp_sessions[0]
            .runtime
            .for_carrier(PathId(18), None);
        let mut state = disconnected_state(&runtime);
        let mut readiness = ClientTcpCarrierReadiness::new(
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicU32::new(0)),
            runtime.carrier_groups.clone(),
        );
        let (frames, _received) = mpsc::channel(1);
        let (failure, _failed) = oneshot::channel();
        let (response, received_response) = oneshot::channel();
        handle_disconnected_client_tcp_command(
            ReliablePathCommand::OpenDatagramAttachment {
                attachment_id: 92,
                data_slots: 1,
                frames,
                failure,
                open_deadline: tokio::time::Instant::now() + Duration::from_secs(30),
                response,
            },
            &runtime,
            &mut state,
            &mut readiness,
        )
        .await;
        assert!(matches!(received_response.await.unwrap(),
            Err(RuntimeError::Tcp(TcpTransportError::Io(error))) if error.kind() == kind
        ));
        assert!(provider.entered.load(Ordering::Acquire));
        assert!(provider.dropped.load(Ordering::Acquire));
        assert_eq!(provider.socket_calls.load(Ordering::Acquire), 0);
        assert_eq!(
            context.health().lock().unwrap().tcp[0].consecutive_failures,
            1
        );
        assert!(state.connection.is_none());
    }
}

#[test]
fn tcp_datagram_timer_provenance_does_not_change_reliable_or_probe_authority() {
    for error in [
        RuntimeError::PathOpenTimedOut,
        RuntimeError::Tcp(TcpTransportError::ResolutionTimedOut(
            "test.invalid:53".into(),
        )),
        RuntimeError::Tcp(TcpTransportError::ConnectTimedOut(
            "127.0.0.1:53".parse().unwrap(),
        )),
    ] {
        assert!(!client_tcp_datagram_acquisition_error_has_health_authority(
            &error
        ));
        assert!(client_tcp_establishment_error_has_health_authority(&error));
    }
    assert!(client_tcp_datagram_acquisition_error_has_health_authority(
        &RuntimeError::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            "native I/O timeout"
        )),
    ));
    assert!(!client_tcp_datagram_acquisition_error_has_health_authority(
        &RuntimeError::ExactIdentityExhausted,
    ));
}
