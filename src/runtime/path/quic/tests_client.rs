use super::*;
use crate::config::{
    ClientPathConfig, ClientSecurityConfig, MppPerformanceConfig, ResourceLimits,
    ServerSecurityConfig, SharedSecret,
};
use crate::outbound::OutboundConfig;
use crate::protocol::{CloseReason, Frame, StreamDemandHint, TargetAddr};
use crate::runtime::path::ClientPathContext;
use crate::runtime::path::ServerCarrierPathRegistration;
use crate::runtime::path::health::{ClientPathHealth, ClientPathHealthRecord};
use crate::runtime::path::quic::server::accept_server_udp_path_handshake_for_test;
use crate::runtime::path::server_context::{ServerLocalPath, ServerPathContext};
use crate::transport::{
    CarrierEndpoint, CarrierNetworkProvider, CarrierResolutionFuture, CarrierResolutionRequest,
    CarrierSocket, CarrierSocketRequest, PathBinding, PathMetadata, SystemCarrierNetworkProvider,
};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

#[path = "tests_client_pending_open.rs"]
mod pending_open;

#[path = "tests_client_wire_identity.rs"]
mod wire_identity;

#[test]
fn client_native_health_publication_rejects_stale_activation_before_mutation() {
    let instance = next_carrier_path_instance_id();
    let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
        instance,
        PathMetricDirection::ClientToServer,
    );
    let authority = crate::runtime::path::authority::NativeCarrierRateAuthorityHandle::from_observation_for_test(
        scope,
        25_000_000,
        1,
        7,
        None,
    )
    .expect("A1 central authority");
    let stale_shape = authority
        .refresh_scheduling_shape_for_test(
            scope,
            1,
            7,
            None,
            Duration::from_millis(80),
            Duration::from_millis(10),
            128 * 1024,
            32 * 1024,
            1_400,
            Some(30_000_000),
            false,
        )
        .expect("A1 shape");
    authority
        .advance_transport_activation_for_test(2)
        .expect("install same-lineage A2");

    let mutations = AtomicUsize::new(0);
    let error = commit_client_native_health_projection(authority.as_ref(), stale_shape, || {
        mutations.fetch_add(1, AtomicOrdering::SeqCst)
    })
    .expect_err("A1 publication must not mutate health after A2 is live");
    assert!(error.is_retryable_publication(), "{error:?}");
    assert_eq!(mutations.load(AtomicOrdering::SeqCst), 0);
}

#[test]
fn exhausted_identity_suppresses_quic_candidate_rearm_and_maintenance_deadline() {
    let reconciliation = ClientUdpCarrierReconciliation::new();
    let owner = ClientUdpPathOwner::new(reconciliation.clone(), Duration::from_secs(1));
    let vacancy_before = owner.vacancy_not_before();
    let generation_before = reconciliation.generation();
    let mut claim = ClientUdpCandidateClaim::new(owner.clone());

    claim.finish_uncommitted(false);

    assert_eq!(owner.vacancy_not_before(), vacancy_before);
    assert_eq!(reconciliation.generation(), generation_before);
    assert!(
        owner
            .reconciliation_deadline_with_identity_availability(false)
            .is_none()
    );
}

#[test]
fn session_close_is_terminal_for_quic_open() {
    assert_eq!(
        client_udp_error_disposition(&RuntimeError::RemoteClosed(
            crate::protocol::CloseReason::PolicyRejected,
        )),
        ClientUdpErrorDisposition::Session,
    );
}

#[test]
fn carrier_local_path_close_remains_retryable_for_quic_open() {
    assert!(
        crate::runtime::relay::open::udp_stream_open_error_is_path_retryable(
            &RuntimeError::RemotePathClosed(crate::protocol::CloseReason::PolicyRejected)
        )
    );
}

#[test]
fn closed_native_transport_cannot_override_session_terminal() {
    assert!(!client_udp_native_close_authorizes_retry(
        true,
        &RuntimeError::RemoteClosed(crate::protocol::CloseReason::PolicyRejected),
    ));
}

#[test]
fn closed_native_transport_still_authorizes_carrier_local_retry() {
    assert!(client_udp_native_close_authorizes_retry(
        true,
        &RuntimeError::RemotePathClosed(crate::protocol::CloseReason::ProtocolError),
    ));
}

struct ClientOpenRaceFixture {
    context: ClientPathContext,
    session: ClientUdpPathSessionHandle,
    server_endpoint: UdpPathEndpoint,
    server_local_path: ServerLocalPath,
    server_context: ServerPathContext,
}

struct AcceptedTestCarrier {
    connection: UdpPathConnection,
    registration: ServerCarrierPathRegistration,
    _control_send: UdpPathSendStream,
    _control_recv: UdpPathRecvStream,
}

struct QuicCandidateEstablishmentObservation {
    started_at: tokio::time::Instant,
    events: std::sync::Mutex<Vec<(Duration, String)>>,
}

impl QuicCandidateEstablishmentObservation {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started_at: tokio::time::Instant::now(),
            events: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn record(&self, event: String) {
        let elapsed = self.started_at.elapsed();
        self.events
            .lock()
            .expect("candidate establishment observation lock")
            .push((elapsed, event));
    }

    fn report(&self) {
        for (elapsed, event) in self
            .events
            .lock()
            .expect("candidate establishment observation lock")
            .iter()
        {
            eprintln!("candidate establishment +{elapsed:?}: {event}");
        }
    }
}

impl ClientOpenRaceFixture {
    async fn new() -> Self {
        Self::new_with_provider(Arc::new(SystemCarrierNetworkProvider)).await
    }

    async fn new_with_provider(provider: Arc<dyn CarrierNetworkProvider>) -> Self {
        Self::new_with_limits(provider, ResourceLimits::default()).await
    }

    async fn new_with_limits(
        provider: Arc<dyn CarrierNetworkProvider>,
        limits: ResourceLimits,
    ) -> Self {
        Self::new_with_path_count(provider, limits, 1).await
    }

    async fn new_with_path_count(
        provider: Arc<dyn CarrierNetworkProvider>,
        limits: ResourceLimits,
        path_count: usize,
    ) -> Self {
        let shared_secret = SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
            .expect("test shared secret");
        let security = ServerSecurityConfig::for_test(shared_secret.clone());
        let client_security = ClientSecurityConfig::for_test(shared_secret);
        let crate::runtime::node::server::ServerIdentityRuntime {
            paths: server_context,
            ..
        } = crate::runtime::node::server::new_identity_runtime(
            Vec::new(),
            OutboundConfig::Direct,
            crate::config::DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
            security,
            MppPerformanceConfig::default(),
            limits,
        );
        let reserved =
            std::net::UdpSocket::bind("127.0.0.1:0").expect("reserve server QUIC address");
        let reserved_addr = reserved.local_addr().expect("reserved QUIC address");
        drop(reserved);
        let server_path = PathSpec {
            underlay: UnderlayProtocol::Udp,
            endpoint: CarrierEndpoint::single("127.0.0.1", reserved_addr.port())
                .expect("server carrier endpoint"),
            binding: PathBinding::default(),
            metadata: PathMetadata::default(),
        };
        let server_endpoint = UdpPathEndpoint::bind_server(&server_path, &server_context)
            .await
            .expect("bind server QUIC endpoint");
        let server_addr = server_endpoint.local_addr().expect("server QUIC address");
        let client_path = PathSpec {
            underlay: UnderlayProtocol::Udp,
            endpoint: CarrierEndpoint::single(server_addr.ip().to_string(), server_addr.port())
                .expect("client carrier endpoint"),
            binding: PathBinding::default(),
            metadata: PathMetadata::default(),
        };
        let context = ClientPathContext::new_with_carrier_network(
            (0..path_count)
                .map(|index| ClientPathConfig {
                    name: format!("path-{}", index + 1),
                    spec: client_path.clone(),
                    security: client_security.clone(),
                    tls: crate::transport::encrypted::test_client_tls_config(),
                })
                .collect(),
            limits,
            None,
            0,
            provider,
        )
        .expect("client QUIC context");
        let session = context.udp_sessions[0].clone();
        Self {
            context,
            session,
            server_endpoint,
            server_local_path: ServerLocalPath::new(0, server_path),
            server_context,
        }
    }

    fn spawn_server_accept(
        &self,
    ) -> tokio::task::JoinHandle<Result<AcceptedTestCarrier, RuntimeError>> {
        self.spawn_server_accept_with_observation(None)
    }

    fn spawn_server_accept_with_observation(
        &self,
        observation: Option<Arc<QuicCandidateEstablishmentObservation>>,
    ) -> tokio::task::JoinHandle<Result<AcceptedTestCarrier, RuntimeError>> {
        let endpoint = self.server_endpoint.clone();
        let local_path = self.server_local_path.clone();
        let context = self.server_context.clone();
        tokio::spawn(async move {
            if let Some(observation) = &observation {
                observation.record("server endpoint accept started".to_string());
            }
            let connection = endpoint
                .accept()
                .await
                .ok_or(RuntimeError::Protocol("test QUIC endpoint closed"));
            if let Some(observation) = &observation {
                // Endpoint::accept includes QUIC and H3 presentation setup;
                // this boundary does not separately time their internals.
                observation.record(format!(
                    "server endpoint accept returned (QUIC + H3 presentation): {:?}",
                    connection.as_ref().map(|_| ())
                ));
            }
            let connection = connection?;
            if let Some(observation) = &observation {
                observation.record("server MPP authentication started".to_string());
            }
            let handshake =
                accept_server_udp_path_handshake_for_test(&connection, &local_path, &context).await;
            if let Some(observation) = &observation {
                observation.record(format!(
                    "server MPP authentication returned: {:?}",
                    handshake.as_ref().map(|_| ())
                ));
            }
            let (registration, control_send, control_recv) = handshake?;
            Ok(AcceptedTestCarrier {
                connection,
                registration,
                _control_send: control_send,
                _control_recv: control_recv,
            })
        })
    }

    async fn establish_current(&self) -> AcceptedTestCarrier {
        let accepted = self.spawn_server_accept();
        self.session
            .prepare_connection(tokio::time::Instant::now() + Duration::from_secs(5))
            .await
            .expect("prepare client QUIC connection");
        tokio::time::timeout(Duration::from_secs(5), accepted)
            .await
            .expect("server QUIC handshake timeout")
            .expect("server QUIC handshake join")
            .expect("accept authenticated client QUIC carrier")
    }
}

struct BlockingResolutionProvider {
    block_call: AtomicUsize,
    calls: AtomicUsize,
    socket_create_calls: AtomicUsize,
    resolution_starts: std::sync::Mutex<Vec<(usize, tokio::time::Instant)>>,
    blocked_resolution_drops: std::sync::Mutex<Vec<(usize, tokio::time::Instant)>>,
    started: mpsc::UnboundedSender<usize>,
    release: Arc<tokio::sync::Notify>,
    observation: Option<Arc<QuicCandidateEstablishmentObservation>>,
}

struct BlockedResolutionDrop<'a> {
    call: usize,
    observations: &'a std::sync::Mutex<Vec<(usize, tokio::time::Instant)>>,
}

impl Drop for BlockedResolutionDrop<'_> {
    fn drop(&mut self) {
        self.observations
            .lock()
            .expect("blocked resolution observations")
            .push((self.call, tokio::time::Instant::now()));
    }
}

impl BlockingResolutionProvider {
    fn new(
        block_call: usize,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<usize>,
        Arc<tokio::sync::Notify>,
    ) {
        Self::new_with_observation(block_call, None)
    }

    fn new_with_observation(
        block_call: usize,
        observation: Option<Arc<QuicCandidateEstablishmentObservation>>,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<usize>,
        Arc<tokio::sync::Notify>,
    ) {
        let (started, started_rx) = mpsc::unbounded_channel();
        let release = Arc::new(tokio::sync::Notify::new());
        (
            Arc::new(Self {
                block_call: AtomicUsize::new(block_call),
                calls: AtomicUsize::new(0),
                socket_create_calls: AtomicUsize::new(0),
                resolution_starts: std::sync::Mutex::new(Vec::new()),
                blocked_resolution_drops: std::sync::Mutex::new(Vec::new()),
                started,
                release: release.clone(),
                observation,
            }),
            started_rx,
            release,
        )
    }

    fn calls(&self) -> usize {
        self.calls.load(AtomicOrdering::Acquire)
    }

    fn resolution_started_at(&self, call: usize) -> tokio::time::Instant {
        self.resolution_starts
            .lock()
            .expect("resolution start observations")
            .iter()
            .find_map(|(observed, at)| (*observed == call).then_some(*at))
            .expect("observed resolution call start")
    }

    fn blocked_resolution_dropped_at(&self, call: usize) -> tokio::time::Instant {
        self.blocked_resolution_drops
            .lock()
            .expect("blocked resolution observations")
            .iter()
            .find_map(|(observed, at)| (*observed == call).then_some(*at))
            .expect("observed blocked resolution destruction")
    }
}

impl CarrierNetworkProvider for BlockingResolutionProvider {
    fn resolve<'a>(&'a self, request: CarrierResolutionRequest<'a>) -> CarrierResolutionFuture<'a> {
        Box::pin(async move {
            request.validate()?;
            let call = self.calls.fetch_add(1, AtomicOrdering::AcqRel) + 1;
            self.resolution_starts
                .lock()
                .expect("resolution start observations")
                .push((call, tokio::time::Instant::now()));
            if let Some(observation) = &self.observation {
                observation.record(format!("provider resolution call {call} started"));
            }
            if call == self.block_call.load(AtomicOrdering::Acquire) {
                let _blocked = BlockedResolutionDrop {
                    call,
                    observations: &self.blocked_resolution_drops,
                };
                if let Some(observation) = &self.observation {
                    observation.record(format!("provider resolution call {call} blocked"));
                }
                let _ = self.started.send(call);
                self.release.notified().await;
            }
            let result = SystemCarrierNetworkProvider.resolve(request).await;
            if let Some(observation) = &self.observation {
                observation.record(format!(
                    "provider resolution call {call} returned: {result:?}"
                ));
            }
            result
        })
    }

    fn create_socket(&self, request: CarrierSocketRequest<'_>) -> std::io::Result<CarrierSocket> {
        self.socket_create_calls
            .fetch_add(1, AtomicOrdering::AcqRel);
        if let Some(observation) = &self.observation {
            observation.record(format!(
                "provider socket creation started for {}",
                request.remote_addr
            ));
        }
        let result = CarrierSocket::system(request);
        if let Some(observation) = &self.observation {
            observation.record(format!(
                "provider socket creation returned: {:?}",
                result.as_ref().map(|_| ())
            ));
        }
        result
    }
}

#[tokio::test]
async fn server_quic_observed_ingress_captures_the_real_authenticated_carrier_peer() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted = fixture.establish_current().await;
    assert_eq!(
        fixture.session.runtime.peer_status.live_path_active_port(
            fixture.session.runtime.session_id,
            UnderlayProtocol::Udp,
            PathId(fixture.session.runtime.path_index as u16),
        ),
        Some(
            fixture
                .server_endpoint
                .local_addr()
                .expect("server QUIC endpoint")
                .port()
        ),
        "management reads the authenticated live assignment, not configuration or Quinn's canonical locator",
    );
    let client_bind = fixture
        .session
        .owner
        .connection
        .lock()
        .await
        .as_ref()
        .expect("established client QUIC carrier")
        .endpoint
        .local_addr()
        .expect("client QUIC endpoint");
    assert!(client_bind.ip().is_unspecified());
    let expected_peer = SocketAddr::new(
        fixture
            .server_endpoint
            .local_addr()
            .expect("server QUIC endpoint")
            .ip(),
        client_bind.port(),
    );
    assert_eq!(accepted.connection.remote_address(), expected_peer);

    let ingress = accepted
        .registration
        .mpp_ingress()
        .expect("QUIC observed ingress");
    assert_eq!(ingress.peer(), expected_peer);
    assert_eq!(ingress.session_id(), fixture.context.session_id);
    assert_eq!(ingress.underlay(), UnderlayProtocol::Udp);
    assert_eq!(ingress.configured_path(), None);
    assert_eq!(ingress.path_id(), PathId(0));
    assert_eq!(
        ingress.path_instance_id(),
        accepted.registration.path_instance_id()
    );
}

async fn current_client_carrier(
    session: &ClientUdpPathSessionHandle,
) -> Option<ClientUdpCarrierInstance> {
    session
        .owner
        .connection
        .lock()
        .await
        .as_ref()
        .map(|connection| connection.carrier.clone())
}

async fn wait_for_client_owner_absence(session: &ClientUdpPathSessionHandle) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if current_client_carrier(session).await.is_none() {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("client QUIC owner retirement timeout");
}

#[tokio::test]
async fn spontaneous_native_close_atomically_retires_exact_owner_and_wakes_once() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted = fixture.establish_current().await;
    let current = current_client_carrier(&fixture.session)
        .await
        .expect("published client QUIC owner");
    let reconciliation = fixture.session.runtime.reconciliation.clone();
    let before_generation = reconciliation.generation();
    let mut changes = reconciliation.subscribe();
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
    assert_eq!(
        fixture
            .context
            .peer_status
            .carrier_count(fixture.context.session_id),
        1
    );

    current.connection.close();
    tokio::time::timeout(Duration::from_secs(5), changes.changed())
        .await
        .expect("native close reconciliation wake timeout")
        .expect("QUIC reconciliation source remains alive");
    wait_for_client_owner_absence(&fixture.session).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fixture.context.authenticated_carriers.snapshot().live_count == 0
                && fixture
                    .context
                    .peer_status
                    .carrier_count(fixture.context.session_id)
                    == 0
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("exact QUIC registrations were not released");

    assert_eq!(
        reconciliation.generation(),
        before_generation.wrapping_add(1),
        "one exact owner retirement emits one coalescing reconciliation wake",
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), changes.changed())
            .await
            .is_err(),
        "duplicate close observers emitted a second replacement wake",
    );
    let health = fixture.context.health().lock().expect("QUIC path health");
    let record = &health.udp[0];
    assert_eq!(record.path_instance_id(), Some(current.path_instance_id));
    assert!(!record.accepts_product_commit(current.path_instance_id));
    drop(health);
    drop(accepted);
}

#[tokio::test]
async fn active_product_flow_cannot_suppress_missing_quic_owner_reconciliation() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted = fixture.establish_current().await;
    let current = current_client_carrier(&fixture.session)
        .await
        .expect("published client QUIC owner");
    fixture
        .context
        .health()
        .lock()
        .expect("QUIC path health")
        .udp[0]
        .active_flows = 1;
    assert_eq!(
        fixture.context.udp_path_probe_expected_instance(0),
        None,
        "active Product work suppresses optional measurement",
    );

    let service_context = fixture.context.clone();
    let service = tokio::spawn(async move {
        crate::runtime::node::run_path_probe_service(
            service_context,
            Duration::from_secs(10),
            Duration::from_secs(1),
        )
        .await
    });
    let successor_accept = fixture.spawn_server_accept();
    let mut changes = fixture.session.runtime.reconciliation.subscribe();
    let closed_at = tokio::time::Instant::now();
    current.connection.close();
    drop(accepted);
    tokio::time::timeout(Duration::from_secs(5), changes.changed())
        .await
        .expect("native-close reconciliation wake timeout")
        .expect("QUIC reconciliation source remains alive");

    let successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("successor QUIC accept timeout")
        .expect("successor QUIC accept join")
        .expect("successor QUIC authentication");
    assert!(
        closed_at.elapsed() < Duration::from_secs(5),
        "event-driven owner reconciliation must not wait for the 10 s measurement ticker",
    );
    let replacement = current_client_carrier(&fixture.session)
        .await
        .expect("replacement QUIC owner");
    assert_ne!(replacement.path_instance_id, current.path_instance_id);
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
    drop(successor);
    service.abort();
    assert!(
        service
            .await
            .expect_err("probe service cancellation")
            .is_cancelled()
    );
}

#[tokio::test]
async fn cancelled_quic_candidate_leaves_a_bounded_reconcilable_vacancy() {
    let observation = QuicCandidateEstablishmentObservation::new();
    let (provider, mut started, _release) =
        BlockingResolutionProvider::new_with_observation(2, Some(observation.clone()));
    let fixture = ClientOpenRaceFixture::new_with_provider(provider.clone()).await;
    let accepted = fixture.establish_current().await;
    let predecessor = current_client_carrier(&fixture.session)
        .await
        .expect("predecessor QUIC owner");
    let predecessor_socket_calls = provider.socket_create_calls.load(AtomicOrdering::Acquire);
    {
        let mut health = fixture.context.health().lock().expect("QUIC path health");
        let record = &mut health.udp[0];
        assert_eq!(
            record.path_instance_id(),
            Some(predecessor.path_instance_id)
        );
        record.carrier_srtt_ms = Some(20.0);
        record.carrier_rttvar_ms = Some(10.0);
    }
    predecessor.connection.close();
    drop(accepted);
    wait_for_client_owner_absence(&fixture.session).await;
    let retry_interval = fixture.session.owner.reconciliation_attempt_timeout();
    assert_eq!(retry_interval, Duration::from_millis(765));
    assert!(
        retry_interval < Duration::from_secs(10),
        "owner-derived retry must not inherit the optional measurement period",
    );

    let mut changes = fixture.session.runtime.reconciliation.subscribe();
    let generation = fixture.session.runtime.reconciliation.generation();
    let session = fixture.session.clone();
    let candidate = tokio::spawn(async move { session.reconcile_connection_owner().await });
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .expect("candidate resolution start timeout")
            .expect("candidate resolution start channel"),
        2,
    );
    let cancelled_after = tokio::time::Instant::now();
    assert_eq!(
        fixture
            .session
            .runtime
            .reconciliation
            .wire_paths
            .lock()
            .expect("wire IDs")
            .occupied
            .len(),
        1,
        "the candidate owns its wire label before resolution completes",
    );
    candidate.abort();
    assert!(
        candidate
            .await
            .expect_err("candidate cancellation")
            .is_cancelled()
    );
    let cancellation_observed_at = tokio::time::Instant::now();
    assert!(
        fixture
            .session
            .runtime
            .reconciliation
            .wire_paths
            .lock()
            .expect("wire IDs")
            .occupied
            .is_empty()
    );
    observation.record("candidate cancellation joined".to_string());
    tokio::time::timeout(Duration::from_secs(5), changes.changed())
        .await
        .expect("cancelled candidate vacancy wake timeout")
        .expect("QUIC reconciliation source remains alive");
    assert_eq!(
        fixture.session.runtime.reconciliation.generation(),
        generation.wrapping_add(1),
        "candidate cancellation leaves exactly one dirty-vacancy wake",
    );
    let retry_at = fixture
        .session
        .reconciliation_deadline()
        .expect("cancelled candidate retains owner vacancy");
    assert!(retry_at > tokio::time::Instant::now());
    assert!(
        retry_at >= cancelled_after + retry_interval
            && retry_at <= cancellation_observed_at + retry_interval,
        "candidate Drop derives its deadline from the exact 765 ms owner clock",
    );

    assert!(current_client_carrier(&fixture.session).await.is_none());
    assert_eq!(
        provider.socket_create_calls.load(AtomicOrdering::Acquire),
        predecessor_socket_calls,
        "cancelled resolution never created a successor socket",
    );
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        0
    );
    assert_eq!(
        fixture
            .context
            .peer_status
            .carrier_count(fixture.context.session_id),
        0,
    );

    // Keep the same maintenance service alive across the timeout. Its immediate
    // optional measurement must not establish through the Demand path instead.
    fixture
        .context
        .health()
        .lock()
        .expect("QUIC path health")
        .udp[0]
        .active_flows = 1;
    assert_eq!(fixture.context.udp_path_probe_expected_instance(0), None);
    provider.block_call.store(3, AtomicOrdering::Release);
    let service_context = fixture.context.clone();
    let service = tokio::spawn(async move {
        crate::runtime::node::run_path_probe_service(
            service_context,
            Duration::from_secs(10),
            Duration::from_secs(1),
        )
        .await
    });
    let mut successor_accept =
        fixture.spawn_server_accept_with_observation(Some(observation.clone()));
    let settlement = tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(
            started.recv().await.expect("maintenance resolution start"),
            3
        );
        assert!(
            provider.resolution_started_at(3) >= retry_at,
            "maintenance attempted the vacancy before the cancellation deadline",
        );
        assert_eq!(
            fixture.session.owner.reconciliation_attempt_timeout(),
            retry_interval
        );
        assert_eq!(
            provider.socket_create_calls.load(AtomicOrdering::Acquire),
            predecessor_socket_calls,
        );

        // Call 3 remains Pending without a release notification. With this same
        // service and session alive, destruction comes from its actual timeout.
        changes.changed().await.expect("timeout vacancy wake");
        let timeout_observed_at = tokio::time::Instant::now();
        let timed_out_at = provider.blocked_resolution_dropped_at(3);
        assert!(timed_out_at >= retry_at + retry_interval);
        assert!(!service.is_finished());
        fixture
            .context
            .ensure_session_active()
            .expect("active test session");
        assert_eq!(
            fixture.session.runtime.reconciliation.generation(),
            generation.wrapping_add(2),
            "one timeout adds exactly one durable rearm after cancellation",
        );
        assert_eq!(provider.calls(), 3);
        assert!(current_client_carrier(&fixture.session).await.is_none());
        assert_eq!(
            fixture.context.authenticated_carriers.snapshot().live_count,
            0
        );
        assert_eq!(
            fixture
                .context
                .peer_status
                .carrier_count(fixture.context.session_id),
            0,
        );
        assert_eq!(
            provider.socket_create_calls.load(AtomicOrdering::Acquire),
            predecessor_socket_calls,
            "timed-out resolution never created a successor socket",
        );
        {
            let health = fixture.context.health().lock().expect("QUIC path health");
            assert_eq!(
                health.udp[0].path_instance_id(),
                Some(predecessor.path_instance_id)
            );
            assert!(!health.udp[0].accepts_product_commit(predecessor.path_instance_id));
        }
        let timeout_retry_at = fixture
            .session
            .reconciliation_deadline()
            .expect("timed-out candidate retains a maintenance deadline");
        assert!(
            timeout_retry_at >= timed_out_at + retry_interval
                && timeout_retry_at <= timeout_observed_at + retry_interval,
            "timeout Drop retains the same exact owner clock",
        );

        // Keep the real server available across later Native failures. Only
        // maintenance owns client retries, under the same single finite guard.
        loop {
            match (&mut successor_accept)
                .await
                .expect("successor accept join")
            {
                Ok(successor) => {
                    if let Some(replacement) = current_client_carrier(&fixture.session).await
                        && !replacement.connection.is_closed()
                    {
                        assert!(provider.calls() >= 4);
                        assert!(
                            provider.resolution_started_at(4) >= timeout_retry_at,
                            "maintenance retried before the timeout vacancy deadline",
                        );
                        assert_eq!(
                            fixture.session.owner.reconciliation_attempt_timeout(),
                            retry_interval,
                        );
                        return (successor, replacement);
                    }
                    drop(successor);
                }
                Err(error) => observation.record(format!(
                    "server successor attempt ended before publication: {error:?}"
                )),
            }
            successor_accept =
                fixture.spawn_server_accept_with_observation(Some(observation.clone()));
        }
    })
    .await;
    service.abort();
    assert!(
        service
            .await
            .expect_err("maintenance cancellation")
            .is_cancelled()
    );
    if !successor_accept.is_finished() {
        successor_accept.abort();
        if let Err(error) = successor_accept.await {
            assert!(error.is_cancelled());
        }
    }
    if settlement.is_err() {
        let owner = fixture.session.owner.connection.try_lock().map(|current| {
            current.as_ref().map(|connection| {
                (
                    connection.carrier.path_instance_id,
                    connection.carrier.connection.is_closed(),
                )
            })
        });
        eprintln!(
            "maintenance settlement failure: calls={}, owner(instance,closed)={owner:?}, \
             retry_interval={:?}, vacancy_not_before={:?}, deadline={:?}, generation={}, \
             socket_create_calls={}",
            provider.calls(),
            fixture.session.owner.reconciliation_attempt_timeout(),
            fixture.session.owner.vacancy_not_before(),
            fixture.session.reconciliation_deadline(),
            fixture.session.runtime.reconciliation.generation(),
            provider.socket_create_calls.load(AtomicOrdering::Acquire),
        );
        observation.report();
    }
    let (successor, replacement) = settlement.expect("bounded maintenance publishes successor");
    assert_ne!(replacement.path_instance_id, predecessor.path_instance_id);
    let health = fixture.context.health().lock().expect("QUIC path health");
    assert_eq!(
        health.udp[0].path_instance_id(),
        Some(replacement.path_instance_id)
    );
    assert!(health.udp[0].accepts_product_commit(replacement.path_instance_id));
    drop(health);
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
    assert_eq!(
        fixture
            .context
            .peer_status
            .carrier_count(fixture.context.session_id),
        1,
    );
    assert_eq!(fixture.session.reconciliation_deadline(), None);
    drop(successor);
}

#[tokio::test]
async fn concurrent_quic_reconciliation_starts_one_candidate_and_publishes_fresh_owner() {
    let (provider, mut started, release) = BlockingResolutionProvider::new(2);
    let fixture = ClientOpenRaceFixture::new_with_provider(provider.clone()).await;
    let accepted = fixture.establish_current().await;
    let predecessor = current_client_carrier(&fixture.session)
        .await
        .expect("predecessor QUIC owner");
    predecessor.connection.close();
    drop(accepted);
    wait_for_client_owner_absence(&fixture.session).await;

    let successor_accept = fixture.spawn_server_accept();
    let left_session = fixture.session.clone();
    let left = tokio::spawn(async move { left_session.reconcile_connection_owner().await });
    let right_session = fixture.session.clone();
    let right = tokio::spawn(async move { right_session.reconcile_connection_owner().await });
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .expect("replacement resolution start timeout")
            .expect("replacement resolution start channel"),
        2,
    );
    tokio::task::yield_now().await;
    assert_eq!(
        provider.calls(),
        2,
        "owner mutex admits only one candidate for the vacancy generation",
    );
    release.notify_one();
    let successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("successor QUIC accept timeout")
        .expect("successor QUIC accept join")
        .expect("successor QUIC authentication");
    left.await
        .expect("left reconciliation join")
        .expect("left reconciliation result");
    right
        .await
        .expect("right reconciliation join")
        .expect("right reconciliation result");
    assert_eq!(provider.calls(), 2);

    let replacement = current_client_carrier(&fixture.session)
        .await
        .expect("replacement QUIC owner");
    assert_ne!(replacement.path_instance_id, predecessor.path_instance_id);
    let health = fixture.context.health().lock().expect("QUIC path health");
    assert_eq!(
        health.udp[0].path_instance_id(),
        Some(replacement.path_instance_id)
    );
    assert!(health.udp[0].accepts_product_commit(replacement.path_instance_id));
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
    drop(health);
    drop(successor);
}

async fn read_test_stream_open(
    connection: &UdpPathConnection,
    stream_id: StreamId,
    limits: CodecLimits,
) -> Result<(UdpPathSendStream, UdpPathRecvStream), RuntimeError> {
    let (send, mut recv) = connection.accept_bi().await?;
    assert!(matches!(
        udp_path_read_frame(&mut recv, limits).await?,
        Frame::OpenStream {
            stream_id: opened,
            ..
        } if opened == stream_id
    ));
    assert!(matches!(
        udp_path_read_frame(&mut recv, limits).await?,
        Frame::StreamMaxData {
            stream_id: opened,
            ..
        } if opened == stream_id
    ));
    Ok((send, recv))
}

async fn fail_test_stream_with_carrier_lifetime_loss(
    connection: UdpPathConnection,
    stream_id: StreamId,
    limits: CodecLimits,
) -> Result<(), RuntimeError> {
    let (_send, _recv) = read_test_stream_open(&connection, stream_id, limits).await?;
    connection.close();
    Ok(())
}

async fn accept_test_stream(
    connection: UdpPathConnection,
    stream_id: StreamId,
    limits: CodecLimits,
) -> Result<(), RuntimeError> {
    let (mut send, _recv) = read_test_stream_open(&connection, stream_id, limits).await?;
    udp_path_write_frame(
        &mut send,
        &Frame::StreamMaxData {
            stream_id,
            max_offset: 65_536,
        },
        limits,
    )
    .await
}

async fn accept_test_datagram_request(
    connection: UdpPathConnection,
    limits: CodecLimits,
) -> Result<(), RuntimeError> {
    let (mut send, _recv) = connection.accept_bi().await?;
    udp_path_write_frame(&mut send, &Frame::SessionReady, limits).await
}

#[tokio::test]
async fn repair_pair_cancellation_returns_partially_allocated_native_credit() {
    let fixture = ClientOpenRaceFixture::new_with_limits(
        Arc::new(SystemCarrierNetworkProvider),
        ResourceLimits {
            // The authenticated control request owns one slot. One remains:
            // an ordinary half can open, but a pair cannot complete.
            max_quic_concurrent_bidi_streams: 2,
            ..ResourceLimits::default()
        },
    )
    .await;
    let accepted = fixture.establish_current().await;
    let carrier = current_client_carrier(&fixture.session).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut pair = Box::pin(carrier.connection.open_reliable_pair());
        let (mut partial_send, mut partial_recv) = tokio::select! {
            result = &mut pair => panic!("pair exceeded native credit: {}", result.is_ok()),
            partial = accepted.connection.accept_bi() => partial.unwrap(),
        };
        let partial_id = partial_send.request_stream_id();
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(pair.as_mut().poll(cx).is_pending())
            })
            .await
        );
        drop(pair);
        assert!(
            udp_path_read_frame(&mut partial_recv, fixture.server_context.codec_limits)
                .await
                .is_err(),
            "cancelled half must finish or reset without Product OPEN"
        );
        partial_send.cancel_pending_response();
        drop((partial_send, partial_recv));

        // Native credit is reclaimed, not bypassed. A later unpaired request
        // can use that one slot without restarting the physical connection.
        let (opened, received) = tokio::join!(
            carrier.connection.open_bi(),
            accepted.connection.accept_bi(),
        );
        let (mut send, _recv) = opened.unwrap();
        let (_peer_send, mut peer_recv) = received.unwrap();
        assert!(send.request_stream_id() > partial_id);
        udp_path_write_frame(
            &mut send,
            &Frame::SessionReady,
            fixture.server_context.codec_limits,
        )
        .await
        .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut peer_recv, fixture.server_context.codec_limits)
                .await
                .unwrap(),
            Frame::SessionReady
        );
        assert!(!carrier.connection.is_closed());
    })
    .await
    .expect("partial pair cancellation must release native ownership");
}

#[tokio::test]
async fn repair_graceful_response_eof_preserves_request_half_and_ordinary_terminal() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted = fixture.establish_current().await;
    let carrier = current_client_carrier(&fixture.session).await.unwrap();
    let stream_id = StreamId(1032);
    let limits = fixture.server_context.codec_limits;
    tokio::time::timeout(Duration::from_secs(5), async {
        let ((mut ordinary_send, _ordinary_recv), (mut repair_send, repair_recv)) =
            carrier.connection.open_reliable_pair().await.unwrap();
        let open = Frame::OpenStreamRepair {
            stream_id,
            parent_request_id: ordinary_send.request_stream_id(),
        };
        // Publish both actual H3 requests before accepting their independent halves.
        udp_path_write_frame(&mut ordinary_send, &Frame::Ping { nonce: 1 }, limits)
            .await
            .unwrap();
        let (_peer_ordinary_send, mut peer_ordinary_recv) =
            accepted.connection.accept_bi().await.unwrap();
        assert_eq!(
            udp_path_read_frame(&mut peer_ordinary_recv, limits)
                .await
                .unwrap(),
            Frame::Ping { nonce: 1 }
        );
        udp_path_write_frame(&mut repair_send, &open, limits)
            .await
            .unwrap();
        let (mut peer_repair_send, mut peer_repair_recv) =
            accepted.connection.accept_bi().await.unwrap();
        assert_eq!(
            udp_path_read_frame(&mut peer_repair_recv, limits)
                .await
                .unwrap(),
            open
        );

        // Explicit finish emits HTTP 200 plus clean EOF. Dropping a pending
        // server response would instead emit 404 and test a different failure.
        super::super::io::udp_path_finish_stream(&mut peer_repair_send)
            .await
            .unwrap();
        // Consume EOF exactly once through the production read-half owner.
        // Completion of this half must not consume the independent send half
        // or cancel the parent's ordinary terminal receive/drain transaction.
        super::super::repair::read_repair_channel(repair_recv, stream_id, limits, |_| async {
            panic!("finished response half cannot deliver another repair frame")
        })
        .await
        .expect("graceful EOF completes only the repair receive half");
        let tail = Frame::StreamData {
            stream_id,
            offset: 0,
            payload: bytes::Bytes::from_static(b"last repair"),
        };
        udp_path_write_frame(&mut repair_send, &tail, limits)
            .await
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut peer_repair_recv, limits)
                .await
                .unwrap(),
            tail
        );
        let fin = Frame::StreamFin {
            stream_id,
            final_offset: 0,
        };
        udp_path_write_frame(&mut ordinary_send, &fin, limits)
            .await
            .unwrap();
        super::super::io::udp_path_finish_stream(&mut ordinary_send)
            .await
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut peer_ordinary_recv, limits)
                .await
                .unwrap(),
            fin
        );
        assert!(!carrier.connection.is_closed());
    })
    .await
    .expect("graceful repair half-close must preserve reverse data and ordinary terminal delivery");
}

#[tokio::test]
async fn repair_companion_is_bidirectional_survives_half_close_and_fails_only_attachment() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted = fixture.establish_current().await;
    let stream_id = StreamId(1030);
    let limits = fixture.server_context.codec_limits;
    tokio::time::timeout(Duration::from_secs(5), async {
        let opening = spawn_test_open(&fixture.session, stream_id);
        let (mut ordinary_send, _ordinary_recv) =
            read_test_stream_open(&accepted.connection, stream_id, limits)
                .await
                .unwrap();
        let parent_request_id = ordinary_send.request_stream_id();
        udp_path_write_frame(
            &mut ordinary_send,
            &Frame::StreamMaxData {
                stream_id,
                max_offset: 65_536,
            },
            limits,
        )
        .await
        .unwrap();
        let mut opened = opening.await.unwrap().unwrap();
        let (mut repair_send, mut repair_recv) = accepted.connection.accept_bi().await.unwrap();
        assert_eq!(
            udp_path_read_frame(&mut repair_recv, limits).await.unwrap(),
            Frame::OpenStreamRepair {
                stream_id,
                parent_request_id
            }
        );
        let up = Frame::StreamData {
            stream_id,
            offset: 0,
            payload: bytes::Bytes::from_static(b"up"),
        };
        opened
            .commands
            .try_enqueue_reinjection_frame(up.clone(), TrafficClass::Throughput)
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut repair_recv, limits).await.unwrap(),
            up
        );
        let down = Frame::StreamData {
            stream_id,
            offset: 0,
            payload: bytes::Bytes::from_static(b"down"),
        };
        udp_path_write_frame(&mut repair_send, &down, limits)
            .await
            .unwrap();
        assert_eq!(opened.frames.recv().await.unwrap().unwrap(), down);

        // Normal response FIN/EOF must leave the request direction usable,
        // including repair. Do not replace this with a timer-based assertion.
        let fin = Frame::StreamFin {
            stream_id,
            final_offset: 4,
        };
        udp_path_write_frame(&mut ordinary_send, &fin, limits)
            .await
            .unwrap();
        super::super::io::udp_path_finish_stream(&mut ordinary_send)
            .await
            .unwrap();
        assert_eq!(opened.frames.recv().await.unwrap().unwrap(), fin);
        let tail = Frame::StreamData {
            stream_id,
            offset: 2,
            payload: bytes::Bytes::from_static(b"tail"),
        };
        opened
            .commands
            .try_enqueue_reinjection_frame(tail.clone(), TrafficClass::Throughput)
            .unwrap();
        assert_eq!(
            udp_path_read_frame(&mut repair_recv, limits).await.unwrap(),
            tail
        );

        // A malformed companion frame is an operation failure, unlike clean
        // directional EOF. It must not close the authenticated carrier/siblings.
        udp_path_write_frame(
            &mut repair_send,
            &Frame::StreamData {
                stream_id: StreamId(stream_id.0 + 1),
                offset: 0,
                payload: bytes::Bytes::from_static(b"wrong owner"),
            },
            limits,
        )
        .await
        .unwrap();
        let error = opened.frames.recv().await.unwrap().unwrap_err();
        assert!(matches!(
            error,
            RuntimeError::Protocol("unexpected QUIC repair attachment frame")
        ));
        assert_eq!(
            client_udp_error_disposition(&error),
            ClientUdpErrorDisposition::Operation
        );
        assert!(!accepted.connection.is_closed());
        let current = current_client_carrier(&fixture.session).await.unwrap();
        assert_eq!(current.path_instance_id, opened.path_instance_id);
        assert!(!current.connection.is_closed());

        let sibling_id = StreamId(1031);
        let sibling_opening = spawn_test_open(&fixture.session, sibling_id);
        let (mut sibling_send, _sibling_recv) =
            read_test_stream_open(&accepted.connection, sibling_id, limits)
                .await
                .unwrap();
        udp_path_write_frame(
            &mut sibling_send,
            &Frame::StreamMaxData {
                stream_id: sibling_id,
                max_offset: 65_536,
            },
            limits,
        )
        .await
        .unwrap();
        let mut sibling = sibling_opening.await.unwrap().unwrap();
        let sibling_data = Frame::StreamData {
            stream_id: sibling_id,
            offset: 0,
            payload: bytes::Bytes::from_static(b"live"),
        };
        udp_path_write_frame(&mut sibling_send, &sibling_data, limits)
            .await
            .unwrap();
        assert_eq!(sibling.frames.recv().await.unwrap().unwrap(), sibling_data);
    })
    .await
    .expect("paired attachment and sibling must make progress");
}

fn install_open_failure_pause(
    session: &ClientUdpPathSessionHandle,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<CarrierPathInstanceId>,
    Arc<tokio::sync::Notify>,
) {
    let (reached, receiver) = tokio::sync::mpsc::unbounded_channel();
    let resume = Arc::new(tokio::sync::Notify::new());
    session.set_retryable_open_failure_hook(Some(ClientUdpRetryableOpenFailureTestHook {
        reached,
        resume: resume.clone(),
    }));
    (receiver, resume)
}

fn install_accepted_open_pause(
    session: &ClientUdpPathSessionHandle,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<(ClientUdpAcceptedOpenKind, CarrierPathInstanceId)>,
    Arc<tokio::sync::Notify>,
) {
    let (reached, receiver) = tokio::sync::mpsc::unbounded_channel();
    let resume = Arc::new(tokio::sync::Notify::new());
    session.set_accepted_open_hook(Some(ClientUdpAcceptedOpenTestHook {
        reached,
        resume: resume.clone(),
    }));
    (receiver, resume)
}

fn spawn_test_open(
    session: &ClientUdpPathSessionHandle,
    stream_id: StreamId,
) -> tokio::task::JoinHandle<Result<OpenedReliableCarrierStream, RuntimeError>> {
    let session = session.clone();
    tokio::spawn(async move {
        session
            .open_stream(
                stream_id,
                TargetAddr::Ip(SocketAddr::from(([127, 0, 0, 1], 80))),
                TrafficClass::Latency,
                StreamDemandHint::Latency,
                Default::default(),
                tokio::time::Instant::now() + Duration::from_secs(10),
                65_536,
            )
            .await
    })
}

async fn open_test_relay_remote(
    fixture: &ClientOpenRaceFixture,
    connection: UdpPathConnection,
    stream_id: StreamId,
) -> (
    crate::runtime::stream::ReliableRelayRemoteSet,
    crate::runtime::stream::ReliableRelayRemoteInput,
) {
    let accepted_stream = tokio::spawn(accept_test_stream(
        connection,
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let opened = spawn_test_open(&fixture.session, stream_id)
        .await
        .expect("client Product open join")
        .expect("client Product open");
    accepted_stream
        .await
        .expect("server Product accept join")
        .expect("server Product accept");
    crate::runtime::stream::ReliableRelayRemoteSet::new(
        crate::runtime::stream::OpenedRemoteStream::from_opened_carrier(opened, 0, 65_536),
        8,
    )
}

fn spawn_test_datagram_open(
    session: &ClientUdpPathSessionHandle,
) -> tokio::task::JoinHandle<Result<ClientUdpDatagramStream, RuntimeError>> {
    let session = session.clone();
    tokio::spawn(async move {
        session
            .open_datagram_stream(tokio::time::Instant::now() + Duration::from_secs(10))
            .await
    })
}

#[test]
fn address_retry_uses_rfc_delay_for_normal_budgets() {
    assert_eq!(
        quic_address_attempt_delay(Duration::from_secs(4), 3),
        QUIC_ADDRESS_ATTEMPT_DELAY
    );
}

#[test]
fn address_retry_fits_alternates_inside_short_budget() {
    assert_eq!(
        quic_address_attempt_delay(Duration::from_millis(120), 3),
        Duration::from_millis(30)
    );
    assert_eq!(
        quic_address_attempt_delay(Duration::from_nanos(1), 1),
        Duration::ZERO
    );
}

#[test]
fn stream_open_path_status_uses_carrier_instance_and_sequence_fences() {
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let old_instance = next_carrier_path_instance_id();
    state.install_peer_path_usage(
        UnderlayProtocol::Udp,
        0,
        old_instance,
        4,
        PathUsage::Available,
    );

    assert!(
        apply_client_udp_path_status(
            &state,
            0,
            old_instance,
            PathId(0),
            PathId(0),
            5,
            PathUsage::Backup,
        )
        .expect("matching stream-open PATH_STATUS")
    );
    assert!(
        !apply_client_udp_path_status(
            &state,
            0,
            old_instance,
            PathId(0),
            PathId(0),
            4,
            PathUsage::Available,
        )
        .expect("stale stream-open PATH_STATUS")
    );

    let replacement_instance = next_carrier_path_instance_id();
    state.install_peer_path_usage(
        UnderlayProtocol::Udp,
        0,
        replacement_instance,
        0,
        PathUsage::Available,
    );
    assert!(
        !apply_client_udp_path_status(
            &state,
            0,
            old_instance,
            PathId(0),
            PathId(0),
            99,
            PathUsage::Backup,
        )
        .expect("prior carrier stream-open PATH_STATUS")
    );
    assert_eq!(
        state.peer_path_usage(UnderlayProtocol::Udp, 0),
        Some(PathUsage::Available),
    );
}

#[test]
fn stream_open_path_status_rejects_a_different_wire_path() {
    let state = ClientPathState::new(ClientPathHealth::new(
        Vec::new(),
        vec![ClientPathHealthRecord::default()],
    ));
    let instance = next_carrier_path_instance_id();
    state.install_peer_path_usage(UnderlayProtocol::Udp, 0, instance, 0, PathUsage::Available);

    assert!(
        apply_client_udp_path_status(
            &state,
            0,
            instance,
            PathId(0),
            PathId(1),
            1,
            PathUsage::Backup,
        )
        .is_err()
    );
}

#[tokio::test]
async fn stale_carrier_lifetime_open_failure_keeps_the_replacement_connection() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let first_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("first client QUIC carrier");
    let stream_id = StreamId(942);
    let rejected = tokio::spawn(fail_test_stream_with_carrier_lifetime_loss(
        first.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let (mut failure_reached, resume_failure) = install_open_failure_pause(&fixture.session);
    let mut opening = spawn_test_open(&fixture.session, stream_id);
    let failed_instance = tokio::time::timeout(Duration::from_secs(5), failure_reached.recv())
        .await
        .expect("real QUIC open failure hook timeout")
        .expect("real QUIC open failure hook closed");
    assert_eq!(failed_instance, first_carrier.path_instance_id);
    tokio::time::timeout(Duration::from_secs(5), rejected)
        .await
        .expect("server rejection timeout")
        .expect("server rejection join")
        .expect("publish carrier-lifetime loss");

    // A different exact owner retires the failed carrier and publishes its
    // successor while the first open's error callback is deliberately stale.
    fixture
        .session
        .drop_failed_connection_instance(first_carrier.path_instance_id)
        .await;
    drop(first);
    let replacement = fixture.establish_current().await;
    let replacement_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("replacement client QUIC carrier");
    assert_ne!(
        replacement_carrier.path_instance_id,
        first_carrier.path_instance_id
    );
    let accepted = tokio::spawn(accept_test_stream(
        replacement.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let replacement_lifetime = replacement_carrier.connection.clone();
    let replacement_generation = fixture.session.runtime.reconciliation.generation();
    assert!(
        !fixture
            .session
            .retire_failed_connection_instance(first_carrier.path_instance_id)
            .await,
        "stale N cleanup must not match owner N+1",
    );
    assert_eq!(
        fixture.session.runtime.reconciliation.generation(),
        replacement_generation,
        "stale N cleanup must not emit a replacement wake for N+1",
    );

    resume_failure.notify_one();
    tokio::select! {
        biased;
        result = &mut opening => {
            let opened = result
                .expect("stale-failure open task join")
                .expect("stale failure retries on the already-published replacement");
            assert_eq!(opened.path_instance_id, replacement_carrier.path_instance_id);
        }
        () = replacement_lifetime.wait_closed() => {
            panic!(
                "old released HEAD let a stale open failure retire replacement instance {:?}",
                replacement_carrier.path_instance_id,
            );
        }
        () = tokio::time::sleep(Duration::from_secs(5)) => {
            panic!("stale-failure retry neither completed nor reported replacement retirement");
        }
    }
    tokio::time::timeout(Duration::from_secs(5), accepted)
        .await
        .expect("replacement stream accept timeout")
        .expect("replacement stream accept join")
        .expect("accept retry on replacement carrier");
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .expect("replacement remains installed")
            .path_instance_id,
        replacement_carrier.path_instance_id,
    );
}

#[tokio::test]
async fn current_carrier_lifetime_open_failure_retires_and_retries() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let first_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("first client QUIC carrier");
    let stream_id = StreamId(943);
    let rejected = tokio::spawn(fail_test_stream_with_carrier_lifetime_loss(
        first.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let (mut failure_reached, resume_failure) = install_open_failure_pause(&fixture.session);
    let opening = spawn_test_open(&fixture.session, stream_id);
    let failed_instance = tokio::time::timeout(Duration::from_secs(5), failure_reached.recv())
        .await
        .expect("real QUIC open failure hook timeout")
        .expect("real QUIC open failure hook closed");
    assert_eq!(failed_instance, first_carrier.path_instance_id);
    tokio::time::timeout(Duration::from_secs(5), rejected)
        .await
        .expect("server rejection timeout")
        .expect("server rejection join")
        .expect("publish carrier-lifetime loss");
    drop(first);

    // No successor exists yet: the callback is current and must retire this
    // exact carrier before the ordinary retry establishes another one.
    let successor_accept = fixture.spawn_server_accept();
    resume_failure.notify_one();
    let successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("successor carrier handshake timeout")
        .expect("successor carrier handshake join")
        .expect("accept successor carrier");
    let accepted = tokio::spawn(accept_test_stream(
        successor.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let opened = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .expect("current-failure retry timeout")
        .expect("current-failure open task join")
        .expect("current failure retries successfully");
    tokio::time::timeout(Duration::from_secs(5), accepted)
        .await
        .expect("successor stream accept timeout")
        .expect("successor stream accept join")
        .expect("accept retry on successor carrier");
    assert_ne!(opened.path_instance_id, first_carrier.path_instance_id);
    assert!(first_carrier.connection.is_closed());
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .expect("successor remains installed")
            .path_instance_id,
        opened.path_instance_id,
    );
}

#[tokio::test]
async fn reliable_accepted_n_take_first_retries_on_real_n_plus_one() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let first_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("first client QUIC carrier");
    let stream_id = StreamId(944);
    let accepted_n = tokio::spawn(accept_test_stream(
        first.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let (mut accepted_reached, resume_accepted) = install_accepted_open_pause(&fixture.session);
    let opening = spawn_test_open(&fixture.session, stream_id);
    let (kind, accepted_instance) =
        tokio::time::timeout(Duration::from_secs(5), accepted_reached.recv())
            .await
            .expect("reliable Accepted-N hook timeout")
            .expect("reliable Accepted-N hook closed");
    assert_eq!(kind, ClientUdpAcceptedOpenKind::Reliable);
    assert_eq!(accepted_instance, first_carrier.path_instance_id);
    tokio::time::timeout(Duration::from_secs(5), accepted_n)
        .await
        .expect("server Accepted-N response timeout")
        .expect("server Accepted-N response join")
        .expect("server accepts N reliable Product stream");

    // A real physical owner closes and takes N, then publishes N+1 through
    // the same handle while N's already accepted value is paused.
    first_carrier.connection.close();
    drop(first);
    let successor_accept = fixture.spawn_server_accept();
    fixture
        .session
        .prepare_connection(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .expect("publish successor QUIC carrier");
    let successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("successor handshake timeout")
        .expect("successor handshake join")
        .expect("accept successor carrier");
    let successor_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("successor client QUIC carrier");
    assert_ne!(
        successor_carrier.path_instance_id,
        first_carrier.path_instance_id
    );
    let accepted_n_plus_one = tokio::spawn(accept_test_stream(
        successor.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));

    resume_accepted.notify_one();
    let opened = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .expect("reliable Accepted-N settlement timeout")
        .expect("reliable Accepted-N task join")
        .expect("take-first settlement retries within the released bound");
    assert_eq!(
        opened.path_instance_id, successor_carrier.path_instance_id,
        "a take-first Accepted N must never escape as the Product owner",
    );
    tokio::time::timeout(Duration::from_secs(5), accepted_n_plus_one)
        .await
        .expect("server N+1 stream accept timeout")
        .expect("server N+1 stream accept join")
        .expect("accept bounded retry on N+1");
}

#[tokio::test]
async fn reliable_accepted_n_commit_first_remains_n_until_subsequent_take() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let first_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("first client QUIC carrier");
    let stream_id = StreamId(945);
    let accepted_n = tokio::spawn(accept_test_stream(
        first.connection.clone(),
        stream_id,
        fixture.server_context.codec_limits,
    ));
    let (mut accepted_reached, resume_accepted) = install_accepted_open_pause(&fixture.session);
    let opening = spawn_test_open(&fixture.session, stream_id);
    let (kind, accepted_instance) =
        tokio::time::timeout(Duration::from_secs(5), accepted_reached.recv())
            .await
            .expect("reliable commit-first hook timeout")
            .expect("reliable commit-first hook closed");
    assert_eq!(kind, ClientUdpAcceptedOpenKind::Reliable);
    assert_eq!(accepted_instance, first_carrier.path_instance_id);
    tokio::time::timeout(Duration::from_secs(5), accepted_n)
        .await
        .expect("server commit-first response timeout")
        .expect("server commit-first response join")
        .expect("server accepts N reliable Product stream");

    resume_accepted.notify_one();
    let opened = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .expect("reliable commit-first settlement timeout")
        .expect("reliable commit-first task join")
        .expect("commit-first returns the accepted Product owner");
    assert_eq!(opened.path_instance_id, first_carrier.path_instance_id);

    // Only after N was returned do we close/take it and publish N+1. That
    // later lifecycle event cannot retroactively invalidate the committed N.
    first_carrier.connection.close();
    drop(first);
    let successor_accept = fixture.spawn_server_accept();
    fixture
        .session
        .prepare_connection(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .expect("publish post-commit successor");
    let _successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("post-commit successor timeout")
        .expect("post-commit successor join")
        .expect("accept post-commit successor");
    assert_ne!(
        current_client_carrier(&fixture.session)
            .await
            .expect("post-commit successor remains current")
            .path_instance_id,
        opened.path_instance_id,
    );
}

#[tokio::test]
async fn datagram_accepted_n_take_first_retries_on_real_n_plus_one() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let first_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("first client QUIC carrier");
    let accepted_n = tokio::spawn(accept_test_datagram_request(
        first.connection.clone(),
        fixture.server_context.codec_limits,
    ));
    let (mut accepted_reached, resume_accepted) = install_accepted_open_pause(&fixture.session);
    let opening = spawn_test_datagram_open(&fixture.session);
    let (kind, accepted_instance) =
        tokio::time::timeout(Duration::from_secs(5), accepted_reached.recv())
            .await
            .expect("datagram Accepted-N hook timeout")
            .expect("datagram Accepted-N hook closed");
    assert_eq!(kind, ClientUdpAcceptedOpenKind::Datagram);
    assert_eq!(accepted_instance, first_carrier.path_instance_id);
    tokio::time::timeout(Duration::from_secs(5), accepted_n)
        .await
        .expect("server accepts N datagram request timeout")
        .expect("server accepts N datagram request join")
        .expect("server accepts N HTTP/3 Product request");

    first_carrier.connection.close();
    drop(first);
    let successor_accept = fixture.spawn_server_accept();
    fixture
        .session
        .prepare_connection(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .expect("publish successor QUIC carrier");
    let successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("successor datagram handshake timeout")
        .expect("successor datagram handshake join")
        .expect("accept successor datagram carrier");
    let successor_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("successor datagram client carrier");
    let accepted_n_plus_one = tokio::spawn(accept_test_datagram_request(
        successor.connection.clone(),
        fixture.server_context.codec_limits,
    ));

    resume_accepted.notify_one();
    let opened = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .expect("datagram Accepted-N settlement timeout")
        .expect("datagram Accepted-N task join")
        .expect("take-first datagram settlement retries within the released bound");
    assert_eq!(
        opened.path_instance_id, successor_carrier.path_instance_id,
        "a take-first datagram request on N must not escape",
    );
    tokio::time::timeout(Duration::from_secs(5), accepted_n_plus_one)
        .await
        .expect("server N+1 datagram accept timeout")
        .expect("server N+1 datagram accept join")
        .expect("accept bounded datagram retry on N+1");
}

#[tokio::test]
async fn datagram_accepted_n_commit_first_remains_n_until_subsequent_take() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let first_carrier = current_client_carrier(&fixture.session)
        .await
        .expect("first client QUIC carrier");
    let accepted_n = tokio::spawn(accept_test_datagram_request(
        first.connection.clone(),
        fixture.server_context.codec_limits,
    ));
    let (mut accepted_reached, resume_accepted) = install_accepted_open_pause(&fixture.session);
    let opening = spawn_test_datagram_open(&fixture.session);
    let (kind, accepted_instance) =
        tokio::time::timeout(Duration::from_secs(5), accepted_reached.recv())
            .await
            .expect("datagram commit-first hook timeout")
            .expect("datagram commit-first hook closed");
    assert_eq!(kind, ClientUdpAcceptedOpenKind::Datagram);
    assert_eq!(accepted_instance, first_carrier.path_instance_id);
    tokio::time::timeout(Duration::from_secs(5), accepted_n)
        .await
        .expect("server datagram commit-first timeout")
        .expect("server datagram commit-first join")
        .expect("server accepts N HTTP/3 Product request");

    resume_accepted.notify_one();
    let opened = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .expect("datagram commit-first settlement timeout")
        .expect("datagram commit-first task join")
        .expect("datagram commit-first returns the accepted owner");
    assert_eq!(opened.path_instance_id, first_carrier.path_instance_id);

    first_carrier.connection.close();
    drop(first);
    let successor_accept = fixture.spawn_server_accept();
    fixture
        .session
        .prepare_connection(tokio::time::Instant::now() + Duration::from_secs(5))
        .await
        .expect("publish post-commit datagram successor");
    let _successor = tokio::time::timeout(Duration::from_secs(5), successor_accept)
        .await
        .expect("post-commit datagram successor timeout")
        .expect("post-commit datagram successor join")
        .expect("accept post-commit datagram successor");
    assert_ne!(
        current_client_carrier(&fixture.session)
            .await
            .expect("post-commit datagram successor remains current")
            .path_instance_id,
        opened.path_instance_id,
    );
}

#[test]
fn accepted_companion_failure_preserves_request_and_connection_authority() {
    use crate::runtime::error::reliable_path_error_is_migratable;

    let refused =
        || RuntimeError::QuicCarrier(QuicCarrierError::H3Status(http::StatusCode::NOT_FOUND));
    assert!(
        !reliable_path_error_is_migratable(&refused()),
        "ordinary HTTP refusal must retain its existing terminal semantics"
    );
    for source in [
        refused(),
        RuntimeError::QuicCarrier(QuicCarrierError::FrameTooLarge),
    ] {
        let original_message = source.to_string();
        let scoped = client_repair_attachment_error(source);
        assert!(reliable_path_error_is_migratable(&scoped));
        assert_eq!(
            client_udp_error_disposition(&scoped),
            ClientUdpErrorDisposition::Operation
        );
        assert_eq!(
            std::error::Error::source(&scoped)
                .expect("preserved transport source")
                .to_string(),
            original_message
        );
    }

    let physical =
        client_repair_attachment_error(RuntimeError::QuicCarrier(QuicCarrierError::Read(
            quinn::ReadError::ConnectionLost(quinn::ConnectionError::LocallyClosed),
        )));
    assert!(reliable_path_error_is_migratable(&physical));
    assert_eq!(
        client_udp_error_disposition(&physical),
        ClientUdpErrorDisposition::CarrierLifetime
    );
    let session =
        client_repair_attachment_error(RuntimeError::RemoteClosed(CloseReason::PolicyRejected));
    assert!(!reliable_path_error_is_migratable(&session));
    assert_eq!(
        client_udp_error_disposition(&session),
        ClientUdpErrorDisposition::Session
    );
    let reset = client_repair_attachment_error(RuntimeError::RemoteReset(
        crate::protocol::ResetReason::PolicyRejected,
    ));
    assert!(!reliable_path_error_is_migratable(&reset));
    assert!(matches!(reset, RuntimeError::RemoteReset(_)));
}

#[test]
fn product_error_disposition_separates_session_carrier_and_operation_authority() {
    assert_eq!(
        client_udp_error_disposition(&RuntimeError::RemoteClosed(CloseReason::Normal)),
        ClientUdpErrorDisposition::Session,
    );
    for carrier in [
        RuntimeError::QuicCarrier(QuicCarrierError::Io(std::io::Error::other(
            "established socket failed",
        ))),
        RuntimeError::QuicCarrier(QuicCarrierError::Connection(
            quinn::ConnectionError::LocallyClosed,
        )),
        RuntimeError::QuicCarrier(QuicCarrierError::Write(quinn::WriteError::ConnectionLost(
            quinn::ConnectionError::LocallyClosed,
        ))),
        RuntimeError::QuicCarrier(QuicCarrierError::Read(quinn::ReadError::ConnectionLost(
            quinn::ConnectionError::LocallyClosed,
        ))),
        RuntimeError::QuicCarrier(QuicCarrierError::H3DriverClosed),
        RuntimeError::QuicCarrier(QuicCarrierError::NativeDriverStopped),
        RuntimeError::QuicCarrier(QuicCarrierError::NativeDatagram(
            quinn::SendDatagramError::ConnectionLost(quinn::ConnectionError::LocallyClosed),
        )),
    ] {
        assert_eq!(
            client_udp_error_disposition(&carrier),
            ClientUdpErrorDisposition::CarrierLifetime,
            "physical carrier source lacked carrier authority: {carrier}",
        );
    }

    for operation in [
        RuntimeError::RemotePathClosed(CloseReason::Normal),
        RuntimeError::PathOpenTimedOut,
        RuntimeError::PathHeartbeatTimeout,
        RuntimeError::ReliablePathSessionClosed,
        RuntimeError::ReliablePathRetired,
        RuntimeError::Protocol("Product response shape"),
        RuntimeError::QuicCarrier(QuicCarrierError::Write(quinn::WriteError::Stopped(
            quinn::VarInt::from_u32(1),
        ))),
        RuntimeError::QuicCarrier(QuicCarrierError::Write(quinn::WriteError::ClosedStream)),
        RuntimeError::QuicCarrier(QuicCarrierError::Read(quinn::ReadError::Reset(
            quinn::VarInt::from_u32(1),
        ))),
        RuntimeError::QuicCarrier(QuicCarrierError::Read(quinn::ReadError::ClosedStream)),
        RuntimeError::QuicCarrier(QuicCarrierError::H3StreamFinished),
        RuntimeError::QuicCarrier(QuicCarrierError::StreamFinished),
        RuntimeError::QuicCarrier(QuicCarrierError::UnexpectedEnd),
        RuntimeError::QuicCarrier(QuicCarrierError::H3Status(http::StatusCode::NOT_FOUND)),
        RuntimeError::QuicCarrier(QuicCarrierError::H3Role("Product request role")),
        RuntimeError::QuicCarrier(QuicCarrierError::H3DatagramNotNegotiated),
        RuntimeError::QuicCarrier(QuicCarrierError::NativeDatagram(
            quinn::SendDatagramError::TooLarge,
        )),
        RuntimeError::QuicCarrier(QuicCarrierError::NativeDatagramUnavailable),
        RuntimeError::QuicCarrier(QuicCarrierError::NativeDatagramTooLarge),
    ] {
        assert_eq!(
            client_udp_error_disposition(&operation),
            ClientUdpErrorDisposition::Operation,
            "operation-local source gained carrier authority: {operation}",
        );
    }
    assert_eq!(MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS, 2);
}

#[tokio::test]
async fn session_and_live_operation_settlement_do_not_take_or_fail_the_carrier() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let current = current_client_carrier(&fixture.session)
        .await
        .expect("current client QUIC carrier");
    let before = fixture
        .session
        .runtime
        .state
        .health()
        .lock()
        .expect("health before typed settlement")
        .udp[0]
        .eligibility_fingerprint();

    assert_eq!(
        fixture
            .session
            .settle_established_error(
                current.path_instance_id,
                &RuntimeError::RemoteClosed(CloseReason::Normal),
            )
            .await,
        ClientUdpErrorDisposition::Session,
    );
    assert_eq!(
        fixture
            .session
            .settle_established_error(
                current.path_instance_id,
                &RuntimeError::Protocol("Product response shape"),
            )
            .await,
        ClientUdpErrorDisposition::Operation,
    );
    assert_eq!(
        fixture
            .session
            .settle_established_error(
                current.path_instance_id,
                &RuntimeError::QuicCarrier(
                    QuicCarrierError::H3Status(http::StatusCode::NOT_FOUND,)
                ),
            )
            .await,
        ClientUdpErrorDisposition::Operation,
    );
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .expect("typed non-carrier errors preserve owner")
            .path_instance_id,
        current.path_instance_id,
    );
    assert_eq!(
        fixture
            .session
            .runtime
            .state
            .health()
            .lock()
            .expect("health after typed settlement")
            .udp[0]
            .eligibility_fingerprint(),
        before,
    );
    drop(first);
}

#[tokio::test]
async fn carrier_lifetime_settlement_takes_and_fails_only_the_exact_owner() {
    let fixture = ClientOpenRaceFixture::new().await;
    let first = fixture.establish_current().await;
    let current = current_client_carrier(&fixture.session)
        .await
        .expect("current client QUIC carrier");
    assert_eq!(
        fixture
            .session
            .settle_established_error(
                current.path_instance_id,
                &RuntimeError::QuicCarrier(QuicCarrierError::H3DriverClosed),
            )
            .await,
        ClientUdpErrorDisposition::CarrierLifetime,
    );
    assert!(current_client_carrier(&fixture.session).await.is_none());
    let health = fixture
        .session
        .runtime
        .state
        .health()
        .lock()
        .expect("health after carrier settlement");
    assert_eq!(
        health.udp[0].path_instance_id(),
        Some(current.path_instance_id)
    );
    assert_eq!(health.udp[0].consecutive_failures, 1);
    drop(health);
    drop(first);
}

#[tokio::test]
async fn relay_carrier_lifetime_error_retires_attachment_and_exact_quic_owner() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted_carrier = fixture.establish_current().await;
    let stream_id = StreamId(1025);
    let (mut remotes, _remote_input) =
        open_test_relay_remote(&fixture, accepted_carrier.connection.clone(), stream_id).await;
    let attachment = remotes.paths[0].instance();
    let failed_instance = attachment.path_instance_id;
    let mut sender = crate::runtime::sender::RequestSenderService::new(stream_id);

    let suppressed = crate::runtime::relay::control::resolve_client_relay_path_error_for_test(
        &mut sender,
        &fixture.context,
        &mut remotes,
        attachment,
        &RuntimeError::QuicCarrier(QuicCarrierError::H3DriverClosed),
    )
    .await;

    assert!(remotes.is_empty());
    assert!(suppressed);
    assert!(current_client_carrier(&fixture.session).await.is_none());
    let health = fixture.context.health().lock().expect("QUIC path health");
    let record = &health.udp[0];
    assert_eq!(record.path_instance_id(), Some(failed_instance));
    assert!(!record.accepts_product_commit(failed_instance));
    assert_eq!(record.consecutive_failures, 1);
    drop(accepted_carrier);
}

#[tokio::test]
async fn relay_request_stream_abandonment_preserves_live_quic_owner_and_health() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted_carrier = fixture.establish_current().await;
    let stream_id = StreamId(1026);
    let (mut remotes, _remote_input) =
        open_test_relay_remote(&fixture, accepted_carrier.connection.clone(), stream_id).await;
    let attachment = remotes.paths[0].instance();
    let mut sender = crate::runtime::sender::RequestSenderService::new(stream_id);
    let error = RuntimeError::QuicCarrier(QuicCarrierError::H3Stream(
        h3::error::StreamError::RemoteTerminate {
            code: h3::error::Code::from(0_u64),
        },
    ));
    let reconciliation_generation = fixture.session.runtime.reconciliation.generation();

    let suppressed = crate::runtime::relay::control::resolve_client_relay_path_error_for_test(
        &mut sender,
        &fixture.context,
        &mut remotes,
        attachment,
        &error,
    )
    .await;

    assert!(remotes.is_empty());
    assert!(suppressed);
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .expect("operation-local failure preserves exact owner")
            .path_instance_id,
        attachment.path_instance_id,
    );
    let health = fixture.context.health().lock().expect("QUIC path health");
    let record = &health.udp[0];
    assert_eq!(record.path_instance_id(), Some(attachment.path_instance_id));
    assert!(record.accepts_product_commit(attachment.path_instance_id));
    assert_eq!(record.consecutive_failures, 0);
    assert_eq!(
        fixture.session.runtime.reconciliation.generation(),
        reconciliation_generation,
        "operation-local H3 reset/cancel must not wake physical replacement",
    );
    drop(accepted_carrier);
}

#[test]
fn native_observation_errors_preserve_recovery_and_exact_failure_scope() {
    use crate::runtime::error::reliable_path_error_is_migratable;
    use crate::runtime::path::native_commitment::NativeCommitmentError;
    use quinn::SendStreamObservationError as Observation;

    for nested in [false, true] {
        for source in [
            Observation::Stopped(quinn::VarInt::from_u32(0)),
            Observation::Stopped(quinn::VarInt::from_u32(42)),
            Observation::ClosedStream,
            Observation::ConnectionLost(quinn::ConnectionError::TimedOut),
        ] {
            let error = if nested {
                RuntimeError::from(NativeCommitmentError::Native(source.clone()))
            } else {
                RuntimeError::from(source.clone())
            };
            assert!(reliable_path_error_is_migratable(&error));
            let expected = match (&source, &error) {
                (
                    Observation::Stopped(expected),
                    RuntimeError::QuicCarrier(QuicCarrierError::Write(quinn::WriteError::Stopped(
                        actual,
                    ))),
                ) => {
                    assert_eq!(actual, expected);
                    ClientUdpErrorDisposition::Operation
                }
                (
                    Observation::ClosedStream,
                    RuntimeError::QuicCarrier(QuicCarrierError::Write(
                        quinn::WriteError::ClosedStream,
                    )),
                ) => ClientUdpErrorDisposition::Operation,
                (
                    Observation::ConnectionLost(expected),
                    RuntimeError::QuicCarrier(QuicCarrierError::Connection(actual)),
                ) => {
                    assert_eq!(actual, expected);
                    ClientUdpErrorDisposition::CarrierLifetime
                }
                _ => panic!("native cause lost: {source:?} became {error:?}"),
            };
            assert_eq!(client_udp_error_disposition(&error), expected);
        }
        for source in [
            Observation::NotEstablished,
            Observation::UnacceptedEnd { accepted_end: 9 },
        ] {
            let error = if nested {
                RuntimeError::from(NativeCommitmentError::Native(source))
            } else {
                RuntimeError::from(source)
            };
            assert!(matches!(error, RuntimeError::Io(_)));
            assert!(!reliable_path_error_is_migratable(&error));
        }
    }
    for error in [
        RuntimeError::from(NativeCommitmentError::InvalidNativeProgress),
        RuntimeError::Io(std::io::Error::other("target I/O failure")),
    ] {
        assert!(!reliable_path_error_is_migratable(&error));
    }
}

#[test]
fn datagram_acquisition_budget_does_not_override_native_failure_authority() {
    assert!(!client_udp_datagram_acquisition_error_has_health_authority(
        &RuntimeError::PathOpenTimedOut,
    ));
    // Probe/reliable callers keep their separately scoped establishment policy.
    assert!(client_udp_endpoint_error_has_health_authority(
        &RuntimeError::PathOpenTimedOut,
    ));
    for native in [
        RuntimeError::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "native socket creation rejected",
        )),
        RuntimeError::QuicCarrier(QuicCarrierError::Connection(
            quinn::ConnectionError::TimedOut,
        )),
        RuntimeError::QuicCarrier(QuicCarrierError::NativeDriverStopped),
        RuntimeError::ReliablePathSessionClosed,
    ] {
        assert!(
            client_udp_datagram_acquisition_error_has_health_authority(&native),
            "native establishment failure lost authority: {native}",
        );
    }
    assert!(!client_udp_datagram_acquisition_error_has_health_authority(
        &RuntimeError::RemoteClosed(CloseReason::PolicyRejected),
    ));
}

async fn finish_test_datagram_open(
    fixture: &ClientOpenRaceFixture,
    accepted: &AcceptedTestCarrier,
    opened: tokio::task::JoinHandle<Result<ClientUdpDatagramStream, RuntimeError>>,
) -> ClientUdpDatagramStream {
    let request = tokio::spawn(accept_test_datagram_request(
        accepted.connection.clone(),
        fixture.server_context.codec_limits,
    ));
    let stream = tokio::time::timeout(Duration::from_secs(5), opened)
        .await
        .expect("client datagram open timeout")
        .expect("client datagram open join")
        .expect("client datagram open");
    tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("server datagram request timeout")
        .expect("server datagram request join")
        .expect("server datagram request");
    stream
}

#[tokio::test]
async fn datagram_acquisition_budget_waiting_for_owner_preserves_healthy_carrier() {
    let fixture = ClientOpenRaceFixture::new().await;
    let accepted = fixture.establish_current().await;
    let current = current_client_carrier(&fixture.session)
        .await
        .expect("healthy authenticated owner");
    let before = {
        let health = fixture.context.health().lock().expect("initial health");
        (
            health.udp[0].eligibility_fingerprint(),
            health.udp[0].consecutive_failures,
        )
    };
    let generation = fixture.session.runtime.reconciliation.generation();
    // Contention on acquisition is independent of the live native connection.
    let owner = fixture.session.owner.connection.lock().await;
    tokio::time::pause();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
    let mut pending = Box::pin(fixture.session.open_datagram_stream(deadline));
    assert!(
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(pending.as_mut().poll(cx).is_pending())
        })
        .await,
        "the caller must reach the actual owner wait before its budget expires",
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(pending.await, Err(RuntimeError::PathOpenTimedOut)));
    tokio::time::resume();
    drop(owner);
    let after = {
        let health = fixture.context.health().lock().expect("post-expiry health");
        (
            health.udp[0].eligibility_fingerprint(),
            health.udp[0].consecutive_failures,
        )
    };
    assert_eq!(after, before, "caller expiry has no health authority");
    assert_eq!(
        fixture.session.runtime.reconciliation.generation(),
        generation
    );
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .unwrap()
            .path_instance_id,
        current.path_instance_id,
    );
    let opened = spawn_test_datagram_open(&fixture.session);
    let stream = finish_test_datagram_open(&fixture, &accepted, opened).await;
    assert_eq!(stream.path_instance_id, current.path_instance_id);
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
}

#[tokio::test]
async fn datagram_cold_acquisition_budget_cancels_only_candidate_and_allows_fresh_open() {
    let (provider, mut started, _release) = BlockingResolutionProvider::new(1);
    let fixture = ClientOpenRaceFixture::new_with_provider(provider.clone()).await;
    let generation = fixture.session.runtime.reconciliation.generation();
    tokio::time::pause();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
    let mut pending = Box::pin(fixture.session.open_datagram_stream(deadline));
    assert!(
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(pending.as_mut().poll(cx).is_pending())
        })
        .await,
    );
    assert_eq!(started.try_recv().expect("owned resolution entered"), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(pending.await, Err(RuntimeError::PathOpenTimedOut)));
    assert!(provider.blocked_resolution_dropped_at(1) >= deadline);
    tokio::time::resume();
    assert!(current_client_carrier(&fixture.session).await.is_none());
    assert_eq!(
        provider.socket_create_calls.load(AtomicOrdering::Acquire),
        0
    );
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        0
    );
    {
        let health = fixture.context.health().lock().expect("cold expiry health");
        assert_eq!(health.udp[0].consecutive_failures, 0);
        assert_eq!(health.udp[0].path_instance_id(), None);
    }
    assert_eq!(
        fixture.session.runtime.reconciliation.generation(),
        generation.wrapping_add(1),
        "candidate destruction preserves its one reconciliation wake",
    );
    assert!(fixture.session.reconciliation_deadline().is_some());
    // Fresh demand does not have to wait for the cancelled candidate's
    // maintenance retry deadline, and the released owner mutex is reusable.
    let accepted = fixture.spawn_server_accept();
    let opened = spawn_test_datagram_open(&fixture.session);
    let accepted = tokio::time::timeout(Duration::from_secs(5), accepted)
        .await
        .expect("fresh carrier handshake timeout")
        .expect("fresh carrier handshake join")
        .expect("fresh carrier handshake");
    let stream = finish_test_datagram_open(&fixture, &accepted, opened).await;
    assert_eq!(provider.calls(), 2);
    assert_eq!(
        provider.socket_create_calls.load(AtomicOrdering::Acquire),
        1
    );
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .unwrap()
            .path_instance_id,
        stream.path_instance_id,
    );
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
}

#[tokio::test]
async fn expired_datagram_acquisition_does_not_start_native_work() {
    let (provider, mut started, _release) = BlockingResolutionProvider::new(1);
    let fixture = ClientOpenRaceFixture::new_with_provider(provider.clone()).await;
    let generation = fixture.session.runtime.reconciliation.generation();
    let result = fixture
        .session
        .open_datagram_stream(tokio::time::Instant::now())
        .await;
    assert!(matches!(result, Err(RuntimeError::PathOpenTimedOut)));
    assert_eq!(provider.calls(), 0);
    assert_eq!(
        provider.socket_create_calls.load(AtomicOrdering::Acquire),
        0
    );
    assert!(started.try_recv().is_err());
    assert!(current_client_carrier(&fixture.session).await.is_none());
    assert_eq!(
        fixture.session.runtime.reconciliation.generation(),
        generation
    );
    assert_eq!(
        fixture
            .context
            .health()
            .lock()
            .expect("expired entry health")
            .udp[0]
            .consecutive_failures,
        0,
    );
}

#[derive(Default)]
struct FailFirstDatagramSocketProvider {
    socket_calls: AtomicUsize,
}

impl CarrierNetworkProvider for FailFirstDatagramSocketProvider {
    fn resolve<'a>(&'a self, request: CarrierResolutionRequest<'a>) -> CarrierResolutionFuture<'a> {
        Box::pin(async move { SystemCarrierNetworkProvider.resolve(request).await })
    }

    fn create_socket(&self, request: CarrierSocketRequest<'_>) -> std::io::Result<CarrierSocket> {
        if self.socket_calls.fetch_add(1, AtomicOrdering::AcqRel) == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "deterministic native socket creation failure",
            ));
        }
        CarrierSocket::system(request)
    }
}

#[tokio::test]
async fn datagram_native_setup_error_keeps_failure_authority_and_fresh_open_can_recover() {
    let provider = Arc::new(FailFirstDatagramSocketProvider::default());
    let fixture = ClientOpenRaceFixture::new_with_provider(provider.clone()).await;
    let result = fixture
        .session
        .open_datagram_stream(tokio::time::Instant::now() + Duration::from_secs(5))
        .await;
    assert!(matches!(
        result,
        Err(RuntimeError::Io(ref error))
            if error.kind() == std::io::ErrorKind::PermissionDenied
    ));
    assert!(current_client_carrier(&fixture.session).await.is_none());
    assert_eq!(
        fixture
            .context
            .health()
            .lock()
            .expect("native setup failure health")
            .udp[0]
            .consecutive_failures,
        1,
        "a native establishment error retains endpoint-health authority",
    );
    let accepted = fixture.spawn_server_accept();
    let opened = spawn_test_datagram_open(&fixture.session);
    let accepted = tokio::time::timeout(Duration::from_secs(5), accepted)
        .await
        .expect("native recovery handshake timeout")
        .expect("native recovery handshake join")
        .expect("native recovery handshake");
    let stream = finish_test_datagram_open(&fixture, &accepted, opened).await;
    assert_eq!(provider.socket_calls.load(AtomicOrdering::Acquire), 2);
    assert_eq!(
        current_client_carrier(&fixture.session)
            .await
            .unwrap()
            .path_instance_id,
        stream.path_instance_id,
    );
    assert_eq!(
        fixture.context.authenticated_carriers.snapshot().live_count,
        1
    );
}
