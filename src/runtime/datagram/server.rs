//! Session-level UDP target flows shared by TCP and QUIC carrier attachments.

use super::response_owner::ResponseOwner;
use crate::model::datagram::{DatagramAdmission, DatagramPayloadIdentity, DatagramReceiveWindow};
use crate::mux::MuxLimits;
use crate::outbound;
use crate::product::InboundId;
#[cfg(test)]
use crate::protocol::Frame;
#[cfg(test)]
use crate::protocol::OffsetRange;
use crate::protocol::{DatagramFlowId, DatagramId, SessionId, TargetAddr};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::ReliablePathCommandSender;
use crate::runtime::path::{
    AcceptedServerDatagramFlow, ServerDatagramFlowAuthority, ServerDatagramOpenError,
    ServerDatagramOpenRequest, ServerDatagramPort, ServerDatagramPortBackend,
    ServerDatagramResponseRoute, ServerDatagramRouteRefusal, ServerDatagramSendOutcome,
    ServerDatagramWorkerMessage, ServerStreamPort,
};
use crate::runtime::product_lifecycle::ProductFlowActivity;
use crate::runtime::product_policy::{ClientIngressRouter, ClientPolicyDisposition, ClientRoute};
use crate::runtime::telemetry::{ProductFlowLease, RuntimeTelemetry};
#[cfg(test)]
use crate::scheduler::TrafficClass;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::{OnceCell, mpsc, watch};
use tokio::time::Instant;

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;

const OUTBOUND_UDP_RECV_BUFFER_BYTES: usize = u16::MAX as usize;

type ServerDatagramFlowKey = (SessionId, DatagramFlowId);
type ServerDatagramFlowRegistry =
    Arc<Mutex<HashMap<ServerDatagramFlowKey, Arc<ServerDatagramFlowSlot>>>>;

/// Composition-owned UDP target policy and session-level flow registry.
pub(in crate::runtime) struct ServerDatagramService {
    router: ClientIngressRouter,
    inbound: InboundId,
    session_retention_timeout: Duration,
    flow_idle_timeout: Option<Duration>,
    mux_limits: MuxLimits,
    reliable_streams: ServerStreamPort,
    telemetry: RuntimeTelemetry,
    flows: ServerDatagramFlowRegistry,
}

#[cfg(test)]
#[derive(Default)]
struct ServerTargetSendGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

struct ServerDatagramFlowSlot {
    target: TargetAddr,
    // Minted once for Opening -> Active; future neutral route/feedback handles
    // must carry this exact token, never reconstruct authority from numeric IDs.
    _incarnation: Arc<()>,
    // OnceCell is publication only. No caller-owned async initializer may retry it.
    worker: OnceCell<mpsc::Sender<ServerDatagramWorkerMessage>>,
    opening: watch::Sender<Option<Result<(), ServerDatagramOwnerOpenFailure>>>,
    owner_started: AtomicBool,
    owner_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    execution_domain: Option<quinn::ExecutionDomain>,
    open_waiters: AtomicUsize,
    request_slots: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    target_send_gate: Mutex<Option<Arc<ServerTargetSendGate>>>,
    #[cfg(test)]
    response_inventory_at_ack: Mutex<Option<[usize; 4]>>,
    #[cfg(test)]
    held_attach_probe: Mutex<Option<Arc<ServerHeldAttachTestProbe>>>,
    attachments: Arc<AtomicUsize>,
    attachment_routes: Arc<Mutex<Vec<Weak<ServerDatagramAttachmentRoute>>>>,
    attachment_changes: Arc<tokio::sync::Notify>,
    retired: Arc<AtomicBool>,
}

struct ServerDatagramAttachmentRoute {
    commands: ReliablePathCommandSender,
}

struct ServerDatagramAttachment {
    count: Arc<AtomicUsize>,
    routes: Arc<Mutex<Vec<Weak<ServerDatagramAttachmentRoute>>>>,
    changes: Arc<tokio::sync::Notify>,
    route: Option<Arc<ServerDatagramAttachmentRoute>>,
}

impl ServerDatagramAttachment {
    fn new(
        flow_id: DatagramFlowId,
        commands: ReliablePathCommandSender,
        count: Arc<AtomicUsize>,
        routes: Arc<Mutex<Vec<Weak<ServerDatagramAttachmentRoute>>>>,
        changes: Arc<tokio::sync::Notify>,
        retired: &AtomicBool,
    ) -> Self {
        let route = Arc::new(ServerDatagramAttachmentRoute {
            commands: commands.clone(),
        });
        let registered = {
            let mut routes = routes
                .lock()
                .expect("server datagram attachment routes lock");
            routes.retain(|route| route.strong_count() > 0);
            if retired.load(Ordering::Acquire) {
                false
            } else {
                routes.push(Arc::downgrade(&route));
                count.fetch_add(1, Ordering::AcqRel);
                true
            }
        };
        if registered {
            changes.notify_one();
        } else {
            let _ = commands.retire_server_datagram_flow(flow_id);
        }
        Self {
            count,
            routes,
            changes,
            route: registered.then_some(route),
        }
    }

    fn is_registered(&self) -> bool {
        self.route.is_some()
    }
}

impl Drop for ServerDatagramAttachment {
    fn drop(&mut self) {
        if self.route.is_none() {
            return;
        }
        let mut routes = self
            .routes
            .lock()
            .expect("server datagram attachment routes lock");
        self.route.take();
        let previous = self.count.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "datagram attachment count underflow");
        routes.retain(|route| route.strong_count() > 0);
        drop(routes);
        self.changes.notify_one();
    }
}

pub(in crate::runtime) struct ServerDatagramServiceConfig {
    pub(in crate::runtime) router: ClientIngressRouter,
    pub(in crate::runtime) inbound: InboundId,
    pub(in crate::runtime) session_retention_timeout: Duration,
    pub(in crate::runtime) flow_idle_timeout: Option<Duration>,
    pub(in crate::runtime) mux_limits: MuxLimits,
    pub(in crate::runtime) reliable_streams: ServerStreamPort,
    pub(in crate::runtime) telemetry: RuntimeTelemetry,
}

impl ServerDatagramService {
    pub(in crate::runtime) fn path_port(config: ServerDatagramServiceConfig) -> ServerDatagramPort {
        ServerDatagramPort::new(Arc::new(Self::new(config)))
    }

    fn new(config: ServerDatagramServiceConfig) -> Self {
        let ServerDatagramServiceConfig {
            router,
            inbound,
            session_retention_timeout,
            flow_idle_timeout,
            mux_limits,
            reliable_streams,
            telemetry,
        } = config;
        Self {
            router,
            inbound,
            session_retention_timeout,
            flow_idle_timeout,
            mux_limits,
            reliable_streams,
            telemetry,
            flows: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn flow_slot(
        &self,
        key: ServerDatagramFlowKey,
        target: TargetAddr,
        execution_domain: Option<quinn::ExecutionDomain>,
    ) -> Result<Arc<ServerDatagramFlowSlot>, ServerDatagramOpenError> {
        let mut flows = self.flows.lock().expect("server datagram registry lock");
        if let Some(slot) = flows.get(&key) {
            if let Some(domain) = &execution_domain
                && !slot
                    .execution_domain
                    .as_ref()
                    .is_some_and(|current| current.same_domain(domain))
            {
                return Err(ServerDatagramOpenError::new(RuntimeError::Protocol(
                    "datagram flow execution owner changed",
                )));
            }
            if slot.target != target {
                return Err(ServerDatagramOpenError::new(RuntimeError::Protocol(
                    "datagram flow reopened with a different target",
                )));
            }
            return Ok(slot.clone());
        }
        let session_flows = flows
            .keys()
            .filter(|(session_id, _)| *session_id == key.0)
            .count();
        if flows.len() >= self.mux_limits.max_streams
            || session_flows >= self.mux_limits.max_streams
        {
            return Err(ServerDatagramOpenError::capacity());
        }
        let slot = Arc::new(ServerDatagramFlowSlot {
            target,
            _incarnation: Arc::new(()),
            worker: OnceCell::new(),
            opening: watch::channel(None).0,
            owner_started: AtomicBool::new(false),
            owner_task: Mutex::new(None),
            execution_domain,
            open_waiters: AtomicUsize::new(0),
            // Before duplex progress, one active send plus N queued requests
            // retained at most N+1 payloads. Preserve that effective bound.
            request_slots: Arc::new(tokio::sync::Semaphore::new(
                server_datagram_request_queue_len(self.mux_limits)
                    .saturating_add(1)
                    .min(tokio::sync::Semaphore::MAX_PERMITS),
            )),
            #[cfg(test)]
            target_send_gate: Mutex::new(None),
            #[cfg(test)]
            response_inventory_at_ack: Mutex::new(None),
            #[cfg(test)]
            held_attach_probe: Mutex::new(None),
            attachments: Arc::new(AtomicUsize::new(0)),
            attachment_routes: Arc::new(Mutex::new(Vec::new())),
            attachment_changes: Arc::new(tokio::sync::Notify::new()),
            retired: Arc::new(AtomicBool::new(false)),
        });
        flows.insert(key, slot.clone());
        Ok(slot)
    }

    fn remove_flow_slot_if_current(
        registry: &ServerDatagramFlowRegistry,
        key: ServerDatagramFlowKey,
        slot: &Arc<ServerDatagramFlowSlot>,
    ) {
        let mut flows = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if flows
            .get(&key)
            .is_some_and(|current| Arc::ptr_eq(current, slot))
        {
            flows.remove(&key);
        }
    }
}

/// Demand belongs to the waiting attachment, while establishment belongs to
/// the fixed flow owner. Retirement and demand registration share the same
/// short membership fence; no async/native operation executes under it.
struct ServerDatagramOpenWaiter {
    slot: Arc<ServerDatagramFlowSlot>,
}

impl ServerDatagramOpenWaiter {
    fn new(slot: Arc<ServerDatagramFlowSlot>) -> Result<Self, RuntimeError> {
        {
            let _routes = slot
                .attachment_routes
                .lock()
                .expect("datagram attachment routes");
            if slot.retired.load(Ordering::Acquire) {
                return Err(RuntimeError::ReliablePathRetired);
            }
            slot.open_waiters
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                    count.checked_add(1)
                })
                .map_err(|_| RuntimeError::Protocol("datagram open waiter overflow"))?;
        }
        slot.attachment_changes.notify_one();
        Ok(Self { slot })
    }
}

impl Drop for ServerDatagramOpenWaiter {
    fn drop(&mut self) {
        let previous = self.slot.open_waiters.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0);
        self.slot.attachment_changes.notify_one();
    }
}

fn shared_server_datagram_open_error(error: Arc<RuntimeError>) -> RuntimeError {
    // Preserve the policy/terminal variants inspected by both carrier adapters.
    // Other sources stay typed and shared; never stringify an establishment
    // error or invent native-health authority from a caller's deadline.
    match error.as_ref() {
        RuntimeError::RouteRejected => RuntimeError::RouteRejected,
        RuntimeError::RouteDropped => RuntimeError::RouteDropped,
        RuntimeError::RemoteClosed(reason) => RuntimeError::RemoteClosed(*reason),
        RuntimeError::ReliablePathRetired => RuntimeError::ReliablePathRetired,
        RuntimeError::ReliablePathSessionClosed => RuntimeError::ReliablePathSessionClosed,
        RuntimeError::ReliablePathAttachmentRefused => RuntimeError::ReliablePathAttachmentRefused,
        RuntimeError::AuthenticationRejected(message) => {
            RuntimeError::AuthenticationRejected(message)
        }
        RuntimeError::SessionRetentionTimeout => RuntimeError::SessionRetentionTimeout,
        RuntimeError::Protocol(message) => RuntimeError::Protocol(message),
        _ => RuntimeError::SharedDatagramTargetOpen(error),
    }
}

#[derive(Clone)]
struct ServerDatagramOwnerOpenFailure {
    cause: Arc<RuntimeError>,
    scope: ServerDatagramOpenFailureScope,
}

#[derive(Clone, Copy)]
enum ServerDatagramOpenFailureScope {
    Attachment,
    Target,
    Capacity,
    Runtime,
}

impl AsRef<RuntimeError> for ServerDatagramOwnerOpenFailure {
    fn as_ref(&self) -> &RuntimeError {
        self.cause.as_ref()
    }
}

impl From<RuntimeError> for ServerDatagramOwnerOpenFailure {
    fn from(error: RuntimeError) -> Self {
        let scope = match &error {
            RuntimeError::ReliablePathRetired
            | RuntimeError::ReliablePathAttachmentRefused
            | RuntimeError::SessionRetentionTimeout => ServerDatagramOpenFailureScope::Attachment,
            // Every ProductAdmissionRejection is an explicit resource ceiling.
            RuntimeError::ProductAdmission(_) => ServerDatagramOpenFailureScope::Capacity,
            _ => ServerDatagramOpenFailureScope::Runtime,
        };
        Self {
            cause: Arc::new(error),
            scope,
        }
    }
}

impl ServerDatagramOwnerOpenFailure {
    /// This classification is valid only at the outgoing target-plan boundary.
    /// A carrier's TCP/QUIC error must never reach this conversion.
    fn target_open(error: RuntimeError) -> Self {
        use crate::dns::DnsRuntimeError as Dns;
        use crate::outbound::OutboundConnectError as Connect;
        use crate::transport::tcp::TcpTransportError as Tcp;
        use crate::transport::udp::UdpTransportError as Udp;
        let mut classified = Self::from(error);
        classified.scope = match classified.cause.as_ref() {
            RuntimeError::OutboundConnect(Connect::Dns(
                Dns::AtCapacity { .. } | Dns::ProductAtCapacity { .. },
            )) => ServerDatagramOpenFailureScope::Capacity,
            RuntimeError::OutboundConnect(
                Connect::Io(_)
                | Connect::Tcp(
                    Tcp::ResolutionEmpty(_)
                    | Tcp::ResolutionTimedOut(_)
                    | Tcp::NoCompatibleAddress
                    | Tcp::ConnectTimedOut(_)
                    | Tcp::Io(_),
                )
                | Connect::Udp(
                    Udp::ResolutionEmpty(_)
                    | Udp::NoCompatibleAddress
                    | Udp::ConnectTimedOut(_)
                    | Udp::Io(_),
                )
                | Connect::Dns(
                    Dns::InvalidDomain { .. }
                    | Dns::InvalidPort
                    | Dns::Timeout { .. }
                    | Dns::NoRecords { .. }
                    | Dns::TooManyAnswers { .. }
                    | Dns::AllUpstreamsFailed { .. },
                )
                // A proxy relay address crosses reply parsing, Endpoint and
                // DNS normalization. Each error still belongs to target
                // setup; the MPP target was validated before this boundary.
                | Connect::Endpoint(_)
                | Connect::Socks5Client(_)
                | Connect::HttpConnectClient(_)
                | Connect::ProxyAuthRejected(_)
                | Connect::ConnectTimeout
                | Connect::ProxyTimeout
                | Connect::ProxyRejected(_)
                | Connect::InvalidProxyResponse,
            ) => ServerDatagramOpenFailureScope::Target,
            _ => classified.scope,
        };
        classified
    }

    fn into_open_error(self) -> ServerDatagramOpenError {
        match self.scope {
            ServerDatagramOpenFailureScope::Attachment => {
                ServerDatagramOpenError::attachment_unavailable()
            }
            ServerDatagramOpenFailureScope::Target => {
                ServerDatagramOpenError::target_unavailable(self.cause)
            }
            ServerDatagramOpenFailureScope::Capacity => ServerDatagramOpenError::capacity(),
            ServerDatagramOpenFailureScope::Runtime => {
                ServerDatagramOpenError::new(shared_server_datagram_open_error(self.cause))
            }
        }
    }
}

fn server_datagram_open_error(error: RuntimeError) -> ServerDatagramOpenError {
    ServerDatagramOwnerOpenFailure::from(error).into_open_error()
}

fn server_datagram_route_open_error(error: ServerDatagramRouteRefusal) -> ServerDatagramOpenError {
    match error {
        ServerDatagramRouteRefusal::Retired
        | ServerDatagramRouteRefusal::Ineligible
        | ServerDatagramRouteRefusal::StaleAuthority => {
            ServerDatagramOpenError::attachment_unavailable()
        }
        ServerDatagramRouteRefusal::WrongFlow => ServerDatagramOpenError::new(
            RuntimeError::Protocol("datagram carrier belongs to another flow owner"),
        ),
        ServerDatagramRouteRefusal::WrongTimingScope => ServerDatagramOpenError::new(
            RuntimeError::Protocol("datagram carrier has foreign timing authority"),
        ),
        ServerDatagramRouteRefusal::UnexpectedQueue(error) => ServerDatagramOpenError::new(error),
        _ => ServerDatagramOpenError::new(RuntimeError::Protocol(
            "datagram binding returned a reservation-only refusal",
        )),
    }
}

async fn wait_for_server_datagram_open(
    slot: &ServerDatagramFlowSlot,
) -> Result<mpsc::Sender<ServerDatagramWorkerMessage>, ServerDatagramOpenError> {
    let mut opening = slot.opening.subscribe();
    loop {
        // Read immutable failure before retired, so all existing waiters see
        // the same first failure even after its exact registry entry is removed.
        let result = opening.borrow_and_update().clone();
        if let Some(Err(error)) = result {
            return Err(error.into_open_error());
        }
        if matches!(result, Some(Ok(()))) {
            if slot.retired.load(Ordering::Acquire) {
                return Err(ServerDatagramOpenError::attachment_unavailable());
            }
            return slot.worker.get().cloned().ok_or_else(|| {
                ServerDatagramOpenError::new(RuntimeError::Protocol(
                    "datagram owner published no worker",
                ))
            });
        }
        opening.changed().await.map_err(|_| {
            ServerDatagramOpenError::new(RuntimeError::Protocol("datagram open owner stopped"))
        })?;
    }
}

/// Declared before owned native work. On task abort/panic/unpolled cancellation,
/// the inner operation is destroyed first, then this exact slot is released.
struct ServerDatagramOwnerCleanup {
    registry: ServerDatagramFlowRegistry,
    key: ServerDatagramFlowKey,
    slot: Arc<ServerDatagramFlowSlot>,
}

impl Drop for ServerDatagramOwnerCleanup {
    fn drop(&mut self) {
        {
            let _membership = self
                .slot
                .attachment_routes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.slot.retired.store(true, Ordering::Release);
        }
        self.slot.opening.send_if_modified(|result| {
            if result.is_some() {
                return false;
            }
            *result = Some(Err(
                RuntimeError::Protocol("datagram flow owner stopped").into()
            ));
            true
        });
        // This owns no native value, receipt, payload or Product registration.
        // DomainFuture has already dropped the inner operation before cleanup.
        ServerDatagramService::remove_flow_slot_if_current(&self.registry, self.key, &self.slot);
    }
}

impl ServerDatagramService {
    fn start_flow_owner(
        &self,
        key: ServerDatagramFlowKey,
        slot: Arc<ServerDatagramFlowSlot>,
        principal_permit: crate::product::PrincipalPermit,
        ingress: crate::runtime::path::ServerMppIngress,
    ) {
        let domain = slot
            .execution_domain
            .as_ref()
            .expect("admitted datagram session domain")
            .clone();
        let router = self.router.clone();
        let inbound = self.inbound.clone();
        let reliable_streams = self.reliable_streams.clone();
        let telemetry = self.telemetry.clone();
        let mux_limits = self.mux_limits;
        let retention = self.session_retention_timeout;
        let idle_timeout = self.flow_idle_timeout;
        let registry = self.flows.clone();
        domain.with_exclusive(|| {
            let mut owner = slot.owner_task.lock().expect("datagram flow owner task");
            if slot.owner_started.load(Ordering::Acquire) || slot.retired.load(Ordering::Acquire) {
                return;
            }
            slot.owner_started.store(true, Ordering::Release);
            let cleanup = ServerDatagramOwnerCleanup { registry, key, slot: slot.clone() };
            let owned_slot = slot.clone();
            *owner = Some(tokio::spawn(domain.wrap(async move {
                let _cleanup = cleanup;
                let result = async {
                    // Keep the authenticated permit, exact ingress identity,
                    // Product/session registration and policy plan with this
                    // owner, independently of any one opening caller.
                    let _principal_permit = principal_permit;
                    let realtime_registration = reliable_streams.register_realtime_flow(key.0)?;
                    let flow_authority = ServerDatagramFlowAuthority::for_slot(
                        &reliable_streams, key.0, key.1, owned_slot._incarnation.clone(),
                        owned_slot.retired.clone(), realtime_registration.retirement().clone(),
                        owned_slot.execution_domain.as_ref().expect("flow owner domain").clone(),
                    )?;
                    let route = router.route_mpp_udp_with_ingress(
                        &owned_slot.target, _principal_permit.principal().clone(), inbound, &ingress,
                    )?;
                    let plan = match route {
                        ClientRoute::Open(plan) => plan,
                        ClientRoute::Deny(ClientPolicyDisposition::Reject) => return Err(RuntimeError::RouteRejected.into()),
                        ClientRoute::Deny(ClientPolicyDisposition::Drop) => return Err(RuntimeError::RouteDropped.into()),
                    };
                    let opened = {
                        // The one native establishment future is retained across
                        // every waiter arrival/drop. Existing no-attachment
                        // retention applies while no waiter needs this flow.
                        let native = plan.open_udp(&owned_slot.target);
                        tokio::pin!(native);
                        let retirement = realtime_registration.retirement().wait();
                        tokio::pin!(retirement);
                        let mut detached_deadline = None;
                        loop {
                            tokio::task::coop::consume_budget().await;
                            if owned_slot.retired.load(Ordering::Acquire) {
                                return Err(RuntimeError::ReliablePathRetired.into());
                            }
                            let now = Instant::now();
                            if owned_slot.open_waiters.load(Ordering::Acquire) == 0 {
                                let deadline = detached_deadline.get_or_insert(now + retention);
                                if now >= *deadline {
                                    // Recheck demand and commit retirement under
                                    // the same membership fence as a new waiter.
                                    // A neutral port caller need not itself be
                                    // polling inside this session domain.
                                    if retire_detached_server_datagram_attachments(key.1, &Arc::downgrade(&owned_slot)) {
                                        return Err(RuntimeError::SessionRetentionTimeout.into());
                                    }
                                    detached_deadline = None;
                                }
                            } else {
                                detached_deadline = None;
                            }
                            let detach_wait = async {
                                if let Some(deadline) = detached_deadline {
                                    tokio::time::sleep_until(deadline).await;
                                } else { std::future::pending::<()>().await; }
                            };
                            tokio::select! {
                                biased;
                                reason = &mut retirement => return Err(RuntimeError::RemoteClosed(reason).into()),
                                _ = detach_wait => {},
                                result = &mut native => break result.map_err(ServerDatagramOwnerOpenFailure::target_open)?,
                                _ = owned_slot.attachment_changes.notified() => {},
                            }
                        }
                    };
                    let crate::runtime::outbound_registry::OpenedUdpOutbound::Local {
                        socket: outbound_socket, _gateway_lease, _product_flow,
                    } = opened else {
                        return Err(RuntimeError::Protocol("MPP inbound cannot route UDP to an MPP outbound").into());
                    };
                    // Establish destruction order immediately after receiving
                    // native ownership, including the pre-publication retired
                    // and duplicate-publication error branches below.
                    let target_owner = ServerDatagramTargetOwner { socket: outbound_socket,
                        gateway_lease: _gateway_lease, _product_flow, realtime_registration,
                        flow_authority };
                    // Same-domain retirement cannot interleave this synchronous
                    // publication with the completed native establishment poll.
                    if owned_slot.retired.load(Ordering::Acquire) || target_owner.realtime_registration.retirement().is_retired() {
                        return Err(RuntimeError::ReliablePathRetired.into());
                    }
                    let telemetry_flow = telemetry.scoped(target_owner._product_flow.scope().clone())
                        .open_datagram_flow(Some(key.0), key.1, owned_slot.target.clone());
                    let (requests_tx, requests_rx) = mpsc::channel(server_datagram_request_queue_len(mux_limits));
                    owned_slot.worker.set(requests_tx).map_err(|_| RuntimeError::Protocol("datagram owner published twice"))?;
                    owned_slot.opening.send_replace(Some(Ok(())));
                    // Continue into the existing active worker on THIS task.
                    // No detached replacement initializer or second flow worker.
                    run_server_datagram_flow_worker(
                        key, target_owner,
                        mux_limits, retention, idle_timeout, telemetry_flow,
                        Arc::downgrade(&owned_slot), requests_rx,
                    ).await;
                    Ok::<(), ServerDatagramOwnerOpenFailure>(())
                }.await;
                if let Err(error) = result {
                    owned_slot.opening.send_if_modified(|state| {
                        if state.is_some() { return false; }
                        *state = Some(Err(error));
                        true
                    });
                }
                // All native/Product values in the inner operation have gone
                // before exact membership cleanup permits a same-key successor.
            })));
        });
    }
}

impl ServerDatagramPortBackend for ServerDatagramService {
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
        Box::pin(async move {
            let ServerDatagramOpenRequest {
                carrier,
                session_id,
                principal_permit,
                flow_id,
                target,
                commands,
                ingress,
            } = request;
            outbound::validate_target(&target)
                .map_err(|error| ServerDatagramOpenError::new(error.into()))?;
            let key = (session_id, flow_id);
            let domain = self
                .reliable_streams
                .session_execution_domain(session_id)
                .map_err(ServerDatagramOpenError::new)?;
            let slot = self.flow_slot(key, target.clone(), Some(domain.clone()))?;
            // Register demand before starting its one owner. Cancelling this
            // waiter drops only demand; it cannot drop/retry native establishment.
            let _waiter =
                ServerDatagramOpenWaiter::new(slot.clone()).map_err(server_datagram_open_error)?;
            self.start_flow_owner(key, slot.clone(), principal_permit, ingress);
            let worker = wait_for_server_datagram_open(&slot).await?;
            let session_retirement = self
                .reliable_streams
                .session_retirement(session_id)
                .map_err(ServerDatagramOpenError::new)?;
            let flow_authority = ServerDatagramFlowAuthority::for_slot(
                &self.reliable_streams,
                session_id,
                flow_id,
                slot._incarnation.clone(),
                slot.retired.clone(),
                session_retirement.clone(),
                domain.clone(),
            )
            .map_err(ServerDatagramOpenError::new)?;
            let route_lifetime = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
            let route = carrier
                .bind_flow(&flow_authority, &route_lifetime)
                .map_err(server_datagram_route_open_error)?;
            let attachment = ServerDatagramAttachment::new(
                flow_id,
                commands.clone(),
                slot.attachments.clone(),
                slot.attachment_routes.clone(),
                slot.attachment_changes.clone(),
                &slot.retired,
            );
            attach_server_datagram_route(
                &worker,
                route.clone(),
                commands.clone(),
                Arc::downgrade(&route_lifetime),
                &attachment,
                &slot.retired,
            )
            .await
            .map_err(ServerDatagramOpenError::new)?;
            if let Some(reason) = session_retirement.reason() {
                domain.with_exclusive(|| {
                    let _membership = slot
                        .attachment_routes
                        .lock()
                        .expect("datagram attachment routes");
                    slot.retired.store(true, Ordering::Release);
                });
                slot.attachment_changes.notify_one();
                return Err(ServerDatagramOpenError::new(RuntimeError::RemoteClosed(
                    reason,
                )));
            }
            Ok(AcceptedServerDatagramFlow::holding(
                flow_id,
                worker,
                slot.request_slots.clone(),
                self.mux_limits.udp_payload_limit(),
                commands,
                route_lifetime,
                route,
                slot.retired.clone(),
                session_retirement,
                attachment,
            ))
        })
    }

    fn retire_session(&self, session_id: SessionId) {
        let slots = self
            .flows
            .lock()
            .expect("server datagram registry lock")
            .iter()
            .filter(|(key, _)| key.0 == session_id)
            .map(|(key, slot)| (*key, slot.clone()))
            .collect::<Vec<_>>();
        for (key, slot) in slots {
            let retire = || {
                {
                    let _membership = slot
                        .attachment_routes
                        .lock()
                        .expect("datagram attachment routes");
                    slot.retired.store(true, Ordering::Release);
                }
                slot.opening.send_if_modified(|result| {
                    if result.is_some() {
                        return false;
                    }
                    *result = Some(Err(RuntimeError::ReliablePathRetired.into()));
                    true
                });
                // Retain the exact slot quota until its owner has actually
                // dropped native work and Product registration. Both Opening
                // and Active arbitrate this sticky flag with one stored wake;
                // normal retirement runs their ordered cleanup/telemetry path.
                slot.attachment_changes.notify_one();
            };
            if let Some(domain) = &slot.execution_domain {
                domain.with_exclusive(retire);
            } else {
                retire();
            }
            if !slot.owner_started.load(Ordering::Acquire) {
                Self::remove_flow_slot_if_current(&self.flows, key, &slot);
            }
        }
    }
}

async fn attach_server_datagram_route(
    worker: &mpsc::Sender<ServerDatagramWorkerMessage>,
    route: ServerDatagramResponseRoute,
    commands: ReliablePathCommandSender,
    route_lifetime: Weak<crate::runtime::path::ServerDatagramAttachmentLifetime>,
    attachment: &ServerDatagramAttachment,
    retired: &AtomicBool,
) -> Result<(), RuntimeError> {
    // Retirement owns the wire close. Returning an already-retired Accepted
    // handle keeps this a flow-local outcome in both TCP and QUIC carrier
    // actors instead of escalating a normal expiry into carrier failure.
    if !attachment.is_registered() {
        return Ok(());
    }
    let (attached, attachment_ready) = tokio::sync::oneshot::channel();
    if worker
        .send(ServerDatagramWorkerMessage::Attach {
            route,
            commands,
            attachment: route_lifetime,
            attached,
        })
        .await
        .is_err()
    {
        return if retired.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(RuntimeError::Protocol(
                "server datagram worker closed during attachment",
            ))
        };
    }
    if attachment_ready.await.is_err() && !retired.load(Ordering::Acquire) {
        return Err(RuntimeError::Protocol(
            "server datagram worker closed during attachment",
        ));
    }
    Ok(())
}

fn server_datagram_request_queue_len(mux_limits: MuxLimits) -> usize {
    mux_limits.udp_request_queue_slots()
}

struct QueuedServerDatagramRequest {
    route: ServerDatagramResponseRoute,
    request: crate::runtime::path::ServerDatagramRequest,
    commands: ReliablePathCommandSender,
    attachment: Weak<crate::runtime::path::ServerDatagramAttachmentLifetime>,
    admission: tokio::sync::oneshot::Sender<Result<ServerDatagramSendOutcome, RuntimeError>>,
    expires_at: Instant,
    // Shared with the pending admission handle until completion is consumed.
    _request_lease: Arc<tokio::sync::OwnedSemaphorePermit>,
}

/// FIFO and expiry indexes contain exactly the same live request leases.
/// No completed/tombstone nodes accumulate while a native send is blocked.
#[derive(Default)]
struct DeferredServerDatagramRequests {
    next_sequence: u64,
    requests: BTreeMap<u64, QueuedServerDatagramRequest>,
    expiry: BTreeSet<(Instant, u64)>,
}

impl DeferredServerDatagramRequests {
    #[allow(
        clippy::result_large_err,
        reason = "return the original request and its credit on refusal without a second allocation"
    )]
    fn push(
        &mut self,
        request: QueuedServerDatagramRequest,
    ) -> Result<(), QueuedServerDatagramRequest> {
        let Some(next) = self.next_sequence.checked_add(1) else {
            return Err(request);
        };
        let sequence = self.next_sequence;
        self.next_sequence = next;
        self.expiry.insert((request.expires_at, sequence));
        self.requests.insert(sequence, request);
        Ok(())
    }

    fn pop_front(&mut self) -> Option<QueuedServerDatagramRequest> {
        let (sequence, request) = self.requests.pop_first()?;
        self.expiry.remove(&(request.expires_at, sequence));
        Some(request)
    }

    // Retire one due owner per arbitration turn. The remaining earliest expiry
    // stays ready, so receive/control/native completion regain a polling turn.
    fn expire_one(&mut self, now: Instant) {
        if self
            .expiry
            .first()
            .is_some_and(|(deadline, _)| *deadline <= now)
        {
            let (_, sequence) = self.expiry.pop_first().expect("earliest pending expiry");
            let request = self
                .requests
                .remove(&sequence)
                .expect("expiry owns a live request");
            let _ = request.admission.send(Ok(ServerDatagramSendOutcome::Full));
        }
    }

    fn next_expiry(&self) -> Option<Instant> {
        self.expiry.first().map(|(deadline, _)| *deadline)
    }

    fn is_empty(&self) -> bool {
        self.requests.is_empty()
    }
}

struct PendingServerTargetSend<'a> {
    request: QueuedServerDatagramRequest,
    identity: DatagramPayloadIdentity,
    write: Pin<
        Box<
            dyn Future<Output = Result<ServerDatagramSendOutcome, outbound::OutboundConnectError>>
                + Send
                + 'a,
        >,
    >,
}

struct PendingServerDatagramAttach {
    route: ServerDatagramResponseRoute,
    commands: ReliablePathCommandSender,
    attachment: Weak<crate::runtime::path::ServerDatagramAttachmentLifetime>,
    attached: tokio::sync::oneshot::Sender<()>,
    #[cfg(test)]
    test_probe: Option<Arc<ServerHeldAttachTestProbe>>,
}

// Scheduling fault injection only: hold one actual worker Attach's successful
// finalization while all real owner, cancellation, timer and control polls run.
// The fixed observation owns no source authority, payload or native handle.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum HeldAttachTestStage {
    #[default]
    Armed,
    Held,
    Cancelled,
    Terminated,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
struct HeldAttachTestSnapshot {
    stage: HeldAttachTestStage,
    fence_reached: bool,
    inventory: [usize; 4],
    retained_responses: usize,
    response_bytes: usize,
}

#[cfg(test)]
#[derive(Default)]
struct ServerHeldAttachTestProbe {
    snapshot: Mutex<HeldAttachTestSnapshot>,
    changed: tokio::sync::Notify,
}

#[cfg(test)]
impl ServerHeldAttachTestProbe {
    fn observe(&self, stage: HeldAttachTestStage, owner: &ResponseOwner) {
        let (retained_responses, response_bytes) = owner.response_cache_counts_for_test();
        *self.snapshot.lock().expect("held Attach test observation") = HeldAttachTestSnapshot {
            stage,
            fence_reached: owner.attachment_ready(),
            inventory: owner.inventory_counts_for_test(),
            retained_responses,
            response_bytes,
        };
        self.changed.notify_one();
    }

    fn snapshot(&self) -> HeldAttachTestSnapshot {
        *self.snapshot.lock().expect("held Attach test observation")
    }
}

enum ServerDatagramIoEvent {
    Wake,
    Owner(Result<(), RuntimeError>),
    AttachmentChanged,
    AttachmentCancelled,
    TargetWrite(Result<ServerDatagramSendOutcome, outbound::OutboundConnectError>),
    Message(Option<ServerDatagramWorkerMessage>),
    TargetRead(Result<usize, outbound::OutboundConnectError>),
    DetachedExpired,
    ProductIdle,
}

struct ServerDatagramFlowState {
    authority: ServerDatagramFlowAuthority,
    received_requests: DatagramReceiveWindow,
    next_response_id: u64,
    responses: ResponseOwner,
}

impl ServerDatagramFlowState {
    fn new(mux_limits: MuxLimits, authority: ServerDatagramFlowAuthority) -> Self {
        Self {
            responses: ResponseOwner::new(authority.clone(), mux_limits),
            authority,
            received_requests: DatagramReceiveWindow::new(mux_limits.max_datagram_replay_entries),
            next_response_id: 0,
        }
    }
}

// Field order is also the cancellation/panic order: close native socket/control
// custody before releasing gateway/Product/session admission. Explicit normal
// cleanup below still settles writer receipts before registration release.
struct ServerDatagramTargetOwner {
    socket: outbound::OutboundUdpSocket,
    gateway_lease: Option<crate::runtime::gateway::GatewayFlowLease>,
    _product_flow: crate::runtime::outbound_registry::OpenedProductFlow,
    realtime_registration: crate::runtime::path::ServerRealtimeFlowLease,
    flow_authority: ServerDatagramFlowAuthority,
}

#[allow(clippy::too_many_arguments)]
async fn run_server_datagram_flow_worker(
    key: ServerDatagramFlowKey,
    mut target_owner: ServerDatagramTargetOwner,
    mux_limits: MuxLimits,
    session_retention_timeout: Duration,
    flow_idle_timeout: Option<Duration>,
    telemetry_flow: ProductFlowLease,
    slot: Weak<ServerDatagramFlowSlot>,
    mut requests_rx: mpsc::Receiver<ServerDatagramWorkerMessage>,
) {
    let product_counter = telemetry_flow.counter();
    let mut failure = None;
    let response_buffer_len = mux_limits
        .max_payload_bytes
        .min(OUTBOUND_UDP_RECV_BUFFER_BYTES);
    let mut recv_scratch = vec![0u8; response_buffer_len];
    let response_slab_cap = (256 * 1024).max(response_buffer_len);
    let mut response_slab = bytes::BytesMut::with_capacity(response_slab_cap);
    let mut state = ServerDatagramFlowState::new(mux_limits, target_owner.flow_authority.clone());
    let (target_send, mut target_recv, target_control) = target_owner.socket.split_io();
    let mut deferred_requests = DeferredServerDatagramRequests::default();
    let mut pending_target: Option<PendingServerTargetSend<'_>> = None;
    let mut response_service_due = false;
    let mut pending_attach: Option<PendingServerDatagramAttach> = None;
    let activity = ProductFlowActivity::new();
    let product_idle = activity.wait_until_idle(flow_idle_timeout);
    tokio::pin!(product_idle);
    let mut detached_deadline = Some(Instant::now() + session_retention_timeout);
    let local_expiry_sleep = tokio::time::sleep_until(Instant::now());
    tokio::pin!(local_expiry_sleep);
    let mut armed_local_expiry: Option<Instant> = None;
    let detached_sleep = tokio::time::sleep_until(Instant::now());
    tokio::pin!(detached_sleep);
    let mut armed_detached_deadline: Option<Instant> = None;
    let session_retirement = target_owner.realtime_registration.retirement().wait();
    tokio::pin!(session_retirement);
    loop {
        // Cancelled/deferred work can advance without a channel or socket
        // poll. Such ready turns still share the runtime's existing budget.
        tokio::task::coop::consume_budget().await;
        if target_owner.realtime_registration.retirement().is_retired()
            || slot
                .upgrade()
                .is_some_and(|slot| slot.retired.load(Ordering::Acquire))
        {
            break;
        }
        let now = Instant::now();
        let attachment_count = slot
            .upgrade()
            .map(|slot| {
                slot.attachments.load(Ordering::Acquire) + slot.open_waiters.load(Ordering::Acquire)
            })
            .unwrap_or(0);
        if attachment_count == 0 {
            let deadline = detached_deadline.get_or_insert_with(|| now + session_retention_timeout);
            if now >= *deadline {
                if retire_detached_server_datagram_attachments(key.1, &slot) {
                    break;
                }
                detached_deadline = None;
            }
        } else {
            detached_deadline = None;
        }
        deferred_requests.expire_one(now);
        if pending_target.is_none()
            && let Some(queued) = deferred_requests.pop_front()
        {
            if queued.admission.is_closed() || queued.expires_at <= now {
                let _ = queued.admission.send(Ok(ServerDatagramSendOutcome::Full));
            } else {
                match classify_server_datagram_request(key.1, &mut state, &queued, mux_limits) {
                    Ok((DatagramAdmission::Fresh, identity)) => {
                        let payload = queued.request.payload.clone();
                        let expires_at = queued.expires_at;
                        #[cfg(test)]
                        let gate = slot.upgrade().and_then(|slot| {
                            slot.target_send_gate
                                .lock()
                                .expect("test target send gate")
                                .take()
                        });
                        #[cfg(test)]
                        let allow_sync_fast_path = gate.is_none();
                        #[cfg(not(test))]
                        let allow_sync_fast_path = true;
                        if allow_sync_fast_path
                            && let Some(sync_result) = target_send.try_send_direct(&payload)
                        {
                            match sync_result {
                                Ok(_) => {
                                    state.received_requests.record_fresh(
                                        queued.request.datagram_id.0,
                                        identity,
                                    );
                                    product_counter.record_datagram_from_peer(
                                        queued.request.payload.len() as u64,
                                    );
                                    activity.record();
                                    #[cfg(feature = "lab-diagnostics")]
                                    lab_diagnostic(
                                        "server_udp_outbound_request_sent",
                                        format_args!(
                                            "flow_id={} datagram_id={} payload_bytes={}",
                                            key.1.0,
                                            queued.request.datagram_id.0,
                                            queued.request.payload.len(),
                                        ),
                                    );
                                    report_server_datagram_request_result(
                                        Ok(ServerDatagramSendOutcome::Accepted),
                                        queued.admission,
                                        &mut target_owner.gateway_lease,
                                    );
                                }
                                Err(error) => {
                                    failure = Some(error.to_string());
                                    crate::observability::process_event!(
                                        Warn,
                                        "udp_outbound",
                                        "send_failed",
                                        "UDP outbound send failed: {error}"
                                    );
                                    retire_server_datagram_attachments(key.1, &slot);
                                    let _ = queued
                                        .admission
                                        .send(Ok(ServerDatagramSendOutcome::Closed));
                                    break;
                                }
                            }
                        } else {
                            pending_target = Some(PendingServerTargetSend {
                                request: queued,
                                identity,
                                write: Box::pin(async move {
                                    let send = async {
                                        #[cfg(test)]
                                        if let Some(gate) = gate {
                                            gate.entered.notify_one();
                                            gate.release.notified().await;
                                        }
                                        target_send.send(&payload).await
                                    };
                                    tokio::select! {
                                        biased;
                                        _ = tokio::time::sleep_until(expires_at) => Ok(ServerDatagramSendOutcome::Full),
                                        result = send => match result {
                                            Ok(_) => Ok(ServerDatagramSendOutcome::Accepted),
                                            Err(error) => Err(error),
                                        },
                                    }
                                }),
                            });
                        }
                    }
                    Ok((DatagramAdmission::Duplicate, _)) => {
                        report_server_datagram_request_result(
                            Ok(ServerDatagramSendOutcome::Accepted),
                            queued.admission,
                            &mut target_owner.gateway_lease,
                        );
                    }
                    Ok((DatagramAdmission::Retired, _)) => {
                        report_server_datagram_request_result(
                            Ok(ServerDatagramSendOutcome::Retired),
                            queued.admission,
                            &mut target_owner.gateway_lease,
                        );
                    }
                    Err(error) => report_server_datagram_request_result(
                        Err(error),
                        queued.admission,
                        &mut target_owner.gateway_lease,
                    ),
                }
            }
        }
        let local_expiry = state
            .responses
            .next_wake()
            .into_iter()
            .chain(deferred_requests.next_expiry())
            .min();
        let response_maintenance = state.responses.has_maintenance();
        let can_receive_response = state.responses.can_receive_response();
        let attachment_changes = slot.upgrade().map(|slot| slot.attachment_changes.clone());
        let has_attachment_changes = attachment_changes.is_some();
        let has_pending_target = pending_target.is_some();
        let has_pending_attach = pending_attach.is_some();
        let can_start_deferred = !has_pending_target && !deferred_requests.is_empty();
        if local_expiry != armed_local_expiry {
            if let Some(deadline) = local_expiry {
                local_expiry_sleep.as_mut().reset(deadline);
            }
            armed_local_expiry = local_expiry;
        }
        if detached_deadline != armed_detached_deadline {
            if let Some(deadline) = detached_deadline {
                detached_sleep.as_mut().reset(deadline);
            }
            armed_detached_deadline = detached_deadline;
        }
        let event = {
            // Fair nonterminal categories keep hot request input from always
            // preceding response receive. Their native operations are retained.
            let progress = async {
                if response_service_due {
                    // One retained-response step advances its persistent scan;
                    // general maintenance cannot consume this opportunity.
                    let result = state.responses.service_between_ack_items().await;
                    response_service_due = false;
                    return ServerDatagramIoEvent::Owner(result);
                }
                tokio::select! {
                    _ = &mut local_expiry_sleep, if local_expiry.is_some() => {
                        armed_local_expiry = None;
                        ServerDatagramIoEvent::Wake
                    }
                    result = state.responses.step() => ServerDatagramIoEvent::Owner(result),
                    _ = std::future::ready(()), if can_start_deferred => ServerDatagramIoEvent::Wake,
                    result = async {
                        pending_target.as_mut().expect("retained target send").write.as_mut().await
                    }, if has_pending_target => ServerDatagramIoEvent::TargetWrite(result),
                    message = requests_rx.recv(), if !response_maintenance => ServerDatagramIoEvent::Message(message),
                    _ = async { pending_attach.as_mut().expect("held attachment").attached.closed().await },
                        if has_pending_attach => ServerDatagramIoEvent::AttachmentCancelled,
                    received = target_recv.recv(&mut recv_scratch[..]), if can_receive_response => ServerDatagramIoEvent::TargetRead(received),
                    _ = wait_for_server_datagram_attachment_change(attachment_changes), if has_attachment_changes => ServerDatagramIoEvent::AttachmentChanged,
                    _ = &mut detached_sleep, if detached_deadline.is_some() => {
                        armed_detached_deadline = None;
                        ServerDatagramIoEvent::DetachedExpired
                    }
                    () = &mut product_idle => ServerDatagramIoEvent::ProductIdle,
                }
            };
            tokio::pin!(progress);
            // Exactly one SOCKS5 control observer precedes every native send
            // poll, preserving the old ready-EOF-before-send contract. It is
            // independent of both the pending send and receive directions.
            tokio::select! {
                biased;
                _ = &mut session_retirement => break,
                error = target_control.closed() => {
                    failure = Some(error.to_string());
                    retire_server_datagram_attachments(key.1, &slot);
                    break;
                }
                event = &mut progress => event,
            }
        };
        match event {
            ServerDatagramIoEvent::Wake => {}
            ServerDatagramIoEvent::Owner(result) => {
                if let Err(error) = result {
                    failure = Some(error.to_string());
                    retire_server_datagram_attachments(key.1, &slot);
                    break;
                }
                #[cfg(test)]
                if let Some(probe) = pending_attach
                    .as_ref()
                    .and_then(|pending| pending.test_probe.as_ref())
                {
                    probe.observe(HeldAttachTestStage::Held, &state.responses);
                }
                let complete_attachment = state.responses.attachment_ready();
                #[cfg(test)]
                let complete_attachment = complete_attachment
                    && pending_attach.as_ref().is_none_or(|pending| {
                        // Real caller cancellation must still take the ordinary
                        // closed-check branch even when finalization is held.
                        pending.test_probe.is_none() || pending.attached.is_closed()
                    });
                if complete_attachment {
                    let pending = pending_attach
                        .take()
                        .expect("attachment fence retains original worker item");
                    if pending.attached.is_closed() {
                        state.responses.cancel_attachment();
                        #[cfg(test)]
                        if let Some(probe) = &pending.test_probe {
                            probe.observe(HeldAttachTestStage::Cancelled, &state.responses);
                        }
                    } else {
                        let result = validate_server_datagram_response_route(
                            &state,
                            &pending.route,
                            &pending.commands,
                            &pending.attachment,
                        )
                        .and_then(|()| state.responses.finish_attachment(pending.route));
                        if let Err(error) = result {
                            failure = Some(error.to_string());
                            retire_server_datagram_attachments(key.1, &slot);
                            break;
                        }
                        #[cfg(test)]
                        record_response_inventory_at_ack(&slot, &state.responses);
                        let _ = pending.attached.send(());
                        detached_deadline = None;
                    }
                }
                if response_maintenance && !state.responses.has_maintenance() {
                    response_service_due = true;
                }
            }
            // The next loop observes actual attachment/open-waiter demand for
            // detached lifetime. Logical Drop has its own exact retirement key;
            // a coalesced count change must not scan every live alias.
            ServerDatagramIoEvent::AttachmentChanged => {}
            ServerDatagramIoEvent::AttachmentCancelled => {
                state.responses.cancel_attachment();
                #[cfg(test)]
                if let Some(probe) = pending_attach
                    .as_ref()
                    .and_then(|pending| pending.test_probe.as_ref())
                {
                    probe.observe(HeldAttachTestStage::Cancelled, &state.responses);
                }
                drop(pending_attach.take());
                response_service_due = true;
            }
            ServerDatagramIoEvent::TargetWrite(result) => {
                let completed = pending_target
                    .take()
                    .expect("completed retained target send");
                let outcome = match result {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        // This socket belongs to the logical target, not to any
                        // of its shared carriers. Match receive-side retirement:
                        // fence every alias before settling the failed request,
                        // then drop all queued/active work during owner cleanup.
                        failure = Some(error.to_string());
                        crate::observability::process_event!(
                            Warn,
                            "udp_outbound",
                            "send_failed",
                            "UDP outbound send failed: {error}"
                        );
                        retire_server_datagram_attachments(key.1, &slot);
                        let _ = completed
                            .request
                            .admission
                            .send(Ok(ServerDatagramSendOutcome::Closed));
                        break;
                    }
                };
                if outcome == ServerDatagramSendOutcome::Accepted {
                    state
                        .received_requests
                        .record_fresh(completed.request.request.datagram_id.0, completed.identity);
                    product_counter
                        .record_datagram_from_peer(completed.request.request.payload.len() as u64);
                    activity.record();
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "server_udp_outbound_request_sent",
                        format_args!(
                            "flow_id={} datagram_id={} payload_bytes={}",
                            key.1.0,
                            completed.request.request.datagram_id.0,
                            completed.request.request.payload.len(),
                        ),
                    );
                }
                report_server_datagram_request_result(
                    Ok(outcome),
                    completed.request.admission,
                    &mut target_owner.gateway_lease,
                );
            }
            ServerDatagramIoEvent::Message(None) => break,
            ServerDatagramIoEvent::Message(Some(message)) => match message {
                ServerDatagramWorkerMessage::Attach {
                    route,
                    commands,
                    attachment,
                    attached,
                } => {
                    if !route.flow().same_flow(&state.authority) {
                        // This is an internal ownership violation. Never attach
                        // another generation's writer to this target worker.
                        drop(attached);
                        continue;
                    }
                    if attached.is_closed() {
                        continue;
                    }
                    let result = validate_server_datagram_response_route(
                        &state,
                        &route,
                        &commands,
                        &attachment,
                    )
                    .and_then(|()| state.responses.begin_attachment(&route));
                    match result {
                        Ok(true) => {
                            // Keep exactly this original message while its fixed
                            // published-retirement prefix drains. No second queue.
                            #[cfg(test)]
                            let test_probe = slot.upgrade().and_then(|slot| {
                                slot.held_attach_probe
                                    .lock()
                                    .expect("next held Attach test")
                                    .take()
                            });
                            pending_attach = Some(PendingServerDatagramAttach {
                                route,
                                commands,
                                attachment,
                                attached,
                                #[cfg(test)]
                                test_probe,
                            });
                            #[cfg(test)]
                            if let Some(probe) = pending_attach
                                .as_ref()
                                .and_then(|pending| pending.test_probe.as_ref())
                            {
                                probe.observe(HeldAttachTestStage::Held, &state.responses);
                            }
                        }
                        Ok(false) => {
                            detached_deadline = None;
                            #[cfg(test)]
                            record_response_inventory_at_ack(&slot, &state.responses);
                            let _ = attached.send(());
                        }
                        Err(error) => {
                            drop(attached);
                            failure = Some(error.to_string());
                            retire_server_datagram_attachments(key.1, &slot);
                            break;
                        }
                    }
                }
                ServerDatagramWorkerMessage::Request {
                    route,
                    request,
                    commands,
                    attachment,
                    admission,
                    expires_at,
                    request_lease,
                } => {
                    if !route.flow().same_flow(&state.authority) {
                        let _ = admission.send(Err(RuntimeError::Protocol(
                            "datagram request belongs to another flow generation",
                        )));
                        continue;
                    }
                    if !admission.is_closed()
                        && let Err(request) = deferred_requests.push(QueuedServerDatagramRequest {
                            route,
                            request,
                            commands,
                            attachment,
                            admission,
                            expires_at,
                            _request_lease: request_lease,
                        })
                    {
                        let _ = request.admission.send(Err(RuntimeError::Protocol(
                            "server UDP pending request sequence exhausted",
                        )));
                        failure = Some("server UDP pending request sequence exhausted".to_string());
                        retire_server_datagram_attachments(key.1, &slot);
                        break;
                    }
                }
                ServerDatagramWorkerMessage::ResponseFeedback { source, received } => {
                    // Move this codec-bounded original item into the owner.
                    // Further worker messages and target reads remain paused
                    // until its finite response-ID traversal completes.
                    if let Err(error) = state.responses.acknowledge(source, received) {
                        failure = Some(error.to_string());
                        retire_server_datagram_attachments(key.1, &slot);
                        break;
                    }
                }
            },
            ServerDatagramIoEvent::TargetRead(received) => {
                let len = match received {
                    Ok(len) => len,
                    Err(err) => {
                        failure = Some(err.to_string());
                        crate::observability::process_event!(
                            Warn,
                            "udp_outbound",
                            "receive_failed",
                            "UDP outbound receive failed: {err}"
                        );
                        retire_server_datagram_attachments(key.1, &slot);
                        break;
                    }
                };
                let datagram_id = DatagramId(state.next_response_id);
                state.next_response_id = match state.next_response_id.checked_add(1) {
                    Some(next) => next,
                    None => {
                        failure = Some("server UDP response ID exhausted".to_string());
                        retire_server_datagram_attachments(key.1, &slot);
                        break;
                    }
                };
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "server_udp_outbound_response_received",
                    format_args!(
                        "flow_id={} datagram_id={} payload_bytes={}",
                        key.1.0, datagram_id.0, len,
                    ),
                );
                if response_slab.capacity() - response_slab.len() < len {
                    response_slab = bytes::BytesMut::with_capacity(response_slab_cap);
                }
                response_slab.extend_from_slice(&recv_scratch[..len]);
                let payload = response_slab.split_to(len).freeze();
                let deadline = Instant::now() + session_retention_timeout;
                if let Err(error) = state.responses.insert(datagram_id, payload, deadline) {
                    failure = Some(error.to_string());
                    retire_server_datagram_attachments(key.1, &slot);
                    break;
                }
                product_counter.record_datagram_to_peer(len as u64);
                activity.record();
            }
            ServerDatagramIoEvent::DetachedExpired => {
                if !retire_detached_server_datagram_attachments(key.1, &slot) {
                    detached_deadline = None;
                    continue;
                }
                break;
            }
            ServerDatagramIoEvent::ProductIdle => {
                retire_server_datagram_attachments(key.1, &slot);
                break;
            }
        }
        // Hot attachment/feedback/duplicate events cannot indefinitely defer
        // Product-idle reclamation even when the fair I/O selection wins.
        if activity.is_idle(flow_idle_timeout) {
            retire_server_datagram_attachments(key.1, &slot);
            break;
        }
    }
    if let Some(slot) = slot.upgrade() {
        let _membership = slot
            .attachment_routes
            .lock()
            .expect("datagram attachment routes");
        slot.retired.store(true, Ordering::Release);
    }
    // Cancel native operations and return every shared request lease before
    // releasing this flow's Product/session lifetime or its telemetry.
    state.responses.cancel_attachment();
    #[cfg(test)]
    if let Some(probe) = pending_attach
        .as_ref()
        .and_then(|pending| pending.test_probe.as_ref())
    {
        probe.observe(HeldAttachTestStage::Terminated, &state.responses);
    }
    drop(pending_attach);
    drop(pending_target);
    drop(deferred_requests);
    drop(requests_rx);
    // End the split-socket borrows before moving their owner below.
    #[allow(
        clippy::drop_non_drop,
        reason = "explicitly end split target-socket borrows at the lifecycle boundary"
    )]
    {
        drop(target_recv);
        drop(target_control);
    }
    drop(target_owner.socket);
    // Cancel every still-queued response writer before releasing Product
    // registration. Started writes retain their conservative settlement.
    drop(state);
    drop(target_owner.realtime_registration);
    if let Some(lease) = target_owner.gateway_lease.as_mut()
        && let Err(error) = lease.completed(failure.clone())
    {
        crate::observability::process_event!(
            Warn,
            "udp_balancer",
            "flow_outcome_feedback_failed",
            "balancer UDP flow-outcome feedback failed: {error}"
        );
    }
    if failure.is_none() {
        telemetry_flow.complete();
    }
}

fn classify_server_datagram_request(
    flow_id: DatagramFlowId,
    state: &mut ServerDatagramFlowState,
    queued: &QueuedServerDatagramRequest,
    mux_limits: MuxLimits,
) -> Result<(DatagramAdmission, DatagramPayloadIdentity), RuntimeError> {
    if !queued.route.flow().same_flow(&state.authority) {
        return Err(RuntimeError::Protocol(
            "datagram request generation changed",
        ));
    }
    debug_assert_eq!(flow_id, state.authority.flow_id());
    validate_server_datagram_response_route(
        state,
        &queued.route,
        &queued.commands,
        &queued.attachment,
    )?;
    state.responses.refresh_attachment(&queued.route)?;
    if queued.request.payload.len() > mux_limits.max_payload_bytes {
        return Err(RuntimeError::Protocol(
            "datagram payload exceeds server limit",
        ));
    }
    let identity = DatagramPayloadIdentity::new(&queued.request.payload);
    let admission = state
        .received_requests
        .classify(queued.request.datagram_id.0, identity)
        .map_err(|()| RuntimeError::Protocol("datagram ID reused with a different payload"))?;
    // A duplicate request is replay evidence only. Exact existing attachment
    // refresh is idempotent and cannot open another response opportunity.
    Ok((admission, identity))
}

fn report_server_datagram_request_result(
    result: Result<ServerDatagramSendOutcome, RuntimeError>,
    admission: tokio::sync::oneshot::Sender<Result<ServerDatagramSendOutcome, RuntimeError>>,
    gateway_lease: &mut Option<crate::runtime::gateway::GatewayFlowLease>,
) {
    if let Err(error) = result.as_ref()
        && let Some(lease) = gateway_lease.as_mut()
        && let Err(feedback) = lease.completed(Some(error.to_string()))
    {
        crate::observability::process_event!(
            Warn,
            "udp_balancer",
            "server_flow_failure_feedback_failed",
            "balancer server UDP flow-failure feedback failed: {feedback}"
        );
    }
    let _ = admission.send(result);
}

fn validate_server_datagram_response_route(
    state: &ServerDatagramFlowState,
    route: &ServerDatagramResponseRoute,
    commands: &ReliablePathCommandSender,
    attachment: &Weak<crate::runtime::path::ServerDatagramAttachmentLifetime>,
) -> Result<(), RuntimeError> {
    if !route.flow().same_flow(&state.authority) {
        return Err(RuntimeError::Protocol(
            "response attachment belongs to another flow generation",
        ));
    }
    if !route.same_commands(commands) || !route.same_attachment(attachment) {
        return Err(RuntimeError::Protocol(
            "response attachment source binding changed",
        ));
    }
    Ok(())
}

async fn wait_for_server_datagram_attachment_change(changes: Option<Arc<tokio::sync::Notify>>) {
    match changes {
        Some(changes) => changes.notified().await,
        None => std::future::pending::<()>().await,
    }
}

fn retire_server_datagram_attachments(
    flow_id: DatagramFlowId,
    slot: &Weak<ServerDatagramFlowSlot>,
) {
    let _ = retire_server_datagram_attachments_inner(flow_id, slot, false);
}

fn retire_detached_server_datagram_attachments(
    flow_id: DatagramFlowId,
    slot: &Weak<ServerDatagramFlowSlot>,
) -> bool {
    retire_server_datagram_attachments_inner(flow_id, slot, true)
}

fn retire_server_datagram_attachments_inner(
    flow_id: DatagramFlowId,
    slot: &Weak<ServerDatagramFlowSlot>,
    require_detached: bool,
) -> bool {
    let Some(slot) = slot.upgrade() else {
        return true;
    };
    let retire = || {
        let routes = {
            let mut routes = slot
                .attachment_routes
                .lock()
                .expect("server datagram attachment routes lock");
            if require_detached
                && (slot.attachments.load(Ordering::Acquire) > 0
                    || slot.open_waiters.load(Ordering::Acquire) > 0)
            {
                return false;
            }
            if slot.retired.load(Ordering::Acquire) {
                return true;
            }
            // Registration checks this flag while holding the same lock. Thus an
            // attachment either enters this close fanout or observes retirement
            // and publishes its own flow-local close; it cannot fall between them.
            slot.retired.store(true, Ordering::Release);
            routes.retain(|route| route.strong_count() > 0);
            routes.iter().filter_map(Weak::upgrade).collect::<Vec<_>>()
        };
        for route in routes {
            let _ = route.commands.retire_server_datagram_flow(flow_id);
        }
        true
    };
    match &slot.execution_domain {
        Some(domain) => domain.with_exclusive(retire),
        // Only unstarted neutral lifecycle fixtures have no admitted domain.
        None => retire(),
    }
}

#[cfg(test)]
pub(in crate::runtime) fn try_send_server_datagram_realtime_frame(
    commands: &ReliablePathCommandSender,
    frame: Frame,
) -> Result<(), RuntimeError> {
    debug_assert!(matches!(
        frame,
        Frame::DatagramData { .. } | Frame::DatagramFeedback { .. } | Frame::DatagramClose { .. }
    ));
    commands.try_enqueue_admitted_frame(frame, TrafficClass::RealtimeDatagram)
}

#[cfg(test)]
async fn send_server_datagram_realtime_frame_until(
    commands: &ReliablePathCommandSender,
    frame: Frame,
    deadline: Instant,
) -> Result<(), RuntimeError> {
    debug_assert!(matches!(frame, Frame::DatagramData { .. }));
    commands
        .enqueue_admitted_frame_until(frame, TrafficClass::RealtimeDatagram, deadline)
        .await
}

#[cfg(test)]
#[path = "tests_server.rs"]
mod tests;

#[cfg(test)]
fn record_response_inventory_at_ack(slot: &Weak<ServerDatagramFlowSlot>, owner: &ResponseOwner) {
    if let Some(slot) = slot.upgrade() {
        *slot
            .response_inventory_at_ack
            .lock()
            .expect("test response inventory") = Some(owner.inventory_counts_for_test());
    }
}

/// Classification-only test bridge. The message must be actual Request custody
/// from Accepted::begin_send_until. No target send, admission success or gateway
/// feedback is simulated; dropping the consumed sender cancels its receipt.
#[cfg(test)]
pub(super) fn classify_queued_response_request_for_test(
    owner: ResponseOwner,
    message: ServerDatagramWorkerMessage,
    limits: MuxLimits,
) -> (ResponseOwner, Result<DatagramAdmission, RuntimeError>) {
    let ServerDatagramWorkerMessage::Request {
        route,
        request,
        commands,
        attachment,
        admission,
        expires_at,
        request_lease,
    } = message
    else {
        panic!("classification bridge requires actual queued Request");
    };
    let authority = owner.flow_for_test();
    let flow_id = authority.flow_id();
    let mut state = ServerDatagramFlowState {
        authority,
        received_requests: DatagramReceiveWindow::new(limits.max_datagram_replay_entries),
        next_response_id: 0,
        responses: owner,
    };
    let queued = QueuedServerDatagramRequest {
        route,
        request,
        commands,
        attachment,
        admission,
        expires_at,
        _request_lease: request_lease,
    };
    let result = classify_server_datagram_request(flow_id, &mut state, &queued, limits)
        .map(|(admission, _)| admission);
    drop(queued);
    (state.responses, result)
}
