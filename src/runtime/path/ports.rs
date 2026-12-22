//! Contracts crossing between carrier paths and product-stream ownership.
//!
//! Carriers publish accepted transport state here without constructing stream
//! policy objects. The stream layer consumes these values and owns offsets,
//! reinjection, and attachment behavior.

use super::authority::NativeCarrierSchedulingShapeSnapshot;
use super::commands::ReliablePathCommandSender;
use crate::model::carrier_rate_authority::CarrierRateAuthorityStamp;
use crate::model::path::{CarrierPathInstanceId, PathPolicy, try_next_carrier_path_instance_id};
use crate::mux::MuxLimits;
use crate::product::PrincipalPermit;
use crate::protocol::{
    CloseReason, ConfiguredMemberSlot, Frame, OffsetRange, PathId, PathMetrics, PathUsage,
    PeerPathState, PeerPathStatus, ResetReason, SessionId, StreamDemandHint, StreamId,
    StreamReturnPlan, TargetAddr, UnderlayProtocol,
};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::proof::{PathProofObservation, allocated_path_proof_data_frame};
use crate::scheduler::{PathSnapshot, TrafficClass};
use crate::transport::RateHint;
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{mpsc, oneshot, watch};

#[path = "datagram_route.rs"]
mod datagram_route;
#[cfg(test)]
pub(in crate::runtime) use datagram_route::ServerDatagramResponseSourceEnd;
pub(in crate::runtime) use datagram_route::{
    ServerDatagramAttachmentLifetime, ServerDatagramCarrierAuthority, ServerDatagramCarrierContext,
    ServerDatagramFlowAuthority, ServerDatagramMember, ServerDatagramResponseAttachmentKey,
    ServerDatagramResponseFeedbackSource, ServerDatagramResponseRoute,
    ServerDatagramResponseTiming, ServerDatagramRetirementRegistrationError,
    ServerDatagramRouteRefusal, ServerDatagramRouteSnapshot,
};

/// A positive-ACK, non-application-limited delivery sample for one carrier.
///
/// Product ACK evidence remains stream-owned. This sample only describes the
/// transport capacity observed by the exact carrier instance that published it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct CarrierDeliveryRateSample {
    pub(in crate::runtime) delivery_rate_bps: u64,
    /// Native pacing sampled in the same ACK epoch, when exposed by the host.
    pub(in crate::runtime) pacing_rate_bps: Option<u64>,
    pub(in crate::runtime) sample_count: u32,
    pub(in crate::runtime) sample_bytes: u64,
    pub(in crate::runtime) delivery_window_covered: bool,
    /// Exact local epoch of the newest qualified native ACK in this sample.
    /// Registry refreshes must preserve this provenance unchanged.
    pub(in crate::runtime) observed_at: std::time::Instant,
    /// Three-PTO expiry frozen from the transport timing observed in the same
    /// ACK epoch. Later app-limited RTT polls cannot rewrite this lifetime.
    pub(in crate::runtime) expires_at: std::time::Instant,
}

/// One immutable native carrier-window observation.
///
/// The raw carrier metric may remain available for diagnostics after this
/// sample expires. Product admission consumes only this frozen authority: a
/// later RTT observation cannot extend or shorten its lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct CarrierNativeWindowSample {
    pub(in crate::runtime) inflight_limit_bytes: u64,
    pub(in crate::runtime) observed_at: std::time::Instant,
    pub(in crate::runtime) expires_at: std::time::Instant,
}

impl CarrierNativeWindowSample {
    pub(in crate::runtime) fn new(
        inflight_limit_bytes: u64,
        observed_at: std::time::Instant,
        freshness_horizon: std::time::Duration,
    ) -> Option<Self> {
        (inflight_limit_bytes > 0)
            .then(|| observed_at.checked_add(freshness_horizon))
            .flatten()
            .map(|expires_at| Self {
                inflight_limit_bytes,
                observed_at,
                expires_at,
            })
    }

    pub(in crate::runtime) fn fresh_at(self, now: std::time::Instant) -> bool {
        self.observed_at <= now && now < self.expires_at
    }

    pub(in crate::runtime) fn from_path_metrics_at(
        metrics: PathMetrics,
        observed_at: std::time::Instant,
    ) -> Option<Self> {
        Self::new(
            metrics.inflight_limit_bytes,
            observed_at,
            crate::model::timing::transport_rate_sample_freshness_horizon(
                std::time::Duration::from_micros(u64::from(metrics.srtt_us.max(1))),
                std::time::Duration::from_micros(u64::from(metrics.rttvar_us)),
            ),
        )
    }
}

/// Stable notification that the complete authenticated MPP session became
/// terminal. Native carrier loss and exact-path drain never publish here.
#[derive(Clone)]
pub(in crate::runtime) struct ServerSessionRetirement {
    reason: watch::Receiver<Option<CloseReason>>,
}

impl ServerSessionRetirement {
    fn same_epoch(&self, other: &Self) -> bool {
        self.reason.same_channel(&other.reason)
    }

    pub(in crate::runtime) fn pending(reason: watch::Receiver<Option<CloseReason>>) -> Self {
        Self { reason }
    }

    pub(in crate::runtime) fn reason(&self) -> Option<CloseReason> {
        *self.reason.borrow()
    }

    pub(in crate::runtime) fn is_retired(&self) -> bool {
        self.reason().is_some()
    }

    pub(in crate::runtime) async fn wait(mut self) -> CloseReason {
        loop {
            if let Some(reason) = *self.reason.borrow_and_update() {
                return reason;
            }
            if self.reason.changed().await.is_err() {
                std::future::pending::<CloseReason>().await;
            }
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn active_for_test() -> Self {
        Self::pending(watch::channel(None).1)
    }
}

/// Runs the transport readiness publication under the same sticky terminal
/// fence carried by the admitted path. A close already published for this
/// SessionId always wins, even when the transport is immediately writable.
pub(in crate::runtime) async fn fence_server_carrier_readiness<T>(
    retirement: ServerSessionRetirement,
    readiness: impl Future<Output = Result<T, RuntimeError>>,
) -> Result<T, RuntimeError> {
    let terminal = retirement.wait();
    tokio::pin!(terminal);
    tokio::pin!(readiness);
    tokio::select! {
        biased;
        reason = &mut terminal => Err(RuntimeError::RemoteClosed(reason)),
        result = &mut readiness => result,
    }
}

impl std::fmt::Debug for ServerSessionRetirement {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerSessionRetirement")
            .field("reason", &self.reason())
            .finish()
    }
}

/// Keeps one carrier-independent Product owner attached to the authenticated
/// server session. Datagram workers and retained logical IP tunnels use this
/// lease so carrier loss cannot discard principal or terminal-session state.
pub(in crate::runtime) struct ServerRealtimeFlowLease {
    _guard: Box<dyn Send + Sync>,
    retirement: ServerSessionRetirement,
}

impl ServerRealtimeFlowLease {
    pub(in crate::runtime) fn hold<T>(guard: T, retirement: ServerSessionRetirement) -> Self
    where
        T: Send + Sync + 'static,
    {
        Self {
            _guard: Box::new(guard),
            retirement,
        }
    }

    pub(in crate::runtime) fn retirement(&self) -> ServerSessionRetirement {
        self.retirement.clone()
    }

    pub(in crate::runtime) fn is_retired(&self) -> bool {
        self.retirement.is_retired()
    }
}

impl std::fmt::Debug for ServerRealtimeFlowLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerRealtimeFlowLease")
            .field("retirement", &self.retirement)
            .finish_non_exhaustive()
    }
}

/// One target-bound datagram handed from a carrier to the product worker.
pub(in crate::runtime) struct ServerDatagramRequest {
    pub(in crate::runtime) datagram_id: crate::protocol::DatagramId,
    // Retain original wire TTL provenance; production admission uses the
    // separately captured absolute deadline instead of renewing this value.
    #[allow(dead_code)]
    pub(in crate::runtime) ttl_ms: u32,
    pub(in crate::runtime) payload: Bytes,
}

pub(in crate::runtime) enum ServerDatagramWorkerMessage {
    Attach {
        route: ServerDatagramResponseRoute,
        commands: ReliablePathCommandSender,
        attachment: Weak<ServerDatagramAttachmentLifetime>,
        attached: oneshot::Sender<()>,
    },
    Request {
        route: ServerDatagramResponseRoute,
        request: ServerDatagramRequest,
        commands: ReliablePathCommandSender,
        attachment: Weak<ServerDatagramAttachmentLifetime>,
        admission: oneshot::Sender<Result<ServerDatagramSendOutcome, RuntimeError>>,
        expires_at: tokio::time::Instant,
        request_lease: Arc<tokio::sync::OwnedSemaphorePermit>,
    },
    ResponseFeedback {
        source: ServerDatagramResponseFeedbackSource,
        received: Vec<OffsetRange>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramSendOutcome {
    Accepted,
    /// Replay state cannot prove admission; discard without positive feedback.
    Retired,
    Full,
    Closed,
}

/// Stable result retained for a denied datagram flow ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramTombstone {
    Reject,
    Drop,
    CapacityReject,
    /// Operational target or attachment refusal, distinct from policy denial.
    Unavailable,
}

/// A carrier-local, independently bounded LRU of non-accepted datagram opens.
///
/// Tombstones never occupy accepted-flow slots. Remembering them makes a
/// retransmitted OPEN deterministic while keeping attacker-controlled flow
/// IDs bounded by the same configured per-session cardinality.
pub(in crate::runtime) struct ServerDatagramTombstoneCache {
    capacity: usize,
    entries: HashMap<crate::protocol::DatagramFlowId, ServerDatagramTombstone>,
    lru: VecDeque<crate::protocol::DatagramFlowId>,
}

impl ServerDatagramTombstoneCache {
    pub(in crate::runtime) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: HashMap::new(),
            lru: VecDeque::new(),
        }
    }

    pub(in crate::runtime) fn get(
        &mut self,
        flow_id: crate::protocol::DatagramFlowId,
    ) -> Option<ServerDatagramTombstone> {
        let tombstone = self.entries.get(&flow_id).copied()?;
        self.lru.retain(|current| *current != flow_id);
        self.lru.push_back(flow_id);
        Some(tombstone)
    }

    pub(in crate::runtime) fn insert(
        &mut self,
        flow_id: crate::protocol::DatagramFlowId,
        tombstone: ServerDatagramTombstone,
    ) {
        let _ = self.insert_with_eviction(flow_id, tombstone);
    }

    pub(in crate::runtime) fn insert_with_eviction(
        &mut self,
        flow_id: crate::protocol::DatagramFlowId,
        tombstone: ServerDatagramTombstone,
    ) -> Option<crate::protocol::DatagramFlowId> {
        if self.capacity == 0 {
            return Some(flow_id);
        }
        if self.entries.insert(flow_id, tombstone).is_some() {
            self.lru.retain(|current| *current != flow_id);
            self.lru.push_back(flow_id);
            return None;
        }
        self.lru.push_back(flow_id);
        let mut evicted = None;
        while self.entries.len() > self.capacity {
            let Some(evicted_id) = self.lru.pop_front() else {
                break;
            };
            if self.entries.remove(&evicted_id).is_some() {
                debug_assert!(evicted_id != flow_id);
                evicted = Some(evicted_id);
            }
        }
        evicted
    }

    pub(in crate::runtime) fn remove(&mut self, flow_id: crate::protocol::DatagramFlowId) {
        self.entries.remove(&flow_id);
        self.lru.retain(|current| *current != flow_id);
    }

    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Accepted target worker plus the higher-layer accounting it keeps alive.
pub(in crate::runtime) struct AcceptedServerDatagramFlow {
    flow_id: crate::protocol::DatagramFlowId,
    requests: mpsc::Sender<ServerDatagramWorkerMessage>,
    request_slots: Arc<tokio::sync::Semaphore>,
    max_payload_bytes: usize,
    commands: ReliablePathCommandSender,
    route_lifetime: Arc<ServerDatagramAttachmentLifetime>,
    route: ServerDatagramResponseRoute,
    retired: Arc<AtomicBool>,
    session_retirement: ServerSessionRetirement,
    _attachment: Box<dyn Send + Sync>,
}

impl AcceptedServerDatagramFlow {
    // Keep exact lifetime/queue capabilities explicit at this constructor.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn holding(
        flow_id: crate::protocol::DatagramFlowId,
        requests: mpsc::Sender<ServerDatagramWorkerMessage>,
        request_slots: Arc<tokio::sync::Semaphore>,
        max_payload_bytes: usize,
        commands: ReliablePathCommandSender,
        route_lifetime: Arc<ServerDatagramAttachmentLifetime>,
        route: ServerDatagramResponseRoute,
        retired: Arc<AtomicBool>,
        session_retirement: ServerSessionRetirement,
        attachment: impl Send + Sync + 'static,
    ) -> Self {
        // Temporary legacy fields remain only for the old worker transition;
        // all identities must agree with the one opaque route capability.
        assert_eq!(route.flow().flow_id(), flow_id);
        assert!(route.same_commands(&commands));
        assert!(route.same_attachment(&Arc::downgrade(&route_lifetime)));
        assert!(route.matches_lifetime(&retired, &session_retirement));
        Self {
            flow_id,
            requests,
            request_slots,
            max_payload_bytes,
            commands,
            route_lifetime,
            route,
            retired,
            session_retirement,
            _attachment: Box::new(attachment),
        }
    }

    pub(in crate::runtime) fn flow_id(&self) -> crate::protocol::DatagramFlowId {
        self.flow_id
    }

    /// Queue custody is immediate; the bounded handle may be polled beside
    /// carrier input/output instead of awaiting target I/O inside that branch.
    #[cfg(test)]
    pub(in crate::runtime) fn begin_send(
        &self,
        request: ServerDatagramRequest,
    ) -> Result<ServerDatagramPendingAdmission, ServerDatagramSendOutcome> {
        let expires_at = tokio::time::Instant::now()
            + std::time::Duration::from_millis(u64::from(request.ttl_ms));
        self.begin_send_until(request, expires_at)
    }

    /// Preserve original authenticated decode/native first-fragment lifetime
    /// across carrier mailbox and retained OPEN work; never restamp wire TTL.
    pub(in crate::runtime) fn begin_send_until(
        &self,
        request: ServerDatagramRequest,
        expires_at: tokio::time::Instant,
    ) -> Result<ServerDatagramPendingAdmission, ServerDatagramSendOutcome> {
        if self.retired.load(Ordering::Acquire) || self.session_retirement.is_retired() {
            return Err(ServerDatagramSendOutcome::Closed);
        }
        if expires_at <= tokio::time::Instant::now()
            || request.payload.len() > self.max_payload_bytes
        {
            return Err(ServerDatagramSendOutcome::Full);
        }
        let request_lease = Arc::new(
            self.request_slots
                .clone()
                .try_acquire_owned()
                .map_err(|_| ServerDatagramSendOutcome::Full)?,
        );
        let (admission, admitted) = oneshot::channel();
        self.requests
            .try_send(ServerDatagramWorkerMessage::Request {
                route: self.route.clone(),
                request,
                commands: self.commands.clone(),
                attachment: Arc::downgrade(&self.route_lifetime),
                admission,
                expires_at,
                request_lease: request_lease.clone(),
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ServerDatagramSendOutcome::Full,
                mpsc::error::TrySendError::Closed(_) => ServerDatagramSendOutcome::Closed,
            })?;
        Ok(ServerDatagramPendingAdmission {
            admitted,
            _request_lease: request_lease,
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn send(
        &self,
        request: ServerDatagramRequest,
    ) -> Result<ServerDatagramSendOutcome, RuntimeError> {
        match self.begin_send(request) {
            Ok(pending) => pending.await,
            Err(outcome) => Ok(outcome),
        }
    }

    pub(in crate::runtime) fn acknowledge_response(&self, received: Vec<OffsetRange>) {
        if self.retired.load(Ordering::Acquire) || self.session_retirement.is_retired() {
            return;
        }
        let _ = self
            .requests
            .try_send(ServerDatagramWorkerMessage::ResponseFeedback {
                source: self.route.response_feedback_source(),
                received,
            });
    }
}

/// The same lease is shared by queued/active work and its caller. It is
/// released only after both settle/drop, including completed-but-unpolled work.
pub(in crate::runtime) struct ServerDatagramPendingAdmission {
    admitted: oneshot::Receiver<Result<ServerDatagramSendOutcome, RuntimeError>>,
    _request_lease: Arc<tokio::sync::OwnedSemaphorePermit>,
}

impl std::future::Future for ServerDatagramPendingAdmission {
    type Output = Result<ServerDatagramSendOutcome, RuntimeError>;

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match Pin::new(&mut self.get_mut().admitted).poll(cx) {
            std::task::Poll::Ready(Ok(result)) => std::task::Poll::Ready(result),
            std::task::Poll::Ready(Err(_)) => {
                std::task::Poll::Ready(Ok(ServerDatagramSendOutcome::Closed))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl std::fmt::Debug for AcceptedServerDatagramFlow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AcceptedServerDatagramFlow")
            .field("flow_id", &self.flow_id)
            .finish_non_exhaustive()
    }
}

/// Target-open failure plus any registered flow accounting awaiting close.
pub(in crate::runtime) struct ServerDatagramOpenError {
    failure: ServerDatagramOpenFailure,
}

pub(in crate::runtime) enum ServerDatagramOpenFailure {
    Capacity,
    /// The exact authenticated attachment retired or became ineligible.
    AttachmentUnavailable,
    /// Operational native target setup failure; never inferred from carrier I/O.
    // Preserve the exact shared target-open error through cancellation and
    // fanout, even when the carrier needs only its typed failure class.
    #[allow(dead_code)]
    TargetUnavailable(Arc<RuntimeError>),
    Runtime(RuntimeError),
}

impl ServerDatagramOpenError {
    pub(in crate::runtime) fn new(error: RuntimeError) -> Self {
        Self {
            failure: ServerDatagramOpenFailure::Runtime(error),
        }
    }

    pub(in crate::runtime) fn capacity() -> Self {
        Self {
            failure: ServerDatagramOpenFailure::Capacity,
        }
    }

    pub(in crate::runtime) fn attachment_unavailable() -> Self {
        Self {
            failure: ServerDatagramOpenFailure::AttachmentUnavailable,
        }
    }

    pub(in crate::runtime) fn target_unavailable(error: Arc<RuntimeError>) -> Self {
        Self {
            failure: ServerDatagramOpenFailure::TargetUnavailable(error),
        }
    }

    pub(in crate::runtime) fn into_failure(self) -> ServerDatagramOpenFailure {
        self.failure
    }
}

impl std::fmt::Debug for ServerDatagramOpenError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerDatagramOpenError")
            .field(
                "kind",
                &match &self.failure {
                    ServerDatagramOpenFailure::Capacity => "capacity",
                    ServerDatagramOpenFailure::AttachmentUnavailable => "attachment-unavailable",
                    ServerDatagramOpenFailure::TargetUnavailable(_) => "target-unavailable",
                    ServerDatagramOpenFailure::Runtime(_) => "runtime",
                },
            )
            .finish_non_exhaustive()
    }
}

pub(in crate::runtime) struct ServerDatagramOpenRequest {
    pub(in crate::runtime) carrier: ServerDatagramCarrierContext,
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) principal_permit: PrincipalPermit,
    pub(in crate::runtime) flow_id: crate::protocol::DatagramFlowId,
    pub(in crate::runtime) target: TargetAddr,
    pub(in crate::runtime) commands: ReliablePathCommandSender,
    pub(in crate::runtime) ingress: ServerMppIngress,
}

type ServerDatagramPortFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>>
            + Send
            + 'a,
    >,
>;

/// Target-side datagram service implemented above TCP and QUIC carriers.
pub(in crate::runtime) trait ServerDatagramPortBackend: Send + Sync {
    fn open<'a>(&'a self, request: ServerDatagramOpenRequest) -> ServerDatagramPortFuture<'a>;

    fn retire_session(&self, _session_id: SessionId) {}
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramPort {
    backend: Arc<dyn ServerDatagramPortBackend>,
}

impl ServerDatagramPort {
    pub(in crate::runtime) fn new(backend: Arc<dyn ServerDatagramPortBackend>) -> Self {
        Self { backend }
    }

    pub(in crate::runtime) async fn open(
        &self,
        request: ServerDatagramOpenRequest,
    ) -> Result<AcceptedServerDatagramFlow, ServerDatagramOpenError> {
        self.backend.open(request).await
    }

    pub(in crate::runtime) fn retire_session(&self, session_id: SessionId) {
        self.backend.retire_session(session_id);
    }
}

impl std::fmt::Debug for ServerDatagramPort {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerDatagramPort")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerCarrierPathStatusSnapshot {
    pub(in crate::runtime) peer_timing: Option<crate::model::timing::PeerTiming>,
    pub(in crate::runtime) peer_round_trip:
        Option<super::peer_round_trip::PeerRoundTripObservation>,
    pub(in crate::runtime) native_delivery: Option<crate::protocol::NativeDeliverySnapshot>,
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) underlay: UnderlayProtocol,
    pub(in crate::runtime) path_id: PathId,
    pub(in crate::runtime) path_instance_id: CarrierPathInstanceId,
    pub(in crate::runtime) configured_index: usize,
    pub(in crate::runtime) policy: PathPolicy,
    pub(in crate::runtime) state: PeerPathState,
    pub(in crate::runtime) usage: Option<PathUsage>,
    pub(in crate::runtime) metrics: Option<PathMetrics>,
    pub(in crate::runtime) carrier_delivery_rate_sample: Option<CarrierDeliveryRateSample>,
    /// Exact structural generation for state/usage/retirement qualification.
    /// `None` is the fail-closed exhausted state.
    pub(in crate::runtime) eligibility_epoch: Option<u64>,
    /// Endpoint-local NativeMode authority and activation-coherent shape.
    /// This never crosses the peer wire; lineage ACK diagnostics above do not
    /// alter it.
    pub(in crate::runtime) native_scheduling_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
    pub(in crate::runtime) source: Option<&'static str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ServerCarrierPathApplySnapshot {
    pub(in crate::runtime) eligibility_epoch: Option<u64>,
    pub(in crate::runtime) native_scheduling_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
}

#[derive(Debug)]
struct ServerCarrierPathApplyState {
    retired: bool,
    structural_changed: Option<Arc<tokio::sync::Notify>>,
    eligibility_epoch: Option<u64>,
    native_scheduling_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
}

/// Exact per-carrier structural/Native publication fence.
///
/// Registry transitions publish here while holding their owner lock. Packet
/// publication holds this fence through its first irreversible queue mutation,
/// so structural eligibility cannot change after validation. This owns the
/// registry's one shape copy; it is not another rate/controller authority.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ServerCarrierPathApplyAuthority {
    inner: Arc<Mutex<ServerCarrierPathApplyState>>,
}

impl ServerCarrierPathApplyAuthority {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(ServerCarrierPathApplyState {
                retired: false,
                structural_changed: None,
                eligibility_epoch: Some(1),
                native_scheduling_shape: None,
            })),
        }
    }

    pub(in crate::runtime) fn snapshot(&self) -> ServerCarrierPathApplySnapshot {
        let state = self
            .inner
            .lock()
            .expect("server carrier apply-authority lock");
        ServerCarrierPathApplySnapshot {
            eligibility_epoch: state.eligibility_epoch,
            native_scheduling_shape: state.native_scheduling_shape,
        }
    }

    pub(in crate::runtime) fn advance_eligibility_epoch(&self) {
        let changed = {
            let mut state = self
                .inner
                .lock()
                .expect("server carrier apply-authority lock");
            let previous = state.eligibility_epoch;
            state.eligibility_epoch = previous.and_then(|epoch| epoch.checked_add(1));
            (state.eligibility_epoch != previous)
                .then(|| state.structural_changed.clone())
                .flatten()
        };
        if let Some(changed) = changed {
            changed.notify_waiters();
        }
    }

    /// Called only by the exact registry's begin-retirement transition, also
    /// reached by final registration destruction. The terminal publication is
    /// durable even if structural epoch exhaustion happened earlier.
    pub(in crate::runtime) fn retire_structural_eligibility(&self) {
        let changed = {
            let mut state = self
                .inner
                .lock()
                .expect("server carrier apply-authority lock");
            if state.retired {
                return;
            }
            state.retired = true;
            state.eligibility_epoch = state
                .eligibility_epoch
                .and_then(|epoch| epoch.checked_add(1));
            state.structural_changed.clone()
        };
        if let Some(changed) = changed {
            changed.notify_waiters();
        }
    }

    pub(in crate::runtime) fn is_retired(&self) -> bool {
        self.inner
            .lock()
            .expect("server carrier apply-authority lock")
            .retired
    }

    /// Lazy subscription to state/peer-usage/retirement only. Native shape,
    /// metrics, rate and ordinary custody updates never publish this signal.
    pub(in crate::runtime) fn structural_cursor(
        &self,
    ) -> Result<ServerCarrierPathStructuralCursor, ServerCarrierPathStructuralEnd> {
        let mut state = self
            .inner
            .lock()
            .expect("server carrier apply-authority lock");
        if state.retired {
            return Err(ServerCarrierPathStructuralEnd::Retired);
        }
        let epoch = state
            .eligibility_epoch
            .ok_or(ServerCarrierPathStructuralEnd::EpochExhausted)?;
        state
            .structural_changed
            .get_or_insert_with(|| Arc::new(tokio::sync::Notify::new()));
        Ok(ServerCarrierPathStructuralCursor {
            authority: self.clone(),
            epoch,
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn set_eligibility_epoch_for_test(&self, epoch: Option<u64>) {
        self.inner
            .lock()
            .expect("server carrier apply-authority lock")
            .eligibility_epoch = epoch;
    }

    pub(in crate::runtime) fn stage_native_scheduling_shape(
        &self,
        shape: NativeCarrierSchedulingShapeSnapshot,
    ) -> bool {
        let mut state = self
            .inner
            .lock()
            .expect("server carrier apply-authority lock");
        if let Some(previous) = state.native_scheduling_shape
            && (shape.stamp().revision() < previous.stamp().revision()
                || (shape.stamp().revision() == previous.stamp().revision()
                    && shape.stamp() != previous.stamp()))
        {
            return false;
        }
        if state.native_scheduling_shape == Some(shape) {
            false
        } else {
            state.native_scheduling_shape = Some(shape);
            true
        }
    }

    /// Hold structural identity and the registry's current shape through one
    /// Product apply. Native callers acquire their rate-authority fence first.
    pub(in crate::runtime) fn commit_if_current<R>(
        &self,
        expected_eligibility_epoch: u64,
        expected_native_stamp: Option<CarrierRateAuthorityStamp>,
        commit: impl FnOnce(Option<NativeCarrierSchedulingShapeSnapshot>) -> R,
    ) -> Option<R> {
        let state = self
            .inner
            .lock()
            .expect("server carrier apply-authority lock");
        if state.eligibility_epoch != Some(expected_eligibility_epoch) {
            return None;
        }
        if let Some(expected) = expected_native_stamp
            && !state
                .native_scheduling_shape
                .is_some_and(|shape| shape.stamp() == expected)
        {
            return None;
        }
        Some(commit(state.native_scheduling_shape))
    }

    /// Structural fence for a Native IP-packet transfer already enclosed by
    /// `commit_with_current_scheduling_shape`. That outer owner validates the
    /// exact Native scope/activation/controller/revision and supplies current
    /// capacity through queue acceptance. Its registry projection is advisory
    /// and may lag; it must not replace the live Native authority.
    ///
    /// Keep the general stamp-bearing apply contract above for all other users.
    pub(in crate::runtime) fn commit_native_packet_if_eligible<R>(
        &self,
        expected_eligibility_epoch: u64,
        commit: impl FnOnce() -> R,
    ) -> Option<R> {
        let state = self
            .inner
            .lock()
            .expect("server carrier apply-authority lock");
        if state.eligibility_epoch != Some(expected_eligibility_epoch) {
            return None;
        }
        Some(commit())
    }
}

/// A structural-only observation of one exact physical apply fence. Retaining
/// this cursor cannot retain a carrier registration, flow, or attachment.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ServerCarrierPathStructuralCursor {
    authority: ServerCarrierPathApplyAuthority,
    epoch: u64,
}

/// Stable grouping of one physical apply fence, independent of its epoch.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ServerCarrierPathStructuralIdentity {
    authority: Weak<Mutex<ServerCarrierPathApplyState>>,
}
impl PartialEq for ServerCarrierPathStructuralIdentity {
    fn eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.authority, &other.authority)
    }
}
impl Eq for ServerCarrierPathStructuralIdentity {}
impl std::hash::Hash for ServerCarrierPathStructuralIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.authority.as_ptr(), state);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerCarrierPathStructuralEnd {
    Retired,
    EpochExhausted,
}

impl PartialEq for ServerCarrierPathStructuralCursor {
    fn eq(&self, other: &Self) -> bool {
        self.same_carrier(other) && self.epoch == other.epoch
    }
}

impl Eq for ServerCarrierPathStructuralCursor {}

impl ServerCarrierPathStructuralCursor {
    pub(in crate::runtime) fn identity(&self) -> ServerCarrierPathStructuralIdentity {
        ServerCarrierPathStructuralIdentity {
            authority: Arc::downgrade(&self.authority.inner),
        }
    }

    pub(in crate::runtime) fn same_carrier(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.authority.inner, &other.authority.inner)
    }

    pub(in crate::runtime) fn current(&self) -> Result<Self, ServerCarrierPathStructuralEnd> {
        self.authority.structural_cursor()
    }

    /// Enable before rereading the durable epoch, including the first poll.
    /// The result is an observation, never an eligibility or output permit.
    pub(in crate::runtime) fn changed(
        &self,
    ) -> impl Future<Output = Result<Self, ServerCarrierPathStructuralEnd>> + Send + 'static {
        let observed = self.clone();
        async move {
            let changed = {
                let state = observed
                    .authority
                    .inner
                    .lock()
                    .expect("server carrier apply-authority lock");
                state
                    .structural_changed
                    .as_ref()
                    .expect("structural cursor initialized notification")
                    .clone()
            };
            loop {
                let notified = changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let current = observed.current()?;
                if current != observed {
                    return Ok(current);
                }
                notified.await;
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerSessionManagementSnapshot {
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) reference_count: u32,
}

#[derive(Debug)]
pub(in crate::runtime) struct ServerStreamManagementSnapshot {
    #[cfg(test)]
    pub(in crate::runtime) active_streams: usize,
    pub(in crate::runtime) paths: Vec<ServerCarrierPathStatusSnapshot>,
    pub(in crate::runtime) sessions: Vec<ServerSessionManagementSnapshot>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct ServerCarrierPathIdentity {
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) underlay: UnderlayProtocol,
    pub(in crate::runtime) path_id: PathId,
    pub(in crate::runtime) path_instance_id: CarrierPathInstanceId,
}

/// Endpoint-local properties bound to one accepted carrier instance.
/// These values never cross the wire and are not derived from peer `PathId`.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerLocalPathProperties {
    pub(in crate::runtime) config_ordinal: usize,
    pub(in crate::runtime) policy: PathPolicy,
    /// Immutable endpoint-local rate prior for this accepted carrier.
    pub(in crate::runtime) startup_rate_prior: RateHint,
    pub(in crate::runtime) initial_metrics: Option<PathMetrics>,
}

impl Default for ServerLocalPathProperties {
    fn default() -> Self {
        Self {
            config_ordinal: 0,
            policy: PathPolicy::default(),
            startup_rate_prior: RateHint::Unknown,
            initial_metrics: None,
        }
    }
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerCarrierPathRegistration {
    inner: Arc<ServerCarrierPathRegistrationInner>,
}

/// Non-owning exact-carrier state publication for authenticated I/O observers.
///
/// Decode tasks may publish a peer's ordered drain intent before bounded actor
/// delivery without extending the carrier registration lifetime themselves.
#[derive(Clone)]
pub(in crate::runtime) struct ServerCarrierPathStateHandle {
    inner: Weak<ServerCarrierPathRegistrationInner>,
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerCarrierPeer {
    observe: Arc<dyn Fn() -> SocketAddr + Send + Sync>,
}

impl ServerCarrierPeer {
    pub(in crate::runtime) fn fixed(peer: SocketAddr) -> Self {
        Self {
            observe: Arc::new(move || peer),
        }
    }

    pub(in crate::runtime) fn observed(
        observe: impl Fn() -> SocketAddr + Send + Sync + 'static,
    ) -> Self {
        Self {
            observe: Arc::new(observe),
        }
    }

    fn current(&self) -> SocketAddr {
        (self.observe)()
    }
}

impl std::fmt::Debug for ServerCarrierPeer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("ServerCarrierPeer")
            .field(&self.current())
            .finish()
    }
}

/// Authenticated opening-carrier identity used for endpoint-local diagnostics.
/// `peer` is the transport endpoint observed by this server, not an end-client
/// address forwarded by the MPP peer and never routing source evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct ServerMppIngress {
    session_id: SessionId,
    peer: SocketAddr,
    underlay: UnderlayProtocol,
    configured_path: Option<Arc<str>>,
    path_id: PathId,
    path_instance_id: CarrierPathInstanceId,
}

/// Lightweight observational authority detached from carrier-registration
/// lifetime. Persistent QUIC datagram streams retain this to snapshot the
/// current migrated peer at each logical flow open without keeping a retired
/// carrier registered merely for diagnostics.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ServerMppIngressObserver {
    session_id: SessionId,
    peer: ServerCarrierPeer,
    underlay: UnderlayProtocol,
    configured_path: Option<Arc<str>>,
    path_id: PathId,
    path_instance_id: CarrierPathInstanceId,
}

impl ServerMppIngressObserver {
    pub(in crate::runtime) fn snapshot(&self) -> ServerMppIngress {
        ServerMppIngress {
            session_id: self.session_id,
            peer: self.peer.current(),
            underlay: self.underlay,
            configured_path: self.configured_path.clone(),
            path_id: self.path_id,
            path_instance_id: self.path_instance_id,
        }
    }
}

impl ServerMppIngress {
    #[cfg(test)]
    pub(in crate::runtime) fn for_test(
        session_id: SessionId,
        peer: SocketAddr,
        underlay: UnderlayProtocol,
        configured_path: Option<&str>,
        path_id: PathId,
        path_instance_id: CarrierPathInstanceId,
    ) -> Self {
        Self {
            session_id,
            peer,
            underlay,
            configured_path: configured_path.map(Arc::from),
            path_id,
            path_instance_id,
        }
    }

    pub(in crate::runtime) fn session_id(&self) -> SessionId {
        self.session_id
    }

    pub(in crate::runtime) fn peer(&self) -> SocketAddr {
        self.peer
    }

    pub(in crate::runtime) fn underlay(&self) -> UnderlayProtocol {
        self.underlay
    }

    pub(in crate::runtime) fn configured_path(&self) -> Option<&str> {
        self.configured_path.as_deref()
    }

    pub(in crate::runtime) fn path_id(&self) -> PathId {
        self.path_id
    }

    pub(in crate::runtime) fn path_instance_id(&self) -> CarrierPathInstanceId {
        self.path_instance_id
    }
}

/// Completion authority for one exact carrier's ordered attachment retirement.
#[derive(Clone)]
pub(in crate::runtime) struct ServerCarrierPathRetirement {
    completed: watch::Receiver<bool>,
}

impl ServerCarrierPathRetirement {
    pub(in crate::runtime) fn pending(completed: watch::Receiver<bool>) -> Self {
        Self { completed }
    }

    pub(in crate::runtime) fn complete() -> Self {
        let (_completion, completed) = watch::channel(true);
        Self { completed }
    }

    pub(in crate::runtime) async fn wait(mut self) {
        while !*self.completed.borrow_and_update() {
            if self.completed.changed().await.is_err() {
                break;
            }
        }
    }
}

struct ServerCarrierPathRegistrationInner {
    backend: Arc<dyn ServerStreamPortBackend>,
    owner_token: usize,
    identity: ServerCarrierPathIdentity,
    configured_slot: ConfiguredMemberSlot,
    local: ServerLocalPathProperties,
    principal_permit: PrincipalPermit,
    observed_ingress: Option<ServerCarrierObservedIngress>,
    session_retirement: ServerSessionRetirement,
    apply_authority: ServerCarrierPathApplyAuthority,
    validation: Arc<AtomicBool>,
    retirement: ServerCarrierPathRetirement,
}

#[derive(Debug, Clone)]
struct ServerCarrierObservedIngress {
    peer: ServerCarrierPeer,
    configured_path: Option<Arc<str>>,
}

/// Validation authority detached from carrier-registration lifetime.
#[derive(Clone)]
pub(in crate::runtime) struct ServerPathValidation {
    path_id: PathId,
    validated: Arc<AtomicBool>,
}

impl ServerPathValidation {
    pub(in crate::runtime) fn challenge(&self, mux_limits: MuxLimits) -> Option<Frame> {
        if self.validated.load(Ordering::Acquire) {
            return None;
        }
        let (_, frame) = allocated_path_proof_data_frame(self.path_id, mux_limits)?;
        Some(frame)
    }
}

impl ServerCarrierPathRegistration {
    pub(in crate::runtime) fn bind_peer_timing(
        &self,
        timing: Arc<super::peer_round_trip::PeerRoundTrip>,
    ) {
        self.inner
            .backend
            .bind_peer_timing(self.inner.identity, timing);
    }

    /// Called only after readiness bytes have been accepted and flushed.
    pub(in crate::runtime) fn publish_ready(
        &self,
        local: Option<SocketAddr>,
        validated_peer: Option<(u64, SocketAddr)>,
    ) {
        if !self.inner.backend.webhook_enabled() {
            return;
        }
        let (revision, peer) = match validated_peer {
            Some((revision, peer)) => (revision, Some(peer)),
            None => (
                0,
                self.inner
                    .observed_ingress
                    .as_ref()
                    .map(|observed| observed.peer.current()),
            ),
        };
        self.inner
            .backend
            .carrier_ready(self.inner.identity, local, peer, revision);
    }
    pub(in crate::runtime) fn publish_peer_address(&self, peer: SocketAddr, revision: u64) {
        self.inner
            .backend
            .carrier_peer_address(self.inner.identity, peer, revision);
    }
    pub(in crate::runtime) fn retirement_reason(&self, reason: &'static str) {
        self.inner
            .backend
            .carrier_retirement_reason(self.inner.identity, reason);
    }

    pub(in crate::runtime) fn path_instance_id(&self) -> CarrierPathInstanceId {
        self.inner.identity.path_instance_id
    }

    pub(in crate::runtime) fn session_id(&self) -> SessionId {
        self.inner.identity.session_id
    }

    pub(in crate::runtime) fn underlay(&self) -> UnderlayProtocol {
        self.inner.identity.underlay
    }

    pub(in crate::runtime) fn path_id(&self) -> PathId {
        self.inner.identity.path_id
    }

    /// Peer-authenticated configured member identity. Unlike `PathId` and the
    /// physical instance, this survives planned carrier replacement.
    pub(in crate::runtime) fn configured_slot(&self) -> ConfiguredMemberSlot {
        self.inner.configured_slot
    }

    pub(in crate::runtime) fn local_policy(&self) -> PathPolicy {
        self.inner.local.policy
    }

    pub(in crate::runtime) fn local_config_ordinal(&self) -> usize {
        self.inner.local.config_ordinal
    }

    pub(in crate::runtime) fn initial_metrics(&self) -> Option<PathMetrics> {
        self.inner.local.initial_metrics
    }

    pub(in crate::runtime) fn startup_rate_prior(&self) -> RateHint {
        self.inner.local.startup_rate_prior
    }

    pub(in crate::runtime) fn principal_permit(&self) -> &PrincipalPermit {
        &self.inner.principal_permit
    }

    pub(in crate::runtime) fn mpp_ingress(&self) -> Option<ServerMppIngress> {
        self.mpp_ingress_observer()
            .map(|observer| observer.snapshot())
    }

    pub(in crate::runtime) fn mpp_ingress_observer(&self) -> Option<ServerMppIngressObserver> {
        let observed = self.inner.observed_ingress.as_ref()?;
        Some(ServerMppIngressObserver {
            session_id: self.session_id(),
            peer: observed.peer.clone(),
            underlay: self.underlay(),
            configured_path: observed.configured_path.clone(),
            path_id: self.path_id(),
            path_instance_id: self.path_instance_id(),
        })
    }

    pub(in crate::runtime) fn session_retirement(&self) -> ServerSessionRetirement {
        self.inner.session_retirement.clone()
    }

    pub(in crate::runtime) fn apply_authority(&self) -> ServerCarrierPathApplyAuthority {
        self.inner.apply_authority.clone()
    }

    /// Returns a fresh challenge until this carrier instance is validated.
    #[cfg(test)]
    pub(in crate::runtime) fn path_validation_challenge(
        &self,
        mux_limits: MuxLimits,
    ) -> Option<Frame> {
        self.path_validation().challenge(mux_limits)
    }

    pub(in crate::runtime) fn path_validation(&self) -> ServerPathValidation {
        ServerPathValidation {
            path_id: self.path_id(),
            validated: self.inner.validation.clone(),
        }
    }

    fn mark_path_validated(&self) {
        self.inner.validation.store(true, Ordering::Release);
    }

    pub(in crate::runtime) fn set_state(&self, state: PeerPathState) {
        self.inner
            .backend
            .set_carrier_path_state(self.inner.identity, state);
    }

    pub(in crate::runtime) fn state_handle(&self) -> ServerCarrierPathStateHandle {
        ServerCarrierPathStateHandle {
            inner: Arc::downgrade(&self.inner),
        }
    }

    pub(in crate::runtime) fn begin_retirement(&self) -> ServerCarrierPathRetirement {
        let _ = self.inner.backend.retire_carrier_path(self.inner.identity);
        self.inner.retirement.clone()
    }

    fn belongs_to(&self, port: &ServerStreamPort) -> bool {
        self.inner.owner_token == port.owner_token
    }
}

impl ServerCarrierPathStateHandle {
    pub(in crate::runtime) fn set_state(&self, state: PeerPathState) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        inner.backend.set_carrier_path_state(inner.identity, state);
    }
}

impl std::fmt::Debug for ServerCarrierPathRegistration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerCarrierPathRegistration")
            .field("session_id", &self.session_id())
            .field("underlay", &self.underlay())
            .field("path_id", &self.path_id())
            .field("configured_slot", &self.configured_slot())
            .field("path_instance_id", &self.path_instance_id())
            .field("local_config_ordinal", &self.local_config_ordinal())
            .finish()
    }
}

impl Drop for ServerCarrierPathRegistrationInner {
    fn drop(&mut self) {
        let _ = self.backend.retire_carrier_path(self.identity);
    }
}

pub(in crate::runtime) struct ServerStreamPathAttachment {
    pub(in crate::runtime) path_registration: ServerCarrierPathRegistration,
    pub(in crate::runtime) commands: ReliablePathCommandSender,
    pub(in crate::runtime) max_frame_payload_bytes: usize,
}

/// Carrier request to create or join one server-side product stream.
pub(in crate::runtime) struct ServerStreamOpenRequest {
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) stream_id: StreamId,
    pub(in crate::runtime) target: TargetAddr,
    pub(in crate::runtime) initial_demand: StreamDemandHint,
    pub(in crate::runtime) return_plan: StreamReturnPlan,
    pub(in crate::runtime) attachment: ServerStreamPathAttachment,
    pub(in crate::runtime) mux_limits: MuxLimits,
}

/// One ordered reply owned by the actor currently handling OPEN.
/// Its zero grant and optional challenge precede its next command,
/// even on a carrier with no ordinary feedback slots left.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub(in crate::runtime) struct ServerStreamAdmission {
    pub(in crate::runtime) stream_id: StreamId,
    pub(in crate::runtime) challenge: Option<Frame>,
}

impl ServerStreamAdmission {
    pub(in crate::runtime) fn into_frames(self) -> (Frame, Option<Frame>) {
        (
            Frame::StreamMaxData {
                stream_id: self.stream_id,
                max_offset: crate::model::capacity::RELIABLE_STREAM_ATTACHMENT_ACCEPT_MAX_OFFSET,
            },
            self.challenge,
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub(in crate::runtime) enum ServerStreamOpenOutcome {
    New(TrafficClass, ServerStreamAdmission),
    Existing(TrafficClass, ServerStreamAdmission),
    DuplicateLiveIgnored,
    Terminal(ResetReason),
    Rejected,
    Dropped,
}

/// Policy result for one logical Product target.
///
/// Unlike a runtime or protocol error, rejection and silent drop are scoped
/// to the requested flow and must never fail its shared carrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerTargetAdmission {
    Allow,
    Reject,
    Drop,
}

pub(in crate::runtime) use super::input::CarrierInputRoute as ServerStreamFrameRoute;

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) enum ServerNewStreamPolicy {
    Submit,
    Reject,
}

/// Closure of one captured Product input; does not retain its receiver.
pub(in crate::runtime) type ServerStreamInputClosed =
    Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

type ServerStreamPortFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, RuntimeError>> + Send + 'a>>;

/// Product-stream service implemented above the carrier layer.
///
/// TCP and QUIC keep distinct I/O and proof mechanics; this neutral port only
/// transports carrier identity, lifecycle, frames, and validated evidence.
pub(in crate::runtime) trait ServerStreamPortBackend: Send + Sync {
    fn owner_token(&self) -> usize;

    fn attach_webhook_publisher(
        &self,
        _publisher: crate::runtime::webhook::EventPublisher,
        _inbound: String,
        _paths: Arc<Vec<String>>,
    ) {
    }
    fn webhook_enabled(&self) -> bool {
        false
    }
    fn webhook_addresses_interested(&self) -> bool {
        false
    }
    fn carrier_ready(
        &self,
        _identity: ServerCarrierPathIdentity,
        _local: Option<SocketAddr>,
        _peer: Option<SocketAddr>,
        _revision: u64,
    ) {
    }
    fn carrier_peer_address(
        &self,
        _identity: ServerCarrierPathIdentity,
        _peer: SocketAddr,
        _revision: u64,
    ) {
    }
    fn carrier_retirement_reason(
        &self,
        _identity: ServerCarrierPathIdentity,
        _reason: &'static str,
    ) {
    }

    // This port is the ownership handoff for one authenticated carrier; keeping
    // the fields explicit avoids a second, partially initialized identity type.
    #[allow(clippy::too_many_arguments)]
    fn activate_carrier_path(
        &self,
        identity: ServerCarrierPathIdentity,
        configured_slot: ConfiguredMemberSlot,
        local: ServerLocalPathProperties,
        initial_peer_usage: Option<PathUsage>,
        native_capacity_epoch: u64,
        apply_authority: ServerCarrierPathApplyAuthority,
        principal_permit: PrincipalPermit,
        retirement_completion: watch::Sender<bool>,
    ) -> Result<ServerSessionRetirement, RuntimeError>;

    fn retire_carrier_path(
        &self,
        identity: ServerCarrierPathIdentity,
    ) -> ServerCarrierPathRetirement;

    fn session_retirement(
        &self,
        session_id: SessionId,
    ) -> Result<ServerSessionRetirement, RuntimeError>;

    fn session_execution_domain(
        &self,
        session_id: SessionId,
    ) -> Result<quinn::ExecutionDomain, RuntimeError>;

    fn retire_session(&self, session_id: SessionId, reason: CloseReason) -> CloseReason;

    fn set_carrier_path_state(&self, identity: ServerCarrierPathIdentity, state: PeerPathState);

    fn register_realtime_flow(
        &self,
        session_id: SessionId,
    ) -> Result<ServerRealtimeFlowLease, RuntimeError>;

    fn open_or_attach<'a>(
        &'a self,
        request: ServerStreamOpenRequest,
        new_stream_policy: ServerNewStreamPolicy,
        opening_ingress: Option<ServerMppIngress>,
    ) -> ServerStreamPortFuture<'a, ServerStreamOpenOutcome>;

    fn route_frame<'a>(
        &'a self,
        identity: ServerCarrierPathIdentity,
        stream_id: StreamId,
        frame: Frame,
    ) -> ServerStreamPortFuture<'a, ()>;

    fn try_route_frame(
        &self,
        identity: ServerCarrierPathIdentity,
        stream_id: StreamId,
        frame: Frame,
    ) -> Result<ServerStreamFrameRoute, RuntimeError>;

    /// Capture the current logical input's closure, without owning its receiver.
    /// A missing input returns None; an existing closed input resolves at once.
    fn input_closed(
        &self,
        identity: ServerCarrierPathIdentity,
        stream_id: StreamId,
    ) -> Option<ServerStreamInputClosed>;

    fn detach_path(
        &self,
        identity: ServerCarrierPathIdentity,
        stream_id: StreamId,
    ) -> Result<(), RuntimeError>;

    fn record_peer_path_metrics(&self, identity: ServerCarrierPathIdentity, metrics: PathMetrics);

    fn record_native_delivery(
        &self,
        identity: ServerCarrierPathIdentity,
        sample: Option<crate::protocol::NativeDeliverySnapshot>,
    );

    fn record_peer_path_usage(
        &self,
        identity: ServerCarrierPathIdentity,
        sequence: u64,
        usage: PathUsage,
    );

    fn record_local_path_metrics(
        &self,
        identity: ServerCarrierPathIdentity,
        metrics: PathMetrics,
        native_drain_observed: bool,
        native_capacity_epoch: Option<u64>,
        native_window_sample: Option<CarrierNativeWindowSample>,
        delivery_rate_sample: Option<CarrierDeliveryRateSample>,
    );

    fn stage_native_scheduling_shape(
        &self,
        identity: ServerCarrierPathIdentity,
        shape: NativeCarrierSchedulingShapeSnapshot,
    ) -> bool;

    fn fanout_native_scheduling_shape(
        &self,
        identity: ServerCarrierPathIdentity,
        shape: NativeCarrierSchedulingShapeSnapshot,
    );

    fn bind_peer_timing(
        &self,
        identity: ServerCarrierPathIdentity,
        timing: Arc<super::peer_round_trip::PeerRoundTrip>,
    );

    fn record_path_proof_success(
        &self,
        identity: ServerCarrierPathIdentity,
        observation: PathProofObservation,
    );

    fn peer_status_snapshot(&self, session_id: SessionId) -> Vec<PeerPathStatus>;

    fn carrier_path_statuses(
        &self,
        identities: &[ServerCarrierPathIdentity],
    ) -> Vec<Option<ServerCarrierPathStatusSnapshot>>;

    fn management_snapshot(&self) -> ServerStreamManagementSnapshot;
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerStreamPort {
    backend: Arc<dyn ServerStreamPortBackend>,
    owner_token: usize,
    target_admission: Option<Arc<ServerStreamTargetAdmission>>,
}

pub(in crate::runtime) type ServerStreamTargetAdmission = dyn Fn(
        &PrincipalPermit,
        &ServerMppIngress,
        &TargetAddr,
    ) -> Result<ServerTargetAdmission, RuntimeError>
    + Send
    + Sync;

impl std::fmt::Debug for ServerStreamPort {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServerStreamPort")
            .finish_non_exhaustive()
    }
}

impl ServerStreamPort {
    pub(in crate::runtime) fn webhook_enabled(&self) -> bool {
        self.backend.webhook_enabled()
    }
    pub(in crate::runtime) fn attach_webhook_publisher(
        &self,
        publisher: crate::runtime::webhook::EventPublisher,
        inbound: String,
        paths: Arc<Vec<String>>,
    ) {
        self.backend
            .attach_webhook_publisher(publisher, inbound, paths);
    }
    pub(in crate::runtime) fn webhook_addresses_interested(&self) -> bool {
        self.backend.webhook_addresses_interested()
    }

    pub(in crate::runtime) fn new(backend: Arc<dyn ServerStreamPortBackend>) -> Self {
        let owner_token = backend.owner_token();
        Self {
            backend,
            owner_token,
            target_admission: None,
        }
    }

    /// Installs composition-owned target policy without exposing it to carriers.
    pub(in crate::runtime) fn with_target_admission(
        mut self,
        target_admission: Arc<ServerStreamTargetAdmission>,
    ) -> Self {
        self.target_admission = Some(target_admission);
        self
    }

    fn validate_target_with_ingress(
        &self,
        path_registration: &ServerCarrierPathRegistration,
        target: &TargetAddr,
        opening_ingress: Option<&ServerMppIngress>,
    ) -> Result<ServerTargetAdmission, RuntimeError> {
        if !path_registration.belongs_to(self) {
            return Err(RuntimeError::Protocol(
                "reliable path registration does not match stream service",
            ));
        }
        let Some(target_admission) = &self.target_admission else {
            return Ok(ServerTargetAdmission::Allow);
        };
        let ingress = opening_ingress.ok_or(RuntimeError::Protocol(
            "authenticated MPP carrier is missing its observed peer",
        ))?;
        (target_admission)(path_registration.principal_permit(), ingress, target)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn register_carrier_path(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        local: ServerLocalPathProperties,
        principal_permit: PrincipalPermit,
    ) -> Result<ServerCarrierPathRegistration, RuntimeError> {
        self.register_carrier_path_with_observed_ingress(
            session_id,
            underlay,
            path_id,
            ConfiguredMemberSlot(path_id.0),
            local,
            None,
            0,
            principal_permit,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn register_carrier_path_with_observed_peer_and_authority(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        configured_slot: ConfiguredMemberSlot,
        local: ServerLocalPathProperties,
        peer_usage: PathUsage,
        native_capacity_epoch: u64,
        principal_permit: PrincipalPermit,
        peer: ServerCarrierPeer,
        configured_path: Option<Arc<str>>,
    ) -> Result<ServerCarrierPathRegistration, RuntimeError> {
        self.register_carrier_path_with_observed_ingress(
            session_id,
            underlay,
            path_id,
            configured_slot,
            local,
            Some(peer_usage),
            native_capacity_epoch,
            principal_permit,
            Some(ServerCarrierObservedIngress {
                peer,
                configured_path,
            }),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn register_carrier_path_with_observed_peer(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        local: ServerLocalPathProperties,
        principal_permit: PrincipalPermit,
        peer: ServerCarrierPeer,
        configured_path: Option<Arc<str>>,
    ) -> Result<ServerCarrierPathRegistration, RuntimeError> {
        self.register_carrier_path_with_observed_ingress(
            session_id,
            underlay,
            path_id,
            ConfiguredMemberSlot(path_id.0),
            local,
            None,
            0,
            principal_permit,
            Some(ServerCarrierObservedIngress {
                peer,
                configured_path,
            }),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_carrier_path_with_observed_ingress(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        configured_slot: ConfiguredMemberSlot,
        local: ServerLocalPathProperties,
        initial_peer_usage: Option<PathUsage>,
        native_capacity_epoch: u64,
        principal_permit: PrincipalPermit,
        observed_ingress: Option<ServerCarrierObservedIngress>,
    ) -> Result<ServerCarrierPathRegistration, RuntimeError> {
        let identity = ServerCarrierPathIdentity {
            session_id,
            underlay,
            path_id,
            path_instance_id: try_next_carrier_path_instance_id()
                .ok_or(RuntimeError::ExactIdentityExhausted)?,
        };
        let (retirement_completion, retirement) = watch::channel(false);
        let apply_authority = ServerCarrierPathApplyAuthority::new();
        let session_retirement = self.backend.activate_carrier_path(
            identity,
            configured_slot,
            local,
            initial_peer_usage,
            native_capacity_epoch,
            apply_authority.clone(),
            principal_permit.clone(),
            retirement_completion,
        )?;
        Ok(ServerCarrierPathRegistration {
            inner: Arc::new(ServerCarrierPathRegistrationInner {
                backend: self.backend.clone(),
                owner_token: self.owner_token,
                identity,
                configured_slot,
                local,
                principal_permit,
                observed_ingress,
                session_retirement,
                apply_authority,
                validation: Arc::new(AtomicBool::new(false)),
                retirement: ServerCarrierPathRetirement::pending(retirement),
            }),
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn register_test_carrier_path(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        local: ServerLocalPathProperties,
    ) -> ServerCarrierPathRegistration {
        self.register_carrier_path_with_observed_peer(
            session_id,
            underlay,
            path_id,
            local,
            PrincipalPermit::for_test("test-peer"),
            ServerCarrierPeer::fixed(
                "203.0.113.7:51000"
                    .parse()
                    .expect("authenticated test carrier peer"),
            ),
            None,
        )
        .expect("register test carrier path")
    }

    #[cfg(test)]
    pub(in crate::runtime) fn register_test_carrier_path_with_configured_slot(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        configured_slot: ConfiguredMemberSlot,
        local: ServerLocalPathProperties,
    ) -> ServerCarrierPathRegistration {
        self.register_carrier_path_with_observed_peer_and_authority(
            session_id,
            underlay,
            path_id,
            configured_slot,
            local,
            PathUsage::Available,
            0,
            PrincipalPermit::for_test("test-peer"),
            ServerCarrierPeer::fixed(
                "203.0.113.7:51000"
                    .parse()
                    .expect("authenticated test carrier peer"),
            ),
            None,
        )
        .expect("register test carrier path with configured slot")
    }

    pub(in crate::runtime) fn register_realtime_flow(
        &self,
        session_id: SessionId,
    ) -> Result<ServerRealtimeFlowLease, RuntimeError> {
        self.backend.register_realtime_flow(session_id)
    }

    pub(in crate::runtime) fn session_retirement(
        &self,
        session_id: SessionId,
    ) -> Result<ServerSessionRetirement, RuntimeError> {
        self.backend.session_retirement(session_id)
    }

    pub(in crate::runtime) fn session_execution_domain(
        &self,
        session_id: SessionId,
    ) -> Result<quinn::ExecutionDomain, RuntimeError> {
        self.backend.session_execution_domain(session_id)
    }

    pub(in crate::runtime) fn retire_session(
        &self,
        session_id: SessionId,
        reason: CloseReason,
    ) -> CloseReason {
        self.backend.retire_session(session_id, reason)
    }

    pub(in crate::runtime) async fn open_or_attach(
        &self,
        request: ServerStreamOpenRequest,
    ) -> Result<ServerStreamOpenOutcome, RuntimeError> {
        self.open_with_policy(request, ServerNewStreamPolicy::Submit)
            .await
    }

    pub(in crate::runtime) async fn attach_existing(
        &self,
        request: ServerStreamOpenRequest,
    ) -> Result<ServerStreamOpenOutcome, RuntimeError> {
        self.open_with_policy(request, ServerNewStreamPolicy::Reject)
            .await
    }

    async fn open_with_policy(
        &self,
        request: ServerStreamOpenRequest,
        new_stream_policy: ServerNewStreamPolicy,
    ) -> Result<ServerStreamOpenOutcome, RuntimeError> {
        if !request.attachment.path_registration.belongs_to(self)
            || request.attachment.path_registration.session_id() != request.session_id
        {
            return Err(RuntimeError::Protocol(
                "reliable path registration does not match stream service or session",
            ));
        }
        // The observed QUIC peer can migrate. Snapshot once at logical OPEN so
        // preflight policy, debug logs, and accepted-flow telemetry all use
        // one causal opening identity rather than separate observer reads.
        let opening_ingress = request.attachment.path_registration.mpp_ingress();
        match self.validate_target_with_ingress(
            &request.attachment.path_registration,
            &request.target,
            opening_ingress.as_ref(),
        )? {
            ServerTargetAdmission::Allow => {}
            ServerTargetAdmission::Reject => return Ok(ServerStreamOpenOutcome::Rejected),
            ServerTargetAdmission::Drop => return Ok(ServerStreamOpenOutcome::Dropped),
        }
        self.backend
            .open_or_attach(request, new_stream_policy, opening_ingress)
            .await
    }

    pub(in crate::runtime) async fn route_frame(
        &self,
        path_registration: &ServerCarrierPathRegistration,
        stream_id: StreamId,
        frame: Frame,
    ) -> Result<(), RuntimeError> {
        if !path_registration.belongs_to(self) {
            return Err(RuntimeError::Protocol(
                "reliable path registration does not match stream service",
            ));
        }
        self.backend
            .route_frame(path_registration.inner.identity, stream_id, frame)
            .await
    }

    pub(in crate::runtime) fn try_route_frame(
        &self,
        path_registration: &ServerCarrierPathRegistration,
        stream_id: StreamId,
        frame: Frame,
    ) -> Result<ServerStreamFrameRoute, RuntimeError> {
        if !path_registration.belongs_to(self) {
            return Err(RuntimeError::Protocol(
                "reliable path registration does not match stream service",
            ));
        }
        self.backend
            .try_route_frame(path_registration.inner.identity, stream_id, frame)
    }

    /// Capture the exact current Product input lifetime before output detach.
    ///
    /// The owned future observes that original receiver even if the registry
    /// later changes. It does not retain Product or response-output ownership,
    /// and introduces no independent lifetime or timeout.
    pub(in crate::runtime) fn input_closed(
        &self,
        path_registration: &ServerCarrierPathRegistration,
        stream_id: StreamId,
    ) -> Result<Option<ServerStreamInputClosed>, RuntimeError> {
        if !path_registration.belongs_to(self) {
            return Err(RuntimeError::Protocol(
                "reliable path registration does not match stream service",
            ));
        }
        Ok(self
            .backend
            .input_closed(path_registration.inner.identity, stream_id))
    }

    pub(in crate::runtime) fn detach_path(
        &self,
        path_registration: &ServerCarrierPathRegistration,
        stream_id: StreamId,
    ) -> Result<(), RuntimeError> {
        if !path_registration.belongs_to(self) {
            return Err(RuntimeError::Protocol(
                "reliable path registration does not match stream service",
            ));
        }
        self.backend
            .detach_path(path_registration.inner.identity, stream_id)
    }

    pub(in crate::runtime) fn record_peer_path_metrics(
        &self,
        registration: &ServerCarrierPathRegistration,
        metrics: PathMetrics,
    ) {
        if registration.belongs_to(self) {
            self.backend
                .record_peer_path_metrics(registration.inner.identity, metrics);
        }
    }

    /// O(1) diagnostic update; never fans out to Product scheduling owners.
    pub(in crate::runtime) fn record_native_delivery(
        &self,
        registration: &ServerCarrierPathRegistration,
        sample: Option<crate::protocol::NativeDeliverySnapshot>,
    ) {
        if registration.belongs_to(self) {
            self.backend
                .record_native_delivery(registration.inner.identity, sample);
        }
    }

    pub(in crate::runtime) fn record_peer_path_usage(
        &self,
        registration: &ServerCarrierPathRegistration,
        sequence: u64,
        usage: PathUsage,
    ) {
        if registration.belongs_to(self) {
            self.backend
                .record_peer_path_usage(registration.inner.identity, sequence, usage);
        }
    }

    pub(in crate::runtime) fn record_local_path_metrics(
        &self,
        registration: &ServerCarrierPathRegistration,
        metrics: PathMetrics,
        native_drain_observed: bool,
    ) {
        self.record_local_path_metrics_with_delivery_rate_sample(
            registration,
            metrics,
            native_drain_observed,
            None,
        );
    }

    pub(in crate::runtime) fn record_local_path_metrics_with_delivery_rate_sample(
        &self,
        registration: &ServerCarrierPathRegistration,
        metrics: PathMetrics,
        native_drain_observed: bool,
        delivery_rate_sample: Option<CarrierDeliveryRateSample>,
    ) {
        self.record_local_path_metrics_with_native_epoch(
            registration,
            metrics,
            native_drain_observed,
            None,
            delivery_rate_sample,
        );
    }

    pub(in crate::runtime) fn record_local_path_metrics_with_native_epoch(
        &self,
        registration: &ServerCarrierPathRegistration,
        metrics: PathMetrics,
        native_drain_observed: bool,
        native_capacity_epoch: Option<u64>,
        delivery_rate_sample: Option<CarrierDeliveryRateSample>,
    ) {
        let native_window_sample =
            CarrierNativeWindowSample::from_path_metrics_at(metrics, std::time::Instant::now());
        self.record_local_path_metrics_with_native_evidence(
            registration,
            metrics,
            native_drain_observed,
            native_capacity_epoch,
            native_window_sample,
            delivery_rate_sample,
        );
    }

    pub(in crate::runtime) fn record_local_path_metrics_with_native_evidence(
        &self,
        registration: &ServerCarrierPathRegistration,
        metrics: PathMetrics,
        native_drain_observed: bool,
        native_capacity_epoch: Option<u64>,
        native_window_sample: Option<CarrierNativeWindowSample>,
        delivery_rate_sample: Option<CarrierDeliveryRateSample>,
    ) {
        if registration.belongs_to(self) {
            self.backend.record_local_path_metrics(
                registration.inner.identity,
                metrics,
                native_drain_observed,
                native_capacity_epoch,
                native_window_sample,
                delivery_rate_sample,
            );
        }
    }

    pub(in crate::runtime) fn stage_native_scheduling_shape(
        &self,
        registration: &ServerCarrierPathRegistration,
        shape: NativeCarrierSchedulingShapeSnapshot,
    ) -> bool {
        if registration.belongs_to(self) {
            self.backend
                .stage_native_scheduling_shape(registration.inner.identity, shape)
        } else {
            false
        }
    }

    pub(in crate::runtime) fn fanout_native_scheduling_shape(
        &self,
        registration: &ServerCarrierPathRegistration,
        shape: NativeCarrierSchedulingShapeSnapshot,
    ) {
        if registration.belongs_to(self) {
            self.backend
                .fanout_native_scheduling_shape(registration.inner.identity, shape);
        }
    }

    pub(in crate::runtime) fn record_path_proof_success(
        &self,
        registration: &ServerCarrierPathRegistration,
        observation: PathProofObservation,
    ) {
        if registration.belongs_to(self) {
            registration.mark_path_validated();
            self.backend
                .record_path_proof_success(registration.inner.identity, observation);
        }
    }

    pub(in crate::runtime) fn peer_status_snapshot(
        &self,
        session_id: SessionId,
    ) -> Vec<PeerPathStatus> {
        self.backend.peer_status_snapshot(session_id)
    }

    pub(in crate::runtime) fn carrier_path_statuses(
        &self,
        identities: &[ServerCarrierPathIdentity],
    ) -> Vec<Option<ServerCarrierPathStatusSnapshot>> {
        self.backend.carrier_path_statuses(identities)
    }

    pub(in crate::runtime) fn management_snapshot(&self) -> ServerStreamManagementSnapshot {
        self.backend.management_snapshot()
    }
}

/// Accepted client carrier state before product-stream ownership begins.
pub(in crate::runtime) struct OpenedReliableCarrierStream {
    // Drop this capability before commands/input can close their native actor.
    pub(in crate::runtime) retirement: Option<AcceptedReliableCarrierRetirement>,
    pub(in crate::runtime) terminal: Option<super::PendingStreamTerminal>,
    pub(in crate::runtime) terminal_owner: Option<super::ClientStreamTerminalOwner>,
    pub(in crate::runtime) stream_id: StreamId,
    pub(in crate::runtime) path_instance_id: CarrierPathInstanceId,
    pub(in crate::runtime) max_offset: u64,
    pub(in crate::runtime) lane: TrafficClass,
    pub(in crate::runtime) underlay: UnderlayProtocol,
    pub(in crate::runtime) max_frame_payload_bytes: usize,
    /// Non-evidentiary configured/startup prior retained when every measured
    /// attachment epoch has expired.
    pub(in crate::runtime) portable_startup: PathSnapshot,
    pub(in crate::runtime) startup: PathSnapshot,
    /// Native window captured with the attachment's carrier observation.
    /// Its lifetime is independent from the delivery-rate sample.
    pub(in crate::runtime) startup_native_window: Option<CarrierNativeWindowSample>,
    /// The observed and expiry instants belong to the carrier, not the
    /// task that happens to receive the completed open.
    pub(in crate::runtime) startup_rate_lifetime: Option<(std::time::Instant, std::time::Instant)>,
    pub(in crate::runtime) commands: ReliablePathCommandSender,
    pub(in crate::runtime) mux_limits: MuxLimits,
    pub(in crate::runtime) frames: mpsc::Receiver<Result<Frame, RuntimeError>>,
}

impl OpenedReliableCarrierStream {
    /// Carries ordered retirement across physical commit and raw result custody.
    pub(in crate::runtime) fn guard_retirement(mut self) -> Self {
        debug_assert!(self.retirement.is_none());
        self.retirement = Some(AcceptedReliableCarrierRetirement {
            commands: Some(self.commands.clone()),
            stream_id: self.stream_id,
        });
        self
    }

    /// Retires a peer-accepted client stream that lost exact carrier ownership
    /// before Product attachment commit.
    pub(in crate::runtime) fn retire_uncommitted(mut self) -> Result<(), RuntimeError> {
        match self.retirement.take() {
            Some(retirement) => retirement.retire(),
            None => self.commands.retire_accepted_stream(self.stream_id),
        }
    }
}

/// Linear cleanup ownership until the pending Product wrapper is installed.
/// This capability carries no logical terminal result or native read obligation.
pub(in crate::runtime) struct AcceptedReliableCarrierRetirement {
    commands: Option<ReliablePathCommandSender>,
    stream_id: StreamId,
}

impl AcceptedReliableCarrierRetirement {
    pub(in crate::runtime) fn disarm(mut self) {
        drop(self.commands.take());
    }

    fn retire(mut self) -> Result<(), RuntimeError> {
        self.commands
            .take()
            .expect("accepted retirement owns its command capability")
            .retire_accepted_stream(self.stream_id)
    }
}

impl Drop for AcceptedReliableCarrierRetirement {
    fn drop(&mut self) {
        if let Some(commands) = self.commands.take() {
            let _ = commands.retire_accepted_stream(self.stream_id);
        }
    }
}

#[cfg(test)]
mod session_retirement_tests {
    use super::*;

    #[tokio::test]
    async fn sticky_session_retirement_wins_even_when_readiness_is_immediately_ready() {
        let (_reason, retirement) = watch::channel(Some(CloseReason::PolicyRejected));
        let readiness_polled = Arc::new(AtomicBool::new(false));
        let observed = readiness_polled.clone();

        let result = fence_server_carrier_readiness(
            ServerSessionRetirement::pending(retirement),
            async move {
                observed.store(true, Ordering::Release);
                Ok::<(), RuntimeError>(())
            },
        )
        .await;

        assert!(matches!(
            result,
            Err(RuntimeError::RemoteClosed(CloseReason::PolicyRejected))
        ));
        assert!(
            !readiness_polled.load(Ordering::Acquire),
            "the biased terminal fence must win before readiness is polled",
        );
    }
}

#[cfg(test)]
mod datagram_admission_custody_tests {
    use super::*;

    #[tokio::test]
    async fn pending_admission_lease_covers_queue_active_and_unconsumed_completion() {
        let (requests, mut worker) = mpsc::channel(1);
        let slots = Arc::new(tokio::sync::Semaphore::new(1 + 1));
        let (commands, _commands_rx) = super::super::commands::reliable_path_command_channels(1);
        let owner =
            Arc::new(crate::runtime::stream::ServerReliableStreamRegistry::new(8)).path_port();
        let registration = owner
            .register_carrier_path_with_observed_peer_and_authority(
                SessionId(410),
                UnderlayProtocol::Tcp,
                PathId(1),
                ConfiguredMemberSlot(1),
                ServerLocalPathProperties::default(),
                PathUsage::Available,
                1,
                PrincipalPermit::for_test("datagram-custody-peer"),
                ServerCarrierPeer::fixed("203.0.113.7:51000".parse().unwrap()),
                None,
            )
            .unwrap();
        let retired = Arc::new(AtomicBool::new(false));
        let session = registration.session_retirement();
        let scope = ServerDatagramFlowAuthority::for_slot(
            &owner,
            SessionId(410),
            crate::protocol::DatagramFlowId(1),
            Arc::new(()),
            retired.clone(),
            session.clone(),
            owner.session_execution_domain(SessionId(410)).unwrap(),
        )
        .unwrap();
        let route_lifetime = ServerDatagramAttachmentLifetime::new();
        let route = owner
            .datagram_carrier_for_test(&registration, commands.clone())
            .bind_flow(&scope, &route_lifetime)
            .unwrap();
        let flow = AcceptedServerDatagramFlow::holding(
            crate::protocol::DatagramFlowId(1),
            requests,
            slots.clone(),
            MuxLimits::default().udp_payload_limit(),
            commands,
            route_lifetime,
            route,
            retired,
            session,
            (),
        );
        let request = |id| ServerDatagramRequest {
            datagram_id: crate::protocol::DatagramId(id),
            ttl_ms: 30_000,
            payload: Bytes::from_static(b"request"),
        };
        let first = flow.begin_send(request(0)).unwrap();
        let ServerDatagramWorkerMessage::Request {
            admission: first_done,
            request_lease: first_work,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("first request custody");
        };
        let second = flow.begin_send(request(1)).unwrap();
        let ServerDatagramWorkerMessage::Request {
            admission: second_done,
            request_lease: second_work,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("second request custody");
        };
        assert!(
            matches!(
                flow.begin_send(request(2)),
                Err(ServerDatagramSendOutcome::Full)
            ),
            "an empty mailbox does not erase two outstanding owners"
        );
        first_done
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(first_work);
        assert_eq!(
            slots.available_permits(),
            0,
            "unconsumed completed receipt retains its lease"
        );
        assert!(matches!(
            flow.begin_send(request(2)),
            Err(ServerDatagramSendOutcome::Full)
        ));
        assert_eq!(first.await.unwrap(), ServerDatagramSendOutcome::Accepted);
        assert_eq!(slots.available_permits(), 1);
        let third = flow.begin_send(request(2)).unwrap();
        drop(third);
        assert_eq!(
            slots.available_permits(),
            0,
            "caller cancellation cannot release queued work's lease"
        );
        drop(worker.recv().await.unwrap());
        assert_eq!(slots.available_permits(), 1);
        drop(second);
        assert!(second_done.is_closed());
        assert_eq!(
            slots.available_permits(),
            1,
            "active work still holds the remaining lease"
        );
        drop(second_done);
        drop(second_work);
        assert_eq!(slots.available_permits(), 2);
    }
}
