//! Bounded correlation for manually requested authenticated-peer diagnostics.
//!
//! Carrier actors retain writer ownership. This broker only selects a live
//! carrier, correlates one request per session, and caches the latest result.

use crate::model::path::CarrierPathInstanceId;
use crate::protocol::codec::{CodecLimits, peer_status_response_path_limit};
use crate::protocol::{Frame, PathId, PeerPathStatus, PeerStatusCode, SessionId, UnderlayProtocol};
use crate::runtime::path::peer_round_trip::PeerRoundTripObservation;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{mpsc, oneshot};

const PEER_STATUS_COMMAND_CAPACITY: usize = 1;
const PEER_STATUS_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const PEER_STATUS_INCOMING_MIN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct PeerStatusResult {
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) request_id: u64,
    pub(in crate::runtime) code: PeerStatusCode,
    pub(in crate::runtime) paths: Vec<PeerPathStatus>,
    /// Endpoint-local identities captured when this exact request was sent.
    /// The peer snapshot is causally downstream of that boundary; retaining
    /// the request snapshot prevents both in-flight carrier retirement from
    /// erasing an identity and later authenticated PathId reuse from
    /// relabeling the response.
    pub(in crate::runtime) local_paths:
        BTreeMap<(UnderlayProtocol, PathId), PeerStatusLocalPathSnapshot>,
    pub(in crate::runtime) received_at: SystemTime,
    /// The frozen observation's age is anchored here, not at each projection.
    pub(in crate::runtime) received_monotonic_at: Instant,
}

/// Endpoint-local metadata owned by one exact authenticated carrier
/// registration and frozen at peer-request dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct PeerStatusLocalPathSnapshot {
    pub(in crate::runtime) local_path_index: usize,
    pub(in crate::runtime) path_instance_id: Option<CarrierPathInstanceId>,
    pub(in crate::runtime) peer_round_trip: Option<PeerRoundTripObservation>,
    pub(in crate::runtime) active_port: Option<u16>,
    /// True when this mapping was already a retired carrier tombstone at the
    /// exact request-dispatch boundary. Retaining the port is useful for
    /// diagnosis, but it must not be presented as a current live port.
    pub(in crate::runtime) retired: bool,
}

impl PeerStatusResult {
    #[cfg(test)]
    pub(in crate::runtime) fn local_path_index(
        &self,
        underlay: UnderlayProtocol,
        path_id: PathId,
    ) -> Option<usize> {
        self.local_paths
            .get(&(underlay, path_id))
            .map(|path| path.local_path_index)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn local_active_port(
        &self,
        underlay: UnderlayProtocol,
        path_id: PathId,
    ) -> Option<u16> {
        self.local_paths
            .get(&(underlay, path_id))
            .and_then(|path| path.active_port)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn local_path_retired(
        &self,
        underlay: UnderlayProtocol,
        path_id: PathId,
    ) -> Option<bool> {
        self.local_paths
            .get(&(underlay, path_id))
            .map(|path| path.retired)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum PeerStatusRequestError {
    SessionUnavailable,
    RequestInProgress,
    NoAvailableCarrier,
    TimedOut,
}

impl std::fmt::Display for PeerStatusRequestError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::SessionUnavailable => "peer session is unavailable",
            Self::RequestInProgress => "peer status request is already in progress",
            Self::NoAvailableCarrier => "peer session has no available control carrier",
            Self::TimedOut => "peer status request timed out",
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for PeerStatusRequestError {}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct PeerStatusBroker {
    inner: Arc<PeerStatusBrokerInner>,
}

#[derive(Debug)]
struct PeerStatusBrokerInner {
    allow_all_incoming: bool,
    has_scoped_incoming: bool,
    request_timeout: Duration,
    state: Mutex<PeerStatusBrokerState>,
}

#[derive(Debug, Default)]
struct PeerStatusBrokerState {
    next_registration_id: u64,
    next_request_id: u64,
    sessions: HashMap<SessionId, PeerStatusSession>,
}

#[derive(Debug, Default)]
struct PeerStatusSession {
    allow_incoming: bool,
    carriers: BTreeMap<u64, mpsc::Sender<u64>>,
    // Endpoint-local correlation only. The peer returns opaque wire PathIds;
    // management may map them back to the local configured path that admitted
    // the authenticated carrier without putting names or endpoints on wire.
    local_path_assignments: BTreeMap<(UnderlayProtocol, PathId), LocalPathAssignment>,
    // Local teardown can precede the peer observing EOF. Retain that exact
    // authenticated identity until a complete OK peer snapshot proves the
    // peer no longer reports it; otherwise failure diagnostics lose the path
    // name at precisely the point where it is useful.
    retired_local_path_assignments: BTreeMap<(UnderlayProtocol, PathId), LocalPathAssignment>,
    preferred_registration: Option<u64>,
    last_attempted_registration: Option<u64>,
    last_incoming_response_at: Option<Instant>,
    pending: Option<PendingPeerStatusRequest>,
    latest: Option<PeerStatusResult>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LocalPathAssignment {
    local_path_index: usize,
    path_instance_id: Option<CarrierPathInstanceId>,
    registration_id: u64,
    active_port: Option<u16>,
}

#[derive(Debug)]
struct PendingPeerStatusRequest {
    request_id: u64,
    registration_id: u64,
    local_paths: BTreeMap<(UnderlayProtocol, PathId), PeerStatusLocalPathSnapshot>,
    response: oneshot::Sender<PeerStatusResult>,
}

pub(in crate::runtime) struct PeerStatusCarrier {
    broker: PeerStatusBroker,
    session_id: SessionId,
    registration_id: u64,
    local_path_identity: Option<(UnderlayProtocol, PathId)>,
    requests: mpsc::Receiver<u64>,
}

/// Generation-fenced metadata writer for an exact authenticated path.
/// A successor registration with the same wire identity makes this handle a
/// no-op instead of allowing stale migration completion to relabel it.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct PeerStatusPathMetadataHandle {
    broker: Weak<PeerStatusBrokerInner>,
    session_id: SessionId,
    registration_id: u64,
    local_path_identity: (UnderlayProtocol, PathId),
}

#[derive(Clone)]
pub(in crate::runtime) struct PeerStatusSnapshotSource {
    // `None` means the full exact session-owned set cannot be represented at
    // this instant. The wire boundary converts it to `UNAVAILABLE`.
    snapshot: Arc<dyn Fn() -> Option<Vec<PeerPathStatus>> + Send + Sync>,
}

impl std::fmt::Debug for PeerStatusSnapshotSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PeerStatusSnapshotSource")
            .finish_non_exhaustive()
    }
}

impl PeerStatusSnapshotSource {
    pub(in crate::runtime) fn new(
        snapshot: impl Fn() -> Option<Vec<PeerPathStatus>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            snapshot: Arc::new(snapshot),
        }
    }

    pub(in crate::runtime) fn snapshot(&self) -> Option<Vec<PeerPathStatus>> {
        (self.snapshot)()
    }
}

impl std::fmt::Debug for PeerStatusCarrier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PeerStatusCarrier")
            .field("session_id", &self.session_id)
            .field("registration_id", &self.registration_id)
            .finish_non_exhaustive()
    }
}

impl PeerStatusBroker {
    pub(in crate::runtime) fn new(allow_all_incoming: bool) -> Self {
        Self::with_policy_and_timeout(allow_all_incoming, false, PEER_STATUS_REQUEST_TIMEOUT)
    }

    /// Construct a broker whose endpoint may authorize only selected live
    /// sessions. `allow_all_incoming` is the process-wide override;
    /// `has_scoped_incoming` records whether the endpoint has any configured
    /// principal authorization for management capability reporting.
    pub(in crate::runtime) fn with_scoped_incoming(
        allow_all_incoming: bool,
        has_scoped_incoming: bool,
    ) -> Self {
        Self::with_policy_and_timeout(
            allow_all_incoming,
            has_scoped_incoming,
            PEER_STATUS_REQUEST_TIMEOUT,
        )
    }

    pub(in crate::runtime) fn allows_incoming(&self) -> bool {
        self.inner.allow_all_incoming || self.inner.has_scoped_incoming
    }

    #[cfg(test)]
    fn with_timeout(allow_all_incoming: bool, request_timeout: Duration) -> Self {
        Self::with_policy_and_timeout(allow_all_incoming, false, request_timeout)
    }

    fn with_policy_and_timeout(
        allow_all_incoming: bool,
        has_scoped_incoming: bool,
        request_timeout: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(PeerStatusBrokerInner {
                allow_all_incoming,
                has_scoped_incoming,
                request_timeout,
                state: Mutex::new(PeerStatusBrokerState {
                    next_registration_id: 1,
                    next_request_id: 1,
                    sessions: HashMap::new(),
                }),
            }),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn register(&self, session_id: SessionId) -> PeerStatusCarrier {
        self.register_with_incoming(session_id, false)
    }

    pub(in crate::runtime) fn register_path(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        local_path_index: usize,
        active_port: Option<u16>,
    ) -> PeerStatusCarrier {
        self.register_path_with_incoming(
            session_id,
            underlay,
            path_id,
            local_path_index,
            active_port,
            false,
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn register_with_incoming(
        &self,
        session_id: SessionId,
        allow_incoming: bool,
    ) -> PeerStatusCarrier {
        self.register_inner(session_id, allow_incoming, None)
    }

    pub(in crate::runtime) fn register_path_with_incoming(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        local_path_index: usize,
        active_port: Option<u16>,
        allow_incoming: bool,
    ) -> PeerStatusCarrier {
        self.register_inner(
            session_id,
            allow_incoming,
            Some(((underlay, path_id), local_path_index, active_port)),
        )
    }

    fn register_inner(
        &self,
        session_id: SessionId,
        allow_incoming: bool,
        local_path: Option<((UnderlayProtocol, PathId), usize, Option<u16>)>,
    ) -> PeerStatusCarrier {
        let (requests, requests_rx) = mpsc::channel(PEER_STATUS_COMMAND_CAPACITY);
        let local_path_identity = local_path.map(|(identity, _, _)| identity);
        let registration_id = {
            let mut state = self.inner.state.lock().expect("peer status broker lock");
            let registration_id = next_nonzero(&mut state.next_registration_id);
            let session = state.sessions.entry(session_id).or_default();
            session.allow_incoming |= allow_incoming;
            if let Some((identity, local_path_index, active_port)) = local_path {
                // Only successful carrier authentication installs or replaces
                // a live assignment. Pending requests snapshot this mapping at
                // their causal send boundary, so later reuse cannot relabel a
                // response that was already requested.
                session.retired_local_path_assignments.remove(&identity);
                session.local_path_assignments.insert(
                    identity,
                    LocalPathAssignment {
                        local_path_index,
                        path_instance_id: None,
                        registration_id,
                        active_port,
                    },
                );
            }
            session.carriers.insert(registration_id, requests);
            registration_id
        };
        PeerStatusCarrier {
            broker: self.clone(),
            session_id,
            registration_id,
            local_path_identity,
            requests: requests_rx,
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn local_path_index(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
    ) -> Option<usize> {
        self.inner
            .state
            .lock()
            .expect("peer status broker lock")
            .sessions
            .get(&session_id)
            .and_then(|session| session.local_path_assignments.get(&(underlay, path_id)))
            .map(|assignment| assignment.local_path_index)
    }

    /// Return the destination port owned by one exact currently authenticated
    /// carrier. Retired assignments are deliberately excluded: their ports
    /// remain useful only for correlating a peer snapshot that still reports
    /// the retired wire identity.
    pub(in crate::runtime) fn live_path_active_port(
        &self,
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
    ) -> Option<u16> {
        self.inner
            .state
            .lock()
            .expect("peer status broker lock")
            .sessions
            .get(&session_id)?
            .local_path_assignments
            .get(&(underlay, path_id))
            .and_then(|assignment| assignment.active_port)
    }

    pub(in crate::runtime) fn session_ids(&self) -> Vec<SessionId> {
        let state = self.inner.state.lock().expect("peer status broker lock");
        let mut sessions = state.sessions.keys().copied().collect::<Vec<_>>();
        sessions.sort_unstable();
        sessions
    }

    pub(in crate::runtime) fn carrier_count(&self, session_id: SessionId) -> usize {
        self.inner
            .state
            .lock()
            .expect("peer status broker lock")
            .sessions
            .get(&session_id)
            .map_or(0, |session| session.carriers.len())
    }

    pub(in crate::runtime) fn latest(&self, session_id: SessionId) -> Option<PeerStatusResult> {
        self.inner
            .state
            .lock()
            .expect("peer status broker lock")
            .sessions
            .get(&session_id)
            .and_then(|session| session.latest.clone())
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn request(
        &self,
        session_id: SessionId,
    ) -> Result<PeerStatusResult, PeerStatusRequestError> {
        self.request_with_round_trips(session_id, |_| BTreeMap::new())
            .await
    }

    /// Read timing from existing owners without nesting their locks inside the
    /// broker lock. Revalidate the exact incarnation at dispatch; a replacement
    /// during observation produces missing evidence, never a borrowed sample.
    pub(in crate::runtime) async fn request_with_round_trips(
        &self,
        session_id: SessionId,
        observe: impl FnOnce(
            &BTreeMap<(UnderlayProtocol, PathId), PeerStatusLocalPathSnapshot>,
        ) -> BTreeMap<(UnderlayProtocol, PathId), PeerRoundTripObservation>,
    ) -> Result<PeerStatusResult, PeerStatusRequestError> {
        let observed_paths = {
            let state = self.inner.state.lock().expect("peer status broker lock");
            let session = state
                .sessions
                .get(&session_id)
                .ok_or(PeerStatusRequestError::SessionUnavailable)?;
            if session.pending.is_some() {
                return Err(PeerStatusRequestError::RequestInProgress);
            }
            local_path_snapshot(session)
        };
        let observations = observe(&observed_paths);
        let (response_tx, response_rx) = oneshot::channel();
        let request_id = {
            let mut state = self.inner.state.lock().expect("peer status broker lock");
            let request_id = next_nonzero(&mut state.next_request_id);
            let session = state
                .sessions
                .get_mut(&session_id)
                .ok_or(PeerStatusRequestError::SessionUnavailable)?;
            if session.pending.is_some() {
                return Err(PeerStatusRequestError::RequestInProgress);
            }
            let Some(registration_id) = try_send_request(session, request_id) else {
                return Err(PeerStatusRequestError::NoAvailableCarrier);
            };
            let mut local_paths = local_path_snapshot(session);
            for (identity, path) in &mut local_paths {
                if path.path_instance_id.is_some()
                    && observed_paths
                        .get(identity)
                        .is_some_and(|observed| observed.path_instance_id == path.path_instance_id)
                {
                    path.peer_round_trip = observations.get(identity).copied();
                }
            }
            session.pending = Some(PendingPeerStatusRequest {
                request_id,
                registration_id,
                local_paths,
                response: response_tx,
            });
            request_id
        };
        let mut guard = PendingRequestGuard {
            broker: Arc::downgrade(&self.inner),
            session_id,
            request_id,
            timed_out: false,
        };
        match tokio::time::timeout(self.inner.request_timeout, response_rx).await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(_)) => Err(PeerStatusRequestError::SessionUnavailable),
            Err(_) => {
                guard.timed_out = true;
                Err(PeerStatusRequestError::TimedOut)
            }
        }
    }

    fn receive_response(
        &self,
        session_id: SessionId,
        request_id: u64,
        code: PeerStatusCode,
        mut paths: Vec<PeerPathStatus>,
    ) -> bool {
        if code != PeerStatusCode::Ok {
            paths.clear();
        }
        let mut state = self.inner.state.lock().expect("peer status broker lock");
        let Some(session) = state.sessions.get_mut(&session_id) else {
            return false;
        };
        let Some(pending) = session
            .pending
            .take_if(|pending| pending.request_id == request_id)
        else {
            return false;
        };
        session.preferred_registration = Some(pending.registration_id);
        if code == PeerStatusCode::Ok {
            let reported_identities = paths
                .iter()
                .map(|path| (path.metrics.underlay, path.metrics.path_id))
                .collect::<BTreeSet<_>>();
            session
                .retired_local_path_assignments
                .retain(|identity, _| reported_identities.contains(identity));
        }
        let local_paths = paths
            .iter()
            .filter_map(|path| {
                let identity = (path.metrics.underlay, path.metrics.path_id);
                pending
                    .local_paths
                    .get(&identity)
                    .map(|local_path| (identity, *local_path))
            })
            .collect();
        let result = PeerStatusResult {
            session_id,
            request_id,
            code,
            paths,
            local_paths,
            received_at: SystemTime::now(),
            received_monotonic_at: Instant::now(),
        };
        session.latest = Some(result.clone());
        let _ = pending.response.send(result);
        true
    }

    fn accept_incoming_request(&self, session_id: SessionId) -> bool {
        let now = Instant::now();
        let mut state = self.inner.state.lock().expect("peer status broker lock");
        let Some(session) = state.sessions.get_mut(&session_id) else {
            return false;
        };
        if !self.inner.allow_all_incoming && !session.allow_incoming {
            return false;
        }
        if session.last_incoming_response_at.is_some_and(|previous| {
            now.saturating_duration_since(previous) < PEER_STATUS_INCOMING_MIN_INTERVAL
        }) {
            return false;
        }
        session.last_incoming_response_at = Some(now);
        true
    }

    fn incoming_enabled(&self, session_id: SessionId) -> bool {
        self.inner.allow_all_incoming
            || self
                .inner
                .state
                .lock()
                .expect("peer status broker lock")
                .sessions
                .get(&session_id)
                .is_some_and(|session| session.allow_incoming)
    }

    fn unregister(
        &self,
        session_id: SessionId,
        registration_id: u64,
        local_path_identity: Option<(UnderlayProtocol, PathId)>,
    ) {
        let mut state = self.inner.state.lock().expect("peer status broker lock");
        let remove_session = if let Some(session) = state.sessions.get_mut(&session_id) {
            session.carriers.remove(&registration_id);
            if let Some(identity) = local_path_identity
                && let Some(assignment) = session
                    .local_path_assignments
                    .get(&identity)
                    .copied()
                    .filter(|assignment| assignment.registration_id == registration_id)
            {
                session.local_path_assignments.remove(&identity);
                session
                    .retired_local_path_assignments
                    .insert(identity, assignment);
            }
            if session.preferred_registration == Some(registration_id) {
                session.preferred_registration = None;
            }
            if session.last_attempted_registration == Some(registration_id) {
                session.last_attempted_registration = None;
            }
            if session
                .pending
                .as_ref()
                .is_some_and(|pending| pending.registration_id == registration_id)
            {
                session.pending = None;
            }
            session.carriers.is_empty()
        } else {
            false
        };
        if remove_session {
            state.sessions.remove(&session_id);
        }
    }
}

impl PeerStatusCarrier {
    /// Bind once, immediately after authentication. An unbound registration
    /// can still carry diagnostics, but cannot supply an exact timing sample.
    pub(in crate::runtime) fn with_path_instance_id(self, id: CarrierPathInstanceId) -> Self {
        {
            let mut state = self
                .broker
                .inner
                .state
                .lock()
                .expect("peer status broker lock");
            if let Some(assignment) = self
                .local_path_identity
                .and_then(|identity| {
                    state
                        .sessions
                        .get_mut(&self.session_id)?
                        .local_path_assignments
                        .get_mut(&identity)
                })
                .filter(|assignment| {
                    assignment.registration_id == self.registration_id
                        && assignment.path_instance_id.is_none()
                })
            {
                assignment.path_instance_id = Some(id);
            }
        }
        self
    }

    pub(in crate::runtime) fn path_metadata_handle(&self) -> Option<PeerStatusPathMetadataHandle> {
        self.local_path_identity
            .map(|local_path_identity| PeerStatusPathMetadataHandle {
                broker: Arc::downgrade(&self.broker.inner),
                session_id: self.session_id,
                registration_id: self.registration_id,
                local_path_identity,
            })
    }

    pub(in crate::runtime) async fn recv_request(&mut self) -> Option<u64> {
        self.requests.recv().await
    }

    pub(in crate::runtime) fn response_frame(
        &self,
        request_id: u64,
        codec_limits: CodecLimits,
        paths: impl FnOnce() -> Option<Vec<PeerPathStatus>>,
    ) -> Frame {
        if !self.broker.incoming_enabled(self.session_id) {
            return Frame::PeerStatusResponse {
                request_id,
                code: PeerStatusCode::Disabled,
                paths: Vec::new(),
            };
        }
        if !self.broker.accept_incoming_request(self.session_id) {
            return Frame::PeerStatusResponse {
                request_id,
                code: PeerStatusCode::Unavailable,
                paths: Vec::new(),
            };
        }
        let Some(paths) = paths() else {
            return Frame::PeerStatusResponse {
                request_id,
                code: PeerStatusCode::Unavailable,
                paths: Vec::new(),
            };
        };
        if paths.len() > peer_status_response_path_limit(codec_limits) {
            return Frame::PeerStatusResponse {
                request_id,
                code: PeerStatusCode::Unavailable,
                paths: Vec::new(),
            };
        }
        Frame::PeerStatusResponse {
            request_id,
            code: PeerStatusCode::Ok,
            paths,
        }
    }

    pub(in crate::runtime) fn receive_response(
        &self,
        request_id: u64,
        code: PeerStatusCode,
        paths: Vec<PeerPathStatus>,
    ) -> bool {
        self.broker
            .receive_response(self.session_id, request_id, code, paths)
    }
}

impl PeerStatusPathMetadataHandle {
    pub(in crate::runtime) fn set_active_port(&self, active_port: u16) -> bool {
        let Some(broker) = self.broker.upgrade() else {
            return false;
        };
        let mut state = broker.state.lock().expect("peer status broker lock");
        let Some(assignment) = state
            .sessions
            .get_mut(&self.session_id)
            .and_then(|session| {
                session
                    .local_path_assignments
                    .get_mut(&self.local_path_identity)
            })
            .filter(|assignment| assignment.registration_id == self.registration_id)
        else {
            return false;
        };
        assignment.active_port = Some(active_port);
        true
    }
}

impl Drop for PeerStatusCarrier {
    fn drop(&mut self) {
        self.broker.unregister(
            self.session_id,
            self.registration_id,
            self.local_path_identity,
        );
    }
}

struct PendingRequestGuard {
    broker: Weak<PeerStatusBrokerInner>,
    session_id: SessionId,
    request_id: u64,
    timed_out: bool,
}

impl Drop for PendingRequestGuard {
    fn drop(&mut self) {
        let Some(broker) = self.broker.upgrade() else {
            return;
        };
        let mut state = broker.state.lock().expect("peer status broker lock");
        if let Some(session) = state.sessions.get_mut(&self.session_id)
            && session
                .pending
                .as_ref()
                .is_some_and(|pending| pending.request_id == self.request_id)
        {
            if self.timed_out
                && session.preferred_registration
                    == session
                        .pending
                        .as_ref()
                        .map(|pending| pending.registration_id)
            {
                session.preferred_registration = None;
            }
            session.pending = None;
        }
    }
}

fn local_path_snapshot(
    session: &PeerStatusSession,
) -> BTreeMap<(UnderlayProtocol, PathId), PeerStatusLocalPathSnapshot> {
    session
        .retired_local_path_assignments
        .iter()
        .map(|(identity, path)| (identity, path, true))
        .chain(
            session
                .local_path_assignments
                .iter()
                .map(|(identity, path)| (identity, path, false)),
        )
        .map(|(identity, path, retired)| {
            (
                *identity,
                PeerStatusLocalPathSnapshot {
                    local_path_index: path.local_path_index,
                    path_instance_id: path.path_instance_id,
                    peer_round_trip: None,
                    active_port: path.active_port,
                    retired,
                },
            )
        })
        .collect()
}

fn try_send_request(session: &mut PeerStatusSession, request_id: u64) -> Option<u64> {
    let registration_ids = session.carriers.keys().copied().collect::<Vec<_>>();
    if let Some(preferred) = session.preferred_registration
        && session
            .carriers
            .get(&preferred)
            .is_some_and(|carrier| carrier.try_send(request_id).is_ok())
    {
        session.last_attempted_registration = Some(preferred);
        return Some(preferred);
    }
    let start = session.last_attempted_registration.map_or(0, |last| {
        registration_ids.partition_point(|registration_id| *registration_id <= last)
    });
    for registration_id in registration_ids[start..]
        .iter()
        .chain(registration_ids[..start].iter())
        .copied()
    {
        if session.preferred_registration == Some(registration_id) {
            continue;
        }
        let Some(carrier) = session.carriers.get(&registration_id) else {
            continue;
        };
        if carrier.try_send(request_id).is_ok() {
            session.last_attempted_registration = Some(registration_id);
            return Some(registration_id);
        }
    }
    None
}

fn next_nonzero(next: &mut u64) -> u64 {
    let value = (*next).max(1);
    *next = value.wrapping_add(1).max(1);
    value
}

#[cfg(test)]
#[path = "tests_peer_status.rs"]
mod tests;
