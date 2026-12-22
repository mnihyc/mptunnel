//! Client QUIC path sessions and reliable stream lifecycle.

use super::client_stream::{apply_client_udp_path_status, run_client_udp_stream};
use super::estimator::UdpPathMetricTracker;
use super::io::{
    UdpPathConnection, UdpPathEndpoint, UdpPathRecvStream, UdpPathSendStream,
    udp_path_command_queue, udp_path_max_stream_payload_bytes, udp_path_read_frame,
    udp_path_write_frame, udp_reliable_stream_frame_queue, usable_udp_path_socket_addrs,
    warn_unexpected_udp_runtime_error,
};
use super::ip_tunnel::open_client_udp_ip_tunnel;
#[cfg(feature = "lab-diagnostics")]
use super::metrics::log_quic_ack_poll_diagnostics;
use super::metrics::{quic_path_metrics_ack_interval, quic_path_metrics_poll_interval};
use crate::config::ClientSecurityConfig;
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
#[cfg(test)]
use crate::model::path::next_carrier_path_instance_id;
use crate::model::path::{
    CarrierPathInstanceId, RelayPathKey, carrier_path_instance_identity_is_available,
    try_next_carrier_path_instance_id,
};
use crate::model::timing::path_open_timeout;
use crate::mux::MuxLimits;
use crate::protocol::codec::CodecLimits;
use crate::protocol::{
    Frame, PathId, PathMetricDirection, PathUsage, SessionId, StreamDemandHint, StreamId,
    TargetAddr, UnderlayProtocol,
};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::WebhookProbeTrigger;
use crate::runtime::path::authentication::ClientPathAuthenticationFrames;
use crate::runtime::path::commands::reliable_path_command_channels;
use crate::runtime::path::model::{path_startup_snapshot, path_startup_snapshot_for_instance};
use crate::runtime::path::ports::OpenedReliableCarrierStream;
use crate::runtime::path::state::ClientPathState;
use crate::runtime::peer_status::{
    PeerStatusBroker, PeerStatusCarrier, PeerStatusPathMetadataHandle, PeerStatusSnapshotSource,
};
use crate::scheduler::TrafficClass;
use crate::transport::encrypted::TcpClientTlsConfig;
use crate::transport::quic::{QuicCandidateSelector, QuicCarrierError};
use crate::transport::{
    CarrierNetworkProvider, CarrierPathIdentity, CarrierResolutionRequest, CarrierSocketRequest,
    PathSpec, interleave_socket_addr_families,
};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
#[cfg(feature = "lab-diagnostics")]
use std::time::Instant;
use tokio::sync::{Mutex as AsyncMutex, oneshot, watch};

// RFC 8305's default keeps a blackholed family from monopolizing setup without
// opening every resolver answer in one socket/TLS burst.
const QUIC_ADDRESS_ATTEMPT_DELAY: Duration = Duration::from_millis(250);
const MAX_QUIC_ADDRESS_ATTEMPTS: usize = 8;
pub(in crate::runtime) const MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS: usize = 2;
use tokio::sync::mpsc;

/// Authority carried by an error observed after a client QUIC Product open
/// has selected an established connection.
///
/// Session shutdown is terminal for the authenticated MPP session. A
/// carrier-lifetime failure may retire only the exact physical owner and use
/// the released two-attempt reconnect budget. Operation failures retire only
/// the affected Product attachment and never reconnect the carrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ClientUdpErrorDisposition {
    Session,
    CarrierLifetime,
    Operation,
}

pub(in crate::runtime) fn client_udp_error_disposition(
    source: &RuntimeError,
) -> ClientUdpErrorDisposition {
    match source {
        RuntimeError::RemoteClosed(_) => ClientUdpErrorDisposition::Session,
        RuntimeError::QuicCarrier(error) | RuntimeError::QuicRepairAttachment(error)
            if quic_product_error_has_carrier_lifetime_authority(error) =>
        {
            ClientUdpErrorDisposition::CarrierLifetime
        }
        _ => ClientUdpErrorDisposition::Operation,
    }
}

/// Ordinary acceptance is complete before this boundary is used. A rejected
/// companion response retires that attachment, while its original transport
/// source retains any physical-connection authority. Explicit Product/session
/// errors are not reclassified.
fn client_repair_attachment_error(source: RuntimeError) -> RuntimeError {
    match source {
        RuntimeError::QuicCarrier(error) => RuntimeError::QuicRepairAttachment(error),
        error => error,
    }
}

/// Classifies only evidence that identifies the established physical QUIC
/// connection as failed or unable to accept another Product request.
///
/// `QuicCarrierError::is_path_lifetime_failure` has the broader historical
/// meaning "the logical reliable path may migrate". In particular, request
/// stream reset/finish is sufficient to migrate that Product attachment but
/// is not authority to retire sibling requests sharing the QUIC connection.
fn quic_product_error_has_carrier_lifetime_authority(source: &QuicCarrierError) -> bool {
    match source {
        QuicCarrierError::Io(_)
        | QuicCarrierError::Connection(_)
        | QuicCarrierError::NativeDriverStopped
        | QuicCarrierError::H3Connection(_)
        | QuicCarrierError::H3DriverClosed
        | QuicCarrierError::Write(quinn::WriteError::ConnectionLost(_))
        | QuicCarrierError::Read(quinn::ReadError::ConnectionLost(_))
        | QuicCarrierError::NativeDatagram(quinn::SendDatagramError::ConnectionLost(_)) => true,
        QuicCarrierError::H3Stream(error) => matches!(
            error,
            h3::error::StreamError::ConnectionError(_) | h3::error::StreamError::RemoteClosing
        ),
        _ => false,
    }
}

fn client_udp_endpoint_error_has_health_authority(source: &RuntimeError) -> bool {
    matches!(
        source,
        RuntimeError::Io(_)
            | RuntimeError::Udp(_)
            | RuntimeError::PathOpenTimedOut
            // In endpoint-establishment context this is emitted only when an
            // authenticated connection closes before owner publication. The
            // same generic error observed on a Product request remains
            // operation-local in `client_udp_error_disposition`.
            | RuntimeError::ReliablePathSessionClosed
            | RuntimeError::QuicCarrier(
                QuicCarrierError::Io(_)
                    | QuicCarrierError::Connection(_)
                    | QuicCarrierError::NativeDriverStopped
                    | QuicCarrierError::H3Connection(_)
                    | QuicCarrierError::H3Stream(_)
                    | QuicCarrierError::H3DriverClosed
                    | QuicCarrierError::H3StreamFinished
                    | QuicCarrierError::StreamFinished
                    | QuicCarrierError::UnexpectedEnd
                    | QuicCarrierError::ClosedStream(_)
            )
    )
}

// A datagram's acquisition budget can end while waiting for a healthy owner
// or during setup. Only the caller deadline produces PathOpenTimedOut here;
// native QUIC timeouts retain their typed Connection error and authority.
fn client_udp_datagram_acquisition_error_has_health_authority(source: &RuntimeError) -> bool {
    !matches!(source, RuntimeError::PathOpenTimedOut)
        && client_udp_endpoint_error_has_health_authority(source)
}

fn client_udp_native_close_authorizes_retry(
    connection_closed: bool,
    source: &RuntimeError,
) -> bool {
    connection_closed && !matches!(source, RuntimeError::RemoteClosed(_))
}

fn quic_address_attempt_delay(remaining: Duration, unstarted: usize) -> Duration {
    debug_assert!(unstarted > 0 && unstarted < u32::MAX as usize);
    let slots = unstarted as u32 + 1;
    (remaining / slots).min(QUIC_ADDRESS_ATTEMPT_DELAY)
}

fn next_quic_address_attempt_at(
    open_deadline: tokio::time::Instant,
    unstarted: usize,
) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now + quic_address_attempt_delay(open_deadline.saturating_duration_since(now), unstarted)
}

#[derive(Clone)]
pub(in crate::runtime) struct ClientUdpPathSessionHandle {
    runtime: ClientUdpPathSessionRuntime,
    owner: Arc<ClientUdpPathOwner>,
    #[cfg(test)]
    retryable_open_failure_hook:
        Arc<std::sync::Mutex<Option<ClientUdpRetryableOpenFailureTestHook>>>,
    #[cfg(test)]
    accepted_open_hook: Arc<std::sync::Mutex<Option<ClientUdpAcceptedOpenTestHook>>>,
    #[cfg(test)]
    pending_open_events: Arc<std::sync::Mutex<Option<ClientUdpPendingOpenEvents>>>,
}

/// Durable, coalescing wake source for configured QUIC carrier ownership.
///
/// The generation is diagnostic only. Ownership remains in each exact path
/// slot, while one watch source lets the client service reconcile every
/// missing slot without turning optional measurement into a liveness owner.
#[derive(Debug)]
pub(in crate::runtime) struct ClientUdpCarrierReconciliation {
    changes: watch::Sender<u64>,
    wire_paths: Mutex<ClientUdpWirePaths>,
}

/// Session/UDP wire-label namespace. Configured member slots have a separate
/// lifetime; a peer can still own an old carrier after our Native owner dies.
#[derive(Debug, Default)]
struct ClientUdpWirePaths {
    occupied: BTreeSet<u16>,
    next: u16,
}

struct ClientUdpPathIdReservation {
    owner: Arc<ClientUdpCarrierReconciliation>,
    path_id: PathId,
}

impl Drop for ClientUdpPathIdReservation {
    fn drop(&mut self) {
        assert!(
            self.owner
                .wire_paths
                .lock()
                .expect("client QUIC wire path IDs")
                .occupied
                .remove(&self.path_id.0),
            "QUIC wire PathId reservation released once"
        );
    }
}

impl ClientUdpCarrierReconciliation {
    pub(in crate::runtime) fn new() -> Arc<Self> {
        let (changes, _) = watch::channel(0);
        Arc::new(Self {
            changes,
            wire_paths: Mutex::new(ClientUdpWirePaths::default()),
        })
    }

    fn reserve_path_id(self: &Arc<Self>) -> Option<ClientUdpPathIdReservation> {
        let mut paths = self.wire_paths.lock().expect("client QUIC wire path IDs");
        let mut candidate = paths.next;
        let path_id = (0..=u16::MAX).find_map(|_| {
            let available = !paths.occupied.contains(&candidate);
            let selected = available.then_some(candidate);
            candidate = candidate.wrapping_add(1);
            selected
        })?;
        paths.next = candidate;
        paths.occupied.insert(path_id);
        Some(ClientUdpPathIdReservation {
            owner: self.clone(),
            path_id: PathId(path_id),
        })
    }

    pub(in crate::runtime) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    fn publish_change(&self) {
        self.changes.send_modify(|generation| {
            *generation = generation.wrapping_add(1);
        });
    }

    #[cfg(test)]
    fn generation(&self) -> u64 {
        *self.changes.borrow()
    }
}

struct ClientUdpPathOwner {
    connection: AsyncMutex<Option<ClientUdpPathConnection>>,
    vacancy: Mutex<ClientUdpOwnerVacancy>,
    reconciliation: Arc<ClientUdpCarrierReconciliation>,
}

#[derive(Debug, Clone, Copy)]
struct ClientUdpOwnerVacancy {
    retry_interval: Duration,
    not_before: tokio::time::Instant,
}

impl ClientUdpPathOwner {
    fn new(
        reconciliation: Arc<ClientUdpCarrierReconciliation>,
        retry_interval: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection: AsyncMutex::new(None),
            vacancy: Mutex::new(ClientUdpOwnerVacancy {
                retry_interval,
                not_before: tokio::time::Instant::now(),
            }),
            reconciliation,
        })
    }

    fn reconciliation_deadline(&self) -> Option<tokio::time::Instant> {
        self.reconciliation_deadline_with_identity_availability(
            carrier_path_instance_identity_is_available(),
        )
    }

    fn reconciliation_deadline_with_identity_availability(
        &self,
        identity_available: bool,
    ) -> Option<tokio::time::Instant> {
        if !identity_available {
            return None;
        }
        let current = self.connection.try_lock().ok()?;
        current.is_none().then(|| self.vacancy_not_before())
    }

    fn vacancy_not_before(&self) -> tokio::time::Instant {
        self.vacancy
            .lock()
            .expect("client QUIC owner-vacancy lock")
            .not_before
    }

    fn reconciliation_attempt_timeout(&self) -> Duration {
        self.vacancy
            .lock()
            .expect("client QUIC owner-vacancy lock")
            .retry_interval
    }

    fn set_vacancy(&self, retry_interval: Option<Duration>, not_before: tokio::time::Instant) {
        let mut vacancy = self.vacancy.lock().expect("client QUIC owner-vacancy lock");
        if let Some(retry_interval) = retry_interval {
            vacancy.retry_interval = retry_interval;
        }
        vacancy.not_before = not_before;
    }

    fn publish_reconciliation_change(&self) {
        self.reconciliation.publish_change();
    }
}

/// Cancellation-safe ownership of one unpublished physical candidate.
///
/// Dropping a failed or cancelled candidate does not publish its identity. It
/// instead preserves a durable vacancy and defers the next attempt by the
/// exact path owner's bounded establishment transaction clock.
struct ClientUdpCandidateClaim {
    owner: Arc<ClientUdpPathOwner>,
    retry_interval: Duration,
    committed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientUdpEnsureMode {
    Demand,
    Reconciliation,
    Probe(WebhookProbeTrigger, Option<CarrierPathInstanceId>),
}

impl ClientUdpCandidateClaim {
    fn new(owner: Arc<ClientUdpPathOwner>) -> Self {
        let retry_interval = owner.reconciliation_attempt_timeout();
        Self {
            owner,
            retry_interval,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
    }

    fn finish_uncommitted(&mut self, identity_available: bool) {
        if self.committed {
            return;
        }
        self.committed = true;
        if !identity_available {
            return;
        }
        self.owner
            .set_vacancy(None, tokio::time::Instant::now() + self.retry_interval);
        self.owner.publish_reconciliation_change();
    }
}

impl Drop for ClientUdpCandidateClaim {
    fn drop(&mut self) {
        self.finish_uncommitted(carrier_path_instance_identity_is_available());
    }
}

#[cfg(test)]
#[derive(Clone)]
struct ClientUdpRetryableOpenFailureTestHook {
    reached: mpsc::UnboundedSender<CarrierPathInstanceId>,
    resume: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientUdpAcceptedOpenKind {
    Reliable,
    Datagram,
}

#[cfg(test)]
struct ClientUdpAcceptedOpenTestHook {
    reached: mpsc::UnboundedSender<(ClientUdpAcceptedOpenKind, CarrierPathInstanceId)>,
    resume: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClientUdpPendingOpenEvent {
    Submitted,
    ContinuationStarted,
    Accepted,
    Retiring,
    RetirementPending,
    RetirementFinished(bool),
    ContinuationExited,
}

#[cfg(test)]
pub(super) type ClientUdpPendingOpenEvents =
    mpsc::UnboundedSender<(StreamId, ClientUdpPendingOpenEvent)>;

#[cfg(test)]
struct ClientUdpPendingOpenTaskExit {
    stream_id: StreamId,
    events: Option<ClientUdpPendingOpenEvents>,
}

#[cfg(test)]
impl Drop for ClientUdpPendingOpenTaskExit {
    fn drop(&mut self) {
        if let Some(events) = &self.events {
            let _ = events.send((
                self.stream_id,
                ClientUdpPendingOpenEvent::ContinuationExited,
            ));
        }
    }
}

impl std::fmt::Debug for ClientUdpPathSessionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientUdpPathSessionHandle")
            .finish_non_exhaustive()
    }
}

impl ClientUdpPathSessionHandle {
    pub(in crate::runtime) fn path_metrics_fit(
        &self,
        metrics: crate::protocol::PathMetrics,
    ) -> bool {
        crate::runtime::path::model::path_metrics_fit(metrics, self.runtime.codec_limits)
    }

    pub(in crate::runtime) fn new(runtime: ClientUdpPathSessionRuntime) -> Self {
        // No wire carrier exists yet. The timeout consumes only this member's
        // configured timing prior; this placeholder is never authenticated.
        let retry_interval = path_open_timeout(
            Some(path_startup_snapshot(
                runtime.path(),
                PathId(runtime.path_index as u16),
            )),
            false,
        );
        let owner = ClientUdpPathOwner::new(runtime.reconciliation.clone(), retry_interval);
        Self {
            runtime,
            owner,
            #[cfg(test)]
            retryable_open_failure_hook: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(test)]
            accepted_open_hook: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(test)]
            pending_open_events: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn prepare_connection(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<Option<Duration>, RuntimeError> {
        Ok(self
            .prepare_connection_for_probe(open_deadline)
            .await?
            .map(|(_, elapsed)| elapsed))
    }

    pub(in crate::runtime) async fn prepare_connection_for_probe(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<Option<(CarrierPathInstanceId, Duration)>, RuntimeError> {
        let expected_path_instance_id = self
            .runtime
            .state
            .path_instance_id(UnderlayProtocol::Udp, self.runtime.path_index);
        let (carrier, newly_connected) = self
            .ensure_connection_with_status_inner(
                open_deadline,
                ClientUdpEnsureMode::Probe(
                    WebhookProbeTrigger::Periodic,
                    expected_path_instance_id,
                ),
            )
            .await?
            .ok_or(RuntimeError::ReliablePathSessionClosed)?;
        Ok(newly_connected.then(|| (carrier.path_instance_id, carrier.connection.rtt())))
    }

    /// Reconciles configured physical ownership without manufacturing an
    /// optional probe measurement. Native metrics begin only after the fresh
    /// authenticated owner is published.
    pub(in crate::runtime) async fn reconcile_connection_owner(&self) -> Result<(), RuntimeError> {
        let deadline = tokio::time::Instant::now() + self.owner.reconciliation_attempt_timeout();
        self.ensure_connection_with_status_inner(deadline, ClientUdpEnsureMode::Reconciliation)
            .await
            .map(|_| ())
    }

    pub(in crate::runtime) fn reconciliation_deadline(&self) -> Option<tokio::time::Instant> {
        self.owner.reconciliation_deadline()
    }

    // The open boundary transfers the complete logical-stream ownership envelope.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(in crate::runtime) async fn open_stream(
        &self,
        stream_id: StreamId,
        target: TargetAddr,
        lane: TrafficClass,
        initial_demand: StreamDemandHint,
        return_plan: crate::protocol::StreamReturnPlan,
        open_deadline: tokio::time::Instant,
        advertised_recv_max_offset: u64,
    ) -> Result<OpenedReliableCarrierStream, RuntimeError> {
        self.open_stream_scoped(
            stream_id,
            target,
            lane,
            initial_demand,
            return_plan,
            open_deadline,
            advertised_recv_max_offset,
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) async fn open_stream_scoped(
        &self,
        stream_id: StreamId,
        target: TargetAddr,
        lane: TrafficClass,
        initial_demand: StreamDemandHint,
        return_plan: crate::protocol::StreamReturnPlan,
        open_deadline: tokio::time::Instant,
        advertised_recv_max_offset: u64,
        terminal: Option<crate::runtime::path::ClientStreamTerminalScope>,
        initial: Option<crate::runtime::path::InitialOpenAttempt>,
    ) -> Result<OpenedReliableCarrierStream, RuntimeError> {
        if let Some(initial) = &initial {
            initial.validate(self.runtime.session_id, stream_id)?;
        }
        let (terminal, owner) = crate::runtime::path::ClientStreamTerminalScope::for_open(
            terminal,
            self.runtime.session_id,
            stream_id,
        )?;
        let result = {
            let opening = self.open_stream_in_scope(
                stream_id,
                target,
                lane,
                initial_demand,
                return_plan,
                open_deadline,
                advertised_recv_max_offset,
                &terminal,
                initial.as_ref(),
            );
            tokio::pin!(opening);
            terminal.complete(opening.as_mut()).await
        };
        self.runtime.state.session_lifecycle().ensure_active()?;
        let mut opened = result?;
        opened.terminal_owner = owner;
        Ok(opened)
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_stream_in_scope(
        &self,
        stream_id: StreamId,
        target: TargetAddr,
        lane: TrafficClass,
        initial_demand: StreamDemandHint,
        return_plan: crate::protocol::StreamReturnPlan,
        open_deadline: tokio::time::Instant,
        advertised_recv_max_offset: u64,
        terminal: &crate::runtime::path::ClientStreamTerminalScope,
        initial: Option<&crate::runtime::path::InitialOpenAttempt>,
    ) -> Result<OpenedReliableCarrierStream, RuntimeError> {
        for attempt in 0..MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS {
            terminal.ensure_active()?;
            let initial_backend = initial.map(|initial| initial.begin_backend()).transpose()?;
            let expected_path_instance_id = self
                .runtime
                .state
                .path_instance_id(UnderlayProtocol::Udp, self.runtime.path_index);
            let connection =
                match tokio::time::timeout_at(open_deadline, self.ensure_connection(open_deadline))
                    .await
                    .map_err(|_| RuntimeError::PathOpenTimedOut)
                    .and_then(|result| result)
                {
                    Ok(connection) => connection,
                    Err(source) => {
                        if client_udp_endpoint_error_has_health_authority(&source) {
                            self.runtime
                                .state
                                .mark_udp_path_establishment_failure_if_current(
                                    self.runtime.path_index,
                                    expected_path_instance_id,
                                );
                        }
                        return Err(source);
                    }
                };
            let path_instance_id = connection.path_instance_id;
            if let Some(initial) = &initial_backend {
                initial.bind(path_instance_id)?;
            }
            #[cfg(test)]
            let pending_open_events = self
                .pending_open_events
                .lock()
                .expect("pending QUIC open test observer lock")
                .clone();
            let result = {
                let opening = open_client_udp_stream_on_connection(
                    connection,
                    stream_id,
                    target.clone(),
                    lane,
                    initial_demand,
                    return_plan,
                    advertised_recv_max_offset,
                    self.runtime.clone(),
                    terminal.pending_input(),
                    initial_backend.as_ref(),
                    #[cfg(test)]
                    pending_open_events,
                );
                tokio::pin!(opening);
                match &initial_backend {
                    Some(initial) => initial.complete(opening.as_mut()).await,
                    None => tokio::time::timeout_at(open_deadline, opening.as_mut())
                        .await
                        .map_err(|_| RuntimeError::PathOpenTimedOut)
                        .and_then(|result| result),
                }
            };
            match result {
                Ok(stream) => {
                    #[cfg(test)]
                    self.pause_accepted_open_for_test(
                        ClientUdpAcceptedOpenKind::Reliable,
                        path_instance_id,
                    )
                    .await;
                    let settlement_deadline = match &initial_backend {
                        Some(initial) => initial.deadline()?,
                        None => open_deadline,
                    };
                    let committed = tokio::time::timeout_at(
                        settlement_deadline,
                        self.try_commit_opened_instance(path_instance_id),
                    )
                    .await;
                    let commit_timed_out = match committed {
                        Ok(true) => return Ok(stream),
                        Ok(false) => false,
                        Err(_) => true,
                    };
                    let _ = stream.retire_uncommitted();
                    if commit_timed_out {
                        return Err(RuntimeError::PathOpenTimedOut);
                    }
                    if attempt + 1 < MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS {
                        continue;
                    }
                    return Err(RuntimeError::ReliablePathRetired);
                }
                Err(source) => {
                    // Parsed Product terminal authority cannot wait behind
                    // independent physical-owner reconciliation. Every live
                    // carrier already has an exact native-close observer.
                    if matches!(source, RuntimeError::RemoteReset(_)) {
                        return Err(source);
                    }
                    #[cfg(test)]
                    if client_udp_error_disposition(&source)
                        == ClientUdpErrorDisposition::CarrierLifetime
                    {
                        self.pause_retryable_open_failure_for_test(path_instance_id)
                            .await;
                    }
                    let disposition = self
                        .settle_established_error(path_instance_id, &source)
                        .await;
                    if disposition == ClientUdpErrorDisposition::CarrierLifetime
                        && attempt + 1 < MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS
                    {
                        continue;
                    }
                    return Err(source);
                }
            }
        }
        unreachable!("bounded QUIC Product stream-open attempts return from the loop")
    }

    pub(in crate::runtime) async fn open_datagram_stream(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<ClientUdpDatagramStream, RuntimeError> {
        for attempt in 0..MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS {
            if tokio::time::Instant::now() >= open_deadline {
                return Err(RuntimeError::PathOpenTimedOut);
            }
            let expected_path_instance_id = self
                .runtime
                .state
                .path_instance_id(UnderlayProtocol::Udp, self.runtime.path_index);
            let connection =
                match tokio::time::timeout_at(open_deadline, self.ensure_connection(open_deadline))
                    .await
                    .map_err(|_| RuntimeError::PathOpenTimedOut)
                    .and_then(|result| result)
                {
                    Ok(connection) => connection,
                    Err(source) => {
                        if client_udp_datagram_acquisition_error_has_health_authority(&source) {
                            self.runtime
                                .state
                                .mark_udp_path_establishment_failure_if_current(
                                    self.runtime.path_index,
                                    expected_path_instance_id,
                                );
                        }
                        return Err(source);
                    }
                };
            let path_instance_id = connection.path_instance_id;
            let result = tokio::time::timeout_at(
                open_deadline,
                open_client_udp_datagram_stream(connection, self.runtime.clone()),
            )
            .await
            .map_err(|_| RuntimeError::PathOpenTimedOut)
            .and_then(|result| result);
            match result {
                Ok(stream) => {
                    #[cfg(test)]
                    self.pause_accepted_open_for_test(
                        ClientUdpAcceptedOpenKind::Datagram,
                        path_instance_id,
                    )
                    .await;
                    let committed = tokio::time::timeout_at(
                        open_deadline,
                        self.try_commit_opened_instance(path_instance_id),
                    )
                    .await;
                    let commit_timed_out = match committed {
                        Ok(true) => return Ok(stream),
                        Ok(false) => false,
                        Err(_) => true,
                    };
                    stream.retire_uncommitted();
                    if commit_timed_out {
                        return Err(RuntimeError::PathOpenTimedOut);
                    }
                    if attempt + 1 < MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS {
                        continue;
                    }
                    return Err(RuntimeError::ReliablePathRetired);
                }
                Err(source) => {
                    let disposition = self
                        .settle_established_error(path_instance_id, &source)
                        .await;
                    if disposition == ClientUdpErrorDisposition::CarrierLifetime
                        && attempt + 1 < MAX_CLIENT_UDP_EXACT_OPEN_ATTEMPTS
                    {
                        continue;
                    }
                    return Err(source);
                }
            }
        }
        unreachable!("bounded QUIC Product datagram-open attempts return from the loop")
    }

    pub(in crate::runtime) async fn open_ip_tunnel_attachment(
        &self,
        tunnel_id: crate::protocol::IpTunnelId,
        open_deadline: tokio::time::Instant,
    ) -> Result<super::ip_tunnel::ClientUdpIpTunnelOpenOutcome, RuntimeError> {
        let open = async {
            let connection = self.ensure_connection(open_deadline).await?;
            let path_instance_id = connection.path_instance_id;
            let connection_lifetime = connection.connection.clone();
            match open_client_udp_ip_tunnel(connection, self.runtime.clone(), tunnel_id).await {
                Ok(attachment) => Ok(attachment),
                Err(err)
                    if client_udp_native_close_authorizes_retry(
                        connection_lifetime.is_closed(),
                        &err,
                    ) =>
                {
                    self.drop_failed_connection_instance(path_instance_id).await;
                    let connection = self.ensure_connection(open_deadline).await?;
                    open_client_udp_ip_tunnel(connection, self.runtime.clone(), tunnel_id).await
                }
                Err(err) => Err(err),
            }
        };
        tokio::time::timeout_at(open_deadline, open)
            .await
            .map_err(|_| RuntimeError::PathOpenTimedOut)?
    }

    async fn ensure_connection(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<ClientUdpCarrierInstance, RuntimeError> {
        Ok(self.ensure_connection_with_status(open_deadline).await?.0)
    }

    async fn ensure_connection_with_status(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<(ClientUdpCarrierInstance, bool), RuntimeError> {
        self.ensure_connection_with_status_inner(open_deadline, ClientUdpEnsureMode::Demand)
            .await?
            .ok_or(RuntimeError::ReliablePathSessionClosed)
    }

    async fn ensure_connection_with_status_inner(
        &self,
        open_deadline: tokio::time::Instant,
        mode: ClientUdpEnsureMode,
    ) -> Result<Option<(ClientUdpCarrierInstance, bool)>, RuntimeError> {
        self.runtime.state.session_lifecycle().ensure_active()?;
        // Keep this claim storage older than the owner guard: on cancellation
        // or failure the exact owner mutex is released before Drop advertises
        // the still-vacant slot to reconciliation.
        let mut candidate_claim: Option<ClientUdpCandidateClaim>;
        let mut current = self.owner.connection.lock().await;
        self.runtime.state.session_lifecycle().ensure_active()?;
        if let Some(failed) = current
            .as_ref()
            .filter(|connection| connection.carrier.connection.is_closed())
            .map(|connection| connection.carrier.path_instance_id)
            && self.retire_connection_owner_locked(&mut current, failed)
        {
            self.owner.publish_reconciliation_change();
        }
        if let Some(connection) = current.as_ref() {
            return self
                .runtime
                .state
                .session_lifecycle()
                .commit_if_active(|| Some((connection.carrier.clone(), false)))
                .map_err(RuntimeError::RemoteClosed);
        }
        if !carrier_path_instance_identity_is_available() {
            return Err(RuntimeError::ExactIdentityExhausted);
        }
        if matches!(mode, ClientUdpEnsureMode::Reconciliation)
            && self.owner.vacancy_not_before() > tokio::time::Instant::now()
        {
            return Ok(None);
        }
        let probe_trigger = match mode {
            ClientUdpEnsureMode::Probe(trigger, _) => Some(trigger),
            ClientUdpEnsureMode::Reconciliation => Some(WebhookProbeTrigger::Reconcile),
            ClientUdpEnsureMode::Demand => None,
        };
        let expected_probe_path_instance_id = match mode {
            ClientUdpEnsureMode::Probe(_, expected) => expected,
            ClientUdpEnsureMode::Demand | ClientUdpEnsureMode::Reconciliation => None,
        };
        let mut probe_attempt = probe_trigger.and_then(|trigger| {
            self.runtime.state.begin_background_probe(
                UnderlayProtocol::Udp,
                self.runtime.path_index,
                trigger,
            )
        });
        candidate_claim = Some(ClientUdpCandidateClaim::new(self.owner.clone()));
        let mut pending = match connect_client_udp_path(&self.runtime, open_deadline).await {
            Ok(pending) => Some(pending),
            Err(error) => {
                let applied = matches!(mode, ClientUdpEnsureMode::Probe(_, _))
                    && client_udp_endpoint_error_has_health_authority(&error)
                    && self
                        .runtime
                        .state
                        .mark_udp_path_establishment_failure_if_current(
                            self.runtime.path_index,
                            expected_probe_path_instance_id,
                        );
                if let Some(probe_attempt) = probe_attempt.take() {
                    probe_attempt.finish("failure", applied);
                }
                return Err(error);
            }
        };
        let carrier = pending
            .as_ref()
            .expect("new QUIC carrier awaits owner publication")
            .carrier
            .clone();
        let peer_usage = pending
            .as_ref()
            .expect("new QUIC carrier awaits health publication")
            .peer_usage;
        let native_capacity_epoch = carrier.connection.native_capacity_epoch();
        let published = self
            .runtime
            .state
            .session_lifecycle()
            .commit_if_active(|| {
                self.runtime.state.publish_udp_peer_path_usage_committed(
                    self.runtime.path_index,
                    carrier.path_id,
                    carrier.path_instance_id,
                    native_capacity_epoch,
                    0,
                    peer_usage,
                    pending
                        .as_ref()
                        .expect("pending UDP candidate retains local address")
                        .validated_peer
                        .map(|(revision, _)| revision)
                        .unwrap_or_default(),
                    pending
                        .as_ref()
                        .expect("pending UDP candidate retains local address")
                        .local_addr,
                    pending
                        .as_ref()
                        .expect("pending UDP candidate retains validated peer")
                        .validated_peer
                        .map(|(_, peer)| peer),
                    || !carrier.connection.is_closed(),
                    || {
                        let mut connection = pending
                            .take()
                            .expect("new QUIC carrier awaits owner publication");
                        connection._authenticated_carrier =
                            Some(self.runtime.authenticated_carriers.register());
                        *current = Some(connection);
                    },
                )
            })
            .map_err(RuntimeError::RemoteClosed)?;
        if !published {
            if let Some(probe_attempt) = probe_attempt.take() {
                probe_attempt.finish("success", false);
            }
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        current
            .as_mut()
            .expect("published QUIC carrier has one physical owner")
            .start_background_tasks(&self.runtime, Arc::downgrade(&self.owner));
        candidate_claim
            .as_mut()
            .expect("new QUIC carrier owns an unpublished candidate claim")
            .commit();
        if let Some(probe_attempt) = probe_attempt.take() {
            probe_attempt.finish("success", true);
        }
        Ok(Some((carrier, true)))
    }

    fn retire_connection_owner_locked(
        &self,
        current: &mut Option<ClientUdpPathConnection>,
        failed: CarrierPathInstanceId,
    ) -> bool {
        retire_client_udp_connection_owner_locked(&self.runtime, &self.owner, current, failed)
    }

    async fn retire_failed_connection_instance(&self, failed: CarrierPathInstanceId) -> bool {
        let mut current = self.owner.connection.lock().await;
        let retired = self.retire_connection_owner_locked(&mut current, failed);
        drop(current);
        if retired {
            self.owner.publish_reconciliation_change();
        }
        retired
    }

    /// Compatibility path for IP-tunnel open, whose settlement remains
    /// outside C4. It retains the released exact-instance health publication.
    async fn drop_failed_connection_instance(&self, failed: CarrierPathInstanceId) {
        self.retire_failed_connection_instance(failed).await;
    }

    pub(in crate::runtime) async fn settle_established_error(
        &self,
        path_instance_id: CarrierPathInstanceId,
        source: &RuntimeError,
    ) -> ClientUdpErrorDisposition {
        let disposition = client_udp_error_disposition(source);
        self.settle_established_disposition(path_instance_id, disposition)
            .await
    }

    pub(in crate::runtime) async fn settle_established_disposition(
        &self,
        path_instance_id: CarrierPathInstanceId,
        disposition: ClientUdpErrorDisposition,
    ) -> ClientUdpErrorDisposition {
        match disposition {
            ClientUdpErrorDisposition::Session => {}
            ClientUdpErrorDisposition::CarrierLifetime => {
                self.retire_failed_connection_instance(path_instance_id)
                    .await;
            }
            ClientUdpErrorDisposition::Operation => {
                let physically_closed = {
                    let current = self.owner.connection.lock().await;
                    current.as_ref().is_some_and(|connection| {
                        connection.carrier.path_instance_id == path_instance_id
                            && connection.carrier.connection.is_closed()
                    })
                };
                if physically_closed {
                    // Physical closure is independent exact-instance
                    // evidence. It may retire N, but it cannot change this
                    // operation-local Product disposition or authorize retry.
                    self.retire_failed_connection_instance(path_instance_id)
                        .await;
                }
            }
        }
        disposition
    }

    async fn try_commit_opened_instance(&self, path_instance_id: CarrierPathInstanceId) -> bool {
        let current = self.owner.connection.lock().await;
        let Some(connection) = current.as_ref().filter(|connection| {
            connection.carrier.path_instance_id == path_instance_id
                && !connection.carrier.connection.is_closed()
        }) else {
            return false;
        };
        debug_assert_eq!(connection.carrier.path_instance_id, path_instance_id);
        self.runtime.state.try_commit_path_instance(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: self.runtime.path_index,
            },
            path_instance_id,
        )
    }

    #[cfg(test)]
    fn set_retryable_open_failure_hook(&self, hook: Option<ClientUdpRetryableOpenFailureTestHook>) {
        *self
            .retryable_open_failure_hook
            .lock()
            .expect("client QUIC open-failure hook lock") = hook;
    }

    #[cfg(test)]
    async fn pause_retryable_open_failure_for_test(&self, opened: CarrierPathInstanceId) {
        let hook = self
            .retryable_open_failure_hook
            .lock()
            .expect("client QUIC open-failure hook lock")
            .clone();
        if let Some(hook) = hook {
            let _ = hook.reached.send(opened);
            hook.resume.notified().await;
        }
    }

    #[cfg(test)]
    fn set_accepted_open_hook(&self, hook: Option<ClientUdpAcceptedOpenTestHook>) {
        *self
            .accepted_open_hook
            .lock()
            .expect("client QUIC accepted-open hook lock") = hook;
    }

    #[cfg(test)]
    async fn pause_accepted_open_for_test(
        &self,
        kind: ClientUdpAcceptedOpenKind,
        path_instance_id: CarrierPathInstanceId,
    ) {
        let hook = self
            .accepted_open_hook
            .lock()
            .expect("client QUIC accepted-open hook lock")
            .take();
        if let Some(hook) = hook {
            let _ = hook.reached.send((kind, path_instance_id));
            hook.resume.notified().await;
        }
    }

    pub(in crate::runtime) async fn wait_for_connection_instance_change(
        &self,
        previous: CarrierPathInstanceId,
    ) {
        let connection = {
            let current = self.owner.connection.lock().await;
            match current.as_ref() {
                Some(connection) if connection.carrier.path_instance_id == previous => {
                    connection.carrier.connection.clone()
                }
                _ => return,
            }
        };
        connection.wait_closed().await;
    }
}

fn retire_client_udp_connection_owner_locked(
    runtime: &ClientUdpPathSessionRuntime,
    owner: &ClientUdpPathOwner,
    current: &mut Option<ClientUdpPathConnection>,
    failed: CarrierPathInstanceId,
) -> bool {
    if !current
        .as_ref()
        .is_some_and(|connection| connection.carrier.path_instance_id == failed)
    {
        return false;
    }
    let retry_interval = runtime
        .state
        .udp_path_owner_reconciliation_interval_for_instance(runtime.path_index, failed);
    let mut retired = None;
    runtime
        .state
        .settle_udp_path_instance_failure(runtime.path_index, failed, || {
            retired = current.take();
        });
    let Some(connection) = retired else {
        return false;
    };

    // Release the exact owner's authentication and diagnostic registrations
    // before advertising the vacancy to a successor. The detached native-close
    // observer is instance-fenced, so a delayed N callback cannot reach N+1.
    drop(connection);
    owner.set_vacancy(retry_interval, tokio::time::Instant::now());
    true
}

async fn retire_closed_client_udp_connection_owner(
    runtime: ClientUdpPathSessionRuntime,
    owner: Weak<ClientUdpPathOwner>,
    failed: CarrierPathInstanceId,
) {
    let Some(owner) = owner.upgrade() else {
        return;
    };
    let mut current = owner.connection.lock().await;
    let exact_native_close = current.as_ref().is_some_and(|connection| {
        connection.carrier.path_instance_id == failed && connection.carrier.connection.is_closed()
    });
    let retired = exact_native_close
        && retire_client_udp_connection_owner_locked(&runtime, &owner, &mut current, failed);
    drop(current);
    if retired {
        owner.publish_reconciliation_change();
    }
}

#[derive(Clone)]
pub(in crate::runtime) struct ClientUdpPathSessionRuntime {
    pub(in crate::runtime) paths: Arc<Vec<PathSpec>>,
    pub(in crate::runtime) config_index: usize,
    pub(in crate::runtime) path_index: usize,
    pub(in crate::runtime) carrier_identity: CarrierPathIdentity,
    pub(in crate::runtime) session_id: SessionId,
    pub(in crate::runtime) security: Arc<Vec<ClientSecurityConfig>>,
    pub(in crate::runtime) candidate_selector: QuicCandidateSelector,
    pub(in crate::runtime) tls: Arc<Vec<TcpClientTlsConfig>>,
    pub(in crate::runtime) codec_limits: CodecLimits,
    pub(in crate::runtime) mux_limits: MuxLimits,
    pub(in crate::runtime) stream_frame_queue: usize,
    pub(in crate::runtime) state: Arc<ClientPathState>,
    pub(in crate::runtime) carrier_network: Arc<dyn CarrierNetworkProvider>,
    pub(in crate::runtime) peer_status: PeerStatusBroker,
    pub(in crate::runtime) peer_status_snapshot: PeerStatusSnapshotSource,
    pub(in crate::runtime) authenticated_carriers:
        crate::runtime::path::AuthenticatedCarrierInventory,
    pub(in crate::runtime) ip_tunnels: crate::runtime::tun_l3::ClientIpTunnelHub,
    pub(in crate::runtime) reconciliation: Arc<ClientUdpCarrierReconciliation>,
}

impl ClientUdpPathSessionRuntime {
    fn configured_member_slot(&self) -> crate::protocol::ConfiguredMemberSlot {
        crate::protocol::ConfiguredMemberSlot(
            u16::try_from(self.path_index)
                .expect("validated QUIC configured-member inventory fits the wire slot"),
        )
    }

    pub(in crate::runtime) fn path(&self) -> &PathSpec {
        self.paths
            .get(self.config_index)
            .expect("UDP session path inventory matches its index")
    }

    pub(in crate::runtime) fn security(&self) -> &ClientSecurityConfig {
        self.security
            .get(self.config_index)
            .expect("UDP session security inventory matches its index")
    }

    pub(in crate::runtime) fn tls(&self) -> &TcpClientTlsConfig {
        self.tls
            .get(self.config_index)
            .expect("UDP session TLS identity inventory matches its index")
    }
}

#[derive(Clone)]
pub(super) struct ClientUdpCarrierInstance {
    pub(super) connection: UdpPathConnection,
    pub(super) path_id: PathId,
    pub(super) path_instance_id: CarrierPathInstanceId,
}

struct ClientUdpPathConnection {
    endpoint: UdpPathEndpoint,
    carrier: ClientUdpCarrierInstance,
    // Drop closes Native and aborts its children before this lease is released.
    _path_id_reservation: ClientUdpPathIdReservation,
    peer_usage: PathUsage,
    local_addr: Option<std::net::SocketAddr>,
    validated_peer: Option<(u64, std::net::SocketAddr)>,
    _authenticated_carrier: Option<crate::runtime::path::AuthenticatedCarrierRegistration>,
    startup: Option<ClientUdpPathConnectionStartup>,
    metrics_task: Option<tokio::task::JoinHandle<()>>,
    control_task: Option<tokio::task::JoinHandle<()>>,
    port_migration_task: Option<tokio::task::JoinHandle<()>>,
    address_task: Option<tokio::task::JoinHandle<()>>,
}

struct ClientUdpPathConnectionStartup {
    control_send: UdpPathSendStream,
    control_recv: UdpPathRecvStream,
    canonical_remote: std::net::SocketAddr,
}

impl ClientUdpPathConnection {
    /// Starts exact-instance observers only after the physical owner and its
    /// health identity are atomically visible. The caller still holds the
    /// connection-owner mutex, so no Product open can overtake startup.
    fn start_background_tasks(
        &mut self,
        runtime: &ClientUdpPathSessionRuntime,
        owner: Weak<ClientUdpPathOwner>,
    ) {
        let ClientUdpPathConnectionStartup {
            control_send,
            control_recv,
            canonical_remote,
        } = self
            .startup
            .take()
            .expect("new QUIC carrier starts its observers exactly once");
        let path_instance_id = self.carrier.path_instance_id;
        let path_id = self.carrier.path_id;
        let connection = self.carrier.connection.clone();
        debug_assert!(self._authenticated_carrier.is_some());
        let retirement = runtime.state.session_retirement();
        let lifecycle_connection = connection.clone();
        let lifecycle_runtime = runtime.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _reason = retirement.wait() => {
                    lifecycle_connection.close();
                }
                _ = lifecycle_connection.wait_closed() => {}
            }
            retire_closed_client_udp_connection_owner(lifecycle_runtime, owner, path_instance_id)
                .await;
        });
        self.metrics_task = Some(spawn_client_udp_path_metrics(
            runtime.clone(),
            connection.clone(),
            path_id,
            path_instance_id,
        ));
        if runtime.state.webhook_wants_validated_addresses()
            && let Some((revision, _)) = self.validated_peer
        {
            self.address_task = Some(spawn_client_udp_validated_address_observer(
                runtime.clone(),
                connection.clone(),
                path_instance_id,
                revision,
            ));
        }
        let peer_status = runtime
            .peer_status
            .register_path(
                runtime.session_id,
                UnderlayProtocol::Udp,
                path_id,
                runtime.config_index,
                Some(connection.remote_address().port()),
            )
            .with_path_instance_id(path_instance_id);
        let path_metadata = peer_status
            .path_metadata_handle()
            .expect("QUIC peer-status registration has path metadata");
        let control_connection = connection.clone();
        let control_runtime = runtime.clone();
        self.control_task = Some(tokio::spawn(async move {
            if let Err(err) = run_client_udp_control_stream(
                control_send,
                control_recv,
                peer_status,
                control_runtime,
            )
            .await
            {
                warn_unexpected_udp_runtime_error("client QUIC control stream failed", &err);
                control_connection.close();
            }
        }));
        self.port_migration_task = runtime.path().port_hop_interval().map(|interval| {
            spawn_client_udp_port_migration(
                runtime.clone(),
                self.endpoint.clone(),
                connection,
                canonical_remote,
                interval,
                path_metadata,
            )
        });
    }
}

fn spawn_client_udp_validated_address_observer(
    runtime: ClientUdpPathSessionRuntime,
    connection: UdpPathConnection,
    path_instance_id: CarrierPathInstanceId,
    initial_revision: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut revision = initial_revision;
        loop {
            let changed = tokio::select! {
                biased;
                _ = connection.wait_closed() => return,
                result = connection.connection.validated_remote_address_changed(revision) => result,
            };
            let Ok((next_revision, address)) = changed else {
                return;
            };
            if next_revision <= revision {
                continue;
            }
            let skipped_revisions = next_revision.saturating_sub(revision).saturating_sub(1);
            runtime.state.publish_validated_udp_peer_address(
                runtime.path_index,
                path_instance_id,
                next_revision,
                address,
                skipped_revisions,
            );
            revision = next_revision;
        }
    })
}

// The metrics loop holds a carrier clone, so the session must retire it explicitly.
impl Drop for ClientUdpPathConnection {
    fn drop(&mut self) {
        self.carrier.connection.close();
        if let Some(task) = self.metrics_task.take() {
            task.abort();
        }
        if let Some(task) = self.control_task.take() {
            task.abort();
        }
        if let Some(task) = self.port_migration_task.take() {
            task.abort();
        }
        if let Some(task) = self.address_task.take() {
            task.abort();
        }
    }
}

fn commit_client_native_health_projection<R>(
    authority: &crate::runtime::path::authority::NativeCarrierRateAuthorityHandle,
    shape: crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot,
    publish: impl FnOnce() -> R,
) -> Result<R, crate::runtime::path::authority::NativeCarrierRateAuthorityRuntimeError> {
    authority.commit_if_current(shape.stamp(), publish)
}

fn spawn_client_udp_path_metrics(
    runtime: ClientUdpPathSessionRuntime,
    connection: UdpPathConnection,
    _path_id: PathId,
    path_instance_id: CarrierPathInstanceId,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tracker = UdpPathMetricTracker::default();
        let Some(native_authority) = connection.native_rate_authority() else {
            connection.close();
            return;
        };
        let mut authority_changed = native_authority.accepted_change_cursor();
        #[cfg(feature = "lab-diagnostics")]
        let mut last_metrics_poll_at = None;
        let write_activity = connection.write_activity_notify();
        loop {
            let activity_started = write_activity.notified();
            tokio::pin!(activity_started);
            activity_started.as_mut().enable();
            if connection.is_closed() {
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "quic_carrier_closed",
                    format_args!(
                        "session_id={} path_index={} path_instance_id={:?} locally_closed={} reason={}",
                        runtime.session_id.0,
                        runtime.path_index,
                        path_instance_id,
                        connection.is_locally_closed(),
                        connection
                            .close_reason()
                            .unwrap_or_else(|| "unknown".to_string()),
                    ),
                );
                // The exact native-lifecycle observer owns the atomic
                // health+owner-slot transition and durable reconciliation
                // wake. Metrics are sampled evidence and must not race that
                // ownership transaction or clear its retry-clock inputs.
                return;
            }
            // Mark the current authority generation seen before sampling so an
            // advance captured by `tx_metrics()` does not trigger a redundant
            // immediate wake in the post-publish `select!`.
            let _ = *authority_changed.borrow_and_update();
            let (metrics, native_shape) = match connection.tx_metrics(&mut tracker) {
                Ok(sample) => sample,
                Err(error) if error.is_retryable_publication() => {
                    tokio::select! {
                        _ = authority_changed.changed() => {}
                        _ = tokio::time::sleep(crate::model::capacity::QUIC_TIMER_GRANULARITY) => {}
                    }
                    continue;
                }
                Err(_) => {
                    connection.close();
                    return;
                }
            };
            #[cfg(feature = "lab-diagnostics")]
            let metrics_poll_at = Instant::now();
            #[cfg(feature = "lab-diagnostics")]
            let poll_elapsed = last_metrics_poll_at
                .replace(metrics_poll_at)
                .map(|previous| metrics_poll_at.saturating_duration_since(previous))
                .unwrap_or_default();
            #[cfg(feature = "lab-diagnostics")]
            log_quic_ack_poll_diagnostics(
                runtime.session_id,
                _path_id,
                path_instance_id.as_u64(),
                metrics,
                poll_elapsed,
            );
            let projection = commit_client_native_health_projection(
                native_authority.as_ref(),
                native_shape,
                || {
                    // Lock order is Quinn activation fence -> central authority ->
                    // client path model. This closure performs no Quinn read.
                    runtime.state.mutate_path_model(
                        crate::model::path::RelayPathKey {
                            underlay: crate::protocol::UnderlayProtocol::Udp,
                            index: runtime.path_index,
                        },
                        |record| {
                            record.mark_quic_native_authority_metrics(
                                path_instance_id,
                                metrics,
                                native_shape,
                            );
                        },
                    )
                },
            );
            match projection {
                Ok(_) => {}
                Err(error) if error.is_retryable_publication() => continue,
                Err(_) => {
                    connection.close();
                    return;
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(quic_path_metrics_poll_interval(metrics)) => {}
                _ = &mut activity_started => {
                    // Wait up to one ACK interval unless the native rate
                    // authority already published a new revision requiring an
                    // immediate scheduling-shape refresh.
                    tokio::select! {
                        _ = tokio::time::sleep(quic_path_metrics_ack_interval(metrics)) => {}
                        _ = authority_changed.changed() => {}
                    }
                }
                _ = authority_changed.changed() => {}
            }
        }
    })
}

pub(in crate::runtime) struct ClientUdpDatagramStream {
    pub(in crate::runtime) send: UdpPathSendStream,
    pub(in crate::runtime) frames: crate::runtime::path::received::PathFrameReceiver<RuntimeError>,
    pub(in crate::runtime) runtime: ClientUdpPathSessionRuntime,
    pub(in crate::runtime) path_id: PathId,
    pub(in crate::runtime) path_instance_id: CarrierPathInstanceId,
}

impl ClientUdpDatagramStream {
    fn retire_uncommitted(self) {
        // No MPP datagram flow owns this request yet. Dropping both HTTP/3
        // halves closes only this request, and the receive-half drop retires
        // its native-datagram route; sibling requests retain the connection.
        drop(self);
    }
}

async fn connect_client_udp_path(
    runtime: &ClientUdpPathSessionRuntime,
    open_deadline: tokio::time::Instant,
) -> Result<ClientUdpPathConnection, RuntimeError> {
    runtime.state.session_lifecycle().ensure_active()?;
    if !carrier_path_instance_identity_is_available() {
        return Err(RuntimeError::ExactIdentityExhausted);
    }
    // One MPP attempt owns a label across address racing and authentication.
    // Only the winning Native connection authenticates it. Failed/cancelled
    // attempts return the lease; the cursor still advances past that attempt.
    let path_id_reservation =
        runtime
            .reconciliation
            .reserve_path_id()
            .ok_or(RuntimeError::Protocol(
                "client QUIC wire path ID capacity exhausted",
            ))?;
    let path_id = path_id_reservation.path_id;
    let connect = async {
        let remote_port = runtime.path().endpoint.ports().select().map_err(|error| {
            RuntimeError::Io(std::io::Error::other(format!(
                "could not select a carrier port for {}: {error}",
                runtime.path().endpoint.authority()
            )))
        })?;
        let resolved = runtime
            .carrier_network
            .resolve(CarrierResolutionRequest {
                path: runtime.path(),
                identity: runtime.carrier_identity,
                remote_port,
            })
            .await?;
        let resolved = crate::transport::validate_carrier_resolution_port(resolved, remote_port)?;
        let resolved = usable_udp_path_socket_addrs(runtime.path(), resolved)?;
        let mut remote_addrs = interleave_socket_addr_families(resolved)
            .into_iter()
            .take(MAX_QUIC_ADDRESS_ATTEMPTS)
            .collect::<VecDeque<_>>();
        let mut attempts = FuturesUnordered::new();
        let first_addr = remote_addrs
            .pop_front()
            .expect("resolver rejects an empty address set");
        attempts.push(connect_client_udp_addr(runtime, first_addr));
        let mut next_attempt_at = (!remote_addrs.is_empty())
            .then(|| next_quic_address_attempt_at(open_deadline, remote_addrs.len()));

        // A blackholed first DNS record must not consume the whole path budget.
        // Race establishment only; dropping the remaining futures closes losers.
        let mut last_error = None;
        let established = loop {
            let completed = if remote_addrs.is_empty() {
                attempts.next().await
            } else {
                tokio::select! {
                    biased;
                    completed = attempts.next() => completed,
                    _ = tokio::time::sleep_until(
                        next_attempt_at.expect("unstarted addresses have a launch time")
                    ) => {
                        if tokio::time::Instant::now() >= open_deadline {
                            return Err(RuntimeError::PathOpenTimedOut);
                        }
                        let remote_addr = remote_addrs
                            .pop_front()
                            .expect("address availability checked before stagger timer");
                        attempts.push(connect_client_udp_addr(runtime, remote_addr));
                        next_attempt_at = (!remote_addrs.is_empty()).then(|| {
                            next_quic_address_attempt_at(open_deadline, remote_addrs.len())
                        });
                        continue;
                    }
                }
            };
            match completed {
                Some(Ok(connection)) => break connection,
                Some(Err(err)) => {
                    last_error = Some(err);
                    tokio::task::yield_now().await;
                    if tokio::time::Instant::now() >= open_deadline {
                        return Err(RuntimeError::PathOpenTimedOut);
                    }
                    // A hard failure does not need the blackhole stagger.
                    if attempts.is_empty()
                        && let Some(remote_addr) = remote_addrs.pop_front()
                    {
                        attempts.push(connect_client_udp_addr(runtime, remote_addr));
                        next_attempt_at = (!remote_addrs.is_empty()).then(|| {
                            next_quic_address_attempt_at(open_deadline, remote_addrs.len())
                        });
                    }
                }
                None => {
                    return Err(last_error.unwrap_or(RuntimeError::Protocol(
                        "QUIC UDP path exhausted resolved socket addresses",
                    )));
                }
            }
        };
        drop(attempts);
        let EstablishedClientUdpPath {
            endpoint,
            connection,
            canonical_remote,
        } = established;

        // Address retry owns only carrier establishment. Authenticate exactly
        // once so a rejected MPP identity is never retried as a DNS decision.
        let (peer_usage, control_send, control_recv) =
            match perform_client_udp_path_handshake(&connection, runtime, path_id).await {
                Ok(handshake) => handshake,
                Err(RuntimeError::RemoteClosed(reason)) => {
                    let reason = runtime.state.session_lifecycle().retire(reason);
                    return Err(RuntimeError::RemoteClosed(reason));
                }
                Err(error) => return Err(error),
            };
        // Authentication fixes the MPP session before any Product can be
        // published. Native joins that session's poll/drop owner first.
        connection.bind_execution_domain(runtime.state.execution_domain())?;
        let path_instance_id =
            try_next_carrier_path_instance_id().ok_or(RuntimeError::ExactIdentityExhausted)?;
        connection
            .bind_native_rate_authority(
                crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
                    path_instance_id,
                    PathMetricDirection::ClientToServer,
                ),
                runtime.path().metadata.initial_rate,
            )
            .await
            .map_err(|_| {
                RuntimeError::Protocol("failed to bind client QUIC native rate authority")
            })?;
        let (local_addr, validated_peer) = if runtime.state.webhook_wants_carrier_details() {
            (
                endpoint.local_addr().ok(),
                connection.connection.validated_remote_address(),
            )
        } else {
            (None, None)
        };
        Ok(ClientUdpPathConnection {
            endpoint,
            carrier: ClientUdpCarrierInstance {
                connection,
                path_id,
                path_instance_id,
            },
            _path_id_reservation: path_id_reservation,
            peer_usage,
            local_addr,
            validated_peer,
            _authenticated_carrier: None,
            startup: Some(ClientUdpPathConnectionStartup {
                control_send,
                control_recv,
                canonical_remote,
            }),
            metrics_task: None,
            control_task: None,
            port_migration_task: None,
            address_task: None,
        })
    };
    let retirement = runtime.state.session_retirement().wait();
    tokio::pin!(retirement);
    let connect = tokio::time::timeout_at(open_deadline, connect);
    tokio::pin!(connect);
    tokio::select! {
        biased;
        reason = &mut retirement => Err(RuntimeError::RemoteClosed(reason)),
        result = &mut connect => {
            result.map_err(|_| RuntimeError::PathOpenTimedOut)?
        }
    }
}

struct EstablishedClientUdpPath {
    endpoint: UdpPathEndpoint,
    connection: UdpPathConnection,
    canonical_remote: std::net::SocketAddr,
}

async fn connect_client_udp_addr(
    runtime: &ClientUdpPathSessionRuntime,
    remote_addr: std::net::SocketAddr,
) -> Result<EstablishedClientUdpPath, RuntimeError> {
    // Each attempt needs its own family-correct, host-protected socket.
    let carrier = runtime
        .carrier_network
        .create_socket(CarrierSocketRequest {
            path: runtime.path(),
            identity: runtime.carrier_identity,
            remote_addr,
        })?;
    let endpoint = UdpPathEndpoint::bind_client(carrier, runtime).await?;
    let connection = endpoint.connect(remote_addr).await?;
    Ok(EstablishedClientUdpPath {
        endpoint,
        connection,
        canonical_remote: remote_addr,
    })
}

fn spawn_client_udp_port_migration(
    runtime: ClientUdpPathSessionRuntime,
    endpoint: UdpPathEndpoint,
    connection: UdpPathConnection,
    canonical_remote: std::net::SocketAddr,
    interval: Duration,
    path_metadata: PeerStatusPathMetadataHandle,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut current_port = canonical_remote.port();
        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = connection.wait_closed() => return,
            }
            if connection.is_closed() {
                return;
            }

            let previous_port = current_port;
            let selected_port = match runtime.path().endpoint.ports().select_other(previous_port) {
                Ok(port) => port,
                Err(err) => {
                    crate::observability::process_event!(
                        Warn,
                        "quic",
                        "carrier_port_migration_failed",
                        "QUIC carrier destination-port migration could not obtain OS entropy; \
                         group={}, path={}: {err}",
                        runtime.carrier_identity.group_ordinal,
                        runtime.carrier_identity.path_ordinal
                    );
                    continue;
                }
            };
            let selected_remote = std::net::SocketAddr::new(canonical_remote.ip(), selected_port);
            let socket = match runtime.carrier_network.create_socket(CarrierSocketRequest {
                path: runtime.path(),
                identity: runtime.carrier_identity,
                remote_addr: selected_remote,
            }) {
                Ok(socket) => socket,
                Err(err) => {
                    crate::observability::process_event!(
                        Warn,
                        "quic",
                        "carrier_port_migration_failed",
                        "QUIC carrier destination-port migration could not create a host-protected \
                         socket; group={}, path={}: {err}",
                        runtime.carrier_identity.group_ordinal,
                        runtime.carrier_identity.path_ordinal
                    );
                    continue;
                }
            };
            let migration = match endpoint.migrate_destination_port(
                socket,
                canonical_remote,
                selected_remote,
            ) {
                Ok(migration) => migration,
                Err(err) => {
                    crate::observability::process_event!(
                        Warn,
                        "quic",
                        "carrier_port_migration_failed",
                        "QUIC carrier destination-port migration failed; group={}, path={}: {err}",
                        runtime.carrier_identity.group_ordinal,
                        runtime.carrier_identity.path_ordinal
                    );
                    continue;
                }
            };
            tokio::select! {
                _ = migration => {}
                _ = connection.wait_closed() => return,
            }
            current_port = selected_port;
            let _ = path_metadata.set_active_port(selected_port);
            crate::observability::process_event!(
                Debug,
                "quic",
                "carrier_port_migrated",
                "QUIC carrier changed destination port without changing carrier identity; \
                 group={}, path={}, old_port={}, new_port={}",
                runtime.carrier_identity.group_ordinal,
                runtime.carrier_identity.path_ordinal,
                previous_port,
                selected_port,
            );
        }
    })
}

async fn perform_client_udp_path_handshake(
    connection: &UdpPathConnection,
    runtime: &ClientUdpPathSessionRuntime,
    path_id: PathId,
) -> Result<(PathUsage, UdpPathSendStream, UdpPathRecvStream), RuntimeError> {
    let (mut send, mut recv) = connection.open_bi().await?;
    send.set_traffic_class(TrafficClass::Control)?;
    let [session_hello, session_auth, path_join] = ClientPathAuthenticationFrames::for_session(
        runtime.security(),
        path_id,
        runtime.configured_member_slot(),
        UnderlayProtocol::Udp,
        runtime.session_id,
    )?
    .into_array();
    udp_path_write_frame(&mut send, &session_hello, runtime.codec_limits).await?;
    udp_path_write_frame(&mut send, &session_auth, runtime.codec_limits).await?;
    udp_path_write_frame(&mut send, &path_join, runtime.codec_limits).await?;
    udp_path_write_frame(
        &mut send,
        &Frame::PathStatus {
            path_id,
            sequence: 0,
            usage: if runtime.path().metadata.policy.backup {
                PathUsage::Backup
            } else {
                PathUsage::Available
            },
        },
        runtime.codec_limits,
    )
    .await?;
    let mut session_ready = false;
    let mut peer_usage = None;
    while !session_ready || peer_usage.is_none() {
        match udp_path_read_frame(&mut recv, runtime.codec_limits).await? {
            Frame::SessionReady => session_ready = true,
            Frame::PathStatus {
                path_id: status_path_id,
                sequence: 0,
                usage,
            } if status_path_id == path_id => peer_usage = Some(usage),
            Frame::PathStatus { .. } => {
                return Err(RuntimeError::Protocol(
                    "invalid UDP path usage advertisement",
                ));
            }
            Frame::SessionClose { reason } => {
                let reason = runtime.state.session_lifecycle().retire(reason);
                return Err(RuntimeError::RemoteClosed(reason));
            }
            _ => {
                return Err(RuntimeError::Protocol(
                    "unexpected UDP path handshake frame",
                ));
            }
        }
    }
    Ok((
        peer_usage.expect("path usage checked before handshake completion"),
        send,
        recv,
    ))
}

enum ClientUdpControlEvent {
    Frame(Result<Frame, RuntimeError>),
    Request(Option<u64>),
}

async fn run_client_udp_control_stream(
    mut send: UdpPathSendStream,
    mut recv: UdpPathRecvStream,
    mut peer_status: PeerStatusCarrier,
    runtime: ClientUdpPathSessionRuntime,
) -> Result<(), RuntimeError> {
    loop {
        let event = tokio::select! {
            frame = udp_path_read_frame(&mut recv, runtime.codec_limits) => {
                ClientUdpControlEvent::Frame(frame)
            }
            request_id = peer_status.recv_request() => {
                ClientUdpControlEvent::Request(request_id)
            }
        };
        let outgoing = match event {
            ClientUdpControlEvent::Frame(Ok(Frame::PeerStatusRequest { request_id })) => Some(
                peer_status.response_frame(request_id, runtime.codec_limits, || {
                    runtime.peer_status_snapshot.snapshot()
                }),
            ),
            ClientUdpControlEvent::Frame(Ok(Frame::PeerStatusResponse {
                request_id,
                code,
                paths,
            })) => {
                let _ = peer_status.receive_response(request_id, code, paths);
                None
            }
            ClientUdpControlEvent::Frame(Ok(Frame::SessionClose { reason })) => {
                let reason = runtime.state.session_lifecycle().retire(reason);
                return Err(RuntimeError::RemoteClosed(reason));
            }
            ClientUdpControlEvent::Frame(Ok(_)) => {
                return Err(RuntimeError::Protocol(
                    "unexpected QUIC UDP control stream frame",
                ));
            }
            // Pre-control peers finish the handshake stream; keep their product
            // connection usable and simply withdraw this diagnostic carrier.
            ClientUdpControlEvent::Frame(Err(RuntimeError::QuicCarrier(
                QuicCarrierError::StreamFinished,
            ))) => return Ok(()),
            ClientUdpControlEvent::Frame(Err(err)) => return Err(err),
            ClientUdpControlEvent::Request(Some(request_id)) => {
                Some(Frame::PeerStatusRequest { request_id })
            }
            ClientUdpControlEvent::Request(None) => return Ok(()),
        };
        if let Some(frame) = outgoing {
            udp_path_write_frame(&mut send, &frame, runtime.codec_limits).await?;
        }
    }
}

type ClientUdpNativePair = (UdpPathSendStream, UdpPathRecvStream);

struct ClientUdpSubmittedOpenHandoff {
    ordinary: ClientUdpNativePair,
    // Only successful first-MAX acceptance transfers its unopened repair pair.
    // Absence means that only the submitted ordinary request may retire.
    accepted_repair: Option<ClientUdpNativePair>,
}

/// Owns only a fully submitted OPEN/MAX, before first-MAX acceptance.
///
/// Cancellation transfers the ordinary pair once to its already-created
/// continuation. The unopened repair pair retains normal immediate native Drop;
/// it has no MPP repair OPEN whose ordering could require retention.
struct ClientUdpSubmittedOpen {
    ordinary: Option<ClientUdpNativePair>,
    repair: Option<ClientUdpNativePair>,
    handoff: Option<oneshot::Sender<ClientUdpSubmittedOpenHandoff>>,
}

impl ClientUdpSubmittedOpen {
    fn recv(&mut self) -> &mut UdpPathRecvStream {
        &mut self.ordinary.as_mut().expect("submitted ordinary pair").1
    }

    fn accept(mut self) -> Result<(), RuntimeError> {
        let ordinary = self.ordinary.take().expect("submitted ordinary pair");
        let repair = self.repair.take().expect("unopened repair pair");
        self.handoff
            .take()
            .expect("one submitted-open handoff")
            .send(ClientUdpSubmittedOpenHandoff {
                ordinary,
                accepted_repair: Some(repair),
            })
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)
    }
}

impl Drop for ClientUdpSubmittedOpen {
    fn drop(&mut self) {
        if let (Some(ordinary), Some(handoff)) = (self.ordinary.take(), self.handoff.take()) {
            // No task creation or I/O in Drop. If the exact native/session
            // lifetime already ended, the rejected message drops its pair.
            let _ = handoff.send(ClientUdpSubmittedOpenHandoff {
                ordinary,
                accepted_repair: None,
            });
        }
    }
}

// This is the single wire-open ownership envelope; grouping it would only move
// validation away from the protocol construction site.
#[allow(clippy::too_many_arguments)]
async fn open_client_udp_stream_on_connection(
    carrier: ClientUdpCarrierInstance,
    stream_id: StreamId,
    target: TargetAddr,
    lane: TrafficClass,
    initial_demand: StreamDemandHint,
    return_plan: crate::protocol::StreamReturnPlan,
    advertised_recv_max_offset: u64,
    runtime: ClientUdpPathSessionRuntime,
    terminal: crate::runtime::path::PendingStreamTerminal,
    initial: Option<&crate::runtime::path::InitialOpenBackend>,
    #[cfg(test)] pending_open_events: Option<ClientUdpPendingOpenEvents>,
) -> Result<OpenedReliableCarrierStream, RuntimeError> {
    // Validate this prerequisite before publishing an OPEN: a later local
    // rejection must not leave a submitted pair without its retirement owner.
    let native_rate_authority =
        carrier
            .connection
            .native_rate_authority()
            .ok_or(RuntimeError::Protocol(
                "client QUIC stream opened before native rate authority binding",
            ))?;
    let ((mut send, recv), repair) = carrier.connection.open_reliable_pair().await?;
    let parent_request_id = send.request_stream_id();
    send.set_traffic_class(lane)?;
    let open = Frame::OpenStream {
        stream_id,
        target,
        demand: initial_demand,
        return_plan,
    };
    udp_path_write_frame(&mut send, &open, runtime.codec_limits).await?;
    // Initial opens publish the logical receive owner's starting credit.
    // Attachments pass zero so accepting another carrier cannot widen the one
    // shared receive window.
    udp_path_write_frame(
        &mut send,
        &Frame::StreamMaxData {
            stream_id,
            max_offset: advertised_recv_max_offset,
        },
        runtime.codec_limits,
    )
    .await?;
    let (commands, mut receivers) = reliable_path_command_channels(udp_path_command_queue(
        runtime.mux_limits,
        runtime.codec_limits,
    ));
    let commands = commands
        .with_native_rate_authority(native_rate_authority)
        .for_new_attachment(stream_id);
    let stream_frame_queue =
        udp_reliable_stream_frame_queue(runtime.codec_limits, runtime.mux_limits);
    let (frames_tx, frames_rx) = mpsc::channel(stream_frame_queue);
    let stream_runtime = runtime.clone();
    let execution_domain = stream_runtime.state.execution_domain();
    let connection = carrier.connection.clone();
    let path_instance_id = carrier.path_instance_id;
    let retirement_commands = commands.clone();
    let stream_terminal = terminal.clone();
    let (handoff, transferred) = oneshot::channel();
    let mut submitted = ClientUdpSubmittedOpen {
        ordinary: Some((send, recv)),
        repair: Some(repair),
        handoff: Some(handoff),
    };
    #[cfg(test)]
    if let Some(events) = &pending_open_events {
        let _ = events.send((stream_id, ClientUdpPendingOpenEvent::Submitted));
    }
    tokio::spawn(execution_domain.wrap(async move {
        #[cfg(test)]
        let _exit = ClientUdpPendingOpenTaskExit {
            stream_id,
            events: pending_open_events.clone(),
        };
        #[cfg(test)]
        if let Some(events) = &pending_open_events {
            let _ = events.send((stream_id, ClientUdpPendingOpenEvent::ContinuationStarted));
        }
        let transferred = tokio::select! {
            biased;
            _ = stream_runtime.state.session_retirement().wait() => return,
            _ = connection.wait_closed() => return,
            result = transferred => match result {
                Ok(transferred) => transferred,
                Err(_) => return,
            },
        };
        let ((send, recv), (mut repair_send, repair_recv)) = match transferred.accepted_repair {
            Some(repair) => {
                #[cfg(test)]
                if let Some(events) = &pending_open_events {
                    let _ = events.send((stream_id, ClientUdpPendingOpenEvent::Accepted));
                }
                (transferred.ordinary, repair)
            }
            None => {
                let ordinary = transferred.ordinary;
                #[cfg(test)]
                if let Some(events) = &pending_open_events {
                    let _ = events.send((stream_id, ClientUdpPendingOpenEvent::Retiring));
                }
                if retirement_commands.retire_accepted_stream(stream_id).is_err() {
                    return;
                }
                drop(retirement_commands);
                let registration = ordinary.0.native_source_registration();
                // This drain claims through the same writer as the stream
                // actor, so it runs under the same rule P. The native driver
                // takes an owned actor, so the drain is boxed rather than
                // pinned here.
                let suspension = receivers.writer_suspension();
                let drain = Box::pin(super::client_writer::retire_submitted_client_udp_stream(
                    ordinary,
                    stream_id,
                    path_instance_id,
                    stream_runtime.codec_limits,
                    stream_runtime.mux_limits,
                    receivers,
                    frames_tx,
                    #[cfg(test)]
                    pending_open_events.clone(),
                ));
                let retirement =
                    super::driven::run_ordinary_source(registration, suspension.guard(drain));
                tokio::pin!(retirement);
                tokio::select! {
                    biased;
                    _ = stream_runtime.state.session_retirement().wait() => {}
                    _ = connection.wait_closed() => {}
                    result = &mut retirement => {
                        #[cfg(test)]
                        if let Some(events) = &pending_open_events {
                            let success = matches!(result, Ok(Ok(())));
                            let _ = events.send((stream_id, ClientUdpPendingOpenEvent::RetirementFinished(success)));
                        }
                        #[cfg(not(test))]
                        let _ = result;
                    }
                }
                return;
            }
        };
        drop(retirement_commands);
        let repair_commands = receivers.take_repair_receiver(stream_id);
        let repair = async {
            repair_send.set_traffic_class(TrafficClass::Control)?;
            udp_path_write_frame(
                &mut repair_send,
                &Frame::OpenStreamRepair {
                    stream_id,
                    parent_request_id,
                },
                stream_runtime.codec_limits,
            )
            .await?;
            super::repair::run_repair_channel(
                repair_send,
                repair_recv,
                repair_commands,
                stream_id,
                stream_runtime.codec_limits,
                |frame| async {
                    // Retired Product input is not a repair transport failure:
                    // the ordinary writer still owns queued FIN/detach work.
                    let _ = frames_tx.send(Ok(frame)).await;
                    Ok(())
                },
            )
            .await
        };
        let registration = send.native_source_registration();
        let ordinary = super::driven::run_ordinary_source(
            registration,
            run_client_udp_stream(
                send,
                recv,
                stream_id,
                stream_runtime.path_index,
                carrier.path_id,
                path_instance_id,
                stream_runtime.codec_limits,
                stream_runtime.mux_limits,
                stream_frame_queue,
                stream_runtime.state.clone(),
                receivers,
                frames_tx.clone(),
                Some(stream_terminal),
            ),
        );
        tokio::select! {
            biased;
            result = repair => {
                if let Err(error) = result {
                    let _ = frames_tx.send(Err(client_repair_attachment_error(error))).await;
                }
            }
            result = ordinary => {
                if let Err(error) = result {
                    let _ = frames_tx.send(Err(error)).await;
                }
            }
        }
    }));
    let path_id = carrier.path_id;
    // Both the submitted guard and its existing continuation owner are now
    // installed. A rejected publication must still transfer ordered retirement.
    if let Some(initial) = initial {
        initial.submitted()?;
    }
    let max_offset = read_client_udp_stream_open_accept(
        submitted.recv(),
        stream_id,
        runtime.path_index,
        carrier.path_instance_id,
        &runtime.state,
        path_id,
        runtime.codec_limits,
        &terminal,
        initial,
    )
    .await?;
    submitted.accept()?;
    let mut startup = path_startup_snapshot_for_instance(
        runtime.path(),
        path_id,
        carrier.path_instance_id,
        PathMetricDirection::ClientToServer,
    );
    startup.peer_usage = runtime
        .state
        .peer_path_usage(UnderlayProtocol::Udp, runtime.path_index);
    let opened = OpenedReliableCarrierStream {
        retirement: None,
        terminal: Some(terminal),
        terminal_owner: None,
        stream_id,
        path_instance_id: carrier.path_instance_id,
        max_offset,
        lane,
        underlay: UnderlayProtocol::Udp,
        max_frame_payload_bytes: udp_path_max_stream_payload_bytes(
            runtime.codec_limits,
            runtime.mux_limits,
        ),
        portable_startup: startup,
        startup,
        startup_native_window: None,
        startup_rate_lifetime: None,
        commands,
        mux_limits: runtime.mux_limits,
        frames: frames_rx,
    };
    Ok(opened.guard_retirement())
}

#[allow(clippy::too_many_arguments)]
async fn read_client_udp_stream_open_accept(
    recv: &mut UdpPathRecvStream,
    stream_id: StreamId,
    path_index: usize,
    path_instance_id: CarrierPathInstanceId,
    state: &ClientPathState,
    path_id: PathId,
    codec_limits: CodecLimits,
    terminal: &crate::runtime::path::PendingStreamTerminal,
    initial: Option<&crate::runtime::path::InitialOpenBackend>,
) -> Result<u64, RuntimeError> {
    loop {
        match udp_path_read_frame(recv, codec_limits).await? {
            Frame::StreamMaxData {
                stream_id: max_stream_id,
                max_offset,
            } if max_stream_id == stream_id => {
                if let Some(initial) = initial {
                    initial.admission()?;
                }
                return Ok(max_offset);
            }
            Frame::StreamReset {
                stream_id: reset_stream_id,
                reason,
            } if reset_stream_id == stream_id => {
                terminal.publish_reset(stream_id, reason);
                return Err(RuntimeError::RemoteReset(reason));
            }
            Frame::StreamDetach {
                stream_id: detached_stream_id,
            } if detached_stream_id == stream_id => {
                return Err(RuntimeError::ReliablePathAttachmentRefused);
            }
            Frame::PathStatus {
                path_id: status_path_id,
                sequence,
                usage,
            } => {
                let _ = apply_client_udp_path_status(
                    state,
                    path_index,
                    path_instance_id,
                    path_id,
                    status_path_id,
                    sequence,
                    usage,
                )?;
            }
            Frame::SessionReady => {}
            Frame::SessionClose { reason } => {
                let reason = state.session_lifecycle().retire(reason);
                return Err(RuntimeError::RemoteClosed(reason));
            }
            _ => {
                return Err(RuntimeError::Protocol(
                    "unexpected QUIC UDP path stream open frame",
                ));
            }
        }
    }
}

#[cfg(test)]
#[path = "tests_client.rs"]
mod tests;

async fn open_client_udp_datagram_stream(
    carrier: ClientUdpCarrierInstance,
    runtime: ClientUdpPathSessionRuntime,
) -> Result<ClientUdpDatagramStream, RuntimeError> {
    let (mut send, recv) = carrier.connection.open_bi().await?;
    send.set_traffic_class(TrafficClass::RealtimeDatagram)?;
    let frames = super::io::spawn_quic_path_reader_with_received(
        recv,
        runtime.codec_limits,
        runtime.stream_frame_queue,
    );
    Ok(ClientUdpDatagramStream {
        send,
        frames,
        path_id: carrier.path_id,
        path_instance_id: carrier.path_instance_id,
        runtime,
    })
}
