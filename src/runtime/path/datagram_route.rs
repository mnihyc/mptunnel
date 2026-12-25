//! Exact server UDP response provenance and bounded command publication.
//!
//! A registry registration is authority; an ingress snapshot is diagnostics.
//! This module is a child of ports so no backend identity is exposed elsewhere.

use super::super::commands::{
    ReliablePathFrameReservation, ServerDatagramPriorityQueue, ServerDatagramPrioritySlot,
    ServerDatagramWriteGuard,
};
use super::*;
use crate::model::timing::{PathTiming, PeerTiming, TransportTiming};
use crate::protocol::{DatagramFlowId, DatagramId, PathMetricDirection};
use crate::runtime::path::authority::NativeCarrierRateAuthorityHandle;
use crate::runtime::ready_queue::ReadyMembership;
use std::task::Waker;
use tokio::time::Instant;

/// Exact logical attachment custody. This marker owns no route, command queue,
/// native handle, payload or flow; its optional waker owns only a ReadyKey whose
/// queue reference is weak. Only last-strong destruction publishes retirement.
#[derive(Debug)]
pub(in crate::runtime) struct ServerDatagramAttachmentLifetime {
    retired_ready: Mutex<Option<Waker>>,
}

impl ServerDatagramAttachmentLifetime {
    pub(in crate::runtime) fn new() -> Arc<Self> {
        Arc::new(Self {
            retired_ready: Mutex::new(None),
        })
    }
}

impl Drop for ServerDatagramAttachmentLifetime {
    fn drop(&mut self) {
        // Arc's strong count is already zero. Exclusive inner destruction needs
        // no lifetime lock, and wake runs after taking the one metadata handle.
        // A preemption between strong zero and enqueue remains synchronous
        // destructor publication custody; it is not necessarily before an
        // owner sentinel. Never defer this wake to another task or callback.
        let ready = self
            .retired_ready
            .get_mut()
            .expect("datagram attachment retirement registration")
            .take();
        if let Some(ready) = ready {
            ready.wake();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramRetirementRegistrationError {
    Retired,
    AlreadyRegistered,
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramFlowAuthority {
    owner: ServerStreamPort,
    session_id: SessionId,
    flow_id: DatagramFlowId,
    incarnation: Arc<()>,
    execution_domain: quinn::ExecutionDomain,
    retired: Arc<AtomicBool>,
    session_retirement: ServerSessionRetirement,
}

impl ServerDatagramFlowAuthority {
    /// Only the target registry calls this after choosing its exact slot.
    /// Opening and Active retain the same slot-minted incarnation token.
    pub(in crate::runtime) fn for_slot(
        owner: &ServerStreamPort,
        session_id: SessionId,
        flow_id: DatagramFlowId,
        incarnation: Arc<()>,
        retired: Arc<AtomicBool>,
        session_retirement: ServerSessionRetirement,
        execution_domain: quinn::ExecutionDomain,
    ) -> Result<Self, RuntimeError> {
        if !execution_domain.same_domain(&owner.session_execution_domain(session_id)?)
            || !session_retirement.same_epoch(&owner.session_retirement(session_id)?)
        {
            return Err(RuntimeError::Protocol(
                "datagram flow session epoch changed",
            ));
        }
        Ok(Self {
            owner: owner.clone(),
            session_id,
            flow_id,
            incarnation,
            execution_domain,
            retired,
            session_retirement,
        })
    }

    pub(in crate::runtime) fn same_flow(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner.backend, &other.owner.backend)
            && self.owner.owner_token == other.owner.owner_token
            && self.session_id == other.session_id
            && self.flow_id == other.flow_id
            && Arc::ptr_eq(&self.incarnation, &other.incarnation)
            && self.execution_domain.same_domain(&other.execution_domain)
            && Arc::ptr_eq(&self.retired, &other.retired)
            && self
                .session_retirement
                .same_epoch(&other.session_retirement)
    }

    pub(in crate::runtime) fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire) || self.session_retirement.is_retired()
    }

    pub(in crate::runtime) fn flow_id(&self) -> DatagramFlowId {
        self.flow_id
    }
}

/// Stable member identity is scoped by the authenticated flow/session.
/// It is not a configured peer group or proof of an independent WAN.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::runtime) struct ServerDatagramMember {
    pub(in crate::runtime) underlay: UnderlayProtocol,
    pub(in crate::runtime) slot: ConfiguredMemberSlot,
}

/// Non-owning authenticated path capability. Retaining a response or OPEN
/// cannot keep a retired physical registration alive.
#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramCarrierAuthority {
    owner: ServerStreamPort,
    registration: Weak<ServerCarrierPathRegistrationInner>,
    identity: ServerCarrierPathIdentity,
    member: ServerDatagramMember,
    native_clock: Weak<NativeCarrierRateAuthorityHandle>,
    policy: PathPolicy,
    prior: PeerTiming,
    session_retirement: ServerSessionRetirement,
    apply: ServerCarrierPathApplyAuthority,
}

impl ServerStreamPort {
    #[cfg(test)]
    pub(in crate::runtime) fn datagram_carrier_for_test(
        &self,
        registration: &ServerCarrierPathRegistration,
        commands: ReliablePathCommandSender,
    ) -> ServerDatagramCarrierContext {
        self.datagram_carrier_authority(registration)
            .unwrap()
            .bind_commands(commands)
    }

    /// Actual QUIC producer bridge for shared-owner integration fixtures.
    /// A missing/wrong registry or underlay fails through the production bind;
    /// this helper never fabricates geometry or native refusal evidence.
    #[cfg(test)]
    pub(in crate::runtime) fn datagram_quic_carrier_for_test(
        &self,
        registration: &ServerCarrierPathRegistration,
        commands: ReliablePathCommandSender,
        source: crate::transport::quic::DatagramResponseSource,
    ) -> ServerDatagramCarrierContext {
        self.datagram_carrier_authority(registration)
            .expect("actual test QUIC registration authority")
            .bind_quic_commands(commands, source)
            .expect("actual test QUIC writer/source binding")
    }

    pub(in crate::runtime::path) fn datagram_carrier_authority(
        &self,
        registration: &ServerCarrierPathRegistration,
    ) -> Result<ServerDatagramCarrierAuthority, RuntimeError> {
        // Numeric identities can coincide in different registry owners. Check
        // the actual issuing backend before borrowing its apply authority.
        if !registration.belongs_to(self)
            || !Arc::ptr_eq(&registration.inner.backend, &self.backend)
        {
            return Err(RuntimeError::Protocol(
                "foreign datagram carrier registration",
            ));
        }
        let prior = registration.initial_metrics();
        Ok(ServerDatagramCarrierAuthority {
            owner: self.clone(),
            registration: Arc::downgrade(&registration.inner),
            identity: registration.inner.identity,
            member: ServerDatagramMember {
                underlay: registration.underlay(),
                slot: registration.configured_slot(),
            },
            native_clock: Weak::new(),
            policy: registration.local_policy(),
            prior: PeerTiming::prior(
                prior.map_or_else(crate::runtime::path::model::default_path_srtt_ms, |m| {
                    f64::from(m.srtt_us) / 1000.0
                }),
                prior.map_or(0.0, |m| f64::from(m.rttvar_us) / 1000.0),
            ),
            session_retirement: registration.session_retirement(),
            apply: registration.apply_authority(),
        })
    }
}

impl ServerDatagramCarrierAuthority {
    /// Bind identity once. The role is a reader of the registered
    /// metrics, never another publisher or an owner of the connection.
    pub(in crate::runtime::path) fn with_native_clock(
        mut self,
        clock: &Arc<NativeCarrierRateAuthorityHandle>,
    ) -> Result<Self, RuntimeError> {
        let scope = clock
            .stamp()
            .map_err(|_| RuntimeError::Protocol("unavailable datagram timing authority"))?
            .scope();
        if self.identity.underlay != UnderlayProtocol::Udp
            || scope.carrier_instance_id() != self.identity.path_instance_id
            || scope.direction() != PathMetricDirection::ServerToClient
        {
            return Err(RuntimeError::Protocol(
                "mismatched datagram timing authority",
            ));
        }
        self.native_clock = Arc::downgrade(clock);
        Ok(self)
    }

    /// Only the physical TCP actor binds a producer without native DATAGRAM
    /// geometry. Test-only modeled routes retain their explicit helper below.
    pub(in crate::runtime::path) fn bind_tcp_commands(
        self,
        commands: ReliablePathCommandSender,
    ) -> Result<ServerDatagramCarrierContext, RuntimeError> {
        if self.identity.underlay != UnderlayProtocol::Tcp {
            return Err(RuntimeError::Protocol(
                "TCP response producer requires TCP authority",
            ));
        }
        Ok(self.bind_response_commands(commands, None))
    }

    /// Called beside the actual QUIC writer queue construction. The transport
    /// minted geometry and logical view together from that same SendStream.
    pub(in crate::runtime::path) fn bind_quic_commands(
        self,
        commands: ReliablePathCommandSender,
        native: crate::transport::quic::DatagramResponseSource,
    ) -> Result<ServerDatagramCarrierContext, RuntimeError> {
        if self.identity.underlay != UnderlayProtocol::Udp {
            return Err(RuntimeError::Protocol(
                "QUIC response producer requires UDP authority",
            ));
        }
        Ok(self.bind_response_commands(commands, Some(native)))
    }

    #[cfg(test)]
    fn bind_commands(self, commands: ReliablePathCommandSender) -> ServerDatagramCarrierContext {
        // Scripted neutral fixtures have authentic registry/flow authority but
        // no actual native writer. They cannot supply native refusal evidence.
        self.bind_response_commands(commands, None)
    }

    fn bind_response_commands(
        self,
        commands: ReliablePathCommandSender,
        native: Option<crate::transport::quic::DatagramResponseSource>,
    ) -> ServerDatagramCarrierContext {
        ServerDatagramCarrierContext {
            inner: Arc::new(ServerDatagramCarrierContextInner {
                authority: self,
                commands,
                native,
            }),
        }
    }
}

struct ServerDatagramCarrierContextInner {
    authority: ServerDatagramCarrierAuthority,
    commands: ReliablePathCommandSender,
    native: Option<crate::transport::quic::DatagramResponseSource>,
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramCarrierContext {
    inner: Arc<ServerDatagramCarrierContextInner>,
}

impl ServerDatagramCarrierContext {
    /// Scripted target fixtures still accept the real carrier registration,
    /// session epoch/domain and command binding. This helper owns its strong
    /// registration until the synthetic accepted worker attachment is dropped.
    #[cfg(test)]
    pub(in crate::runtime) fn accept_for_test(
        &self,
        flow_id: DatagramFlowId,
        requests: mpsc::Sender<ServerDatagramWorkerMessage>,
        request_slots: Arc<tokio::sync::Semaphore>,
    ) -> AcceptedServerDatagramFlow {
        let authority = &self.inner.authority;
        let registration = ServerCarrierPathRegistration {
            inner: authority
                .registration
                .upgrade()
                .expect("live fixture carrier"),
        };
        // Old synthetic carriers bypassed HELLO's authenticated initial usage.
        // Supply that explicit fixture input only when it has never been set;
        // retain actual policy, retirement, and already supplied peer usage.
        if authority.owner.carrier_path_statuses(&[authority.identity])[0]
            .is_some_and(|status| status.usage.is_none())
        {
            authority
                .owner
                .record_peer_path_usage(&registration, 0, PathUsage::Available);
        }
        let retired = Arc::new(AtomicBool::new(false));
        let session_retirement = registration.session_retirement();
        let flow = ServerDatagramFlowAuthority::for_slot(
            &authority.owner,
            registration.session_id(),
            flow_id,
            Arc::new(()),
            retired.clone(),
            session_retirement.clone(),
            authority
                .owner
                .session_execution_domain(registration.session_id())
                .unwrap(),
        )
        .unwrap();
        let attachment = ServerDatagramAttachmentLifetime::new();
        let route = self.bind_flow(&flow, &attachment).unwrap();
        AcceptedServerDatagramFlow::holding(
            flow_id,
            requests,
            request_slots,
            crate::mux::MuxLimits::default().udp_payload_limit(),
            self.inner.commands.clone(),
            attachment,
            route,
            retired,
            session_retirement,
            registration,
        )
    }

    pub(in crate::runtime) fn bind_flow(
        &self,
        flow: &ServerDatagramFlowAuthority,
        attachment: &Arc<ServerDatagramAttachmentLifetime>,
    ) -> Result<ServerDatagramResponseRoute, ServerDatagramRouteRefusal> {
        let authority = &self.inner.authority;
        if !Arc::ptr_eq(&flow.owner.backend, &authority.owner.backend)
            || flow.owner.owner_token != authority.owner.owner_token
            || flow.session_id != authority.identity.session_id
            || !flow
                .session_retirement
                .same_epoch(&authority.session_retirement)
        {
            return Err(ServerDatagramRouteRefusal::WrongFlow);
        }
        if flow.is_retired() {
            return Err(ServerDatagramRouteRefusal::Retired);
        }
        let route = ServerDatagramResponseRoute {
            carrier: self.clone(),
            flow: flow.clone(),
            attachment: Arc::downgrade(attachment),
        };
        route.observe()?;
        Ok(route)
    }

    pub(in crate::runtime) fn open_request(
        &self,
        flow_id: DatagramFlowId,
        target: TargetAddr,
    ) -> Result<ServerDatagramOpenRequest, RuntimeError> {
        let registration = self
            .inner
            .authority
            .registration
            .upgrade()
            .map(|inner| ServerCarrierPathRegistration { inner })
            .ok_or(RuntimeError::ReliablePathRetired)?;
        if registration.session_retirement().is_retired() {
            return Err(RuntimeError::ReliablePathRetired);
        }
        let ingress = registration.mpp_ingress().ok_or(RuntimeError::Protocol(
            "datagram carrier is missing its authenticated socket peer",
        ))?;
        Ok(ServerDatagramOpenRequest {
            session_id: registration.session_id(),
            principal_permit: registration.principal_permit().clone(),
            flow_id,
            target,
            commands: self.inner.commands.clone(),
            ingress,
            carrier: self.clone(),
        })
    }

    pub(in crate::runtime) fn same_commands(&self, commands: &ReliablePathCommandSender) -> bool {
        self.inner.commands.same_channel(commands)
    }
}

#[derive(Debug)]
pub(in crate::runtime) enum ServerDatagramRouteRefusal {
    WrongFlow,
    Retired,
    Ineligible,
    StaleAuthority,
    WrongTimingScope,
    Expired,
    QueueFull,
    QueueClosed,
    UnexpectedQueue(RuntimeError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramTimingSource {
    TcpMppPeer,
    QuicNative,
    StartupPrior,
}

/// An immutable timing observation from this route's original-sender scope.
/// There are deliberately no native rate, loss, or receipt-capacity fields.
/// Retain provenance with the frozen peer interval even when scheduling only
/// reads `peer`; producer contract tests inspect each scope and capture field.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ServerDatagramResponseTiming {
    #[allow(dead_code)]
    pub(in crate::runtime) carrier: ServerCarrierPathIdentity,
    #[allow(dead_code)]
    pub(in crate::runtime) direction: PathMetricDirection,
    #[allow(dead_code)]
    pub(in crate::runtime) source: ServerDatagramTimingSource,
    pub(in crate::runtime) peer: PeerTiming,
    #[allow(dead_code)]
    pub(in crate::runtime) captured_at: Instant,
    #[allow(dead_code)]
    pub(in crate::runtime) native_stamp: Option<CarrierRateAuthorityStamp>,
}

fn response_timing(
    authority: &ServerDatagramCarrierAuthority,
    status: &ServerCarrierPathStatusSnapshot,
) -> Result<ServerDatagramResponseTiming, ServerDatagramRouteRefusal> {
    let (peer, source, native_stamp) = match authority.identity.underlay {
        UnderlayProtocol::Tcp => match status.peer_timing {
            Some(peer) => (peer, ServerDatagramTimingSource::TcpMppPeer, None),
            None => (
                authority.prior,
                ServerDatagramTimingSource::StartupPrior,
                None,
            ),
        },
        UnderlayProtocol::Udp => match status.native_scheduling_shape {
            Some(shape) => {
                let scope = shape.stamp().scope();
                if scope.carrier_instance_id() != authority.identity.path_instance_id
                    || scope.direction() != PathMetricDirection::ServerToClient
                {
                    return Err(ServerDatagramRouteRefusal::WrongTimingScope);
                }
                let prior =
                    TransportTiming::prior(authority.prior.srtt_ms(), authority.prior.rttvar_ms());
                // The path can migrate before the metrics owner stages
                // the new shape. A cached sample on the same connection
                // then has no timing authority for this new response.
                let current = authority
                    .native_clock
                    .upgrade()
                    .is_some_and(|clock| clock.observes_timing_activation(shape.stamp()));
                let native = if current {
                    shape.transport_timing_or(prior)
                } else {
                    prior
                };
                (
                    PathTiming::quic(native).peer(),
                    if native.is_observed() {
                        ServerDatagramTimingSource::QuicNative
                    } else {
                        ServerDatagramTimingSource::StartupPrior
                    },
                    current.then_some(shape.stamp()),
                )
            }
            None => (
                authority.prior,
                ServerDatagramTimingSource::StartupPrior,
                None,
            ),
        },
    };
    Ok(ServerDatagramResponseTiming {
        carrier: authority.identity,
        direction: PathMetricDirection::ServerToClient,
        source,
        peer,
        captured_at: Instant::now(),
        native_stamp,
    })
}

/// Exact allocation identity within the already-authenticated flow owner.
/// A retained Weak prevents ABA without retaining the attachment itself.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ServerDatagramResponseAttachmentKey {
    attachment: Weak<ServerDatagramAttachmentLifetime>,
}
impl PartialEq for ServerDatagramResponseAttachmentKey {
    fn eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.attachment, &other.attachment)
    }
}
impl Eq for ServerDatagramResponseAttachmentKey {}
impl std::hash::Hash for ServerDatagramResponseAttachmentKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.attachment.as_ptr(), state);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramResponseSourceEnd {
    FlowRetired,
    AttachmentRetired,
    QuicLogicalClosed,
    QueueAdmissionClosed,
}

#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramResponseRoute {
    carrier: ServerDatagramCarrierContext,
    flow: ServerDatagramFlowAuthority,
    attachment: Weak<ServerDatagramAttachmentLifetime>,
}

impl ServerDatagramResponseRoute {
    /// Register this exact attachment's one owner membership. Duplicate Attach
    /// must reuse its existing inventory row; every second registration fails.
    /// This is lifetime metadata, not a route eligibility/publication permit.
    pub(in crate::runtime) fn register_retirement<K: Copy + Send + Sync + 'static>(
        &self,
        membership: &ReadyMembership<K>,
    ) -> Result<(), ServerDatagramRetirementRegistrationError> {
        use ServerDatagramRetirementRegistrationError as Error;
        let attachment = self.attachment.upgrade().ok_or(Error::Retired)?;
        let result = {
            let mut ready = attachment
                .retired_ready
                .lock()
                .expect("datagram attachment retirement registration");
            if ready.is_some() {
                Err(Error::AlreadyRegistered)
            } else {
                *ready = Some(Waker::from(membership.handle().clone()));
                Ok(())
            }
        };
        // This can be the final strong reference after concurrent caller Drop.
        // Release the mutex before allowing its synchronous terminal wake.
        drop(attachment);
        result
    }

    /// True only for this exact marker's strong-zero state. Physical, logical
    /// native and flow termination remain independent source_end/is_live facts.
    #[cfg(test)]
    pub(in crate::runtime) fn attachment_retired(&self) -> bool {
        self.attachment.strong_count() == 0
    }

    pub(in crate::runtime) fn attachment_key(&self) -> ServerDatagramResponseAttachmentKey {
        ServerDatagramResponseAttachmentKey {
            attachment: self.attachment.clone(),
        }
    }

    pub(in crate::runtime) fn native_encoding_geometry(
        &self,
    ) -> Option<&crate::transport::quic::NativeDatagramEncodingGeometry> {
        self.carrier
            .inner
            .native
            .as_ref()
            .map(|native| native.geometry())
    }

    /// Synchronous exact source evidence after a writer's definite Abandoned.
    /// This is not an endpoint-health verdict or another lifecycle subscription.
    pub(in crate::runtime) fn source_end(&self) -> Option<ServerDatagramResponseSourceEnd> {
        use ServerDatagramResponseSourceEnd as End;
        let authority = &self.carrier.inner.authority;
        if self.flow.is_retired() {
            return Some(End::FlowRetired);
        }
        if self.attachment.strong_count() == 0
            || authority.registration.strong_count() == 0
            || authority.apply.is_retired()
        {
            return Some(End::AttachmentRetired);
        }
        if self
            .carrier
            .inner
            .native
            .as_ref()
            .is_some_and(|native| native.is_terminal(self.flow.flow_id))
        {
            return Some(End::QuicLogicalClosed);
        }
        if !self.carrier.inner.commands.server_datagram_admission_open() {
            return Some(End::QueueAdmissionClosed);
        }
        None
    }

    /// Lifetime inventory is distinct from present eligibility. A live route
    /// remains discoverable while its state or authenticated usage is pending.
    /// Existing flow/attachment owner notifications cover their own lifetime.
    pub(in crate::runtime) fn is_live(&self) -> bool {
        let authority = &self.carrier.inner.authority;
        !self.flow.is_retired()
            && self.attachment.strong_count() > 0
            && authority.registration.strong_count() > 0
            && !authority.apply.is_retired()
    }

    /// Capture BEFORE observe(), then arm changed() if this carrier cannot
    /// currently serve retained work. Capturing after observe() could conceal
    /// the transition which made an earlier negative observation obsolete.
    /// This cursor is carrier-scoped; it does not authorize sending a response.
    pub(in crate::runtime) fn structural_cursor(
        &self,
    ) -> Result<ServerCarrierPathStructuralCursor, ServerCarrierPathStructuralEnd> {
        if !self.is_live() {
            return Err(ServerCarrierPathStructuralEnd::Retired);
        }
        self.carrier.inner.authority.apply.structural_cursor()
    }

    pub(in crate::runtime) fn flow(&self) -> &ServerDatagramFlowAuthority {
        &self.flow
    }
    pub(in crate::runtime) fn matches_lifetime(
        &self,
        retired: &Arc<AtomicBool>,
        session: &ServerSessionRetirement,
    ) -> bool {
        Arc::ptr_eq(&self.flow.retired, retired) && self.flow.session_retirement.same_epoch(session)
    }
    pub(in crate::runtime) fn identity(&self) -> ServerCarrierPathIdentity {
        self.carrier.inner.authority.identity
    }
    pub(in crate::runtime) fn member(&self) -> ServerDatagramMember {
        self.carrier.inner.authority.member
    }
    pub(in crate::runtime) fn same_attachment(
        &self,
        attachment: &Weak<ServerDatagramAttachmentLifetime>,
    ) -> bool {
        Weak::ptr_eq(&self.attachment, attachment)
    }
    pub(in crate::runtime) fn same_commands(&self, commands: &ReliablePathCommandSender) -> bool {
        self.carrier.same_commands(commands)
    }
    pub(in crate::runtime) fn priority_queue(&self) -> ServerDatagramPriorityQueue {
        self.carrier.inner.commands.datagram_priority_queue()
    }

    pub(in crate::runtime) fn observe(
        &self,
    ) -> Result<ServerDatagramRouteSnapshot<'_>, ServerDatagramRouteRefusal> {
        let authority = &self.carrier.inner.authority;
        if self.flow.is_retired()
            || self.attachment.strong_count() == 0
            || authority.registration.strong_count() == 0
        {
            return Err(ServerDatagramRouteRefusal::Retired);
        }
        let status = authority
            .owner
            .carrier_path_statuses(&[authority.identity])
            .into_iter()
            .next()
            .flatten()
            .ok_or(ServerDatagramRouteRefusal::Retired)?;
        if status.session_id != authority.identity.session_id
            || status.underlay != authority.identity.underlay
            || status.path_id != authority.identity.path_id
            || status.path_instance_id != authority.identity.path_instance_id
        {
            return Err(ServerDatagramRouteRefusal::StaleAuthority);
        }
        if status.policy.no_udp
            || status.policy.probe_only
            || matches!(
                status.state,
                PeerPathState::Draining | PeerPathState::Failed
            )
        {
            return Err(ServerDatagramRouteRefusal::Ineligible);
        }
        let usage = status.usage.ok_or(ServerDatagramRouteRefusal::Ineligible)?;
        Ok(ServerDatagramRouteSnapshot {
            route: self,
            eligibility_epoch: status
                .eligibility_epoch
                .ok_or(ServerDatagramRouteRefusal::StaleAuthority)?,
            tier: crate::scheduler::PathTier {
                backup: authority.policy.backup
                    || status.policy.backup
                    || usage == PathUsage::Backup,
                expensive: authority.policy.expensive || status.policy.expensive,
            },
            timing: response_timing(authority, &status)?,
            round_trip: status.peer_round_trip,
        })
    }

    /// The decode owner calls this only for inbound response feedback. A
    /// request-admission completion has no conversion into this capability.
    pub(in crate::runtime) fn response_feedback_source(
        &self,
    ) -> ServerDatagramResponseFeedbackSource {
        ServerDatagramResponseFeedbackSource {
            flow: self.flow.clone(),
            carrier: self.identity(),
            member: self.member(),
            attachment: self.attachment.clone(),
        }
    }
}

/// Positive receipt provenance survives physical/attachment retirement; it
/// can retire only this old flow generation, never a replacement or request.
#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramResponseFeedbackSource {
    flow: ServerDatagramFlowAuthority,
    // Positive feedback retains exact carrier/member provenance after their
    // retirement; flow matching does not promote it to replacement authority.
    #[allow(dead_code)]
    carrier: ServerCarrierPathIdentity,
    #[allow(dead_code)]
    member: ServerDatagramMember,
    attachment: Weak<ServerDatagramAttachmentLifetime>,
}

impl ServerDatagramResponseFeedbackSource {
    pub(in crate::runtime) fn attachment_key(&self) -> ServerDatagramResponseAttachmentKey {
        ServerDatagramResponseAttachmentKey {
            attachment: self.attachment.clone(),
        }
    }

    pub(in crate::runtime) fn matches_response(&self, flow: &ServerDatagramFlowAuthority) -> bool {
        self.flow.same_flow(flow)
    }
    #[cfg(test)]
    pub(in crate::runtime) fn carrier(&self) -> ServerCarrierPathIdentity {
        self.carrier
    }
    #[cfg(test)]
    pub(in crate::runtime) fn member(&self) -> ServerDatagramMember {
        self.member
    }
    #[cfg(test)]
    pub(in crate::runtime) fn same_attachment(&self, route: &ServerDatagramResponseRoute) -> bool {
        Weak::ptr_eq(&self.attachment, &route.attachment)
    }
}

pub(in crate::runtime) struct ServerDatagramRouteSnapshot<'a> {
    route: &'a ServerDatagramResponseRoute,
    eligibility_epoch: u64,
    pub(in crate::runtime) tier: crate::scheduler::PathTier,
    pub(in crate::runtime) timing: ServerDatagramResponseTiming,
    pub(in crate::runtime) round_trip:
        Option<crate::runtime::path::peer_round_trip::PeerRoundTripObservation>,
}

impl<'a> ServerDatagramRouteSnapshot<'a> {
    pub(in crate::runtime) fn route(&self) -> &'a ServerDatagramResponseRoute {
        self.route
    }
    pub(in crate::runtime) fn service_confirmation(
        &self,
        probe: crate::runtime::path::proof::PeerProbeWindow,
    ) -> Option<crate::runtime::path::proof::PeerConfirmation> {
        let id = self.route.identity();
        if id.underlay != UnderlayProtocol::Tcp || id.path_instance_id != probe.instance {
            return None;
        }
        self.route.carrier.inner.commands.confirmation(probe)
    }

    pub(in crate::runtime) fn check_tcp_service(
        &self,
        max_payload: usize,
        budget: std::time::Duration,
    ) -> Option<crate::runtime::path::proof::PeerProbeWindow> {
        let id = self.route.identity();
        if id.underlay != UnderlayProtocol::Tcp {
            return None;
        }
        self.route.carrier.inner.commands.check_tcp_service(
            id.path_instance_id,
            id.path_id,
            max_payload,
            budget,
        )
    }

    /// Produces a reservation from this exact route's private sender. A raw
    /// owned slot is accepted only after proving the same actual priority queue.
    pub(in crate::runtime) fn try_reserve_response(
        self,
        datagram_id: DatagramId,
        payload: Bytes,
        deadline: Instant,
    ) -> Result<ServerDatagramResponseReservation<'a>, ServerDatagramRouteRefusal> {
        self.reserve_response_with(None, datagram_id, payload, deadline)
    }

    pub(in crate::runtime) fn bind_response_slot(
        self,
        slot: ServerDatagramPrioritySlot,
        datagram_id: DatagramId,
        payload: Bytes,
        deadline: Instant,
    ) -> Result<ServerDatagramResponseReservation<'a>, ServerDatagramRouteRefusal> {
        self.reserve_response_with(Some(slot), datagram_id, payload, deadline)
    }

    fn reserve_response_with(
        self,
        slot: Option<ServerDatagramPrioritySlot>,
        datagram_id: DatagramId,
        payload: Bytes,
        deadline: Instant,
    ) -> Result<ServerDatagramResponseReservation<'a>, ServerDatagramRouteRefusal> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ServerDatagramRouteRefusal::Expired);
        }
        let ttl_ms = remaining.as_millis().max(1).min(u128::from(u32::MAX)) as u32;
        let frame = Frame::DatagramData {
            flow_id: self.route.flow.flow_id,
            datagram_id,
            ttl_ms,
            payload,
        };
        let commands = &self.route.carrier.inner.commands;
        let queue = match slot {
            Some(slot) => commands.bind_datagram_priority_slot(slot, frame),
            None => commands.try_reserve_admitted_frame(frame, TrafficClass::RealtimeDatagram),
        }
        .map_err(|error| match error {
            RuntimeError::SenderServiceBlocked => ServerDatagramRouteRefusal::QueueFull,
            RuntimeError::ReliablePathSessionClosed | RuntimeError::ReliablePathRetired => {
                ServerDatagramRouteRefusal::QueueClosed
            }
            error => ServerDatagramRouteRefusal::UnexpectedQueue(error),
        })?;
        Ok(ServerDatagramResponseReservation {
            snapshot: self,
            queue,
            deadline,
        })
    }
}

pub(in crate::runtime) struct ServerDatagramResponseReservation<'a> {
    snapshot: ServerDatagramRouteSnapshot<'a>,
    queue: ReliablePathFrameReservation<'a>,
    deadline: Instant,
}

impl ServerDatagramResponseReservation<'_> {
    /// Prepare records the exact receipt/copy ownership before returning its
    /// guard. Only this method can commit the already-bound native command.
    /// Prepare is synchronous ledger work; it must not acquire registry locks.
    pub(in crate::runtime) fn commit_with<E>(
        self,
        flow: &ServerDatagramFlowAuthority,
        prepare: impl FnOnce() -> Result<ServerDatagramWriteGuard, E>,
    ) -> Result<Result<(), E>, ServerDatagramRouteRefusal> {
        let route = self.snapshot.route;
        if !route.flow.same_flow(flow) {
            return Err(ServerDatagramRouteRefusal::WrongFlow);
        }
        let authority = &route.carrier.inner.authority;
        // All flow-retirement stores use this same existing domain. Enter it
        // before the carrier fence and before any queue/source ownership lock.
        route.flow.execution_domain.with_exclusive(|| {
            authority
                .apply
                .commit_if_current(self.snapshot.eligibility_epoch, None, |_| {
                    let _attachment = route
                        .attachment
                        .upgrade()
                        .ok_or(ServerDatagramRouteRefusal::Retired)?;
                    if route.flow.is_retired() || authority.registration.strong_count() == 0 {
                        return Err(ServerDatagramRouteRefusal::Retired);
                    }
                    if Instant::now() >= self.deadline {
                        return Err(ServerDatagramRouteRefusal::Expired);
                    }
                    Ok(match prepare() {
                        Ok(guard) => {
                            self.queue.commit_server_datagram(self.deadline, guard);
                            Ok(())
                        }
                        Err(error) => Err(error),
                    })
                })
                .ok_or(ServerDatagramRouteRefusal::StaleAuthority)?
        })
    }
}

#[cfg(test)]
#[path = "tests_datagram_route.rs"]
mod tests;
