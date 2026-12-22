//! Carrier-path runtime ownership.
//!
//! This layer owns path commands, observations, proof state, and carrier
//! lifecycle. Product offset ownership remains in `stream`; policy remains in
//! `model` and `sender`.

#[cfg(test)]
use super::*;

pub(in crate::runtime) mod authentication;
pub(in crate::runtime) mod authority;
mod carrier_inventory;
mod client_session;
pub(super) mod commands;
pub(in crate::runtime) mod custody;
mod datagram_admission;
mod datagram_open;
mod datagram_write;
mod health;
mod initial_open;
pub(in crate::runtime) mod input;
pub(in crate::runtime) mod maintenance;
pub(super) mod model;
pub(in crate::runtime) mod native_commitment;
pub(in crate::runtime) mod peer_round_trip;
mod ports;
pub(in crate::runtime) mod prepared;
pub(super) mod proof;
mod queue;
pub(in crate::runtime) mod quic;
pub(in crate::runtime) mod received;
mod selection;
mod server_context;
mod set;
mod state;
mod stream_terminal;
pub(in crate::runtime) mod tcp;
pub(in crate::runtime) mod traffic;
mod webhook;
pub(in crate::runtime) mod writer_boundary;

pub(in crate::runtime) use carrier_inventory::{
    AuthenticatedCarrierAvailability, AuthenticatedCarrierInventory,
    AuthenticatedCarrierRegistration,
};
#[cfg(test)]
pub(in crate::runtime) use commands::{CapacityProbeCommandTicket, RequestTcpCapacityProbeRequest};
#[cfg(test)]
pub(in crate::runtime) use health::RequestCapacityReconciliationView;
pub(in crate::runtime) use health::{
    ClientPathHealth, ClientPathHealthRecord, ClientPathRateDiagnostics,
};
pub(in crate::runtime) use initial_open::{
    InitialOpenAcquisition, InitialOpenAttempt, InitialOpenBackend, InitialOpenLaunch,
};
pub(in crate::runtime) use model::{
    PacketPathAttachment, PacketPathSelectionInput, PathDeliveryStats, UdpPathCandidate,
};
pub(in crate::runtime) use ports::{
    AcceptedServerDatagramFlow, CarrierDeliveryRateSample, CarrierNativeWindowSample,
    OpenedReliableCarrierStream, ServerCarrierPathApplyAuthority, ServerCarrierPathIdentity,
    ServerCarrierPathRegistration, ServerCarrierPathRetirement, ServerCarrierPathStateHandle,
    ServerCarrierPathStatusSnapshot, ServerCarrierPathStructuralCursor,
    ServerCarrierPathStructuralEnd, ServerCarrierPathStructuralIdentity, ServerCarrierPeer,
    ServerDatagramAttachmentLifetime, ServerDatagramCarrierAuthority, ServerDatagramCarrierContext,
    ServerDatagramFlowAuthority, ServerDatagramMember, ServerDatagramOpenError,
    ServerDatagramOpenFailure, ServerDatagramOpenRequest, ServerDatagramPendingAdmission,
    ServerDatagramPort, ServerDatagramPortBackend, ServerDatagramRequest,
    ServerDatagramResponseAttachmentKey, ServerDatagramResponseFeedbackSource,
    ServerDatagramResponseRoute, ServerDatagramResponseTiming,
    ServerDatagramRetirementRegistrationError, ServerDatagramRouteRefusal,
    ServerDatagramRouteSnapshot, ServerDatagramSendOutcome, ServerDatagramTombstone,
    ServerDatagramTombstoneCache, ServerDatagramWorkerMessage, ServerLocalPathProperties,
    ServerMppIngress, ServerNewStreamPolicy, ServerRealtimeFlowLease,
    ServerSessionManagementSnapshot, ServerSessionRetirement, ServerStreamAdmission,
    ServerStreamFrameRoute, ServerStreamInputClosed, ServerStreamManagementSnapshot,
    ServerStreamOpenOutcome, ServerStreamOpenRequest, ServerStreamPathAttachment, ServerStreamPort,
    ServerStreamPortBackend, ServerTargetAdmission, fence_server_carrier_readiness,
};
#[cfg(test)]
pub(super) use proof::*;
pub(in crate::runtime) use selection::{
    ReliableRequestNativeShape, ReliableRequestPathBatchObservation, RequestPathEvidenceScope,
    RequestRelayOutputObservation, RequestRelayPathObservation,
};
pub(in crate::runtime) use server_context::{
    CredentialRetirementControl, ServerLocalPath, ServerPathContext,
};
pub(in crate::runtime) use set::{ClientPathContext, ClientPathRuntimeOptions};
#[cfg(test)]
pub(in crate::runtime) use state::RequestCapacityProbeCampaignBudget;
pub(in crate::runtime) use state::{
    ClientPathState, ClientSessionProductFlowLease, RelayPathLoadLease,
};
pub(in crate::runtime) use stream_terminal::{
    ClientStreamTerminalOwner, ClientStreamTerminalScope, PendingStreamTerminal,
};
#[cfg(test)]
pub(in crate::runtime) use tcp::capacity::{
    RequestTcpCapacityProbeLease, RequestTcpCapacityProofQuery,
};
pub(in crate::runtime) use webhook::{
    ClientPathWebhookObserver, ConfiguredPathObservation, ProbeTrigger as WebhookProbeTrigger,
};

#[cfg(test)]
pub(in crate::runtime) use ports::ServerDatagramResponseSourceEnd;

#[cfg(test)]
pub(in crate::runtime) use quic::datagram::ServerUdpDatagramResponseWriterForTest;
