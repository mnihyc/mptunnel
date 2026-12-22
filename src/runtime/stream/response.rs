//! Server response-stream ownership and its narrow runtime contract.
//!
//! The binding schema stays here so child transition owners share private
//! invariants without widening its locks or state fields.

mod ack_clock;
mod attachment;
mod data_commit;
mod delivery;
mod diagnostics;
mod evidence;
mod prepared;
pub(super) use evidence::{
    server_path_metrics_entries_scheduling_equivalent, server_path_metrics_loss_changed,
};
mod requalification;
mod session;
mod snapshot;
mod startup;

use crate::model::path::{CarrierPathInstanceId, CarrierPathKey, PathPolicy};
use crate::model::product_qualification::ProductQualificationLedger;
use crate::model::requalification::StreamPathQualification;
use crate::mux::MuxLimits;
use crate::protocol::{
    ConfiguredMemberSlot, PathId, ResetReason, SessionId, StreamId, StreamReturnPlan,
    UnderlayProtocol,
};
#[cfg(test)]
use crate::protocol::{PathUsage, StreamAttachmentPhase};
use crate::runtime::RuntimeError;
use crate::runtime::path::commands::{ReliablePathCommand, ReliablePathCommandSender};
use crate::scheduler::TrafficClass;
use crate::transport::RateHint;
#[cfg(test)]
pub(in crate::runtime) use attachment::next_server_carrier_path_instance_id;
pub(in crate::runtime) use attachment::{
    ResponseAcquisitionOutputId, ResponseDebtProjection, ResponseDispatchTarget,
    ResponseOutputAttachment, ResponseOutputAttachmentState, ResponsePathDetachOutcome,
    ResponseSenderPathTarget, ResponseStreamAttachOutcome,
};
use attachment::{ResponseStreamOutputEntry, ResponseStreamOutputs};
use delivery::ResponseAckOrderingState;
pub(in crate::runtime::stream) use delivery::ResponseProductFlightLedger;
pub(super) use delivery::{CarrierPathFlight, product_flights_have_recent_reinjection_overlap};
pub(in crate::runtime) use delivery::{
    ResponseCopyAuthority, ResponseCreditFrontierProof, ResponseDataAckRecoveryCandidate,
    ResponseDataAckRelease, ResponsePreparedCopyObservation, ResponseRecoveryAssignment,
};
pub(in crate::runtime) use diagnostics::record_server_sender_decision;
pub(in crate::runtime) use evidence::{ServerPathMetricsEntry, ServerPathMetricsSource};
pub(in crate::runtime) use prepared::{ResponsePreparedNativeInputs, ResponsePreparedOutput};
pub(in crate::runtime) use session::{ServerSessionRegistration, ServerSessionTracker};
pub(in crate::runtime) use startup::ResponseStartupFinalOutcome;
pub(super) use startup::validate_return_plan_shape;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

// Reliable-path bindings own attachment instances, exact range flights,
// evidence, and atomic commit. Sender services rank immutable snapshots.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RequestFeedbackIngress {
    key: CarrierPathKey,
    path_instance_id: CarrierPathInstanceId,
}

// Ownership boundary:
// This module owns carrier-neutral reliable stream bindings on the response
// side. It tracks which carrier path carried each product byte range, records
// ordering debt and stream-ACK release. It must not choose among joined carrier
// paths for response frames; dispatch belongs to the sender service. It must
// not implement TCP framing, QUIC packet recovery, or target socket I/O; those
// belong to carrier and outbound modules.

pub(super) fn pack_carrier_path_key(key: CarrierPathKey) -> u64 {
    let underlay_tag = match key.underlay {
        UnderlayProtocol::Tcp => 1u64,
        UnderlayProtocol::Udp => 2u64,
    };
    (underlay_tag << 32) | u64::from(key.path_id.0)
}

/// Server-side response owner for one product reliable stream.
///
/// This binding owns the stream's attached carrier outputs, product byte flight
/// ledger, stream-ACK ordering state, lane tracking, and path-metric hints used
/// for response scheduling. It does not own the target socket and does not own
/// TCP/QUIC packet recovery.
pub(in crate::runtime) struct ResponseStreamBinding {
    session_id: SessionId,
    lane: Mutex<TrafficClass>,
    mux_limits: MuxLimits,
    session_registration: ServerSessionRegistration,
    /// Changes only when the set of live response attachments changes.
    output_membership_generation: AtomicU64,
    // Publishes coherent path evidence, exact flights, ACK ordering, and queues.
    response_model_generation: AtomicU64,
    /// Changes on membership, metrics/native-shape, staleness, requalification,
    /// policy, proof, or qualification authority transitions (not ordinary flight
    /// commits or ACK releases).
    evidence_generation: AtomicU64,
    // Close publishes before carrier commands so no later scheduler commit can
    // assign new connection data after stream retirement begins.
    response_stream_open: AtomicBool,
    // The requester's frozen return-topology transaction is independent of
    // carrier evidence and Product ownership. Before exact finalization it
    // contributes only a non-refilling unique-offset ceiling.
    response_startup: Mutex<startup::ResponseStartupPlanState>,
    outputs: Mutex<ResponseStreamOutputs>,
    // Return-path affinity is observed ingress, not request or response
    // ownership. Exact carrier identity prevents reuse across reconnects.
    request_feedback_ingress: Mutex<Option<RequestFeedbackIngress>>,
    /// Lock-free cache of the last recorded request feedback ingress, validated
    /// against `output_membership_generation` so steady-state incoming StreamData
    /// skips locking both `outputs` and `request_feedback_ingress`.
    request_feedback_cache_gen: AtomicU64,
    request_feedback_cache_key: AtomicU64,
    request_feedback_cache_instance: AtomicU64,
    // A request-direction requalification receipt belongs to the logical
    // response stream, not to the carrier that delivered the probe. Keeping
    // one exact receipt here lets the stream actor retry every authenticated
    // return attachment without inheriting that ingress writer's head-of-line
    // delay.
    request_requalification_ack: Mutex<requalification::RequestRequalificationAckPublication>,
    flights: Mutex<ResponseProductFlightLedger>,
    ack_ordering: Mutex<ResponseAckOrderingState>,
    version: watch::Sender<u64>,
    /// The single idle relay needs ownership changes, not another stream's
    /// measurements. A pending notification survives a losing select.
    owner_changed: tokio::sync::Notify,
}

impl ResponseStreamBinding {
    #[cfg(test)]
    pub(in crate::runtime) fn new(
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
    ) -> Arc<Self> {
        Self::new_with_limits(
            session_id,
            underlay,
            path_id,
            commands,
            lane,
            MuxLimits::default(),
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn new_with_limits(
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
        mux_limits: MuxLimits,
    ) -> Arc<Self> {
        Self::new_with_limits_and_tracker(
            session_id,
            underlay,
            path_id,
            commands,
            lane,
            mux_limits,
            Arc::new(ServerSessionTracker::default()),
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn new_with_limits_and_tracker(
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
        mux_limits: MuxLimits,
        session_tracker: Arc<ServerSessionTracker>,
    ) -> Arc<Self> {
        // This test-only constructor stands in for a live authenticated
        // carrier. Exercise the same session/principal invariant as production
        // and release the temporary carrier reference after the product-flow
        // registration has taken ownership.
        session_tracker
            .attach_authenticated_session(
                session_id,
                &crate::product::PrincipalPermit::for_test("test-peer"),
            )
            .expect("register test authenticated carrier");
        let binding = Self::new_with_limits_tracker_and_path_instance(
            session_id,
            underlay,
            path_id,
            commands,
            lane,
            mux_limits,
            session_tracker.clone(),
            next_server_carrier_path_instance_id(),
            ConfiguredMemberSlot(path_id.0),
            PathPolicy::default(),
        )
        .expect("register active test response owner");
        session_tracker.detach_session(session_id);
        binding
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(in crate::runtime::stream) fn new_with_limits_tracker_and_path_instance(
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
        mux_limits: MuxLimits,
        session_tracker: Arc<ServerSessionTracker>,
        path_instance_id: CarrierPathInstanceId,
        configured_slot: ConfiguredMemberSlot,
        local_policy: PathPolicy,
    ) -> Result<Arc<Self>, RuntimeError> {
        Self::new_with_limits_tracker_path_instance_and_return_plan(
            session_id,
            underlay,
            path_id,
            commands,
            lane,
            mux_limits,
            session_tracker,
            path_instance_id,
            configured_slot,
            local_policy,
            RateHint::Unknown,
            StreamReturnPlan {
                trigger_bytes: 0,
                candidate_total: 1,
                candidate_tier: PathUsage::Available,
                phase: StreamAttachmentPhase::Startup,
                candidate_ordinal: 0,
            },
        )
    }

    /// Constructs the initially accepted response attachment and its frozen
    /// return plan before either can be published to the registry or sender.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime::stream) fn new_with_limits_tracker_path_instance_and_return_plan(
        session_id: SessionId,
        underlay: UnderlayProtocol,
        path_id: PathId,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
        mux_limits: MuxLimits,
        session_tracker: Arc<ServerSessionTracker>,
        path_instance_id: CarrierPathInstanceId,
        configured_slot: ConfiguredMemberSlot,
        local_policy: PathPolicy,
        startup_rate_prior: RateHint,
        return_plan: StreamReturnPlan,
    ) -> Result<Arc<Self>, RuntimeError> {
        let (version, _) = watch::channel(0);
        let key = CarrierPathKey { underlay, path_id };
        let session_registration = ServerSessionRegistration::try_new(session_tracker, session_id)?;
        let load_registration = commands.register_inactive_flow(lane);
        let opening_output = ResponseAcquisitionOutputId {
            key,
            path_instance_id,
            incarnation: 1,
        };
        let response_startup =
            startup::ResponseStartupPlanState::from_initial_open(return_plan, opening_output)?;
        Ok(Arc::new(Self {
            session_id,
            lane: Mutex::new(lane),
            mux_limits,
            session_registration,
            output_membership_generation: AtomicU64::new(1),
            response_model_generation: AtomicU64::new(0),
            evidence_generation: AtomicU64::new(0),
            response_stream_open: AtomicBool::new(true),
            response_startup: Mutex::new(response_startup),
            outputs: Mutex::new(ResponseStreamOutputs {
                prepared_membership: None,
                next_output_incarnation: Some(2),
                detaching: Vec::new(),
                entries: vec![ResponseStreamOutputEntry {
                    key,
                    path_instance_id,
                    configured_slot,
                    local_policy,
                    startup_rate_prior,
                    incarnation: 1,
                    commands,
                    load_registration,
                    original_data_in_flight_bytes: 0,
                    qualification: StreamPathQualification::Qualified,
                    product_qualification: ProductQualificationLedger::default(),
                    bytes_in_flight: 0,
                    product_rate_epoch: None,
                    tcp_product_rate_evidence: None,
                    srtt_ms: None,
                    delivery_samples: 0,
                    original_data_acked_bytes: 0,
                    // Carrier admission starts at zero. Target establishment
                    // later publishes the retained logical receive grant.
                    published_max_data_offset: 0,
                    ack_publication: Default::default(),
                    pending_feedback_receipt: None,
                    local_path_metrics: None,
                    peer_path_metrics: None,
                    local_structural_srtt_us: None,
                    peer_structural_srtt_us: None,
                    native_scheduling_shape: None,
                    peer_usage: None,
                    peer_usage_sequence: None,
                    path_proof: None,
                }],
                original_data_in_flight_bytes: 0,
                data_level_queue_bytes: 0,
                feedback: Default::default(),

                applied_peer_max_offset: 0,
                admitted_max_data_offset: 0,
                next_requalification_probe_id: Some(1),
                next_requalification_candidate_index: 0,
            }),
            request_feedback_ingress: Mutex::new(Some(RequestFeedbackIngress {
                key,
                path_instance_id,
            })),
            request_feedback_cache_gen: AtomicU64::new(1),
            request_feedback_cache_key: AtomicU64::new(pack_carrier_path_key(key)),
            request_feedback_cache_instance: AtomicU64::new(path_instance_id.as_u64()),
            request_requalification_ack: Mutex::new(Default::default()),
            flights: Mutex::new(ResponseProductFlightLedger::default()),
            ack_ordering: Mutex::new(ResponseAckOrderingState::default()),
            version,
            owner_changed: tokio::sync::Notify::new(),
        }))
    }

    pub(in crate::runtime::stream) fn session_send_buffer(&self) -> super::SessionSendBuffer {
        self.session_registration.send_buffer()
    }

    /// Atomically publishes one exact output and applies its phase-tagged
    /// return-plan enrollment under the same output lock. The caller must use
    /// this boundary for every OPEN on an existing stream.
    pub(in crate::runtime::stream) fn attach_output_with_return_plan_if_session_active(
        &self,
        attachment: ResponseOutputAttachment,
        return_plan: StreamReturnPlan,
    ) -> Result<ResponseStreamAttachOutcome, RuntimeError> {
        self.session_registration.commit_if_active(|| {
            self.try_attach_output_with_return_plan(attachment, Some(return_plan))
        })?
    }

    pub(in crate::runtime) fn subscribe_updates(&self) -> watch::Receiver<u64> {
        self.version.subscribe()
    }

    pub(in crate::runtime) fn update_generation(&self) -> u64 {
        *self.version.borrow()
    }

    pub(in crate::runtime) fn is_response_stream_open(&self) -> bool {
        self.response_stream_open.load(Ordering::Acquire)
    }

    fn begin_close(&self) -> Vec<ReliablePathCommandSender> {
        {
            let mut outputs = self
                .outputs
                .lock()
                .expect("server reliable stream binding lock");
            self.response_stream_open.store(false, Ordering::Release);
            outputs.prepared_membership = None;
            for entry in &mut outputs.entries {
                entry.ack_publication.turn.cancel();
                entry.load_registration.deactivate();
                entry.product_qualification.revoke();
            }
            for entry in &mut outputs.detaching {
                entry.ack_publication.turn.cancel();
                entry.load_registration.deactivate();
                entry.product_qualification.revoke();
            }
            outputs
                .entries
                .iter()
                .map(|entry| entry.commands.clone())
                .collect::<Vec<_>>()
        }
    }

    /// Commits the one cancellation-safe terminal handoff. Unlike the
    /// awaitable ordinary close path, this transition cannot be interrupted
    /// between closing attachment admission and transferring every reset to
    /// the carrier retirement lanes.
    fn begin_terminal_handoff(&self) -> Vec<ReliablePathCommandSender> {
        let mut outputs = self
            .outputs
            .lock()
            .expect("server reliable stream binding lock");
        outputs.prepared_membership = None;
        if !self.response_stream_open.swap(false, Ordering::AcqRel) {
            return Vec::new();
        }
        for entry in &mut outputs.entries {
            entry.ack_publication.turn.cancel();
            entry.load_registration.deactivate();
            entry.product_qualification.revoke();
        }
        for entry in &mut outputs.detaching {
            entry.ack_publication.turn.cancel();
            entry.load_registration.deactivate();
            entry.product_qualification.revoke();
        }
        outputs
            .entries
            .iter()
            .map(|entry| entry.commands.clone())
            .collect()
    }

    pub(in crate::runtime) async fn close_stream(&self, stream_id: StreamId) {
        let outputs = self.begin_close();
        for commands in outputs {
            let _ = commands
                .send_control(ReliablePathCommand::CloseStream(stream_id))
                .await;
        }
    }

    pub(in crate::runtime) async fn reset_and_close_stream(
        &self,
        stream_id: StreamId,
        reason: ResetReason,
    ) {
        let outputs = self.begin_close();
        futures::future::join_all(outputs.into_iter().map(|commands| async move {
            let _ = commands
                .send_control(ReliablePathCommand::ResetAndCloseStream { stream_id, reason })
                .await;
        }))
        .await;
    }

    /// Closes Product attachment admission and synchronously transfers one
    /// timeout reset per exact live output to its carrier-owned retirement
    /// lane. Repeated retirement is an idempotent no-op.
    pub(in crate::runtime) fn retire_stream_with_reset(
        &self,
        stream_id: StreamId,
        reason: ResetReason,
    ) {
        for commands in self.begin_terminal_handoff() {
            let _ = commands.reset_accepted_stream(stream_id, reason);
        }
    }

    pub(in crate::runtime) async fn close_stream_ordered(
        &self,
        stream_id: StreamId,
        lane: TrafficClass,
    ) {
        let outputs = self.begin_close();
        for commands in outputs {
            let _ = commands.send_stream_ordered_close(stream_id, lane).await;
        }
    }

    /// Publishes terminal refusal and snapshots every affected output in one
    /// transaction, so an attachment cannot miss both the reset and closure.
    pub(in crate::runtime) async fn reset_and_close_stream_ordered(
        &self,
        stream_id: StreamId,
        reason: ResetReason,
        lane: TrafficClass,
    ) {
        let outputs = self.begin_close();
        futures::future::join_all(outputs.into_iter().map(|commands| async move {
            let _ = commands
                .send_stream_ordered_reset_and_close(stream_id, reason, lane)
                .await;
        }))
        .await;
    }

    pub(in crate::runtime) async fn owner_update(&self) {
        self.owner_changed.notified().await;
    }

    pub(super) fn notify_update(&self) {
        self.owner_changed.notify_one();
        self.notify_model();
    }

    /// Retain the full watch for prepared writers and relays with work.
    pub(super) fn notify_model(&self) {
        // Writers compare this value across subscribe. An older publisher
        // must never restore the value sampled before a concurrent change.
        self.version
            .send_modify(|current| *current = current.wrapping_add(1));
    }
}

#[cfg(test)]
#[path = "tests_response.rs"]
mod tests;

#[cfg(test)]
#[path = "response/tests_slot_debt.rs"]
mod tests_slot_debt;

#[cfg(test)]
#[path = "response/tests_test_support.rs"]
pub(in crate::runtime) mod test_support;
